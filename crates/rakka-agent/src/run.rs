//! The sharded run entity and its durable status.
//!
//! Owns [`AgentRunEntity`], keyed by `(TenantId, AgentId, AgentRunId)`, with a
//! serializable command protocol; the run status enum including the
//! `WaitingForHuman` compatibility note; and the run's participation in the
//! result proposal and decision exchange with its task. A run is bound to one
//! task for its lifetime and never makes the public task terminal by itself.
//!
//! Passivation is the default: after any persisted wait the entity is idle and
//! holds no per-run live resources.
//!
//! Specification: sections 6.5 and 9.3. Filled by slice 1.5. The loop state it
//! carries across those waits belongs to [`crate::loop_runtime`].
//!
//! # The entity is a choreography participant
//!
//! The run's durable state carries the [`AgentExchangeJournal`], so the two
//! exchanges of its life commit inside the transitions that cause them:
//!
//! ```text
//! AgentTaskEntity: assignment decision
//!     -> assignment exchange ──▶ AgentRunEntity
//!                                    │  create the run, bind it to its task    [1 CAS]
//!                                    │  reply: AgentRunAcceptance
//!     ◀──────────────────────────────┘
//! task InProgress
//!                                the loop runs — one CAS per transition,
//!                                passivated across every wait
//!                                    │
//!                                    │  persist the result proposal + the
//!                                    ▼  exchange that carries it              [1 CAS]
//!     ◀── result-proposal exchange ──┘
//! deterministic validation, durable decision                                  [1 CAS]
//!     └── decision reply ────────▶ the run records its consequence            [1 CAS]
//! ```
//!
//! The task's persisted decision is the source of truth for the *validation
//! outcome*; the run's persisted state is the source of truth for the run's
//! *consequence* of it ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)).
//! Losing either side mid-exchange converges on recovery: the run re-drives the
//! proposal under the same id, and the task returns its original decision rather
//! than validating a second time.
//!
//! # Passivation is the default, not an optimization
//!
//! The run entity has no timer, no open request, no background task, and no
//! resident loop. Every wait it takes is a durable phase in
//! [`crate::loop_runtime::AgentLoopState`], and what wakes it is a durable
//! command — an effect result the dispatcher returned through the inbox, or an
//! exchange reply — delivered to whichever node owns its shard at that moment
//! ([specification 15](../../../docs/plans/rakka-agent/spec.md)). A run waiting
//! a week for an approval costs exactly what a run waiting a millisecond for a
//! model costs: one durable record.
//!
//! This is what [`AgentRunEntityStore::settle_side_effects`] exists for. It
//! cranks the loop from durable state alone — advance, dispatch, drive — so
//! calling it after a transition, after recovery, or from a sweep are the same
//! operation.

use std::collections::{BTreeSet, VecDeque};
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::Arc;
use std::time::Duration;

use rakka_agent_workflow::{
    require_agent_trace_context, AgentCausationId, AgentCorrelationId, AgentEffectId,
    AgentSpanLink, AgentTelemetryContext, AgentTimestampMillis, ArtifactRef, HumanCheckpointId,
    PrincipalRef, StateSchemaVersion,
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

use crate::budget::{AgentBudgetAllocation, AgentBudgetExhaustion, AgentRunBudget};
use crate::checkpoints::{
    AgentCheckpoint, AgentCheckpointDecision, AgentCheckpointError, AgentCheckpointKind,
    AgentCheckpointOutcome, AgentCheckpointStatus, AgentCheckpointTimerOutcome,
    AgentCompensationRef,
};
use crate::choreography::{
    drive_pending_exchanges, AgentChoreographyError, AgentEntityAddress, AgentExchangeEnvelope,
    AgentExchangeHost, AgentExchangeJournal, AgentExchangeKind, AgentExchangeParticipant,
    AgentExchangePayload, AgentExchangeReply, AgentExchangeResult, AgentExchangeRouter,
    AgentExchangeState, AgentExchangeTransition,
};
use crate::decision_ledger::AgentDecisionLedger;
use crate::definition::AgentRevisionNumber;
use crate::effect::{
    effect_id_for, AgentEffectError, AgentEffectGeneration, AgentEffectOutcomeSource,
    AgentEffectPolicies, AgentEffectResolution, AgentEffectSpec, AgentMemoryPromotionRequest,
    AgentRunEffect, AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEffectRequest,
    AgentRunEffectSink, AgentRunEffectStatus, AgentToolResult, AGENT_MEMORY_PROMOTION_MAX_ENTRIES,
    AGENT_RUN_MAX_PENDING_EFFECTS,
};
use crate::identity::{
    AgentGoalId, AgentId, AgentIdentityError, AgentOperationId, AgentOperationKind,
    AgentRunBinding, AgentRunId, AgentRunScope, AgentTaskId, AgentTaskScope,
    AgentWorkflowInvocationId, TenantId,
};
use crate::loop_runtime::{
    AgentLoopPhase, AgentLoopState, AgentPendingTopUp, AgentRunProposal,
    AGENT_RUN_DECISION_OUTBOX_MAX_BYTES,
};
use crate::memory::{
    AgentContextSnapshotRef, AgentRunMemory, MemoryError, MemoryOperationId, MemorySequence,
    SessionMemoryEntry,
};
use crate::model::AgentModelError;
use crate::observability::{
    agent_linked_telemetry_context, agent_span_link, record_agent_domain_counter,
    record_agent_domain_duration, record_agent_domain_gauge, record_agent_domain_histogram,
    record_unsettleable_exchanges, AgentDecisionCheckpoint, AgentDecisionDraft, AgentDecisionEvent,
    AgentDecisionEventSink, AgentDecisionEventVocabulary, AgentDecisionKind, AgentDecisionOutcome,
    AgentDecisionSource, AgentSegmentIdentity, AgentSegmentOperation, AgentSegmentSink,
    AgentSegmentTimer, AGENT_WAIT_KIND_CHILDREN, LINK_KIND_AMBIGUOUS_ATTEMPT,
    LINK_KIND_PARKED_CHECKPOINT, LINK_KIND_PARKED_WAIT, LINK_KIND_RECONCILIATION_DECISION,
    LINK_KIND_RESUME_REQUEST, METRIC_AGENT_COMMUNAL_INGRESS_OUTCOMES,
    METRIC_AGENT_COMMUNAL_RETRIEVALS, METRIC_AGENT_DECISIONS, METRIC_AGENT_DECISION_DROPS,
    METRIC_AGENT_DELEGATION_RESULTS, METRIC_AGENT_EFFECT_OUTCOMES,
    METRIC_AGENT_EFFECT_OUTSTANDING_DURATION, METRIC_AGENT_FAN_IN_RESOLUTIONS,
    METRIC_AGENT_MEMORY_INGRESS_OUTCOMES, METRIC_AGENT_MEMORY_RETRIEVALS,
    METRIC_AGENT_MODEL_TOKENS, METRIC_AGENT_RECOVERY_DURATION, METRIC_AGENT_RECOVERY_EVENTS,
    METRIC_AGENT_RUN_TRANSITIONS, METRIC_AGENT_TELEMETRY_FLUSH_FAILURES,
    METRIC_AGENT_TURN_DURATION, METRIC_AGENT_WORKFLOW_RESULTS, SEGMENT_ATTR_CHECKPOINT_KIND,
    SEGMENT_ATTR_EFFECT_ATTEMPT, SEGMENT_ATTR_EFFECT_STATUS, SEGMENT_ATTR_FAN_IN_POLICY,
    SEGMENT_ATTR_FAN_IN_RESOLUTION, SEGMENT_ATTR_LOOP_TRANSITIONS, SEGMENT_ATTR_SETTINGS_REVISION,
    SEGMENT_ATTR_WAIT_KIND,
};
use crate::query::AgentCheckpointBoundEffectView;
use crate::schema::{
    AgentRecordKind, AgentSchemaError, AgentSchemaPolicy, VersionedAgentRecord,
    CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION, INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION,
};
use crate::task::{
    AgentAcceptedResult, AgentAssignmentGeneration, AgentBudgetLedgerOutcome, AgentRunAcceptance,
    AgentRunAssignment, AgentTaskContent, AgentTaskDecision, AgentTaskDefinition, AgentTaskError,
    AgentTaskResultProposal, AgentTaskStatus, AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE,
    AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE, AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE,
    AGENT_TASK_DECISION_PAYLOAD_TYPE, AGENT_TASK_REFUSAL_CANCEL_REQUESTED,
    AGENT_TASK_REFUSAL_STALE_GENERATION, AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE,
};

/// Default sharded entity type of the run entity.
pub const DEFAULT_AGENT_RUN_ENTITY_TYPE: &str = "RakkaAgentRun";

/// How many resolved operation ids the run entity remembers for deduplication.
///
/// The window is the fast path; every command transition is additionally fenced
/// by the run's own durable state — an effect result for an effect the run does
/// not hold, or holds as resolved, is refused — so a replay older than the
/// window is still refused rather than applied twice. A decision
/// ([`AgentRunEntityCommand::records_decision`]) is answered past the window
/// from the run's decision ledger instead, with its original outcome.
pub const AGENT_RUN_OPERATION_LOG_CAPACITY: usize = 64;

/// Largest run record, in bytes once serialized, from which a run starts new
/// work. It is not the largest record a run can have.
///
/// The loop's next model call, and the tool calls the model asked for, are
/// checked with the call on the record. (A compensation, a workflow cancel and
/// a re-send after "it never ran" start calls without this check.) When
/// that is larger than this bound, the call is not made and the run ends
/// `Failed` with the code `run-state-too-large` (issue #266). The session
/// entries and the decision events the record only owes their stores do not
/// count.
///
/// Acceptance holds an assignment's record to 80 KiB, which is this bound less
/// [`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`]. Raising the reserve must raise
/// this bound with it rather than silently shrinking what a run may be
/// accepted with.
///
/// **A record can grow far past this bound.** What has already happened is
/// recorded whatever the size: a call's result, an unknown outcome and its
/// checkpoint, a person's decision on a gate, on a compensation or on an
/// unknown outcome, a child's end, and the cancel a run that is ending sends
/// each of its children. (An escalation on a memory write's or a goal
/// evaluation's checkpoint is the exception: a full record refuses it
/// `run-state-no-room`.) The largest that the test
/// `what_a_full_run_still_takes_is_bounded` reaches is 1,729,691 bytes
/// (measured on 2026-12-22). That is the run's materialized record, which
/// `materialized_size_bytes` measures, and not everything stored for the run:
/// the operation window (`AGENT_RUN_OPERATION_LOG_CAPACITY`), the decision
/// ledger (`AGENT_DECISION_LEDGER_CAPACITY`) and the exchange journal kept
/// beside it have limits of their own and are not in that figure. The
/// identifiers and decision keys are as long as they can be. Eight calls and
/// the cancels of sixteen workflow children all have unknown outcomes. Each is
/// escalated eight times and then compensated, and each compensation's
/// outcome is unknown and escalated the same way.
///
/// Three things have no limit of their own. A compensation
/// whose outcome is unknown can be compensated too, and each one after the
/// first adds about 9,500 bytes at those identifiers; it takes a person's
/// decision each time. A workflow child's result reference, which the host
/// reports, is counted at 2,048 bytes, and each string of a person's identity
/// at 256.
///
/// This bound and the reserve both rose by 32 KiB on 2026-11-03, by the
/// owner's ruling, when the reserve took on the decision outbox, and the 80
/// KiB stayed where it was. Measured then, by
/// `the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox`:
/// its working set grew the record by 89538 bytes; the outbox holds at most
/// 40960 bytes of events, in a container (its field, separators and counters)
/// of at most 131 bytes; and 89538 + 40960 + 131 = 130629 fits the reserve's
/// 131072.
pub const AGENT_RUN_MATERIALIZED_MAX_BYTES: usize = 208 * 1024;

/// The code of a run record past [`AGENT_RUN_MATERIALIZED_MAX_BYTES`]: the
/// refusal's, and the one a run fails under when that refusal ends it.
const RUN_STATE_TOO_LARGE_CODE: &str = "run-state-too-large";

/// How far below [`AGENT_RUN_MATERIALIZED_MAX_BYTES`], in bytes, a run's record
/// must be when its assignment is accepted. It exists so that an ordinary turn
/// fits.
///
/// The test
/// `the_growth_reserve_covers_an_ordinary_turn_with_gates_a_trace_and_a_full_outbox`
/// holds the reserve to that. Each identifier is a name and a UUID, the run
/// has a `traceparent`, and the reserve covers all of these together:
///
/// - a model turn at [`crate::model::AGENT_MODEL_TURN_MAX_BYTES`], filled by
///   the arguments of eight tool calls;
/// - an approval gate for each call;
/// - a result for each call, at [`crate::effect::AGENT_TOOL_RESULT_MAX_BYTES`];
/// - a decision outbox at [`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`], with its
///   container.
///
/// Measured on 2026-12-20, the turn takes 74,248 bytes and the outbox 41,091,
/// so 115,339 of these 131,072.
///
/// **It does not cover everything a run may hold.** With a trace context at
/// its 4 KiB limit ([`crate::observability::AGENT_TELEMETRY_CONTEXT_MAX_BYTES`]),
/// which each of the eight calls copies, the same turn does not fit. Nor does
/// it with identifiers at their limits made of characters that are escaped
/// when stored, nor with every part of a run at its widest at once. A run that
/// needs more than the reserve is not stuck (issue #266): whatever has already
/// happened is recorded, and the run ends `Failed` with the code
/// `run-state-too-large` only when the next call it would make takes its
/// record past [`AGENT_RUN_MATERIALIZED_MAX_BYTES`].
///
/// A memory promotion, a claim append and a goal evaluation keep the same
/// distance from the bound, so they leave room for a turn too (issue #259).
///
/// Two older tests measure another working set, at the longest identifiers
/// that need no escape but with no gate and no trace context, so that growth
/// in the record is noticed.
/// `the_growth_reserve_covers_the_maximal_working_set` takes it alone, and
/// holds a delegation to the price its door charges.
/// `the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox` adds
/// the outbox: 89,718 + 40,960 + 131 = 130,809 bytes on 2026-12-20.
pub const AGENT_RUN_STATE_GROWTH_RESERVE_BYTES: usize = 128 * 1024;

/// Most bounded loop transitions one settle pass may perform.
///
/// The loop always reaches a durable wait within a few transitions — every turn
/// needs a model effect, and an effect is a wait — so this is a fence, not a
/// schedule. It exists because a handler must perform *bounded* work
/// ([specification 9.5](../../../docs/plans/rakka-agent/spec.md)), and a bound
/// that is only true by construction is not a bound.
pub const AGENT_RUN_MAX_LOOP_STEPS_PER_PASS: usize = 8;

/// Most advance/dispatch/drive rounds one settle pass may perform.
///
/// A round that settles a rejected proposal can put the loop back to work, so a
/// pass makes progress until it cannot — under this fence, for the same reason.
pub const AGENT_RUN_MAX_SETTLE_ROUNDS: usize = 4;

/// Maximum length, in bytes, of any bounded free-text detail a run persists: a
/// cancellation reason, a failure detail, or the sanitized feedback a rejected
/// proposal returned.
pub const AGENT_RUN_DETAIL_MAX_LENGTH: usize = 512;

/// The longest checkpoint decision key, in bytes of its string, a run accepts.
///
/// A `ResolveCheckpoint` whose operation id is longer is refused before
/// anything is recorded, with the code `run-checkpoint-operation-id-too-long`,
/// on every checkpoint, live or ended. A checkpoint keeps the decision keys it
/// has seen, so an unbounded key would let one decision grow the run's record
/// without limit; the cap is also what lets the room a write needs be counted
/// in advance. It is measured as the id's string, as
/// `AGENT_CONVERSATION_OPERATION_ID_MAX_BYTES` measures a conversation's. It
/// applies where a decision arrives, never when a stored record is decoded.
pub const AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES: usize = 1024;

/// What one committed delegation adds to the run's durable record beyond
/// twice its serialized record bytes: the effect envelope around the payload,
/// the cell's status fields, the send receipt later recorded as the call's
/// bounded tool result, the child's terminal result later recorded on the
/// cell, the settled outcome of the delegation-cancel a wind-down or
/// straggler chase may record on it, the fan-in group's membership entry, and
/// the delegation's share of the resolution table recorded as the awaiting
/// call's tool result. `the_growth_reserve_covers_the_maximal_working_set`
/// measures that whole lifecycle empirically against this price.
const AGENT_DELEGATION_COMMIT_OVERHEAD_BYTES: usize = 4 * 1024;

/// What one committed workflow invocation adds to the run's durable record
/// beyond twice its serialized record bytes: the effect envelope around the
/// payload, the cell's status fields, the start receipt later recorded as the
/// call's bounded tool result, the child's terminal result later recorded on
/// the cell, the cancel disposition a wind-down or straggler chase may record
/// on it — at most one derived effect id — the fan-in group's membership
/// entry, and the invocation's share of the resolution table recorded as the
/// awaiting call's tool result.
const AGENT_WORKFLOW_INVOCATION_COMMIT_OVERHEAD_BYTES: usize = 4 * 1024;

/// What one committed handoff adds to the run's durable record beyond twice
/// its serialized record bytes: the effect envelope around the payload, the
/// cell's status fields, the target generation the receipt later marks on the
/// cell, and the resolution recorded as the call's bounded tool result when
/// the task's handoff-result exchange settles it.
const AGENT_HANDOFF_COMMIT_OVERHEAD_BYTES: usize = 4 * 1024;

const DEFAULT_AGENT_RUN_PASSIVATION_BUFFER_DURATION: Duration = Duration::from_millis(25);

/// The source of the durable timestamps a run's transitions are stamped with.
pub type AgentRunClock = Arc<dyn Fn() -> AgentTimestampMillis + Send + Sync>;

/// A clock reading the system's wall clock.
#[must_use]
pub fn system_run_clock() -> AgentRunClock {
    Arc::new(|| {
        let millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            });
        AgentTimestampMillis::new(millis)
    })
}

/// Result type for run operations.
pub type AgentRunResult<T> = Result<T, AgentRunError>;

/// The lifecycle status of one run
/// ([specification 9.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// [`Self::HandedOff`], [`Self::Superseded`], [`Self::Completed`],
/// [`Self::Failed`], and [`Self::Cancelled`] are terminal *for one run*, not for
/// the task it served: one task may have several sequential runs, and at most one
/// is the current owner.
///
/// None of these is a residency guarantee. [`Self::Accepted`], [`Self::Running`],
/// and [`Self::Cancelling`] describe what the run is *logically* doing, and the
/// entity passivates whenever no bounded transition is immediately executable —
/// which, in a loop whose every turn waits on a model, is nearly always.
///
/// # The `WaitingForHuman` compatibility note
///
/// [Specification 9.3](../../../docs/plans/rakka-agent/spec.md) permits an
/// implementation to keep the durable substrate's single `WaitingForHuman`
/// variant as a compatibility representation of `WaitingForApproval`, provided
/// that "public behavior and persisted migrations MUST be explicit before the
/// status is split".
///
/// This enum makes the split at its first commit and preserves no such alias, so
/// there is no migration to owe: no agent-domain record has ever been written
/// under an unsplit status. What the substrate renders as one `WaitingForHuman`
/// is here three distinct waits, because they resolve through three different
/// durable decisions and an operator answering one is not answering another:
/// [`Self::WaitingForApproval`] (a human approves an effect),
/// [`Self::WaitingForAuthorization`] (a principal authorizes a capability or
/// credential), and [`Self::WaitingForReconciliation`] (an operator establishes
/// the outcome of an ambiguous effect —
/// [specification 12.5](../../../docs/plans/rakka-agent/spec.md), where a
/// generic retry is forbidden precisely because those three are not the same
/// question). [`Self::is_waiting_for_human`] is the explicit public behavior: it
/// is the set the substrate's variant corresponds to, and it is what the A2A
/// projection of slice 1.12 maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentRunStatus {
    /// The run durably accepted its assignment and has not begun its first turn.
    Accepted,
    /// The run is executing a bounded transition, or is between two of them.
    Running,
    /// The run is waiting for a durable timer.
    WaitingForTimer,
    /// The run is waiting for a durable effect result.
    WaitingForEffect,
    /// The run is waiting for a human to approve an effect.
    WaitingForApproval,
    /// The run is waiting for a principal to authorize a capability or
    /// credential.
    WaitingForAuthorization,
    /// The run is waiting for an operator to establish the outcome of an
    /// ambiguous effect. It is not cancellable to a terminal state until they
    /// have ([specification 11.5](../../../docs/plans/rakka-agent/spec.md)).
    WaitingForReconciliation,
    /// The run is suspended by policy or by an administrative decision.
    Suspended,
    /// The run is quiescing towards a terminal status it has already recorded:
    /// no further loop transition may commit new work, and it becomes terminal
    /// once nothing is outstanding. An effect committed *before* the wind-down
    /// is not new work: it still flushes to its sink — an interrupted flush may
    /// already have reached it — and its result is recorded, never refused. A
    /// requested cancellation and a failed effect with still-outstanding
    /// siblings both wind down through here
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    Cancelling,
    /// The run is compensating work it already performed.
    Compensating,
    /// The run completed a handoff of its task to another agent.
    HandedOff,
    /// The run was replaced by a newer assignment generation.
    Superseded,
    /// The task accepted the run's typed result.
    Completed,
    /// The run failed.
    Failed,
    /// The run was cancelled.
    Cancelled,
}

impl AgentRunStatus {
    /// Stable kebab-case label for errors, logs, and bounded metric labels.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Running => "running",
            Self::WaitingForTimer => "waiting-for-timer",
            Self::WaitingForEffect => "waiting-for-effect",
            Self::WaitingForApproval => "waiting-for-approval",
            Self::WaitingForAuthorization => "waiting-for-authorization",
            Self::WaitingForReconciliation => "waiting-for-reconciliation",
            Self::Suspended => "suspended",
            Self::Cancelling => "cancelling",
            Self::Compensating => "compensating",
            Self::HandedOff => "handed-off",
            Self::Superseded => "superseded",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether the run has reached a terminal status.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::HandedOff | Self::Superseded | Self::Completed | Self::Failed | Self::Cancelled
        )
    }

    /// Whether the run is in an interrupted, non-executing wait.
    ///
    /// A wait is not a resident state: the entity passivates, and a durable
    /// command resumes it.
    #[must_use]
    pub const fn is_waiting(self) -> bool {
        matches!(
            self,
            Self::WaitingForTimer
                | Self::WaitingForEffect
                | Self::WaitingForApproval
                | Self::WaitingForAuthorization
                | Self::WaitingForReconciliation
        )
    }

    /// Whether this is one of the three waits the durable substrate renders as
    /// its single `WaitingForHuman`.
    ///
    /// See the compatibility note on this type. Slice 1.12 projects exactly this
    /// set onto the A2A `input-required` state.
    #[must_use]
    pub const fn is_waiting_for_human(self) -> bool {
        matches!(
            self,
            Self::WaitingForApproval
                | Self::WaitingForAuthorization
                | Self::WaitingForReconciliation
        )
    }

    /// Whether the run may still perform a bounded loop transition.
    ///
    /// A suspended or cancelling run may not: cancellation fences *new* work
    /// immediately — no further transition commits an effect — even though the
    /// run does not become terminal until its outstanding effects resolve, and
    /// an effect that already reached the dispatch layer still settles
    /// truthfully ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    /// A run waiting for reconciliation may not either: automatic progress
    /// past an effect whose outcome is unknown is exactly what
    /// [specification 11.5](../../../docs/plans/rakka-agent/spec.md) revokes.
    /// A run waiting for an approval or authorization decision is parked the
    /// same way: it may not crank another turn until a principal resolves the
    /// checkpoint gating its effect
    /// ([specification 12](../../../docs/plans/rakka-agent/spec.md)).
    #[must_use]
    pub const fn permits_progress(self) -> bool {
        !self.is_terminal()
            && !matches!(
                self,
                Self::Suspended
                    | Self::Cancelling
                    | Self::WaitingForReconciliation
                    | Self::WaitingForApproval
                    | Self::WaitingForAuthorization
            )
    }
}

impl Display for AgentRunStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// Why a run reached its terminal status.
///
/// Every variant carries a stable code and the facts an operator needs. Budget
/// exhaustion in particular is a *structured* stop
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)): it names the
/// dimension, the limit, and what was consumed, so the top-up exchange of slice
/// 1.9 has something to act on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentRunTerminalReason {
    /// The task accepted the run's typed result.
    ResultAccepted,
    /// The task's deterministic rules refused the run's proposals until its
    /// rejection budget was spent.
    ResultRejectionsExhausted,
    /// The task refused the proposal without making a validation decision.
    TaskRefusedProposal {
        /// The task's stable refusal code.
        code: String,
        /// The task's status when it refused.
        status: AgentTaskStatus,
    },
    /// A newer assignment generation replaced this run.
    Superseded,
    /// A hard budget ceiling was reached.
    BudgetExhausted {
        /// Which ceiling, and what had been consumed.
        exhaustion: AgentBudgetExhaustion,
    },
    /// A durable effect failed and the run could not continue, or the run's
    /// record was too full to commit its next one.
    ///
    /// The second is the code `run-state-too-large`
    /// ([`AGENT_RUN_MATERIALIZED_MAX_BYTES`], issue #266). `effect_id` then
    /// names the first effect the run could not commit, which its record never
    /// held, and `reason`, `attempts` and `max_attempts` are `None`.
    EffectFailed {
        /// The effect that failed, or the one the run could not commit.
        effect_id: AgentEffectId,
        /// Its stable failure code: the pipeline's.
        code: String,
        /// Which decision failed it, when one party decided. Observability
        /// only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<crate::failure::AgentFailureReason>,
        /// Dispatch attempts the failing generation made. Observability
        /// only; `None` on a record written before the field existed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attempts: Option<u32>,
        /// Most attempts the failing generation was allowed. Observability
        /// only; `None` on a record written before the field existed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_attempts: Option<u32>,
    },
    /// An ambiguous effect was closed by an explicitly scheduled compensation
    /// ([specification 12.5](../../../docs/plans/rakka-agent/spec.md)); the run
    /// winds down once the compensation settles.
    EffectCompensated {
        /// The effect whose ambiguous generation was compensated.
        effect_id: AgentEffectId,
        /// The application-defined compensation that was scheduled.
        compensation: AgentCompensationRef,
    },
    /// Cancellation was requested, or the run's own dispatch authority
    /// refused a dispatch because the run's own agent is terminated, which
    /// winds the run down as a cancel under the reason `agent-terminated`
    /// (issue #231).
    CancellationRequested {
        /// A bounded, stable reason.
        reason: String,
    },
    /// The run could not interpret the task's decision, so it stopped rather
    /// than guess.
    UndecodableDecision {
        /// The stable decoding error code.
        code: String,
    },
    /// The run handed its task to another agent, and the target's assignment
    /// was durably accepted ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    /// Recorded only by the handoff-result exchange's settle — never by the
    /// fence, the send, or the receipt — so `HandedOff` is strictly after
    /// durable target acceptance.
    HandedOff {
        /// The handoff that transferred responsibility.
        handoff: crate::identity::AgentHandoffId,
        /// The agent that now owns the task.
        target: AgentId,
    },
}

impl AgentRunTerminalReason {
    /// Whether the reason is an end decided for the run, and not a wind-down
    /// the run entered: its result accepted, its proposal refused or its
    /// rejections spent, its budget spent, a newer generation in its place.
    ///
    /// Such a run ends as soon as it holds no call of its own that an end
    /// must wait for (`end_when_settled`). A wind-down's own reasons (a
    /// cancellation, a failed or compensated effect, a handoff) wait for the
    /// run's proposal and its children as well.
    pub(crate) const fn is_decided_end(&self) -> bool {
        matches!(
            self,
            Self::ResultAccepted
                | Self::Superseded
                | Self::TaskRefusedProposal { .. }
                | Self::ResultRejectionsExhausted
                | Self::BudgetExhausted { .. }
                | Self::UndecodableDecision { .. }
        )
    }

    /// How the run ended, as its answer to the task reports it (issue #254).
    /// `repeatable` counts only for a failed effect: no other end is a failure
    /// a new run could fix.
    pub(crate) fn end_report(&self, repeatable: bool) -> crate::task::AgentRunEndReport {
        let (cause, reason, exhausted) = match self {
            Self::EffectFailed { code, reason, .. } => (Some(code.clone()), reason.clone(), None),
            Self::TaskRefusedProposal { code, .. } | Self::UndecodableDecision { code } => {
                (Some(code.clone()), None, None)
            }
            Self::BudgetExhausted { exhaustion } => (None, None, Some(exhaustion.dimension)),
            _ => (None, None, None),
        };
        crate::task::AgentRunEndReport {
            code: self.code().to_string(),
            cause,
            reason,
            exhausted,
            repeatable: repeatable && matches!(self, Self::EffectFailed { .. }),
        }
    }

    /// The status this reason puts the run in.
    #[must_use]
    pub fn status(&self) -> AgentRunStatus {
        match self {
            Self::ResultAccepted => AgentRunStatus::Completed,
            Self::Superseded => AgentRunStatus::Superseded,
            Self::CancellationRequested { .. } => AgentRunStatus::Cancelled,
            Self::TaskRefusedProposal { status, .. } => match status {
                // The task was cancelled out from under the run, so the run is
                // cancelled too — not failed. The distinction matters to every
                // policy that treats a failure as something to retry.
                AgentTaskStatus::Cancelled => AgentRunStatus::Cancelled,
                // Another run already completed the task, so this one is not the
                // current owner and never will be.
                AgentTaskStatus::Completed => AgentRunStatus::Superseded,
                _ => AgentRunStatus::Failed,
            },
            Self::HandedOff { .. } => AgentRunStatus::HandedOff,
            Self::ResultRejectionsExhausted
            | Self::BudgetExhausted { .. }
            | Self::EffectFailed { .. }
            | Self::EffectCompensated { .. }
            | Self::UndecodableDecision { .. } => AgentRunStatus::Failed,
        }
    }

    /// Stable machine-readable code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::ResultAccepted => "result-accepted",
            Self::ResultRejectionsExhausted => "result-rejections-exhausted",
            Self::TaskRefusedProposal { .. } => "task-refused-proposal",
            Self::Superseded => "superseded",
            Self::BudgetExhausted { .. } => "budget-exhausted",
            Self::EffectFailed { .. } => "effect-failed",
            Self::EffectCompensated { .. } => "effect-compensated",
            Self::CancellationRequested { .. } => "cancellation-requested",
            Self::UndecodableDecision { .. } => "undecodable-decision",
            Self::HandedOff { .. } => "handed-off",
        }
    }
}

/// How far a run has got in handing its escrow back to its task
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// The two steps are two exchanges and they are ordered, because the order is a
/// correctness property rather than a style choice: see
/// [`crate::budget`]. This status is what sequences them across passivation,
/// recovery, and shard movement — the run does not hold the sequence in memory,
/// it reads it back out of its own durable state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentRunSettlementStatus {
    /// The run has not yet reported what it consumed. A live run is always
    /// here: settlement travels only after a known terminal outcome.
    Owed,
    /// The task has recorded the run's consumption. Its escrow is still
    /// outstanding, so the parent is conservatively short of headroom until the
    /// return lands.
    Settled,
    /// The task has released the run's unused escrow. The run owes its parent
    /// nothing further, ever.
    Returned,
}

impl AgentRunSettlementStatus {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Owed => "owed",
            Self::Settled => "settled",
            Self::Returned => "returned",
        }
    }
}

impl Display for AgentRunSettlementStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// The bounded materialized record of one run.
///
/// It holds what the next legal transition needs: the immutable binding to its
/// task, the generation it owns, the typed contract it must satisfy, its status,
/// its loop state, and its terminal reason. It never accumulates: a turn's
/// content leaves the record when the turn is recorded, and resolved effects
/// leave with it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRun {
    /// The task this run serves, fixed for its lifetime
    /// ([specification 6.5](../../../docs/plans/rakka-agent/spec.md)).
    pub binding: AgentRunBinding,
    /// The assignment generation this run owns. A run serves exactly one.
    pub generation: AgentAssignmentGeneration,
    /// The typed contract the run must satisfy.
    pub definition: AgentTaskDefinition,
    /// The task's bounded input.
    pub input: AgentTaskContent,
    /// The run's lifecycle status.
    pub status: AgentRunStatus,
    /// The durable loop state.
    pub loop_state: AgentLoopState,
    /// Why the run reached its terminal status.
    pub terminal_reason: Option<AgentRunTerminalReason>,
    /// How far the run has got in handing its escrow back to its task
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    pub settlement: AgentRunSettlementStatus,
    /// When the run durably accepted its assignment, stamped by the owner that
    /// wrote it.
    pub accepted_at: AgentTimestampMillis,
    /// When the run first reached a terminal status, stamped by the owner that
    /// wrote the terminal transition.
    ///
    /// This is the clock short-term retention is measured from
    /// ([specification 13.2](../../../docs/plans/rakka-agent/spec.md), open
    /// decision 7), and it is deliberately not
    /// [`AgentRunState::updated_at`]: that is the time of the *last accepted*
    /// transition, which for a terminal run keeps moving as settlement and
    /// return commands land, so a deadline measured from it could recede
    /// indefinitely. It is stamped exactly once — the single terminal
    /// transition's already-terminal guard is what keeps a replayed or
    /// re-driven wind-down from moving it.
    ///
    /// `None` on a live run, and on a terminal record written before this
    /// field existed; a retention discharge refuses such a record rather than
    /// guessing a due time from a field that means something else.
    #[serde(default)]
    pub terminal_at: Option<AgentTimestampMillis>,
}

impl AgentRun {
    /// The task this run serves.
    #[must_use]
    pub const fn task(&self) -> &AgentTaskId {
        self.binding.task()
    }

    /// Whether the run is winding down: a terminal reason is recorded, or a
    /// cancellation is in progress.
    ///
    /// This is the predicate `settle_run_disposition` and the decision
    /// stream's `winding-down` wait share, so those two cannot drift apart. A terminal reason is never cleared, so once
    /// true it stays true for the rest of the run — through a rest in
    /// `WaitingForReconciliation` and back.
    pub(crate) fn winding_down(&self) -> bool {
        self.terminal_reason.is_some() || self.status == AgentRunStatus::Cancelling
    }

    /// Whether the run's active clock stands still while the run stays as it
    /// is (issue #257): its status is a wait for a person —
    /// `WaitingForApproval`, `WaitingForAuthorization` or
    /// `WaitingForReconciliation` — or it rests on a fan-in wait
    /// ([`Self::rests_on_fan_in`], issue #336), or it is winding down or has
    /// ended.
    ///
    /// A wait for a person is read from the status alone, by the owner's
    /// ruling, so it stops the clock even while the run's other calls run. A
    /// run that winds down does so until it ends, and an end is final, so
    /// from either the clock stands still for good.
    pub(crate) fn stops_the_active_clock(&self) -> bool {
        matches!(
            self.status,
            AgentRunStatus::WaitingForApproval
                | AgentRunStatus::WaitingForAuthorization
                | AgentRunStatus::WaitingForReconciliation
        ) || self.rests_on_fan_in()
            || self.winding_down()
            || self.status.is_terminal()
    }

    /// Whether the run rests on its fan-in wait and has no work of its own:
    /// its phase is `AwaitingChildren`, its closed group is unresolved, and
    /// none of its turn's effects is out (issue #336).
    ///
    /// Each part is needed. A run awaiting its handoff's answer rests in the
    /// same phase, and stays timed. While a call of the turn is out the
    /// phase is `AwaitingTools` ([`turn_rest`]), though the group waits too,
    /// and the run is at work. And a goal evaluation requested during the
    /// wait leaves the phase as it is, though it is the turn's work, as one
    /// requested before the wait is. A memory promotion or a claim append
    /// still out is outside the turn, a copy of work already done, and
    /// leaves the run at rest.
    ///
    /// The group may hold delegated agents, workflows or both, and the rule
    /// is the same for each.
    fn rests_on_fan_in(&self) -> bool {
        self.loop_state.phase() == AgentLoopPhase::AwaitingChildren
            && self.loop_state.awaits_fan_in()
            && !self.loop_state.awaits_turn_effect()
    }

    /// The run's ledger as its time limits read it: with its active clock
    /// standing still when the run rests where one does
    /// ([`Self::stops_the_active_clock`]), whatever the record says.
    ///
    /// The two differ only on a record a build before issue #336 wrote,
    /// which left the clock running over a fan-in wait. The run has rested
    /// there since that write, the clock's last count, so nothing after the
    /// count is active time. The run's next write puts the record right
    /// ([`count_active_time`]).
    fn timed_budget(&self) -> AgentRunBudget {
        let mut budget = *self.loop_state.budget();
        if self.stops_the_active_clock() {
            budget.hold_active_clock();
        }
        budget
    }

    /// Whether a time limit can end the run where it rests (issue #257): it
    /// has not ended, is not winding down ([`Self::winding_down`]), is not
    /// resting on its result proposal, and is not awaiting the answer to a
    /// handoff whose send has left the run.
    ///
    /// A run resting on its proposal has done its work, and its task is
    /// deciding. A run whose handoff's send has left it has offered its task
    /// to another agent, and that agent's answer decides: the task recorded
    /// the transfer, or the send is out, in flight or of unknown outcome,
    /// and the target has not answered
    /// ([`AgentLoopState::awaits_handoff_sent_out`]). Ended there, the run
    /// would hold a handoff its target could still accept. Either way the
    /// active clock still runs; only a time limit holds back. If the task
    /// sends the run back to work, or the target refuses the handoff, the
    /// next turn's charge checks both limits and ends it there if it is
    /// over. A run that is winding down already has its end, or a cancel's,
    /// and keeps it.
    ///
    /// A handoff whose send has not left the run, waiting behind its
    /// approval or authorization or for room, is ended like any unsent
    /// call: no target can accept it, so the end cancels the send where it
    /// stands, settles the handoff `Failed` and closes its gate.
    ///
    /// `fire_checkpoint_timers` ends a run past either limit only when this
    /// holds, and the operational snapshot reports the instant a time limit
    /// ends the run only when it holds ([`Self::time_limit_at`]), so the
    /// snapshot reports every time limit the fire acts on and none it skips,
    /// as it does for the checkpoint deadlines (issue #127).
    pub(crate) fn time_limit_acts(&self) -> bool {
        !self.status.is_terminal()
            && !self.winding_down()
            && self.loop_state.proposal().is_none()
            && !self.loop_state.awaits_handoff_sent_out()
    }

    /// The instant a time limit will end the run if nothing changes, or
    /// `None` (issue #257): the earlier of its elapsed deadline and its
    /// active end ([`AgentRunBudget::time_limit_at`]) while a time
    /// limit can end it ([`Self::time_limit_acts`]), and `None` otherwise.
    ///
    /// While the run waits for a person, or rests on a fan-in wait, its
    /// active clock stands still, so this is the instant its elapsed limit
    /// ends it, or `None` without one.
    /// The one exception is a run whose clock stopped after it crossed its
    /// active limit: it reports the earlier of the instant it crossed, which
    /// is already due, and its elapsed deadline.
    pub(crate) fn time_limit_at(&self) -> Option<AgentTimestampMillis> {
        if self.time_limit_acts() {
            self.timed_budget().time_limit_at()
        } else {
            None
        }
    }

    /// Whether a command that found the run on a wait it can be resumed
    /// from has resumed it: a wait of its phase, or a park that alone held
    /// it ([`Self::held_by_its_park_alone`]). It is asked of the run as the
    /// command's settle pass left it. A `run-resume` segment closes on it,
    /// and from a park on what the command resolved as well.
    ///
    /// A run that has ended has left its wait. A live run has resumed when
    /// nothing holds it, and any of five things does:
    ///
    /// - its phase is a wait on an effect or on its children;
    /// - its status is a wait: a dispatch wait, an approval or an
    ///   authorization, a reconciliation park;
    /// - it is parked on a top-up request;
    /// - it waits for room under the cap on what it may hold
    ///   ([`Self::waits_for_room`], issue #257). A model's result that
    ///   leaves its turn waiting for a memory write to come back is at a
    ///   phase that is no wait, under `Running`, as a top-up park is, and
    ///   the run has not gone on;
    /// - it was winding down before the loop could take a step in this
    ///   pass (`was_winding_down`): the command found it so, or the
    ///   command's own transition began the wind-down, as a cancellation
    ///   does and an answer that schedules a compensation. A run that is
    ///   winding down commits no new work, so nothing short of its end
    ///   resumes it.
    ///
    /// The phase alone used to be asked (issue #191). A fan-in wait resolved
    /// on a parked run moves the phase off its wait and leaves the run
    /// parked, and so does a model's result on one. A turn that ends on a
    /// top-up request is at a phase that is no wait, under `Running`. A
    /// model's result taken by a cancelled run moves its phase and nothing
    /// else. The phase called each of those a resume.
    ///
    /// Two things are no hold. A proposal that awaits its task's decision
    /// never was one. And a wind-down that came after the run went on
    /// within the pass is none, whatever its reason: a run whose result is
    /// accepted while it still holds a call, and one whose proposal its
    /// task refuses because the task was cancelled, each went on to that
    /// end and wait only to reach it.
    pub(crate) fn has_resumed(&self, was_winding_down: bool) -> bool {
        if self.status.is_terminal() {
            return true;
        }
        !(was_winding_down
            || self.loop_state.phase().is_waiting()
            || self.status.is_waiting()
            || self.loop_state.pending_top_up().is_some()
            || self.waits_for_room())
    }

    /// Whether the run may perform another bounded loop transition right now.
    ///
    /// This is the authoritative crank condition, and it is deliberately a
    /// property of the *run* rather than of the phase alone: a
    /// `DecidingContinuation` that has already proposed its result is waiting for
    /// the task's decision, and a run that is cancelling may not dispatch
    /// anything further however executable its phase looks.
    #[must_use]
    pub fn can_advance(&self) -> bool {
        self.status.permits_progress() && self.loop_would_step()
    }

    /// Whether the loop would take a step from where the run stands, were
    /// its status to permit one: the half of [`Self::can_advance`] that is
    /// not the status.
    ///
    /// A step from `PreparingContext` or `EvaluatingModelOutput` that would
    /// commit more effects than the run may hold is not taken: the run waits
    /// for room ([`Self::waits_for_room`], issue #257). Committing past the
    /// cap would fail the whole transition, and the settle pass with it, on
    /// every pass until something came back. Waiting writes nothing, and the
    /// rest of the pass goes on: the send step still sends what is waiting,
    /// so a memory write never sent goes out, and the result that makes room
    /// starts the pass that takes the step.
    fn loop_would_step(&self) -> bool {
        if self.loop_state.pending_top_up().is_some() {
            // The run exhausted a ceiling and is parked on a top-up request. It
            // may not crank until the parent's grant relieves it or the run
            // fails: cranking now would re-hit the same ceiling, or worse,
            // proceed on budget it does not hold
            // ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
            return false;
        }
        match self.loop_state.phase() {
            AgentLoopPhase::PreparingContext | AgentLoopPhase::EvaluatingModelOutput => {
                !self.waits_for_room()
            }
            AgentLoopPhase::RecordingTurn => true,
            AgentLoopPhase::DecidingContinuation => self.loop_state.proposal().is_none(),
            AgentLoopPhase::AwaitingModel
            | AgentLoopPhase::AwaitingTools
            | AgentLoopPhase::AwaitingChildren
            | AgentLoopPhase::Suspended
            | AgentLoopPhase::Complete => false,
        }
    }

    /// Whether the loop's next step would commit more effects than the run
    /// may hold, [`AGENT_RUN_MAX_PENDING_EFFECTS`], so the run waits for room
    /// (issue #257).
    ///
    /// What the run holds is every effect that is `Pending` or `Ready`, of
    /// every kind: the count the cap bounds. At `PreparingContext` the step
    /// commits one model call, so the run waits while it holds the cap or
    /// more. At `EvaluatingModelOutput` the step commits the turn's calls, so
    /// the run waits while what it holds, plus the tool calls the model
    /// asked for, is more than the cap. It counts the calls asked for, not
    /// the effects they will become: a call the turn refuses commits none, so
    /// a turn may wait a little longer than it needs to, and never too
    /// little. A turn asks for at most as many calls as the cap, so a run
    /// that holds nothing never waits. It is false at every other phase.
    ///
    /// What fills the cap comes back without the loop taking a step: it is
    /// out, or waits for a slot that frees as calls come back, or waits
    /// behind a gate a person answers. So a memory write behind its gate can
    /// make a large turn wait for a person.
    fn waits_for_room(&self) -> bool {
        // "A run that holds nothing never waits" needs a turn to fit the cap.
        const _: () =
            assert!(crate::model::AGENT_MODEL_MAX_TOOL_CALLS <= AGENT_RUN_MAX_PENDING_EFFECTS);
        let held = self.loop_state.outstanding_effects().count();
        match self.loop_state.phase() {
            AgentLoopPhase::PreparingContext => held >= AGENT_RUN_MAX_PENDING_EFFECTS,
            AgentLoopPhase::EvaluatingModelOutput => {
                let asked = self
                    .loop_state
                    .pending_turn()
                    .map_or(0, |turn| turn.tool_calls.len());
                held.saturating_add(asked) > AGENT_RUN_MAX_PENDING_EFFECTS
            }
            _ => false,
        }
    }

    /// Whether a reconciliation park is all that holds the run: it is
    /// `WaitingForReconciliation`, it is not winding down, and with the park
    /// taken away the loop would take a step.
    ///
    /// The answer that takes the park away from such a run sets it going. It
    /// finds the run at a phase that is no wait, and the `run-resume`
    /// segment's timer, which started only on a wait of the phase, starts
    /// here for it too (issue #193).
    ///
    /// Four parked runs are held by more than their park, and are not
    /// asked for. One that stands on its proposal: the answer leaves it
    /// where it does nothing until its task decides. One that also asks for
    /// a top-up: its task's reply ends that hold, on whichever pass carries
    /// the request. One that waits for room under the cap
    /// ([`Self::waits_for_room`]): the result that makes room ends that
    /// hold. And one that is winding down, which nothing sets going.
    pub(crate) fn held_by_its_park_alone(&self) -> bool {
        self.status == AgentRunStatus::WaitingForReconciliation
            && !self.winding_down()
            && self.loop_would_step()
    }

    /// Whether the record holds a turn that is over but was never rested:
    /// the phase says `AwaitingTools`, yet no effect of the turn is
    /// outstanding or ambiguous, and the run is neither winding down nor
    /// parked on a wait that must resolve first.
    ///
    /// A binary before gap slice 3 counted a memory promotion or a claim
    /// append among the effects a turn awaited, so a run whose last tool
    /// result landed while one was outstanding was left exactly here — with
    /// [`Self::can_advance`] false and nothing that would ever rest it
    /// ([`AgentLoopState::awaits_turn_effect`]). The settle pass repairs
    /// such a record on the first pass that touches it, resting the turn
    /// exactly as the tool arm would have, so a record wedged under the old
    /// binary heals on its next settle whether or not any further effect
    /// outcome arrives.
    ///
    /// It is also how a turn held for a goal evaluation or a workflow cancel
    /// is rested. Both are counted among the effects a turn awaits, so the
    /// turn's last tool result does not rest it while one is out, and
    /// neither's own outcome rests anything: the settle pass that follows
    /// the outcome finds the shape here. For every other kind the shape is
    /// unreachable under the fixed transitions, because the arm that
    /// resolves the turn's last effect rests the turn.
    ///
    /// The status must permit progress. An approval or authorization wait
    /// does not, and one whose gate has closed is released before this is
    /// asked (issue #166).
    ///
    /// The guard is the arms' own (`rest_turn_if_settled`): an effect of
    /// the turn that is out holds it, and so does an ambiguous one, which is
    /// left to its reconciliation decision — resting the turn early and then
    /// authorizing a new generation would leave a resting turn with an
    /// effect in flight. The arms asked only the first half until issue
    /// #189.
    #[must_use]
    pub fn needs_turn_rest(&self) -> bool {
        self.status.permits_progress()
            && self.terminal_reason.is_none()
            && self.loop_state.pending_top_up().is_none()
            && self.loop_state.phase() == AgentLoopPhase::AwaitingTools
            && !self.loop_state.has_unsettled_turn_effect()
    }

    /// Whether the record holds a turn that was rested over a call of its
    /// own: the phase says the turn is over, or waits only for its children,
    /// yet a call that turn made, whose outcome moves the run, is out or has
    /// an unknown outcome.
    ///
    /// A binary before issue #189 rested a turn when the last call that was
    /// *out* came back, with another call of the turn still unknown. Such a
    /// record stays as it is until a person answers the unknown call, so the
    /// settle pass opens its turn again on the first pass that touches it
    /// ([`reopen_rested_turn`]). Left rested, an answer of "never executed"
    /// would send the call again and the loop would record the turn without
    /// waiting for it.
    ///
    /// Under this binary the shape is not written. The turn commits every
    /// call of these kinds it holds, and none of the arms that take their
    /// outcomes rests the turn while another is out or unknown.
    ///
    /// It asks only the kinds whose own arm rests the turn when the call
    /// comes back ([`AgentRunEffectKind::moves_the_run`]), so the turn it
    /// opens is one that will be rested. A goal evaluation or a workflow
    /// cancel may be committed at any rest, and one out or unknown there is
    /// no turn to open.
    ///
    /// And it asks only a call of the turn the run is on. Where that binary
    /// had already recorded a turn without one of its calls, the run is on a
    /// later turn with the call out, and that turn is not held for it: the
    /// record goes on as it did under the binary that left it.
    ///
    /// A run that has ended or is winding down is not asked: neither records
    /// a turn.
    pub(crate) fn needs_turn_reopen(&self) -> bool {
        !self.status.is_terminal()
            && !self.winding_down()
            && matches!(
                self.loop_state.phase(),
                AgentLoopPhase::RecordingTurn | AgentLoopPhase::AwaitingChildren
            )
            && self.loop_state.has_unsettled_call_of_this_turn()
    }

    /// Whether the loop state holds `effect_id` and the effect is one that
    /// runs outside the turn (a memory promotion or a claim append).
    ///
    /// It reads only the effect, never the status, so it answers the same on
    /// a live run and on one that has ended; the callers decide what a
    /// terminal status means.
    pub(crate) fn holds_outside_the_turn_effect(&self, effect_id: &AgentEffectId) -> bool {
        self.loop_state
            .effects()
            .iter()
            .any(|effect| &effect.effect_id == effect_id && effect.kind().outside_the_turn())
    }

    /// Whether the run's checkpoint timer sweep acts on `checkpoint`.
    ///
    /// A waiting checkpoint is swept on a live run. On a run that has ended,
    /// only one bound to an effect held outside the turn (a memory promotion
    /// or a claim append) is. Expiring any other would apply a failure to an
    /// effect of a run that already ended, so the sweep leaves it alone. The
    /// run's end closes every other approval and authorization; a
    /// reconciliation checkpoint parked on a call of another kind is not
    /// closed, and an ended run can still hold one.
    ///
    /// Nor is a gate that gates nothing swept, on a run that is winding down
    /// or has ended ([`Self::strands`]): its expiry would fail a call that
    /// was cancelled. A record an older binary wrote can hold one until the
    /// settle pass closes it.
    ///
    /// `fire_checkpoint_timers` and the operational snapshot's `next_wake`
    /// both read this one predicate, so the snapshot never reports a deadline
    /// the sweep skips (issue #127).
    pub(crate) fn timer_sweep_acts_on(&self, checkpoint: &AgentCheckpoint) -> bool {
        checkpoint.status.is_waiting()
            && !self.strands(checkpoint)
            && (!self.status.is_terminal()
                || self.holds_outside_the_turn_effect(&checkpoint.bound_effect.effect_id))
    }

    /// Whether the record is parked in reconciliation with nothing left to
    /// reconcile.
    ///
    /// A binary before issue #131 left a live run here when its park was
    /// answered and the answer wrote no status: a memory promotion or a
    /// claim append confirmed or abandoned, or a tool call confirmed while
    /// another effect of its turn was out. `WaitingForReconciliation` does
    /// not permit progress, so such a run takes no loop transition, and one
    /// with nothing in flight never would again.
    ///
    /// The settle pass repairs such a record on the first pass that touches
    /// it, with `settle_run_disposition`, which is the transition the answer
    /// should have ended in. Under the fixed transitions the shape is
    /// unreachable: every transition that can end a park ends in that
    /// function.
    pub(crate) fn needs_unpark(&self) -> bool {
        self.status == AgentRunStatus::WaitingForReconciliation
            && !self.loop_state.has_indeterminate_effect()
    }

    /// Whether the record's end was decided, it has not ended, and it holds
    /// no call an end waits for
    /// ([`AgentLoopState::holds_call_an_end_waits_for`]).
    ///
    /// A run whose end is decided while it still holds a call it sent waits
    /// for that call, and the transition that settles the last one ends the
    /// run (`end_when_settled`, `settle_run_disposition`). Under this binary
    /// the shape is therefore unreachable. A binary before issues #123, #172
    /// and #173 leaves it, in a mixed deployment: it takes the call's result
    /// and then goes on waiting, as its wind-down waits, for the run's
    /// children, or for a memory promotion or a claim append that is still
    /// out. None of those holds a decided end.
    ///
    /// The settle pass ends such a record on the first pass that touches it,
    /// with `settle_run_disposition`.
    pub(crate) fn needs_decided_end(&self) -> bool {
        !self.status.is_terminal()
            && self
                .terminal_reason
                .as_ref()
                .is_some_and(AgentRunTerminalReason::is_decided_end)
            && !self.loop_state.holds_call_an_end_waits_for()
    }

    /// Whether the record is winding down, has not ended, and is not at a
    /// wind-down's rest: its status permits the loop a step, or it holds a
    /// call it committed and never sent, which the wind-down fence cancels
    /// ([`AgentLoopState::holds_unsent_call_the_fence_cancels`]).
    ///
    /// A run that is winding down takes no step of the loop, and sends no
    /// call but the kinds its fence exempts. Every transition that begins a
    /// wind-down runs the fence and leaves the run `Cancelling` or parked,
    /// and none that follows writes a status that permits progress, so under
    /// this binary the shape is unreachable. A binary before issues #123,
    /// #172 and #173 leaves it in two ways:
    /// - It read a task's rejection against the status alone, so a cancelled
    ///   run parked on an unknown outcome, which is
    ///   `WaitingForReconciliation` and not `Cancelling`, began a new turn.
    /// - It set a run `Running` when its top-up was granted, whatever the
    ///   run then waited on (`apply_top_up_grant`).
    ///
    /// Either way the loop's next step committed the turn's next calls on a
    /// run that was winding down: its model call, or at its tool turn the
    /// tool calls. The flush hands such a run's calls to the sink only for
    /// the kinds the fence exempts, and no fence ran after they were
    /// committed. So they stayed `Pending` for good, and the wind-down
    /// waited for them for good: `WaitingForEffect`, and `Cancelling` once
    /// whatever else it waited for was known.
    ///
    /// The settle pass repairs such a record on the first pass that touches
    /// it, before the loop can take a step: it runs the fence and re-runs
    /// the disposition, which leaves the run `Cancelling` or parked, or ends
    /// it. A record caught between that binary's two writes, with the status
    /// written and the call not yet committed, commits nothing. Nothing is
    /// lost by the fence: the call is one no flush would send.
    ///
    /// A live run that is not winding down is never asked: an unsent call is
    /// its next dispatch, or waits behind its gate. Nor is a run that has
    /// ended.
    pub(crate) fn needs_wind_down_rest(&self) -> bool {
        !self.status.is_terminal()
            && self.winding_down()
            && (self.status.permits_progress()
                || self.loop_state.holds_unsent_call_the_fence_cancels())
    }

    /// Whether the record is live, holds an effect whose outcome is unknown,
    /// and is not parked on it.
    ///
    /// An effect whose outcome is unknown parks its run in
    /// `WaitingForReconciliation` until the outcome is answered, and the loop
    /// takes no step there (`settle_run_disposition`). Every transition
    /// that can leave a run holding such an effect, or set going a run that
    /// holds one, ends in that function, so under this binary the shape is
    /// unreachable. A binary before issue #186 leaves it: a task's rejection
    /// of the run's proposal and a fan-in wait's deadline each wrote
    /// `Running` over the park, and the run's next step prepared a turn and
    /// sent its model call.
    ///
    /// The settle pass parks such a record on the first pass that touches
    /// it, before the loop's step, with `settle_run_disposition`. The park
    /// holds the loop and recalls nothing: a call that binary committed past
    /// the park is sent if it was not yet, a call it sent stays sent, and
    /// the result of either is taken as on any parked run.
    ///
    /// A run that is winding down is never asked. Where its status permits
    /// the loop a step it has a repair of its own
    /// ([`Self::needs_wind_down_rest`]), and where it does not the loop takes
    /// none. Under which status it then waits is the disposition's to say:
    /// a run whose end was decided is not parked by a memory promotion or a
    /// claim append whose outcome is unknown.
    pub(crate) fn needs_park(&self) -> bool {
        !self.status.is_terminal()
            && !self.winding_down()
            && self.status != AgentRunStatus::WaitingForReconciliation
            && self.loop_state.has_indeterminate_effect()
    }

    /// Whether the record is on an approval or authorization wait that no
    /// waiting gate of that kind holds.
    ///
    /// A grant recomputes the wait. A gate that closes any other way, denied
    /// or expired, fails its effect, and where the run survives that failure
    /// the wait stayed. Two such are a goal evaluation's gate that held a
    /// turn, and the gated send or start of a fan-out member whose turn is
    /// held for a goal evaluation.
    /// Neither wait permits progress, so the settle pass could not rest the
    /// turn ([`Self::needs_turn_rest`]), and a run with nothing in flight
    /// took no transition again (issue #166).
    ///
    /// `settle_run_disposition` releases such a wait, in the transition
    /// that closes the gate. A record a binary before issue #166 left on one
    /// is repaired by the same function on the first settle pass that
    /// touches it.
    ///
    /// The gates asked are the turn's, the same ones the dispatch wait is
    /// read from (`AgentLoopState::turn_gate_waits`): every waiting gate of
    /// the status's own kind but one on an effect held outside the turn (a
    /// memory promotion or a claim append), which is never the run's wait.
    /// The question is asked of that kind alone, and not of the wait the
    /// gates add up to: an approval is reported ahead of an authorization,
    /// so a run on an authorization's wait with an approval opened beside it
    /// would look unheld, be released to the same status, and be written
    /// again at every step of every settle pass.
    pub(crate) fn needs_gate_wait_release(&self) -> bool {
        let kind = match self.status {
            AgentRunStatus::WaitingForApproval => AgentCheckpointKind::Approval,
            AgentRunStatus::WaitingForAuthorization => AgentCheckpointKind::SecurityAuthorization,
            _ => return false,
        };
        !self.loop_state.turn_gate_waits(kind)
    }

    /// Whether a run that is winding down, or has ended, holds an approval or
    /// an authorization that still waits and that no decision can be applied
    /// to ([`AgentLoopState::close_stranded_gates`]).
    ///
    /// A binary before issue #133 left one in two ways. Its wind-down fence
    /// cancelled a gated call that had not been sent and left the call's
    /// gate waiting, through the wind-down and past the run's end. And a run
    /// that ended without winding down (its result accepted, its budget
    /// spent) ran no fence, so it kept a goal evaluation `Pending` behind a
    /// gate an ended run refuses every decision for.
    ///
    /// The settle pass repairs such a record on the first pass that touches
    /// it, with `close_what_nothing_can_answer`, which on an ended run
    /// records nothing and leaves `updated_at` where it was. Under the fixed
    /// transitions the shape is unreachable: the fence closes the gate of
    /// each call it cancels, and every end runs the fence.
    ///
    /// A live run that is not winding down is never asked. Nothing leaves
    /// such a gate on one, and its gate is its wait.
    pub(crate) fn needs_gate_close(&self) -> bool {
        self.loop_state
            .open_checkpoints()
            .iter()
            .any(|checkpoint| self.strands(checkpoint))
    }

    /// Whether `checkpoint` is one [`Self::needs_gate_close`] asks about: a
    /// waiting approval or authorization, on a run that is winding down or
    /// has ended, that no decision can be applied to.
    ///
    /// The settle pass closes it. A decision or a checkpoint timer can reach
    /// the record first, since a command's own transition runs before the
    /// pass that follows it, and neither may act on such a gate: a grant
    /// would be stored for a cancelled call, and a denial or an expiry would
    /// rewrite the cancelled call as failed. So the decision door refuses a
    /// decision for it as one for a closed checkpoint, and the timer sweep
    /// and the snapshot's `next_wake` leave it out, by this one predicate.
    /// Neither writes anything; the pass still does the closing.
    pub(crate) fn strands(&self, checkpoint: &AgentCheckpoint) -> bool {
        let ended = self.status.is_terminal();
        (ended || self.winding_down()) && self.loop_state.strands(checkpoint, ended)
    }

    /// Whether the record holds a park a binary before issue #106 left
    /// unresolvable:
    /// - a live run whose handoff cell the task already answered while the
    ///   cell's send stayed `Indeterminate`, because the old notice path left
    ///   the effect parked;
    /// - a live run holding an `Indeterminate` effect with no reconciliation
    ///   checkpoint bound to its generation, because the old exhausted-send
    ///   path opened none;
    /// - an ended run holding an `Indeterminate` effect held outside the turn
    ///   (a memory promotion or a claim append) with no reconciliation
    ///   checkpoint, because a binary before issue #120 left an ended run's
    ///   park checkpoint-less, and a replica of that binary still does while
    ///   a roll is in flight. On an ended run it reads nothing else: its
    ///   handoff cell is settled by construction, and any other kind of
    ///   parked effect is left as it is.
    ///
    /// Under the fixed transitions neither live shape is reachable: every
    /// transition that parks a live run's effect opens its checkpoint, and
    /// every notice settles a parked send. The settle pass repairs such a
    /// record on the first pass that touches it (`repair_park`), as the gap
    /// slice 3 repair rests an unrested turn.
    pub(crate) fn needs_park_repair(&self) -> bool {
        if self.status.is_terminal() {
            return self.parks_owed_a_checkpoint().next().is_some();
        }
        self.loop_state.indeterminate_effects().any(|effect| {
            handoff_send(&self.loop_state, &effect.effect_id) == HandoffSend::ResolvedByTask
        }) || self.parks_owed_a_checkpoint().next().is_some()
    }

    /// The `Indeterminate` effects owed a reconciliation checkpoint they do
    /// not hold: the one list both [`Self::needs_park_repair`] and
    /// `repair_park` read, so the gate and the action cannot drift apart.
    ///
    /// A live run is owed one for every such effect. An ended run is owed one
    /// only for an effect held outside the turn (a memory promotion or a
    /// claim append); a parked compensation, workflow cancel or handoff send
    /// on an ended run is left without one, because its checkpoint would
    /// advertise decisions the ended run refuses.
    fn parks_owed_a_checkpoint(&self) -> impl Iterator<Item = &AgentRunEffect> {
        let ended = self.status.is_terminal();
        self.loop_state
            .indeterminate_effects()
            .filter(move |effect| {
                (!ended || effect.kind().outside_the_turn())
                    && !has_reconciliation_checkpoint(&self.loop_state, effect)
            })
    }

    /// Serialized size of the materialized record, in bytes.
    #[must_use]
    pub fn materialized_size_bytes(&self) -> usize {
        serde_json::to_vec(self)
            .map(|bytes| bytes.len())
            .unwrap_or(0)
    }

    /// Rejects a record that exceeds its bounds, keeping `reserve` bytes below
    /// the materialized maximum.
    ///
    /// Accepting the assignment asks this, and nothing after it does. The two
    /// steps that start new work ask [`Self::check_new_work`]. A transition
    /// that records work already done, such as a result, an unknown outcome or
    /// a proposal, asks neither: a refusal would repeat on every retry and
    /// leave the run stuck.
    fn check_bounds(&self, reserve: usize) -> AgentRunResult<()> {
        let bytes = self.materialized_size_bytes();
        let maximum = AGENT_RUN_MATERIALIZED_MAX_BYTES.saturating_sub(reserve);
        if bytes > maximum {
            return Err(AgentRunError::MaterializedStateTooLarge { bytes, maximum });
        }
        Ok(())
    }

    /// Refuses `run-state-too-large` unless the record, less what it only owes
    /// ([`Self::new_work_measure`]), fits within
    /// [`AGENT_RUN_MATERIALIZED_MAX_BYTES`] (issue #266).
    ///
    /// A step that commits a call ends with it: preparing a turn, which
    /// commits its model call, and evaluating the model's output, when that
    /// commits any. `advance_loop` fails the run whose step it refuses
    /// (`fail_full_run`).
    ///
    /// The whole record is measured first, and one that fits whole passes, so
    /// the copy the new-work measure makes is made only near the limit.
    fn check_new_work(&self) -> AgentRunResult<()> {
        let maximum = AGENT_RUN_MATERIALIZED_MAX_BYTES;
        if self.materialized_size_bytes() <= maximum {
            return Ok(());
        }
        let bytes = self.new_work_measure();
        if bytes > maximum {
            return Err(AgentRunError::MaterializedStateTooLarge { bytes, maximum });
        }
        Ok(())
    }

    /// The record's serialized size as if every owed decision event and every
    /// owed session entry had been flushed (issue #266).
    ///
    /// Both leave by themselves once their sink or store answers, so counting
    /// them would fail a run over an outage. A copy is measured with both
    /// outboxes emptied through the calls a flush makes, as
    /// [`Self::room_measure`] does for the decision events alone.
    fn new_work_measure(&self) -> usize {
        let mut flushed = self.clone();
        let decisions: Vec<AgentOperationId> = self
            .loop_state
            .decision_outbox()
            .iter()
            .map(|event| event.operation_id.clone())
            .collect();
        flushed.loop_state.clear_flushed_decisions(&decisions);
        let entries: Vec<MemoryOperationId> = self
            .loop_state
            .session_outbox()
            .iter()
            .map(|entry| entry.operation_id.clone())
            .collect();
        flushed.loop_state.clear_flushed_session_entries(&entries);
        flushed.materialized_size_bytes()
    }

    /// The record's serialized size as the room check measures it: as if
    /// every owed decision event had been flushed (issue #259, design §3).
    ///
    /// The growth reserve already holds room for a full decision outbox, so
    /// counting the owed events again would let a sink outage refuse writes.
    /// A copy is measured with its outbox emptied through the same call a
    /// flush makes, rather than the events' bytes subtracted: the record
    /// omits the outbox's field when it is empty, so a subtraction would
    /// still count the field's name. Every other part of the record counts.
    pub(crate) fn room_measure(&self) -> usize {
        let owed: Vec<AgentOperationId> = self
            .loop_state
            .decision_outbox()
            .iter()
            .map(|event| event.operation_id.clone())
            .collect();
        if owed.is_empty() {
            return self.materialized_size_bytes();
        }
        let mut flushed = self.clone();
        flushed.loop_state.clear_flushed_decisions(&owed);
        flushed.materialized_size_bytes()
    }

    /// Refuses `run-state-no-room` unless the record, less its owed decision
    /// events ([`Self::room_measure`]), plus the growth its unfinished writes
    /// can still bring ([`Self::pending_growth`]) fits within
    /// [`AGENT_RUN_MATERIALIZED_MAX_BYTES`] less
    /// [`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`] (issue #259, design §3).
    ///
    /// A memory promotion, a claim append and a goal evaluation each end
    /// their command with it, and so does a person's escalation of such a
    /// write's checkpoint (Amendment A7). A live run and an ended one are
    /// held to the same bound. The reserve is for an ordinary turn and a full
    /// outbox; the growth of unfinished writes is counted here instead, so
    /// every accepted command leaves the record room for all of it.
    fn check_room(&self) -> AgentRunResult<()> {
        let bytes = self.room_measure().saturating_add(self.pending_growth());
        let maximum =
            AGENT_RUN_MATERIALIZED_MAX_BYTES.saturating_sub(AGENT_RUN_STATE_GROWTH_RESERVE_BYTES);
        if bytes > maximum {
            return Err(AgentRunError::NoRoom { bytes, maximum });
        }
        Ok(())
    }

    /// The bytes the interception door may commit to this turn's delegations
    /// and workflow invocations: what the record has left below
    /// [`AGENT_RUN_MATERIALIZED_MAX_BYTES`], less the owed decision outbox's
    /// bound.
    ///
    /// The door prices its commits against the materialized bound, not
    /// against the growth reserve, so the outbox's share of the reserve does
    /// not protect it here. The seal commits a transition's decision events
    /// after the size check, so a turn that spent the record up to the
    /// materialized bound would leave the record over it once its events
    /// landed. No step is refused for owed events ([`Self::check_new_work`]),
    /// but holding [`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`] back keeps a record
    /// with a full outbox within the bound, whatever the door commits.
    ///
    /// The growth of unfinished memory writes ([`Self::pending_growth`]) is
    /// held back too: a turn's delegations must not spend the room an
    /// unfinished write's growth was counted on, or the write could finish
    /// into a record with no room left for it (issue #259).
    fn coordination_door_headroom(&self) -> usize {
        AGENT_RUN_MATERIALIZED_MAX_BYTES
            .saturating_sub(AGENT_RUN_DECISION_OUTBOX_MAX_BYTES)
            .saturating_sub(self.materialized_size_bytes())
            .saturating_sub(self.pending_growth())
    }

    /// The most bytes one held write can still add to this record before it
    /// finishes (issue #259, Amendment A1): 0 for any effect but a memory
    /// promotion, a claim append or a goal evaluation.
    ///
    /// It is computed from the record alone, without running a transition,
    /// as a sum over the write's pieces:
    ///
    /// > growth(e) = Σ over its pieces of max(0, widest(piece) − now(piece))
    ///
    /// - the effect entry;
    /// - the grant of its current generation, and its gate checkpoint, both
    ///   only when `gate_kind()` is some;
    /// - its reconciliation checkpoint, counted for every write, since any
    ///   write can be parked whatever its safety class;
    /// - the pending-checkpoint pointer, when it names one of these;
    /// - for an evaluation, the goal-evaluation cell.
    ///
    /// `now(piece)` is the piece's serialized bytes as the record holds it,
    /// or 0 if it is absent; an absent checkpoint or grant counts its list
    /// separator with its widest form, and an absent pointer or cell
    /// replaces a `null`, so either is counted 4 bytes over. A write holds at most one gate, one grant
    /// (Amendment A4) and one reconciliation checkpoint, so each is matched
    /// by the write and its kind, its current generation's first.
    /// Saturation is per piece, so a piece larger now than its widest form,
    /// such as a cell an earlier evaluation left, hides no other piece's
    /// growth. `widest(piece)` is the piece's serialized bytes in the widest
    /// state the write can still reach, built every time with the
    /// constructors the run itself uses:
    ///
    /// - **The effect entry** at the widest generation its keys derive at,
    ///   its idempotency and external keys re-derived there, `indeterminate`,
    ///   every count, fence and stamp at its widest figure, the widest code,
    ///   reason and unknown-outcome evidence, and its current telemetry in
    ///   full plus [`crate::observability::AGENT_TELEMETRY_MAX_SPAN_LINKS`]
    ///   superseded-generation links.
    /// - **A checkpoint** as [`open_effect_checkpoint`] opens it for that
    ///   effect, with both deadlines and the escalation target at their
    ///   widest, `escalated` by the SLA timer. A checkpoint the record already
    ///   holds is also widened from its own clone, `escalated` with its
    ///   stamps at their widest, which keeps its decision keys and decision
    ///   as they are: a submitted escalation is not reserved, it is checked
    ///   for room when it arrives (Amendment A7). The larger of the two
    ///   counts. A gate holds no decision key: an approval or a denial drops
    ///   it in the same transition. One gate, one grant and one
    ///   reconciliation checkpoint are counted together, though a write never
    ///   holds all three at once.
    /// - **The grant** that approving the widest gate issues.
    /// - **The cell** holding a record at
    ///   [`crate::evaluation::AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES`], with
    ///   its exchange id at the widest generation, its stamp at its widest,
    ///   `reported` at `false` and its refusal at its widest.
    ///
    /// Known strings count as they serialize, so their escaping is exact:
    /// the effect's identifiers, request, external key and credential
    /// binding, the run's scope, task and goal, and the loop state's
    /// telemetry. A string not yet known counts at its limit, filled with
    /// the character whose JSON escape is longest among those its validator
    /// accepts:
    ///
    /// | String | Limit | Filler | Widest serialized |
    /// |---|---|---|---|
    /// | effect's `last_error_code` | 512 serialized bytes ([`bounded_escaped`]) | `"` | 512 |
    /// | failure reason code | 128 bytes, control characters flattened to spaces | `"` | 256 |
    /// | failure reason stage | identifier: 256 bytes, no control character | `"` | 512 |
    /// | cell's refusal | 512 serialized bytes ([`bounded_escaped`]) | `"` | 512 |
    /// | checkpoint's escalation target | 512 serialized bytes ([`bounded_escaped`]) | `"` | 512 |
    /// | grant's credential binding | identifier: 256 bytes, no control character | `"` | 512 |
    /// | grant's resolver, a principal | none: counted at the identity limit per string | control character | 1,536 per string |
    /// | run's terminal reason ([`Self::run_level_growth`]) | 512 raw bytes ([`bounded_detail`]) | control character | 3,072 |
    ///
    /// No door bounds a principal, so each of a resolver's three strings is
    /// counted at [`crate::identity::AGENT_IDENTITY_MAX_LENGTH`] bytes of a
    /// control character, which escapes to six. A longer principal is
    /// outside this bound. An evaluation's `evaluated_by`, the other
    /// principal, needs no row: it is inside its record, which is counted at
    /// its byte budget whole. The checkpoint's SLA deadlines come from
    /// deployment policy, which is not on the record, so they count as
    /// numbers at their widest; the unknown-outcome evidence holds only
    /// numbers.
    ///
    /// Measured on 2026-12-15, at acceptance. Ordinary: short identifiers, a
    /// trace without a trace state, a claim object of 512 bytes. Maximal: the
    /// fixture of `a_writes_growth_bound_covers_its_widest_future`, every
    /// identifier made of `\` and at its longest (the tenant, agent and run
    /// ids at 146 bytes where an idempotent write's 512-byte external key
    /// must still derive at the widest generation, else 256), the turn and
    /// slot at their widest and a 512-byte trace state:
    ///
    /// | Write | Ordinary | Maximal |
    /// |---|---|---|
    /// | claim append, default spec | 4,800 | 19,298 |
    /// | memory promotion, default spec | 4,810 | 18,801 |
    /// | claim append, gated | 11,104 | 32,988 |
    /// | goal evaluation, default spec | 21,847 | 40,779 |
    /// | goal evaluation, human review | 28,153 | 51,079 |
    ///
    /// The run-level term adds about 3,460 bytes once (3,458 to 3,478
    /// measured), 3,072 of them the terminal reason and 79 the two decision
    /// counters.
    ///
    /// A piece that cannot be built answers `usize::MAX`, so a room check
    /// refuses rather than guess.
    pub(crate) fn growth_of(&self, effect: &AgentRunEffect) -> usize {
        if !counts_toward_room(effect.kind()) {
            return 0;
        }
        self.write_growth(effect)
            .map_or(usize::MAX, |growth| growth.total())
    }

    /// The most bytes the record can still gain from the memory writes and
    /// the goal evaluation the run has not finished (issue #259, Amendment
    /// A1): the sum of
    ///
    /// - [`Self::growth_of`] over each held promotion, claim append or goal
    ///   evaluation that blocks settlement;
    /// - the run-level term ([`Self::run_level_growth`]), once, while any of
    ///   them does;
    /// - the settle growth of the goal-evaluation cell
    ///   ([`Self::evaluation_settle_growth`]), while its report is
    ///   unsettled: a finished evaluation's effect can leave with its turn
    ///   while its cell is still unreported;
    /// - the receipt list's free room, its byte budget
    ///   [`crate::loop_runtime::AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES`] less
    ///   what it holds, once, while any promotion does: the list cannot grow
    ///   past its budget however many promotions land.
    ///
    /// Saturating throughout.
    pub(crate) fn pending_growth(&self) -> usize {
        let mut growth = 0_usize;
        let mut write_unfinished = false;
        let mut promotion_unfinished = false;
        for effect in self
            .loop_state
            .effects()
            .iter()
            .filter(|effect| effect.blocks_settlement() && counts_toward_room(effect.kind()))
        {
            growth = growth.saturating_add(self.growth_of(effect));
            write_unfinished = true;
            promotion_unfinished |= effect.kind() == AgentRunEffectKind::MemoryPromotionCall;
        }
        if write_unfinished {
            growth = growth.saturating_add(self.run_level_growth());
        }
        growth = growth.saturating_add(self.evaluation_settle_growth());
        if promotion_unfinished {
            growth = growth.saturating_add(
                crate::loop_runtime::AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES
                    .saturating_sub(self.loop_state.memory_promotions_bytes()),
            );
        }
        growth
    }

    /// What an unfinished write can add to the run's own fields, counted once
    /// however many writes are unfinished (issue #259, Amendment A1):
    ///
    /// - the run's status at its longest label, `waiting-for-reconciliation`,
    ///   which a parked write moves a live run to;
    /// - the budget's consumed figures, reserved and uncounted attempts, and
    ///   the active clock's used time and stamp, at their widest;
    /// - the `repeatable` flag cleared;
    /// - the receipt list's field and empty list while the list is empty,
    ///   which the record omits and the receipt list's free room does not
    ///   count;
    /// - while the run has no terminal reason, the reason the wind-down a
    ///   refused write starts can set (a cancellation, at 512 raw bytes of a
    ///   control character, which escapes to six);
    /// - while the run has no end stamp, the stamp at its widest, whatever its
    ///   reason: a run winding down holds its reason before it is stamped;
    /// - the loop state's `decision_sequence` and `decision_drops` at 20
    ///   digits, each with its field while the record omits it at zero: the
    ///   decisions a write queues advance both.
    fn run_level_growth(&self) -> usize {
        let status = AgentRunStatus::WaitingForReconciliation
            .as_label()
            .len()
            .saturating_sub(self.status.as_label().len());
        let repeatable = usize::from(self.loop_state.is_repeatable());
        let receipts = if self.loop_state.memory_promotions().is_empty() {
            MEMORY_PROMOTIONS_FIELD
                .len()
                .saturating_add(self.loop_state.memory_promotions_bytes())
        } else {
            0
        };
        let reason = if self.terminal_reason.is_none() {
            serialized_size(&Some(AgentRunTerminalReason::CancellationRequested {
                reason: "\u{1}".repeat(AGENT_RUN_DETAIL_MAX_LENGTH),
            }))
            .saturating_sub(serialized_size(&self.terminal_reason))
        } else {
            0
        };
        let stamp = if self.terminal_at.is_none() {
            serialized_size(&Some(WIDEST_TIMESTAMP))
                .saturating_sub(serialized_size(&self.terminal_at))
        } else {
            0
        };
        let counters =
            decision_counter_growth("decision_sequence", self.loop_state.decision_sequence())
                .saturating_add(decision_counter_growth(
                    "decision_drops",
                    self.loop_state.decision_drops(),
                ));
        status
            .saturating_add(widest_budget_growth(self.loop_state.budget()))
            .saturating_add(repeatable)
            .saturating_add(receipts)
            .saturating_add(reason)
            .saturating_add(stamp)
            .saturating_add(counters)
    }

    /// What settling the goal-evaluation cell's report can add, while it is
    /// unsettled (issue #259, Amendment A1): its refusal at its widest, with
    /// `reported` at `false`, its widest.
    fn evaluation_settle_growth(&self) -> usize {
        let Some(cell) = self.loop_state.goal_evaluation() else {
            return 0;
        };
        if cell.reported {
            return 0;
        }
        let mut settled = cell.clone();
        settled.refusal = Some(widest_escaped(AGENT_RUN_DETAIL_MAX_LENGTH));
        serialized_size(&settled).saturating_sub(serialized_size(cell))
    }

    /// The pieces [`Self::growth_of`] sums, each at its widest and as held.
    fn write_growth(&self, effect: &AgentRunEffect) -> AgentRunResult<WriteGrowth> {
        let scope = self.binding.scope();
        let widest = widest_effect(scope, effect);
        let mut growth = WriteGrowth {
            entry: GrowthPiece {
                widest: serialized_size(&widest),
                now: serialized_size(effect),
            },
            ..WriteGrowth::default()
        };
        let (reconciliation, built) = self.checkpoint_growth(
            scope,
            effect,
            &widest,
            AgentCheckpointKind::IndeterminateEffectReconciliation,
        )?;
        growth.reconciliation = reconciliation;
        let mut built_ids = vec![built.checkpoint_id];
        if let Some(kind) = effect.gate_kind() {
            let (gate, built) = self.checkpoint_growth(scope, effect, &widest, kind)?;
            growth.gate = gate;
            built_ids.push(built.checkpoint_id.clone());
            growth.grant = self.grant_growth(effect, built)?;
        }
        growth.pointer = self.pointer_growth(effect, &built_ids);
        if effect.kind() == AgentRunEffectKind::GoalEvaluationCall {
            growth.cell = self.cell_growth(scope, effect, &widest)?;
        }
        Ok(growth)
    }

    /// The write's checkpoint of `kind`, and the checkpoint built at its
    /// widest from the rules.
    fn checkpoint_growth(
        &self,
        scope: &AgentRunScope,
        effect: &AgentRunEffect,
        widest: &AgentRunEffect,
        kind: AgentCheckpointKind,
    ) -> AgentRunResult<(GrowthPiece, AgentCheckpoint)> {
        let mut built =
            effect_checkpoint(self, scope, &widest_sla(), widest, kind, WIDEST_TIMESTAMP)?;
        built.status = AgentCheckpointStatus::Escalated;
        built.updated_at = WIDEST_TIMESTAMP;
        // A write holds at most one checkpoint of each kind, so the one held
        // is matched by the write and the kind, its current generation's
        // first.
        let checkpoints = self.loop_state.open_checkpoints();
        let bound = |checkpoint: &&AgentCheckpoint| {
            checkpoint.kind == kind && checkpoint.bound_effect.effect_id == effect.effect_id
        };
        let held = checkpoints
            .iter()
            .filter(bound)
            .find(|checkpoint| checkpoint.bound_effect.generation == effect.generation)
            .or_else(|| checkpoints.iter().find(bound));
        // An absent checkpoint joins the list with its separator.
        let piece = held.map_or_else(
            || GrowthPiece {
                widest: serialized_size(&built).saturating_add(1),
                now: 0,
            },
            |held| GrowthPiece {
                widest: serialized_size(&built).max(serialized_size(&widened_checkpoint(held))),
                now: serialized_size(held),
            },
        );
        Ok((piece, built))
    }

    /// The write's grant: the one approving `gate`, the widest gate, issues.
    /// A write keeps one grant (Amendment A4), its current generation's, or
    /// else the one it holds; an absent grant joins the list with its
    /// separator.
    fn grant_growth(
        &self,
        effect: &AgentRunEffect,
        gate: AgentCheckpoint,
    ) -> AgentRunResult<GrowthPiece> {
        let grant = serialized_size(&widest_grant(gate)?);
        let held = self.loop_state.grant_for(effect).or_else(|| {
            self.loop_state
                .checkpoint_grants()
                .iter()
                .find(|grant| grant.effect_id == effect.effect_id)
        });
        Ok(held.map_or_else(
            || GrowthPiece {
                widest: grant.saturating_add(1),
                now: 0,
            },
            |held| GrowthPiece {
                widest: grant,
                now: serialized_size(held),
            },
        ))
    }

    /// The pointer at the checkpoint the run waits on, while it can name one
    /// of the write's: at its widest, the longest id among the checkpoints
    /// `built` names and those the write holds; held, the pointer while it
    /// names one the write holds.
    fn pointer_growth(&self, effect: &AgentRunEffect, built: &[HumanCheckpointId]) -> GrowthPiece {
        let held = || {
            self.loop_state
                .open_checkpoints()
                .iter()
                .filter(|checkpoint| checkpoint.bound_effect.effect_id == effect.effect_id)
                .map(|checkpoint| &checkpoint.checkpoint_id)
        };
        GrowthPiece {
            widest: built
                .iter()
                .chain(held())
                .map(serialized_size)
                .max()
                .unwrap_or(0),
            now: self
                .loop_state
                .pending_checkpoint()
                .filter(|pointed| held().any(|id| id == *pointed))
                .map_or(0, serialized_size),
        }
    }

    /// The growth of an evaluation's cell: a record at its byte budget, its
    /// exchange id at the widest generation, its stamp at its widest,
    /// `reported` at `false` and its refusal at its widest.
    fn cell_growth(
        &self,
        scope: &AgentRunScope,
        effect: &AgentRunEffect,
        widest: &AgentRunEffect,
    ) -> AgentRunResult<GrowthPiece> {
        let AgentRunEffectRequest::Evaluation { evaluation } = &effect.request else {
            return Ok(GrowthPiece::default());
        };
        let generation = widest.generation;
        // A record stands in for the one the cell will hold: the cell is
        // measured around it, and the record counted at its budget.
        let stand_in = crate::evaluation::AgentGoalEvaluationRecord::new(
            crate::evaluation::goal_evaluation_record_id(
                scope,
                effect.turn,
                effect.slot,
                generation,
            )?,
            evaluation.goal.clone(),
            evaluation.evaluator.clone(),
            evaluation.method.kind(),
            AgentRevisionNumber::INITIAL,
            crate::evaluation::AgentGoalEvaluationOutcome::Satisfied,
            "",
            Vec::new(),
            None,
            effect.effect_id.clone(),
            generation,
            WIDEST_TIMESTAMP,
        )
        .map_err(|error| AgentRunError::GoalEvaluationInvalid {
            message: error.to_string(),
        })?;
        let cell = crate::loop_runtime::AgentGoalEvaluationCell {
            record: Box::new(stand_in),
            exchange_operation_id: goal_evaluation_exchange_operation_id(
                scope,
                effect.turn,
                effect.slot,
                generation,
            )?,
            completed_at: WIDEST_TIMESTAMP,
            reported: false,
            refusal: Some(widest_escaped(AGENT_RUN_DETAIL_MAX_LENGTH)),
        };
        let widest_cell = serialized_size(&cell)
            .saturating_sub(serialized_size(&cell.record))
            .saturating_add(crate::evaluation::AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES);
        Ok(GrowthPiece {
            widest: widest_cell,
            now: self.loop_state.goal_evaluation().map_or(0, serialized_size),
        })
    }
}

/// One piece of a held write, as [`AgentRun::growth_of`] counts it: the
/// serialized bytes of its widest form, and of the piece the record holds
/// now, 0 if it holds none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct GrowthPiece {
    widest: usize,
    now: usize,
}

impl GrowthPiece {
    /// What the piece can still add, saturating: a piece held wider than its
    /// widest form hides no other piece's growth.
    const fn growth(self) -> usize {
        self.widest.saturating_sub(self.now)
    }
}

/// A held write's pieces (issue #259, Amendment A1). A piece the write
/// cannot hold, such as an ungated write's gate, is zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WriteGrowth {
    entry: GrowthPiece,
    reconciliation: GrowthPiece,
    gate: GrowthPiece,
    grant: GrowthPiece,
    pointer: GrowthPiece,
    cell: GrowthPiece,
}

impl WriteGrowth {
    /// Every piece, named.
    const fn pieces(&self) -> [(&'static str, GrowthPiece); 6] {
        [
            ("effect entry", self.entry),
            ("reconciliation checkpoint", self.reconciliation),
            ("gate", self.gate),
            ("grant", self.grant),
            ("pending-checkpoint pointer", self.pointer),
            ("goal-evaluation cell", self.cell),
        ]
    }

    /// The sum [`AgentRun::growth_of`] answers.
    fn total(&self) -> usize {
        self.pieces().iter().fold(0_usize, |sum, (_, piece)| {
            sum.saturating_add(piece.growth())
        })
    }
}

/// Whether an effect of `kind` is one of the three writes a command records
/// with a room check (issue #259): a memory promotion, a claim append or a
/// goal evaluation.
const fn counts_toward_room(kind: AgentRunEffectKind) -> bool {
    matches!(
        kind,
        AgentRunEffectKind::MemoryPromotionCall
            | AgentRunEffectKind::ClaimAppendCall
            | AgentRunEffectKind::GoalEvaluationCall
    )
}

/// What one of the loop state's decision counters can still add: the
/// counter at 20 digits, with its field and separator while the record omits
/// it at zero.
fn decision_counter_growth(field: &str, held: u64) -> usize {
    let entry = |value: u64| {
        format!(",\"{field}\":")
            .len()
            .saturating_add(serialized_size(&value))
    };
    let now = if held == 0 { 0 } else { entry(held) };
    entry(u64::MAX).saturating_sub(now)
}

/// The latest stamp a record can hold.
const WIDEST_TIMESTAMP: AgentTimestampMillis = AgentTimestampMillis::new(u64::MAX);

/// The loop state's receipt-list field as it serializes ahead of its list,
/// separator included. The record omits it while the list is empty.
const MEMORY_PROMOTIONS_FIELD: &str = ",\"memory_promotions\":";

/// The serialized size of `value`, `usize::MAX` if it cannot be encoded.
fn serialized_size<T: Serialize + ?Sized>(value: &T) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

/// A string held to `max` bytes of its JSON escape ([`bounded_escaped`]) at
/// its widest: `"` escapes to two bytes, so the held value serializes to
/// exactly `max` bytes between its quotes.
fn widest_escaped(max: usize) -> String {
    bounded_escaped("\"".repeat(max), max)
}

/// A principal no door bounds, at its widest under the identity limit:
/// every string [`crate::identity::AGENT_IDENTITY_MAX_LENGTH`] bytes of a
/// control character, which escapes to six bytes.
fn widest_principal() -> PrincipalRef {
    let control = "\u{1}".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);
    PrincipalRef {
        principal_type: control.clone(),
        principal_id: control.clone(),
        display_name: Some(control),
    }
}

/// The checkpoint SLA at its widest: both deadlines at the latest stamp,
/// and the escalation target at its stored bound.
fn widest_sla() -> crate::checkpoints::AgentCheckpointSla {
    crate::checkpoints::AgentCheckpointSla {
        due_after_ms: Some(u64::MAX),
        expire_after_ms: Some(u64::MAX),
        escalation_target: Some(widest_escaped(
            crate::checkpoints::AGENT_CHECKPOINT_DETAIL_MAX_LENGTH,
        )),
    }
}

/// The widest failure reason a result can carry: a definitive code at its
/// bound and a guardrail stage at the identity limit, both made of `"`,
/// which every validator involved accepts and which escapes to two bytes.
fn widest_failure_reason() -> crate::failure::AgentFailureReason {
    let reason = crate::failure::AgentFailureReason::definitive(
        "\"".repeat(crate::failure::AGENT_FAILURE_REASON_CODE_MAX_LENGTH),
    );
    match crate::definition::AgentGuardrailStageId::new(
        "\"".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
    ) {
        Ok(stage) => reason.with_stage(stage),
        Err(_) => reason,
    }
}

/// The generations a write's widest next generation is tried at, widest
/// first: the widest of each digit count.
const WIDEST_GENERATIONS: [u32; 10] = [
    u32::MAX,
    999_999_999,
    99_999_999,
    9_999_999,
    999_999,
    99_999,
    9_999,
    999,
    99,
    9,
];

/// `effect` in the widest state it can still reach (issue #259, Amendment
/// A1).
///
/// Its next generation is begun at the widest generation whose keys still
/// derive: an idempotent write's external key is held to 512 bytes, so a
/// write whose key would pass it at more digits cannot be re-sent there.
/// Its telemetry is the current one in full plus
/// [`crate::observability::AGENT_TELEMETRY_MAX_SPAN_LINKS`]
/// superseded-generation links, the link each re-send adds. That is an upper
/// bound: the context gate also holds a context to
/// [`crate::observability::AGENT_TELEMETRY_CONTEXT_MAX_BYTES`], so a real
/// effect with a wide `tracestate` carries fewer. Its status is
/// `indeterminate`, the longest label, and every count, fence and stamp, its
/// code, its reason and its unknown-outcome evidence are at their widest.
fn widest_effect(scope: &AgentRunScope, effect: &AgentRunEffect) -> AgentRunEffect {
    let mut widest = WIDEST_GENERATIONS
        .iter()
        .filter(|candidate| **candidate > effect.generation.get())
        .find_map(|candidate| {
            let mut next = effect.clone();
            next.generation = AgentEffectGeneration::new(candidate - 1);
            next.begin_next_generation(scope, WIDEST_TIMESTAMP)
                .ok()
                .map(|()| next)
        })
        .unwrap_or_else(|| effect.clone());
    widest.telemetry = effect.telemetry.clone();
    if let Ok(prior) = require_agent_trace_context(&effect.telemetry) {
        let link = agent_span_link(&prior, crate::effect::LINK_KIND_SUPERSEDED_GENERATION);
        widest.telemetry.span_links.extend(std::iter::repeat_n(
            link,
            crate::observability::AGENT_TELEMETRY_MAX_SPAN_LINKS,
        ));
    }
    widest.status = AgentRunEffectStatus::Indeterminate;
    widest.attempts = u32::MAX;
    widest.last_fence = Some(u64::MAX);
    widest.created_at = WIDEST_TIMESTAMP;
    widest.dispatched_at = Some(WIDEST_TIMESTAMP);
    widest.deadline_at = Some(WIDEST_TIMESTAMP);
    widest.last_error_code = Some(widest_escaped(AGENT_RUN_DETAIL_MAX_LENGTH));
    widest.last_error_reason = Some(widest_failure_reason());
    widest.unknown_outcome = Some(crate::effect::AgentUnknownOutcomeEvidence::new(
        Some(WIDEST_TIMESTAMP),
        true,
    ));
    widest
}

/// A checkpoint the record holds, widened from its own clone: `escalated`,
/// its stamps at their widest, and its decision keys and decision kept as
/// they are.
fn widened_checkpoint(held: &AgentCheckpoint) -> AgentCheckpoint {
    let mut widened = held.clone();
    widened.status = AgentCheckpointStatus::Escalated;
    widened.created_at = WIDEST_TIMESTAMP;
    widened.updated_at = WIDEST_TIMESTAMP;
    widened.due_at = widened.due_at.map(|_| WIDEST_TIMESTAMP);
    widened.expires_at = widened.expires_at.map(|_| WIDEST_TIMESTAMP);
    if let Some(decision) = widened.decision.as_mut() {
        decision.resolved_at = WIDEST_TIMESTAMP;
    }
    widened
}

/// The grant approving `gate` issues at its widest: a credential binding at
/// the identity limit made of `"`, the widest resolver, and every stamp and
/// count at its widest.
fn widest_grant(
    mut gate: AgentCheckpoint,
) -> AgentRunResult<crate::checkpoints::AgentCheckpointGrant> {
    let credential_binding = crate::definition::AgentCredentialBindingRef::new(
        "\"".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
    )
    .ok();
    let report = gate.resolve(
        AgentOperationId::new(AgentOperationKind::CheckpointResolution, ["widest-grant"])?,
        widest_principal(),
        AgentCheckpointDecision::Approval(crate::checkpoints::AgentApprovalDecision::Approve {
            credential_binding,
            expires_at: WIDEST_TIMESTAMP,
            allowed_use_count: u32::MAX,
        }),
        WIDEST_TIMESTAMP,
    )?;
    match report.outcome {
        AgentCheckpointOutcome::Granted(grant) => Ok(*grant),
        _ => Err(AgentRunError::Checkpoint(Box::new(
            AgentCheckpointError::InvalidDecision {
                message: "an approval of the widest gate issues a grant".to_string(),
            },
        ))),
    }
}

/// What the budget's figures an unfinished write moves can add: every
/// consumed figure, the reserved and uncounted attempts, and the active
/// clock's used time and stamp at their widest, its `stopped` flag at
/// `false`, the longer of its two values. The budget's fields are private
/// to it, so it is widened in its stored form.
fn widest_budget_growth(budget: &AgentRunBudget) -> usize {
    let Ok(held) = serde_json::to_value(budget) else {
        return usize::MAX;
    };
    let widest_figure = || serde_json::json!(u64::MAX);
    let mut widest = held.clone();
    if let Some(budget) = widest.as_object_mut() {
        if let Some(consumed) = budget
            .get_mut("consumed")
            .and_then(serde_json::Value::as_object_mut)
        {
            for figure in consumed.values_mut() {
                *figure = widest_figure();
            }
        }
        budget.insert("reserved_attempts".to_string(), widest_figure());
        budget.insert("uncounted_attempts".to_string(), widest_figure());
        if let Some(active) = budget
            .get_mut("active")
            .and_then(serde_json::Value::as_object_mut)
        {
            active.insert("used_millis".to_string(), widest_figure());
            active.insert("counted_at".to_string(), widest_figure());
            active.insert("stopped".to_string(), serde_json::json!(false));
        }
    }
    serialized_size(&widest).saturating_sub(serialized_size(&held))
}

/// The compact result of one accepted run transition.
///
/// A replayed operation returns this again rather than transitioning twice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunOutcome {
    /// The run's status after the transition.
    pub status: AgentRunStatus,
    /// Where its loop stands.
    pub phase: AgentLoopPhase,
    /// The turn it is on.
    pub turn: u64,
    /// The assignment generation it owns.
    pub generation: AgentAssignmentGeneration,
    /// How many effects it is still waiting on.
    pub outstanding_effects: usize,
    /// Whether it has a result proposal awaiting the task's decision.
    pub proposal_pending: bool,
}

/// Bounded log of resolved operation ids and the outcome each produced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AgentRunOperationLog {
    entries: VecDeque<AgentRunOperationLogEntry>,
}

impl AgentRunOperationLog {
    /// The outcome a previously applied operation produced, if it is still in
    /// the window.
    #[must_use]
    pub fn outcome(&self, operation_id: &AgentOperationId) -> Option<&AgentRunOutcome> {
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

    fn record(&mut self, operation_id: AgentOperationId, outcome: AgentRunOutcome) {
        self.entries.push_back(AgentRunOperationLogEntry {
            operation_id,
            outcome,
        });
        while self.entries.len() > AGENT_RUN_OPERATION_LOG_CAPACITY {
            self.entries.pop_front();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct AgentRunOperationLogEntry {
    operation_id: AgentOperationId,
    outcome: AgentRunOutcome,
}

/// The durable state of one run entity.
///
/// The run's materialized record, the operations it has resolved, and the
/// exchange journal the choreography substrate writes — all in one
/// compare-and-set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRunState {
    schema_version: StateSchemaVersion,
    scope: AgentRunScope,
    run: Option<AgentRun>,
    applied_operations: AgentRunOperationLog,
    /// The decisions the run committed, kept past the operation window. A
    /// record written before the ledger existed decodes with an empty one, and
    /// an empty one is omitted, so a run that never decided encodes as before.
    #[serde(default, skip_serializing_if = "AgentDecisionLedger::is_empty")]
    decision_ledger: AgentDecisionLedger<AgentRunOutcome>,
    journal: AgentExchangeJournal,
    updated_at: AgentTimestampMillis,
}

impl AgentRunState {
    /// The state of a run that has never accepted an assignment.
    ///
    /// It is stamped [`INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION`]. Acceptance
    /// raises the stamp to [`CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION`] only for
    /// a grant that carries an active-time limit.
    #[must_use]
    pub fn unassigned(scope: AgentRunScope, now: AgentTimestampMillis) -> Self {
        Self {
            schema_version: INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION,
            scope,
            run: None,
            applied_operations: AgentRunOperationLog::default(),
            decision_ledger: AgentDecisionLedger::default(),
            journal: AgentExchangeJournal::new(),
            updated_at: now,
        }
    }

    /// The scope this state belongs to.
    #[must_use]
    pub const fn scope(&self) -> &AgentRunScope {
        &self.scope
    }

    /// The tenant boundary of this run.
    #[must_use]
    pub const fn tenant(&self) -> &TenantId {
        self.scope.tenant()
    }

    /// The materialized run, once it has accepted an assignment.
    #[must_use]
    pub const fn run(&self) -> Option<&AgentRun> {
        self.run.as_ref()
    }

    /// Whether the run has accepted an assignment.
    #[must_use]
    pub const fn is_accepted(&self) -> bool {
        self.run.is_some()
    }

    /// The run's status, once it exists.
    #[must_use]
    pub fn status(&self) -> Option<AgentRunStatus> {
        self.run.as_ref().map(|run| run.status)
    }

    /// The run's loop state, once it exists.
    #[must_use]
    pub fn loop_state(&self) -> Option<&AgentLoopState> {
        self.run.as_ref().map(|run| &run.loop_state)
    }

    /// Whether the run is winding down and still holds a proposal its task
    /// has answered.
    ///
    /// A wind-down waits for a proposal's answer
    /// ([`AgentLoopState::awaits_settlement`]), and every transition that
    /// takes an answer on a run that goes on drops the proposal from the
    /// record. Under this binary the shape is therefore unreachable. A
    /// binary before issues #123, #172 and #173 leaves it: it took the
    /// task's refusal of a proposal, made because the task was being
    /// cancelled, as the run's own cancellation, and left the refused
    /// proposal where it was. Its wind-down then waited for an answer that
    /// had come, for good, and the task's cancellation never completed.
    ///
    /// The run's status and reason cannot tell that record from a cancelled
    /// run whose proposal is still on its way, which must go on waiting: an
    /// acceptance still wins the race with a cancel. The journal can. A
    /// proposal is recorded in the transition that owes its exchange, and
    /// the exchange stays owed until its answer settles it, so a proposal
    /// whose exchange the journal no longer owes has been answered.
    ///
    /// The settle pass drops such a proposal on the first pass that touches
    /// the record, and re-runs the disposition, which ends the wind-down if
    /// the proposal was all it waited for.
    pub(crate) fn needs_answered_proposal_drop(&self) -> bool {
        self.run.as_ref().is_some_and(|run| {
            !run.status.is_terminal()
                && run.winding_down()
                && run.loop_state.proposal().is_some_and(|proposal| {
                    self.journal
                        .pending_exchange(&proposal.proposal_id)
                        .is_none()
                })
        })
    }

    /// The bounded log of resolved operations.
    #[must_use]
    pub const fn applied_operations(&self) -> &AgentRunOperationLog {
        &self.applied_operations
    }

    /// The decisions the run committed, which answer a replay `Duplicate`
    /// after the operation window has moved past it.
    #[must_use]
    pub const fn decision_ledger(&self) -> &AgentDecisionLedger<AgentRunOutcome> {
        &self.decision_ledger
    }

    /// The time of the last accepted transition.
    #[must_use]
    pub const fn updated_at(&self) -> AgentTimestampMillis {
        self.updated_at
    }

    /// The outcome an already-applied operation produced: from the window,
    /// or, once the window has moved past a decision, from the decision
    /// ledger.
    fn replayed_outcome(&self, operation_id: &AgentOperationId) -> Option<&AgentRunOutcome> {
        self.applied_operations
            .outcome(operation_id)
            .or_else(|| self.decision_ledger.outcome(operation_id))
    }

    /// The compact outcome describing the current state.
    #[must_use]
    pub fn outcome(&self) -> AgentRunOutcome {
        let Some(run) = &self.run else {
            return AgentRunOutcome {
                status: AgentRunStatus::Accepted,
                phase: AgentLoopPhase::PreparingContext,
                turn: 0,
                generation: AgentAssignmentGeneration::UNASSIGNED,
                outstanding_effects: 0,
                proposal_pending: false,
            };
        };
        AgentRunOutcome {
            status: run.status,
            phase: run.loop_state.phase(),
            turn: run.loop_state.turn(),
            generation: run.generation,
            outstanding_effects: run.loop_state.outstanding_effects().count(),
            proposal_pending: run.loop_state.proposal().is_some(),
        }
    }

    /// A bounded, credential-free projection of this state.
    #[must_use]
    pub fn snapshot(&self) -> Option<AgentRunSnapshot> {
        let run = self.run.as_ref()?;
        Some(AgentRunSnapshot {
            scope: self.scope.clone(),
            task: run.task().clone(),
            goal: run.loop_state.goal().cloned(),
            generation: run.generation,
            status: run.status,
            phase: run.loop_state.phase(),
            turn: run.loop_state.turn(),
            outstanding_effects: run.loop_state.outstanding_effects().count(),
            proposal: run.loop_state.proposal().cloned(),
            accepted_result: run.loop_state.accepted_result().cloned().map(Box::new),
            feedback: run.loop_state.feedback().map(ToString::to_string),
            budget: *run.loop_state.budget(),
            agent_definition_revision: run.loop_state.agent_definition_revision(),
            agent_settings_revision: run.loop_state.agent_settings_revision(),
            terminal_reason: run.terminal_reason.clone(),
            settlement: run.settlement,
            pending_top_up: run.loop_state.pending_top_up().copied(),
            accepted_at: run.accepted_at,
            terminal_at: run.terminal_at,
            updated_at: self.updated_at,
        })
    }

    /// Stamps [`AgentRun::terminal_at`] on a terminal record written before
    /// that field existed, and upgrades the record to the schema version that
    /// carries it. Returns the stamp it wrote, or `None` when there was
    /// nothing to repair.
    ///
    /// This is the one-time repair for the backlog the stamp's own once-only
    /// guard puts out of reach. `terminate` stamps at the single terminal
    /// transition and early-returns on an already-terminal run, so a run that
    /// was *already* terminal when the field shipped never re-enters the one
    /// place that could give it a stamp. Nothing else can, and without one
    /// [`crate::memory_retention::discharge_run_memory_retention`] answers
    /// [`crate::memory_retention::AgentRunRetentionOutcome::TerminalTimeUnknown`]
    /// for that run forever — so its session rows and context snapshots, the
    /// tier that embeds model-visible content, are never purged.
    ///
    /// [`Self::updated_at`] is the fallback clock, and it is a *sound* one in
    /// exactly one direction. It is the time of the last accepted transition,
    /// so for a terminal run it is never earlier than the true terminal time:
    /// the terminal transition sets both to the same instant, and only
    /// transitions that land afterwards move it on. A backfilled deadline therefore falls at or
    /// after the real one — the run is retained at least as long as policy
    /// requires and never purged early. That asymmetry is the whole argument
    /// for doing this as an opt-in repair: erring late is recoverable by
    /// running the sweep again, and erring early destroys a record no replay
    /// can rebuild.
    ///
    /// The guard is re-checked here rather than trusted from the caller, so
    /// this can never move a stamp that already exists, whatever raced it
    /// between a caller's classification and this call.
    ///
    /// [`Self::updated_at`] itself is deliberately not moved. It means the
    /// last accepted *transition*, and a repair is not one; moving it would
    /// also push the very clock the next backfill would read.
    pub fn backfill_terminal_at(&mut self) -> Option<AgentTimestampMillis> {
        let updated_at = self.updated_at;
        let run = self.run.as_mut()?;
        if !run.status.is_terminal() || run.terminal_at.is_some() {
            return None;
        }
        run.terminal_at = Some(updated_at);
        // The same upgrade `terminate` performs, and for the same reason: the
        // record now carries a field only a binary that knows schema version 2
        // can round-trip, so a peer that still writes version 1 must fail
        // closed on it rather than load it and drop the stamp on the next
        // settlement it applies. It raises the stamp to version 2 and no
        // further, and never lowers it: the repair gives the record nothing
        // version 3 adds.
        self.schema_version = self
            .schema_version
            .max(INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION);
        Some(updated_at)
    }

    fn run_mut(&mut self) -> AgentRunResult<&mut AgentRun> {
        self.run.as_mut().ok_or_else(|| AgentRunError::NotAccepted {
            scope: self.scope.clone(),
        })
    }
}

impl AgentExchangeState for AgentRunState {
    fn exchange_journal(&self) -> &AgentExchangeJournal {
        &self.journal
    }

    fn exchange_journal_mut(&mut self) -> &mut AgentExchangeJournal {
        &mut self.journal
    }

    fn check_schema(&self, policy: &AgentSchemaPolicy) -> Result<(), AgentSchemaError> {
        policy.check_record(self)?;
        if let Some(run) = &self.run {
            policy.check_record(&run.definition)?;
            run.loop_state.check_schema(policy)?;
        }
        Ok(())
    }
}

impl VersionedAgentRecord for AgentRunState {
    const RECORD_KIND: AgentRecordKind = AgentRecordKind::RunState;

    fn schema_version(&self) -> StateSchemaVersion {
        self.schema_version
    }
}

/// A bounded, credential-free projection of one run's durable state.
///
/// It is the authoritative point read of
/// [specification 17.18](../../../docs/plans/rakka-agent/spec.md): assembled
/// from durable state, correct while the run is passivated and while telemetry
/// is entirely unavailable.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRunSnapshot {
    /// The run's scope.
    pub scope: AgentRunScope,
    /// The task it serves.
    pub task: AgentTaskId,
    /// The goal it contributes to.
    pub goal: Option<crate::identity::AgentGoalId>,
    /// The assignment generation it owns.
    pub generation: AgentAssignmentGeneration,
    /// Its lifecycle status.
    pub status: AgentRunStatus,
    /// Where its loop stands.
    pub phase: AgentLoopPhase,
    /// The turn it is on.
    pub turn: u64,
    /// How many effects it is still waiting on.
    pub outstanding_effects: usize,
    /// The result proposal awaiting the task's decision.
    pub proposal: Option<AgentRunProposal>,
    /// The typed result the task accepted.
    pub accepted_result: Option<Box<AgentAcceptedResult>>,
    /// The sanitized feedback its last rejected proposal returned.
    pub feedback: Option<String>,
    /// Its own durable budget ledger.
    pub budget: AgentRunBudget,
    /// The agent definition revision it was assigned under.
    pub agent_definition_revision: AgentRevisionNumber,
    /// The agent settings revision it pinned.
    pub agent_settings_revision: AgentRevisionNumber,
    /// Why it reached its terminal status.
    pub terminal_reason: Option<AgentRunTerminalReason>,
    /// How far it has got in handing its escrow back to its task.
    pub settlement: AgentRunSettlementStatus,
    /// The top-up it is parked waiting on, when it has exhausted its budget and
    /// asked its parent for more.
    pub pending_top_up: Option<AgentPendingTopUp>,
    /// When it durably accepted its assignment.
    pub accepted_at: AgentTimestampMillis,
    /// When it first reached a terminal status, and the clock its short-term
    /// retention is measured from. `None` while it is live.
    ///
    /// Snapshots serialized before this field load with it unset. Serde
    /// already loads a missing `Option` as `None`; the attribute states the
    /// intent explicitly, so narrowing the field to a non-`Option` type later
    /// cannot silently make every older answer unreadable — this projection
    /// is embedded in [`crate::query::AgentOperationalSnapshot`], which an
    /// older peer deserializes.
    #[serde(default)]
    pub terminal_at: Option<AgentTimestampMillis>,
    /// The time of its last accepted transition.
    pub updated_at: AgentTimestampMillis,
}

/// Loads one run's durable state without waking its entity.
///
/// Correct while the run is passivated, because it reads the same record the
/// entity transitions. The schema check applies here too, so a stale reader
/// fails closed rather than projecting a record it cannot interpret.
pub async fn load_agent_run_state<Store>(
    store: &Store,
    scope: &AgentRunScope,
    policy: &AgentSchemaPolicy,
) -> AgentRunResult<Option<AgentRunState>>
where
    Store: DurableStateStore<AgentRunState>,
{
    let Some(record) = store.load(&scope.persistence_id()).await? else {
        return Ok(None);
    };
    record.state.check_schema(policy)?;
    Ok(Some(record.state))
}

/// Derives the stable id of the result proposal one run's turn makes.
///
/// The id is derived, not generated, so a run lost before its proposal reached
/// the task re-drives *the same* proposal, and the task returns its original
/// decision rather than validating a second time
/// ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)).
pub fn proposal_operation_id(
    scope: &AgentRunScope,
    turn: u64,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::ResultProposal,
        [
            scope.tenant().as_str(),
            scope.agent().as_str(),
            scope.run().as_str(),
            &turn.to_string(),
        ],
    )
}

/// Derives the stable operation id of one memory-promotion command
/// ([specification 6.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// The caller supplies a discriminator it can reconstruct after a crash — a
/// policy epoch, a turn number — so a retried command deduplicates against the
/// promotion it already committed instead of promoting twice.
pub fn promotion_operation_id(
    scope: &AgentRunScope,
    discriminator: impl AsRef<str>,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::MemoryWrite,
        [
            scope.tenant().as_str(),
            scope.agent().as_str(),
            scope.run().as_str(),
            "promote",
            discriminator.as_ref(),
        ],
    )
}

/// Derives the stable operation id of one claim-append command
/// ([specification 6.10](../../../docs/plans/rakka-agent/spec.md): graph
/// claim appends carry stable operation ids).
///
/// Pure over the scope and the caller's discriminator, so a replayed command
/// deduplicates in the run's operation log, and the store-side append
/// operation — derived from the committed effect's external idempotency key —
/// converges independently.
pub fn claim_append_operation_id(
    scope: &AgentRunScope,
    discriminator: impl AsRef<str>,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::ClaimAppend,
        [
            scope.tenant().as_str(),
            scope.agent().as_str(),
            scope.run().as_str(),
            discriminator.as_ref(),
        ],
    )
}

/// Derives the stable operation id of one goal-evaluation command
/// ([specification 6.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// The caller supplies a discriminator it can reconstruct after a crash — a
/// policy epoch, a criteria revision — so a retried command deduplicates
/// against the evaluation it already committed instead of evaluating twice.
pub fn evaluation_operation_id(
    scope: &AgentRunScope,
    discriminator: impl AsRef<str>,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::GoalEvaluation,
        [
            scope.tenant().as_str(),
            scope.agent().as_str(),
            scope.run().as_str(),
            "evaluate",
            discriminator.as_ref(),
        ],
    )
}

/// Derives the operation id of the exchange that reports one completed
/// evaluation: pure per the effect generation that produced the record, so a
/// re-driven transition re-owes the identical exchange.
fn goal_evaluation_exchange_operation_id(
    scope: &AgentRunScope,
    turn: u64,
    slot: usize,
    generation: AgentEffectGeneration,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::GoalEvaluation,
        [
            scope.tenant().as_str(),
            scope.agent().as_str(),
            scope.run().as_str(),
            "exchange",
            &format!("t{turn}"),
            &format!("s{slot}"),
            &format!("g{generation}"),
        ],
    )
}

/// Holds a string to `max` bytes of its JSON escape: the longest prefix, in
/// whole characters, whose escaped length (`serde_json::to_string`, less the
/// two quotes) is at most `max`.
///
/// [`bounded_detail`] counts raw bytes, and a string full of characters JSON
/// escapes serializes to up to six times that. Some strings are held by
/// what they serialize to instead, so the run's record can be counted in
/// advance: an effect's error code (`last_error_code`, at the four sites that
/// store it), the goal-evaluation cell's refusal, and a checkpoint's escalation
/// target (`AgentCheckpoint::with_deadlines`). It also cuts two copies that
/// the record holds: a session entry's model text, where it is built from a
/// closed turn, and the fan-in result table's `workflow-tool` and
/// `terminal-reason`, where the table is built. The table is recorded as the
/// awaiting call's result; the originals on the cells keep their own rules.
/// Every other detail the run stores keeps [`bounded_detail`]'s rule. A
/// prefix never ends inside an escape, because it is cut between characters
/// and each character's escape is counted whole.
pub(crate) fn bounded_escaped(value: impl Into<String>, max: usize) -> String {
    let value = value.into();
    let mut escaped = 0_usize;
    for (index, character) in value.char_indices() {
        escaped += match character {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
            other if other < '\u{20}' => 6,
            other => other.len_utf8(),
        };
        if escaped > max {
            return value[..index].to_string();
        }
    }
    value
}

fn bounded_detail(detail: impl Into<String>) -> String {
    let mut detail = detail.into();
    if detail.len() > AGENT_RUN_DETAIL_MAX_LENGTH {
        // Truncating at the byte limit alone would panic mid-character on
        // multi-byte UTF-8, so back off to the nearest char boundary.
        detail.truncate(
            (0..=AGENT_RUN_DETAIL_MAX_LENGTH)
                .rev()
                .find(|index| detail.is_char_boundary(*index))
                .unwrap_or(0),
        );
    }
    detail
}

/// The decision kind that records a run's end in `status`.
///
/// `Completed` is `complete`, `Failed` is `fail`, `Cancelled` is `cancel`,
/// `HandedOff` is `handoff` and `Superseded` is `supersede`.
/// [`AgentRunTerminalReason::status`] yields only those five; any other
/// status falls back to `fail`, so an end is never recorded as anything but
/// an end.
fn end_kind(status: AgentRunStatus) -> AgentDecisionKind {
    match status {
        AgentRunStatus::Completed => AgentDecisionKind::Complete,
        AgentRunStatus::Cancelled => AgentDecisionKind::Cancel,
        AgentRunStatus::HandedOff => AgentDecisionKind::Handoff,
        AgentRunStatus::Superseded => AgentDecisionKind::Supersede,
        _ => AgentDecisionKind::Fail,
    }
}

/// Moves the run to a terminal status and records why.
///
/// Every call the run committed and never sent is cancelled first, but for
/// the four kinds the fence exempts, and every approval or authorization the
/// ended run could not answer is closed (`fence_unsent`). So an ended run
/// holds no waiting approval or authorization but that of a memory promotion
/// or a claim append, which it still answers. A reconciliation checkpoint is
/// not closed. Under this binary none but a promotion's or a claim append's
/// reaches a run's end: a run that holds any other call it sent, parked or
/// not, does not end until that call is known (`end_when_settled`). A record
/// an earlier binary ended can hold one, and it stays on that record.
///
/// The end is also queued as a decision (`complete`, `fail`, `cancel`,
/// `handoff` or `supersede`) carrying the status and the reason's code. Its
/// slot is `end`, and the already-terminal guard below makes it once per run,
/// however the wind-down that reaches here is re-driven.
fn terminate(
    state: &mut AgentRunState,
    reason: AgentRunTerminalReason,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    if run.status.is_terminal() {
        return Ok(());
    }
    // An ended run sends nothing but the kinds the fence exempts, so whatever
    // else it committed and never sent is cancelled here, as a wind-down
    // cancels it, and every approval or authorization the ended run could
    // not answer is closed. A run that winds down has done both before it
    // gets here. One that ends at once has not: its result accepted, its
    // rejections or its budget spent, with a goal evaluation still waiting
    // behind its gate (issue #133). Before the descendants fold below,
    // because a send the fence cancels settles its cell failed, and a cell
    // that created no child spends no descendant.
    fence_unsent(run, &scope, true, now);
    // The conserved descendants spend materializes as consumption exactly
    // once, here: every live child and its granted sub-quota folds into what
    // the owed settlement carries up, so the task's ledger — and any
    // replacement generation it escrows — never forgets what this
    // generation's children may still create. The terminal guard above is
    // what makes the fold once-only under re-drive.
    let descendants = run.loop_state.delegation_descendants_consumed();
    if descendants > 0 {
        run.loop_state.budget_mut().charge_descendants(descendants);
    }
    let status = reason.status();
    let code = reason.code();
    run.status = status;
    run.loop_state.set_phase(AgentLoopPhase::Complete);
    // A terminal run owes its escrow back, not a top-up: clearing the park here
    // means a run cancelled while waiting on a grant stops asking and settles.
    run.loop_state.clear_pending_top_up();
    run.terminal_reason = Some(reason);
    // Stamped once, under the already-terminal guard above: the retention
    // clock must not move when a re-driven wind-down re-enters this transition
    // ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
    run.terminal_at = Some(now);
    // The end is the run's deterministic policy recording the terminal
    // outcome, even when a person's denial caused it: that person's decision
    // is its own `resolve-checkpoint`. Queued after every draft the
    // transition queued before reaching here, such as the closes a cancel
    // records, so the end is the transition's last event.
    run.loop_state.queue_decision(
        &scope,
        AgentDecisionDraft::new(
            end_kind(status),
            AgentDecisionSource::DeterministicPolicy,
            "end",
        )
        .with_run_status(status)
        .with_reason_code(code),
        now,
    );
    // The record now carries a field only a binary that knows schema version 2
    // can round-trip, so a version-1 record earns its upgrade at exactly the
    // transition that gives it one. Without this a run *created* before the
    // bump would keep saying version 1 — readable, and therefore erasable, by
    // a peer that would drop the stamp on the next settlement it applies, and
    // the already-terminal guard above means nothing could ever restore it.
    // The end raises the stamp to version 2, and never lowers it: a run with
    // an active-time limit was stamped version 3 at acceptance and stays there.
    state.schema_version = state
        .schema_version
        .max(INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION);
    state.updated_at = now;
    Ok(())
}

/// Ends the run under `reason`, once it holds no call of its own that an end
/// must wait for.
///
/// This is where an end that was decided for the run arrives: its result
/// accepted, its proposal refused or its rejections spent, its budget spent.
/// A run that holds nothing ends here, in this transition, as it always did.
///
/// A run that still holds a call it sent does not. Ended, it would take no
/// result for that call and answer no checkpoint parked on it, and the call
/// would stay on the record for good (issues #123, #172 and #173). So the
/// run records `reason`, cancels what it never sent, and waits as a run that
/// is winding down waits: `Cancelling`, or `WaitingForReconciliation` while
/// one of those calls has an unknown outcome. It takes their results and
/// answers their parks as any live run does, and `settle_run_disposition`
/// ends it under `reason` when the last is known.
///
/// `reason` replaces whatever reason a wind-down had recorded: an accepted
/// result wins the race with a wind-down, and so does the task's refusal.
/// The proposal the task answered is dropped from the record of a run that
/// waits. One that ends here keeps it, as it always did.
/// What the run waits for is [`AgentLoopState::holds_call_an_end_waits_for`].
/// It is not the wind-down's wait: neither the proposal, whose answer decided
/// this end, nor the run's children hold it.
fn end_when_settled(
    state: &mut AgentRunState,
    reason: AgentRunTerminalReason,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    if run.status.is_terminal() {
        return Ok(());
    }
    if !run.loop_state.holds_call_an_end_waits_for() {
        return terminate(state, reason, now);
    }
    run.terminal_reason = Some(reason);
    // A proposal whose answer decided this end is no longer pending. Left
    // on the record it would be reported as pending while the run waits,
    // and a wind-down that took this run over would wait for it for good.
    // A budget's end finds none.
    run.loop_state.clear_answered_proposal();
    fence_unsent(run, &scope, false, now);
    settle_run_disposition(state, now)
}

/// Whether the send step may make only the kinds exempt from the wind-down
/// fence `Ready`: the run has ended, has an end decided, or is cancelling.
///
/// One definition, read by `dispatch_effects` before its transition, inside
/// it, and after it, so the three cannot disagree. The read after it is the
/// one the hand-over to the sink uses: the transition may itself have ended
/// the run for time.
fn sends_only_exempt_kinds(state: &AgentRunState) -> bool {
    state.status().is_none_or(AgentRunStatus::is_terminal)
        || state.run().is_some_and(|run| run.terminal_reason.is_some())
        || state.status() == Some(AgentRunStatus::Cancelling)
}

/// The send step's transition: marks `Ready` what this state's plan takes
/// ([`AgentLoopState::send_plan`]), or ends the run for time when the plan
/// takes a call past either of the run's time limits.
///
/// The end comes first, through [`end_when_settled`]: it cancels what the
/// run never sent and closes any gate of it, or waits for a call still out.
/// Then the plan is made again for a run that is winding down, which takes
/// only the kinds the fence exempts. A goal evaluation made `Ready` before
/// the end would never be sent, and the end would wait for it for good.
///
/// Returns how many effects it marked, and the exchanges an end owes.
fn send_step(
    state: &mut AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<(usize, Vec<AgentExchangeEnvelope>)> {
    state.updated_at = now;
    let winding_down = sends_only_exempt_kinds(state);
    let Some(plan) = state
        .loop_state()
        .map(|loop_state| loop_state.send_plan(winding_down, now))
    else {
        return Ok((0, Vec::new()));
    };
    let (plan, ended) = match plan.past_deadline {
        None => (plan, false),
        Some(exhaustion) => {
            end_when_settled(
                state,
                AgentRunTerminalReason::BudgetExhausted { exhaustion },
                now,
            )?;
            (state.run_mut()?.loop_state.send_plan(true, now), true)
        }
    };
    let run = state.run_mut()?;
    let mut marked = 0;
    for effect_id in &plan.ready {
        if let Some(effect) = run.loop_state.effect_mut(effect_id) {
            effect.mark_ready(now);
            marked += 1;
        }
    }
    let owed = if ended {
        owed_run_exchanges(state, now)?
    } else {
        Vec::new()
    };
    Ok((marked, owed))
}

/// Responds to a budget exhaustion: park to ask the parent for more when the
/// dimension is a conserved quantity, or stop when nothing can grant it.
///
/// A wall-clock deadline, an active-time limit and a concurrency ceiling are
/// not quantities a parent can hand over — the first two are time the run has
/// spent, elapsed or active, the third a level — so a run that hits one stops
/// with the structured reason rather than asking for more and re-parking on a
/// ceiling that would never move
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)). A
/// concurrency ceiling reaches here only at zero: any other limit on calls at
/// once is kept by the send step, where a call with no free slot waits.
fn park_or_terminate(
    state: &mut AgentRunState,
    exhaustion: AgentBudgetExhaustion,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    if exhaustion.dimension.is_conserved() {
        park_for_top_up(state, exhaustion, now)
    } else {
        end_when_settled(
            state,
            AgentRunTerminalReason::BudgetExhausted { exhaustion },
            now,
        )
    }
}

/// Parks the run on a top-up request after a charge exhausted a ceiling
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// The run's status stays `Running` — a pending inter-entity exchange is its
/// own durable outbox, not a residency wait — and its phase is unchanged, so
/// the transition that hit the ceiling re-runs and re-charges once the parent's
/// grant relieves it. The [`owed_ledger_exchange`] that follows this transition
/// commits the `BudgetAllocation` request the courier then drives.
fn park_for_top_up(
    state: &mut AgentRunState,
    exhaustion: AgentBudgetExhaustion,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let run = state.run_mut()?;
    run.loop_state.park_for_top_up(exhaustion);
    run.status = AgentRunStatus::Running;
    state.updated_at = now;
    Ok(())
}

/// The run's half of the assignment exchange: create the run, bind it to its
/// task, and accept.
///
/// The transition is fenced on the run's own durable state, so a replay that has
/// aged out of the journal's deduplication window is still answered from what the
/// run already is rather than applied a second time.
fn accept_assignment(
    state: &mut AgentRunState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let assignment: AgentRunAssignment =
        match envelope.payload().decode(AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE) {
            Ok(assignment) => assignment,
            Err(error) => return refuse(error.code(), error.to_string()),
        };

    if assignment.run != state.scope {
        // The envelope was routed to this run's address, so a payload naming a
        // different run is a composition bug, not a routing one. Fail closed.
        return refuse(
            "assignment-run-mismatch",
            format!(
                "the assignment names run {} but was delivered to {}",
                assignment.run, state.scope
            ),
        );
    }

    if let Some(existing) = state.run.as_ref() {
        // The domain fence. A run serves exactly one assignment generation for
        // its whole life ([specification 6.5]), so the only assignment it can
        // accept twice is the one it already holds — and that is a replay, which
        // is answered with the original acceptance.
        if existing.generation != assignment.generation {
            return refuse(
                "run-generation-conflict",
                format!(
                    "run {} serves generation {} and cannot also serve generation {}",
                    state.scope, existing.generation, assignment.generation
                ),
            );
        }
        return acceptance(&state.scope, existing.generation, existing.accepted_at);
    }

    if let Err(error) = assignment.definition.validate() {
        return refuse(error.code(), error.to_string());
    }
    if let Err(error) = assignment.input.validate() {
        return refuse(error.code(), error.to_string());
    }

    let mut binding = AgentRunBinding::new(state.scope.clone(), assignment.task.task().clone());
    if let Some(goal) = assignment.goal.clone() {
        binding = binding.with_goal(goal);
    }

    // The run credits exactly what its parent debited and carried on this
    // command — never what the task definition's ceilings say, which is a
    // ceiling rather than an escrow and would let every generation of a task
    // spend the task's whole budget again
    // ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    let carries_active_limit = assignment.budget.limits.max_active_millis.is_some();
    let budget = AgentRunBudget::allocate(assignment.budget, now);
    let mut loop_state = AgentLoopState::started(
        assignment.task.task().clone(),
        assignment.goal.clone(),
        assignment.agent_definition_revision,
        assignment.agent_settings_revision,
        assignment.definition.version,
        budget,
    );
    if let Some(envelope) = assignment.delegation {
        // The delegation authority the task copied from its own durable
        // state; the run enforces goal-scope narrowing from here, never by
        // reading the goal spec.
        loop_state.set_delegation_envelope(*envelope);
    }

    let mut run = AgentRun {
        binding,
        generation: assignment.generation,
        definition: assignment.definition,
        input: assignment.input,
        status: AgentRunStatus::Accepted,
        loop_state,
        terminal_reason: None,
        settlement: AgentRunSettlementStatus::Owed,
        accepted_at: now,
        terminal_at: None,
    };
    // Acceptance reserves growth headroom: a run admitted here keeps room for an
    // ordinary turn. A turn that outgrows it is not stuck: the run fails clearly
    // when its next call would not fit (issue #266).
    if let Err(error) = run.check_bounds(AGENT_RUN_STATE_GROWTH_RESERVE_BYTES) {
        return refuse(error.code(), error.to_string());
    }
    // The run's context is the assignment's that created it: an entity never
    // invents one, and a context-less assignment leaves the run without one
    // ([specification 17.5]). Recorded in the same compare-and-set as the
    // acceptance, so every effect the ensuing transitions commit carries the
    // causal chain the ingress started. Recorded here and nowhere else (issue
    // #224): a refused generation, or a repeat of this assignment under
    // another context, never reaches it, so the run never adopts a context it
    // turned away or a later message's. A child's delegation result carries
    // the *child's* context, which links into the run's spans rather than
    // replacing its chain ([specification 17.4]). Recorded after the bounds
    // check, as before, so admission is unchanged.
    if envelope.has_telemetry() {
        run.loop_state
            .record_telemetry(envelope.telemetry().clone());
    }

    let generation = run.generation;
    state.run = Some(run);
    // A run whose grant carries an active-time limit holds what only a build
    // that knows schema version 3 can round-trip: an older build would load
    // it, drop the limit, and let the run carry on with none. So it is stamped
    // version 3 in the transition that gives it the limit, and an older build
    // fails closed on it from here on. A run without the limit keeps the
    // version it was created at.
    if carries_active_limit {
        state.schema_version = state
            .schema_version
            .max(CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION);
    }
    state.updated_at = now;
    acceptance(&state.scope, generation, now)
}

fn acceptance(
    scope: &AgentRunScope,
    generation: AgentAssignmentGeneration,
    accepted_at: AgentTimestampMillis,
) -> AgentExchangeResult {
    let acceptance = AgentRunAcceptance {
        run: scope.clone(),
        generation,
        accepted_at,
    };
    let payload = AgentExchangePayload::encode(AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE, &acceptance)
        .unwrap_or_else(|_| AgentExchangePayload::empty(AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE));
    AgentExchangeResult::accepted(payload)
}

fn refuse(code: &str, message: impl Into<String>) -> AgentExchangeResult {
    AgentExchangeResult::rejected(
        code,
        message,
        AgentExchangePayload::empty(AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE),
    )
}

/// Evaluates the run's fan-in group against its durable cells, persisting the
/// resolution and recording the awaiting call's bounded result table when the
/// policy resolves. Returns whether it resolved here.
///
/// Pure inputs, absorbing output: a group that already resolved evaluates to
/// nothing, so a duplicate delivery can never re-resolve or re-record.
fn try_resolve_fan_in(run: &mut AgentRun, now: AgentTimestampMillis) -> bool {
    let Some(cell) = run.loop_state.fan_in() else {
        return false;
    };
    let Some(resolution) = crate::fan_in::evaluate_fan_in(
        cell,
        run.loop_state.delegations(),
        run.loop_state.workflow_invocations(),
        now,
    ) else {
        return false;
    };
    let await_call = cell.await_call.clone();
    run.loop_state.resolve_fan_in(resolution);
    if let Some(call_id) = await_call {
        let cell = run
            .loop_state
            .fan_in()
            .expect("the group just resolved and is retained");
        let table = crate::fan_in::fan_in_result_table(
            cell,
            run.loop_state.delegations(),
            run.loop_state.workflow_invocations(),
        );
        // The table holds itself to the inline bound; if it ever did not, the
        // outcome-only table stands in, so the awaiting call always gets its
        // result. The resolution itself is already durable either way.
        let content = crate::fan_in::fan_in_result_content(cell, table);
        run.loop_state.record_tool_result(AgentToolResult {
            call_id,
            content,
            recorded_at: now,
            tool: None,
            effect_id: None,
        });
    }
    true
}

/// The parent run's half of the delegation-result exchange: record the
/// child's terminal outcome on its cell, run the deterministic fan-in step,
/// and — when the policy resolves a parked wait — complete the awaiting turn
/// ([specification 8.4 and 8.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Every fence below is the run's own durable state, so a replay past the
/// journal's bounded window converges on the recorded result rather than
/// applying twice, and a stale claim refuses on the domain's terms.
fn accept_delegation_result(
    state: &mut AgentRunState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    use crate::delegation::{AgentDelegationChildResult, AgentDelegationStatus};

    let report: crate::task::AgentDelegationReport = match envelope
        .payload()
        .decode(crate::task::AGENT_DELEGATION_RESULT_PAYLOAD_TYPE)
    {
        Ok(report) => report,
        // Version skew, not the receiver answering: the child's settle rule
        // leaves the exchange outstanding, and it converges after upgrade.
        Err(error) => return refuse("delegation-result-undecodable", error.to_string()),
    };
    if !report.status.is_terminal() {
        return refuse(
            "delegation-result-forged",
            format!(
                "a delegation result must carry a terminal status, not {}",
                report.status
            ),
        );
    }
    // The sender must be the very child task the report claims, in this
    // run's own tenant: anything else is a forgery, whatever it claims.
    let sender = match envelope.initiator() {
        AgentEntityAddress::Task(scope) => scope,
        other => {
            return refuse(
                "delegation-result-forged",
                format!("a delegation result cannot originate from {other}"),
            )
        }
    };
    if sender.tenant() != state.scope.tenant() || *sender.task() != report.child_task {
        return refuse(
            "delegation-result-forged",
            format!(
                "the delegation result claims child {}, but was sent by {}",
                report.child_task,
                sender.task()
            ),
        );
    }
    let Some(run) = state.run.as_mut() else {
        // A run that never accepted an assignment never delegated: the
        // report is undeliverable definitively, and the child settles on it.
        return refuse(
            "delegation-result-unknown-run",
            "the addressed run was never assigned, so it owns no delegations",
        );
    };
    let Some(cell) = run.loop_state.delegation(&report.delegation) else {
        // Cells live for the run's lifetime — the map is never pruned — so an
        // unknown delegation is a forgery or a misroute, not aging.
        return refuse(
            "delegation-result-unknown-delegation",
            format!("the run holds no delegation {}", report.delegation),
        );
    };
    match &cell.status {
        AgentDelegationStatus::Pending => {
            // The child exists and finished before this parent's send receipt
            // settled the cell — a real race. Not the receiver answering:
            // the child re-drives and converges once the receipt lands.
            return refuse(
                "delegation-result-early",
                "the delegation's send receipt has not settled yet; the result converges on \
                 re-drive",
            );
        }
        AgentDelegationStatus::Conflicted { .. } | AgentDelegationStatus::Failed { .. } => {
            // A settled non-created cell owns no child: whatever task sent
            // this was not created by this delegation.
            return refuse(
                "delegation-result-not-owned",
                "the delegation settled without a child this run owns",
            );
        }
        AgentDelegationStatus::ChildCreated { child_task, .. } => {
            if *child_task != report.child_task {
                return refuse(
                    "delegation-result-forged",
                    format!(
                        "the delegation created child {child_task}, not {}",
                        report.child_task
                    ),
                );
            }
        }
    }
    if !cell.child_settled() {
        let result = AgentDelegationChildResult {
            status: report.status,
            terminal_reason: report.terminal_reason.map(bounded_detail),
            result_digest: report.result_digest.clone(),
            child_run: report.child_run.clone(),
            descendants_created: report.descendants_created,
            recorded_at: now,
        };
        if let Some(cell) = run.loop_state.delegation_mut(&report.delegation) {
            cell.record_child_result(result);
        }
        // The deterministic fan-in step, in this same compare-and-set. A
        // resolution completes a parked wait only on a run that is still
        // going somewhere: a terminal or winding-down parent records the
        // evidence and resumes nothing.
        let resolved = try_resolve_fan_in(run, now);
        if resolved
            && run.loop_state.phase() == AgentLoopPhase::AwaitingChildren
            && !run.status.is_terminal()
            && run.status != AgentRunStatus::Cancelling
            && run.terminal_reason.is_none()
        {
            run.loop_state.set_phase(AgentLoopPhase::RecordingTurn);
            run.status = AgentRunStatus::Running;
        }
        state.updated_at = now;
    }
    // The recorded result may be the last outcome a winding-down parent
    // awaited: quiescence is re-checked in this same compare-and-set, so the
    // final child report terminalizes a cancelling parent
    // ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    if let Err(error) = settle_run_disposition(state, now) {
        debug_assert!(false, "disposition settle failed: {error}");
    }
    // A result already recorded — a duplicate past the journal's bounded
    // window — accepts idempotently with no further transition: the cell is
    // the durable fence.
    AgentExchangeResult::accepted(AgentExchangePayload::empty(
        crate::task::AGENT_DELEGATION_RESULT_OUTCOME_PAYLOAD_TYPE,
    ))
}

/// Applies the task's [`AgentExchangeKind::RunCancel`] request
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)): the
/// receiving half of the task → run propagation leg.
///
/// The wind-down and the journal record commit in one compare-and-set, and
/// the receipt reports the status the wind-down reached — never proof a
/// started effect stopped. A terminal run answers idempotently with its
/// terminal status: its own durable record is the fence past the journal's
/// bounded deduplication window.
fn accept_run_cancel(
    state: &mut AgentRunState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let request: crate::task::AgentRunCancelRequest = match envelope
        .payload()
        .decode(crate::task::AGENT_RUN_CANCEL_PAYLOAD_TYPE)
    {
        Ok(request) => request,
        // Version skew, not the receiver answering: the task's settle rule
        // leaves the exchange outstanding, and it converges after upgrade.
        Err(error) => return refuse("run-cancel-undecodable", error.to_string()),
    };
    // The sender must be the very task this run serves, in its own tenant:
    // anything else is a forgery, whatever it claims.
    let sender = match envelope.initiator() {
        AgentEntityAddress::Task(scope) => scope,
        other => {
            return refuse(
                "run-cancel-forged",
                format!("a run-cancel cannot originate from {other}"),
            )
        }
    };
    if sender.tenant() != state.scope.tenant() || *sender != request.task {
        return refuse(
            "run-cancel-forged",
            format!(
                "the run-cancel claims task {}, but was sent by {}",
                request.task.task(),
                sender.task()
            ),
        );
    }
    let Some(run) = state.run.as_ref() else {
        // Definitive: the task owes a run-cancel only after the run durably
        // accepted, so an unassigned entity here is a misroute the task
        // finalizes past rather than re-driving forever.
        return refuse(
            "run-cancel-unassigned",
            "the addressed run was never assigned",
        );
    };
    if *sender.task() != *run.task() {
        return refuse(
            "run-cancel-forged",
            format!("the run serves task {}, not {}", run.task(), sender.task()),
        );
    }
    if request.generation != run.generation {
        return refuse(
            "run-cancel-stale-generation",
            format!(
                "the run serves generation {}, not {}",
                run.generation, request.generation
            ),
        );
    }
    // Already winding down — a duplicate request past the journal's bounded
    // deduplication window, or a cancellation this run reached on its own —
    // answers idempotently from the durable record. Re-running the wind-down
    // would re-fence, and the fence would settle work the first wind-down
    // authorized after itself (a scheduled compensation, a chased
    // workflow-cancel) under a cell disposition that already claims it.
    let winding_down = run.status.is_terminal()
        || run.terminal_reason.is_some()
        || run.status == AgentRunStatus::Cancelling;
    if !winding_down {
        if let Err(error) = cancel(state, request.reason, now) {
            // `cancel` fails only on a terminal run, which the guard above
            // excludes; surfacing the impossible loudly beats masking it.
            return refuse("run-cancel-failed", error.to_string());
        }
    }
    let run = state.run.as_ref().expect("the run exists on this path");
    // A run that has ended says how (issue #254).
    let end = run.status.is_terminal().then(|| {
        run.terminal_reason
            .as_ref()
            .map(|reason| reason.end_report(run.loop_state.is_repeatable()))
    });
    let receipt = crate::task::AgentRunCancelReceipt {
        run: state.scope.clone(),
        status: run.status,
        end: end.flatten(),
    };
    AgentExchangeResult::accepted(
        AgentExchangePayload::encode(crate::task::AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE, &receipt)
            .unwrap_or_else(|_| {
                AgentExchangePayload::empty(crate::task::AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE)
            }),
    )
}

/// The receipt a task's handoff answer stands in for when it settles a
/// parked send ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
///
/// The send reached the task, and the task's own durable record is the proof.
/// The receipt is never persisted (the A2aHandoff arm reads only its handoff
/// id and generation), so its status label names the answer it was built
/// from.
fn handoff_answer_receipt(
    handoff: &crate::identity::AgentHandoffId,
    target_generation: Option<AgentAssignmentGeneration>,
    accepted: bool,
) -> crate::coordination::AgentA2aHandoffReceipt {
    crate::coordination::AgentA2aHandoffReceipt {
        handoff: handoff.clone(),
        target_generation,
        peer_status: if accepted { "accepted" } else { "refused" }.to_string(),
    }
}

/// Resolves the run's parked handoff send as executed, from the task's
/// answer, and drops the reconciliation checkpoint parked on it
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md),
/// [11.5](../../../docs/plans/rakka-agent/spec.md),
/// [12.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// The resolution is exactly the one a `ConfirmedExecuted` decision carrying
/// the receipt would apply. The generation's attempts were billed when it
/// parked, so nothing is billed again, and the evidence the park recorded
/// stays as the generation's history. Answers whether there was a parked send
/// to settle: a live run whose handoff cell holds an `Indeterminate` send
/// (issue #106).
fn settle_parked_handoff_send(
    state: &mut AgentRunState,
    receipt: crate::coordination::AgentA2aHandoffReceipt,
    now: AgentTimestampMillis,
) -> AgentRunResult<bool> {
    let parked = state.run().and_then(|run| {
        if run.status.is_terminal() {
            return None;
        }
        let cell = run.loop_state.handoff()?;
        run.loop_state
            .indeterminate_effects()
            .find(|effect| effect.effect_id == cell.record.effect)
            .map(|effect| (effect.effect_id.clone(), effect.generation))
    });
    let Some((effect_id, generation)) = parked else {
        return Ok(false);
    };
    // This applies exactly the resolution a `ConfirmedExecuted` decision
    // would, so it is recorded as that reconciliation (issue #119): decided by
    // deterministic policy, since the evidence is the task's durable answer,
    // not a person; naming the checkpoint it retires; and queued before the
    // outcome is applied, as every reconciliation is. A generation settles
    // once, so its slot cannot meet a person's `reconcile` for it.
    //
    // That invariant depends on nothing after this queue failing:
    // `accept_handoff_result` turns an error here into `handoff-result-failed`,
    // an UNSETTLEABLE refusal (not memoized; the half-applied clone, queued
    // `reconcile` included, is sealed and persisted), so a redelivery would
    // re-run the transition and queue the same identity again, leaving a hole.
    // Every step below is infallible today: the effect comes from the `parked`
    // lookup, `receipt.handoff == cell.record.handoff` is enforced by
    // `handoff-forged`, and `run_mut` cannot fail on a run that parked it.
    debug_assert!(state.run.is_some(), "a parked handoff send has a run");
    queue_reconcile(
        state,
        &effect_id,
        generation,
        AgentDecisionSource::DeterministicPolicy,
        AgentDecisionOutcome::ConfirmedExecuted,
        now,
    )?;
    apply_effect_outcome(
        state,
        &effect_id,
        &AgentRunEffectOutcome::A2aHandoff { receipt },
        now,
    )?;
    drop_reconciliation_checkpoint(state, &effect_id, generation)?;
    Ok(true)
}

/// Applies the task's [`AgentExchangeKind::HandoffResult`] notice
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)): the
/// receiving half of the task → source-run resolution leg.
///
/// An accepted resolution settles the cell, records the call's bounded
/// success result, and stamps the `HandedOff` terminal reason — all in this
/// one compare-and-set, which is what makes `HandedOff` strictly after
/// durable target acceptance. A refusal settles the cell, releases the
/// fence, and resumes the turn with the failed tool result the model
/// corrects course from. A settled cell answers idempotently — it is the
/// durable fence past the journal's bounded deduplication window — with one
/// exception: an accepted resolution contradicting a cell that settled
/// under a *local* failure corrects the record instead of being absorbed,
/// because the task's durable acceptance is where responsibility actually
/// went. On a live run the correction applies as a first resolution would;
/// on an already-terminal run only the cell is corrected — the terminal
/// status is history and stands.
fn accept_handoff_result(
    state: &mut AgentRunState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let notice: crate::task::AgentHandoffResultNotice = match envelope
        .payload()
        .decode(crate::task::AGENT_HANDOFF_RESULT_PAYLOAD_TYPE)
    {
        Ok(notice) => notice,
        // Version skew, not the receiver answering: the task's settle rule
        // leaves the exchange outstanding, and it converges after upgrade.
        Err(error) => return refuse("handoff-result-undecodable", error.to_string()),
    };
    // The sender must be the very task this run serves, in its own tenant:
    // anything else is a forgery, whatever it claims.
    let sender = match envelope.initiator() {
        AgentEntityAddress::Task(scope) => scope,
        other => {
            return refuse(
                "handoff-forged",
                format!("a handoff result cannot originate from {other}"),
            )
        }
    };
    if sender.tenant() != state.scope.tenant() || *sender != notice.task {
        return refuse(
            "handoff-forged",
            format!(
                "the handoff result claims task {}, but was sent by {}",
                notice.task.task(),
                sender.task()
            ),
        );
    }
    let Some(run) = state.run.as_ref() else {
        // Definitive: the task owes a handoff result only to the source run
        // its provenance records, so an unassigned entity here is a misroute
        // the task settles past rather than re-driving forever.
        return refuse("handoff-not-held", "the addressed run was never assigned");
    };
    if *sender.task() != *run.task() {
        return refuse(
            "handoff-forged",
            format!("the run serves task {}, not {}", run.task(), sender.task()),
        );
    }
    let Some(cell) = run.loop_state.handoff() else {
        // Definitive for the same reason: a run without a handoff cell never
        // initiated one, and the provenance that owed this notice names a
        // source that cannot be this run.
        return refuse("handoff-not-held", "the run holds no handoff");
    };
    if cell.record.handoff != notice.handoff {
        // The one check with no cancel analog: the notice must resolve the
        // very handoff this run committed.
        return refuse(
            "handoff-forged",
            format!(
                "the run's handoff is {}, not {}",
                cell.record.handoff, notice.handoff
            ),
        );
    }
    if cell.status.is_settled() {
        // A settled cell absorbs duplicates past the journal's bounded
        // window — with one exception. An `Accepted` resolution arriving at
        // a cell that settled under a *local* failure — a fenced wind-down,
        // a reconciliation decision an ambiguously failed write later
        // contradicted — is not a duplicate: the task's durable record says
        // responsibility transferred, and the run's local belief must not
        // absorb it. The contradiction falls through so the acceptance
        // corrects the record; everything else answers idempotently.
        let contradicted = matches!(
            &notice.resolution,
            crate::task::AgentHandoffResolutionNotice::Accepted { .. }
        ) && !matches!(
            cell.status,
            crate::coordination::AgentHandoffStatus::Accepted { .. }
        );
        if !contradicted {
            return AgentExchangeResult::accepted(AgentExchangePayload::empty(
                crate::task::AGENT_HANDOFF_RESULT_RECEIPT_PAYLOAD_TYPE,
            ));
        }
        if run.status.is_terminal() {
            // The run already terminalized under the wind-down that settled
            // this cell; its terminal status and reason are history and
            // stand. The cell alone is corrected, so the collaboration and
            // goal views carry the durable truth: responsibility moved to
            // the target.
            let correct = |state: &mut AgentRunState| -> AgentRunResult<()> {
                let crate::task::AgentHandoffResolutionNotice::Accepted {
                    target_run,
                    generation,
                } = &notice.resolution
                else {
                    return Ok(());
                };
                let run = state.run_mut()?;
                if let Some(cell) = run.loop_state.handoff_mut() {
                    cell.correct_accepted(target_run.clone(), *generation, now);
                }
                Ok(())
            };
            if let Err(error) = correct(state) {
                return refuse("handoff-result-failed", error.to_string());
            }
            state.updated_at = now;
            return AgentExchangeResult::accepted(AgentExchangePayload::empty(
                crate::task::AGENT_HANDOFF_RESULT_RECEIPT_PAYLOAD_TYPE,
            ));
        }
        // A live run falls through: the acceptance applies exactly as a
        // first resolution would, correcting the cell and terminalizing
        // `HandedOff` — the earlier failed tool result stands (results
        // deduplicate by call), and the run stops spending budget on a task
        // it no longer owns.
    }
    let call_id = cell.record.call_id.clone();
    let target = cell.record.resolved.agent.clone();
    let winding_down = run.terminal_reason.is_some() || run.status == AgentRunStatus::Cancelling;
    let apply = || -> AgentRunResult<()> {
        // A send parked `Indeterminate`, because its probe could not read the
        // transfer, is settled first. This notice is the task's durable record
        // of the transfer, which is exactly what the reconciliation checkpoint
        // waits for. Both answers prove the send executed (a refusal is owed
        // only for a transfer the task recorded), so the generation resolves
        // as executed and its checkpoint drops, in this same compare-and-set
        // (issue #106).
        let receipt = match &notice.resolution {
            crate::task::AgentHandoffResolutionNotice::Accepted { generation, .. } => {
                handoff_answer_receipt(&notice.handoff, Some(*generation), true)
            }
            crate::task::AgentHandoffResolutionNotice::Refused { .. } => {
                handoff_answer_receipt(&notice.handoff, None, false)
            }
        };
        settle_parked_handoff_send(state, receipt, now)?;
        match &notice.resolution {
            crate::task::AgentHandoffResolutionNotice::Accepted {
                target_run,
                generation,
            } => {
                let scope = state.scope.clone();
                let run = state.run_mut()?;
                if let Some(cell) = run.loop_state.handoff_mut() {
                    // `correct_accepted`, not `settle_accepted`: on the
                    // ordinary unsettled path the two act identically, and
                    // on the contradicted path above only the correction may
                    // rewrite the locally settled failure.
                    cell.correct_accepted(target_run.clone(), *generation, now);
                }
                let content = AgentTaskContent::inline(serde_json::json!({
                    "handoff": notice.handoff.as_str(),
                    "target_run": target_run.as_str(),
                    "status": "accepted",
                }))
                .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                let effect_id = run
                    .loop_state
                    .handoff()
                    .map(|cell| cell.record.effect.clone());
                run.loop_state.record_tool_result(AgentToolResult {
                    call_id,
                    content,
                    recorded_at: now,
                    tool: None,
                    effect_id,
                });
                // Responsibility durably moved, so `HandedOff` wins over any
                // standing wind-down reason: recording `Cancelled` — or a
                // resumed-run failure — here would claim the task's work
                // stopped with this run, which the task's own durable record
                // contradicts.
                run.terminal_reason = Some(AgentRunTerminalReason::HandedOff {
                    handoff: notice.handoff.clone(),
                    target,
                });
                // A handed-off run dispatches nothing further, so whatever it
                // committed and never sent is fenced here, as any wind-down
                // fences it. The case is a re-send that a `ConfirmedNotExecuted`
                // decision authorized and this notice beat to the dispatch
                // pass: the winding-down run may not dispatch it, and left
                // `Pending` it would hold the wind-down open forever. The
                // fence's own cell settle is first-writer-wins, so the
                // acceptance above stands (issue #106). A gated re-send
                // waits behind a fresh gate, which closes with it
                // (issue #133).
                fence_unsent(run, &scope, false, now);
                Ok(())
            }
            crate::task::AgentHandoffResolutionNotice::Refused { code } => {
                let run = state.run_mut()?;
                if let Some(cell) = run.loop_state.handoff_mut() {
                    cell.settle_refused(bounded_detail(code.clone()), now);
                }
                let content = AgentTaskContent::inline(serde_json::json!({
                    "error": bounded_detail(code.clone()),
                    "message": "the handoff was refused; the run continues to own its task",
                }))
                .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                let effect_id = run
                    .loop_state
                    .handoff()
                    .map(|cell| cell.record.effect.clone());
                run.loop_state.record_tool_result(AgentToolResult {
                    call_id,
                    content,
                    recorded_at: now,
                    tool: None,
                    effect_id,
                });
                if !winding_down {
                    // The fence released, so the turn rests where any other
                    // resolved call leaves it, once the last of its effects
                    // is back, and the model corrects course.
                    rest_turn_if_settled(run);
                }
                Ok(())
            }
        }
    };
    if let Err(error) = apply() {
        return refuse("handoff-result-failed", error.to_string());
    }
    // The settlement may have completed the run — terminalizing `HandedOff`
    // on acceptance, or releasing a winding-down source into its cancellation
    // terminal on refusal.
    if let Err(error) = settle_run_disposition(state, now) {
        debug_assert!(false, "disposition settle failed: {error}");
    }
    AgentExchangeResult::accepted(AgentExchangePayload::empty(
        crate::task::AGENT_HANDOFF_RESULT_RECEIPT_PAYLOAD_TYPE,
    ))
}

/// The bounded reason a chased child's cancellation marker records.
fn chase_reason(run: &AgentRun) -> String {
    match &run.terminal_reason {
        Some(AgentRunTerminalReason::CancellationRequested { reason }) => reason.clone(),
        Some(other) => other.code().to_string(),
        None => "fan-in-straggler".to_string(),
    }
}

/// The chase context of one run ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)):
/// whether every created child sits in a cancelled scope, and the members a
/// resolved fan-in group left behind without a terminal report — the
/// stragglers a deadline marked timed out, or an early `Any`/`Quorum`
/// satisfaction moved past.
///
/// The straggler set is [`crate::fan_in::unreported_members`], not
/// `unresolved_members`: a fired deadline marks its stragglers timed out
/// *before* resolving the group, so the unresolved set is empty by the time
/// the chase reads it and the deadline branch would chase nobody.
///
/// A run that waits for a call it sent before a decided end is `Cancelling`
/// too, and its scope is not cancelled: its result was accepted, or its
/// proposal refused, and it does to its children what it did when it ended
/// on the spot. It still chases a straggler, as any run that has not ended
/// does. So `Cancelling` is read as a cancelled scope only where the
/// recorded reason is not a decided end
/// ([`AgentRunTerminalReason::is_decided_end`]; issues #123, #172 and #173).
fn chase_context(run: &AgentRun) -> (bool, Vec<crate::fan_in::AgentFanInMemberId>) {
    let waits_for_a_decided_end = run
        .terminal_reason
        .as_ref()
        .is_some_and(AgentRunTerminalReason::is_decided_end);
    let winding_down_cancelled = matches!(
        run.terminal_reason,
        Some(AgentRunTerminalReason::CancellationRequested { .. })
    ) || run.status == AgentRunStatus::Cancelled
        || (run.status == AgentRunStatus::Cancelling && !waits_for_a_decided_end);
    let stragglers = run
        .loop_state
        .fan_in()
        .filter(|cell| cell.resolution.is_some())
        .map(|cell| {
            crate::fan_in::unreported_members(
                cell,
                run.loop_state.delegations(),
                run.loop_state.workflow_invocations(),
            )
        })
        .unwrap_or_default();
    (winding_down_cancelled, stragglers)
}

/// The started, unsettled workflow invocations the wind-down or straggler
/// chase owes a cancel decision for right now
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)). The cell's
/// recorded disposition is the durable once-guard.
///
/// A cell an earlier build recorded `Unaffordable` is owed a decision too
/// (issue #257): this build never refuses a cancel for the run's attempts,
/// so it reads that mark as no decision (`cancel_undecided` on the cell),
/// and the next pass records its decision under every other condition here:
/// the cancel, or `Unsupported` when the descriptor no longer supports
/// cancellation. A pass that has reached the per-run outstanding-effect
/// bound leaves the cell to a later one. An earlier build in the same fleet
/// may record `Unaffordable` again, and the next pass of this build repairs
/// it again.
fn chased_workflow_invocations(run: &AgentRun) -> Vec<AgentWorkflowInvocationId> {
    use crate::workflow_tool::AgentWorkflowInvocationStatus;

    let (winding_down_cancelled, straggler_members) = chase_context(run);
    let stragglers: std::collections::BTreeSet<AgentWorkflowInvocationId> = straggler_members
        .into_iter()
        .filter_map(|member| match member {
            crate::fan_in::AgentFanInMemberId::WorkflowInvocation(id) => Some(id),
            _ => None,
        })
        .collect();
    if !winding_down_cancelled && stragglers.is_empty() {
        return Vec::new();
    }
    run.loop_state
        .workflow_invocations()
        .iter()
        .filter(|(id, cell)| {
            matches!(cell.status, AgentWorkflowInvocationStatus::Started { .. })
                && !cell.child_settled()
                && cell.cancel_undecided()
                && (winding_down_cancelled || stragglers.contains(*id))
        })
        .map(|(id, _)| id.clone())
        .collect()
}

/// Every delegation-cancel exchange this run owes right now
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)): the
/// parent → child propagation leg, and the straggler chase, as one pure
/// condition over durable state.
///
/// A created, unsettled child is chased when the run is winding down under a
/// cancellation — every child is then in the cancelled scope — or when the
/// fan-in group has resolved without it: a deadline marked it timed out, or
/// an early `Any`/`Quorum` satisfaction left it behind, and either way the
/// group no longer waits for work the parent no longer wants. The cell's
/// settled cancel outcome is the durable once-guard past the journal's
/// bounded window; owed cancels never touch the run's own terminal reason,
/// so a chase can never wind the parent down.
fn owed_child_cancel_exchanges(
    state: &AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
    use crate::delegation::AgentDelegationStatus;

    let Some(run) = state.run.as_ref() else {
        return Ok(Vec::new());
    };
    let (winding_down_cancelled, straggler_members) = chase_context(run);
    let stragglers: std::collections::BTreeSet<crate::identity::AgentDelegationId> =
        straggler_members
            .into_iter()
            .filter_map(|member| match member {
                crate::fan_in::AgentFanInMemberId::Delegation(id) => Some(id),
                _ => None,
            })
            .collect();
    if !winding_down_cancelled && stragglers.is_empty() {
        return Ok(Vec::new());
    }

    let mut owed = Vec::new();
    for (id, cell) in run.loop_state.delegations() {
        let AgentDelegationStatus::ChildCreated { child_task, .. } = &cell.status else {
            continue;
        };
        if cell.child_settled() || cell.cancel.is_some() {
            continue;
        }
        if !(winding_down_cancelled || stragglers.contains(id)) {
            continue;
        }
        let operation_id =
            crate::delegation::delegation_cancel_operation_id(state.scope.tenant(), id)?;
        if state.journal.has_initiated(&operation_id) {
            continue;
        }
        let request = crate::task::AgentDelegationCancelRequest {
            delegation: id.clone(),
            child_task: child_task.clone(),
            reason: if winding_down_cancelled {
                chase_reason(run)
            } else {
                "fan-in-straggler".to_string()
            },
        };
        let payload = AgentExchangePayload::encode(
            crate::task::AGENT_DELEGATION_CANCEL_PAYLOAD_TYPE,
            &request,
        )?;
        let child_scope = AgentTaskScope::new(state.scope.tenant().clone(), child_task.clone())?;
        owed.push(AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::DelegationCancel,
            AgentEntityAddress::Run(state.scope.clone()),
            AgentEntityAddress::Task(child_scope),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?);
    }
    Ok(owed)
}

/// Records the child's answer to a delegation-cancel exchange on its cell:
/// the durable once-guard, and the request's observable outcome.
fn settle_delegation_cancel(
    state: &mut AgentRunState,
    envelope: &AgentExchangeEnvelope,
    result: &AgentExchangeResult,
    now: AgentTimestampMillis,
) {
    use crate::delegation::AgentDelegationCancelOutcome;

    let request: crate::task::AgentDelegationCancelRequest = match envelope
        .payload()
        .decode(crate::task::AGENT_DELEGATION_CANCEL_PAYLOAD_TYPE)
    {
        Ok(request) => request,
        Err(error) => {
            // This entity encoded the payload it is now settling; a decode
            // failure is a construction bug surfaced loudly in tests.
            debug_assert!(false, "delegation-cancel payload undecodable: {error}");
            return;
        }
    };
    let Some(run) = state.run.as_mut() else {
        return;
    };
    let outcome = if result.is_accepted() {
        AgentDelegationCancelOutcome::Accepted { settled_at: now }
    } else {
        AgentDelegationCancelOutcome::Refused {
            code: bounded_detail(result.status().rejection_code().unwrap_or("refused")),
            settled_at: now,
        }
    };
    if let Some(cell) = run.loop_state.delegation_mut(&request.delegation) {
        cell.record_cancel_outcome(outcome);
        state.updated_at = now;
    }
    // A definitive refusal releases the cell from the subtree quiesce
    // condition — the child can never report — so it may have been the last
    // outcome a winding-down parent was waiting on. Re-checking here is what
    // makes the release terminalize the parent rather than leaving it
    // `Cancelling` until some unrelated transition happens to run.
    if let Err(error) = settle_run_disposition(state, now) {
        debug_assert!(false, "disposition settle failed: {error}");
    }
}

/// Derives the stable id of one ledger exchange a run owes its task.
///
/// The id is derived from durable identity alone, so a run lost before its
/// settlement reached the task re-drives *the same* operation, and the task's
/// escrow answers from what it already recorded rather than crediting twice
/// ([specification 18](../../../docs/plans/rakka-agent/spec.md) scenario 61).
/// The step is part of the id because settlement and return are two commands
/// against one child escrow, and one id could not name both.
pub fn ledger_operation_id(
    scope: &AgentRunScope,
    kind: AgentExchangeKind,
    sequence: u64,
) -> Result<AgentOperationId, AgentIdentityError> {
    let operation = match kind {
        AgentExchangeKind::BudgetAllocation => AgentOperationKind::BudgetAllocation,
        _ => AgentOperationKind::BudgetSettlement,
    };
    AgentOperationId::new(
        operation,
        [
            scope.tenant().as_str(),
            scope.agent().as_str(),
            scope.run().as_str(),
            kind.as_label(),
            &sequence.to_string(),
        ],
    )
}

/// The ledger exchange a terminal run owes its task next, if it owes one.
///
/// A terminal run hands its escrow back in two ordered steps — settle what it
/// consumed, then return what it did not
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)) — and its
/// [`AgentRunSettlementStatus`] is what sequences them across passivation and
/// recovery. Each step's envelope is derived from durable identity alone, so a
/// run lost mid-exchange re-drives *the same* operation id and the task's escrow
/// answers it from what it already recorded, never crediting the parent twice
/// ([specification 18](../../../docs/plans/rakka-agent/spec.md) scenario 61).
///
/// The return carries no amount: the task recorded what it escrowed and has
/// already applied the settlement, so it computes the remainder. The run only
/// says "I am done with this escrow."
fn owed_ledger_exchange(
    state: &AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let Some(run) = state.run.as_ref() else {
        return Ok(Vec::new());
    };
    let task = AgentTaskScope::new(scope.tenant().clone(), run.task().clone())?;

    // A parked run owes its parent a top-up request. A run is never both parked
    // and terminal: `terminate` clears the park, so these two branches never
    // both fire.
    if let Some(top_up) = run.loop_state.pending_top_up() {
        if !run.status.is_terminal() {
            let request = crate::task::AgentBudgetTopUpRequest {
                run: scope.clone(),
                generation: run.generation,
                sequence: top_up.sequence,
                exhaustion: top_up.exhaustion,
            };
            let payload = AgentExchangePayload::encode(
                crate::task::AGENT_BUDGET_TOP_UP_PAYLOAD_TYPE,
                &request,
            )?;
            let operation_id =
                ledger_operation_id(&scope, AgentExchangeKind::BudgetAllocation, top_up.sequence)?;
            let envelope = AgentExchangeEnvelope::new(
                operation_id.clone(),
                AgentExchangeKind::BudgetAllocation,
                AgentEntityAddress::Run(scope.clone()),
                AgentEntityAddress::Task(task),
                payload,
                AgentCorrelationId::new(operation_id.as_str()),
                now,
            )?;
            return Ok(vec![envelope]);
        }
    }

    // Settlement travels only after a known terminal outcome: a live run may
    // still spend what it holds, so its consumption is not yet a fact.
    if !run.status.is_terminal() {
        return Ok(Vec::new());
    }

    let (kind, payload) = match run.settlement {
        AgentRunSettlementStatus::Owed => {
            let settlement = crate::task::AgentBudgetSettlement {
                run: scope.clone(),
                generation: run.generation,
                consumed: run.loop_state.budget().consumption(),
            };
            (
                AgentExchangeKind::BudgetSettlement,
                AgentExchangePayload::encode(
                    crate::task::AGENT_BUDGET_SETTLEMENT_PAYLOAD_TYPE,
                    &settlement,
                )?,
            )
        }
        AgentRunSettlementStatus::Settled => {
            let release = crate::task::AgentBudgetReturn {
                run: scope.clone(),
                generation: run.generation,
            };
            (
                AgentExchangeKind::BudgetReturn,
                AgentExchangePayload::encode(
                    crate::task::AGENT_BUDGET_RETURN_PAYLOAD_TYPE,
                    &release,
                )?,
            )
        }
        AgentRunSettlementStatus::Returned => return Ok(Vec::new()),
    };

    let operation_id = ledger_operation_id(&scope, kind, 0)?;
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        kind,
        AgentEntityAddress::Run(scope.clone()),
        AgentEntityAddress::Task(task),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        now,
    )?;
    Ok(vec![envelope])
}

/// The goal-evaluation exchange the run owes its task, if it owes one
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// Owed from the durable cell alone — a completed record whose exchange has
/// not settled — so a run lost at any point after the outcome committed
/// re-owes the identical envelope and the journal deduplicates it. A terminal
/// run still owes it: the record must reach the coordinating task however the
/// run itself ended, and the decision door fences whatever no longer applies.
fn owed_goal_evaluation_exchange(
    state: &AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let Some(run) = state.run.as_ref() else {
        return Ok(Vec::new());
    };
    let Some(cell) = run.loop_state.goal_evaluation() else {
        return Ok(Vec::new());
    };
    if cell.reported {
        return Ok(Vec::new());
    }
    let task = AgentTaskScope::new(scope.tenant().clone(), run.task().clone())?;
    let payload = AgentExchangePayload::encode(
        crate::task::AGENT_GOAL_EVALUATION_PAYLOAD_TYPE,
        cell.record.as_ref(),
    )?;
    let operation_id = cell.exchange_operation_id.clone();
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::GoalEvaluation,
        AgentEntityAddress::Run(scope.clone()),
        AgentEntityAddress::Task(task),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        now,
    )?;
    Ok(vec![envelope])
}

/// Every exchange the run owes right now: the ledger steps, plus the
/// goal-evaluation report.
fn owed_run_exchanges(
    state: &AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
    let mut owed = owed_ledger_exchange(state, now)?;
    owed.extend(owed_goal_evaluation_exchange(state, now)?);
    owed.extend(owed_child_cancel_exchanges(state, now)?);
    Ok(owed)
}

/// Records the decision door's answer to the reported evaluation: accepted, or
/// refused under the door's own code. Either way the cell settles — a refused
/// evaluation is never re-driven; the caller re-evaluates at the current
/// criteria revision.
fn settle_goal_evaluation_exchange(
    state: &mut AgentRunState,
    envelope: &AgentExchangeEnvelope,
    result: &AgentExchangeResult,
    now: AgentTimestampMillis,
) {
    let Some(run) = state.run.as_mut() else {
        return;
    };
    // Settle the cell this reply actually answers. The journal deduplicates
    // replies before a participant sees them, so a mismatch is unreachable
    // today — but the cell is durable state holding at most one report, and a
    // reply for an evaluation a successor has already replaced must never mark
    // that successor reported and strand its own crossing.
    if run
        .loop_state
        .goal_evaluation()
        .is_none_or(|cell| &cell.exchange_operation_id != envelope.operation_id())
    {
        return;
    }
    let refusal = if result.is_accepted() {
        None
    } else {
        Some(bounded_escaped(
            result.status().rejection_code().unwrap_or("refused"),
            AGENT_RUN_DETAIL_MAX_LENGTH,
        ))
    };
    run.loop_state.settle_goal_evaluation(refusal);
    state.updated_at = now;
}

/// Applies the parent's decision on a top-up request
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// A grant that relieves the exhausted ceiling clears the park, so the run
/// re-attempts the charge it was blocked on and continues. A grant of nothing —
/// the parent's honest answer when it has nothing left — or a durable rejection
/// stops the run with the *original* structured exhaustion, because a run must
/// not park on an empty answer forever.
///
/// A grant that arrives after the run has ended is ignored: the end cleared
/// the park, and the task's escrow already recorded the grant and frees it on
/// the run's return, so there is nothing for the run to do.
///
/// The grant moves no status. A run parks under `Running` and takes no step
/// while it is parked, so it is `Running` still when the grant arrives unless
/// something else has moved it: a cancel or a failed call began its
/// wind-down, an outcome came back unknown, a gate opened. That wait is not
/// the grant's to end. The grant is credited and the park cleared, and the
/// run goes on from where it waits when that wait ends, or not at all if it
/// is winding down. Setting `Running` here let the loop take another turn on
/// a cancelled run, whose calls a run that is winding down never sends, and
/// past an unknown outcome, whose reconciliation was still open (issues
/// #123, #172 and #173). A grant of nothing ends a run that is winding down
/// as out of budget, as it ends any run.
fn apply_top_up_grant(
    state: &mut AgentRunState,
    result: &AgentExchangeResult,
    now: AgentTimestampMillis,
) {
    let Some(pending) = state
        .run
        .as_ref()
        .and_then(|run| run.loop_state.pending_top_up().copied())
    else {
        return;
    };

    let granted = if result.is_accepted() {
        result
            .payload()
            .decode::<AgentBudgetLedgerOutcome>(AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE)
            .ok()
            .and_then(|outcome| outcome.granted)
            .unwrap_or_else(AgentBudgetAllocation::nothing)
    } else {
        // A durable rejection is a decision too: the parent will not grant, so
        // the run stops exactly as it would on a zero grant.
        AgentBudgetAllocation::nothing()
    };

    // The run resumes iff the parent gave it *more* in the dimension it ran out
    // of. A grant of nothing there cannot change whether the blocked charge
    // succeeds, so re-attempting would re-park on the same ceiling forever —
    // this is the "must not park on an empty answer" rule. A non-zero grant is
    // worth re-attempting: a fan-out larger than one grant re-parks and asks
    // again, and since each grant strictly reduces the parent's headroom, the
    // asking terminates when the parent finally has nothing left.
    let relieved = granted.get(pending.exhaustion.dimension) != Some(0);
    {
        let Some(run) = state.run.as_mut() else {
            return;
        };
        run.loop_state
            .budget_mut()
            .credit(&granted, pending.sequence);
        run.loop_state.clear_pending_top_up();
    }

    if relieved {
        // The grant relieves the park and moves no status. A run parks
        // under `Running` (`park_for_top_up`) and is `Running` still unless
        // something else has moved it since, and that wait is not the
        // grant's to end.
        state.updated_at = now;
    } else {
        let _ended = end_when_settled(
            state,
            AgentRunTerminalReason::BudgetExhausted {
                exhaustion: pending.exhaustion,
            },
            now,
        );
    }
}

/// Records that one ledger exchange the run owed has been acknowledged.
fn settle_ledger_exchange(
    state: &mut AgentRunState,
    kind: AgentExchangeKind,
    now: AgentTimestampMillis,
) {
    let Some(run) = state.run.as_mut() else {
        return;
    };
    match kind {
        AgentExchangeKind::BudgetSettlement => run.settlement = AgentRunSettlementStatus::Settled,
        AgentExchangeKind::BudgetReturn => run.settlement = AgentRunSettlementStatus::Returned,
        _ => return,
    }
    state.updated_at = now;
}

/// One bounded loop transition, and whatever it now owes.
///
/// This is the execution rule in code: it advances the loop by exactly one
/// phase, and everything it decided — the effect, the wait, the exchange —
/// commits with it in one compare-and-set
/// ([specification 9.5](../../../docs/plans/rakka-agent/spec.md)).
fn advance_once(
    state: &mut AgentRunState,
    policies: &AgentEffectPolicies,
    session_memory: bool,
    delegation: Option<&crate::delegation::AgentRunDelegationConfig>,
    workflow: Option<&crate::workflow_tool::AgentRunWorkflowConfig>,
    now: AgentTimestampMillis,
) -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let Some(run) = state.run.as_ref() else {
        return Ok(Vec::new());
    };
    if run.needs_park_repair() {
        // A park a binary before issue #106 left unresolvable, and an ended
        // run's outside-the-turn park (#120): give it its checkpoint, or
        // settle the send its task already answered. A repair that
        // terminalizes the run owes what any terminalization owes, in this
        // same compare-and-set ([`AgentRun::needs_park_repair`]).
        repair_park(state, policies, now)?;
        return owed_run_exchanges(state, now);
    }
    if run.needs_unpark() || run.needs_gate_wait_release() || run.needs_decided_end() {
        // A record a binary before issue #131 left parked in reconciliation
        // after its park was answered: nothing is left to reconcile, and
        // nothing would ever write its status. The disposition settle takes
        // it out of the park, as it does for an answer under this binary. A
        // record that was winding down ends there, and owes what any
        // terminalization owes ([`AgentRun::needs_unpark`]).
        //
        // And a record a binary before issue #166 left on an approval or
        // authorization wait whose gate had closed without a grant: the same
        // settle releases it ([`AgentRun::needs_gate_wait_release`]).
        //
        // And a record whose end was decided, which an older binary left
        // waiting with no call out: the same settle ends it
        // ([`AgentRun::needs_decided_end`]).
        settle_run_disposition(state, now)?;
        return owed_run_exchanges(state, now);
    }
    if state.needs_answered_proposal_drop() {
        // A record a binary before issues #123, #172 and #173 left winding
        // down over a proposal its task had already answered: drop the
        // proposal, as the transition that takes the answer does under this
        // binary, and let the disposition end the wind-down if that was all
        // it waited for ([`AgentRunState::needs_answered_proposal_drop`]).
        state.run_mut()?.loop_state.clear_answered_proposal();
        settle_run_disposition(state, now)?;
        return owed_run_exchanges(state, now);
    }
    if run.needs_wind_down_rest() {
        // A record a binary before issues #123, #172 and #173 left winding
        // down and off its rest: on a status that permits the loop a step,
        // or with a call it committed after the wind-down began and never
        // sent. Run the fence the wind-down owed, which cancels the call and
        // closes its gate if it had one, and let the disposition put the run
        // on its rest, or end it if the call was all it waited for. This
        // comes before the loop's own step, which such a run must not take
        // ([`AgentRun::needs_wind_down_rest`]).
        fence_unsent(state.run_mut()?, &scope, false, now);
        settle_run_disposition(state, now)?;
        return owed_run_exchanges(state, now);
    }
    if run.needs_park() {
        // A record a binary before issue #186 left going past an unknown
        // outcome: its task's rejection, or its fan-in deadline, wrote
        // `Running` over the reconciliation park. Put it back on the park,
        // as the transition should have, before the loop's own step, which
        // such a run must not take ([`AgentRun::needs_park`]). It asks no
        // run the wind-down's repair above asks, so the order of the two
        // decides nothing.
        settle_run_disposition(state, now)?;
        return owed_run_exchanges(state, now);
    }
    if run.needs_turn_reopen() {
        // A record a binary before issue #189 left with its turn rested over
        // a call of its own that is out or unknown. Open the turn again,
        // before the loop's own step, which would record it
        // ([`AgentRun::needs_turn_reopen`]).
        reopen_rested_turn(state, now)?;
        return Ok(Vec::new());
    }
    if run.needs_gate_close() {
        // A record a binary before issue #133 left holding an approval or an
        // authorization nothing can answer: the gate of a call its fence
        // cancelled, or of one its end never cancelled. Close it, as the
        // fence and the end do under this binary
        // ([`AgentRun::needs_gate_close`]).
        close_what_nothing_can_answer(state, now)?;
        return owed_run_exchanges(state, now);
    }
    if run.needs_turn_rest() {
        // A record a binary before gap slice 3 left wedged: its turn is
        // over and nothing will ever rest it. Rest it here, as the tool arm
        // would have, and let the next step fold the turn
        // ([`AgentRun::needs_turn_rest`]).
        rest_unrested_turn(state, now)?;
        return Ok(Vec::new());
    }
    if !run.can_advance() {
        return Ok(Vec::new());
    }

    let mut owed = match run.loop_state.phase() {
        AgentLoopPhase::PreparingContext => {
            prepare_context(state, &scope, policies, session_memory, now).map(|()| Vec::new())
        }
        AgentLoopPhase::EvaluatingModelOutput => {
            evaluate_model_output(state, &scope, policies, delegation, workflow, now)
                .map(|()| Vec::new())
        }
        AgentLoopPhase::RecordingTurn => {
            record_turn(state, &scope, session_memory, now).map(|()| Vec::new())
        }
        AgentLoopPhase::DecidingContinuation => decide_continuation(state, &scope, now),
        // `can_advance` already excluded these.
        AgentLoopPhase::AwaitingModel
        | AgentLoopPhase::AwaitingTools
        | AgentLoopPhase::AwaitingChildren
        | AgentLoopPhase::Suspended
        | AgentLoopPhase::Complete => Ok(Vec::new()),
    }?;
    // A transition that reached a terminal outcome — a budget exhaustion here, a
    // rejection the loop cannot iterate past — hands the run's escrow back in the
    // same compare-and-set that made it terminal, exactly as it persists the
    // effect or wait it decided ([specification 9.7]). The settlement rides the
    // run's own journal and is delivered by the courier, never from inside this
    // transition.
    owed.extend(owed_run_exchanges(state, now)?);
    Ok(owed)
}

/// Fails a run whose record is too full for its next call, and returns the
/// exchanges its end owes (issue #266).
///
/// A step that would commit a call to a record past
/// [`AGENT_RUN_MATERIALIZED_MAX_BYTES`] is refused
/// ([`AgentRun::check_new_work`]), and trying it again would be refused the
/// same way. So the run ends instead of staying stuck. `state` is the record
/// from before that step, whose own transition was discarded: nothing of it
/// is held or charged, and the tokens of a model turn it was evaluating are
/// not charged either, as when a person cancels a run there.
///
/// The run winds down as it does when a call fails: it cancels what it never
/// sent, waits for what is out, and cancels its children. Its reason is
/// [`AgentRunTerminalReason::EffectFailed`] with the code
/// `run-state-too-large`, and it names the first call the step would have
/// committed. That call's slot is used up, so a call the run commits as it
/// ends, such as a workflow's cancel, takes another id. The failure is not
/// repeatable: the run's earlier calls have taken effect, and the same work
/// tends to fill the same record.
///
/// A run that has ended or is winding down is left as it is.
fn fail_full_run(
    state: &mut AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    if run.status.is_terminal() || run.winding_down() {
        return Ok(Vec::new());
    }
    let slot = run.loop_state.use_up_effect_slot();
    let refused = effect_id_for(&scope, run.loop_state.turn(), slot)?;
    run.loop_state.clear_repeatable();
    fence_unsent(run, &scope, false, now);
    run.terminal_reason = Some(AgentRunTerminalReason::EffectFailed {
        effect_id: refused,
        code: RUN_STATE_TOO_LARGE_CODE.to_string(),
        reason: None,
        attempts: None,
        max_attempts: None,
    });
    settle_run_disposition(state, now)?;
    owed_run_exchanges(state, now)
}

/// Prepares the turn's immutable context and persists the model effect it will
/// wait on.
///
/// The effect and the wait commit together, so there is no instant at which the
/// run is durably waiting for an effect that was never recorded. When the run
/// entity is wired with a session-memory backend, the first turn's preparation
/// also records the task's bounded input as the run's opening `User` session
/// entry — in this same compare-and-set — so the settle pass flushes it before
/// the first turn's snapshot is assembled and the model's first input carries
/// what the run was created to serve.
fn prepare_context(
    state: &mut AgentRunState,
    scope: &AgentRunScope,
    policies: &AgentEffectPolicies,
    session_memory: bool,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let turn = {
        let run = state.run_mut()?;
        run.loop_state.turn()
    };
    if session_memory && turn == 1 {
        let run = state.run_mut()?;
        let input = run.input.clone();
        run.loop_state.record_session_input(scope, &input, now)?;
    }

    let context = AgentContextSnapshotRef::for_turn(scope, turn)?;
    let profile = None;
    let request = AgentRunEffectRequest::Model {
        context: context.clone(),
        profile,
    };
    // The spec — safety class, attempt bound, protocol, credential binding —
    // is trusted deployment/definition data resolved by the run's transition,
    // never something the model's output can choose or widen
    // ([specification 11.2]).
    let spec = policies.spec_for(&request).clone();

    // Everything the turn costs is charged *before* the effect is persisted, in
    // one all-or-nothing reservation: the iteration, the model call, the effect,
    // and its whole attempt bound. An effect that reaches durable dispatch has
    // been paid for whether or not its outcome is ever known, and reserving the
    // attempt bound up front is what stops a run from starting work it could not
    // afford to finish retrying ([specification 9.7]). A conserved-dimension
    // exhaustion parks the run — nothing charged — to ask its parent for more; a
    // deadline stops it, and so does a limit of zero calls at once. Any other
    // limit on calls at once is kept by the send step, which holds the call
    // back until a slot is free.
    {
        let run = state.run_mut()?;
        if let Err(exhaustion) = run.loop_state.reserve_model_turn(spec.max_attempts, now) {
            return park_or_terminate(state, exhaustion, now);
        }
    }

    let (slot, settings_revision) = {
        let run = state.run_mut()?;
        (
            run.loop_state.next_effect_slot(),
            run.loop_state.agent_settings_revision(),
        )
    };
    let effect = AgentRunEffect::new(scope, turn, slot, request, &spec, settings_revision, now)?;

    let run = state.run_mut()?;
    run.loop_state.record_effect(effect)?;
    run.loop_state.set_context_snapshot(context);
    // The opening decision: the run's deterministic policy decided to start
    // consulting the model. Later iterations are the *model's* continuation
    // decision and are recorded where it is made, in `decide_continuation`.
    if turn == 1 {
        run.loop_state.queue_decision(
            scope,
            AgentDecisionDraft::new(
                AgentDecisionKind::Continue,
                AgentDecisionSource::DeterministicPolicy,
                "start",
            ),
            now,
        );
    }
    run.loop_state.set_phase(AgentLoopPhase::AwaitingModel);
    run.status = AgentRunStatus::WaitingForEffect;
    run.check_new_work()?;
    state.updated_at = now;
    Ok(())
}

/// The coordinator-limit inputs one delegation is planned against, snapshotted
/// from durable state once per turn and advanced by the planning loop as each
/// call in the turn commits — so a multi-call turn prices every call against
/// what the calls before it already took
/// ([specification 8.4 and 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Every count derives from the durable cell map and the run's own ledger, so
/// the ceilings survive coordinator loss by construction: a recovered owner
/// re-derives the same numbers from the same durable state.
#[derive(Debug, Clone, Copy)]
struct DelegationCeilings {
    /// Delegation cells the run retains — the structural cap input.
    held: usize,
    /// Direct children spent against the fan-out ceiling.
    fan_out_spent: u64,
    /// Concurrently unsettled direct children.
    active_children: u64,
    /// The run's escrowed descendants allocation; `None` is unbounded.
    descendants_limit: Option<u64>,
    /// Descendants spent or held by live children; `None` when a pre-slice
    /// cell makes the spend unaccountable — refused under a bounded limit.
    descendants_spent: Option<u64>,
}

impl DelegationCeilings {
    /// Advances the snapshot past one planned delegation.
    fn commit(&mut self, granted_descendants: Option<u64>) {
        self.held += 1;
        self.fan_out_spent = self.fan_out_spent.saturating_add(1);
        self.active_children = self.active_children.saturating_add(1);
        self.descendants_spent = self.descendants_spent.map(|spent| {
            spent
                .saturating_add(1)
                .saturating_add(granted_descendants.unwrap_or(0))
        });
    }
}

/// Acts on the turn the model produced: persist its tool effects, or move on to
/// record it.
/// The earlier of two optional deadlines — the *child never outlives the
/// goal* merge every child-planning path shares, so a future nuance to the
/// rule cannot apply to one child family and not the other.
fn earliest_deadline(
    a: Option<AgentTimestampMillis>,
    b: Option<AgentTimestampMillis>,
) -> Option<AgentTimestampMillis> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// Plans one delegation the model requested through the declared coordination
/// tool ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// Everything that can refuse, refuses here — parse, cell cap, goal skill
/// narrowing, the depth/fan-out/concurrency/descendants ceilings, catalog
/// resolution, cycle rejection, input bounds, record bounds — before the
/// turn commits anything, and the refusal is `(code, message)` for the failed
/// tool result the model sees. On success the returned record carries the one
/// catalog resolution this delegation ever performs: replays reuse it
/// verbatim and never re-resolve.
#[allow(clippy::too_many_arguments)]
fn plan_delegation_call(
    scope: &AgentRunScope,
    config: &crate::delegation::AgentRunDelegationConfig,
    envelope: Option<&crate::delegation::AgentRunDelegationEnvelope>,
    call: &crate::model::AgentToolCallRequest,
    ceilings: &DelegationCeilings,
    turn: u64,
    slot: usize,
    goal: Option<AgentGoalId>,
    task: AgentTaskId,
    definition_revision: AgentRevisionNumber,
    settings_revision: AgentRevisionNumber,
    telemetry: AgentTelemetryContext,
    now: AgentTimestampMillis,
) -> Result<Box<crate::delegation::AgentDelegationRecord>, (String, String)> {
    use crate::delegation::{
        delegation_id_for, AgentDelegationError, AgentDelegationRecord, AgentDelegationToolCall,
        AGENT_RUN_MAX_DELEGATIONS,
    };

    let refuse = |error: &dyn std::fmt::Display, code: &str| (code.to_string(), error.to_string());
    let refuse_typed = |error: AgentDelegationError| (error.code().to_string(), error.to_string());
    let parsed = AgentDelegationToolCall::parse(&call.arguments)
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    if ceilings.held >= AGENT_RUN_MAX_DELEGATIONS {
        return Err((
            "delegation-limit-exceeded".to_string(),
            format!(
                "the run already retains its maximum of {AGENT_RUN_MAX_DELEGATIONS} delegations"
            ),
        ));
    }
    if let Some(env) = envelope {
        if !env.allowed_skills.is_empty() && !env.allowed_skills.contains(&parsed.skill) {
            return Err((
                "delegation-skill-not-allowed".to_string(),
                format!(
                    "the goal does not allow delegating the skill {}",
                    parsed.skill
                ),
            ));
        }
    }

    // The envelope ceilings, checked cheapest first and all before the
    // catalog resolution they do not need. Every count is envelope-local or
    // cell-derived: no cross-entity read at the door, exactly as
    // [specification 9.7](../../../docs/plans/rakka-agent/spec.md) requires.
    let budget = envelope.and_then(|env| env.budget);
    let child_depth = envelope.map_or(0, |env| env.depth).saturating_add(1);
    if let Some(maximum) = budget.and_then(|b| b.max_depth) {
        if child_depth > maximum {
            return Err(refuse_typed(AgentDelegationError::DepthExceeded {
                depth: child_depth,
                maximum,
            }));
        }
    }
    if let Some(env) = envelope {
        // A chain without its ancestor agents cannot be cycle-checked, so it
        // may not be extended: deny-when-unknown, scoped to sub-delegation —
        // the run's own work is untouched.
        if !env.lineage.is_empty() && env.ancestors.len() != env.lineage.len() {
            return Err(refuse_typed(AgentDelegationError::AncestryUnknown {
                lineage: env.lineage.len(),
            }));
        }
    }
    if let Some(maximum) = budget.and_then(|b| b.max_fan_out) {
        let committed = ceilings.fan_out_spent.saturating_add(1);
        if committed > u64::from(maximum) {
            return Err(refuse_typed(AgentDelegationError::FanOutExceeded {
                committed,
                maximum,
            }));
        }
    }
    if let Some(maximum) = budget.and_then(|b| b.max_concurrent) {
        let active = ceilings.active_children.saturating_add(1);
        if active > u64::from(maximum) {
            return Err(refuse_typed(AgentDelegationError::ConcurrencyExceeded {
                active,
                maximum,
            }));
        }
    }

    // The conserved descendants debit: this child costs one plus the
    // sub-quota escrowed to its own subtree, and the sub-quota is a
    // deterministic even split of the remainder over the fan-out slots the
    // run can still use — replays reuse the recorded grant verbatim, so the
    // split is stable under re-drive.
    let granted_descendants = match ceilings.descendants_limit {
        None => None,
        Some(limit) => {
            let Some(spent) = ceilings.descendants_spent else {
                return Err(refuse_typed(AgentDelegationError::DescendantsExhausted {
                    limit,
                    spent: None,
                }));
            };
            let remaining = limit.saturating_sub(spent);
            if remaining < 1 {
                return Err(refuse_typed(AgentDelegationError::DescendantsExhausted {
                    limit,
                    spent: Some(spent),
                }));
            }
            let slots = match budget.and_then(|b| b.max_fan_out) {
                Some(maximum) => u64::from(maximum).saturating_sub(ceilings.fan_out_spent),
                None => (AGENT_RUN_MAX_DELEGATIONS as u64).saturating_sub(ceilings.held as u64),
            }
            .max(1);
            Some((remaining - 1) / slots)
        }
    };

    let target = config
        .catalog
        .resolve(scope.tenant(), &parsed.skill)
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    target
        .validate()
        .map_err(|error| (error.code().to_string(), error.to_string()))?;

    // Cycle rejection, necessarily after resolution: the resolved target may
    // not be this run's own agent nor any validated ancestor
    // ([specification 8.4](../../../docs/plans/rakka-agent/spec.md): repeated
    // delegation lineage). Agent-identity granularity; the bounded-iterative
    // escape hatch is deferred with this refusal-only default.
    let ancestors = envelope
        .map(|env| env.ancestors.clone())
        .unwrap_or_default();
    if target.agent == *scope.agent() || ancestors.contains(&target.agent) {
        return Err(refuse_typed(AgentDelegationError::CycleDetected {
            agent: target.agent.clone(),
        }));
    }

    let input = AgentTaskContent::inline(parsed.input.clone())
        .map_err(|error| refuse(&error, "delegation-invalid-arguments"))?;
    let delegation_id = delegation_id_for(scope, turn, slot)
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    let effect = effect_id_for(scope, turn, slot)
        .map_err(|error| refuse(&error, "delegation-identity-invalid"))?;
    let (lineage, depth, envelope_deadline) = envelope
        .map(|env| (env.lineage.clone(), env.depth, env.deadline))
        .unwrap_or_default();
    // The child never outlives the goal: the earlier of the model's deadline
    // and the envelope's.
    let deadline = earliest_deadline(parsed.deadline, envelope_deadline);
    // The wire budget is the parent's own ceilings with the descendants
    // ceiling replaced by the escrowed sub-quota: the cap crosses A2A as
    // validated provenance the child's admission min-narrows against — never
    // a conserved grant.
    let child_budget = match (budget, granted_descendants) {
        (None, None) => None,
        (budget, granted) => {
            let mut child = budget.unwrap_or_default();
            if let Some(granted) = granted {
                child.max_descendants = Some(u32::try_from(granted).unwrap_or(u32::MAX));
            }
            Some(child)
        }
    };
    // The scopes the child inherits ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)):
    // the goal's environment narrowing rides verbatim, and the knowledge
    // grant is the catalog's explicit statement intersected with the
    // parent's own effective grant — a catalog can never widen what the
    // parent holds, and a parent with no grant statement of its own passes
    // the catalog's through only at the root, where the definition envelope
    // still bounds every append.
    let environments = envelope
        .map(|env| env.environments.clone())
        .unwrap_or_default();
    // The read capabilities ride the same rule: one shared derivation, so
    // the two delegated dimensions cannot drift apart.
    let has_lineage = envelope.is_some_and(|env| !env.lineage.is_empty());
    let knowledge_spaces = crate::delegation::delegated_grant(
        &target.knowledge_spaces,
        envelope.and_then(|env| env.knowledge_spaces.as_ref()),
        has_lineage,
    );
    let read_capabilities = crate::delegation::delegated_grant(
        &target.read_capabilities,
        envelope.and_then(|env| env.read_capabilities.as_ref()),
        has_lineage,
    );
    let record = AgentDelegationRecord {
        environments,
        knowledge_spaces,
        read_capabilities,
        delegation: delegation_id.clone(),
        goal,
        parent_task: task,
        parent_run: scope.clone(),
        lineage,
        ancestors,
        depth: depth.saturating_add(1),
        requested_skill: parsed.skill,
        result_schema: target.result_schema.clone(),
        resolved: target,
        a2a_message_id: delegation_id.as_str().to_string(),
        deduplication_key: delegation_id.as_str().to_string(),
        turn,
        slot,
        effect,
        call_id: call.call_id.clone(),
        input,
        budget: child_budget,
        granted_descendants,
        deadline,
        definition_revision,
        settings_revision,
        telemetry,
        created_at: now,
    };
    record
        .validate()
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    Ok(Box::new(record))
}

/// Plans one handoff tool call into its durable record, or the refusal the
/// model corrects course from
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
///
/// Every check is envelope-local or cell-derived, like the delegation door,
/// and the target resolves once — through the same application-owned catalog
/// delegation uses (open decision 6's disposition) — inside the committing
/// compare-and-set, so a replay never re-resolves. Deliberately absent, both
/// ways the delegation door differs:
///
/// - no descendants debit and no fan-in membership — the transfer keeps the
///   same task, so no child exists to escrow for or await; and
/// - no ancestor cycle check — returning a task to a previous agent is a
///   legitimate transfer, bounded by the task's own handoff limit rather
///   than refused structurally.
///
/// There is also deliberately no escrow affordability pre-check: the task's
/// ledger is not readable at this door, so an unaffordable handoff
/// generation is refused by the task's own assignment decision and returns
/// as the handoff-result refusal the source survives.
#[allow(clippy::too_many_arguments)]
fn plan_handoff_call(
    scope: &AgentRunScope,
    config: &crate::delegation::AgentRunDelegationConfig,
    policy: &crate::coordination::AgentHandoffPolicy,
    envelope: Option<&crate::delegation::AgentRunDelegationEnvelope>,
    call: &crate::model::AgentToolCallRequest,
    source_generation: AgentAssignmentGeneration,
    turn: u64,
    slot: usize,
    goal: Option<AgentGoalId>,
    task: AgentTaskId,
    definition_revision: AgentRevisionNumber,
    settings_revision: AgentRevisionNumber,
    telemetry: AgentTelemetryContext,
    now: AgentTimestampMillis,
) -> Result<Box<crate::coordination::AgentHandoffRecord>, (String, String)> {
    use crate::coordination::{handoff_id_for, AgentHandoffRecord, AgentHandoffToolCall};
    use crate::delegation::AgentDelegationResolutionError;

    let parsed = AgentHandoffToolCall::parse(&call.arguments)
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    if let Some(env) = envelope {
        if !env.allowed_skills.is_empty() && !env.allowed_skills.contains(&parsed.skill) {
            return Err((
                "handoff-skill-not-allowed".to_string(),
                format!(
                    "the goal does not allow handing off to the skill {}",
                    parsed.skill
                ),
            ));
        }
    }
    let target = config
        .catalog
        .resolve(scope.tenant(), &parsed.skill)
        .map_err(|error| {
            let code = match &error {
                AgentDelegationResolutionError::UnknownSkill { .. } => "handoff-skill-unknown",
                AgentDelegationResolutionError::NotAuthorized { .. } => {
                    "handoff-skill-not-authorized"
                }
                AgentDelegationResolutionError::Ambiguous { .. } => "handoff-target-ambiguous",
                AgentDelegationResolutionError::Unavailable { code, .. } => code.as_str(),
            };
            (code.to_string(), error.to_string())
        })?;
    target
        .validate()
        .map_err(|error| ("handoff-target-invalid".to_string(), error.to_string()))?;
    if target.agent == *scope.agent() {
        return Err((
            "handoff-target-self".to_string(),
            format!(
                "the skill {} resolves to this run's own agent; a handoff must transfer \
                 responsibility to another agent",
                parsed.skill
            ),
        ));
    }
    let handoff_id = handoff_id_for(scope, turn, slot)
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    let effect = effect_id_for(scope, turn, slot)
        .map_err(|error| ("handoff-identity-invalid".to_string(), error.to_string()))?;
    let record = AgentHandoffRecord {
        handoff: handoff_id.clone(),
        goal,
        task,
        source_run: scope.clone(),
        source_generation,
        requested_skill: parsed.skill,
        resolved: target,
        reason: parsed.reason,
        policy_revision: policy.revision,
        definition_revision,
        settings_revision,
        context: parsed.context,
        a2a_message_id: handoff_id.as_str().to_string(),
        deduplication_key: handoff_id.as_str().to_string(),
        turn,
        slot,
        effect,
        call_id: call.call_id.clone(),
        telemetry,
        created_at: now,
    };
    record
        .validate()
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    Ok(Box::new(record))
}

/// Plans one workflow-tool call into its durable invocation record, or the
/// refusal the model corrects course from
/// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)).
///
/// Every check is envelope-local or cell-derived, like the delegation door:
/// the combined membership bound, the goal's workflow narrowing, and the
/// bounded input — then the pure identity derivations and the descriptor's
/// shape copied at commit, so a replay never re-resolves and a descriptor
/// upgrade mid-flight is a visible conflict rather than a silently different
/// child.
#[allow(clippy::too_many_arguments)]
fn plan_workflow_call(
    scope: &AgentRunScope,
    descriptor: &crate::workflow_tool::AgentWorkflowToolDescriptor,
    envelope: Option<&crate::delegation::AgentRunDelegationEnvelope>,
    call: &crate::model::AgentToolCallRequest,
    combined_members: usize,
    turn: u64,
    slot: usize,
    goal: Option<AgentGoalId>,
    task: AgentTaskId,
    definition_revision: AgentRevisionNumber,
    settings_revision: AgentRevisionNumber,
    telemetry: AgentTelemetryContext,
    now: AgentTimestampMillis,
) -> Result<Box<crate::workflow_tool::AgentWorkflowInvocationRecord>, (String, String)> {
    use crate::fan_in::AGENT_RUN_MAX_FAN_IN_MEMBERS;
    use crate::workflow_tool::{
        child_workflow_run_id, workflow_invocation_id_for, AgentWorkflowInvocationRecord,
        AgentWorkflowToolError,
    };

    // Refusal codes and messages come from the one error type that defines
    // them, so the stable code surface cannot drift from a restated literal.
    if combined_members >= AGENT_RUN_MAX_FAN_IN_MEMBERS {
        let error = AgentWorkflowToolError::LimitExceeded {
            maximum: AGENT_RUN_MAX_FAN_IN_MEMBERS,
        };
        return Err((error.code().to_string(), error.to_string()));
    }
    if let Some(env) = envelope {
        if !env.allowed_workflows.is_empty()
            && !env.allowed_workflows.contains(&descriptor.workflow_tool)
        {
            let error = AgentWorkflowToolError::NotAllowed {
                tool: descriptor.workflow_tool.clone(),
            };
            return Err((error.code().to_string(), error.to_string()));
        }
    }
    let input = AgentTaskContent::inline(call.arguments.clone()).map_err(|error| {
        (
            "workflow-invocation-invalid-arguments".to_string(),
            error.to_string(),
        )
    })?;
    let invocation = workflow_invocation_id_for(scope, turn, slot)
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    let effect = effect_id_for(scope, turn, slot).map_err(|error| {
        (
            "workflow-invocation-identity-invalid".to_string(),
            error.to_string(),
        )
    })?;
    // The child never outlives the goal: the earlier of the descriptor's
    // default deadline and the envelope's. Both are trusted state — the model
    // supplies no deadline through a workflow call.
    let descriptor_deadline = descriptor
        .default_deadline_ms
        .map(|deadline_ms| AgentTimestampMillis::new(now.as_millis().saturating_add(deadline_ms)));
    let envelope_deadline = envelope.and_then(|env| env.deadline);
    let deadline = earliest_deadline(descriptor_deadline, envelope_deadline);
    let record = AgentWorkflowInvocationRecord {
        invocation: invocation.clone(),
        goal,
        parent_task: task,
        parent_run: scope.clone(),
        workflow_tool: descriptor.workflow_tool.clone(),
        descriptor_version: descriptor.version,
        descriptor_digest: descriptor.schema_digest(),
        workflow_type: descriptor.workflow_type.clone(),
        definition_version: descriptor.definition_version.clone(),
        required_capabilities: descriptor.required_capabilities.clone(),
        child_run: child_workflow_run_id(&invocation),
        deduplication_key: invocation.as_str().to_string(),
        turn,
        slot,
        effect,
        call_id: call.call_id.clone(),
        input,
        deadline,
        definition_revision,
        settings_revision,
        telemetry,
        created_at: now,
    };
    record
        .validate()
        .map_err(|error| (error.code().to_string(), error.to_string()))?;
    Ok(Box::new(record))
}

fn evaluate_model_output(
    state: &mut AgentRunState,
    scope: &AgentRunScope,
    policies: &AgentEffectPolicies,
    delegation: Option<&crate::delegation::AgentRunDelegationConfig>,
    workflow: Option<&crate::workflow_tool::AgentRunWorkflowConfig>,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let (turn, calls) = {
        let run = state.run_mut()?;
        let Some(model_turn) = run.loop_state.pending_turn() else {
            // Nothing to evaluate. The turn is recorded, which is the only way
            // out of this phase that does not invent an output the model never
            // produced.
            run.loop_state.set_phase(AgentLoopPhase::RecordingTurn);
            run.status = AgentRunStatus::Running;
            state.updated_at = now;
            return Ok(());
        };
        (run.loop_state.turn(), model_turn.tool_calls.clone())
    };

    if calls.is_empty() {
        let run = state.run_mut()?;
        run.loop_state.set_phase(AgentLoopPhase::RecordingTurn);
        run.status = AgentRunStatus::Running;
        state.updated_at = now;
        return Ok(());
    }

    let selected: Vec<_> = calls.iter().map(|call| call.tool.clone()).collect();

    // What one planned call becomes: an effect the turn commits, a fan-in
    // close the commit loop applies after the delegations before it, or a
    // refusal recorded as a failed tool result — the run survives a refusal
    // and the model corrects course, bounded by the iteration and budget
    // ceilings the run already enforces.
    enum PlannedCall {
        Effect(AgentRunEffectRequest, AgentEffectSpec),
        AwaitFanIn {
            call_id: crate::model::AgentToolCallId,
            deadline: Option<AgentTimestampMillis>,
        },
        Refused {
            call_id: crate::model::AgentToolCallId,
            code: String,
            message: String,
        },
    }

    // Each tool's spec — safety class, attempt bound, protocol — comes from its
    // registration, defaulting to a single non-idempotent attempt for a tool the
    // deployment has not classified: the model asked for the call, but it cannot
    // choose how failure and ambiguity are handled ([specification 11.2]).
    //
    // Two doors are decided per call before anything commits. A call naming
    // the declared coordination tool is intercepted into a delegation: parsed
    // under the closed vocabulary, narrowed by the goal's allowed skills,
    // resolved through the application-owned catalog, and committed as the
    // delegation record plus its send effect — in this one compare-and-set,
    // which is what "persisted before send" means
    // ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)). A
    // generic call is narrowed by the goal's allowed tools
    // ([specification 8.1](../../../docs/plans/rakka-agent/spec.md)); the
    // delegation tool itself is governed by the skill set, never the tool
    // set. Slots are planned in call order over the calls that commit
    // effects, exactly as the commit loop below re-derives them.
    let (slot_base, mut ceilings, envelope, run_goal, run_task, definition_revision, telemetry) = {
        let run = state.run_mut()?;
        (
            run.loop_state.next_effect_slot(),
            DelegationCeilings {
                held: run.loop_state.delegation_count(),
                fan_out_spent: run.loop_state.delegation_fan_out_spent(),
                active_children: run.loop_state.delegation_active_children(),
                descendants_limit: run.loop_state.budget().allocation().descendants,
                descendants_spent: run.loop_state.delegation_descendants_spent(),
            },
            run.loop_state.delegation_envelope().cloned(),
            run.loop_state.goal().cloned(),
            run.loop_state.task().clone(),
            run.loop_state.agent_definition_revision(),
            run.loop_state.telemetry().clone(),
        )
    };
    // Fan-in membership spans both cell maps, so the combined count is what
    // the workflow door bounds; it advances with every invocation planned
    // this turn, exactly as the delegation ceilings advance with each commit.
    let mut combined_members = ceilings
        .held
        .saturating_add(state.run_mut()?.loop_state.workflow_invocation_count());
    let settings_revision = state.run_mut()?.loop_state.agent_settings_revision();
    // What the handoff door reads before anything commits: the run's owned
    // generation — the source half of the transfer's identity — and the
    // exclusivity facts a transfer must hold against. A handoff moves
    // responsibility for the whole task, so it refuses beside outstanding
    // children, an unresolved group, a live or ambiguous effect, or another
    // handoff ([specification 8.9]: an ambiguous handoff must never authorize
    // replay of an opaque non-idempotent source effect).
    let (source_generation, handoff_fenced, children_outstanding, effects_outstanding) = {
        let run = state.run_mut()?;
        (
            run.generation,
            run.loop_state.handoff_fenced(),
            run.loop_state.awaits_children() || run.loop_state.awaits_fan_in(),
            run.loop_state.outstanding_effects().count() > 0
                || run.loop_state.has_indeterminate_effect(),
        )
    };
    let mut handoff_planned = false;
    // A committed delegation is held twice in the run's durable record — the
    // cell and the effect payload — so its admission is priced against the
    // materialized bound before anything commits. Refusing here keeps an
    // unaffordable delegation a failed tool result the model corrects course
    // from; letting it commit would end the run instead, once this step's
    // size check refused it (`AgentRun::check_new_work`). The headroom holds
    // the owed decision outbox's bound back: the turn's decision events are
    // sealed in after that check, and must still fit
    // (`AgentRun::coordination_door_headroom`).
    let mut delegation_headroom = if delegation.is_some() || workflow.is_some() {
        state.run_mut()?.coordination_door_headroom()
    } else {
        // No coordination or workflow tool is wired, so no call below prices
        // against it. Delegations and workflow invocations share this one
        // accumulator: two doors over one record must not each spend the
        // same remaining bytes.
        0
    };
    let mut planned: Vec<PlannedCall> = Vec::with_capacity(calls.len());
    let mut next_slot = slot_base;
    let mut await_planned = false;
    for call in calls {
        if handoff_planned {
            // The transfer is the turn's only work: a call planned after the
            // handoff would schedule work for a run whose responsibility is
            // already committed to move.
            planned.push(PlannedCall::Refused {
                call_id: call.call_id,
                code: "handoff-already-pending".to_string(),
                message: "this turn already committed a handoff; the transfer must be the \
                          turn's only work"
                    .to_string(),
            });
            continue;
        }
        if let Some(config) = delegation {
            // The declared await verb closes the fan-in group: parsed under
            // its closed vocabulary here, applied by the commit loop below in
            // call order — after the delegations planned before it have
            // joined the group, so a delegate-and-await turn closes over the
            // membership the model just committed.
            if config
                .fan_in_tool
                .as_ref()
                .is_some_and(|tool| call.tool == *tool)
            {
                if !config
                    .coordination
                    .contains(&crate::definition::AgentCoordinationCapabilityKind::Delegation)
                {
                    // The config is wirable for handoff alone; its delegation
                    // vocabulary — the fan-in close included — stays inert
                    // without the capability that authorizes it.
                    planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code: "delegation-capability-missing".to_string(),
                        message: "the definition does not declare the delegation coordination \
                                  capability"
                            .to_string(),
                    });
                    continue;
                }
                match crate::fan_in::AgentFanInToolCall::parse(&call.arguments) {
                    Ok(parsed) => {
                        // The deadline is the one model-supplied value that
                        // reaches durable timer state, so it fails closed like
                        // every other model input: a deadline not in the
                        // future would let the first `FireFanInDeadline` mark
                        // every child timed out before any could report. The
                        // envelope bound is trusted state and stays exempt.
                        if parsed.deadline.is_some_and(|deadline| deadline <= now) {
                            planned.push(PlannedCall::Refused {
                                call_id: call.call_id,
                                code: "fan-in-invalid-arguments".to_string(),
                                message: "the await deadline must lie in the future".to_string(),
                            });
                            continue;
                        }
                        let deadline = match (
                            parsed.deadline,
                            envelope.as_ref().and_then(|env| env.deadline),
                        ) {
                            (Some(requested), Some(bound)) => Some(requested.min(bound)),
                            (requested, bound) => requested.or(bound),
                        };
                        planned.push(PlannedCall::AwaitFanIn {
                            call_id: call.call_id,
                            deadline,
                        });
                        await_planned = true;
                    }
                    Err(error) => planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code: "fan-in-invalid-arguments".to_string(),
                        message: error.to_string(),
                    }),
                }
                continue;
            }
            if call.tool == config.tool {
                if !config
                    .coordination
                    .contains(&crate::definition::AgentCoordinationCapabilityKind::Delegation)
                {
                    // Same inert-door refusal as the fan-in arm: a
                    // handoff-only configuration names a delegation tool it
                    // may never serve.
                    planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code: "delegation-capability-missing".to_string(),
                        message: "the definition does not declare the delegation coordination \
                                  capability"
                            .to_string(),
                    });
                    continue;
                }
                if await_planned {
                    // The await planned earlier in this turn closes the run's
                    // one fan-out group, and the commit loop applies calls in
                    // this same order: a delegation committed after the close
                    // could join nothing — the cell stays closed and
                    // unresolved until the wait ends — leaving a member no
                    // await can ever cover, whose definitive send failure
                    // would wind the coordinator down over a child the group
                    // never held. Refused instead; the model delegates before
                    // awaiting, or in the turn the resolution resumes.
                    planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code: "delegation-after-await".to_string(),
                        message: "this turn already closed its fan-out group; plan delegations \
                                  before the await, or in the turn after the fan-in resolves"
                            .to_string(),
                    });
                    continue;
                }
                if combined_members >= crate::fan_in::AGENT_RUN_MAX_FAN_IN_MEMBERS {
                    // Fan-in membership spans the delegation and workflow
                    // cell maps under one bound: sixteen rows of identities
                    // is what the result table's growth reserve was measured
                    // against, whichever kind fills them.
                    planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code: "delegation-limit-exceeded".to_string(),
                        message: format!(
                            "the run already retains its maximum of {} combined fan-out members",
                            crate::fan_in::AGENT_RUN_MAX_FAN_IN_MEMBERS
                        ),
                    });
                    continue;
                }
                match plan_delegation_call(
                    scope,
                    config,
                    envelope.as_ref(),
                    &call,
                    &ceilings,
                    turn,
                    next_slot,
                    run_goal.clone(),
                    run_task.clone(),
                    definition_revision,
                    settings_revision,
                    telemetry.clone(),
                    now,
                ) {
                    Ok(record) => {
                        let record_bytes = serde_json::to_vec(record.as_ref())
                            .map(|bytes| bytes.len())
                            .unwrap_or(usize::MAX);
                        let cost = record_bytes
                            .saturating_mul(2)
                            .saturating_add(AGENT_DELEGATION_COMMIT_OVERHEAD_BYTES);
                        if cost > delegation_headroom {
                            planned.push(PlannedCall::Refused {
                                call_id: call.call_id,
                                code: "delegation-headroom-exceeded".to_string(),
                                message: format!(
                                    "committing this delegation would add {cost} bytes to the \
                                     run's durable record, which exceeds its \
                                     {delegation_headroom} bytes of remaining headroom"
                                ),
                            });
                        } else {
                            delegation_headroom -= cost;
                            ceilings.commit(record.granted_descendants);
                            combined_members = combined_members.saturating_add(1);
                            let request = AgentRunEffectRequest::A2aSend { delegation: record };
                            let spec = policies.spec_for(&request).clone();
                            next_slot += 1;
                            planned.push(PlannedCall::Effect(request, spec));
                        }
                    }
                    Err((code, message)) => planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code,
                        message,
                    }),
                }
                continue;
            }
            // A call naming the declared handoff tool is intercepted into a
            // same-task transfer ([specification 8.9]): parsed under its
            // closed vocabulary, narrowed by the goal's allowed skills,
            // resolved through the same catalog as delegation, and committed
            // as the handoff record plus its send effect in this one
            // compare-and-set. The transfer must be the turn's only work,
            // beside no live children, group, effect, or earlier handoff.
            if let Some(policy) = config
                .handoff
                .as_ref()
                .filter(|policy| call.tool == policy.tool)
            {
                let refusal = if await_planned {
                    Some((
                        "handoff-after-await",
                        "this turn already closed its fan-out group; a handoff must wait for \
                         the fan-in to resolve"
                            .to_string(),
                    ))
                } else if planned.iter().any(|planned| {
                    matches!(
                        planned,
                        PlannedCall::Effect(..) | PlannedCall::AwaitFanIn { .. }
                    )
                }) {
                    Some((
                        "handoff-with-planned-calls",
                        "this turn already planned other work; a handoff must be the turn's \
                         only call"
                            .to_string(),
                    ))
                } else if handoff_fenced {
                    Some((
                        "handoff-already-pending",
                        "the run already holds an unresolved handoff".to_string(),
                    ))
                } else if children_outstanding {
                    Some((
                        "handoff-children-outstanding",
                        "the run holds unsettled children or an unresolved fan-in group; await \
                         or cancel them before handing off"
                            .to_string(),
                    ))
                } else if effects_outstanding {
                    Some((
                        "handoff-with-pending-effects",
                        "the run holds an outstanding or indeterminate effect; a handoff may \
                         not transfer work whose external outcome is still open"
                            .to_string(),
                    ))
                } else {
                    None
                };
                if let Some((code, message)) = refusal {
                    planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code: code.to_string(),
                        message,
                    });
                    continue;
                }
                match plan_handoff_call(
                    scope,
                    config,
                    policy,
                    envelope.as_ref(),
                    &call,
                    source_generation,
                    turn,
                    next_slot,
                    run_goal.clone(),
                    run_task.clone(),
                    definition_revision,
                    settings_revision,
                    telemetry.clone(),
                    now,
                ) {
                    Ok(record) => {
                        let record_bytes = serde_json::to_vec(record.as_ref())
                            .map(|bytes| bytes.len())
                            .unwrap_or(usize::MAX);
                        let cost = record_bytes
                            .saturating_mul(2)
                            .saturating_add(AGENT_HANDOFF_COMMIT_OVERHEAD_BYTES);
                        if cost > delegation_headroom {
                            planned.push(PlannedCall::Refused {
                                call_id: call.call_id,
                                code: "handoff-headroom-exceeded".to_string(),
                                message: format!(
                                    "committing this handoff would add {cost} bytes to the \
                                     run's durable record, which exceeds its \
                                     {delegation_headroom} bytes of remaining headroom"
                                ),
                            });
                        } else {
                            delegation_headroom -= cost;
                            let request = AgentRunEffectRequest::A2aHandoff { handoff: record };
                            let spec = policies.spec_for(&request).clone();
                            next_slot += 1;
                            handoff_planned = true;
                            planned.push(PlannedCall::Effect(request, spec));
                        }
                    }
                    Err((code, message)) => planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code,
                        message,
                    }),
                }
                continue;
            }
        }
        // A call naming a configured workflow tool is intercepted into a
        // durable invocation: the descriptor's shape is copied at commit, the
        // derived identities make create-or-adopt an identity property, and
        // the invocation joins the run's one fan-out group exactly as a
        // delegation does ([specification 8.6]). Narrowed by the goal's
        // allowed workflows, never its allowed tools.
        if let Some(config) = workflow {
            let descriptor = crate::definition::AgentWorkflowToolId::new(call.tool.as_str())
                .ok()
                .and_then(|id| config.descriptor(&id));
            if let Some(descriptor) = descriptor {
                if await_planned {
                    // The delegation-after-await rationale, verbatim: a
                    // member committed after the close could join nothing,
                    // and its definitive start failure would wind the
                    // coordinator down over a child the group never held.
                    // The model-facing message stays instructive; the code
                    // comes from the error type that defines it.
                    planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code: crate::workflow_tool::AgentWorkflowToolError::AfterAwait
                            .code()
                            .to_string(),
                        message: "this turn already closed its fan-out group; invoke workflows \
                                  before the await, or in the turn after the fan-in resolves"
                            .to_string(),
                    });
                    continue;
                }
                match plan_workflow_call(
                    scope,
                    descriptor,
                    envelope.as_ref(),
                    &call,
                    combined_members,
                    turn,
                    next_slot,
                    run_goal.clone(),
                    run_task.clone(),
                    definition_revision,
                    settings_revision,
                    telemetry.clone(),
                    now,
                ) {
                    Ok(record) => {
                        let record_bytes = serde_json::to_vec(record.as_ref())
                            .map(|bytes| bytes.len())
                            .unwrap_or(usize::MAX);
                        let cost = record_bytes
                            .saturating_mul(2)
                            .saturating_add(AGENT_WORKFLOW_INVOCATION_COMMIT_OVERHEAD_BYTES);
                        if cost > delegation_headroom {
                            let error =
                                crate::workflow_tool::AgentWorkflowToolError::HeadroomExceeded {
                                    needed: cost,
                                    available: delegation_headroom,
                                };
                            planned.push(PlannedCall::Refused {
                                call_id: call.call_id,
                                code: error.code().to_string(),
                                message: error.to_string(),
                            });
                        } else {
                            delegation_headroom -= cost;
                            combined_members = combined_members.saturating_add(1);
                            let request =
                                AgentRunEffectRequest::WorkflowStart { invocation: record };
                            // The descriptor's gates and bindings overlay the
                            // start's cloned spec at commit, so the existing
                            // gated-checkpoint machinery and the credential
                            // resolution boundary cover consequential
                            // workflows unchanged.
                            let mut spec = policies.spec_for(&request).clone();
                            spec.checkpoint_required |= descriptor.checkpoint_required;
                            spec.authorization_required |= descriptor.authorization_required;
                            if spec.credential_binding.is_none() {
                                spec.credential_binding = descriptor.credential_binding.clone();
                            }
                            next_slot += 1;
                            planned.push(PlannedCall::Effect(request, spec));
                        }
                    }
                    Err((code, message)) => planned.push(PlannedCall::Refused {
                        call_id: call.call_id,
                        code,
                        message,
                    }),
                }
                continue;
            }
        }
        if let Some(env) = envelope.as_ref() {
            if !env.allowed_tools.is_empty() && !env.allowed_tools.contains(&call.tool) {
                planned.push(PlannedCall::Refused {
                    call_id: call.call_id.clone(),
                    code: "goal-tool-not-allowed".to_string(),
                    message: format!("the goal does not allow the tool {}", call.tool),
                });
                continue;
            }
        }
        let request = AgentRunEffectRequest::Tool {
            call: Box::new(call),
        };
        let spec = policies.spec_for(&request).clone();
        next_slot += 1;
        planned.push(PlannedCall::Effect(request, spec));
    }

    // The whole fan-out is reserved before any effect is recorded, all-or-nothing:
    // one tool call and one effect per tool, plus the sum of their attempt bounds.
    // A turn either fits its budget or commits none of it, so the record never
    // holds a partial fan-out; a run that cannot afford it parks with nothing
    // charged and re-attempts this exact fan-out once its parent tops it up
    // ([specification 9.7]). Refused calls commit no effect and reserve nothing.
    // The limit on calls at once is not checked here: a fan-out over it is
    // committed whole, and the send step sends its calls as slots free up.
    let committed_calls = planned
        .iter()
        .filter(|call| matches!(call, PlannedCall::Effect(..)))
        .count();
    {
        let count = u64::try_from(committed_calls).unwrap_or(u64::MAX);
        let total_attempts = planned
            .iter()
            .filter_map(|call| match call {
                PlannedCall::Effect(_, spec) => Some(u64::from(spec.max_attempts)),
                PlannedCall::AwaitFanIn { .. } | PlannedCall::Refused { .. } => None,
            })
            .fold(0, u64::saturating_add);
        if count > 0 {
            let run = state.run_mut()?;
            if let Err(exhaustion) = run.loop_state.reserve_tool_turn(count, total_attempts, now) {
                return park_or_terminate(state, exhaustion, now);
            }
        }
    }

    // The policy a group opens under: the goal's envelope, else the wiring's
    // default — trusted state either way, fixed in the same compare-and-set
    // as the first member ([specification 8.7]).
    let fan_in_policy = envelope
        .as_ref()
        .and_then(|env| env.fan_in)
        .or_else(|| delegation.map(|config| config.default_fan_in))
        .unwrap_or_default();
    for planned_call in planned {
        match planned_call {
            PlannedCall::Effect(request, spec) => {
                let (slot, settings_revision) = {
                    let run = state.run_mut()?;
                    (
                        run.loop_state.next_effect_slot(),
                        run.loop_state.agent_settings_revision(),
                    )
                };
                if let AgentRunEffectRequest::A2aSend { delegation } = &request {
                    // The delegation record and its cell commit with the send
                    // effect in this one compare-and-set — persisted strictly
                    // before the settle pass can hand anything to the sink —
                    // and the cell joins the run's fan-out group, opening it
                    // with the trusted policy when none is open.
                    let member =
                        crate::fan_in::AgentFanInMemberId::from(delegation.delegation.clone());
                    let run = state.run_mut()?;
                    run.loop_state.record_delegation(
                        crate::delegation::AgentDelegationCell::pending(delegation.clone()),
                    );
                    run.loop_state.join_fan_in(fan_in_policy, member, turn, now);
                }
                if let AgentRunEffectRequest::A2aHandoff { handoff } = &request {
                    // The handoff record and its cell commit with the send
                    // effect in this one compare-and-set — persisted strictly
                    // before the settle pass can hand anything to the sink.
                    // The cell joins no fan-out group: the transfer is not a
                    // child, and its resolution returns through the task's
                    // handoff-result exchange.
                    let run = state.run_mut()?;
                    run.loop_state
                        .record_handoff(crate::coordination::AgentHandoffCell::pending(
                            handoff.clone(),
                        ));
                }
                if let AgentRunEffectRequest::WorkflowStart { invocation } = &request {
                    // The invocation record and its cell commit with the
                    // start effect in this same discipline, and the cell
                    // joins the run's one fan-out group: workflow members
                    // reuse the member-disposition interface, so mixed
                    // delegation-and-workflow groups fall out of the same
                    // policy evaluation.
                    let member =
                        crate::fan_in::AgentFanInMemberId::from(invocation.invocation.clone());
                    let run = state.run_mut()?;
                    run.loop_state.record_workflow_invocation(
                        crate::workflow_tool::AgentWorkflowInvocationCell::pending(
                            invocation.clone(),
                        ),
                    );
                    run.loop_state.join_fan_in(fan_in_policy, member, turn, now);
                }
                let effect =
                    AgentRunEffect::new(scope, turn, slot, request, &spec, settings_revision, now)?;
                state.run_mut()?.loop_state.record_effect(effect)?;
            }
            PlannedCall::AwaitFanIn { call_id, deadline } => {
                let run = state.run_mut()?;
                if run.loop_state.close_fan_in(call_id.clone(), deadline, turn) {
                    // Closed. The wait — or the immediate resolution when
                    // every member has already settled — is decided after the
                    // whole turn commits, below.
                    continue;
                }
                // Nothing to await: no group, no members, or a group already
                // closed under another call. A failed tool result the model
                // corrects course from, exactly as a delegation refusal.
                let content = AgentTaskContent::inline(serde_json::json!({
                    "error": "fan-in-no-children",
                    "message": "no open fan-out group with members awaits this call",
                }))
                .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                run.loop_state.record_tool_result(AgentToolResult {
                    call_id,
                    content,
                    recorded_at: now,
                    tool: None,
                    effect_id: None,
                });
            }
            PlannedCall::Refused {
                call_id,
                code,
                message,
            } => {
                // The code and message pass through `bounded_detail` because
                // a catalog's `Unavailable` refusal carries application text
                // of unchecked length: unbounded, it could fail the inline
                // bound and turn a refusal the run survives into a
                // deterministic transition failure the run cannot escape.
                let content = AgentTaskContent::inline(serde_json::json!({
                    "error": bounded_detail(code),
                    "message": bounded_detail(message),
                }))
                .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                state
                    .run_mut()?
                    .loop_state
                    .record_tool_result(AgentToolResult {
                        call_id,
                        content,
                        recorded_at: now,
                        tool: None,
                        effect_id: None,
                    });
            }
        }
    }

    // The model's decision, recorded in the same compare-and-set that commits
    // the fan-out it selected ([specification 17.7]).
    state.run_mut()?.loop_state.queue_decision(
        scope,
        AgentDecisionDraft::new(
            AgentDecisionKind::CallTools,
            AgentDecisionSource::Model,
            "tools",
        )
        .with_selected_tools(selected),
        now,
    );

    // A tool the deployment marked checkpoint- or authorization-required is not
    // dispatched: the run opens a checkpoint of the matching kind bound to the
    // exact effect and parks until a principal resolves it
    // ([specification 12](../../../docs/plans/rakka-agent/spec.md)). The
    // checkpoint and the effect commit in this one transition, so there is no
    // instant at which a gated effect exists without its gate.
    //
    // An effect held outside the turn (a memory promotion or a claim append)
    // is skipped: its own command opened its gate in the transition that
    // recorded it, and a gate the turn opened on one already denied would
    // reopen a wait on a failed effect (issue #126).
    //
    // Only a `Pending` effect is gated here. A gated effect with no grant is
    // never handed to the dispatcher, so an effect that still waits for its
    // gate is always `Pending`; one that has settled waits for none. Without
    // the check, a goal evaluation of this turn whose gate was denied or
    // expired earlier in the turn would regain a gate on its failed effect,
    // and the run would report an approval wait on it (issue #126).
    let gated: Vec<(AgentEffectId, AgentCheckpointKind)> = {
        let run = state.run_mut()?;
        run.loop_state
            .effects()
            .iter()
            .filter(|effect| {
                effect.turn == turn
                    && effect.is_pending()
                    && !effect.kind().outside_the_turn()
                    && run.loop_state.grant_for(effect).is_none()
            })
            .filter_map(|effect| {
                effect
                    .gate_kind()
                    .map(|kind| (effect.effect_id.clone(), kind))
            })
            .collect()
    };
    for (effect_id, kind) in &gated {
        open_effect_checkpoint(state, policies, effect_id, *kind, now)?;
    }

    let run = state.run_mut()?;
    // A group closed over members that have all settled already resolves in
    // this same compare-and-set: the await call receives its table and the
    // turn completes without parking at all.
    try_resolve_fan_in(run, now);
    let (phase, status) = turn_rest(&run.loop_state);
    run.loop_state.set_phase(phase);
    run.status = status;
    // A turn that commits no call starts nothing: every call was refused at a
    // door, or it only awaits its children. It is taken however full the
    // record is, and the next model call is checked instead (issue #266).
    if committed_calls > 0 {
        run.check_new_work()?;
    }
    state.updated_at = now;
    Ok(())
}

/// Rests the turn if the last of its effects has come back. Every arm that
/// takes an outcome of the turn on a run that is not winding down ends here.
///
/// A turn that still has an effect of its own to hear from stays open
/// ([`AgentLoopState::has_unsettled_turn_effect`]). One that is out rests
/// the turn when it returns. One whose outcome is unknown rests it when its
/// answer says what it returned, or when the call that answer sends again
/// returns: so the turn is recorded with the result of every call it made,
/// whichever of two outcomes arrived first (issue #189).
fn rest_turn_if_settled(run: &mut AgentRun) {
    if run.loop_state.has_unsettled_turn_effect() {
        return;
    }
    let (phase, status) = turn_rest(&run.loop_state);
    run.loop_state.set_phase(phase);
    run.status = status;
}

/// Rests a turn a record holds open with nothing left to rest it — the
/// repair of [`AgentRun::needs_turn_rest`], and exactly the transition the
/// tool arm makes when the turn's last effect resolves: the phase and status
/// move to where [`turn_rest`] puts them, and nothing else.
fn rest_unrested_turn(state: &mut AgentRunState, now: AgentTimestampMillis) -> AgentRunResult<()> {
    let run = state.run_mut()?;
    let (phase, status) = turn_rest(&run.loop_state);
    run.loop_state.set_phase(phase);
    run.status = status;
    state.updated_at = now;
    Ok(())
}

/// Opens again a turn a record holds rested over a call of its own, which is
/// the repair of [`AgentRun::needs_turn_reopen`]: the phase goes back to the
/// turn's wait, where the arm that takes the call's outcome rests the turn
/// as it rests any other.
///
/// A parked run stays parked, as the call is still unknown. A run that is
/// not parked holds the call out, sent again by the answer to its park, and
/// takes the dispatch wait a turn with a call out rests on.
fn reopen_rested_turn(state: &mut AgentRunState, now: AgentTimestampMillis) -> AgentRunResult<()> {
    let run = state.run_mut()?;
    run.loop_state.set_phase(AgentLoopPhase::AwaitingTools);
    if run.status != AgentRunStatus::WaitingForReconciliation {
        run.status = checkpoint_wait_status(&run.loop_state);
    }
    state.updated_at = now;
    Ok(())
}

/// Repairs a park a binary before issue #106, or before issue #120 on an ended
/// run, left unresolvable, in one compare-and-set: the repair of
/// [`AgentRun::needs_park_repair`].
///
/// A send whose cell the task already answered settles as executed, exactly
/// as the fixed notice path settles it. That terminalizes an accepted
/// transfer `HandedOff` and leaves a refused one resumed. Then every effect
/// `AgentRun::parks_owed_a_checkpoint` lists gets the reconciliation
/// checkpoint `record_effect_result` opens. On a live run that is every
/// remaining `Indeterminate` effect without one. On an ended run it is only
/// an `Indeterminate` effect held outside the turn (a memory promotion or a
/// claim append) with no checkpoint, as a binary before issue #120 left it;
/// any other parked effect there stays without one, and the terminal status,
/// reason and stamp do not move. The disposition is then re-settled, which
/// leaves an ended run as it is.
fn repair_park(
    state: &mut AgentRunState,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let answered = state.run().and_then(|run| {
        let cell = run.loop_state.handoff()?;
        match &cell.status {
            crate::coordination::AgentHandoffStatus::Accepted { generation, .. } => Some(
                handoff_answer_receipt(&cell.record.handoff, Some(*generation), true),
            ),
            crate::coordination::AgentHandoffStatus::Refused { .. } => {
                Some(handoff_answer_receipt(&cell.record.handoff, None, false))
            }
            _ => None,
        }
    });
    if let Some(receipt) = answered {
        settle_parked_handoff_send(state, receipt, now)?;
    }
    let unbound: Vec<AgentEffectId> = state
        .run()
        .map(|run| {
            run.parks_owed_a_checkpoint()
                .map(|effect| effect.effect_id.clone())
                .collect()
        })
        .unwrap_or_default();
    for effect_id in &unbound {
        open_effect_checkpoint(
            state,
            policies,
            effect_id,
            AgentCheckpointKind::IndeterminateEffectReconciliation,
            now,
        )?;
    }
    settle_run_disposition(state, now)
}

/// Whether the run rests where its next step is dispatch: on its model call,
/// or on the calls of its turn. Only there does it hold a dispatch wait
/// ([`checkpoint_wait_status`]). Resting on its children, its proposal or a
/// top-up, or between two phases, it holds none.
fn at_a_dispatch_rest(loop_state: &AgentLoopState) -> bool {
    matches!(
        loop_state.phase(),
        AgentLoopPhase::AwaitingModel | AgentLoopPhase::AwaitingTools
    )
}

/// The status of a run whose next step is dispatch: parked on whichever
/// approval-family checkpoint wait it holds, or waiting on its effects.
fn checkpoint_wait_status(loop_state: &AgentLoopState) -> AgentRunStatus {
    match loop_state.approval_family_wait() {
        Some(AgentCheckpointKind::SecurityAuthorization) => AgentRunStatus::WaitingForAuthorization,
        Some(_) => AgentRunStatus::WaitingForApproval,
        None => AgentRunStatus::WaitingForEffect,
    }
}

/// The status of a live run that is neither parked in reconciliation nor
/// winding down, read from what it holds: the dispatch wait while an effect
/// whose outcome moves the run is outstanding, and `Running` otherwise.
///
/// The loop's own transitions write this. Committing the model call or the
/// turn's calls rests the run on the dispatch wait, and everything else a
/// live run does or waits for (its children, its handoff, the task's
/// decision on its proposal, a top-up) it does `Running`. A memory
/// promotion, a claim append, a goal evaluation and a workflow cancel are
/// committed without a status, and the success of one neither puts the run
/// on a status nor takes it off one, so they are no part of it
/// ([`AgentRunEffectKind::moves_the_run`]).
///
/// That is what lets a reconciliation park be undone without recording what
/// it overwrote: [`settle_run_disposition`] asks this when the park ends
/// (issues #131 and #130), and when it releases an approval wait where the
/// run does not wait on dispatch (issue #166).
///
/// It is not the status half of [`turn_rest`]. That counts a goal evaluation
/// and a workflow cancel among the effects a turn awaits, and the gate of an
/// evaluation among its approval waits, so a turn that commits with either
/// out is rested on a wait this does not answer. A park that ends in that
/// state leaves the run on the status it would hold had the evaluation or
/// the cancel been committed a moment later, which is one that permits
/// progress.
fn live_status(loop_state: &AgentLoopState) -> AgentRunStatus {
    if !loop_state.awaits_effect_that_moves_the_run() {
        return AgentRunStatus::Running;
    }
    match loop_state.approval_family_wait_of_the_run() {
        Some(AgentCheckpointKind::SecurityAuthorization) => AgentRunStatus::WaitingForAuthorization,
        Some(_) => AgentRunStatus::WaitingForApproval,
        None => AgentRunStatus::WaitingForEffect,
    }
}

/// Where a turn rests once its planned work is committed or resolved: the
/// effect wait, the fan-in wait, or completion — the one decision every
/// turn-completing site shares.
///
/// The effect wait is decided on the *turn's* effects
/// ([`AgentLoopState::awaits_turn_effect`]), never on everything the run
/// holds: a memory promotion or a claim append committed beside the turn's
/// in-flight work is outside the turn, and counting it here — as the
/// kind-blind predicate once did — rested the turn `AwaitingTools` on an
/// effect whose own outcome would never rest it
/// ([specification 9.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// An awaiting fan-in rests `Running`, not a wait status: the run is waiting
/// for peer entities' durable decisions, which the choreography re-drives,
/// and `Running` is the honest non-residency status for that
/// ([specification 9.3](../../../docs/plans/rakka-agent/spec.md)) — the
/// entity passivates here like anywhere else.
fn turn_rest(loop_state: &AgentLoopState) -> (AgentLoopPhase, AgentRunStatus) {
    if loop_state.awaits_turn_effect() {
        (
            AgentLoopPhase::AwaitingTools,
            checkpoint_wait_status(loop_state),
        )
    } else if loop_state.awaits_fan_in()
        || loop_state
            .handoff()
            .is_some_and(|cell| cell.status.awaits_target())
    {
        // An unresolved handoff rests exactly like an awaiting fan-in: the
        // run is waiting for the task's durable handoff-result exchange,
        // which the choreography re-drives, and the fence keeps the turn
        // open until the resolution records the call's result
        // ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
        (AgentLoopPhase::AwaitingChildren, AgentRunStatus::Running)
    } else {
        (AgentLoopPhase::RecordingTurn, AgentRunStatus::Running)
    }
}

/// Records the turn.
///
/// The usage the provider billed is charged here, because it is only knowable
/// from the turn itself. When the run entity is wired with a session-memory
/// backend, the turn and its tool results are recorded into the session-memory
/// outbox here — the one point where the loop holds the turn — and the store
/// facade's flush appends them afterward; the loop's own record keeps no content
/// ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)). The recording
/// is idempotent on each entry's derived operation id, so a re-driven transition
/// records the same entries rather than duplicating them, and it commits in the
/// same compare-and-set that advances the phase — so a run cannot advance past a
/// turn it failed to owe to session memory.
fn record_turn(
    state: &mut AgentRunState,
    scope: &AgentRunScope,
    session_memory: bool,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let run = state.run_mut()?;
    if let Some(turn) = run.loop_state.pending_turn() {
        let usage = turn.usage;
        run.loop_state.budget_mut().record_usage(usage);
    }
    if session_memory {
        run.loop_state.record_session_turn(scope, now)?;
    }
    run.loop_state
        .set_phase(AgentLoopPhase::DecidingContinuation);
    run.status = AgentRunStatus::Running;
    state.updated_at = now;
    Ok(())
}

/// Decides what follows the turn: propose the typed result, or iterate again.
///
/// A proposal persists the run's own record of it *and* the exchange that
/// carries it, in one compare-and-set, and then waits. The run does not complete
/// the task; the task's validation decision does.
fn decide_continuation(
    state: &mut AgentRunState,
    scope: &AgentRunScope,
    now: AgentTimestampMillis,
) -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
    let proposed = state
        .run_mut()?
        .loop_state
        .pending_turn()
        .and_then(|turn| turn.proposal.clone());

    let Some(content) = proposed else {
        // No result was proposed, so the loop takes another bounded iteration.
        // Whether it may is decided by `prepare_context`, which charges the
        // iteration and stops the run with a structured reason if the ceiling is
        // reached.
        let run = state.run_mut()?;
        run.loop_state.queue_decision(
            scope,
            AgentDecisionDraft::new(
                AgentDecisionKind::Continue,
                AgentDecisionSource::Model,
                "iterate",
            ),
            now,
        );
        run.loop_state.clear_turn();
        run.loop_state.begin_turn(None);
        run.status = AgentRunStatus::Running;
        state.updated_at = now;
        return Ok(Vec::new());
    };

    let (proposal, envelope) = build_proposal(state, scope, content, now)?;

    let run = state.run_mut()?;
    run.loop_state.queue_decision(
        scope,
        AgentDecisionDraft::new(
            AgentDecisionKind::SubmitResult,
            AgentDecisionSource::Model,
            "proposal",
        ),
        now,
    );
    run.loop_state.clear_turn();
    run.loop_state.set_proposal(proposal);
    // The run is not *waiting on an effect*, a timer, or a human: it is waiting
    // for a peer entity's durable decision, and the courier re-drives the
    // exchange until it arrives. `Running` is the honest status, and it is not a
    // residency claim ([specification 9.3]) — the entity passivates here like
    // anywhere else.
    run.status = AgentRunStatus::Running;
    state.updated_at = now;
    Ok(vec![envelope])
}

/// Builds the run's persisted proposal and the exchange that carries it to the
/// task.
fn build_proposal(
    state: &mut AgentRunState,
    scope: &AgentRunScope,
    content: AgentTaskContent,
    now: AgentTimestampMillis,
) -> AgentRunResult<(AgentRunProposal, AgentExchangeEnvelope)> {
    let run = state.run_mut()?;
    let turn = run.loop_state.turn();
    let proposal_id = proposal_operation_id(scope, turn)?;
    let digest = content.digest();
    let task_scope = run.binding.task_scope()?;

    let command = AgentTaskResultProposal {
        proposal_id: proposal_id.clone(),
        agent: scope.agent().clone(),
        run: scope.run().clone(),
        generation: run.generation,
        definition_id: run.definition.definition_id.clone(),
        definition_version: run.definition.version,
        result_schema: run.definition.result_schema.clone(),
        content,
        evidence: Vec::new(),
        causation_id: AgentCausationId::new(proposal_id.as_str()),
        proposed_at: now,
    };

    let payload = AgentExchangePayload::encode(AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE, &command)?;
    let envelope = AgentExchangeEnvelope::new(
        proposal_id.clone(),
        AgentExchangeKind::ResultProposal,
        AgentEntityAddress::Run(scope.clone()),
        AgentEntityAddress::Task(task_scope),
        payload,
        AgentCorrelationId::new(proposal_id.as_str()),
        now,
    )?;

    let proposal = AgentRunProposal {
        proposal_id,
        turn,
        result_schema: run.definition.result_schema.clone(),
        definition_id: run.definition.definition_id.clone(),
        definition_version: run.definition.version,
        digest,
        proposed_at: now,
    };
    Ok((proposal, envelope))
}

/// Settles the attempt reservation of the effect `effect_id`, whose
/// generation has just resolved for the first time, from the attempts it
/// made ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// A call that is not the agent's own work settles through
/// [`AgentRunBudget::settle_uncounted_effect`], so the attempts it made are
/// left out of the run's own spend (issue #257); every other call through
/// [`AgentRunBudget::settle_effect`].
fn settle_reservation(run: &mut AgentRun, effect_id: &AgentEffectId) {
    let Some(effect) = run.loop_state.effect_mut(effect_id) else {
        return;
    };
    let (kind, reserved, made) = (effect.kind(), effect.max_attempts, effect.attempts);
    let budget = run.loop_state.budget_mut();
    if kind.counts_against_attempts() {
        budget.settle_effect(reserved, made);
    } else {
        budget.settle_uncounted_effect(reserved, made);
    }
}

/// Records the durable result a dispatcher returned for one effect generation.
///
/// It is fenced on the run's own state: a result for an effect the run does not
/// hold, holds under a different generation, or holds as already resolved, is
/// refused rather than applied — which is what makes a duplicate or stale
/// completion unable to advance the loop twice
/// ([specification 11.4](../../../docs/plans/rakka-agent/spec.md);
/// [specification 18](../../../docs/plans/rakka-agent/spec.md) scenario 10).
/// A result that passes those fences but does not belong to the effect —
/// another kind's success variant, or one naming another call, cell or
/// generation — is refused `effect-outcome-mismatch` before anything changes
/// (issue #125). One that passes every check but carries an evaluation record
/// over [`crate::evaluation::AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES`] is
/// recorded as the failure `evaluation-record-invalid` (issue #259).
#[allow(clippy::too_many_arguments)]
fn record_effect_result(
    state: &mut AgentRunState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
    attempt: u32,
    fence: u64,
    outcome: AgentRunEffectOutcome,
    policy: &AgentSchemaPolicy,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    outcome.validate()?;
    // The schema gate runs where the outcome enters, like the bounds above: a
    // turn this policy cannot interpret must never commit as the pending turn,
    // because recovery applies the same policy and would fail closed on the
    // committed record on every later activation.
    outcome.check_schema(policy)?;

    let run = state.run_mut()?;
    // A terminal run answers `Terminal` for every result but one it can still
    // owe: the outcome of a promotion or claim append accepted inside the
    // post-terminal window, which lands on the terminal record without moving
    // it. The lookup precedes the guard only so the kind can be read; a
    // result naming no held effect is answered exactly as before.
    let terminal = run.status.is_terminal();
    let terminal_status = run.status;
    let Some(effect) = run.loop_state.effect_mut(effect_id) else {
        if terminal {
            return Err(AgentRunError::Terminal {
                status: terminal_status,
            });
        }
        return Err(AgentRunError::UnknownEffect {
            effect_id: effect_id.clone(),
        });
    };
    if terminal && !effect.kind().exempt_from_wind_down_fence() {
        return Err(AgentRunError::Terminal {
            status: terminal_status,
        });
    }
    if effect.generation != generation {
        // A result for a superseded — or fabricated future — generation must
        // not resolve the current one: the reconciliation that minted the
        // current generation did so precisely because the old attempt's
        // outcome could not be trusted.
        return Err(AgentRunError::StaleEffectGeneration {
            effect_id: effect_id.clone(),
            held: effect.generation,
            received: generation,
        });
    }
    if !effect.is_outstanding() {
        return Err(AgentRunError::StaleEffectResult {
            effect_id: effect_id.clone(),
            status: effect.status,
        });
    }
    // After the stale fences, so a stale or duplicate delivery answers as it
    // always has, whatever it carries; before the first mutation, so a result
    // that belongs to another effect changes nothing. Applied, it would be
    // read by its variant alone: a model turn would move the phase, a tool
    // result would record under another call's id, and a receipt would
    // settle another cell (issue #125).
    effect.check_outcome(&outcome, AgentEffectOutcomeSource::Dispatcher)?;
    // After the identity check, so a record naming another generation is
    // refused as it always was. A record over its byte budget is recorded as
    // a failure, under the code this build's dispatcher reports when it
    // cannot build the same record. So it never reaches the cell, and a
    // dispatcher holding it is never refused forever (issue #259).
    let outcome = over_budget_evaluation_failure(&outcome).unwrap_or(outcome);
    effect.record_attempt(attempt, fence);

    apply_effect_outcome(state, effect_id, &outcome, now)?;
    // A transition that leaves the generation `Indeterminate` parks the run
    // behind a durable reconciliation checkpoint in the same transition, so
    // the wait carries the full record surface — decision set, dedup key,
    // SLA escalation, roles — a bare indeterminate effect could not
    // ([specification 12.1](../../../docs/plans/rakka-agent/spec.md),
    // [12.2](../../../docs/plans/rakka-agent/spec.md)). The generation's status
    // decides, not the outcome. An `Indeterminate` outcome parks it, and so
    // does a handoff send's `Exhausted` one, whose probe could not establish
    // the transfer; a park with no checkpoint was the defect of issue #106.
    //
    // A run that has ended opens it too, but only for an effect held outside
    // the turn (a promotion or a claim append). An ended run still takes the
    // result of any of the four fence-exempt kinds, and any of them can park
    // when the authority refuses the retry of a possibly-executed attempt.
    // A promotion's or claim append's park opens its checkpoint, so either
    // resolution path can answer it, and the terminal status, reason and
    // stamp do not move. A compensation or workflow cancel parked on an ended
    // run opens none, since its checkpoint would offer decisions the ended
    // run refuses. Only a record an earlier binary ended holds one out: a run
    // now waits for the compensation or the cancel it sent before it ends
    // (issue #123).
    let live = state.run().is_some_and(|run| !run.status.is_terminal());
    let parked = state.run().is_some_and(|run| {
        run.loop_state
            .indeterminate_effects()
            .any(|effect| effect.effect_id == *effect_id && effect.generation == generation)
    });
    let outside_the_turn = state
        .run()
        .is_some_and(|run| run.holds_outside_the_turn_effect(effect_id));
    if parked && (live || outside_the_turn) {
        open_effect_checkpoint(
            state,
            policies,
            effect_id,
            AgentCheckpointKind::IndeterminateEffectReconciliation,
            now,
        )?;
    }
    settle_run_disposition(state, now)
}

/// The failure a dispatcher's evaluation result is recorded as when its record
/// is over [`crate::evaluation::AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES`]:
/// `evaluation-record-invalid`, the code this build's dispatcher reports when
/// it cannot build the same record (issue #259). `None` for every other
/// result.
fn over_budget_evaluation_failure(
    outcome: &AgentRunEffectOutcome,
) -> Option<AgentRunEffectOutcome> {
    let AgentRunEffectOutcome::Evaluation { record } = outcome else {
        return None;
    };
    record
        .check_byte_budget()
        .err()
        .map(|error| AgentRunEffectOutcome::failed("evaluation-record-invalid", error.to_string()))
}

/// How the run's handoff cell stands toward one send effect
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
///
/// Every site that settles a handoff send's generation asks this one
/// question:
/// - an effect the cell does not hold is not a handoff send;
/// - a transfer still awaiting the target is the slice 5.1 arm;
/// - a transfer the task already answered proves the send executed,
///   whatever the dispatcher reports;
/// - a cell the run settled itself takes the shared wind-down (issue #106).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandoffSend {
    /// The effect is not the run's handoff send.
    NotHeld,
    /// The cell holds the effect, and the transfer awaits the target.
    Unresolved,
    /// The task's handoff result settled the cell `Accepted` or `Refused`:
    /// the task owes one only for a transfer it recorded, so the send reached
    /// it.
    ResolvedByTask,
    /// The run settled the cell `Failed` on its own decision.
    SettledLocally,
}

/// Classifies one effect against the run's handoff cell.
fn handoff_send(loop_state: &AgentLoopState, effect_id: &AgentEffectId) -> HandoffSend {
    let Some(cell) = loop_state.handoff() else {
        return HandoffSend::NotHeld;
    };
    if cell.record.effect != *effect_id {
        return HandoffSend::NotHeld;
    }
    match &cell.status {
        crate::coordination::AgentHandoffStatus::Pending
        | crate::coordination::AgentHandoffStatus::Sent { .. } => HandoffSend::Unresolved,
        crate::coordination::AgentHandoffStatus::Accepted { .. }
        | crate::coordination::AgentHandoffStatus::Refused { .. } => HandoffSend::ResolvedByTask,
        crate::coordination::AgentHandoffStatus::Failed { .. } => HandoffSend::SettledLocally,
    }
}

/// Applies one established outcome to the effect that owes it and to the loop.
///
/// The caller has already fenced: the effect is held, at this generation, and
/// unresolved (or being resolved by an explicit reconciliation decision).
fn apply_effect_outcome(
    state: &mut AgentRunState,
    effect_id: &AgentEffectId,
    outcome: &AgentRunEffectOutcome,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    // Whether the run is already winding down: recording the outcome of work
    // already in flight is not further dispatch, but it must not resume a run
    // that is quiescing ([specification 8.7]).
    let winding_down = {
        let run = state.run_mut()?;
        run.terminal_reason.is_some() || run.status == AgentRunStatus::Cancelling
    };
    // How the run's handoff cell stands toward this effect, read before the
    // effect is borrowed (issue #106).
    let handoff_standing = state.run().map_or(HandoffSend::NotHeld, |run| {
        handoff_send(&run.loop_state, effect_id)
    });

    let run = state.run_mut()?;
    let Some(effect) = run.loop_state.effect_mut(effect_id) else {
        return Err(AgentRunError::UnknownEffect {
            effect_id: effect_id.clone(),
        });
    };
    // Whether this outcome is the generation's first resolution. A resolved
    // generation re-enters here on exactly one path — the reconciliation of an
    // `Indeterminate` one confirming it executed — and its attempts were
    // already settled when the ambiguity was recorded, so settling again below
    // would bill the same attempts twice.
    let first_resolution = effect.is_outstanding();
    // Whether the outcome winds the run down as a cancel: the run's own
    // dispatch authority refused because the run's own agent is terminated
    // (issue #231). The cancel runs below, once the generation's attempts are
    // settled.
    let mut wind_down_as_cancel = false;

    match outcome {
        // The task's handoff result already settled the cell. The send reached
        // the task, and the task's durable record is the proof the attempt's
        // own answer could not give. Whatever the attempt reported (a failure,
        // a spent budget, an unknown outcome), the generation executed: it
        // settles `Succeeded`, and the cell and terminal reason the notice set
        // stand. A live run that is not winding down rests its turn, as the
        // A2aHandoff arm does (issue #106).
        AgentRunEffectOutcome::Failed { .. }
        | AgentRunEffectOutcome::Exhausted { .. }
        | AgentRunEffectOutcome::Indeterminate { .. }
            if handoff_standing == HandoffSend::ResolvedByTask =>
        {
            effect.status = AgentRunEffectStatus::Succeeded;
            let run = state.run_mut()?;
            if !winding_down {
                rest_turn_if_settled(run);
            }
        }
        AgentRunEffectOutcome::Model { turn } => {
            effect.status = AgentRunEffectStatus::Succeeded;
            let turn = (**turn).clone();
            run.loop_state.set_pending_turn(turn);
            run.loop_state
                .set_phase(AgentLoopPhase::EvaluatingModelOutput);
            if !winding_down {
                run.status = AgentRunStatus::Running;
            }
        }
        AgentRunEffectOutcome::Tool { call_id, content } => {
            effect.status = AgentRunEffectStatus::Succeeded;
            // The effect record is the last place the tool is known: it
            // leaves the loop with the turn, so the tool and effect identity
            // ride the result onto the session entry the turn records
            // ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
            // A compensation resolves through this same arm and names no
            // tool.
            let tool = match &effect.request {
                AgentRunEffectRequest::Tool { call } => Some(call.tool.clone()),
                _ => None,
            };
            let result = AgentToolResult {
                call_id: call_id.clone(),
                content: content.clone(),
                recorded_at: now,
                tool,
                effect_id: Some(effect_id.clone()),
            };
            run.loop_state.record_tool_result(result);
            if !winding_down {
                // When this was the last effect of the turn to come back,
                // the turn rests: complete, or awaiting a closed fan-in
                // group's children.
                rest_turn_if_settled(run);
            }
        }
        AgentRunEffectOutcome::MemoryPromotion { promoted } => {
            // A promotion is not part of the turn: the bounded receipt is
            // recorded and nothing else moves — no phase, no status, no
            // resumption. Whatever wait the run held, it still holds, a
            // winding-down run records the receipt and keeps quiescing, and
            // a run that has ended records it and stays ended.
            effect.status = AgentRunEffectStatus::Succeeded;
            run.loop_state
                .record_memory_promotion(effect_id.clone(), promoted.clone(), now);
        }
        AgentRunEffectOutcome::Evaluation { record } => {
            // An evaluation is not part of the turn either: the completed
            // record parks in its cell until the settle pass owes its
            // exchange to the coordinating task. No phase, no status, no
            // resumption — the goal moves only when the task's decision door
            // accepts the record. The exchange operation id derives from the
            // producing generation here, in the same compare-and-set, so a
            // re-driven resolution re-owes the identical exchange.
            effect.status = AgentRunEffectStatus::Succeeded;
            let (turn, slot, generation) = (effect.turn, effect.slot, effect.generation);
            let exchange_operation_id =
                goal_evaluation_exchange_operation_id(&scope, turn, slot, generation)?;
            run.loop_state
                .record_goal_evaluation((**record).clone(), exchange_operation_id, now);
        }
        AgentRunEffectOutcome::A2aSend { receipt } => {
            // The send returned its one logical child. The effect succeeds
            // and the delegation cell settles in this same compare-and-set,
            // so the record, the effect, and the status can never disagree.
            // The model sees a bounded confirmation as the tool result of the
            // call that requested the delegation; the child's *result* is the
            // fan-in wait's business, and the turn rests there only when a
            // closed group awaits it.
            effect.status = AgentRunEffectStatus::Succeeded;
            let run = state.run_mut()?;
            let Some(cell) = run.loop_state.delegation_mut(&receipt.delegation) else {
                return Err(AgentRunError::UnknownDelegation {
                    delegation: receipt.delegation.clone(),
                });
            };
            cell.settle_child_created(receipt.child_task.clone(), receipt.child_run.clone(), now);
            let call_id = cell.record.call_id.clone();
            let content = AgentTaskContent::inline(serde_json::json!({
                "delegation": receipt.delegation.as_str(),
                "child_task": receipt.child_task.as_str(),
                "status": receipt.peer_status,
            }))
            .map_err(|error| AgentRunError::Task(Box::new(error)))?;
            run.loop_state.record_tool_result(AgentToolResult {
                call_id,
                content,
                recorded_at: now,
                tool: None,
                effect_id: Some(effect_id.clone()),
            });
            if !winding_down {
                // When this was the last effect of the turn to come back,
                // the turn rests: complete, or awaiting a closed fan-in
                // group's children.
                rest_turn_if_settled(run);
            }
        }
        AgentRunEffectOutcome::A2aHandoff { receipt } => {
            // The task durably recorded the transfer and offered the target
            // its generation. The effect succeeds and the handoff cell marks
            // `Sent` in this same compare-and-set. Deliberately no tool
            // result yet — the call's result is recorded when the handoff
            // *resolves* through the task's handoff-result exchange, so the
            // turn stays open across the wait and the fence derived from the
            // cell keeps the source from any new work
            // ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
            effect.status = AgentRunEffectStatus::Succeeded;
            let run = state.run_mut()?;
            let held = run
                .loop_state
                .handoff()
                .is_some_and(|cell| cell.record.handoff == receipt.handoff);
            if !held {
                return Err(AgentRunError::UnknownHandoff {
                    handoff: receipt.handoff.clone(),
                });
            }
            if let Some(cell) = run.loop_state.handoff_mut() {
                cell.mark_sent(receipt.target_generation);
            }
            if !winding_down {
                rest_turn_if_settled(run);
            }
        }
        AgentRunEffectOutcome::WorkflowStart { receipt } => {
            // The start durably reached — or adopted — its one logical child
            // run. The effect succeeds and the invocation cell settles in
            // this same compare-and-set. The model sees a bounded receipt as
            // the tool result of the call that invoked the workflow; the
            // child's *result* is the fan-in wait's business.
            effect.status = AgentRunEffectStatus::Succeeded;
            let run = state.run_mut()?;
            let Some(cell) = run.loop_state.workflow_invocation(&receipt.invocation) else {
                return Err(AgentRunError::UnknownWorkflowInvocation {
                    invocation: receipt.invocation.clone(),
                });
            };
            let call_id = cell.record.call_id.clone();
            // The one child this invocation may ever bind is derived on the
            // record: a receipt naming any other run is a broken executor,
            // and the cell settles failed rather than grafting a foreign
            // child onto the invocation. Every invocation is a group member,
            // so the failure is a fan-in disposition and the coordinator
            // survives it.
            if receipt.child_run != cell.record.child_run {
                if let Some(cell) = run.loop_state.workflow_invocation_mut(&receipt.invocation) {
                    cell.settle_failed("workflow-start-run-mismatch", now);
                }
                let content = AgentTaskContent::inline(serde_json::json!({
                    "error": "workflow-start-run-mismatch",
                    "message": "the start receipt named a child run the invocation does not own",
                }))
                .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                run.loop_state.record_tool_result(AgentToolResult {
                    call_id,
                    content,
                    recorded_at: now,
                    tool: None,
                    effect_id: Some(effect_id.clone()),
                });
            } else {
                if let Some(cell) = run.loop_state.workflow_invocation_mut(&receipt.invocation) {
                    cell.settle_started(receipt.adopted, now);
                }
                let content = AgentTaskContent::inline(serde_json::json!({
                    "invocation": receipt.invocation.as_str(),
                    "child_run": receipt.child_run.as_str(),
                    "adopted": receipt.adopted,
                }))
                .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                run.loop_state.record_tool_result(AgentToolResult {
                    call_id,
                    content,
                    recorded_at: now,
                    tool: None,
                    effect_id: Some(effect_id.clone()),
                });
            }
            // There is no early window for a workflow result, so the child's
            // outcome may already be on the cell when this receipt settles it
            // `Started` — and a member whose disposition just became decidable
            // may resolve a closed group in this same compare-and-set. The
            // delegation arm needs no such step: an early delegation result
            // is refused, so its dispositions only change through paths that
            // already run the fan-in step.
            try_resolve_fan_in(run, now);
            if !winding_down {
                // When this was the last effect of the turn to come back,
                // the turn rests: complete, or awaiting a closed fan-in
                // group's children.
                rest_turn_if_settled(run);
            }
        }
        AgentRunEffectOutcome::ClaimAppend { .. } => {
            // The claim landed; the receipt's id is on the settled outcome
            // record. Nothing else moves: an append is not part of the turn,
            // and whatever wait the run held, it still holds.
            effect.status = AgentRunEffectStatus::Succeeded;
        }
        AgentRunEffectOutcome::WorkflowCancel { .. } => {
            // The request durably reached the child's inbox, or found it
            // already finished. Nothing else moves: the disposition recorded
            // at commit is the durable decision, the child's terminal
            // outcome still returns through the result relay, and the
            // winding-down run keeps quiescing until it does
            // ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
            effect.status = AgentRunEffectStatus::Succeeded;
        }
        // The run's own dispatch authority refused because the run's own
        // agent is terminated (issue #231). The run winds down as a cancel
        // does, whatever the kind, instead of taking the per-kind failure
        // handling of the arm below: no kind survives it, and the run does not
        // end `effect-failed`. The effect's record still says what refused it.
        // A cell the effect holds settles failed under the same code, and a
        // delegation or handoff cell keeps the reason too, as the wind-down
        // fence settles the cell of a send it cancels: the send
        // provably never reached its peer, and a cell left `Pending` would
        // hold the cancelled run open for a child that never existed.
        //
        // Only `Failed` qualifies, the one outcome the dispatcher delivers for
        // a refusal. A refusal of a generation an earlier attempt of which may
        // have run is delivered `Indeterminate` instead, so it parks as any
        // such refusal does, and a cancel keeps the reconciliation for a
        // person.
        AgentRunEffectOutcome::Failed { code, .. } if is_own_lifecycle_refusal(outcome) => {
            effect.status = outcome.resolved_status();
            effect.last_error_code =
                Some(bounded_escaped(code.clone(), AGENT_RUN_DETAIL_MAX_LENGTH));
            effect.last_error_reason = outcome.failure_reason().cloned();
            let run = state.run_mut()?;
            run.loop_state.settle_unsent_cell(
                effect_id,
                &bounded_detail(code.clone()),
                outcome.failure_reason(),
                now,
            );
            wind_down_as_cancel = true;
        }
        AgentRunEffectOutcome::Failed { code, .. }
        | AgentRunEffectOutcome::Exhausted { code, .. } => {
            // Final for the generation: the dispatch layer already applied the
            // effect's own retry policy, so what arrives here is a definitive
            // failure or a spent retry budget — never a retryable attempt
            // ([specification 11.3], [11.5]). The run winds down: the failure
            // fences new dispatch, unsent effects are cancelled in place, and
            // work already at the dispatch layer settles truthfully.
            effect.status = outcome.resolved_status();
            effect.last_error_code =
                Some(bounded_escaped(code.clone(), AGENT_RUN_DETAIL_MAX_LENGTH));
            effect.last_error_reason = outcome.failure_reason().cloned();
            let failed_kind = effect.kind();
            let (attempts, max_attempts) = (effect.attempts, effect.max_attempts);
            let code = code.clone();
            // A handoff send resolves before the shared wind-down logic: the
            // run *survives* its definitive failure — the transfer was never
            // recorded, the cell settles, the fence releases, and the model
            // sees the failed tool result ([specification 8.9]: refusals are
            // survivable). An *exhausted* send is different: the executor's
            // probe could not establish whether the task recorded the
            // transfer, and resuming beside a possibly-live transfer is the
            // ambiguity the specification forbids — the generation parks
            // `Indeterminate` for a reconciliation decision instead, with
            // the cell still holding the fence, and `record_effect_result`
            // opens the generation's reconciliation checkpoint.
            //
            // The branch is for a transfer still awaiting the target
            // (issue #106). A cell the task already answered settled the send
            // as executed in the arm above. A cell the run settled itself (an
            // abandoned transfer) takes the shared wind-down below, so the run
            // fails as the decision says.
            let handoff_held = handoff_standing == HandoffSend::Unresolved;
            if handoff_held {
                // A spent budget parks only when an attempt may have delivered
                // the transfer. One that provably delivered nothing is a
                // refusal like any other (issue #107). That proof needs the
                // generation's *first* attempt: a definitive refusal or a
                // credential that never resolved speaks only for its own
                // attempt, and on any later one an earlier attempt may have
                // reached the task. That is the dispatcher's own
                // `possibly_executed` rule.
                let undelivered = attempts == 1
                    && (outcome
                        .failure_reason()
                        .is_some_and(crate::failure::AgentFailureReason::is_definitive)
                        || code == crate::dispatch::CREDENTIAL_RESOLUTION_FAILED);
                let exhausted =
                    matches!(outcome, AgentRunEffectOutcome::Exhausted { .. }) && !undelivered;
                let run = state.run_mut()?;
                if exhausted {
                    if let Some(effect) = run.loop_state.effect_mut(effect_id) {
                        effect.status = AgentRunEffectStatus::Indeterminate;
                    }
                } else {
                    let call_id = run
                        .loop_state
                        .handoff()
                        .map(|cell| cell.record.call_id.clone());
                    if let Some(cell) = run.loop_state.handoff_mut() {
                        cell.settle_failed_because(
                            bounded_detail(code.clone()),
                            outcome.failure_reason().cloned(),
                            now,
                        );
                    }
                    if let Some(call_id) = call_id {
                        // A spent budget that provably delivered nothing is not
                        // necessarily permanent (a resolver's failure may clear),
                        // so the model is told only what is certain (issue #107).
                        let message = if matches!(outcome, AgentRunEffectOutcome::Exhausted { .. })
                        {
                            "the handoff send failed before any transfer was recorded"
                        } else {
                            "the handoff send failed definitively; no transfer was recorded"
                        };
                        let content = AgentTaskContent::inline(serde_json::json!({
                            "error": bounded_detail(code.clone()),
                            "message": message,
                        }))
                        .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                        run.loop_state.record_tool_result(AgentToolResult {
                            call_id,
                            content,
                            recorded_at: now,
                            tool: None,
                            effect_id: Some(effect_id.clone()),
                        });
                    }
                    if !winding_down {
                        rest_turn_if_settled(run);
                    }
                }
                if first_resolution {
                    settle_reservation(state.run_mut()?, effect_id);
                }
                state.updated_at = now;
                return Ok(());
            }
            // A failed memory promotion is one exception to the wind-down:
            // memory is never the correctness source
            // ([specification 13.1](../../../docs/plans/rakka-agent/spec.md)),
            // so a memory-store outage must not kill a live run. The failure
            // stays on the effect record, and the initiator may re-issue the
            // promotion under a new operation id. A failed communal claim
            // append is exempt for the same reason, one tier over: a claim is
            // a record *about* the run's work, not the work
            // ([specification 13.4](../../../docs/plans/rakka-agent/spec.md)),
            // so a claim-store outage must not kill a live run either — the
            // failure stays on the effect record and the initiator re-issues
            // the append under a new operation id. That a claim may later be
            // read as *evidence* by a goal evaluation
            // ([specification 8.3](../../../docs/plans/rakka-agent/spec.md))
            // does not make a failed append correctness-bearing: an
            // evaluation reads whatever the graph holds when it runs, and a
            // claim that never landed is evidence the evaluator does not see,
            // never evidence it sees wrongly. A failed goal evaluation is
            // the third exception: the coordinator run must outlive a refused
            // or unwired evaluation so the goal stays decidable — the failure
            // stays on the effect record and the caller re-evaluates
            // ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
            //
            // A failed workflow cancel is the fourth (issue #197). A cancel is
            // a request with an observable outcome, not the run's work
            // ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
            // On a live run every cancel is a fan-in straggler's, and the
            // fan-in it serves has already decided what it waited for. A
            // cancel that did not reach its child leaves that child to report
            // on its own, as an `Unsupported` disposition does and as
            // `AgentWorkflowCancelFinding::Refused` promises. So the failure
            // stays on the effect record, the cell keeps `Committed`, and the
            // run goes on, as it does when the cancel succeeds. A run already
            // winding down has its reason recorded, and its own fence ran
            // when the wind-down began; a cancelled one still waits for the
            // child's result through `awaits_children`.
            //
            // A definitively failed send settles its delegation cell in this
            // same compare-and-set — as an explicit conflict when the peer
            // reported one, else as a failure.
            let mut group_member_send = false;
            if failed_kind == AgentRunEffectKind::A2aSendCall {
                let run = state.run_mut()?;
                let held =
                    run.loop_state.delegations().iter().find_map(|(id, cell)| {
                        (cell.record.effect == *effect_id).then(|| id.clone())
                    });
                if let Some(delegation_id) = held {
                    let conflict = matches!(
                        code.as_str(),
                        "delegation-child-conflict" | "delegation-child-mismatch"
                    );
                    let call_id = run
                        .loop_state
                        .delegation(&delegation_id)
                        .map(|cell| cell.record.call_id.clone());
                    if let Some(cell) = run.loop_state.delegation_mut(&delegation_id) {
                        if conflict {
                            cell.settle_conflicted(code.clone(), now);
                        } else {
                            cell.settle_failed_because(
                                bounded_detail(code.clone()),
                                outcome.failure_reason().cloned(),
                                now,
                            );
                        }
                    }
                    // A send whose delegation belongs to the run's fan-out
                    // group is a *child that failed to exist* — an explicit
                    // fan-in disposition, not a coordinator failure
                    // ([specification 8.7]: failed children are handled
                    // explicitly by policy). The failure reaches the model as
                    // the call's failed tool result, the policy branches on
                    // it, and the coordinator survives to work with the
                    // children it has. Membership alone is the test, never a
                    // still-unresolved group: a policy that resolved early —
                    // an `Any` satisfied by the first child while its
                    // siblings' sends were still in flight — has already
                    // decided what it waited for, and its own stragglers must
                    // not then wind it down. A send outside any group keeps
                    // the pre-fan-in wind-down below.
                    let member = crate::fan_in::AgentFanInMemberId::from(delegation_id.clone());
                    group_member_send = !winding_down
                        && run
                            .loop_state
                            .fan_in()
                            .is_some_and(|group| group.members.contains(&member));
                    if group_member_send {
                        if let Some(call_id) = call_id {
                            let content = AgentTaskContent::inline(serde_json::json!({
                                "error": bounded_detail(code.clone()),
                                "message": "the delegation send failed definitively; no child \
                                            was created",
                            }))
                            .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                            run.loop_state.record_tool_result(AgentToolResult {
                                call_id,
                                content,
                                recorded_at: now,
                                tool: None,
                                effect_id: Some(effect_id.clone()),
                            });
                        }
                        // The settled failure may resolve a closed group —
                        // an `Any` with nothing left to succeed, a quorum no
                        // longer reachable — in this same compare-and-set.
                        try_resolve_fan_in(run, now);
                        rest_turn_if_settled(run);
                    }
                }
            }
            // A definitively failed workflow start is the same shape: a
            // *child that failed to exist* — the invocation cell settles as
            // an explicit conflict when the executor reported one, else as a
            // failure, and a group member becomes a fan-in disposition the
            // coordinator survives.
            if failed_kind == AgentRunEffectKind::WorkflowStartCall {
                let run = state.run_mut()?;
                let held = run
                    .loop_state
                    .workflow_invocations()
                    .iter()
                    .find_map(|(id, cell)| (cell.record.effect == *effect_id).then(|| id.clone()));
                if let Some(invocation_id) = held {
                    // The canonical code the dispatch layer normalizes every
                    // conflict finding onto — structural, not an executor
                    // string convention.
                    let conflict = code.as_str()
                        == crate::workflow_tool::AGENT_WORKFLOW_INVOCATION_CONFLICT_CODE;
                    let call_id = run
                        .loop_state
                        .workflow_invocation(&invocation_id)
                        .map(|cell| cell.record.call_id.clone());
                    if let Some(cell) = run.loop_state.workflow_invocation_mut(&invocation_id) {
                        if conflict {
                            cell.settle_conflicted(code.clone(), now);
                        } else {
                            cell.settle_failed(bounded_detail(code.clone()), now);
                        }
                    }
                    let member = crate::fan_in::AgentFanInMemberId::from(invocation_id.clone());
                    let group_member_start = !winding_down
                        && run
                            .loop_state
                            .fan_in()
                            .is_some_and(|group| group.members.contains(&member));
                    if group_member_start {
                        if let Some(call_id) = call_id {
                            let content = AgentTaskContent::inline(serde_json::json!({
                                "error": bounded_detail(code.clone()),
                                "message": "the workflow start failed definitively; no child \
                                            run was reached",
                            }))
                            .map_err(|error| AgentRunError::Task(Box::new(error)))?;
                            run.loop_state.record_tool_result(AgentToolResult {
                                call_id,
                                content,
                                recorded_at: now,
                                tool: None,
                                effect_id: Some(effect_id.clone()),
                            });
                        }
                        try_resolve_fan_in(run, now);
                        rest_turn_if_settled(run);
                    }
                    group_member_send = group_member_send || group_member_start;
                }
            }
            if failed_kind != AgentRunEffectKind::MemoryPromotionCall
                && failed_kind != AgentRunEffectKind::GoalEvaluationCall
                && failed_kind != AgentRunEffectKind::ClaimAppendCall
                && failed_kind != AgentRunEffectKind::WorkflowCancelCall
                && !group_member_send
            {
                let run = state.run_mut()?;
                fence_unsent(run, &scope, false, now);
                // A failure nothing can change is no failure to retry (issue
                // #254). It counts whenever it lands, even after another
                // failure began the wind-down, so the answer does not depend
                // on arrival order. It stays inside this block: a failed
                // evaluation or append the run survives is not the run's
                // failure.
                if outcome
                    .failure_reason()
                    .is_some_and(crate::failure::AgentFailureReason::is_definitive)
                {
                    run.loop_state.clear_repeatable();
                }
                if run.terminal_reason.is_none() {
                    run.terminal_reason = Some(AgentRunTerminalReason::EffectFailed {
                        effect_id: effect_id.clone(),
                        code: bounded_detail(code),
                        reason: outcome.failure_reason().cloned(),
                        attempts: Some(attempts),
                        max_attempts: Some(max_attempts),
                    });
                }
            }
        }
        AgentRunEffectOutcome::Indeterminate { code, .. } => {
            // The ambiguous case of [specification 11.5]: the attempt may have
            // invoked the target and nothing can establish its outcome. The
            // generation parks, every automatic path to redispatch is already
            // revoked at the dispatch layer, and the run waits for an explicit
            // reconciliation decision. No terminal reason is recorded: parking
            // is not a failure, and a wind-down reason an operator already
            // recorded is preserved untouched.
            effect.status = AgentRunEffectStatus::Indeterminate;
            effect.last_error_code =
                Some(bounded_escaped(code.clone(), AGENT_RUN_DETAIL_MAX_LENGTH));
            effect.last_error_reason = outcome.failure_reason().cloned();
            effect.unknown_outcome = outcome.unknown_outcome_evidence().cloned();
        }
        AgentRunEffectOutcome::Cancelled { .. } => {
            // The dispatch layer fenced and settled the generation without
            // invocation. Recording that never resumes the run. A fenced
            // delegation send settles its cell as failed: the winding-down
            // parent never spawned the child, and recovery after the wind-down
            // uses a new delegation, never this one.
            effect.status = AgentRunEffectStatus::Cancelled;
            // A fenced handoff send settles its cell the same way: the
            // winding-down source never recorded the transfer at the task,
            // and recovery after the wind-down uses a new handoff, never this
            // one. So does a fenced workflow start: the winding-down parent
            // never reached the child run.
            let run = state.run_mut()?;
            run.loop_state
                .settle_unsent_cell(effect_id, "run-winding-down", None, now);
        }
    }

    // The generation has resolved — succeeded, failed, exhausted, indeterminate,
    // or cancelled — so settle its attempt reservation from the durable result
    // ([specification 9.7]). Every attempt that reached durable `Started`,
    // including one now `Indeterminate`, consumes its attempt budget; the retries
    // the generation did not use are released back to the run. A generation that
    // never dispatched (one the dispatch layer cancelled) reports zero attempts
    // and so consumes none; one the wind-down fence cancels in place never
    // comes through here, and the fence settles it the same way (issue #132).
    // The settle runs exactly once, on the generation's first
    // resolution: a reconciliation that later confirms an `Indeterminate`
    // generation executed changes what is known, not what was attempted, and
    // billing the same attempts again would inflate the run's consumption — and,
    // through its settlement, its parent's — with attempts nobody made.
    if first_resolution {
        settle_reservation(state.run_mut()?, effect_id);
    }

    // The run's own lifecycle refusal winds it down through `cancel`, after
    // the reservation above is settled: the cancel may end the run in this
    // transition, and an ended run's consumption is what it hands back. A run
    // already winding down keeps the wind-down it is in and its reason, as a
    // `RunCancel` it receives then is answered (`accept_run_cancel`). An ended
    // run, which still records the outcome of a kind exempt from the
    // wind-down fence, has nothing left to wind down.
    //
    // `cancel` re-enters this function only for the effects outside the turn
    // it settles `Cancelled`: `Pending`, gated, and holding no grant. A
    // `Cancelled` outcome never reaches this branch, so the recursion is one
    // level deep.
    if wind_down_as_cancel
        && !winding_down
        && state.run().is_some_and(|run| !run.status.is_terminal())
    {
        cancel(state, crate::agent::AGENT_TERMINATED_CODE.to_string(), now)?;
    }

    state.updated_at = now;
    Ok(())
}

/// Whether an outcome is the run's own dispatch authority refusing because
/// the run's own agent is terminated
/// ([`crate::tools::AgentAuthorityRefusal::agent_terminated`], issue #231):
/// a `Failed` outcome with the code [`crate::agent::AGENT_TERMINATED_CODE`]
/// *and* the lifecycle marker [`crate::tools::AGENT_LIFECYCLE_REFUSAL_REASON`]
/// on its reason. `Failed` is the only outcome the dispatcher delivers for a
/// refusal; one of a possibly started generation is delivered
/// `Indeterminate`.
///
/// The code alone does not say whose agent. A delegation whose child's
/// creation is refused because the child's agent is terminated reaches the
/// parent under the same code with no marker, as does a remote host that
/// refuses a submit under it, and either stays a failed delegation. The
/// outcome read is the one being applied, never a stored record.
fn is_own_lifecycle_refusal(outcome: &AgentRunEffectOutcome) -> bool {
    let AgentRunEffectOutcome::Failed { code, .. } = outcome else {
        return false;
    };
    code == crate::agent::AGENT_TERMINATED_CODE
        && outcome
            .failure_reason()
            .is_some_and(|reason| reason.code() == crate::tools::AGENT_LIFECYCLE_REFUSAL_REASON)
}

/// Recomputes where the run stands after effects settled or were resolved.
///
/// This is the single place the wind-down and reconciliation rules meet:
///
/// - an indeterminate effect parks the run in `WaitingForReconciliation`,
///   cancellation requested or not — the run is *nonterminal* until every
///   ambiguous outcome is explicitly resolved
///   ([specification 8.7](../../../docs/plans/rakka-agent/spec.md),
///   [11.5](../../../docs/plans/rakka-agent/spec.md); scenario 57);
/// - a run whose end was decided for it (its result accepted, its proposal
///   refused or its rejections spent, its budget spent) becomes terminal,
///   under that reason, exactly when it holds no call of its own that an end
///   waits for. Until then it is `WaitingForReconciliation` while one of
///   those calls has an unknown outcome, and `Cancelling` otherwise
///   (`end_when_settled`; issues #123, #172 and #173). This is read before
///   the park above, which counts a memory promotion and a claim append;
/// - a run that is winding down becomes terminal exactly when nothing blocks
///   settlement, under the reason recorded when the wind-down began — a run
///   cancelled before an effect failed is cancelled, not failed;
/// - a live run still parked with nothing left to reconcile leaves the park
///   for the status of what it now rests on ([`live_status`]). The park
///   overwrote its status, and the outcome that ended the park wrote one
///   back only if it rested the turn: a memory promotion's, a claim
///   append's, a goal evaluation's and a workflow cancel's never do, and a
///   tool call's does not while another effect of the turn is out or
///   unknown (issues #131 and #189). The status is read from what the run
///   holds now and not kept from before the park, because a run can move
///   while it is parked: a tool result that lands then rests the turn,
///   where the park is on an effect outside the turn;
/// - a live run on an approval or authorization wait that no waiting gate
///   of that kind holds leaves it too (`AgentRun::needs_gate_wait_release`).
///   A grant recomputes the wait; a gate that closed any other way, on an
///   effect whose failure the run survives, left it standing (issue #166).
///   At a dispatch rest the dispatch wait is recomputed with the function a
///   grant recomputes it with, and at any other rest the run takes
///   [`live_status`];
/// - otherwise the run keeps whatever live status the outcome application set.
fn settle_run_disposition(
    state: &mut AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let run = state.run_mut()?;
    if run.status.is_terminal() {
        return Ok(());
    }

    // A run whose end was decided for it waits only for the calls of its own
    // that an end must wait for, and ends under that reason when it holds
    // none (`end_when_settled`). Before the park below, which reads every
    // kind: a parked memory promotion or claim append is owed after the end
    // and does not hold it.
    if let Some(reason) = run
        .terminal_reason
        .clone()
        .filter(AgentRunTerminalReason::is_decided_end)
    {
        if !run.loop_state.holds_call_an_end_waits_for() {
            return terminate(state, reason, now);
        }
        run.status = if run.loop_state.has_indeterminate_call_of_its_own() {
            AgentRunStatus::WaitingForReconciliation
        } else {
            AgentRunStatus::Cancelling
        };
        state.updated_at = now;
        return Ok(());
    }

    if run.loop_state.has_indeterminate_effect() {
        run.status = AgentRunStatus::WaitingForReconciliation;
        state.updated_at = now;
        return Ok(());
    }

    if run.winding_down() {
        // The quiesce condition spans the subtree ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)):
        // a created child whose terminal outcome has not returned is a
        // started consequential effect, so the parent stays `Cancelling`
        // until every delegation and workflow cell holds one — the last
        // child result, arriving through its own exchange, re-runs this
        // settle and terminalizes the parent.
        if run.loop_state.awaits_settlement() || run.loop_state.awaits_children() {
            run.status = AgentRunStatus::Cancelling;
            state.updated_at = now;
            return Ok(());
        }
        let reason =
            run.terminal_reason
                .clone()
                .unwrap_or(AgentRunTerminalReason::CancellationRequested {
                    reason: "cancelled".to_string(),
                });
        return terminate(state, reason, now);
    }

    if run.status == AgentRunStatus::WaitingForReconciliation {
        run.status = live_status(&run.loop_state);
    } else if run.needs_gate_wait_release() {
        // An approval or authorization wait that no gate of its kind holds
        // any longer: the gate closed without a grant, and its effect's
        // failure neither wound the run down nor wrote a status. Neither
        // wait permits progress, so left here a turn whose last effect has
        // resolved could not be rested (issue #166).
        //
        // At a dispatch rest the dispatch wait is recomputed, with the
        // function a grant recomputes it with: the wait of a gate that still
        // stands, or the effect wait. From there the settle pass rests a
        // turn that has nothing left out. At any other rest the run holds
        // no dispatch wait, and takes the status of what it rests on, as it
        // does when a park ends: a binary before issue #131 could leave an
        // approval wait there.
        run.status = if at_a_dispatch_rest(&run.loop_state) {
            checkpoint_wait_status(&run.loop_state)
        } else {
            live_status(&run.loop_state)
        };
    }
    state.updated_at = now;
    Ok(())
}

/// Applies an explicit reconciliation decision to an indeterminate effect
/// through the effect-layer command, dropping the reconciliation checkpoint
/// that was parked on it ([specification 11.5](../../../docs/plans/rakka-agent/spec.md),
/// [12.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// This is the effect-layer twin of a
/// [`AgentCheckpointOutcome::EffectResolution`] checkpoint decision: both end
/// in [`apply_indeterminate_resolution`], and whichever path resolves the
/// generation retires the wait the other would have answered.
///
/// The decision is recorded as `reconcile` before the core applies it, naming
/// the reconciliation checkpoint this call retires when the run holds one: so
/// it carries the phase it was made in and precedes whatever the core opens or
/// ends. A resolution the core refuses rejects the transition, and the draft
/// is discarded with it.
fn resolve_indeterminate_effect(
    state: &mut AgentRunState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
    resolution: AgentEffectResolution,
    policy: &AgentSchemaPolicy,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    queue_reconcile(
        state,
        effect_id,
        generation,
        AgentDecisionSource::Human,
        resolution_outcome(&resolution),
        now,
    )?;
    apply_indeterminate_resolution(
        state, effect_id, generation, resolution, policy, policies, now,
    )?;
    drop_reconciliation_checkpoint(state, effect_id, generation)?;
    settle_run_disposition(state, now)
}

/// Whether `checkpoint` is the reconciliation checkpoint parked on one effect
/// generation.
fn binds_reconciliation(
    checkpoint: &AgentCheckpoint,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
) -> bool {
    checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
        && checkpoint.bound_effect.effect_id == *effect_id
        && checkpoint.bound_effect.generation == generation
}

/// The reconciliation checkpoint the loop holds for one parked effect
/// generation, when it holds one: the record
/// [`drop_reconciliation_checkpoint`] retires.
fn bound_reconciliation_checkpoint<'a>(
    loop_state: &'a AgentLoopState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
) -> Option<&'a AgentCheckpoint> {
    loop_state
        .open_checkpoints()
        .iter()
        .find(|checkpoint| binds_reconciliation(checkpoint, effect_id, generation))
}

/// Queues the `reconcile` decision applied to one parked effect generation,
/// naming the reconciliation checkpoint the run holds for it, when it holds
/// one: the record [`drop_reconciliation_checkpoint`] then retires.
fn queue_reconcile(
    state: &mut AgentRunState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
    source: AgentDecisionSource,
    outcome: AgentDecisionOutcome,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    // No run, nothing to record: the core's own ordering then decides the
    // refusal (a resolution's validation error precedes `NotAccepted`).
    let Some(run) = state.run.as_mut() else {
        return Ok(());
    };
    let bound = bound_reconciliation_checkpoint(&run.loop_state, effect_id, generation);
    let draft = reconcile_draft(
        &run.loop_state,
        effect_id,
        generation,
        bound,
        source,
        outcome,
    );
    run.loop_state.queue_decision(&scope, draft, now);
    Ok(())
}

/// Whether the loop holds the reconciliation checkpoint bound to one parked
/// effect generation.
fn has_reconciliation_checkpoint(loop_state: &AgentLoopState, effect: &AgentRunEffect) -> bool {
    bound_reconciliation_checkpoint(loop_state, &effect.effect_id, effect.generation).is_some()
}

/// Drops the reconciliation checkpoint parked on one resolved effect
/// generation, when the run holds one: the wait is over, however its decision
/// arrived.
fn drop_reconciliation_checkpoint(
    state: &mut AgentRunState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
) -> AgentRunResult<()> {
    let run = state.run_mut()?;
    let retired: Vec<HumanCheckpointId> = run
        .loop_state
        .open_checkpoints()
        .iter()
        .filter(|checkpoint| binds_reconciliation(checkpoint, effect_id, generation))
        .map(|checkpoint| checkpoint.checkpoint_id.clone())
        .collect();
    for checkpoint_id in &retired {
        run.loop_state.drop_checkpoint(checkpoint_id);
    }
    Ok(())
}

/// The shared core of both reconciliation paths
/// ([specification 12.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// `ConfirmedExecuted` records the established outcome exactly as a dispatcher
/// result would have. `ConfirmedNotExecuted` authorizes a new effect
/// generation where the run still wants the work — and settles the effect as
/// cancelled where it does not, because a winding-down run re-invokes nothing.
/// A checkpoint- or authorization-gated effect re-parks its new generation
/// behind a fresh checkpoint of the matching kind: the grant that authorized
/// the ambiguous generation binds that generation exactly, so the fresh intent
/// needs a fresh decision
/// ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// A re-send is refused, with nothing written, where the run cannot afford the
/// attempts of a call that counts against them (`run-redispatch-unaffordable`;
/// a compensation, a workflow cancel, a memory promotion or a claim append is
/// never refused for them, issue #257), and where either of the run's time
/// limits is reached for a call a turn committed: its elapsed deadline has
/// passed, or its active time has reached its limit. Both are refused under
/// one code, `run-redispatch-past-deadline` (issues #253 and #257), and the
/// exhaustion it carries names the limit.
///
/// `ConfirmedExecuted` is refused `OutcomeMismatch` (`effect-outcome-mismatch`)
/// unless its outcome settles the parked effect: the effect's own success
/// variant, naming its own call, cell or generation, `Failed`, or
/// `Exhausted`. Another outcome, such as a model turn or a goal evaluation,
/// would move the run's phase or fill its goal-evaluation cell, so it is
/// refused before anything changes, on a live run and an ended one alike.
/// A confirmation that establishes nothing (`Indeterminate`, `Cancelled`, or
/// the exhaustion that parked a handoff send) keeps `effect-policy-invalid`.
/// So does one carrying an evaluation record over
/// [`crate::evaluation::AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES`], refused as
/// an outcome failing validation is (issue #259).
///
/// An ended run answers only an outside-the-turn effect it holds (a memory
/// promotion or a claim append, whenever it parked); every other target is
/// refused `Terminal`. A held one then meets the refusals a live run gives
/// (stale generation, stale result, a foreign outcome). On an ended run
/// `ConfirmedNotExecuted` is a person's assertion that the attempt never ran,
/// so it takes the live arm and re-sends under a new generation rather than
/// settling `Cancelled`; the run's status, terminal reason and terminal stamp
/// never move, and the window for new memory commands is not read.
fn apply_indeterminate_resolution(
    state: &mut AgentRunState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
    resolution: AgentEffectResolution,
    policy: &AgentSchemaPolicy,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    resolution.validate()?;
    // Refused where validation refuses, but checked here rather than in it,
    // because the budget never applies on decode (issue #259).
    if let AgentEffectResolution::ConfirmedExecuted { outcome } = &resolution {
        if let AgentRunEffectOutcome::Evaluation { record } = outcome.as_ref() {
            record
                .check_byte_budget()
                .map_err(|error| AgentEffectError::InvalidPolicy {
                    message: error.to_string(),
                })?;
        }
    }
    let scope = state.scope.clone();

    let run = state.run_mut()?;
    let ended = run.status.is_terminal();
    if ended && !run.holds_outside_the_turn_effect(effect_id) {
        return Err(AgentRunError::Terminal { status: run.status });
    }
    // An ended run always carries a terminal reason, but it is not winding
    // down: it re-sends a generation its person says never ran (issue #120).
    let winding_down = run.terminal_reason.is_some() && !ended;
    // Read before the effect is borrowed (issue #106).
    let handoff_standing = handoff_send(&run.loop_state, effect_id);

    let Some(effect) = run.loop_state.effect_mut(effect_id) else {
        return Err(AgentRunError::UnknownEffect {
            effect_id: effect_id.clone(),
        });
    };
    if effect.generation != generation {
        return Err(AgentRunError::StaleEffectGeneration {
            effect_id: effect_id.clone(),
            held: effect.generation,
            received: generation,
        });
    }
    if effect.status != AgentRunEffectStatus::Indeterminate {
        // Only an ambiguous generation takes a reconciliation decision; a
        // duplicate decision finds the effect already resolved and is refused,
        // so it cannot resume the run twice (scenario 11's effect-layer edge).
        return Err(AgentRunError::StaleEffectResult {
            effect_id: effect_id.clone(),
            status: effect.status,
        });
    }
    // An exhausted outcome is what parked a handoff send: the probe could not
    // establish the transfer. Confirming it establishes nothing, and applying
    // it would re-park the generation with its checkpoint already dropped, so
    // it is refused, as a confirmation of an indeterminate outcome is
    // (issue #106).
    let confirms_exhaustion = matches!(
        &resolution,
        AgentEffectResolution::ConfirmedExecuted { outcome }
            if matches!(outcome.as_ref(), AgentRunEffectOutcome::Exhausted { .. })
    );
    if confirms_exhaustion && handoff_standing != HandoffSend::NotHeld {
        return Err(AgentEffectError::InvalidPolicy {
            message: "an exhausted outcome is what parked this handoff send; a reconciliation \
                      decision must establish what happened to the transfer"
                .to_string(),
        }
        .into());
    }
    // A confirmation must settle the parked effect itself: its own success
    // outcome, naming its own call, cell or generation, a definitive failure,
    // or a spent retry budget. Any other outcome would be applied to the loop
    // as if the effect had produced it, moving the run's phase, owing its
    // task an exchange, or settling another cell, so it is refused
    // `effect-outcome-mismatch` before anything changes, on every run. On an
    // ended run, whose parked effect is a promotion or a claim append, it
    // admits exactly what the ended-run rule of issue #120 admitted: the
    // effect's own receipt, a failure, or an exhaustion (issue #125).
    if let AgentEffectResolution::ConfirmedExecuted { outcome } = &resolution {
        effect.check_outcome(outcome, AgentEffectOutcomeSource::Confirmation)?;
    }

    match resolution {
        AgentEffectResolution::ConfirmedExecuted { outcome } => {
            outcome.check_schema(policy)?;
            apply_effect_outcome(state, effect_id, &outcome, now)?;
        }
        AgentEffectResolution::ConfirmedNotExecuted => {
            if winding_down {
                // Proven never executed, and the run wants nothing further:
                // the fence holds and the generation settles as cancelled. A
                // reconciled delegation send settles its cell in the same
                // compare-and-set — proven never executed means the child was
                // never created, and recovery after the wind-down uses a new
                // delegation, never this one. A reconciled handoff or
                // workflow start settles its cell the same way — the
                // transfer was never recorded, the child run never reached —
                // because a cell left `Pending` here has no exchange left
                // that could ever settle it, and `awaits_children` would
                // hold the wind-down open forever.
                effect.status = AgentRunEffectStatus::Cancelled;
                let cancelled_kind = effect.kind();
                if cancelled_kind == AgentRunEffectKind::A2aSendCall {
                    let run = state.run_mut()?;
                    let held = run.loop_state.delegations().iter().find_map(|(id, cell)| {
                        (cell.record.effect == *effect_id).then(|| id.clone())
                    });
                    if let Some(delegation_id) = held {
                        if let Some(cell) = run.loop_state.delegation_mut(&delegation_id) {
                            cell.settle_failed("run-winding-down", now);
                        }
                    }
                    let handoff_held = run
                        .loop_state
                        .handoff()
                        .is_some_and(|cell| cell.record.effect == *effect_id);
                    if handoff_held {
                        if let Some(cell) = run.loop_state.handoff_mut() {
                            cell.settle_failed("run-winding-down", now);
                        }
                    }
                }
                if cancelled_kind == AgentRunEffectKind::WorkflowStartCall {
                    let run = state.run_mut()?;
                    let held =
                        run.loop_state
                            .workflow_invocations()
                            .iter()
                            .find_map(|(id, cell)| {
                                (cell.record.effect == *effect_id).then(|| id.clone())
                            });
                    if let Some(invocation_id) = held {
                        if let Some(cell) = run.loop_state.workflow_invocation_mut(&invocation_id) {
                            cell.settle_failed("run-winding-down", now);
                        }
                    }
                }
                state.updated_at = now;
            } else {
                // A new invocation is authorized, and it is a new generation:
                // a fresh dispatchable intent under the same identity
                // ([specification 11.3]). The ambiguous original is never
                // mutated back into a routine retry.
                //
                // The new generation's attempt bound is reserved before it
                // becomes dispatchable, exactly as the original turn's was: the
                // ambiguous generation's settle released its reservation and
                // consumed only the attempts it made, so re-invocation is new
                // spend ([specification 9.7]). A call that counts against the
                // run's attempts must still be affordable. A run that cannot
                // afford it keeps the effect parked `Indeterminate` and
                // refuses the resolution — the operator's remaining decision
                // is to cancel the run, whose wind-down settles the generation
                // without invocation. A call of the four kinds that are not
                // the agent's own work is never refused for them (issue
                // #257): it reserves its attempts without the check.
                //
                // A call a turn committed is also held to the run's time
                // limits, as its first send was (issues #253, #257): no turn
                // commits a call past either. They are checked before the
                // attempts, as a turn's charge checks them. A run parked here
                // has its active clock stopped, so the active time read is
                // the time its last write counted.
                let max_attempts = effect.max_attempts;
                let kind = effect.kind();
                {
                    let run = state.run_mut()?;
                    if kind.committed_by_a_turn() {
                        if let Err(exhaustion) = run.loop_state.budget().check_time(now) {
                            return Err(AgentRunError::RedispatchPastDeadline { exhaustion });
                        }
                    }
                    if kind.counts_against_attempts() {
                        if let Err(exhaustion) = run.loop_state.reserve_attempts(max_attempts) {
                            return Err(AgentRunError::RedispatchUnaffordable { exhaustion });
                        }
                    } else {
                        run.loop_state.budget_mut().hold_attempts(max_attempts);
                    }
                }
                let run = state.run_mut()?;
                let Some(effect) = run.loop_state.effect_mut(effect_id) else {
                    return Err(AgentRunError::UnknownEffect {
                        effect_id: effect_id.clone(),
                    });
                };
                effect.begin_next_generation(&scope, now)?;
                let generation = effect.generation;
                // A grant binds its own generation exactly, and every reader
                // matches the current one, so the earlier generations' grants
                // authorize nothing again and are dropped here.
                run.loop_state.drop_superseded_grants(effect_id, generation);
                let effect = run.loop_state.effect_mut(effect_id).ok_or_else(|| {
                    AgentRunError::UnknownEffect {
                        effect_id: effect_id.clone(),
                    }
                })?;
                // A gated effect re-parks: the grant that authorized the
                // ambiguous generation binds that generation exactly
                // ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)),
                // so without a fresh checkpoint the new generation would sit
                // undispatchable with no wait left to resolve.
                if let Some(kind) = effect.gate_kind() {
                    open_effect_checkpoint(state, policies, effect_id, kind, now)?;
                }
                let run = state.run_mut()?;
                // The terminal status never moves: an ended run's re-sent
                // generation rides the outbox without a wait status. A live
                // run takes the status of what it rests on. For a call whose
                // outcome moves the run that is the dispatch wait, as the
                // new generation is out. A memory promotion, a claim append,
                // a goal evaluation or a workflow cancel is not what a run
                // rests on, so re-sending one leaves the run resting where
                // it was, and not on a dispatch wait it was never in
                // (issue #130).
                if !run.status.is_terminal() {
                    run.status = live_status(&run.loop_state);
                }
                state.updated_at = now;
            }
        }
    }

    Ok(())
}

/// Cancels in place every call the run committed and never sent, but for the
/// four kinds the fence exempts, and closes the gates that leaves with
/// nothing to gate.
///
/// The fence is [`AgentLoopState::fence_unsent_effects`]. A call it cancels
/// may have been waiting behind an approval or an authorization, and that
/// gate is closed in the same transition, as a cancel closes one, and
/// recorded as closed ([`AgentLoopState::close_stranded_gates`]). Left
/// waiting, it would outlive the call: through the wind-down, where a grant
/// would be stored for a cancelled call and a denial or an expiry would
/// rewrite the cancelled call as failed, and past the run's end, where a
/// decision is refused, the timer sweep skips it and a cancel is refused
/// (issue #133).
///
/// `ended` is whether the run is ending in this transition. An ended run
/// answers only a checkpoint bound to a memory promotion or a claim append,
/// so every other waiting approval or authorization is closed then, whatever
/// its effect's status.
///
/// What is closed is asked of the record and not of the fence, so a gate an
/// older binary's fence left waiting is closed by the next wind-down
/// transition, or by the run's end, as well as by the settle pass's repair.
fn fence_unsent(run: &mut AgentRun, scope: &AgentRunScope, ended: bool, now: AgentTimestampMillis) {
    run.loop_state.fence_unsent_effects(now);
    let closed = run.loop_state.close_stranded_gates(ended, now);
    record_cancelled_checkpoints(run, scope, &closed, now);
}

/// Queues the `resolve-checkpoint` decision of each checkpoint in `closed`,
/// which the run's own policy just cancelled, in the order given.
fn record_cancelled_checkpoints(
    run: &mut AgentRun,
    scope: &AgentRunScope,
    closed: &[HumanCheckpointId],
    now: AgentTimestampMillis,
) {
    for checkpoint_id in closed {
        let Some(draft) = run
            .loop_state
            .open_checkpoints()
            .iter()
            .find(|checkpoint| &checkpoint.checkpoint_id == checkpoint_id)
            .map(|checkpoint| {
                checkpoint_close_draft(
                    &run.loop_state,
                    checkpoint,
                    AgentDecisionSource::DeterministicPolicy,
                    AgentDecisionOutcome::Cancelled,
                )
            })
        else {
            continue;
        };
        run.loop_state.queue_decision(scope, draft, now);
    }
}

/// Closes what a binary before issue #133 left waiting on a run that is
/// winding down or has ended: the repair of [`AgentRun::needs_gate_close`].
///
/// On a run that is winding down it is the fence a wind-down now runs: the
/// gate is closed and the close recorded, before the run's end.
///
/// On a run that has ended it corrects the record and nothing else. It
/// cancels a call the run committed and never sent, which the older binary's
/// end left `Pending` for good, and closes the gate. It records no decision:
/// the run's end event already closed that gate for a reader of the stream,
/// which is what the stream meant before this change, and a repair adds
/// nothing after an end. And it does not move `updated_at`, which means the
/// last accepted transition and is the clock a terminal-stamp backfill reads
/// for a record with no stamp ([`AgentRunState::backfill_terminal_at`]); a
/// recorded decision would move it too, when its flush cleared the outbox.
/// The terminal status, reason and stamp do not move either.
fn close_what_nothing_can_answer(
    state: &mut AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    if run.status.is_terminal() {
        run.loop_state.fence_unsent_effects(now);
        let _closed = run.loop_state.close_stranded_gates(true, now);
        return Ok(());
    }
    fence_unsent(run, &scope, false, now);
    settle_run_disposition(state, now)
}

/// Requests cancellation.
///
/// Acceptance fences new dispatch *in the same compare-and-set*
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)): no further
/// loop transition commits an effect, and every committed effect that provably
/// never reached the sink — `Pending`, which the flush ordering guarantees was
/// never handed over — is cancelled in place. What already reached the dispatch
/// layer is not abandoned: it settles truthfully or, if its outcome turns out
/// to be unknowable, parks the run in reconciliation. A run with such work, or
/// a result proposal the task may already have decided, stays nonterminal
/// until everything settles.
///
/// The cancel closes every waiting approval and authorization, and in the
/// same transition it settles `Cancelled` every effect outside the turn (a
/// memory promotion or a claim append) that is `Pending`, gated, and holds no
/// grant for its generation (issue #126). The wind-down fence exempts both
/// kinds, so without this such an effect would wait `Pending` behind a gate
/// the cancel just closed, and hold the run `Cancelling` with nothing able to
/// move it. It settles through [`apply_effect_outcome`], which releases its
/// attempt reservation; it never dispatched, so it consumes no attempt. The
/// rule reads the effect, not the checkpoint, so it also settles a record
/// written before the command opened the gate, which holds such an effect
/// with no gate at all. A granted effect is left alone: it is dispatchable,
/// and rides the outbox as any exempt effect does on a winding-down run.
///
/// This keeps the invariant every path that closes such a gate holds: **a
/// gated effect outside the turn that is `Pending` and ungranted always has a
/// waiting gate.** A denial or expiry fails the effect, and a cancel cancels
/// it.
fn cancel(
    state: &mut AgentRunState,
    reason: String,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    if run.status.is_terminal() {
        return Err(AgentRunError::Terminal { status: run.status });
    }

    // A run already failing keeps that failure as its reason below, so this
    // flag is what says it was stopped: its task must not answer a person's
    // cancel with a new run (issue #254).
    run.loop_state.clear_repeatable();

    // The fence alone, and not `fence_unsent`: a cancel closes every waiting
    // approval and authorization just below, the gate of a call the fence
    // cancels among them, and records them in the order the run holds them.
    run.loop_state.fence_unsent_effects(now);
    // Each checkpoint the wind-down closes is recorded as closed, before the
    // settle below may end the run; one a repeated cancellation finds already
    // closed is not among them, so it is recorded once.
    let closed = run.loop_state.cancel_open_checkpoints(now);
    record_cancelled_checkpoints(run, &scope, &closed, now);
    // An ungranted gated effect outside the turn settles with its gate, which
    // closed above if it had one: nothing can grant it now (issue #126).
    let ungranted: Vec<AgentEffectId> = run
        .loop_state
        .effects()
        .iter()
        .filter(|effect| {
            effect.kind().outside_the_turn()
                && effect.is_pending()
                && effect.gate_kind().is_some()
                && run.loop_state.grant_for(effect).is_none()
        })
        .map(|effect| effect.effect_id.clone())
        .collect();
    for effect_id in &ungranted {
        apply_effect_outcome(
            state,
            effect_id,
            &AgentRunEffectOutcome::Cancelled {
                reason: "run-cancelled".to_string(),
            },
            now,
        )?;
    }
    let run = state.run_mut()?;
    if run.terminal_reason.is_none() {
        run.terminal_reason = Some(AgentRunTerminalReason::CancellationRequested {
            reason: bounded_detail(reason),
        });
    }
    run.status = AgentRunStatus::Cancelling;
    settle_run_disposition(state, now)
}

/// The principal a run records as the opener of a checkpoint it raises on its
/// own behalf: the agent, never a resolved credential.
fn agent_principal(scope: &AgentRunScope) -> PrincipalRef {
    PrincipalRef {
        principal_type: "agent".to_string(),
        principal_id: scope.agent().as_str().to_string(),
        display_name: None,
    }
}

/// Opens a checkpoint of `kind` bound to the exact effect intent, carrying the
/// run's identity and pinned revisions, and records it on the loop state.
fn open_effect_checkpoint(
    state: &mut AgentRunState,
    policies: &AgentEffectPolicies,
    effect_id: &AgentEffectId,
    kind: AgentCheckpointKind,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    let Some(effect) = run
        .loop_state
        .effects()
        .iter()
        .find(|effect| &effect.effect_id == effect_id)
        .cloned()
    else {
        return Err(AgentRunError::UnknownEffect {
            effect_id: effect_id.clone(),
        });
    };
    let checkpoint = effect_checkpoint(run, &scope, policies.checkpoint_sla(), &effect, kind, now)?;
    // Only a checkpoint this call newly holds is a decision: re-entering with
    // the id already held changes nothing and so records nothing.
    let newly_recorded = run.loop_state.record_checkpoint(checkpoint.clone())?;
    if newly_recorded {
        let decision = match kind {
            AgentCheckpointKind::Approval => AgentDecisionKind::RequestApproval,
            AgentCheckpointKind::SecurityAuthorization => AgentDecisionKind::RequestAuthorization,
            AgentCheckpointKind::IndeterminateEffectReconciliation => {
                AgentDecisionKind::RequestReconciliation
            }
        };
        let mut draft = checkpoint_draft(
            &run.loop_state,
            &checkpoint,
            decision,
            AgentDecisionSource::DeterministicPolicy,
            "ck-open",
        );
        if kind == AgentCheckpointKind::IndeterminateEffectReconciliation {
            draft = draft
                .with_reason_code(effect.last_error_code.as_deref().unwrap_or("indeterminate"));
        }
        run.loop_state.queue_decision(&scope, draft, now);
    }
    Ok(())
}

/// The checkpoint of `kind` the run opens for `effect` at `now`, with the
/// deadlines `sla` gives: what [`open_effect_checkpoint`] records, and what
/// [`AgentRun::growth_of`] builds a write's widest checkpoints with, so the
/// two cannot drift apart.
fn effect_checkpoint(
    run: &AgentRun,
    scope: &AgentRunScope,
    sla: &crate::checkpoints::AgentCheckpointSla,
    effect: &AgentRunEffect,
    kind: AgentCheckpointKind,
    now: AgentTimestampMillis,
) -> AgentRunResult<AgentCheckpoint> {
    let checkpoint_id = AgentCheckpoint::id_for_effect(&effect.effect_id, effect.generation, kind);
    let verb = match kind {
        AgentCheckpointKind::Approval => "Approve",
        AgentCheckpointKind::SecurityAuthorization => "Authorize",
        AgentCheckpointKind::IndeterminateEffectReconciliation => "Reconcile indeterminate",
    };
    let summary = match effect.request.tool_call() {
        Some(call) => format!("{verb} tool call {} on turn {}", call.tool, effect.turn),
        None => format!("{verb} effect on turn {}", effect.turn),
    };
    let task = run.loop_state.task().clone();
    let goal = run.loop_state.goal().cloned();
    let settings_revision = run.loop_state.agent_settings_revision();
    let definition_revision = run.loop_state.agent_definition_revision();
    // The record carries the parked span's *own* identity, derived from the
    // gated effect's context and the checkpoint id, so the resolution that
    // arrives later — from any node, after any passivation — can link back to
    // the span that parked ([specification 17.11]). A run without a trace
    // stores what it has, as before.
    let telemetry = AgentCheckpoint::parked_span_identity(&effect.telemetry, &checkpoint_id)
        .map_or_else(
            || run.loop_state.telemetry().clone(),
            |parked| parked.to_telemetry_context(),
        );
    let mut checkpoint = AgentCheckpoint::open(
        checkpoint_id,
        kind,
        scope.clone(),
        effect,
        summary,
        agent_principal(scope),
        now,
    )?;
    // An ended run refuses `Compensate`, so a reconciliation checkpoint it
    // opens must not offer it.
    if run.status.is_terminal() {
        crate::checkpoints::drop_decisions_an_ended_run_refuses(
            kind,
            &mut checkpoint.allowed_decisions,
        );
    }
    let mut checkpoint = checkpoint
        .with_task(task)
        .with_revisions(settings_revision, definition_revision)
        .with_telemetry(telemetry);
    if let Some(goal) = goal {
        checkpoint = checkpoint.with_goal(goal);
    }
    // The deployment-configured SLA becomes durable deadlines on the record, so
    // a durable timer can escalate or expire the wait without any live task
    // ([specification 12.6](../../../docs/plans/rakka-agent/spec.md)). A
    // reconciliation checkpoint never hard-expires: expiry fails the gated
    // effect, and fabricating a definitive failure for an effect whose outcome
    // is unknown is exactly the guess reconciliation exists to prevent — it
    // escalates on the SLA deadline and then waits for the explicit decision.
    if sla.is_set() {
        let (due_at, expires_at) = sla.deadlines(now);
        let expires_at = match kind {
            AgentCheckpointKind::IndeterminateEffectReconciliation => None,
            _ => expires_at,
        };
        checkpoint = checkpoint.with_deadlines(due_at, expires_at, sla.escalation_target.clone());
    }
    Ok(checkpoint)
}

/// Builds the draft every checkpoint decision shares: the checkpoint's own
/// references, the bound effect and its safety class, and a slot naming the
/// role, checkpoint tag, and the bound effect's turn, slot and generation.
///
/// The turn and slot come from the effect the loop still holds; when it is not
/// held the slot is empty, which the commit counts as a drop rather than
/// recording a guessed identity.
fn checkpoint_draft(
    loop_state: &AgentLoopState,
    checkpoint: &AgentCheckpoint,
    kind: AgentDecisionKind,
    source: AgentDecisionSource,
    role: &str,
) -> AgentDecisionDraft {
    let binding = &checkpoint.bound_effect;
    let tag = match checkpoint.kind {
        AgentCheckpointKind::Approval => "approval",
        AgentCheckpointKind::SecurityAuthorization => "authz",
        AgentCheckpointKind::IndeterminateEffectReconciliation => "reconcile",
    };
    let slot = loop_state
        .effects()
        .iter()
        .find(|effect| effect.effect_id == binding.effect_id)
        .map(|effect| {
            format!(
                "{role}-{tag}-t{}-s{}-g{}",
                effect.turn,
                effect.slot,
                binding.generation.get()
            )
        })
        .unwrap_or_default();
    AgentDecisionDraft::new(kind, source, slot)
        .with_checkpoint(AgentDecisionCheckpoint::of(checkpoint))
        .with_effect(AgentCheckpointBoundEffectView::of_binding(binding))
        .with_safety_class(binding.safety_class)
}

/// The `resolve-checkpoint` draft for an approval-family checkpoint closed
/// with `outcome`, whose label is also its reason code.
fn checkpoint_close_draft(
    loop_state: &AgentLoopState,
    checkpoint: &AgentCheckpoint,
    source: AgentDecisionSource,
    outcome: AgentDecisionOutcome,
) -> AgentDecisionDraft {
    checkpoint_draft(
        loop_state,
        checkpoint,
        AgentDecisionKind::ResolveCheckpoint,
        source,
        "ck-close",
    )
    .with_outcome(outcome)
    .with_reason_code(outcome.as_label())
}

/// Builds the `reconcile` draft for a reconciliation decision applied to one
/// effect generation: by a person, through a checkpoint decision or the
/// effect-layer command, or by deterministic policy, when the task's durable
/// answer settles a parked handoff send.
///
/// The slot names the effect's turn and slot and the reconciled generation,
/// which a reconciliation settles at most once. The effect view comes from the
/// checkpoint's binding when one was bound, else from the effect the loop
/// holds; an effect the loop does not hold leaves the slot empty, which the
/// commit counts as a drop rather than recording a guessed identity.
fn reconcile_draft(
    loop_state: &AgentLoopState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
    checkpoint: Option<&AgentCheckpoint>,
    source: AgentDecisionSource,
    outcome: AgentDecisionOutcome,
) -> AgentDecisionDraft {
    let held = loop_state
        .effects()
        .iter()
        .find(|effect| effect.effect_id == *effect_id);
    let slot = held
        .map(|effect| {
            format!(
                "reconcile-t{}-s{}-g{}",
                effect.turn,
                effect.slot,
                generation.get()
            )
        })
        .unwrap_or_default();
    let mut draft = AgentDecisionDraft::new(AgentDecisionKind::Reconcile, source, slot)
        .with_outcome(outcome)
        .with_reason_code(outcome.as_label());
    let view = match checkpoint {
        Some(checkpoint) => {
            draft = draft.with_checkpoint(AgentDecisionCheckpoint::of(checkpoint));
            Some(AgentCheckpointBoundEffectView::of_binding(
                &checkpoint.bound_effect,
            ))
        }
        None => held.map(AgentCheckpointBoundEffectView::of_effect),
    };
    if let Some(view) = view {
        draft = draft.with_safety_class(view.safety_class).with_effect(view);
    }
    draft
}

/// The decision outcome an effect resolution records.
const fn resolution_outcome(resolution: &AgentEffectResolution) -> AgentDecisionOutcome {
    match resolution {
        AgentEffectResolution::ConfirmedExecuted { .. } => AgentDecisionOutcome::ConfirmedExecuted,
        AgentEffectResolution::ConfirmedNotExecuted => AgentDecisionOutcome::ConfirmedNotExecuted,
    }
}

/// The decision a submitted checkpoint decision records, by what resolving the
/// checkpoint yielded; `checkpoint` is the record as the decision found it.
///
/// A grant or denial closes the checkpoint; a confirming, compensating or
/// abandoning decision is a reconciliation applied to the bound generation;
/// an escalation is recorded only when it moved the checkpoint from `Open`,
/// because a second Escalate changes nothing visible.
fn checkpoint_decision_draft(
    loop_state: &AgentLoopState,
    checkpoint: &AgentCheckpoint,
    outcome: &AgentCheckpointOutcome,
) -> Option<AgentDecisionDraft> {
    let binding = &checkpoint.bound_effect;
    let reconciled = |outcome| {
        reconcile_draft(
            loop_state,
            &binding.effect_id,
            binding.generation,
            Some(checkpoint),
            AgentDecisionSource::Human,
            outcome,
        )
    };
    let closed = |outcome| {
        checkpoint_close_draft(loop_state, checkpoint, AgentDecisionSource::Human, outcome)
    };
    match outcome {
        AgentCheckpointOutcome::Granted(_) => Some(closed(AgentDecisionOutcome::Granted)),
        AgentCheckpointOutcome::Denied { .. } => Some(closed(AgentDecisionOutcome::Denied)),
        AgentCheckpointOutcome::EffectResolution(resolution) => {
            Some(reconciled(resolution_outcome(resolution)))
        }
        AgentCheckpointOutcome::Compensate { .. } => {
            Some(reconciled(AgentDecisionOutcome::Compensate))
        }
        AgentCheckpointOutcome::Abandoned => Some(reconciled(AgentDecisionOutcome::Abandon)),
        AgentCheckpointOutcome::Escalated => (checkpoint.status == AgentCheckpointStatus::Open)
            .then(|| {
                checkpoint_draft(
                    loop_state,
                    checkpoint,
                    AgentDecisionKind::EscalateCheckpoint,
                    AgentDecisionSource::Human,
                    "ck-escalate",
                )
                .with_reason_code("escalated")
            }),
        // `Expired` and `Cancelled` are never yielded by a submitted decision.
        _ => None,
    }
}

/// Applies a decision to a checkpoint the run is waiting on
/// ([specification 12](../../../docs/plans/rakka-agent/spec.md)).
///
/// An `Approve`/`Grant` stores the digest-bound grant and resumes the run so the
/// gated effect dispatches under it; a `Deny` fails the gated effect's
/// generation. A reconciliation decision resolves the ambiguous generation the
/// checkpoint is parked on: the confirming decisions flow through the shared
/// effect-resolution core, `Compensate` schedules the named compensation and
/// winds the run down behind it, `Escalate` keeps the wait, and
/// `AbandonAndFail` fails the parked generation. What that does to the run
/// is what that kind's failure always does: the model call's or a tool
/// call's winds the run down, a fan-out member's send or start becomes a
/// fan-in disposition, and a memory promotion's, a claim append's, a goal
/// evaluation's or a workflow cancel's fails the generation only, after
/// which a live run goes on from what it rests on. The decision is deduplicated
/// inside the checkpoint on its decision key, so a duplicate submission never
/// resumes the run twice (scenario 11). A decision for a checkpoint the run no
/// longer holds, or one that does not fit the checkpoint kind, is refused.
///
/// An ended run answers only a checkpoint bound to an effect outside the turn
/// (a memory promotion or claim append), whatever the checkpoint's kind, and
/// never a `Compensate`; every other decision is refused `Terminal`, before the
/// checkpoint is resolved. An accepted decision leaves the run's terminal
/// status, reason and stamp as they were.
///
/// An `Escalate` on a checkpoint bound to a memory promotion, a claim append
/// or a goal evaluation is checked for room once it is applied, as those
/// three commands are ([`AgentRun::check_room`]), and refused
/// `run-state-no-room` when it leaves none (issue #259, Amendment A7): the
/// write's growth bound does not reserve the key and decision it stores. No
/// other decision, and no escalation on any other checkpoint, is checked.
#[allow(clippy::too_many_arguments)]
fn resolve_checkpoint(
    state: &mut AgentRunState,
    checkpoint_id: &HumanCheckpointId,
    resolver: PrincipalRef,
    decision: AgentCheckpointDecision,
    decision_key: AgentOperationId,
    policy: &AgentSchemaPolicy,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    // First, so a refusal changes nothing, on a live run and an ended one alike.
    // A checkpoint keeps the decision keys it has seen, so the room a write
    // needs is counted with each at most this long.
    let key_bytes = decision_key.as_str().len();
    if key_bytes > AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES {
        return Err(AgentRunError::CheckpointOperationIdTooLong {
            bytes: key_bytes,
            maximum: AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES,
        });
    }
    {
        let run = state.run_mut()?;
        if run.status.is_terminal() {
            // An ended run answers only a checkpoint bound to an effect outside
            // the turn (a memory promotion or claim append), and never a
            // compensation, which would be new work. Both are decided before
            // the checkpoint is resolved, so a refusal changes nothing.
            let answerable = run
                .loop_state
                .open_checkpoints()
                .iter()
                .find(|checkpoint| &checkpoint.checkpoint_id == checkpoint_id)
                .is_some_and(|checkpoint| {
                    run.holds_outside_the_turn_effect(&checkpoint.bound_effect.effect_id)
                });
            let compensation = matches!(
                &decision,
                AgentCheckpointDecision::Reconciliation(
                    crate::checkpoints::AgentReconciliationDecision::Compensate { .. }
                )
            );
            if !answerable || compensation {
                return Err(AgentRunError::Terminal { status: run.status });
            }
        }
    }

    {
        // A gate that gates nothing takes no decision, whether or not the
        // settle pass has closed it yet: the answer is the one a decision
        // for a closed checkpoint gets, and nothing is written
        // ([`AgentRun::strands`], issue #133).
        let run = state.run_mut()?;
        let stranded = run
            .loop_state
            .open_checkpoints()
            .iter()
            .find(|checkpoint| &checkpoint.checkpoint_id == checkpoint_id)
            .is_some_and(|checkpoint| run.strands(checkpoint));
        if stranded {
            return Err(AgentRunError::Checkpoint(Box::new(
                AgentCheckpointError::AlreadyResolved {
                    status: AgentCheckpointStatus::Cancelled,
                },
            )));
        }
    }

    let (report, found) = {
        let run = state.run_mut()?;
        let Some(checkpoint) = run.loop_state.open_checkpoint_mut(checkpoint_id) else {
            return Err(AgentRunError::UnknownCheckpoint {
                checkpoint_id: checkpoint_id.clone(),
            });
        };
        // The record as the decision found it, taken before `resolve` moves
        // its status and before an arm below drops it: the decision event
        // names this checkpoint, and an escalation is recorded only when it
        // moved the checkpoint from `Open`.
        let found = checkpoint.clone();
        let report = checkpoint.resolve(decision_key, resolver, decision, now)?;
        (report, found)
    };
    let bound_effect_id = found.bound_effect.effect_id.clone();
    let bound_generation = found.bound_effect.generation;

    if report.deduplicated {
        // The decision was already applied and its consequences committed in
        // the transition that first carried it; a replay makes no second
        // transition (scenario 11), and records no second decision.
        state.updated_at = now;
        return settle_run_disposition(state, now);
    }

    // Recorded before the consequence below, so the event carries the phase
    // the decision was made in and precedes anything the consequence records,
    // the run's end included.
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    if let Some(draft) = checkpoint_decision_draft(&run.loop_state, &found, &report.outcome) {
        run.loop_state.queue_decision(&scope, draft, now);
    }

    match report.outcome {
        AgentCheckpointOutcome::Granted(grant) => {
            let run = state.run_mut()?;
            run.loop_state.record_grant(*grant);
            run.loop_state.drop_checkpoint(checkpoint_id);
            // Resume: the gated effect is still `Pending`, and the next dispatch
            // pass now finds its grant and hands it to the sink. Another gated
            // effect may still hold the run on its own wait. An ended run's
            // status never moves: its gated effect rides the outbox without a
            // wait status. Nor does a grant for an effect held outside the
            // turn (a memory promotion or a claim append) move a live run's:
            // that gate was never the run's wait, so whatever the run waited
            // on, it still waits on (issue #126).
            //
            // Only at a dispatch rest is there a dispatch wait to
            // recompute. A goal evaluation's command opens its gate at any
            // rest, and nothing an evaluation does afterwards writes a
            // status, so a review granted while the run rested on its
            // proposal or its children used to leave it reporting
            // `WaitingForEffect` there (issue #166).
            if !run.status.is_terminal()
                && at_a_dispatch_rest(&run.loop_state)
                && !run.holds_outside_the_turn_effect(&bound_effect_id)
            {
                run.status = checkpoint_wait_status(&run.loop_state);
            }
            state.updated_at = now;
        }
        AgentCheckpointOutcome::Denied { reason } => {
            state.run_mut()?.loop_state.drop_checkpoint(checkpoint_id);
            // A denied consequential effect fails its generation: the run winds
            // down under a truthful code, exactly as a failed effect would.
            let denial = AgentRunEffectOutcome::failed("checkpoint-denied".to_string(), reason);
            state.run_mut()?.loop_state.clear_repeatable();
            apply_effect_outcome(state, &bound_effect_id, &denial, now)?;
        }
        AgentCheckpointOutcome::EffectResolution(resolution) => {
            state.run_mut()?.loop_state.drop_checkpoint(checkpoint_id);
            apply_indeterminate_resolution(
                state,
                &bound_effect_id,
                bound_generation,
                *resolution,
                policy,
                policies,
                now,
            )?;
        }
        AgentCheckpointOutcome::Compensate { compensation } => {
            state.run_mut()?.loop_state.drop_checkpoint(checkpoint_id);
            schedule_compensation(
                state,
                &bound_effect_id,
                bound_generation,
                compensation,
                policies,
                now,
            )?;
        }
        AgentCheckpointOutcome::Abandoned => {
            state.run_mut()?.loop_state.drop_checkpoint(checkpoint_id);
            // A handoff send's transfer is abandoned with it. The cell settles
            // failed under the decision's code first, so the failure below takes
            // the shared wind-down rather than the survivable refusal path: the
            // decision's contract is that the run fails, and an unresolved cell
            // would hold the wind-down open on a notice that may never come
            // (issue #106).
            {
                let run = state.run_mut()?;
                if handoff_send(&run.loop_state, &bound_effect_id) == HandoffSend::Unresolved {
                    if let Some(cell) = run.loop_state.handoff_mut() {
                        cell.settle_failed("reconciliation-abandoned", now);
                    }
                }
            }
            // The operator abandoned the ambiguity: the generation fails under
            // a truthful code. For a call the run cannot go on without, the
            // run winds down, or finishes the wind-down a cancellation
            // already began, under that earlier reason (scenario 57). A
            // memory promotion's, a claim append's, a goal evaluation's or a
            // workflow cancel's failure is kept out of the wind-down, and a
            // live run goes on.
            let abandonment = AgentRunEffectOutcome::failed(
                "reconciliation-abandoned".to_string(),
                "the operator abandoned the ambiguous effect".to_string(),
            );
            state.run_mut()?.loop_state.clear_repeatable();
            apply_effect_outcome(state, &bound_effect_id, &abandonment, now)?;
        }
        AgentCheckpointOutcome::Escalated => {
            // The checkpoint stays open and the run stays parked; the escalation
            // target now owns the decision. Nothing else changes.
            //
            // A write's checkpoint keeps the escalation's key and decision,
            // which its growth bound does not reserve, so the record is
            // checked for room with them applied (issue #259, Amendment A7).
            // The check must follow `resolve`, which applied them; the
            // entity commits only a transition that succeeds, so a refusal
            // records nothing. A parked write holds a live run on its park,
            // so no turn frees room while it waits: the way forward is to
            // confirm, compensate or abandon, none of which is checked.
            let run = state.run_mut()?;
            let bound_to_a_write = run.loop_state.effects().iter().any(|effect| {
                effect.effect_id == bound_effect_id && counts_toward_room(effect.kind())
            });
            if bound_to_a_write {
                run.check_room()?;
            }
            state.updated_at = now;
        }
        other => {
            // `Expired` and `Cancelled` are produced by the timer sweep and the
            // run's own cancellation, never by a submitted decision; `resolve`
            // refuses a decision against a terminal checkpoint before this
            // point, so this is unreachable in practice.
            return Err(AgentRunError::Checkpoint(Box::new(
                AgentCheckpointError::InvalidDecision {
                    message: format!("unexpected checkpoint outcome {other:?}"),
                },
            )));
        }
    }

    settle_run_disposition(state, now)
}

/// Schedules the explicitly defined compensation an operator chose for an
/// ambiguous effect, and winds the run down behind it
/// ([specification 12.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// The ambiguous generation settles as
/// [`AgentRunEffectStatus::Compensated`]: its outcome was never established —
/// what closes it is the decision that the scheduled compensation, not further
/// evidence, settles the ambiguity. The compensation itself is a new durable
/// effect: committed after the wind-down fence so the fence cannot cancel it,
/// dispatched through the same sink, and blocking terminal settlement until
/// its own outcome arrives.
fn schedule_compensation(
    state: &mut AgentRunState,
    effect_id: &AgentEffectId,
    generation: AgentEffectGeneration,
    compensation: AgentCompensationRef,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let request = AgentRunEffectRequest::Compensation {
        compensation: compensation.clone(),
        compensated: effect_id.clone(),
        compensated_generation: generation,
    };
    let spec = policies.spec_for(&request).clone();

    let run = state.run_mut()?;
    {
        let Some(effect) = run.loop_state.effect_mut(effect_id) else {
            return Err(AgentRunError::UnknownEffect {
                effect_id: effect_id.clone(),
            });
        };
        if effect.generation != generation {
            return Err(AgentRunError::StaleEffectGeneration {
                effect_id: effect_id.clone(),
                held: effect.generation,
                received: generation,
            });
        }
        if effect.status != AgentRunEffectStatus::Indeterminate {
            return Err(AgentRunError::StaleEffectResult {
                effect_id: effect_id.clone(),
                status: effect.status,
            });
        }
    }

    // Wind down first, then commit the compensation: the fence cancels only
    // what was pending before it, and the effect recorded after it is exactly
    // the one piece of new work the decision authorizes. The fence also
    // releases the attempts the calls it cancels had reserved (issue #132).
    fence_unsent(run, &scope, false, now);

    // The compensation reserves its attempts like any call
    // ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)), and
    // releases them when it resolves. It is not the agent's own work, so it
    // is never refused for the run's attempts (issue #257): a person asked
    // for it, and only its own `max_attempts` bounds it.
    run.loop_state.budget_mut().hold_attempts(spec.max_attempts);

    if let Some(effect) = run.loop_state.effect_mut(effect_id) {
        effect.status = AgentRunEffectStatus::Compensated;
        effect.last_error_code = Some(bounded_escaped(
            "compensated".to_string(),
            AGENT_RUN_DETAIL_MAX_LENGTH,
        ));
        effect.last_error_reason = None;
    }
    // A compensated handoff send's transfer settles failed in this same
    // compare-and-set. The decision closes the ambiguity, and an unresolved
    // cell would hold the wind-down open on a notice that may never come. A
    // notice that does come still corrects the cell, and `HandedOff` wins over
    // the compensating wind-down (issue #106).
    if handoff_send(&run.loop_state, effect_id) == HandoffSend::Unresolved {
        if let Some(cell) = run.loop_state.handoff_mut() {
            cell.settle_failed("compensated", now);
        }
    }

    if run.terminal_reason.is_none() {
        run.terminal_reason = Some(AgentRunTerminalReason::EffectCompensated {
            effect_id: effect_id.clone(),
            compensation,
        });
    }

    let turn = run.loop_state.turn();
    let slot = run.loop_state.next_effect_slot();
    let settings_revision = run.loop_state.agent_settings_revision();
    let effect = AgentRunEffect::new(&scope, turn, slot, request, &spec, settings_revision, now)?;
    run.loop_state.record_effect(effect)?;
    state.updated_at = now;
    Ok(())
}

/// The first slot at or after `slot` of `turn` under which this run has not
/// already resolved an effect's result.
///
/// The loop's slot counter keeps a turn's slots unique across
/// `clear_turn`. This floor covers a loop state persisted before the counter
/// existed and decoded with it at zero: its allocator counted only the
/// effects still held, so a turn whose effects had been dropped — a run
/// resting on its result proposal, or a run that has ended — re-derived the
/// identity of an effect the run had already resolved, and a promotion or
/// claim append committed under it would have been answered `Duplicate` from
/// the operation log forever. An effect resolved by a result leaves that
/// result's operation id in the log; skipping every slot the log knows makes
/// the allocation fresh. The log is bounded, so a pre-counter record whose
/// terminal turn's results have since been evicted by sixty-four later
/// operations is the one shape this cannot see; the counter closes it for
/// every record written from here on.
fn unresolved_effect_slot(state: &AgentRunState, turn: u64, slot: usize) -> AgentRunResult<usize> {
    let mut candidate = slot;
    loop {
        let resolved = crate::effect::effect_result_operation_id(
            &state.scope,
            turn,
            candidate,
            AgentEffectGeneration::FIRST,
        )?;
        if state.applied_operations().outcome(&resolved).is_none() {
            return Ok(candidate);
        }
        candidate = candidate.saturating_add(1);
    }
}

/// The door a memory promotion or claim append passes on a run that has
/// ended ([specification 13.3 and 13.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// A live run passes whatever its wind-down state: both effect kinds are
/// exempt from the wind-down fence, since each copies work the run has
/// already recorded rather than doing new work, so a promotion committed on
/// a `Cancelling` run dispatches and lands exactly as one committed after
/// `Cancelled`. A run that ended `Completed`, `Failed`, or `Cancelled` passes
/// for [`AgentEffectPolicies::post_terminal_memory_window_ms`] after its
/// terminal stamp, so a run that started and ended inside one application
/// sweep interval is still promoted and claimed; a zero window restores the
/// plain terminal refusal. `HandedOff` and `Superseded` are refused as
/// terminal whatever the window: the task's responsibility moved, and the
/// successor run promotes. A terminal record with no stamp — persisted before
/// the stamp existed and never repaired — is outside every window rather
/// than measured from `updated_at`, which every accepted post-terminal
/// command moves and would therefore be a sliding clock; retention takes the
/// same posture for such a record, and the backfill repair gives it a stamp.
fn check_post_terminal_memory_window(
    run: &AgentRun,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    if !run.status.is_terminal() {
        return Ok(());
    }
    let window_ms = policies.post_terminal_memory_window_ms();
    let windowed = matches!(
        run.status,
        AgentRunStatus::Completed | AgentRunStatus::Failed | AgentRunStatus::Cancelled
    );
    if window_ms == 0 || !windowed {
        return Err(AgentRunError::Terminal { status: run.status });
    }
    let closed = match run.terminal_at {
        Some(terminal_at) => now.as_millis().saturating_sub(terminal_at.as_millis()) > window_ms,
        None => true,
    };
    if closed {
        return Err(AgentRunError::MemoryWindowClosed {
            status: run.status,
            terminal_at: run.terminal_at,
            window_ms,
        });
    }
    Ok(())
}

/// Opens the gate the deployment's spec configured for the memory promotion
/// or claim append a command just recorded, in that command's own transition
/// (issue #126). The gate's kind is the recorded effect's
/// [`AgentRunEffect::gate_kind`]; an ungated effect opens nothing.
///
/// Such an effect is outside the turn: no later turn opens its gate, and the
/// gate is never the run's wait, so nothing here writes the status or the
/// phase. The same code runs on a live run and on one that has ended, where
/// [`open_effect_checkpoint`] drops the decisions an ended run refuses. A run
/// already holding the most gates still waiting for an answer it may (a
/// reconciliation checkpoint does not count) refuses the command with
/// `effect-pending-overflow`, and the whole transition is discarded with it.
/// The cap on effects refuses first, since every waiting gate's effect is
/// `Pending`; the gate count in `record_checkpoint` is a guard behind it.
fn open_commanded_gate(
    state: &mut AgentRunState,
    policies: &AgentEffectPolicies,
    effect_id: &AgentEffectId,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let gate = state.run().and_then(|run| {
        run.loop_state
            .effects()
            .iter()
            .find(|effect| &effect.effect_id == effect_id)
            .and_then(AgentRunEffect::gate_kind)
    });
    if let Some(kind) = gate {
        open_effect_checkpoint(state, policies, effect_id, kind, now)?;
    }
    Ok(())
}

/// Commits one memory-promotion effect from a deduplicated command
/// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// The transition is bounded and performs no I/O
/// ([specification 9.5](../../../docs/plans/rakka-agent/spec.md)): it
/// validates the selection against durable state, reserves the promotion's
/// attempt budget, and records the effect. The dispatcher-side executor does
/// the session reads and private-store upserts inside its bounded attempt.
/// The run's status and phase do not move — a promotion is not part of the
/// turn, and whatever wait the run held, it still holds; the settle pass
/// flushes owed session entries before dispatching effects, so the selection
/// is durably in the store before the executor reads it. A promotion the
/// deployment's spec gates opens its approval or authorization in this same
/// transition ([`open_commanded_gate`]), so it is never `Pending` without the
/// gate a person can answer.
///
/// A promotion is not new work but a copy of work already recorded, so the
/// wind-down does not fence it and a run that has ended still accepts it for
/// the post-terminal window ([`check_post_terminal_memory_window`]); the
/// effect is exempt from the wind-down fence and rides the ordinary outbox,
/// and its outcome lands on the terminal record without moving it. The
/// promotion reserves its attempts on the run's ledger as any call does, but
/// it is never refused for the run's attempts, on a live run or inside the
/// post-terminal window (issue #257); the task's escrow settlement, folded at
/// the terminal transition, is not re-taken for it.
///
/// Its last step trims the receipt list to its bounds and checks the record
/// for room ([`AgentRun::check_room`]), on a live run and an ended one alike:
/// a promotion that would leave no room for the growth the run's unfinished
/// writes can still bring is refused `run-state-no-room`, and its whole
/// transition is discarded (issue #259).
fn promote_memory(
    state: &mut AgentRunState,
    promotion: AgentMemoryPromotionRequest,
    session_wired: bool,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    check_post_terminal_memory_window(run, policies, now)?;
    if !run.status.is_terminal() && run.loop_state.handoff_fenced() {
        // New work on a live run is fenced by an unresolved handoff: the run's
        // responsibility is committed to move
        // ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)). A
        // terminal run's handoff cell is settled by construction.
        return Err(AgentRunError::HandoffPending { status: run.status });
    }
    if !session_wired {
        return Err(AgentRunError::SessionMemoryUnwired);
    }

    let selected = promotion.selected_entries();
    let Some(selected) = selected.filter(|count| {
        usize::try_from(*count).is_ok_and(|count| count <= AGENT_MEMORY_PROMOTION_MAX_ENTRIES)
    }) else {
        return Err(AgentRunError::MemorySelectionInvalid {
            from: promotion.from_sequence,
            to: promotion.to_sequence,
            maximum: AGENT_MEMORY_PROMOTION_MAX_ENTRIES,
        });
    };
    if promotion.to_sequence.get() > run.loop_state.session_sequence() {
        // The run may only promote sequences it has durably assigned: such an
        // entry is either in the store already or owed by the outbox the
        // settle pass flushes before any dispatch.
        return Err(AgentRunError::MemorySelectionOutOfRange {
            to: promotion.to_sequence,
            latest: run.loop_state.session_sequence(),
        });
    }
    if promotion.target.is_some() && selected != 1 {
        // A consolidation updates exactly one memory from exactly one source
        // entry, so the merged content stays bounded and deterministic.
        return Err(AgentRunError::MemoryConsolidationInvalid);
    }
    if promotion.roles.as_ref().is_some_and(Vec::is_empty) {
        // An empty role set can select nothing whatever the window holds, so
        // it is refused here rather than reserving attempts for an effect the
        // executor would only ever refuse ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)).
        return Err(AgentRunError::MemoryRolesEmpty);
    }

    let request = AgentRunEffectRequest::MemoryPromotion {
        promotion: Box::new(promotion),
    };
    let spec = policies.spec_for(&request).clone();
    // Reserved, never refused: a promotion is not the agent's own work, so the
    // run's attempts do not bound it (issue #257).
    run.loop_state.budget_mut().hold_attempts(spec.max_attempts);

    let turn = run.loop_state.turn();
    let slot = run.loop_state.next_effect_slot();
    let settings_revision = run.loop_state.agent_settings_revision();
    let slot = unresolved_effect_slot(state, turn, slot)?;
    let run = state.run_mut()?;
    let effect = AgentRunEffect::new(&scope, turn, slot, request, &spec, settings_revision, now)?;
    let effect_id = effect.effect_id.clone();
    run.loop_state.record_effect(effect)?;
    open_commanded_gate(state, policies, &effect_id, now)?;
    let run = state.run_mut()?;
    run.loop_state.trim_memory_promotions();
    run.check_room()?;
    state.updated_at = now;
    Ok(())
}

/// Commits one communal claim-append effect from a deduplicated command
/// ([specification 8.5 and 13.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// The transition is bounded and performs no I/O: it validates the statement,
/// checks the space against the run's delegated grant — `Some(set)` must name
/// it; `None` under a delegated chain fails closed, the deny-when-unknown
/// posture; `None` at a root defers to the definition envelope the authority
/// re-checks per attempt — stamps the provenance from durable state alone,
/// reserves the append's attempt budget, and records the effect. The
/// dispatcher-side executor performs the store append inside its bounded
/// attempt. An append the deployment's spec gates opens its approval or
/// authorization in this same transition ([`open_commanded_gate`]), and the
/// run's status and phase do not move.
///
/// Like a promotion, an append is a record *about* the run's work rather than
/// the work, so the wind-down does not fence it and a run that has ended
/// still accepts it for the post-terminal window
/// ([`check_post_terminal_memory_window`]). For the same reason its
/// reservation is never refused for the run's attempts, on a live run or
/// inside that window (issue #257).
///
/// Its last step trims the receipt list to its bounds and checks the record
/// for room ([`AgentRun::check_room`]), on a live run and an ended one alike:
/// an append that would leave no room for the growth the run's unfinished
/// writes can still bring is refused `run-state-no-room`, and its whole
/// transition is discarded (issue #259).
fn append_claim(
    state: &mut AgentRunState,
    append: crate::effect::AgentClaimAppendRequest,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let scope = state.scope.clone();
    let run = state.run_mut()?;
    check_post_terminal_memory_window(run, policies, now)?;
    if !run.status.is_terminal() && run.loop_state.handoff_fenced() {
        // New work on a live run is fenced by an unresolved handoff
        // ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
        return Err(AgentRunError::HandoffPending { status: run.status });
    }
    append
        .validate()
        .map_err(|error| AgentRunError::ClaimAppendInvalid {
            message: error.to_string(),
        })?;
    let envelope = run.loop_state.delegation_envelope();
    let granted = match envelope.and_then(|envelope| envelope.knowledge_spaces.as_ref()) {
        Some(granted) => granted.contains(&append.space),
        None => envelope.is_none_or(|envelope| envelope.lineage.is_empty()),
    };
    if !granted {
        return Err(AgentRunError::ClaimSpaceNotDelegated {
            space: append.space.clone(),
        });
    }
    // The provenance is stamped here and only here, from durable identity:
    // the command payload carries none, so a hostile initiator cannot assert
    // work in another scope's name.
    let provenance = crate::effect::AgentClaimAppendProvenance {
        agent: scope.agent().clone(),
        goal: run.loop_state.goal().cloned(),
        task: run.task().clone(),
        run: scope.run().clone(),
        delegation: envelope.and_then(|envelope| envelope.lineage.last().cloned()),
    };
    let request = AgentRunEffectRequest::ClaimAppend {
        append: Box::new(append),
        provenance: Box::new(provenance),
    };
    let spec = policies.spec_for(&request).clone();
    // Reserved, never refused: an append is not the agent's own work, so the
    // run's attempts do not bound it (issue #257).
    run.loop_state.budget_mut().hold_attempts(spec.max_attempts);

    let turn = run.loop_state.turn();
    let slot = run.loop_state.next_effect_slot();
    let settings_revision = run.loop_state.agent_settings_revision();
    let slot = unresolved_effect_slot(state, turn, slot)?;
    let run = state.run_mut()?;
    let effect = AgentRunEffect::new(&scope, turn, slot, request, &spec, settings_revision, now)?;
    let effect_id = effect.effect_id.clone();
    run.loop_state.record_effect(effect)?;
    open_commanded_gate(state, policies, &effect_id, now)?;
    let run = state.run_mut()?;
    run.loop_state.trim_memory_promotions();
    run.check_room()?;
    state.updated_at = now;
    Ok(())
}

/// Commits one goal-evaluation effect from a deduplicated command
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// The transition is bounded and performs no I/O: it fences, reserves the
/// evaluation's attempt budget, and records the read-only effect — the
/// promotion idiom. The run's status and phase do not move. An evaluation
/// whose spec gates it also opens its gate in this same compare-and-set, so
/// the effect stays `Pending` until an authorized decision exists; a human
/// review always does, because its grant is its verdict. The gate's kind is
/// the effect's [`AgentRunEffect::gate_kind`]: a security authorization when
/// the spec requires authorization, with or without a checkpoint, else an
/// approval (issue #126).
///
/// The fences, in order: a terminal or winding-down run evaluates nothing
/// (`run-goal-evaluation-fenced` — an evaluation is new work); the request's
/// evidence must fit its bound *with the dispatcher's own appends reserved*
/// (`run-goal-evaluation-invalid`), so a human review that would overflow the
/// record is refused here rather than after a human already approved it; the
/// run must be bound to exactly the goal under evaluation
/// (`run-goal-evaluation-unbound`);
/// a verification workflow is typed but refused until a slice bridges the
/// evaluation cell to the workflow-tool invocation path
/// (`run-goal-evaluation-workflow-deferred`); and one evaluation is open at a
/// time (`run-goal-evaluation-outstanding`) — the goal's decision door is
/// serial, so a second in-flight evaluation could only race the first.
///
/// Its last step, after the effect is recorded and any gate opened, trims the
/// receipt list to its bounds and checks the record for room
/// ([`AgentRun::check_room`]): an evaluation that would leave no room for the
/// growth it and the run's other unfinished writes can still bring is refused
/// `run-state-no-room`, and its whole transition is discarded (issue #259).
fn evaluate_goal(
    state: &mut AgentRunState,
    evaluation: crate::evaluation::AgentGoalEvaluationRequest,
    policies: &AgentEffectPolicies,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    use crate::evaluation::AgentGoalEvaluationMethod;

    let scope = state.scope.clone();
    let gate_owed = {
        let run = state.run_mut()?;
        if run.status.is_terminal() {
            return Err(AgentRunError::Terminal { status: run.status });
        }
        if run.terminal_reason.is_some() || run.status == AgentRunStatus::Cancelling {
            return Err(AgentRunError::GoalEvaluationFenced { status: run.status });
        }
        if run.loop_state.handoff_fenced() {
            // New work is equally fenced by an unresolved handoff
            // ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
            return Err(AgentRunError::HandoffPending { status: run.status });
        }
        evaluation
            .validate()
            .map_err(|error| AgentRunError::GoalEvaluationInvalid {
                message: error.to_string(),
            })?;
        if run.loop_state.goal() != Some(&evaluation.goal) {
            return Err(AgentRunError::GoalEvaluationUnbound {
                goal: evaluation.goal.clone(),
            });
        }
        if matches!(
            evaluation.method,
            AgentGoalEvaluationMethod::VerificationWorkflow { .. }
        ) {
            return Err(AgentRunError::GoalEvaluationWorkflowDeferred);
        }
        if run.loop_state.has_open_goal_evaluation() {
            return Err(AgentRunError::GoalEvaluationOutstanding);
        }

        let human_review = matches!(evaluation.method, AgentGoalEvaluationMethod::HumanReview);
        let request = AgentRunEffectRequest::Evaluation {
            evaluation: Box::new(evaluation),
        };
        let mut spec = policies.spec_for(&request).clone();
        if human_review {
            // The authorized decision is the verdict, so the effect must not
            // dispatch until one exists — whatever the deployment's spec says.
            spec.checkpoint_required = true;
        }
        if let Err(exhaustion) = run.loop_state.reserve_attempts(spec.max_attempts) {
            return Err(AgentRunError::GoalEvaluationUnaffordable { exhaustion });
        }

        let turn = run.loop_state.turn();
        let slot = run.loop_state.next_effect_slot();
        let settings_revision = run.loop_state.agent_settings_revision();
        let effect =
            AgentRunEffect::new(&scope, turn, slot, request, &spec, settings_revision, now)?;
        let effect_id = effect.effect_id.clone();
        let gate = effect.gate_kind();
        run.loop_state.record_effect(effect)?;
        run.loop_state.queue_decision(
            &scope,
            AgentDecisionDraft::new(
                AgentDecisionKind::Evaluate,
                AgentDecisionSource::DeterministicPolicy,
                format!("goal-evaluation-s{slot}"),
            ),
            now,
        );
        gate.map(|kind| (effect_id, kind))
    };
    if let Some((effect_id, kind)) = gate_owed {
        open_effect_checkpoint(state, policies, &effect_id, kind, now)?;
    }
    let run = state.run_mut()?;
    run.loop_state.trim_memory_promotions();
    run.check_room()?;
    state.updated_at = now;
    Ok(())
}

/// Fires the durable SLA and expiration timers on every open checkpoint
/// ([specification 12.6](../../../docs/plans/rakka-agent/spec.md)).
///
/// A checkpoint whose SLA deadline has passed escalates and stays open; one whose
/// expiration has passed is denied — the gated effect fails, and on a live run
/// that failure winds the run down as any failed effect of its kind would. An
/// ended run stays as it ended. A timeout never resolves the checkpoint
/// into a grant: sensitive work no one decided in time fails closed, it does
/// not auto-approve.
///
/// On an ended run the sweep acts only on a checkpoint bound to an effect held
/// outside the turn (a memory promotion or a claim append). A reconciliation
/// checkpoint never expires, so a timer only escalates it. A gated
/// promotion's or claim append's approval or authorization checkpoint still
/// expires on an ended run, as on a live one: the expiry fails only that
/// generation, and the run's status, terminal reason and terminal stamp do
/// not move. Every other checkpoint an ended run still holds is left as it
/// is, because expiring it would apply a failure to an effect of a run that
/// already ended. A run's end closes every other approval and authorization
/// (issue #133); what an ended run can still hold besides is a
/// reconciliation checkpoint parked on a call of another kind, which never
/// expires, and, on a record an older binary wrote, an approval or
/// authorization the settle pass has not closed yet. The sweep skips that
/// one too, on a run that is winding down as on one that has ended
/// ([`AgentRun::strands`]).
///
/// After the sweep it fires the run's time limits (issue #257). A run past
/// either limit at `now` ([`AgentRunBudget::check_time`]: the elapsed limit
/// first, then active time) is ended
/// [`BudgetExhausted`](AgentRunTerminalReason::BudgetExhausted) on that
/// limit, through `end_when_settled`, when a time limit can end it
/// ([`AgentRun::time_limit_acts`]): it has not ended, is not winding down,
/// is not resting on its result proposal and is not awaiting the answer to
/// a handoff whose send has left the run (the task recorded the transfer,
/// or the send is out, in flight or of unknown outcome).
/// `end_when_settled` does not wait for a handoff's target, so a run ended
/// while it waits would keep a handoff the target could still accept on an
/// ended record; left to the answer, it ends `HandedOff` when the target
/// accepts, and resumes into its next turn's charge when the target
/// refuses. A handoff whose send has not left, waiting behind a gate or
/// for room, is ended like any unsent call: the send is cancelled where it
/// stands and the handoff settles `Failed`. The end is what any end
/// does: what the run never sent is cancelled and its gates closed, a call
/// still out is waited for, `Cancelling`, a call of unknown outcome holds
/// the run `WaitingForReconciliation` until a person answers, and the end
/// itself closes every approval and authorization the ended run could not
/// answer. A run waiting on its children or on a top-up is ended like any
/// other live run.
///
/// The fire reads the run's active clock and never counts it: the count
/// belongs to the write ([`AgentRunBudget::count_active`]). So a fire
/// before either limit adds nothing to the record for them, and is
/// answered `Unchanged` when nothing else is due. A fire that finds the
/// run's end decided, by a limit or by anything else, leaves it as it is.
fn fire_checkpoint_timers(
    state: &mut AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    // Collect the ids first: applying an expiration mutates the effect list and
    // the checkpoint set, so the sweep works from a stable snapshot of ids.
    // Which checkpoints it acts on is `timer_sweep_acts_on`, the predicate the
    // operational snapshot's `next_wake` reads too.
    let checkpoint_ids: Vec<HumanCheckpointId> = state
        .run()
        .map(|run| {
            run.loop_state
                .open_checkpoints()
                .iter()
                .filter(|checkpoint| run.timer_sweep_acts_on(checkpoint))
                .map(|checkpoint| checkpoint.checkpoint_id.clone())
                .collect()
        })
        .unwrap_or_default();

    let scope = state.scope.clone();
    for checkpoint_id in &checkpoint_ids {
        let (fired, checkpoint) = {
            let run = state.run_mut()?;
            let Some(checkpoint) = run.loop_state.open_checkpoint_mut(checkpoint_id) else {
                continue;
            };
            (checkpoint.on_timer(now), checkpoint.clone())
        };
        let bound_effect_id = &checkpoint.bound_effect.effect_id;
        let kind = checkpoint.kind;
        // What a timer did is recorded before its consequence, so an expiry
        // precedes the run's end it may cause. Each is recorded once: the
        // timer escalates only an `Open` checkpoint, and an expired one is
        // dropped here, so no later pass finds it again.
        match fired {
            AgentCheckpointTimerOutcome::Expired => {
                let run = state.run_mut()?;
                let draft = checkpoint_close_draft(
                    &run.loop_state,
                    &checkpoint,
                    AgentDecisionSource::DeterministicPolicy,
                    AgentDecisionOutcome::Expired,
                );
                run.loop_state.queue_decision(&scope, draft, now);
                run.loop_state.drop_checkpoint(checkpoint_id);
                let expiry = AgentRunEffectOutcome::failed(
                    "checkpoint-expired".to_string(),
                    format!("the {kind} checkpoint expired without a decision"),
                );
                state.run_mut()?.loop_state.clear_repeatable();
                apply_effect_outcome(state, bound_effect_id, &expiry, now)?;
            }
            AgentCheckpointTimerOutcome::Escalated => {
                let run = state.run_mut()?;
                let draft = checkpoint_draft(
                    &run.loop_state,
                    &checkpoint,
                    AgentDecisionKind::EscalateCheckpoint,
                    AgentDecisionSource::DeterministicPolicy,
                    "ck-escalate",
                )
                .with_reason_code("sla-due");
                run.loop_state.queue_decision(&scope, draft, now);
            }
            AgentCheckpointTimerOutcome::Pending => {}
        }
    }

    settle_run_disposition(state, now)?;

    // The time limits, read after the sweep: an expiry that wound the run
    // down keeps its own reason. The operational snapshot's `next_wake`
    // reads the same predicate, `time_limit_acts`.
    let crossed = state
        .run()
        .filter(|run| run.time_limit_acts())
        .and_then(|run| run.timed_budget().check_time(now).err());
    match crossed {
        Some(exhaustion) => end_when_settled(
            state,
            AgentRunTerminalReason::BudgetExhausted { exhaustion },
            now,
        ),
        None => Ok(()),
    }
}

/// Fires the parked fan-in wait's deadline: marks the still-unresolved
/// members timed out and resolves the group deterministically
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Idempotent and clock-fenced: a deadline not yet due, a group already
/// resolved, an open group, or no group at all transitions nothing, so early,
/// late, and duplicate deliveries all converge. A terminal run is left as
/// it is. A winding-down run records the resolution as evidence and resumes
/// nothing, and neither does a run parked on an unknown outcome, which goes
/// on from the resolved wait once its reconciliation is answered.
fn fire_fan_in_deadline(
    state: &mut AgentRunState,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let run = state.run_mut()?;
    if run.status.is_terminal() {
        return Ok(());
    }
    let Some(group) = run.loop_state.fan_in() else {
        return Ok(());
    };
    if !group.awaiting() {
        return Ok(());
    }
    let Some(deadline) = group.deadline else {
        return Ok(());
    };
    if now.as_millis() < deadline.as_millis() {
        return Ok(());
    }
    let stragglers = crate::fan_in::unresolved_members(
        group,
        run.loop_state.delegations(),
        run.loop_state.workflow_invocations(),
    );
    if let Some(group) = run.loop_state.fan_in_mut() {
        group.timed_out.extend(stragglers);
    }
    let resolved = try_resolve_fan_in(run, now);
    if resolved
        && run.loop_state.phase() == AgentLoopPhase::AwaitingChildren
        && run.status != AgentRunStatus::Cancelling
        && run.terminal_reason.is_none()
    {
        run.loop_state.set_phase(AgentLoopPhase::RecordingTurn);
        run.status = AgentRunStatus::Running;
    }
    state.updated_at = now;
    // The wait is resolved, and where the run stands is settled as it is
    // after a child's result resolves it. A run parked on an unknown outcome
    // stays parked: the `Running` above was written over the park, and the
    // run went on to its next model call with the outcome unanswered
    // (issue #186).
    settle_run_disposition(state, now)
}

/// Records one child workflow run's terminal outcome on the invocation cell
/// that owns it, runs the deterministic fan-in step, and — when the policy
/// resolves a parked wait — completes the awaiting turn
/// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md): workflow
/// completion returns a deduplicated result/evidence reference).
///
/// Every fence below is the run's own durable state, refused as a
/// non-committing error so a refused delivery is never journaled and a
/// corrected re-send applies. There is deliberately no early window: the
/// child's identity is derived on the record at commit, so a result arriving
/// before the start receipt authenticates against the record and records
/// first-writer-wins — the receipt later settles the effect independently.
/// A duplicate inside the journal's bounded window answers from the
/// operation log; past it, the cell's recorded result is the durable fence
/// and the delivery accepts idempotently with no second transition. A
/// superseded effect generation needs no extra fence: the invocation id is
/// generation-free, and the cell's status decides.
#[allow(clippy::too_many_arguments)]
fn record_workflow_result(
    state: &mut AgentRunState,
    invocation: &AgentWorkflowInvocationId,
    child_run: &rakka_agent_workflow::AgentRunId,
    status: crate::workflow_tool::AgentWorkflowTerminalStatus,
    terminal_reason: Option<String>,
    result_ref: Option<ArtifactRef>,
    result_digest: Option<crate::task::AgentContentDigest>,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    use crate::workflow_tool::{AgentWorkflowChildResult, AgentWorkflowInvocationStatus};

    let Some(run) = state.run.as_mut() else {
        return Err(AgentRunError::WorkflowResultRefused {
            code: "workflow-result-unknown-run",
            message: "the addressed run was never assigned, so it owns no workflow invocations"
                .to_string(),
        });
    };
    let Some(cell) = run.loop_state.workflow_invocation(invocation) else {
        // Cells live for the run's lifetime — the map is never pruned — so an
        // unknown invocation is a forgery or a misroute, not aging.
        return Err(AgentRunError::WorkflowResultRefused {
            code: "workflow-result-unknown-invocation",
            message: format!("the run holds no workflow invocation {invocation}"),
        });
    };
    if *child_run != cell.record.child_run {
        return Err(AgentRunError::WorkflowResultRefused {
            code: "workflow-result-forged",
            message: format!(
                "the invocation's child run is {}, not {child_run}",
                cell.record.child_run
            ),
        });
    }
    if matches!(
        cell.status,
        AgentWorkflowInvocationStatus::Conflicted { .. }
            | AgentWorkflowInvocationStatus::Failed { .. }
    ) {
        // A settled non-started cell owns no child: whatever run produced
        // this result was not started by this invocation.
        return Err(AgentRunError::WorkflowResultRefused {
            code: "workflow-result-not-owned",
            message: "the invocation settled without a child run this run owns".to_string(),
        });
    }
    if !cell.child_settled() {
        // Refused before anything is recorded, so a corrected re-send applies.
        // A settled cell skips this: a resend after the result landed changes
        // nothing. The message never echoes the value.
        if let Some(digest) = result_digest
            .as_ref()
            .filter(|digest| !digest.is_well_formed())
        {
            return Err(AgentRunError::WorkflowResultRefused {
                code: "workflow-result-digest-invalid",
                message: format!(
                    "the result digest is not well formed for {:?}: expected lowercase \
                     hexadecimal of exactly {} characters, received {} bytes",
                    digest.algorithm,
                    match digest.algorithm {
                        crate::task::AgentDigestAlgorithm::Fnv1a128 => 32,
                        crate::task::AgentDigestAlgorithm::Sha256 => 64,
                    },
                    digest.value.len()
                ),
            });
        }
        let result = AgentWorkflowChildResult {
            status,
            terminal_reason: terminal_reason.map(bounded_detail),
            result_ref,
            result_digest,
            descendants_created: 0,
            recorded_at: now,
        };
        if let Some(cell) = run.loop_state.workflow_invocation_mut(invocation) {
            cell.record_child_result(result);
        }
        // The deterministic fan-in step, in this same compare-and-set. A
        // resolution completes a parked wait only on a run that is still
        // going somewhere: a terminal or winding-down parent records the
        // evidence and resumes nothing.
        let resolved = try_resolve_fan_in(run, now);
        if resolved
            && run.loop_state.phase() == AgentLoopPhase::AwaitingChildren
            && !run.status.is_terminal()
            && run.status != AgentRunStatus::Cancelling
            && run.terminal_reason.is_none()
        {
            run.loop_state.set_phase(AgentLoopPhase::RecordingTurn);
            run.status = AgentRunStatus::Running;
        }
        state.updated_at = now;
        // The recorded result may be the last outcome a winding-down parent
        // awaited: quiescence is re-checked in this same compare-and-set
        // ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
        settle_run_disposition(state, now)?;
    }
    // A result already recorded — a conflicting duplicate past the journal's
    // bounded window — accepts idempotently with no further transition: the
    // cell is the durable fence, first writer wins.
    Ok(())
}

/// Applies the task's decision on a result proposal.
///
/// The task's persisted decision is the source of truth for the validation
/// outcome; this is the run's consequence of it, and the run's state is the
/// source of truth for *that*
/// ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)).
fn settle_proposal(
    state: &mut AgentRunState,
    result: &AgentExchangeResult,
    now: AgentTimestampMillis,
) -> AgentRunResult<()> {
    let cancelling = {
        let run = state.run_mut()?;
        if run.status.is_terminal() {
            // The exchange settles, but a terminal run takes no consequence
            // from a decision that arrives late: nothing here may resurrect it
            // or amend the terminal record it already persisted.
            return Ok(());
        }
        // Winding down, and not `Cancelling` alone: a run that is winding
        // down and parked on an unknown outcome is
        // `WaitingForReconciliation`, and a rejection read against the
        // status began a new turn on it.
        run.winding_down()
    };

    let decision: AgentTaskDecision =
        match result.payload().decode(AGENT_TASK_DECISION_PAYLOAD_TYPE) {
            Ok(decision) => decision,
            Err(error) => {
                // `AgentRunParticipant::check_settle` refuses an undecodable
                // decision before the exchange settles, so this branch is the
                // unreachable last resort of a settle that may not fail: the
                // run stops rather than guess. Guessing "accepted" would
                // complete a task the rules may have refused; guessing
                // "rejected" would burn an iteration the task never charged.
                return end_when_settled(
                    state,
                    AgentRunTerminalReason::UndecodableDecision {
                        code: error.code().to_string(),
                    },
                    now,
                );
            }
        };

    match decision {
        AgentTaskDecision::Accepted { result } => {
            // Acceptance wins the race with a wind-down: the task durably
            // completed on this result, and the run records that truthfully
            // rather than holding an accepted result under a cancelled status.
            // It ends here unless it still holds a call it sent, and then
            // ends as accepted once that call is known.
            let run = state.run_mut()?;
            run.loop_state.set_accepted_result(*result);
            end_when_settled(state, AgentRunTerminalReason::ResultAccepted, now)
        }
        AgentTaskDecision::Rejected {
            feedback,
            remaining_iterations,
            ..
        } => {
            if cancelling {
                // A rejection would begin another turn, and a cancelling run
                // takes no further turn: the decision settles the outstanding
                // proposal, and the wind-down finishes with the reason the
                // operator recorded. It finishes here if the proposal was all
                // it waited for. If it still waits for a call it sent or for
                // a child, it goes on waiting, without the proposal the task
                // has now answered.
                let run = state.run_mut()?;
                if run
                    .loop_state
                    .effects()
                    .iter()
                    .any(AgentRunEffect::blocks_settlement)
                    || run.loop_state.awaits_children()
                {
                    run.loop_state.clear_answered_proposal();
                    return settle_run_disposition(state, now);
                }
                let reason = run.terminal_reason.clone().unwrap_or(
                    AgentRunTerminalReason::CancellationRequested {
                        reason: "cancelled".to_string(),
                    },
                );
                return terminate(state, reason, now);
            }
            if remaining_iterations == 0 {
                // The task's rejection budget is spent, and the task has failed.
                // The run never silently accepts the proposal its rules refused
                // ([specification 9.2]).
                return end_when_settled(
                    state,
                    AgentRunTerminalReason::ResultRejectionsExhausted,
                    now,
                );
            }
            let run = state.run_mut()?;
            run.loop_state.begin_turn(Some(bounded_detail(feedback)));
            run.status = AgentRunStatus::Running;
            state.updated_at = now;
            // The rejection is taken and its turn begun. A run parked on an
            // unknown outcome stays parked: nothing of the turn is prepared
            // or sent until the reconciliation is answered, and the answer
            // then sets the run going on it. Left `Running`, the run sent
            // the turn's model call past the unanswered outcome
            // (issue #186).
            settle_run_disposition(state, now)
        }
        AgentTaskDecision::Refused { code, status } => {
            // A refusal is not a validation decision: the task would not even
            // evaluate the proposal, because the run is fenced by a newer
            // generation or the task has moved on. There is nothing for the run
            // to correct, so it stops with the task's own reason on record.
            if code == AGENT_TASK_REFUSAL_CANCEL_REQUESTED {
                // The task's cancellation is propagating and this run is the
                // scope being cancelled: the refusal is the wind-down
                // reaching the run through the proposal it happened to hold,
                // so it takes the wind-down path rather than terminalizing
                // ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
                // Terminalizing here would project `Failed` (the task's
                // status is deliberately still nonterminal), skip the
                // subtree quiesce gate, and leave this run's own children
                // unchased. `cancel` keeps whatever reason a run-cancel
                // already recorded, so the two orderings converge.
                //
                // The proposal has its answer, and a wind-down waits for a
                // proposal's answer: left on the record, the refused
                // proposal held this wind-down for good, and the task's
                // cancellation with it.
                state.run_mut()?.loop_state.clear_answered_proposal();
                return cancel(state, code, now);
            }
            end_when_settled(
                state,
                if code == AGENT_TASK_REFUSAL_STALE_GENERATION {
                    AgentRunTerminalReason::Superseded
                } else {
                    AgentRunTerminalReason::TaskRefusedProposal {
                        code: bounded_detail(code),
                        status,
                    }
                },
                now,
            )
        }
    }
}

/// The domain half of the run entity.
///
/// It supplies bounded, pure transitions and nothing else; the choreography
/// substrate owns durability, deduplication, re-drive, and routing. The one
/// thing it holds is how its seal treats the decision events the run's
/// transitions queue: the default records none, as a run with no
/// decision-event sink does, and the run entity's builders set it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AgentRunParticipant {
    /// The vocabulary the seal commits queued decisions under, or `None`
    /// when no sink is wired and the seal discards them.
    decisions: Option<AgentDecisionEventVocabulary>,
}

impl AgentRunParticipant {
    /// Sets how the seal treats queued decisions: commit them under the
    /// vocabulary, or discard them when there is none.
    pub(crate) fn set_decisions(&mut self, vocabulary: Option<AgentDecisionEventVocabulary>) {
        self.decisions = vocabulary;
    }
}

impl AgentExchangeParticipant for AgentRunParticipant {
    type State = AgentRunState;

    fn initialize(&self, address: &AgentEntityAddress, now: AgentTimestampMillis) -> Self::State {
        let scope = match address {
            AgentEntityAddress::Run(scope) => scope.clone(),
            // The host builds a participant for the address it serves, and the
            // entity refuses an id that does not parse into a run scope, so this
            // is unreachable in practice. Panicking would take down a shard owner
            // over a routing bug; an unassigned run under an address that can
            // never receive an assignment is inert instead.
            other => AgentRunScope::new(
                other.tenant().clone(),
                unroutable_agent_id(),
                unroutable_run_id(),
            )
            .expect("the unroutable run scope is well formed"),
        };
        AgentRunState::unassigned(scope, now)
    }

    fn apply(
        &self,
        state: &mut Self::State,
        envelope: &AgentExchangeEnvelope,
        now: AgentTimestampMillis,
    ) -> AgentExchangeTransition {
        let result = match envelope.kind() {
            AgentExchangeKind::Assignment => accept_assignment(state, envelope, now),
            AgentExchangeKind::DelegationResult => {
                let result = accept_delegation_result(state, envelope, now);
                // The result may have completed a cancelling parent's
                // quiescence, terminalizing it: whatever the terminalization
                // owes — the ledger settlement, a remaining child chase —
                // commits in this same compare-and-set.
                let mut transition = AgentExchangeTransition::new(result);
                match owed_run_exchanges(state, now) {
                    Ok(owed) => {
                        for envelope in owed {
                            transition = transition.owing(envelope);
                        }
                    }
                    Err(error) => {
                        debug_assert!(false, "owed-exchange construction failed: {error}");
                    }
                }
                return transition;
            }
            AgentExchangeKind::RunCancel => {
                let result = accept_run_cancel(state, envelope, now);
                // The wind-down owes its children's chase in the same
                // compare-and-set that accepted the request
                // ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
                let mut transition = AgentExchangeTransition::new(result);
                match owed_run_exchanges(state, now) {
                    Ok(owed) => {
                        for envelope in owed {
                            transition = transition.owing(envelope);
                        }
                    }
                    Err(error) => {
                        debug_assert!(false, "owed-exchange construction failed: {error}");
                    }
                }
                return transition;
            }
            AgentExchangeKind::HandoffResult => {
                let result = accept_handoff_result(state, envelope, now);
                // The resolution may have terminalized the source —
                // `HandedOff` on acceptance, the standing cancellation on a
                // refused transfer's wind-down — and whatever the
                // terminalization owes commits in this same compare-and-set.
                let mut transition = AgentExchangeTransition::new(result);
                match owed_run_exchanges(state, now) {
                    Ok(owed) => {
                        for envelope in owed {
                            transition = transition.owing(envelope);
                        }
                    }
                    Err(error) => {
                        debug_assert!(false, "owed-exchange construction failed: {error}");
                    }
                }
                return transition;
            }
            kind => refuse(
                "unsupported-exchange",
                format!("a run entity does not receive a {kind} exchange"),
            ),
        };
        // The run's trace context is recorded where its assignment creates
        // it (`accept_assignment`), never here: no other answer to an
        // exchange changes it (issue #224).
        AgentExchangeTransition::new(result)
    }

    fn check_settle(
        &self,
        envelope: &AgentExchangeEnvelope,
        result: &AgentExchangeResult,
    ) -> Result<(), AgentChoreographyError> {
        match envelope.kind() {
            AgentExchangeKind::ResultProposal => {
                // A decision this binary cannot decode is refused *before* the
                // exchange settles, so it stays outstanding and is re-driven
                // later — a rolling upgrade must not turn a valid durable
                // decision into a terminally failed run. The task returns the
                // same decision on every re-drive, so an owner that can decode
                // it converges.
                result
                    .payload()
                    .decode::<AgentTaskDecision>(AGENT_TASK_DECISION_PAYLOAD_TYPE)
                    .map(|_| ())
            }
            AgentExchangeKind::BudgetAllocation if result.is_accepted() => {
                // Same rule for a top-up grant: an accepted outcome this binary
                // cannot decode stays outstanding rather than being read as a
                // grant of nothing, which would fail a run the parent actually
                // funded.
                result
                    .payload()
                    .decode::<AgentBudgetLedgerOutcome>(AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE)
                    .map(|_| ())
            }
            kind @ (AgentExchangeKind::BudgetSettlement | AgentExchangeKind::BudgetReturn)
                if !result.is_accepted() =>
            {
                // The initiator half of the shared classifier: a rejected
                // settlement or return settles only when the refusal is the
                // ledger's own replay answer, which proves the escrow was
                // already settled and returned. Any other refusal is the
                // receiver's inability, not the ledger answering — and the
                // task's receiver half of the same classifier keeps that
                // class unmemoized, so the re-drive actually re-runs the arm
                // instead of replaying the inability for the whole applied
                // window.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::escrow_settlement_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(AgentChoreographyError::UnsettleableRefusal {
                        kind,
                        code: code.unwrap_or_default().to_string(),
                    }),
                }
            }
            AgentExchangeKind::DelegationCancel if !result.is_accepted() => {
                // The initiator half of the shared classifier: a refused
                // delegation-cancel settles only under the child's definitive
                // answers — the sender was not its recorded parent, or it
                // carries no such delegation. Every other refusal leaves the
                // exchange outstanding for re-drive (the rolling-upgrade
                // rule), and the child task's receiver half keeps that class
                // unmemoized so the re-drive actually re-runs the arm.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::delegation_cancel_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(AgentChoreographyError::UnsettleableRefusal {
                        kind: AgentExchangeKind::DelegationCancel,
                        code: code.unwrap_or_default().to_string(),
                    }),
                }
            }
            AgentExchangeKind::DelegationResult if !result.is_accepted() => {
                // The receiver half of the shared classifier: the run is this
                // exchange's receiver, and the host memoizes only the
                // refusals classified definitive here. Both refusals this
                // binary mints outside that set therefore re-run on the next
                // drive instead of answering every re-drive from the journal
                // — the version-skew `delegation-result-undecodable`, and
                // `delegation-result-early`, which this run mints when its
                // own send receipt has not settled the delegation cell yet.
                // Memoizing the early refusal would wedge in-version: the
                // child re-drives a result this run already refused once and
                // can no longer re-answer, while the fan-in member it belongs
                // to waits forever.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::delegation_result_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(AgentChoreographyError::UnsettleableRefusal {
                        kind: AgentExchangeKind::DelegationResult,
                        code: code.unwrap_or_default().to_string(),
                    }),
                }
            }
            AgentExchangeKind::RunCancel if !result.is_accepted() => {
                // The receiver half of the shared classifier: the host
                // memoizes only the refusals classified definitive here, so
                // the version-skew `run-cancel-undecodable` and the transient
                // `run-cancel-failed` stay unmemoized and re-run once the
                // wind-down can start — instead of leaving the task's
                // cancellation propagating forever against a journal entry
                // that answers for it.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::run_cancel_refusal_settles(code) => Ok(()),
                    code => Err(AgentChoreographyError::UnsettleableRefusal {
                        kind: AgentExchangeKind::RunCancel,
                        code: code.unwrap_or_default().to_string(),
                    }),
                }
            }
            AgentExchangeKind::HandoffResult if !result.is_accepted() => {
                // The receiver half of the shared classifier: the run is
                // this exchange's receiver, and the host memoizes only the
                // refusals classified definitive here. The arm's own
                // version-skew refusal, `handoff-result-undecodable`,
                // therefore re-runs on the next drive instead of answering
                // every re-drive from the journal for the whole applied
                // window — which would leave the task re-driving an owed
                // result forever while the run never terminalizes
                // `HandedOff`.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::handoff_result_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(AgentChoreographyError::UnsettleableRefusal {
                        kind: AgentExchangeKind::HandoffResult,
                        code: code.unwrap_or_default().to_string(),
                    }),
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
        match envelope.kind() {
            AgentExchangeKind::ResultProposal => {
                // A settle may not fail: the exchange is already settled in the
                // same compare-and-set, and there is no one to report a failure
                // to. Every path inside `settle_proposal` therefore ends in a
                // durable decision, including the one where the decision cannot
                // be decoded — which `check_settle` above makes unreachable in
                // practice.
                let _terminated = settle_proposal(state, result, now);
            }
            kind @ (AgentExchangeKind::BudgetSettlement | AgentExchangeKind::BudgetReturn) => {
                // A rejection that reaches here passed `check_settle`, so it is
                // the ledger's own replay answer — the escrow already closed —
                // and advancing on it is the point: a run that treated it as
                // unfinished business would re-drive it forever. Either way the
                // parent's ledger holds the truth, and this step is done.
                settle_ledger_exchange(state, kind, now);
            }
            AgentExchangeKind::BudgetAllocation => {
                // The reply to a top-up request: credit and resume, or stop with
                // the original exhaustion.
                apply_top_up_grant(state, result, now);
            }
            AgentExchangeKind::GoalEvaluation => {
                // The decision door answered — accepted, or refused under its
                // own code. Either way the report settles; a refusal is the
                // caller's signal to re-evaluate, never a crash loop.
                settle_goal_evaluation_exchange(state, envelope, result, now);
            }
            AgentExchangeKind::DelegationCancel => {
                // The child answered — accepted, or refused definitively.
                // Either way the outcome records on the cell: the durable
                // once-guard, and the observable outcome the propagation
                // request owes ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
                settle_delegation_cancel(state, envelope, result, now);
            }
            _ => {}
        }
        owed_run_exchanges(state, now).unwrap_or_default()
    }

    /// Commits the decision events the write's transitions queued, under the
    /// participant's vocabulary — or discards them when no sink is wired, so
    /// an unwired run records nothing. Every write path seals, so a decision
    /// queued by a transition the entity's own commands drive, by an accepted
    /// exchange, or by a settled reply is recorded alike.
    ///
    /// Before the commit it derives the waits the write leaves the run in
    /// that `before` did not show (`entered_waits`), and queues them after
    /// the transition's own drafts, assembled from `after`'s loop state. A
    /// wait is a fact about the record, not about the site that rested it,
    /// so no turn-rest site records one.
    ///
    /// First of all it counts the run's active clock (issue #257), whether a
    /// sink is wired or not.
    fn seal(&self, before: &Self::State, after: &mut Self::State, now: AgentTimestampMillis) {
        count_active_time(before, after, now);
        let Some(vocabulary) = self.decisions else {
            if let Some(run) = after.run.as_mut() {
                run.loop_state.discard_pending_decisions();
            }
            return;
        };
        let waits = entered_waits(before, after);
        let Some(run) = after.run.as_mut() else {
            return;
        };
        for wait in waits {
            run.loop_state.queue_decision(&after.scope, wait, now);
        }
        run.loop_state.commit_decisions(vocabulary);
    }
}

/// Counts the run's active clock at one write (issue #257): the stretch
/// since the last count, for where the run rested over it, and whether the
/// clock stands still from here, for where the write leaves the run
/// ([`AgentRun::stops_the_active_clock`]).
///
/// The seal runs once per write on every path the run can move by — a
/// command's transition, a settle pass, an accepted exchange, a settled
/// reply — so the clock is counted wherever a stretch could end. The two
/// writes that bypass it, a refusal the courier cannot settle and a failed
/// delivery, touch the exchange journal alone and leave the run where it
/// was, so the stretch they fall in is counted by the next write.
///
/// `before` decides the stretch, not the clock's own mark alone: a build
/// before issue #336 marked the clock running over a fan-in wait
/// ([`AgentRun::timed_budget`]).
///
/// A write that changes nothing is not counted, and the comparison comes
/// before the count: an accepted delivery that leaves the record as it found
/// it is not written ([`AgentExchangeHost::accept`]), and a count would make
/// it a write, burning a revision on each re-delivery. Skipping it loses no
/// time, since the run, and so its clock, did not move. A run with no
/// active clock pays for no comparison.
fn count_active_time(before: &AgentRunState, after: &mut AgentRunState, now: AgentTimestampMillis) {
    let timed = after
        .run
        .as_ref()
        .is_some_and(|run| run.loop_state.budget().active_millis(now).is_some());
    if !timed || *before == *after {
        return;
    }
    let rested = before
        .run
        .as_ref()
        .is_some_and(AgentRun::stops_the_active_clock);
    if let Some(run) = after.run.as_mut() {
        let stop = run.stops_the_active_clock();
        let budget = run.loop_state.budget_mut();
        if rested {
            budget.hold_active_clock();
        }
        budget.count_active(now, stop);
    }
}

/// The waits `after` shows that `before` did not, as `wait` drafts in the
/// order the run records them: a budget top-up, a fan-in or a handoff
/// awaiting its target, then the wind-down (issue #119, ask 4).
///
/// Each is recorded only by the transition that leaves the run in it having
/// started outside it, so a settle pass that re-rests the same wait records
/// nothing, and none is recorded when `after` is terminal: a transition that
/// ends the run records the end alone. Every draft carries `after`'s status.
///
/// No slot comes from a new durable field (a `bc0c224` writer would drop
/// one):
/// - a top-up is named by its own request sequence, which counts the run's
///   top-ups;
/// - the wind-down happens once per run, because a terminal reason is never
///   cleared;
/// - a fan-in or handoff entry is named by the run's decision sequence as it
///   stood before this write committed. That separates two entries in one
///   turn: each entry's own wait advances the sequence, so a later entry
///   reads a larger one.
fn entered_waits(before: &AgentRunState, after: &AgentRunState) -> Vec<AgentDecisionDraft> {
    let Some(run) = after.run.as_ref() else {
        return Vec::new();
    };
    if run.status.is_terminal() {
        return Vec::new();
    }
    let prior = before.run.as_ref();
    let loop_state = &run.loop_state;
    // Read before the seal commits: unique per entry.
    let entry = loop_state.decision_sequence();
    let wait = |reason: &str, slot: String| {
        AgentDecisionDraft::new(
            AgentDecisionKind::Wait,
            AgentDecisionSource::DeterministicPolicy,
            slot,
        )
        .with_run_status(run.status)
        .with_reason_code(reason)
    };
    let mut waits = Vec::new();

    if let Some(pending) = loop_state.pending_top_up() {
        let held = prior
            .and_then(|prior| prior.loop_state.pending_top_up())
            .map(|prior| prior.sequence);
        if held != Some(pending.sequence) {
            waits.push(wait(
                "budget-top-up",
                format!("wait-top-up-{}", pending.sequence),
            ));
        }
    }

    if loop_state.phase() == AgentLoopPhase::AwaitingChildren {
        let rested = prior.is_some_and(|prior| {
            prior.loop_state.phase() == AgentLoopPhase::AwaitingChildren
                && prior.loop_state.turn() == loop_state.turn()
        });
        if !rested {
            if loop_state
                .handoff()
                .is_some_and(|cell| cell.status.awaits_target())
            {
                waits.push(wait("awaiting-handoff", format!("wait-handoff-q{entry}")));
            } else {
                waits.push(wait("awaiting-children", format!("wait-children-q{entry}")));
            }
        }
    }

    if run.winding_down() && !prior.is_some_and(AgentRun::winding_down) {
        waits.push(wait("winding-down", "wait-winding-down".to_string()));
    }
    waits
}

fn unroutable_agent_id() -> AgentId {
    AgentId::new("unroutable").expect("the literal is a valid agent id")
}

fn unroutable_run_id() -> AgentRunId {
    AgentRunId::new("unroutable").expect("the literal is a valid run id")
}

/// The durable facade over one run entity.
///
/// It owns the three things a bounded transition cannot do for itself: cranking
/// the loop one compare-and-set at a time, handing the effects the loop
/// committed to their sink, and driving the exchanges it owes. Every decision is
/// still a pure transition, and the actor is a thin shell over this type.
pub struct AgentRunEntityStore<Store, Effects>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    scope: AgentRunScope,
    host: AgentExchangeHost<AgentRunParticipant, Store>,
    effects: Effects,
    policies: AgentEffectPolicies,
    memory: Option<AgentRunMemory>,
    decisions: Option<Arc<dyn AgentDecisionEventSink>>,
    /// Which decision kinds the run writes once a sink is wired.
    decision_vocabulary: AgentDecisionEventVocabulary,
    segments: Option<Arc<dyn AgentSegmentSink>>,
    /// The checkpoint the command in flight would resolve, when it is a
    /// resolution command. Set by `apply`, read by `apply_command`.
    resolving: Option<HumanCheckpointId>,
    /// What the command in flight committed. Set by `apply_command` between
    /// the transition and the settle pass, taken by `apply`.
    committed: Option<CommittedTransition>,
    delegation: Option<crate::delegation::AgentRunDelegationConfig>,
    workflow_tools: Option<crate::workflow_tool::AgentRunWorkflowConfig>,
    metrics: Arc<dyn MetricsRecorder>,
    recovered: bool,
}

impl<Store, Effects> Debug for AgentRunEntityStore<Store, Effects>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentRunEntityStore")
            .field("scope", &self.scope)
            .field("effects", &self.effects.backend_name())
            .field(
                "memory",
                &self
                    .memory
                    .as_ref()
                    .map(|memory| memory.session().backend_name()),
            )
            .field("recovered", &self.recovered)
            .finish_non_exhaustive()
    }
}

impl<Store, Effects> AgentRunEntityStore<Store, Effects>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    /// Creates a durable facade for one run scope.
    #[must_use]
    pub fn new(scope: AgentRunScope, store: Store, effects: Effects) -> Self {
        let host = AgentExchangeHost::new(
            AgentEntityAddress::Run(scope.clone()),
            AgentRunParticipant::default(),
            store,
        );
        Self {
            scope,
            host,
            effects,
            policies: AgentEffectPolicies::default(),
            memory: None,
            decisions: None,
            decision_vocabulary: AgentDecisionEventVocabulary::default(),
            segments: None,
            resolving: None,
            committed: None,
            delegation: None,
            workflow_tools: None,
            metrics: Arc::new(NoopMetricsRecorder),
            recovered: false,
        }
    }

    /// Uses an explicit schema-compatibility policy.
    #[must_use]
    pub fn with_schema_policy(mut self, policy: AgentSchemaPolicy) -> Self {
        self.host = self.host.with_schema_policy(policy);
        self
    }

    /// Wires the run with a session-memory backend
    /// ([specification 13.2](../../../docs/plans/rakka-agent/spec.md),
    /// [13.5](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A wired run persists an immutable
    /// [`crate::memory::MemoryContextSnapshot`] before every model effect and
    /// appends each recorded turn to session memory; an unwired
    /// run keeps only the opaque context reference and retains no session memory,
    /// which is the interim behavior every slice before 1.11 had. Both the
    /// snapshot persist and the session append happen in the settle pass, after
    /// the run's own durable transition has committed, and both are idempotent —
    /// so an interrupted flush re-drives harmlessly and a memory-backend outage
    /// never blocks the run's correctness state.
    #[must_use]
    pub fn with_memory(mut self, memory: AgentRunMemory) -> Self {
        self.memory = Some(memory);
        self
    }

    /// Wires the run with a decision-event sink
    /// ([specification 17.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A wired run records a structured decision event in the same
    /// compare-and-set as each deciding transition and flushes it to the sink
    /// in the settle pass, after the transition committed — so an event is
    /// emitted only for a durable transition, exactly once per derived
    /// operation id. An unwired run records nothing. The sink is a
    /// projection, never the correctness source: an unavailable sink leaves
    /// events owed for the next pass and never fails the run.
    #[must_use]
    pub fn with_decision_events(mut self, sink: Arc<dyn AgentDecisionEventSink>) -> Self {
        self.decisions = Some(sink);
        self.sync_decision_participant();
        self
    }

    /// Selects which decision kinds a wired run writes
    /// ([`AgentDecisionEventVocabulary`]); the default is
    /// [`AgentDecisionEventVocabulary::Version1`], the kinds an older reader
    /// decodes.
    ///
    /// A decision of a kind the vocabulary does not write is discarded before
    /// it is given a sequence, so the stream it leaves has no hole. The
    /// vocabulary alone records nothing: a run with no sink
    /// ([`Self::with_decision_events`]) records no decision, whatever the
    /// vocabulary. The two builders may be called in either order.
    #[must_use]
    pub fn with_decision_event_vocabulary(
        mut self,
        vocabulary: AgentDecisionEventVocabulary,
    ) -> Self {
        self.decision_vocabulary = vocabulary;
        self.sync_decision_participant();
        self
    }

    /// Tells the participant the host drives how its seal treats queued
    /// decisions: commit them under the vocabulary when a sink is wired,
    /// discard them otherwise.
    fn sync_decision_participant(&mut self) {
        let decisions = self.decisions.as_ref().map(|_| self.decision_vocabulary);
        self.host.participant_mut().set_decisions(decisions);
    }

    /// Closes bounded operation segments into `sink`
    /// ([specification 17.4](../../../docs/plans/rakka-agent/spec.md),
    /// [17.6](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A segment is closed when its operation ends and never held open across
    /// a durable wait, so a passivating run leaves nothing in flight. The sink
    /// is called synchronously after the transition it describes has already
    /// committed, and it may neither block nor fail: telemetry is not a
    /// correctness input, so a sink that cannot keep up must drop and count.
    /// An unwired store closes nothing.
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn AgentSegmentSink>) -> Self {
        self.segments = Some(sink);
        self
    }

    /// Records the bounded `rakka.agent.*` metrics through `metrics`
    /// ([specification 17.12](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The agent domain measures its own durable transitions — decisions,
    /// loop transitions, effect outcomes, recoveries, telemetry drops — and
    /// the substrate keeps measuring the substrate under
    /// `rakka.agent_workflow.*`, so one physical dispatch is never the same
    /// concern in both vocabularies. Every label value comes from a closed
    /// `as_label()` vocabulary; no identifier ever labels a metric. An
    /// unwired store records nothing.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Uses explicit effect specs for the effects the loop commits
    /// ([specification 11.2](../../../docs/plans/rakka-agent/spec.md): the
    /// registration supplies the permitted safety declaration).
    #[must_use]
    pub fn with_effect_policies(mut self, policies: AgentEffectPolicies) -> Self {
        self.policies = policies;
        self
    }

    /// Wires the run to serve delegation
    /// ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A wired run intercepts calls to the configured coordination tool and
    /// converts each into a durable delegation record plus its outbound A2A
    /// send effect, committed in one compare-and-set. An unwired run cannot
    /// recognize the tool, so its calls take the generic path — where the
    /// dispatch authority refuses a registered coordination-kind tool with
    /// `coordination-tool-not-intercepted`, the defense in depth behind the
    /// structural guarantee. The configuration itself refuses construction
    /// without the delegation capability, so a deployment cannot wire the
    /// tool while forgetting the authority that permits it.
    #[must_use]
    pub fn with_delegation(mut self, config: crate::delegation::AgentRunDelegationConfig) -> Self {
        self.delegation = Some(config);
        self
    }

    /// Wires the run to serve workflow tools
    /// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A wired run intercepts calls naming a configured workflow tool and
    /// converts each into a durable invocation record plus its start effect,
    /// committed in one compare-and-set. An unwired run cannot recognize the
    /// tool, so its calls take the generic path — where the dispatch
    /// authority refuses a registered kind-`Workflow` tool with
    /// `workflow-tool-requires-interception`, the defense in depth behind
    /// the structural guarantee.
    #[must_use]
    pub fn with_workflow_tools(
        mut self,
        config: crate::workflow_tool::AgentRunWorkflowConfig,
    ) -> Self {
        self.workflow_tools = Some(config);
        self
    }

    /// The scope this facade addresses.
    #[must_use]
    pub const fn scope(&self) -> &AgentRunScope {
        &self.scope
    }

    /// The durable persistence id of this run's state.
    #[must_use]
    pub fn persistence_id(&self) -> PersistenceId {
        self.scope.persistence_id()
    }

    /// Loads the run's durable state, failing closed on an unsupported schema
    /// version.
    pub async fn recover(&mut self, now: AgentTimestampMillis) -> AgentRunResult<&AgentRunState> {
        let timer = AgentSegmentTimer::start(now);
        // The recovered state's borrow is dropped immediately: the telemetry
        // below needs `&self`, and the reference this method returns is read
        // back from `state()` once the failure has been decided.
        let failure = self.host.recover(now).await.err();
        let outcome = if failure.is_none() {
            "recovered"
        } else {
            "failed"
        };
        record_agent_domain_counter(
            self.metrics.as_ref(),
            METRIC_AGENT_RECOVERY_EVENTS,
            1,
            &[("outcome", outcome)],
        )
        .ok();
        // Closed before the load's error is propagated, so a failed recovery
        // is a segment with an error status rather than a segment that never
        // existed — which is the case an operator most needs to see. The
        // duration metric reads the segment's own width rather than measuring
        // twice.
        let segment = match &failure {
            None => timer.close(AgentSegmentOperation::RunRecover).ok(),
            Some(error) => timer
                .close(AgentSegmentOperation::RunRecover)
                .failed("rakka.agent.recovery", error.code()),
        };
        record_agent_domain_duration(
            self.metrics.as_ref(),
            METRIC_AGENT_RECOVERY_DURATION,
            segment.start,
            segment.end,
            &[("outcome", outcome)],
        )
        .ok();
        self.close_segment(segment);
        if let Some(failure) = failure {
            return Err(failure.into());
        }
        self.recovered = true;
        self.state()
    }

    /// Re-reads the durable record unconditionally, without the public
    /// recovery counter: a sweep's re-materialization is residency hygiene,
    /// not a recovery event, and counting every sweep would drown the
    /// signal the recovery metric exists to surface.
    async fn rematerialize(&mut self, now: AgentTimestampMillis) -> AgentRunResult<()> {
        self.host.recover(now).await?;
        self.recovered = true;
        Ok(())
    }

    /// The currently recovered state.
    pub fn state(&self) -> AgentRunResult<&AgentRunState> {
        Ok(self.host.state()?)
    }

    /// The bounded projection of the run, once it has accepted an assignment.
    pub fn snapshot(&self) -> AgentRunResult<Option<AgentRunSnapshot>> {
        Ok(self.state()?.snapshot())
    }

    /// Applies one command, then settles whatever it made possible.
    ///
    /// # Errors
    ///
    /// An error does not prove the command was not applied: the transition
    /// commits before the settle pass, so a settlement failure — an effect-sink
    /// outage, a delivery fault — surfaces here after the command has durably
    /// applied. Retrying with the same operation id is always safe; a command
    /// that committed answers [`AgentRunEntityReply::Duplicate`] with its
    /// original outcome rather than transitioning twice.
    pub async fn apply(
        &mut self,
        command: AgentRunEntityCommand,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<AgentRunEntityReply> {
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
        command: AgentRunEntityCommand,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<AgentRunEntityReply> {
        self.ensure_recovered(now).await?;
        // Counted across the whole operation, not at one resolving site: a
        // command resolves a group from three different places — the deadline
        // timer, a member send that failed definitively, and an await that
        // closed over members which had all already settled — and the
        // transition functions that reach them hold no metrics handle. The
        // reply is carried through unchanged, including an error: the
        // transition commits before the settle pass, so a resolution can be
        // durable even when the call fails.
        let resolution_before = self.fan_in_resolution();
        // A resume is a durable wait being discharged, which is exactly a
        // command arriving at a run whose phase does not advance on its own
        // ([specification 17.11]: the resume segment links the parked
        // operation to the request that triggered it, and no span object was
        // held across the wait in between).
        //
        // A reconciliation park that alone holds the run is such a wait at a
        // phase that is none ([`AgentRun::held_by_its_park_alone`]). The
        // timer starts on it too, and closes only for the command that
        // answered a park, which is asked below.
        let from_a_park = self
            .state()
            .ok()
            .and_then(AgentRunState::run)
            .is_some_and(AgentRun::held_by_its_park_alone);
        let resume_timer = self
            .state()
            .ok()
            .and_then(AgentRunState::run)
            .filter(|run| from_a_park || run.loop_state.phase().is_waiting())
            .map(|_| AgentSegmentTimer::start(now));
        // Whether the command finds the run winding down, which
        // [`AgentRun::has_resumed`] asks. It is read again below, where the
        // command is answered again against a re-read record: the cache may
        // be behind a cancellation the other writer committed.
        let mut found_winding_down = self.shows_winding_down();
        // A resolution's segment: read before the transition drops the
        // checkpoint record, closed only once the transition committed.
        let resolving = self.resolving_checkpoint(&command);
        let resolve_timer = resolving.as_ref().map(|_| AgentSegmentTimer::start(now));
        // Whether the checkpoint the command names is a park's. A gate
        // granted or denied on a parked run resolves a checkpoint too, and
        // answers no park.
        let names_a_park = resolving.as_ref().is_some_and(|resolving| {
            resolving.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
        });
        // Read now, for a segment that may close after the cached record is
        // gone.
        let context_before = self.loop_telemetry();
        // A child wait the command finds the run parked on: the links its
        // `run-resume` carries if this command closes one (issue #70), read
        // before the transition, as the checkpoint's are.
        let park_links = self
            .state()
            .ok()
            .and_then(AgentRunState::loop_state)
            .and_then(|loop_state| {
                parked_group(loop_state).map(|group| {
                    parked_wait_links(self.scope(), loop_state, group, command.trigger_telemetry())
                })
            });
        self.resolving = resolving
            .as_ref()
            .map(|resolving| resolving.checkpoint_id.clone());
        self.committed = None;
        let reverify = command.clone();
        let reply = match self.apply_command(command, router, now).await {
            // A command that *commits* is fenced by its own compare-and-set:
            // it is written at the cached record's revision, so a second
            // writer that moved the durable record first makes the write
            // lose, drops the cache, and the retry re-reads. A command that
            // is *refused* writes nothing, so that fence never engages — and
            // a run has two writers by construction, this resident facade and
            // the courier reaching the same durable record through its own
            // store handle. A generation, fence, or effect-attempt guard
            // answered from a cache the other writer has already moved past
            // is a definitive-looking refusal that, writing nothing, would
            // never correct itself for the whole residency. So a refusal is
            // re-answered against a re-materialized record — bounded to one
            // extra pass, whose verdict is authoritative whatever it says.
            // The happy path pays nothing, which is the point of a resident
            // entity at all.
            //
            // A re-read that fails answers the call but does not end it: the
            // first pass may have committed a resolution before its settle
            // pass failed, and the segments below are decided on what
            // committed, not on how the call ended.
            Err(error) if run_refusal_may_be_stale(&error) => match self.rematerialize(now).await {
                Ok(()) => {
                    found_winding_down |= self.shows_winding_down();
                    self.apply_command(reverify, router, now).await
                }
                Err(reread) => Err(reread),
            },
            // A timer that found nothing due writes nothing either, so it is
            // re-answered the same way: a cache the other writer moved past
            // may be missing the very checkpoint or fan-in group now due, and
            // an `Unchanged` from it would hold for the whole residency.
            Ok(AgentRunEntityReply::Unchanged { .. }) => match self.rematerialize(now).await {
                Ok(()) => {
                    found_winding_down |= self.shows_winding_down();
                    self.apply_command(reverify, router, now).await
                }
                Err(reread) => Err(reread),
            },
            other => other,
        };
        let committed = self.committed.take().unwrap_or_default();
        self.resolving = None;
        self.record_fan_in_resolution(resolution_before);
        // The resolution segment links the parked span and the incoming
        // request ([specification 17.11]), and exports under the identity the
        // park linked forward to ([17.9]). Its subject is the resolution, and
        // the resolution is the transition: it closes on the call whose
        // transition committed and left the checkpoint no longer open,
        // whatever the settle pass after it answered. A duplicate, a refusal,
        // and an escalation resolved nothing and close nothing.
        let mut links = Vec::new();
        if let (Some(resolving), Some(timer), true) = (resolving, resolve_timer, committed.resolved)
        {
            links = resolving.links();
            let mut segment = timer
                .close(AgentSegmentOperation::CheckpointResolve)
                .attribute(SEGMENT_ATTR_CHECKPOINT_KIND, resolving.kind.as_label());
            if let Some(identity) = AgentCheckpoint::resolve_span_identity(
                &resolving.effect_telemetry,
                &resolving.checkpoint_id,
            ) {
                segment = segment.span_id(identity.span_id);
            }
            self.close_segment_under(segment.ok(), resolving.run.clone(), links.clone());
        }
        // Closed only when the wait actually ended. A command that arrives at
        // a waiting run and leaves it waiting — a duplicate, a refusal, a
        // partial fan-in — discharged nothing, and a resume segment for it
        // would claim a transition that did not happen.
        //
        // Where the record survived the call, where the run stands after the
        // settle pass answers ([`AgentRun::has_resumed`]: its phase, its
        // status and its top-up request, so a run the command left held has
        // not resumed), together with whether the run was winding down
        // before the loop could step: as the command found it, or as its
        // own transition left it at the commit. A wind-down the run went on
        // to within the pass is neither. From a wait of the phase nothing
        // else about the commit enters it.
        // Where the settle pass lost a write and dropped the record, the
        // segment closes only if the run was terminal once the transition
        // committed: a terminal run cannot wait again, so the commit decides
        // what the clean call would have answered. A run that was not
        // terminal at the commit closes nothing on that call, because what
        // its settle pass would have left is unknown here. The context is
        // the one read before the command.
        if let Some(timer) = resume_timer {
            let after = self
                .state()
                .ok()
                .and_then(AgentRunState::run)
                .map(|run| run.has_resumed(found_winding_down || committed.winding_down));
            let (resumed, context) = match after {
                Some(resumed) => (resumed, self.loop_telemetry()),
                None => (committed.terminal, context_before),
            };
            // From a park, the resume is the answer's: the command named a
            // park's checkpoint and resolved it. A park an earlier build
            // left with nothing to reconcile is taken away on whatever
            // command touches the record first, a gate's grant among them,
            // and that command resumed nothing. Nor did the answer to a run
            // the record read again shows winding down: it found the run
            // held by more than its park, and can only have ended it.
            let answered_a_park = committed.resolved && names_a_park && !found_winding_down;
            let resumed = resumed && (!from_a_park || answered_a_park);
            if resumed {
                // A command that resolved a checkpoint already links its
                // request; the same span is not linked twice.
                for link in park_links.into_iter().flatten() {
                    if !links.iter().any(|held: &AgentSpanLink| {
                        held.trace_id == link.trace_id && held.span_id == link.span_id
                    }) {
                        links.push(link);
                    }
                }
                self.close_segment_under(
                    timer.close(AgentSegmentOperation::RunResume).ok(),
                    context,
                    links,
                );
            }
        }
        reply
    }

    /// [`Self::apply`] without its metric bookkeeping.
    async fn apply_command(
        &mut self,
        command: AgentRunEntityCommand,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<AgentRunEntityReply> {
        if let Some(operation_id) = command.operation_id() {
            // The window answers a replay, and past it the decision ledger
            // answers a decision's — before every guard below, the terminal
            // one included, so a replayed Deny that ended the run converges
            // rather than being refused `run-terminal`.
            if let Some(outcome) = self.state()?.replayed_outcome(operation_id).cloned() {
                // The retry contract sends the same operation id after a
                // settlement failure, so the replay must re-drive the settle
                // pass the committed transition still owes — answering from
                // the log alone would leave the run stalled on work it durably
                // recorded but never dispatched. The inner pass: `apply`'s
                // own sampling scope wraps this call.
                self.settle_side_effects_inner(router, now).await?;
                return Ok(AgentRunEntityReply::Duplicate { outcome });
            }
        }

        let records_decision = command.records_decision();
        // Read before the arm's transition, for the child wait it may park
        // (issue #70). Inside this function, so a command answered again
        // after a re-read reads it again.
        let parked_before = self.parked_group_now();
        // What the resolution of that wait would carry: the request's
        // context, boxed so the future holds a pointer across the arm's
        // awaits, and the call's own timer.
        let resolve_trigger = parked_before
            .and_then(|_| command.trigger_telemetry().cloned())
            .map(Box::new);
        let resolve_timer = AgentSegmentTimer::start(now);
        let reply = match command {
            AgentRunEntityCommand::Describe => {
                return Ok(AgentRunEntityReply::Snapshot(
                    self.snapshot()?.map(Box::new),
                ))
            }
            AgentRunEntityCommand::RecordEffectResult {
                operation_id,
                effect_id,
                generation,
                attempt,
                fence,
                outcome,
            } => {
                let policy = *self.host.schema_policy();
                let policies = self.policies.clone();
                // An evaluation record over its byte budget is recorded as a
                // failure, so it is counted as one (issue #259).
                let outcome_label = over_budget_evaluation_failure(&outcome)
                    .as_ref()
                    .unwrap_or(&*outcome)
                    .resolved_status()
                    .as_label();
                // Read before the transition, because the resolution may
                // retire the generation: the timestamps are the effect's own
                // durable ones, so the durations below are the same figures
                // whichever worker dispatched it and whatever clock this
                // process holds.
                let effect_labels = self.state()?.loop_state().and_then(|loop_state| {
                    loop_state
                        .effects()
                        .iter()
                        .find(|effect| effect.effect_id == effect_id)
                        .map(|effect| {
                            (
                                effect.kind().as_label(),
                                effect.safety.class().as_label(),
                                effect.created_at,
                            )
                        })
                });
                let marks = self
                    .state()
                    .ok()
                    .and_then(|state| state.loop_state().map(segment_marks))
                    .unwrap_or_default();
                let reply = self
                    .transition(now, records_decision, move |state| {
                        record_effect_result(
                            state, &effect_id, generation, attempt, fence, *outcome, &policy,
                            &policies, now,
                        )?;
                        Ok(operation_id)
                    })
                    .await?;
                // An indeterminate result parks a reconciliation checkpoint in
                // this transition, and that park is the indeterminate
                // transition specification 17.9 makes an error event.
                let opened = self
                    .state()
                    .ok()
                    .and_then(|state| {
                        state
                            .loop_state()
                            .map(|loop_state| segment_additions(loop_state, &marks).1)
                    })
                    .unwrap_or_default();
                self.close_checkpoint_open_segments(opened, now);
                // Counted after the resolving transition committed; a replayed
                // result answers from the operation log above and never
                // reaches this arm, so a generation resolves in the metric at
                // most once.
                if let Some((effect_kind, safety_class, created_at)) = effect_labels {
                    record_agent_domain_counter(
                        self.metrics.as_ref(),
                        METRIC_AGENT_EFFECT_OUTCOMES,
                        1,
                        &[
                            ("effect_kind", effect_kind),
                            ("safety_class", safety_class),
                            ("outcome", outcome_label),
                        ],
                    )
                    .ok();
                    // Measured between the effect's own durable timestamps,
                    // so a run that passivated, recovered, or moved shard
                    // while the effect was outstanding reports the same
                    // figure a resident one would.
                    record_agent_domain_duration(
                        self.metrics.as_ref(),
                        METRIC_AGENT_EFFECT_OUTSTANDING_DURATION,
                        created_at,
                        now,
                        &[("effect_kind", effect_kind), ("outcome", outcome_label)],
                    )
                    .ok();
                }
                reply
            }
            AgentRunEntityCommand::ResolveIndeterminateEffect {
                operation_id,
                effect_id,
                generation,
                resolution,
                ..
            } => {
                let policy = *self.host.schema_policy();
                let policies = self.policies.clone();
                // A `ConfirmedNotExecuted` re-sends a gated effect behind the
                // new generation's gate, opened in this transition: its
                // `checkpoint-open` segment closes once it commits, as the
                // `PromoteMemory` arm's does (issue #126).
                let marks = self.current_segment_marks();
                let reply = self
                    .transition(now, records_decision, move |state| {
                        resolve_indeterminate_effect(
                            state,
                            &effect_id,
                            generation,
                            *resolution,
                            &policy,
                            &policies,
                            now,
                        )?;
                        Ok(operation_id)
                    })
                    .await?;
                self.close_checkpoint_open_segments_since(&marks, now);
                reply
            }
            AgentRunEntityCommand::ResolveCheckpoint {
                operation_id,
                checkpoint_id,
                resolver,
                decision,
                ..
            } => {
                let policy = *self.host.schema_policy();
                let policies = self.policies.clone();
                // As above: a reconciliation decision that re-sends a gated
                // effect opens the new generation's gate here.
                let marks = self.current_segment_marks();
                let reply = self
                    .transition(now, records_decision, move |state| {
                        resolve_checkpoint(
                            state,
                            &checkpoint_id,
                            resolver,
                            *decision,
                            operation_id.clone(),
                            &policy,
                            &policies,
                            now,
                        )?;
                        Ok(operation_id)
                    })
                    .await?;
                self.close_checkpoint_open_segments_since(&marks, now);
                reply
            }
            AgentRunEntityCommand::FireCheckpointTimers { operation_id } => {
                if let Some(unchanged) = self.unchanged_by(fire_checkpoint_timers, now)? {
                    return Ok(unchanged);
                }
                self.transition(now, records_decision, move |state| {
                    fire_checkpoint_timers(state, now)?;
                    Ok(operation_id)
                })
                .await?
            }
            AgentRunEntityCommand::FireFanInDeadline { operation_id, .. } => {
                if let Some(unchanged) = self.unchanged_by(fire_fan_in_deadline, now)? {
                    return Ok(unchanged);
                }
                self.transition(now, records_decision, move |state| {
                    fire_fan_in_deadline(state, now)?;
                    Ok(operation_id)
                })
                .await?
            }
            AgentRunEntityCommand::RecordWorkflowResult {
                operation_id,
                invocation,
                child_run,
                status,
                terminal_reason,
                result_ref,
                result_digest,
                ..
            } => {
                let reply = self
                    .transition(now, records_decision, move |state| {
                        record_workflow_result(
                            state,
                            &invocation,
                            &child_run,
                            status,
                            terminal_reason,
                            result_ref.map(|reference| *reference),
                            result_digest,
                            now,
                        )?;
                        Ok(operation_id)
                    })
                    .await?;
                // Counted after the recording transition committed; a
                // replayed result answers from the operation log above and
                // never reaches this arm.
                record_agent_domain_counter(
                    self.metrics.as_ref(),
                    METRIC_AGENT_WORKFLOW_RESULTS,
                    1,
                    &[("outcome", "accepted")],
                )
                .ok();
                reply
            }
            AgentRunEntityCommand::Cancel {
                operation_id,
                reason,
            } => {
                self.transition(now, records_decision, move |state| {
                    cancel(state, reason, now)?;
                    Ok(operation_id)
                })
                .await?
            }
            // The three commands that record an effect and open its gate in
            // their own transition (issue #126) close that gate's
            // `checkpoint-open` segment once it commits, as the loop advance
            // and the `RecordEffectResult` arm do: see
            // [`Self::close_checkpoint_open_segments_since`]. A replay never
            // reaches these arms, so it exports nothing.
            AgentRunEntityCommand::PromoteMemory {
                operation_id,
                promotion,
            } => {
                let policies = self.policies.clone();
                let session_wired = self.memory.is_some();
                let marks = self.current_segment_marks();
                let reply = self
                    .transition(now, records_decision, move |state| {
                        promote_memory(state, *promotion, session_wired, &policies, now)?;
                        Ok(operation_id)
                    })
                    .await?;
                self.close_checkpoint_open_segments_since(&marks, now);
                reply
            }
            AgentRunEntityCommand::AppendClaim {
                operation_id,
                append,
            } => {
                let policies = self.policies.clone();
                let marks = self.current_segment_marks();
                let reply = self
                    .transition(now, records_decision, move |state| {
                        append_claim(state, *append, &policies, now)?;
                        Ok(operation_id)
                    })
                    .await?;
                self.close_checkpoint_open_segments_since(&marks, now);
                reply
            }
            AgentRunEntityCommand::EvaluateGoal {
                operation_id,
                evaluation,
            } => {
                let policies = self.policies.clone();
                let marks = self.current_segment_marks();
                let reply = self
                    .transition(now, records_decision, move |state| {
                        evaluate_goal(state, *evaluation, &policies, now)?;
                        Ok(operation_id)
                    })
                    .await?;
                self.close_checkpoint_open_segments_since(&marks, now);
                reply
            }
        };

        // The arm's own transition, before the settle pass's: a park it
        // committed closes its `wait` segment here, and a child wait it
        // ended its `wait-resolve`.
        self.close_wait_park(parked_before, now);
        self.close_wait_resolve(parked_before, resolve_trigger.as_deref(), resolve_timer);
        // The command's transition committed. Whether it resolved a
        // checkpoint, and whether it left the run terminal, is decided here.
        self.note_committed_transition();
        // The inner pass: `apply`'s own sampling scope wraps this call.
        self.settle_side_effects_inner(router, now).await?;
        Ok(reply)
    }

    /// Accepts one delivered exchange, then settles what it made possible.
    pub async fn accept(
        &mut self,
        envelope: &AgentExchangeEnvelope,
        _router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<AgentExchangeReply> {
        self.ensure_recovered(now).await?;
        let resolution_before = self.fan_in_resolution();
        let parked_before = self.parked_group_now();
        let resolve_timer = AgentSegmentTimer::start(now);
        let reply = self.host.accept(envelope, now).await?;
        // The acceptance's own transition, before the crank's: a child's
        // result that ends the wait links the child's span.
        self.close_wait_park(parked_before, now);
        self.close_wait_resolve(parked_before, Some(envelope.telemetry()), resolve_timer);
        if envelope.kind() == AgentExchangeKind::DelegationResult {
            let outcome = if reply.result().is_accepted() {
                "accepted"
            } else {
                "rejected"
            };
            record_agent_domain_counter(
                self.metrics.as_ref(),
                METRIC_AGENT_DELEGATION_RESULTS,
                1,
                &[("outcome", outcome)],
            )
            .ok();
        }
        if envelope.kind() == AgentExchangeKind::HandoffResult {
            let outcome = if reply.result().is_accepted() {
                "accepted"
            } else {
                "rejected"
            };
            record_agent_domain_counter(
                self.metrics.as_ref(),
                crate::observability::METRIC_AGENT_HANDOFF_RESULTS,
                1,
                &[("outcome", outcome)],
            )
            .ok();
        }
        // Accepting a delivered exchange makes *local* progress only: it cranks
        // the loop and hands new effects to the sink. It does **not** deliver the
        // cross-entity exchanges that crank may have committed to the run's
        // journal (a result proposal, a budget settlement). Those are drained by
        // the courier — a command's settle pass, a recovery sweep, `pump` — never
        // synchronously from inside a delivery.
        //
        // Deferring the delivery is what keeps the choreography acyclic. The
        // initiator of `envelope` is, by definition, mid-delivery to this run
        // right now; driving an owed exchange back to it here would re-enter its
        // `accept` before this reply has settled, and a run that owes a
        // settlement to the very task that is re-driving its assignment would
        // recurse without bound. Committing to the journal and returning the
        // reply lets the initiator settle first, exactly as a durable outbox
        // drains on a later turn rather than inside the transition that filled
        // it.
        // The delivered result may have resolved the group here, or the crank
        // below may resolve it from a member send that failed on the way out.
        let progress = self.make_local_progress(now).await;
        self.record_fan_in_resolution(resolution_before);
        progress?;
        Ok(reply)
    }

    /// Whether the cached record shows the run winding down. A facade with
    /// no record cached shows none.
    fn shows_winding_down(&self) -> bool {
        self.state()
            .ok()
            .and_then(AgentRunState::run)
            .is_some_and(AgentRun::winding_down)
    }

    /// The identity of the fan-in resolution the run currently holds: the
    /// group that produced it, and its bounded code.
    ///
    /// The group is part of the identity, not just the code. A resolution is
    /// absorbing and the next committed delegation replaces the whole group,
    /// so two rounds of fan-out that resolve the same way are two
    /// resolutions, while re-reading one resolved group is not.
    fn fan_in_resolution(&self) -> Option<(u64, AgentTimestampMillis, String)> {
        let group = self.state().ok()?.run.as_ref()?.loop_state.fan_in()?;
        let resolution = group.resolution.as_ref()?;
        Some((group.opened_turn, group.opened_at, resolution.code.clone()))
    }

    /// Counts a fan-in resolution this operation persisted, exactly once.
    ///
    /// Every path that can resolve a group — an awaited child's result, the
    /// deadline timer, a member send that failed definitively, and an await
    /// that closed over members which had all already settled — runs through
    /// [`Self::apply`], [`Self::accept`], or a direct
    /// [`Self::settle_side_effects`] sweep, so comparing the resolution
    /// identity across the whole operation reaches all five bounded codes
    /// while the transitions themselves stay free of a metrics handle. An
    /// unchanged identity is a re-read or a replay and counts nothing. A
    /// replacement cannot swallow a count: replacing a group requires a
    /// model-committed delegation, a model turn is answered in its own
    /// operation, and that operation's starting sample already saw the
    /// resolved group.
    fn record_fan_in_resolution(&self, before: Option<(u64, AgentTimestampMillis, String)>) {
        let after = self.fan_in_resolution();
        if after == before {
            return;
        }
        if let Some((.., code)) = after {
            record_agent_domain_counter(
                self.metrics.as_ref(),
                METRIC_AGENT_FAN_IN_RESOLUTIONS,
                1,
                &[("outcome", code.as_str())],
            )
            .ok();
        }
    }

    /// Cranks the loop and dispatches effects, without delivering any owed
    /// cross-entity exchange.
    ///
    /// This is the half of [`Self::settle_side_effects`] that touches only the
    /// run's own state and the effect sink. It is what a delivered exchange is
    /// allowed to trigger; see [`Self::accept`] for why the drive half is not.
    async fn make_local_progress(&mut self, now: AgentTimestampMillis) -> AgentRunResult<()> {
        for _round in 0..AGENT_RUN_MAX_SETTLE_ROUNDS {
            let advanced = self.advance_loop(now).await?;
            // Flush the turn's session memory before assembling the next turn's
            // snapshot, so a snapshot sees the prior turn the loop just recorded.
            let flushed = self.flush_session_memory(now).await?;
            let snapshotted = self.persist_context_snapshots(now).await?;
            let dispatched = self.dispatch_effects(now).await?;
            let decisions = self.flush_decision_events(now).await?;
            if advanced == 0
                && dispatched == 0
                && flushed == 0
                && snapshotted == 0
                && decisions == 0
            {
                break;
            }
        }
        Ok(())
    }

    /// Cranks the loop from durable state alone: advance, dispatch, drive.
    ///
    /// It is safe to call at any time and from any node, because every step reads
    /// what it needs from the durable record — the pass re-materializes that
    /// record first, so a sweep never trusts this facade's cache. Calling it
    /// after a transition, after recovery, or from a sweep are the same
    /// operation — which is exactly what makes a run that was lost between
    /// persisting a wait and dispatching the effect it waits on recoverable.
    ///
    /// Each *advance* is one bounded transition and one compare-and-set, and the
    /// pass stops as soon as the loop reaches a durable wait. Both fences —
    /// [`AGENT_RUN_MAX_LOOP_STEPS_PER_PASS`] and [`AGENT_RUN_MAX_SETTLE_ROUNDS`]
    /// — are there so the handler's work is bounded by construction and not only
    /// by argument ([specification 9.5](../../../docs/plans/rakka-agent/spec.md)).
    pub async fn settle_side_effects(
        &mut self,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<AgentRunProgress> {
        // Re-materialized unconditionally, not merely healed: a run has two
        // writers by construction — the exchange couriers reach it through
        // transports holding their *own* store handles. The command path
        // survives a stale cache because its compare-and-set loses, drops
        // the record, and the retry re-reads — but a sweep that decides it
        // owes nothing from a stale cache performs zero writes, never
        // conflicts, and so would never re-read. `apply` stays on the inner
        // pass: its transition just committed through this facade, so its
        // cache is the head it wrote.
        self.rematerialize(now).await?;
        // A sweep can resolve the group too — an await that closed over
        // members which had all already settled advances here, and a member
        // send that fails definitively settles here — so a direct sweep
        // counts its resolution exactly as `apply` and `accept` do. The
        // inner pass carries no sampling of its own, because `apply` calls
        // it inside its whole-operation scope.
        let resolution_before = self.fan_in_resolution();
        let progress = self.settle_side_effects_inner(router, now).await;
        self.record_fan_in_resolution(resolution_before);
        progress
    }

    /// [`Self::settle_side_effects`] without its metric bookkeeping.
    async fn settle_side_effects_inner(
        &mut self,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<AgentRunProgress> {
        let mut progress = AgentRunProgress::default();
        for _round in 0..AGENT_RUN_MAX_SETTLE_ROUNDS {
            let advanced = self.advance_loop(now).await?;
            // The wind-down's owed workflow-cancel decisions commit before
            // the flush, so a committed cancel effect reaches the outbox in
            // this same round ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
            let cancels = self.commit_workflow_cancels(now).await?;
            let flushed = self.flush_session_memory(now).await?;
            let snapshotted = self.persist_context_snapshots(now).await?;
            let dispatched = self.dispatch_effects(now).await?;
            let decisions = self.flush_decision_events(now).await?;
            // Settling a reply commits a transition of its own: the children's
            // refusals of a parked run's cancel can end it, and so its wait
            // (issue #70). No exchange arriving here caused it, so the
            // resolution links the park alone.
            let parked_before = self.parked_group_now();
            let settle_timer = AgentSegmentTimer::start(now);
            let report = drive_pending_exchanges(&mut self.host, router, now).await?;
            self.close_wait_park(parked_before, now);
            self.close_wait_resolve(parked_before, None, settle_timer);

            progress.transitions += advanced + cancels;
            progress.effects_dispatched += dispatched;
            progress.session_entries_flushed += flushed;
            progress.snapshots_persisted += snapshotted;
            progress.decisions_flushed += decisions;
            progress.settled += report.settled;
            progress.failed += report.failed;
            progress.unsettleable += report.unsettleable.len();
            record_unsettleable_exchanges(self.metrics.as_ref(), &report.unsettleable);

            if advanced == 0
                && cancels == 0
                && dispatched == 0
                && flushed == 0
                && snapshotted == 0
                && decisions == 0
                && report.settled == 0
            {
                break;
            }
        }

        progress.outstanding = self.host.outstanding()?.len();
        Ok(progress)
    }

    /// Appends the session-memory entries a recorded turn owes its store, then
    /// drops the entries the store durably accepted
    /// ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// It is the session-memory analogue of the task entity's history flush: a
    /// crash between the append and the clearing re-drives the append, which is
    /// idempotent on the entry's operation id; a crash before the append leaves
    /// the entry owed in durable state. Neither loses an entry, and neither
    /// writes one twice. A run with no session-memory backend never owes an
    /// entry, so this is a no-op for it.
    async fn flush_session_memory(&mut self, now: AgentTimestampMillis) -> AgentRunResult<usize> {
        let Some(memory) = self.memory.clone() else {
            return Ok(0);
        };
        let pending: Vec<SessionMemoryEntry> = self
            .state()?
            .loop_state()
            .map(|loop_state| loop_state.session_outbox().to_vec())
            .unwrap_or_default();
        if pending.is_empty() {
            return Ok(0);
        }

        let mut flushed = Vec::with_capacity(pending.len());
        for entry in &pending {
            memory.session().append(&self.scope, entry).await?;
            flushed.push(entry.operation_id.clone());
        }

        self.host
            .initiate(now, |state| {
                if let Some(run) = state.run.as_mut() {
                    run.loop_state.clear_flushed_session_entries(&flushed);
                }
                state.updated_at = now;
                Ok(Vec::new())
            })
            .await?;
        Ok(flushed.len())
    }

    /// Appends the decision events recorded transitions owe the sink, then
    /// drops the events the sink durably accepted
    /// ([specification 17.7](../../../docs/plans/rakka-agent/spec.md),
    /// [17.13](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Events are appended only after the transitions that decided them
    /// committed — that is what the outbox *is* — and the append is idempotent
    /// on each event's derived operation id, so a crash between the append and
    /// the clearing re-drives harmlessly. Unlike the session flush, a sink
    /// failure is not an error: telemetry is never a correctness input
    /// ([specification 17.1](../../../docs/plans/rakka-agent/spec.md)), so the
    /// unflushed events stay owed and are retried on the next settle pass.
    async fn flush_decision_events(&mut self, now: AgentTimestampMillis) -> AgentRunResult<usize> {
        let Some(sink) = self.decisions.clone() else {
            return Ok(0);
        };
        let (pending, drops) = {
            let loop_state = self.state()?.loop_state();
            (
                loop_state
                    .map(|loop_state| loop_state.decision_outbox().to_vec())
                    .unwrap_or_default(),
                loop_state.map_or(0, AgentLoopState::decision_drops),
            )
        };
        if drops > 0 {
            // The durable drop counter is the bounded visibility telemetry
            // loss owes ([specification 17.1]); a gauge is idempotent, so a
            // re-driven flush cannot inflate it.
            record_agent_domain_gauge(
                self.metrics.as_ref(),
                METRIC_AGENT_DECISION_DROPS,
                drops as f64,
                &[],
            )
            .ok();
        }
        if pending.is_empty() {
            return Ok(0);
        }

        let mut flushed = Vec::with_capacity(pending.len());
        for event in &pending {
            match sink.append(&self.scope, event).await {
                Ok(status) => {
                    if matches!(
                        status,
                        crate::observability::AgentDecisionWriteStatus::Accepted
                    ) {
                        // Counted on first durable acceptance, so a re-driven
                        // flush of an already-retained event counts nothing.
                        record_agent_domain_counter(
                            self.metrics.as_ref(),
                            METRIC_AGENT_DECISIONS,
                            1,
                            &[
                                ("decision_kind", event.kind.as_label()),
                                ("decision_source", event.source.as_label()),
                            ],
                        )
                        .ok();
                    }
                }
                Err(_) => {
                    record_agent_domain_counter(
                        self.metrics.as_ref(),
                        METRIC_AGENT_TELEMETRY_FLUSH_FAILURES,
                        1,
                        &[("signal", "decision-events")],
                    )
                    .ok();
                    break;
                }
            }
            flushed.push(event.operation_id.clone());
        }
        if flushed.is_empty() {
            return Ok(0);
        }

        self.host
            .initiate(now, |state| {
                if let Some(run) = state.run.as_mut() {
                    run.loop_state.clear_flushed_decisions(&flushed);
                }
                state.updated_at = now;
                Ok(Vec::new())
            })
            .await?;
        Ok(flushed.len())
    }

    /// Assembles and persists the immutable context snapshot for every
    /// outstanding model effect that does not yet have one
    /// ([specification 13.5](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The snapshot is content-addressed by the effect's context reference and
    /// persisted before the effect is dispatched, so it exists before the model
    /// call the effect represents. It is immutable: a re-driven pass — a retry,
    /// a recovery — finds the snapshot already stored and reuses it, even when
    /// session memory has been appended to or the retrieval index has moved
    /// since, which is what stops a dispatcher retry from silently changing the
    /// model's input. Assembly runs through
    /// [`crate::retrieval::assemble_context`], which fills the private
    /// selections when a retrieval bundle is wired; a run with no
    /// session-memory backend keeps only the opaque reference, so this is a
    /// no-op for it.
    async fn persist_context_snapshots(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<usize> {
        let Some(memory) = self.memory.clone() else {
            return Ok(0);
        };
        let pending: Vec<(u64, AgentContextSnapshotRef)> = self
            .state()?
            .loop_state()
            .map(|loop_state| {
                loop_state
                    .outstanding_effects()
                    .filter_map(|effect| match &effect.request {
                        AgentRunEffectRequest::Model { context, .. } => {
                            Some((effect.turn, context.clone()))
                        }
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        if pending.is_empty() {
            return Ok(0);
        }
        // What this run was delegated narrows what it may read communally. It
        // is fixed when the run accepts its assignment, so one read serves
        // every snapshot of this pass.
        let delegation: Option<crate::delegation::AgentRunDelegationEnvelope> = self
            .state()?
            .loop_state()
            .and_then(|loop_state| loop_state.delegation_envelope().cloned());

        let mut persisted = 0;
        for (turn, reference) in pending {
            if memory
                .snapshots()
                .load(&self.scope, &reference)
                .await?
                .is_some()
            {
                // The snapshot already exists and is immutable — reuse it.
                continue;
            }
            let assembled = crate::retrieval::assemble_context(
                &memory,
                &self.scope,
                delegation.as_ref(),
                &reference,
                turn,
                AgentRevisionNumber::INITIAL,
                now,
            )
            .await?;
            memory.snapshots().persist(&assembled.snapshot).await?;
            persisted += 1;

            let report = assembled.retrieval;
            if report.attempted {
                let backend = memory
                    .retrieval()
                    .map_or("none", |retrieval| retrieval.retriever().backend_name());
                record_agent_domain_counter(
                    self.metrics.as_ref(),
                    METRIC_AGENT_MEMORY_RETRIEVALS,
                    1,
                    &[("backend", backend), ("outcome", report.outcome_label())],
                )
                .ok();
                for (outcome, count) in [
                    ("blocked", report.blocked),
                    ("transformed", report.transformed),
                    ("reported", report.reported),
                    ("checkpoint-refused", report.checkpoint_refused),
                    ("rejected", report.rejected),
                    // A ranked identity the authoritative store does not hold
                    // in this scope. Counted separately from `rejected`
                    // because it means the retriever and the store disagree
                    // about what this agent has, which is a different — and
                    // more alarming — condition than a record the query
                    // simply does not admit.
                    ("unverified", report.unverified),
                    // Not a failure and not a disagreement about one record:
                    // the ranking was longer than this deployment resolves,
                    // so its tail was never read. Emitted here because a
                    // persistently capped walk is index drift or a retriever
                    // ignoring the limit its query names.
                    ("resolution-capped", usize::from(report.resolution_capped)),
                ] {
                    if count > 0 {
                        record_agent_domain_counter(
                            self.metrics.as_ref(),
                            METRIC_AGENT_MEMORY_INGRESS_OUTCOMES,
                            count as u64,
                            &[("outcome", outcome)],
                        )
                        .ok();
                    }
                }
            }

            // The communal tier, under its own two names: the metric name is
            // what tells the tiers apart. Counted for every snapshot of a run
            // that carries a communal bundle, so a turn that searched nothing
            // is a visible `skipped` rather than a missing series.
            if let Some(bundle) = memory.communal_retrieval() {
                let report = assembled.communal;
                record_agent_domain_counter(
                    self.metrics.as_ref(),
                    METRIC_AGENT_COMMUNAL_RETRIEVALS,
                    1,
                    &[
                        ("backend", bundle.retriever().backend_name()),
                        ("outcome", report.outcome_label()),
                    ],
                )
                .ok();
                for (outcome, count) in [
                    ("blocked", report.blocked),
                    ("transformed", report.transformed),
                    ("reported", report.reported),
                    ("checkpoint-refused", report.checkpoint_refused),
                    ("rejected", report.rejected),
                    // The retriever named a claim the authority does not hold
                    // in the space that was searched: the two disagree about
                    // what the space holds.
                    ("unverified", report.unverified),
                    ("resolution-capped", usize::from(report.resolution_capped)),
                    // A searched space holds claims its index does not cover,
                    // so this selection could not consider them. The
                    // deployment's indexing pass is behind.
                    ("index-incomplete", usize::from(report.index_incomplete)),
                    // The run is granted more spaces than its policy searches.
                    ("spaces-capped", usize::from(report.spaces_capped)),
                ] {
                    if count > 0 {
                        record_agent_domain_counter(
                            self.metrics.as_ref(),
                            METRIC_AGENT_COMMUNAL_INGRESS_OUTCOMES,
                            count as u64,
                            &[("outcome", outcome)],
                        )
                        .ok();
                    }
                }
            }
        }
        Ok(persisted)
    }

    /// Advances the loop one bounded transition at a time until it reaches a
    /// durable wait.
    async fn advance_loop(&mut self, now: AgentTimestampMillis) -> AgentRunResult<usize> {
        let mut transitions = 0;
        // The resident execution slice: everything this activation advances
        // before it returns the run to a durable wait. It is the bounded
        // active invocation of specification 17.4 — a *turn* spans a durable
        // model round trip and cannot be one live span without holding one
        // open across passivation, which 17.4 forbids.
        let invocation = self
            .segments
            .is_some()
            .then(|| AgentSegmentTimer::start(now));
        for _step in 0..AGENT_RUN_MAX_LOOP_STEPS_PER_PASS {
            // A record wedged by a binary before gap slice 3 cannot advance,
            // but one step rests its turn and it can thereafter
            // ([`AgentRun::needs_turn_rest`]). A park a binary before issue
            // #106 left unresolvable is repaired the same way, and so is an
            // ended run's outside-the-turn park (#120)
            // ([`AgentRun::needs_park_repair`]), and a park a binary before
            // issue #131 left standing after its answer
            // ([`AgentRun::needs_unpark`]), and an approval wait a binary
            // before issue #166 left standing after its gate closed
            // ([`AgentRun::needs_gate_wait_release`]), and a gate a binary
            // before issue #133 left waiting with nothing to gate
            // ([`AgentRun::needs_gate_close`]), and a decided end an older
            // binary left waiting with no call out
            // ([`AgentRun::needs_decided_end`]), and a wind-down an older
            // binary left waiting for a proposal its task had answered
            // ([`AgentRunState::needs_answered_proposal_drop`]), and a call
            // an older binary committed on a run that was winding down, and
            // never sent, or a status it left such a run that permits the
            // loop a step ([`AgentRun::needs_wind_down_rest`]), and a run a
            // binary before issue #186 left going past an unknown outcome
            // ([`AgentRun::needs_park`]), and a turn a binary before issue
            // #189 rested over a call of its own
            // ([`AgentRun::needs_turn_reopen`]).
            let can_advance = self.state()?.needs_answered_proposal_drop()
                || self.state()?.run().is_some_and(|run| {
                    run.can_advance()
                        || run.needs_turn_rest()
                        || run.needs_park_repair()
                        || run.needs_unpark()
                        || run.needs_gate_wait_release()
                        || run.needs_decided_end()
                        || run.needs_wind_down_rest()
                        || run.needs_park()
                        || run.needs_turn_reopen()
                        || run.needs_gate_close()
                });
            if !can_advance {
                break;
            }

            let mut rejection = None;
            let policies = self.policies.clone();
            let session_memory = self.memory.is_some();
            let delegation = self.delegation.clone();
            let workflow = self.workflow_tools.clone();
            let phase = self
                .state()?
                .loop_state()
                .map_or("none", |loop_state| loop_state.phase().as_label());
            // The turn's measurements are read before the fold, because the
            // fold consumes the pending turn. The turn's start is the durable
            // acceptance of the model effect it waited on, so the duration
            // spans the passivation, recovery, and shard movement a turn may
            // cross — which a live segment could not.
            // A repair step commits without folding the turn, so it is not
            // the step to measure: the fold that follows it is. Measuring
            // both counted a record healed at `RecordingTurn` twice.
            let repairs = self.state()?.needs_answered_proposal_drop()
                || self.state()?.run().is_some_and(|run| {
                    run.needs_park_repair()
                        || run.needs_unpark()
                        || run.needs_gate_wait_release()
                        || run.needs_decided_end()
                        || run.needs_wind_down_rest()
                        || run.needs_park()
                        || run.needs_turn_reopen()
                        || run.needs_gate_close()
                        || run.needs_turn_rest()
                });
            let turn_measurements = (!repairs && phase == AgentLoopPhase::RecordingTurn.as_label())
                .then(|| {
                    self.state().ok().and_then(|state| {
                        state.loop_state().map(|loop_state| {
                            let turn = loop_state.turn();
                            let started_at = loop_state
                                .effects()
                                .iter()
                                .filter(|effect| effect.turn == turn)
                                .map(|effect| effect.created_at)
                                .min();
                            (loop_state.pending_turn().map(|turn| turn.usage), started_at)
                        })
                    })
                })
                .flatten();
            // Read before the transition so the segment can name exactly what
            // *this* transition added: the decisions it committed, and whether
            // it opened a checkpoint. A post-hoc read alone could not tell a
            // decision this transition made from one an earlier pass owed.
            // The mark is a set of *identities*, not a pair of lengths — see
            // [`segment_marks`].
            let (marks, settings_revision) = self
                .state()
                .ok()
                .and_then(|state| {
                    state.loop_state().map(|loop_state| {
                        (
                            segment_marks(loop_state),
                            loop_state.agent_settings_revision(),
                        )
                    })
                })
                .unwrap_or_else(|| (AgentSegmentMarks::default(), AgentRevisionNumber::INITIAL));
            let transition_segment = AgentSegmentTimer::start(now);
            let committed = self
                .host
                .initiate(now, |state| {
                    match advance_once(
                        state,
                        &policies,
                        session_memory,
                        delegation.as_ref(),
                        workflow.as_ref(),
                        now,
                    ) {
                        Ok(owed) => Ok(owed),
                        Err(error) => {
                            let carried = AgentChoreographyError::from(error.clone());
                            rejection = Some(error);
                            Err(carried)
                        }
                    }
                })
                .await;

            match rejection {
                // The step would have committed a call and the record has no
                // room for it. Its transition was discarded, so this one
                // starts from the record before it, and fails the run. Lost,
                // it is made again by the next pass, whose step is refused
                // the same way (issue #266).
                Some(AgentRunError::MaterializedStateTooLarge { .. }) => {
                    self.host
                        .initiate(now, |state| {
                            fail_full_run(state, now).map_err(AgentChoreographyError::from)
                        })
                        .await?;
                }
                Some(rejection) => return Err(rejection),
                None => {
                    committed?;
                }
            }
            transitions += 1;
            record_agent_domain_counter(
                self.metrics.as_ref(),
                METRIC_AGENT_RUN_TRANSITIONS,
                1,
                &[("phase", phase)],
            )
            .ok();
            // The transition committed, so the decisions it carried are
            // durable; the segment describes work that actually happened. The
            // persisted context is what links it to the operation that
            // scheduled the effect this transition acted on.
            let (decisions, opened) = self
                .state()
                .ok()
                .and_then(|state| {
                    state
                        .loop_state()
                        .map(|loop_state| segment_additions(loop_state, &marks))
                })
                .unwrap_or_default();
            self.close_segment(
                transition_segment
                    .close(AgentSegmentOperation::Decide { phase })
                    .attribute(
                        SEGMENT_ATTR_SETTINGS_REVISION,
                        settings_revision.get().to_string(),
                    )
                    .decisions(decisions)
                    .ok(),
            );
            self.close_checkpoint_open_segments(opened, now);
            self.close_wait_park(marks.parked, now);
            self.close_wait_resolve(marks.parked, None, AgentSegmentTimer::start(now));
            if let Some((usage, started_at)) = turn_measurements {
                if let Some(started_at) = started_at {
                    record_agent_domain_duration(
                        self.metrics.as_ref(),
                        METRIC_AGENT_TURN_DURATION,
                        started_at,
                        now,
                        &[("outcome", "recorded")],
                    )
                    .ok();
                }
                // Only what the provider reported, and *per direction* rather
                // than in aggregate. The guard used to be on the total, and the
                // recording under it unconditional, so a provider reporting only
                // completion tokens — a streaming adapter, typically — passed it
                // and then wrote a fabricated `input = 0` on every turn. The
                // first bucket of `AGENT_COUNT_BUCKETS` starts at 1, so those
                // zeros land beside genuine one-token prompts and drag every
                // input percentile toward zero.
                //
                // A zero here is not evidence of a zero. `AgentModelUsage`
                // carries plain counts and documents an unreported dimension as
                // zero, so at this boundary "the provider said nothing" and "the
                // provider said none" are the same value. Recording neither is
                // the honest reading, and it is the one the instrument's own
                // doc promises.
                if let Some(usage) = usage {
                    for (direction, tokens) in [
                        ("input", usage.input_tokens),
                        ("output", usage.output_tokens),
                    ] {
                        if tokens == 0 {
                            continue;
                        }
                        record_agent_domain_histogram(
                            self.metrics.as_ref(),
                            METRIC_AGENT_MODEL_TOKENS,
                            tokens as f64,
                            &[("direction", direction)],
                        )
                        .ok();
                    }
                }
            }
        }
        if let Some(invocation) = invocation {
            if transitions > 0 {
                self.close_segment(
                    invocation
                        .close(AgentSegmentOperation::InvokeAgent { agent_name: None })
                        .ok()
                        .attribute(SEGMENT_ATTR_LOOP_TRANSITIONS, transitions.to_string()),
                );
            }
        }
        Ok(transitions)
    }

    /// Closes one segment into the wired sink, attaching the run's identity
    /// and the trace context its durable state carries.
    ///
    /// Identity is attached here rather than at each call site so no segment
    /// can be emitted without it, and the trace context comes from the loop
    /// state — the context the command that activated this run carried — so a
    /// segment links to the operation that caused it across every passivation
    /// and shard movement in between.
    fn close_segment(&self, segment: crate::observability::AgentTelemetrySegment) {
        self.close_segment_linked(segment, Vec::new());
    }

    /// The trace context the run's durable state carries.
    fn loop_telemetry(&self) -> AgentTelemetryContext {
        self.state()
            .ok()
            .and_then(|state| {
                state
                    .loop_state()
                    .map(|loop_state| loop_state.telemetry().clone())
            })
            .unwrap_or_default()
    }

    /// Records what the transition just committed, before the settle pass
    /// can drop the record it is read from.
    fn note_committed_transition(&mut self) {
        let committed = self.state().ok().and_then(|state| {
            let loop_state = state.loop_state()?;
            Some(CommittedTransition {
                resolved: self.resolving.as_ref().is_some_and(|checkpoint_id| {
                    !loop_state
                        .open_checkpoints()
                        .iter()
                        .any(|checkpoint| checkpoint.checkpoint_id == *checkpoint_id)
                }),
                terminal: state.status().is_some_and(AgentRunStatus::is_terminal),
                winding_down: state.run().is_some_and(AgentRun::winding_down),
            })
        });
        self.committed = committed;
    }

    /// [`Self::close_segment`] with span links appended to the run's context:
    /// the segment stays a child of the operation that activated the run, and
    /// the links name what else caused it.
    fn close_segment_linked(
        &self,
        segment: crate::observability::AgentTelemetrySegment,
        links: Vec<AgentSpanLink>,
    ) {
        self.close_segment_under(segment, self.loop_telemetry(), links);
    }

    /// [`Self::close_segment_linked`] under a context the caller read
    /// earlier, for a segment closed after the cached record may be gone.
    fn close_segment_under(
        &self,
        segment: crate::observability::AgentTelemetrySegment,
        telemetry: AgentTelemetryContext,
        links: Vec<AgentSpanLink>,
    ) {
        let Some(sink) = self.segments.as_ref() else {
            return;
        };
        let telemetry = if links.is_empty() {
            telemetry
        } else {
            agent_linked_telemetry_context(&telemetry, links)
        };
        sink.record(
            &segment
                .identity(AgentSegmentIdentity::of_run(&self.scope))
                .telemetry(telemetry),
        );
    }

    /// Closes one `checkpoint-open` segment per checkpoint a committed
    /// transition opened.
    ///
    /// The segment ends after the durable park, which is the commit that
    /// opened it: specification 17.11 requires the opening span to end once
    /// the wait and its notification are accepted, and forbids holding a span
    /// object across the wait itself. It exports under the parked identity the
    /// record stores, so the resolution links to it by name.
    ///
    /// A reconciliation park is the *indeterminate transition* of
    /// [specification 17.9](../../../docs/plans/rakka-agent/spec.md): an error
    /// event a retention policy keeps, linking the attempt whose outcome could
    /// not be established and — forward, by derived identity — the
    /// reconciliation decision the run now waits for.
    fn close_checkpoint_open_segments(
        &self,
        opened: Vec<OpenedCheckpoint>,
        now: AgentTimestampMillis,
    ) {
        if self.segments.is_none() || opened.is_empty() {
            return;
        }
        for checkpoint in opened {
            let effect = self.state().ok().and_then(|state| {
                state.loop_state().and_then(|loop_state| {
                    loop_state
                        .effects()
                        .iter()
                        .find(|effect| effect.effect_id == checkpoint.effect_id)
                        .cloned()
                })
            });
            let mut segment = AgentSegmentTimer::start(now)
                .close(AgentSegmentOperation::CheckpointOpen)
                .attribute(SEGMENT_ATTR_CHECKPOINT_KIND, checkpoint.kind.as_label());
            let mut links = Vec::new();
            if let Some(effect) = &effect {
                if let Some(parked) = AgentCheckpoint::parked_span_identity(
                    &effect.telemetry,
                    &checkpoint.checkpoint_id,
                ) {
                    segment = segment.span_id(parked.span_id);
                }
                if checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation {
                    links = indeterminate_transition_links(effect, &checkpoint.checkpoint_id);
                    let code = effect.last_error_code.clone().unwrap_or_else(|| {
                        AgentRunEffectStatus::Indeterminate.as_label().to_string()
                    });
                    segment = segment
                        .attribute(
                            SEGMENT_ATTR_EFFECT_STATUS,
                            AgentRunEffectStatus::Indeterminate.as_label(),
                        )
                        .attribute(SEGMENT_ATTR_EFFECT_ATTEMPT, effect.attempts.to_string())
                        .failed("rakka.agent.effect", code);
                }
            }
            let segment =
                if checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation {
                    segment
                } else {
                    segment.ok()
                };
            self.close_segment_linked(segment, links);
        }
    }

    /// The fan-in group the cached record shows the run parked on
    /// ([`parked_group`]).
    fn parked_group_now(&self) -> Option<(u64, AgentTimestampMillis)> {
        self.state()
            .ok()
            .and_then(AgentRunState::loop_state)
            .and_then(parked_group)
    }

    /// Closes the `wait` segment of a park the transition just committed:
    /// the run is parked on a group after it, and was not parked on that
    /// group before it (issue #70,
    /// [specification 17.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The segment ends at the durable park, as `checkpoint-open` does, and
    /// exports under the identity derived from the run's context, the run and
    /// the group ([`crate::fan_in::AgentFanInCell::parked_span_identity`]), so the
    /// transition that resolves the group links to it without either storing
    /// it.
    fn close_wait_park(
        &self,
        before: Option<(u64, AgentTimestampMillis)>,
        now: AgentTimestampMillis,
    ) {
        if self.segments.is_none() {
            return;
        }
        let Some(loop_state) = self.state().ok().and_then(AgentRunState::loop_state) else {
            return;
        };
        let Some(after) = parked_group(loop_state) else {
            return;
        };
        if before == Some(after) {
            return;
        }
        let Some(group) = loop_state.fan_in() else {
            return;
        };
        let mut segment = AgentSegmentTimer::start(now)
            .close(AgentSegmentOperation::Wait {
                kind: AGENT_WAIT_KIND_CHILDREN,
            })
            .attribute(SEGMENT_ATTR_WAIT_KIND, AGENT_WAIT_KIND_CHILDREN)
            .attribute(SEGMENT_ATTR_FAN_IN_POLICY, group.policy.as_label());
        if let Some(identity) = group.parked_span_identity(self.scope(), loop_state.telemetry()) {
            segment = segment.span_id(identity.span_id);
        }
        self.close_segment(segment.ok());
    }

    /// Closes the `wait-resolve` segment of a child wait the transition just
    /// ended: the run was parked on `before` ahead of it and is not parked on
    /// that group after it (issue #70). The child wait's counterpart to
    /// `checkpoint-resolve`: its subject is the resolving transition, so it
    /// closes here, before the settle pass, whatever that pass does next.
    ///
    /// It links the park and `trigger`, the request, exchange or timer whose
    /// own transition ended the wait ([`parked_wait_links`]). A crank step
    /// has no trigger.
    fn close_wait_resolve(
        &self,
        before: Option<(u64, AgentTimestampMillis)>,
        trigger: Option<&AgentTelemetryContext>,
        timer: AgentSegmentTimer,
    ) {
        let Some(before) = before else {
            return;
        };
        if self.segments.is_none() {
            return;
        }
        let Some(loop_state) = self.state().ok().and_then(AgentRunState::loop_state) else {
            return;
        };
        if parked_group(loop_state) == Some(before) {
            return;
        }
        let mut segment = timer
            .close(AgentSegmentOperation::WaitResolve {
                kind: AGENT_WAIT_KIND_CHILDREN,
            })
            .attribute(SEGMENT_ATTR_WAIT_KIND, AGENT_WAIT_KIND_CHILDREN);
        if let Some(resolution) = loop_state
            .fan_in()
            .filter(|cell| (cell.opened_turn, cell.opened_at) == before)
            .and_then(|cell| cell.resolution.as_ref())
        {
            segment = segment.attribute(SEGMENT_ATTR_FAN_IN_RESOLUTION, resolution.code.clone());
        }
        let links = parked_wait_links(self.scope(), loop_state, before, trigger);
        self.close_segment_under(segment.ok(), loop_state.telemetry().clone(), links);
    }

    /// The marks a command's transition is measured against, read from the
    /// cached record before the transition: [`segment_marks`] of its loop
    /// state, or none when the run has no loop yet.
    fn current_segment_marks(&self) -> AgentSegmentMarks {
        self.state()
            .ok()
            .and_then(|state| state.loop_state().map(segment_marks))
            .unwrap_or_default()
    }

    /// Closes one `checkpoint-open` segment per checkpoint a committed command
    /// transition opened, diffed by identity against `marks` read before it
    /// ([`Self::current_segment_marks`]), so a gate already open is not
    /// exported again.
    ///
    /// The `PromoteMemory`, `AppendClaim` and `EvaluateGoal` arms call it after
    /// their transition commits, and so do the `ResolveIndeterminateEffect`
    /// and `ResolveCheckpoint` arms, whose `ConfirmedNotExecuted` re-sends a
    /// gated effect behind the new generation's gate (issue #126). Without it
    /// the gate those commands open would park without its segment, and the
    /// gate's later resolution would link a parked span that was never
    /// exported
    /// ([specification 17.11](../../../docs/plans/rakka-agent/spec.md)). The
    /// two halves are synchronous, around the arm's own `transition` call,
    /// rather than an async wrapper: a wrapper grows
    /// [`Self::apply_command`]'s future (it holds the transition closure a
    /// second time).
    fn close_checkpoint_open_segments_since(
        &self,
        marks: &AgentSegmentMarks,
        now: AgentTimestampMillis,
    ) {
        let opened = self
            .state()
            .ok()
            .and_then(|state| {
                state
                    .loop_state()
                    .map(|loop_state| segment_additions(loop_state, marks).1)
            })
            .unwrap_or_default();
        self.close_checkpoint_open_segments(opened, now);
    }

    /// The checkpoint `command` resolves, when it is one of the two resolution
    /// commands and the checkpoint is open — read before the transition, which
    /// drops the record.
    fn resolving_checkpoint(&self, command: &AgentRunEntityCommand) -> Option<ResolvingCheckpoint> {
        let (checkpoint_id, request) = match command {
            AgentRunEntityCommand::ResolveCheckpoint {
                checkpoint_id,
                telemetry,
                ..
            } => (checkpoint_id.clone(), telemetry.clone()),
            AgentRunEntityCommand::ResolveIndeterminateEffect {
                effect_id,
                generation,
                telemetry,
                ..
            } => (
                AgentCheckpoint::id_for_effect(
                    effect_id,
                    *generation,
                    AgentCheckpointKind::IndeterminateEffectReconciliation,
                ),
                telemetry.clone(),
            ),
            _ => return None,
        };
        let loop_state = self.state().ok()?.loop_state()?;
        let checkpoint = loop_state
            .open_checkpoints()
            .iter()
            .find(|checkpoint| checkpoint.checkpoint_id == checkpoint_id)?;
        let effect_telemetry = loop_state
            .effects()
            .iter()
            .find(|effect| effect.effect_id == checkpoint.bound_effect.effect_id)
            .map(|effect| effect.telemetry.clone())
            .unwrap_or_default();
        Some(ResolvingCheckpoint {
            kind: checkpoint.kind,
            parked: checkpoint.telemetry.clone(),
            effect_telemetry,
            checkpoint_id,
            request,
            run: loop_state.telemetry().clone(),
        })
    }

    /// Commits the workflow-cancel decisions a wind-down or straggler chase
    /// owes ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)):
    /// for each started, unsettled invocation in a cancelled scope, either
    /// the `WorkflowCancelCall` effect — gated on the descriptor's declared
    /// `supports_cancellation`, and reserving its attempts like the
    /// compensation it parallels, never refused for the run's (issue #257) —
    /// or a durable `Unsupported` disposition: the request's observable
    /// outcome when no effect may exist, leaving the parent to wait for the
    /// child's natural terminal result. This build never records
    /// `Unaffordable`, and reads a cell an earlier build recorded it on as
    /// undecided: this pass records that cell's decision, the cancel or
    /// `Unsupported`, and the decision replaces the mark. A cell past the
    /// batch's bound below waits for a later pass, as an undecided cell
    /// always has.
    ///
    /// Re-derivable: the cell's disposition is the durable once-guard, so a
    /// pass lost between the wind-down and this commit re-derives the same
    /// decision, and a re-entered pass commits nothing.
    ///
    /// Two bounds are deliberate. A **terminal** run commits nothing: it
    /// dispatches nothing, so an effect recorded here could never leave, and
    /// its cell would claim a request that was never made. For a cancelled
    /// scope that costs nothing — `awaits_children` holds the wind-down open
    /// until every child settles, so the chase always gets its chance before
    /// terminal. For a *normally completing* parent the straggler chase is
    /// therefore best-effort by construction: fan-in never blocks the
    /// parent's own completion (slice 4.4), so a parent that completes in the
    /// same window leaves its straggler running, exactly as it did before the
    /// chase existed. And the batch stops at the per-run outstanding-effect
    /// bound rather than overflowing it, because an overflow would abort the
    /// whole transition and re-abort identically on every later pass.
    async fn commit_workflow_cancels(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<usize> {
        let owed: Vec<AgentWorkflowInvocationId> = {
            let state = self.state()?;
            match state.run() {
                // The guard in the transition below commits nothing for a
                // terminal run, so none is opened for one. An empty
                // transition still writes the record, and an ended run that
                // still chases a cell, such as one an earlier build recorded
                // `Unaffordable` (issue #257), would be written on every
                // pass.
                Some(run) if run.status.is_terminal() => return Ok(0),
                Some(run) => chased_workflow_invocations(run),
                None => return Ok(0),
            }
        };
        if owed.is_empty() {
            return Ok(0);
        }
        let scope = self.scope.clone();
        let policies = self.policies.clone();
        let config = self.workflow_tools.clone();
        let mut committed = 0usize;
        let mut rejection = None;
        let outcome = self
            .host
            .initiate(now, |state| {
                let mut step = |state: &mut AgentRunState| -> AgentRunResult<()> {
                    use crate::workflow_tool::{
                        AgentWorkflowCancelDisposition, AgentWorkflowInvocationStatus,
                    };

                    let Some(run) = state.run.as_mut() else {
                        return Ok(());
                    };
                    if run.status.is_terminal() {
                        // A terminal run dispatches nothing, so committing a
                        // cancel effect here would persist a request that can
                        // never leave — and its cell disposition would claim
                        // one was made. The chase is best-effort *before* the
                        // parent terminalizes; a cancelled scope always gets
                        // its chance, because `awaits_children` holds the
                        // wind-down open until every child settles.
                        return Ok(());
                    }
                    let reason = chase_reason(run);
                    for invocation_id in &owed {
                        let Some(cell) = run.loop_state.workflow_invocation(invocation_id) else {
                            continue;
                        };
                        // A cell an earlier build recorded `Unaffordable` is
                        // undecided here, as in the chase (issue #257): the
                        // decision this pass records replaces the mark. An
                        // earlier build in the same fleet may record
                        // `Unaffordable` again, and the next pass of this
                        // build repairs it again.
                        if !cell.cancel_undecided()
                            || cell.child_settled()
                            || !matches!(cell.status, AgentWorkflowInvocationStatus::Started { .. })
                        {
                            continue;
                        }
                        let record = cell.record.clone();
                        let supported = config
                            .as_ref()
                            .and_then(|config| config.descriptor(&record.workflow_tool))
                            .is_some_and(|descriptor| descriptor.supports_cancellation);
                        if !supported {
                            if let Some(cell) =
                                run.loop_state.workflow_invocation_mut(invocation_id)
                            {
                                cell.record_cancel_disposition(
                                    AgentWorkflowCancelDisposition::Unsupported,
                                );
                            }
                            committed += 1;
                            continue;
                        }
                        if run.loop_state.outstanding_effects().count()
                            >= crate::effect::AGENT_RUN_MAX_PENDING_EFFECTS
                        {
                            // The per-run outstanding-effect bound is this
                            // batch's ceiling: a run may hold more chaseable
                            // invocations than dispatch slots, and committing
                            // past the bound would abort the whole
                            // transition — which, re-derived from unchanged
                            // durable state, would abort identically forever.
                            // The remaining cells stay undecided and a later
                            // pass commits them once the dispatched cancels
                            // settle and free their slots. Progress is
                            // guaranteed: a cancel is exempt from the
                            // wind-down flush fence, so it dispatches and
                            // settles even while the run winds down.
                            break;
                        }
                        let request = AgentRunEffectRequest::WorkflowCancel {
                            invocation: record,
                            reason: reason.clone(),
                        };
                        let spec = policies.spec_for(&request).clone();
                        // Reserved, never refused: the cancel is not the
                        // agent's own work, so the run's attempts do not
                        // bound it, and a child is always told to stop
                        // (issue #257). This build never records
                        // `Unaffordable`.
                        run.loop_state.budget_mut().hold_attempts(spec.max_attempts);
                        let turn = run.loop_state.turn();
                        let slot = run.loop_state.next_effect_slot();
                        let settings_revision = run.loop_state.agent_settings_revision();
                        let effect = AgentRunEffect::new(
                            &scope,
                            turn,
                            slot,
                            request,
                            &spec,
                            settings_revision,
                            now,
                        )?;
                        let effect_id = effect.effect_id.clone();
                        run.loop_state.record_effect(effect)?;
                        if let Some(cell) = run.loop_state.workflow_invocation_mut(invocation_id) {
                            cell.record_cancel_disposition(
                                AgentWorkflowCancelDisposition::Committed { effect: effect_id },
                            );
                        }
                        committed += 1;
                    }
                    state.updated_at = now;
                    Ok(())
                };
                match step(state) {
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
        outcome?;
        Ok(committed)
    }

    /// Makes the loop's committed effects dispatchable, then hands every
    /// dispatchable, unresolved effect to the sink.
    ///
    /// Which effects the first half marks `Ready` is decided inside its own
    /// transition, from the state that transition commits
    /// ([`AgentLoopState::send_plan`]). The kinds a turn commits wait for a
    /// slot under the run's limit on calls at once, and go out as earlier
    /// calls come back: those that hold a grant first, then the rest, each
    /// in the order the run recorded them. Every other kind goes out at
    /// once. Nothing is written when nothing can be sent. The second half is
    /// the same for every effect `Ready`, whenever it was marked.
    ///
    /// No call a turn committed is made `Ready` past either of the run's time
    /// limits, in any run. One made `Ready` before a limit, whose sink write
    /// was lost, is handed to the sink again by a later flush, past the limit
    /// or not, as the second half does for every effect `Ready`. When the
    /// plan takes a call with a limit reached, the same transition sends
    /// none of the calls it took and ends the run
    /// [`BudgetExhausted`](AgentRunTerminalReason::BudgetExhausted) on that
    /// limit, through `end_when_settled`: what the run never sent is
    /// cancelled and any gate of it closed, a call still out is waited for,
    /// and the transition carries the exchanges the end owes. The end comes
    /// first, and the plan is made again for a run that is winding down, so
    /// nothing the fence forbids is made `Ready` beside it. What this returns
    /// counts only the effects marked: the end's decision events and the
    /// exchanges it owes are flushed and driven later in the same round.
    ///
    /// The ordering is the fence's foundation: the transition that marks an
    /// effect `Ready` commits **before** any sink write for it starts, so a
    /// `Pending` effect has provably never reached the outbox and a
    /// cancellation can fence it in place with nothing abandoned
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)). The
    /// price is that `Ready` does not prove the sink write landed — so the
    /// flush re-drives the idempotent write for every `Ready` effect until a
    /// result resolves it. The sink deduplicates on the dispatch ticket id,
    /// which is why neither a crash between the two steps nor shard movement
    /// can dispatch one generation twice
    /// ([specification 15](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A run that is winding down — cancelled, or stopped by a failed effect —
    /// flushes only the kinds exempt from the fence
    /// ([`AgentRunEffectKind::exempt_from_wind_down_fence`]): handing any
    /// other fenced effect to the outbox would be exactly the new dispatch the
    /// fence forbids. Work that already reached the dispatch layer settles
    /// truthfully there. A run that has *ended* is the far end of the same
    /// wind-down and flushes the same exempt kinds — a promotion or claim
    /// accepted inside the post-terminal window rides this path — and nothing
    /// else, since everything else was fenced at the terminal transition.
    async fn dispatch_effects(&mut self, now: AgentTimestampMillis) -> AgentRunResult<usize> {
        // Only a *dispatchable* pending effect is made ready: a checkpoint-gated
        // effect with no grant stays `Pending`, parked behind its approval
        // checkpoint, and never reaches the sink until a resolution stores the
        // grant ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
        //
        // A run that is winding down, or has ended, flushes only the exempt
        // kinds: handing any other fenced work to the outbox would be exactly
        // the new dispatch the fence forbids, while a compensation is the
        // piece of new work an operator's `Compensate` decision explicitly
        // authorized after the fence
        // ([specification 12.5](../../../docs/plans/rakka-agent/spec.md)) and
        // a promotion or claim append is a copy of work already recorded.
        //
        // The plan read here only decides whether to write: something to
        // send, or an end for time. The transition decides again from the
        // state it commits, so the effects it marks are exactly those that
        // state has room for.
        let sendable = {
            let state = self.state()?;
            let winding_down = sends_only_exempt_kinds(state);
            state.loop_state().is_some_and(|loop_state| {
                let plan = loop_state.send_plan(winding_down, now);
                !plan.ready.is_empty() || plan.past_deadline.is_some()
            })
        };

        let mut changed = 0_usize;
        if sendable {
            let mut rejection = None;
            let committed = self
                .host
                .initiate(now, |state| match send_step(state, now) {
                    Ok((marked, owed)) => {
                        changed = marked;
                        Ok(owed)
                    }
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
        }

        // Read after the transition: one that ended the run left it winding
        // down, or ended, and such a run hands only the exempt kinds over.
        let winding_down = sends_only_exempt_kinds(self.state()?);
        let ready = self
            .state()?
            .loop_state()
            .map(AgentLoopState::ready_effects)
            .unwrap_or_default();
        let (records, kinds): (Vec<_>, Vec<_>) = ready
            .iter()
            .filter(|effect| !winding_down || effect.kind().exempt_from_wind_down_fence())
            .map(|effect| {
                (
                    effect.to_workflow_effect(&self.scope),
                    effect.kind().as_label(),
                )
            })
            .unzip();
        if records.is_empty() {
            return Ok(changed);
        }

        // One call hands the round's effects over, so a sink that can accept
        // them for one store read does (issue #25): the flush re-sends every
        // ready effect on every round, and per-effect reads would multiply.
        //
        // Each effect's schedule segment still ends after its own durable
        // acceptance into the outbox, which is what specification 17.6 asks
        // of the producer row — not after the transition that marked the
        // effect ready, because `Ready` does not prove the sink write landed.
        // Every segment keeps the command's anchor; effect `i`'s duration
        // runs from the previous acceptance, so the shared read is counted in
        // the first effect's.
        let mut closed = Vec::with_capacity(records.len());
        let mut timer = AgentSegmentTimer::start(now);
        let dispatched = {
            let mut accepted = |index: usize| {
                // An index reported out of order, twice, or past the end is a
                // sink's bug and is ignored: each effect closes one segment.
                if index != closed.len() || index >= kinds.len() {
                    return;
                }
                let segment = std::mem::replace(&mut timer, AgentSegmentTimer::start(now)).close(
                    AgentSegmentOperation::EffectSchedule {
                        effect_kind: kinds[index],
                    },
                );
                closed.push(segment.ok());
            };
            self.effects
                .dispatch_all(&self.scope, &records, &mut accepted)
                .await
        };
        if let Err(error) = &dispatched {
            // The effect the sink failed on is the first one not accepted.
            if let Some(&effect_kind) = kinds.get(closed.len()) {
                closed.push(
                    timer
                        .close(AgentSegmentOperation::EffectSchedule { effect_kind })
                        .failed("rakka.agent.outbox", error.code()),
                );
            }
        }
        for segment in closed {
            self.close_segment(segment);
        }
        dispatched?;

        Ok(changed)
    }

    /// The [`AgentRunEntityReply::Unchanged`] answer of a timer command whose
    /// firing would leave the run exactly as it is, or `None` when it would
    /// change something.
    ///
    /// The firing runs on a copy of the cached record. A timer is a function
    /// of the record and the clock alone, so a copy that comes out equal, but
    /// for the `updated_at` the disposition settle stamps on every pass, is a
    /// transition that would have changed nothing but that stamp and the
    /// operation log: answering without it spends no write and no log entry,
    /// and leaves the operation id free for a firing that finds something
    /// due. A refusal the firing raises on the copy is the refusal the
    /// transition would raise.
    fn unchanged_by(
        &self,
        fire: fn(&mut AgentRunState, AgentTimestampMillis) -> AgentRunResult<()>,
        now: AgentTimestampMillis,
    ) -> AgentRunResult<Option<AgentRunEntityReply>> {
        let current = self.state()?;
        let mut fired = current.clone();
        fire(&mut fired, now)?;
        fired.updated_at = current.updated_at;
        Ok((fired == *current).then(|| AgentRunEntityReply::Unchanged {
            outcome: current.outcome(),
        }))
    }

    /// Runs one bounded command transition and records its resolved operation id
    /// in the same compare-and-set.
    ///
    /// A rejected transition never reaches the store, so it leaves no trace in the
    /// operation log and a corrected retry under the same operation id is still
    /// accepted. A decision ([`AgentRunEntityCommand::records_decision`]) is
    /// also recorded in the decision ledger, in the same compare-and-set.
    async fn transition<F>(
        &mut self,
        now: AgentTimestampMillis,
        decision: bool,
        transition: F,
    ) -> AgentRunResult<AgentRunEntityReply>
    where
        F: FnOnce(&mut AgentRunState) -> AgentRunResult<AgentOperationId>,
    {
        let mut outcome = None;
        let mut rejection = None;
        let committed = self
            .host
            .initiate(now, |state| {
                let apply =
                    |state: &mut AgentRunState| -> AgentRunResult<Vec<AgentExchangeEnvelope>> {
                        let operation_id = transition(state)?;
                        let result = state.outcome();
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
                        owed_run_exchanges(state, now)
                    };

                match apply(state) {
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
        Ok(AgentRunEntityReply::Applied {
            outcome: outcome.expect("an accepted transition produces an outcome"),
        })
    }

    async fn ensure_recovered(&mut self, now: AgentTimestampMillis) -> AgentRunResult<()> {
        if !self.recovered || self.host.state().is_err() {
            self.recover(now).await?;
        }
        Ok(())
    }
}

/// What one pass of the run entity's settlement did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunProgress {
    /// How many bounded loop transitions it committed.
    pub transitions: usize,
    /// How many effects it made `Ready` for the sink. One handed to the sink
    /// again, on a later round or pass, is not counted again.
    pub effects_dispatched: usize,
    /// How many session-memory entries it flushed to the session store.
    pub session_entries_flushed: usize,
    /// How many immutable context snapshots it persisted.
    pub snapshots_persisted: usize,
    /// How many decision events it flushed to the decision sink.
    pub decisions_flushed: usize,
    /// How many exchanges it settled.
    pub settled: usize,
    /// How many delivery attempts failed, leaving their exchange outstanding.
    pub failed: usize,
    /// How many of those were refusals no re-drive can settle.
    pub unsettleable: usize,
    /// How many exchanges the run still owes.
    pub outstanding: usize,
}

/// The serializable command protocol of the run entity.
///
/// Nothing in it is an `Arc` or an in-process reply channel: the protocol is
/// serializable from this first commit, so no later slice has to retrofit
/// remoting into an entity whose commands cannot cross a node boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentRunEntityCommand {
    /// The durable result the dispatcher returned for one effect generation
    /// ([specification 9.5](../../../docs/plans/rakka-agent/spec.md): the
    /// dispatcher performs bounded I/O and returns a durable result command
    /// through the inbox). It carries the effect id, generation, attempt, and
    /// lease fence, as [specification 11.4](../../../docs/plans/rakka-agent/spec.md)
    /// requires; the run refuses a result whose generation it has passed.
    RecordEffectResult {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The effect the result answers.
        effect_id: AgentEffectId,
        /// The generation the result answers for.
        generation: AgentEffectGeneration,
        /// The attempts of the generation the result accounts for: the
        /// attempt that produced it, or, for an outcome the dispatcher
        /// settles without making an attempt (a refusal before `Started`, a
        /// call the wind-down fence cancels), the attempts that started
        /// before it. The run records the largest it is told, and charges
        /// that many effect attempts the first time the effect resolves, a
        /// park for a reconciliation decision included.
        attempt: u32,
        /// The lease fencing token of that attempt; zero for an in-process
        /// driver that holds no fleet lease.
        fence: u64,
        /// What the dispatcher found.
        outcome: Box<AgentRunEffectOutcome>,
    },
    /// An explicit reconciliation decision on an indeterminate effect
    /// ([specification 11.5](../../../docs/plans/rakka-agent/spec.md),
    /// [12.5](../../../docs/plans/rakka-agent/spec.md)). Slice 1.10 wraps this
    /// command in the reconciliation checkpoint; the effect-layer semantics
    /// live here.
    ResolveIndeterminateEffect {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The parked effect.
        effect_id: AgentEffectId,
        /// The generation the decision resolves.
        generation: AgentEffectGeneration,
        /// The decision.
        resolution: Box<AgentEffectResolution>,
        /// Trace context of the incoming service request, which the
        /// resolution segment links ([specification 17.11]). Observability
        /// only: a command encoded before this field decodes to the empty
        /// context, and resolution never reads it.
        #[serde(default)]
        telemetry: AgentTelemetryContext,
    },
    /// An authenticated decision on an approval or authorization checkpoint the
    /// run is waiting on
    /// ([specification 12](../../../docs/plans/rakka-agent/spec.md)). An
    /// `Approve`/`Grant` stores the digest-bound grant and resumes the run; a
    /// `Deny` fails the gated effect. Duplicate submissions deduplicate on the
    /// operation id and never resume the run twice.
    ResolveCheckpoint {
        /// The stable operation id this command deduplicates on; it is also the
        /// checkpoint's decision key.
        operation_id: AgentOperationId,
        /// The checkpoint being resolved.
        checkpoint_id: HumanCheckpointId,
        /// The authenticated principal that resolved it.
        resolver: PrincipalRef,
        /// The decision.
        decision: Box<AgentCheckpointDecision>,
        /// Trace context of the incoming human or service request, which the
        /// resolution segment links ([specification 17.11]). Observability
        /// only: a command encoded before this field decodes to the empty
        /// context, and resolution never reads it.
        #[serde(default)]
        telemetry: AgentTelemetryContext,
    },
    /// Fire the durable SLA and expiration timers on the run's open checkpoints
    /// ([specification 12.6](../../../docs/plans/rakka-agent/spec.md)), and
    /// the run's time limits (issue #257). A scheduler delivers it at the
    /// operational snapshot's [`next_wake`](crate::AgentOperationalSnapshot::next_wake):
    /// a checkpoint's due or expiration instant, or the instant a time limit
    /// ends the run ([`time_limit_at`](crate::AgentOperationalSnapshot::time_limit_at)).
    ///
    /// On a checkpoint it can only escalate or expire a waiting one, never
    /// auto-approve it. A run past either time limit is ended
    /// [`BudgetExhausted`](AgentRunTerminalReason::BudgetExhausted) on that
    /// limit, unless it has ended, is winding down, rests on its result
    /// proposal, or awaits the answer to a handoff whose send has left it
    /// (out, in flight or of unknown outcome, or recorded by the task). The
    /// end waits for a call still out, as any end does. A handoff whose send
    /// waits unsent behind a gate or for room is ended like any unsent call:
    /// the send is cancelled and the handoff settles failed.
    ///
    /// A run resting on its proposal, or awaiting the answer to a handoff
    /// whose send has left it, still counts that time on its active clock;
    /// the command only holds back. If its task sends it back to work, or
    /// its handoff's target refuses, its next turn's charge ends it if it is
    /// over either limit. An accepted handoff ends it
    /// [`HandedOff`](AgentRunTerminalReason::HandedOff).
    ///
    /// A firing with nothing due answers [`AgentRunEntityReply::Unchanged`]
    /// and writes nothing, so its operation id stays free for a later firing.
    FireCheckpointTimers {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
    },
    /// Fire the parked fan-in wait's deadline
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md):
    /// timed-out children are handled explicitly by policy). **The hosting
    /// application owes the scheduler**: exactly as with
    /// [`Self::FireCheckpointTimers`], nothing in this crate delivers the
    /// command — the deadline is readable from the parked group
    /// (`loop_state.fan_in()`), and an `All`-policy wait whose child is
    /// lost parks until this fires. It marks the still-unresolved members
    /// timed out — a parent-side disposition, never a forged child result —
    /// and resolves the group deterministically. A deadline not yet due, a
    /// group already resolved, or no group at all is a no-op, answered
    /// [`AgentRunEntityReply::Unchanged`] without a write, so the command is
    /// safe to deliver early, late, or twice. The resolution itself then
    /// chases the stragglers: a resolved group's unresolved members owe
    /// their delegation-cancel exchanges and workflow-cancel effects from
    /// this same transition's settle.
    FireFanInDeadline {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The trace context of the host's span that sent this command, for
        /// the `resume-request` link of the `wait-resolve` segment the command
        /// closes when it ends the run's child wait (issue #70,
        /// [specification 17.5](../../../docs/plans/rakka-agent/spec.md)).
        /// Observability only: it is never persisted and no transition reads
        /// it. A command encoded before this field decodes to the empty
        /// context. Set it with [`Self::with_telemetry`].
        #[serde(default)]
        telemetry: AgentTelemetryContext,
    },
    /// One child workflow run's terminal outcome, recorded on the invocation
    /// cell that owns it
    /// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)).
    /// **The hosting application owes the relay**: exactly as with
    /// [`Self::FireFanInDeadline`], nothing in this crate delivers the
    /// command — the application observes the child's durable terminal state
    /// (its own outbox addressed at this entity, or an observer it re-drives
    /// from durable state; runtime events may trigger the relay but are never
    /// its correctness source) and constructs the command with
    /// [`Self::record_workflow_result`], whose operation id is pure over
    /// `(tenant, invocation)` so every re-drive owes the identical operation.
    ///
    /// Failure-window table: a delivery lost before the transition commits
    /// re-sends and applies; a duplicate inside the journal's bounded window
    /// answers from the operation log; a conflicting duplicate past it
    /// re-runs the transition and the cell's first-writer-wins result keeps
    /// the original; a refusal is a non-committing error, so a corrected
    /// re-send applies rather than replaying the refusal. Refusal codes:
    /// `workflow-result-unknown-run`, `workflow-result-unknown-invocation`,
    /// `workflow-result-forged` (a child run the invocation does not own; a
    /// non-terminal status is unrepresentable by construction),
    /// `workflow-result-not-owned` (a cell settled without reaching a
    /// child), and `workflow-result-digest-invalid` (a `result_digest` that
    /// is not its algorithm's lowercase hex form, refused only while the
    /// child has no result; a resend after the result landed changes
    /// nothing). A terminal or winding-down parent records the result as
    /// evidence and resumes nothing.
    ///
    /// **The relay is load-bearing for cancellation.** A started invocation's
    /// cell is released only by the result this command records, and a
    /// winding-down parent stays nonterminal until every child cell holds one
    /// ([`crate::loop_runtime::AgentLoopState::awaits_children`],
    /// [specification 8.7](../../../docs/plans/rakka-agent/spec.md)) — so a
    /// deployment that invokes workflow tools without wiring this relay
    /// cannot complete a cancellation at all. That is the specification's own
    /// posture rather than a gap to route around: the parent does not know
    /// whether the child stopped, and projecting terminal `Cancelled` anyway
    /// would be the false claim 8.7 forbids. Delivering this command is
    /// equally the "explicit reconciliation decision" 8.7 names as the other
    /// way out, so a child whose outcome was established out of band can
    /// always be resolved.
    RecordWorkflowResult {
        /// The stable operation id this command deduplicates on. Derive it
        /// with [`crate::workflow_tool::workflow_result_operation_id`], or
        /// construct the whole command with
        /// [`Self::record_workflow_result`].
        operation_id: AgentOperationId,
        /// The invocation whose child reports.
        invocation: AgentWorkflowInvocationId,
        /// The child workflow run that reached the terminal status: must be
        /// the invocation's derived child run, or the command is refused as
        /// forged.
        child_run: rakka_agent_workflow::AgentRunId,
        /// The child's terminal status.
        status: crate::workflow_tool::AgentWorkflowTerminalStatus,
        /// The child's stable terminal-reason code, when it recorded one.
        /// Truncated to [`AGENT_RUN_DETAIL_MAX_LENGTH`] bytes at recording —
        /// the run's uniform detail bound — never refused over its wording.
        #[serde(default)]
        terminal_reason: Option<String>,
        /// The child's result artifact reference, when one exists. Boxed to
        /// keep the command enum's variants close in size.
        #[serde(default)]
        result_ref: Option<Box<ArtifactRef>>,
        /// Content digest of the child's result, when one exists. It must be
        /// well formed (lowercase hex, 32 characters for `Fnv1a128` and 64
        /// for `Sha256`) or the command is refused with
        /// `workflow-result-digest-invalid` while the child has no result;
        /// send none rather than a digest you cannot form.
        #[serde(default)]
        result_digest: Option<crate::task::AgentContentDigest>,
        /// The trace context of the host's span that sent this command, for
        /// the `resume-request` link of the `wait-resolve` segment the command
        /// closes when it ends the run's child wait (issue #70,
        /// [specification 17.5](../../../docs/plans/rakka-agent/spec.md)).
        /// Observability only: it is never persisted and no transition reads
        /// it. A command encoded before this field decodes to the empty
        /// context. Set it with [`Self::with_telemetry`].
        #[serde(default)]
        telemetry: AgentTelemetryContext,
    },
    /// Request cancellation of the run.
    Cancel {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// A bounded, stable reason.
        reason: String,
    },
    /// Promote a bounded selection of this run's session memory into the
    /// agent's private long-term store
    /// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)):
    /// commits one idempotent durable `MemoryPromotion` effect in a bounded
    /// transition. Application- or policy-initiated; model-visible memory
    /// tools are a later slice.
    PromoteMemory {
        /// The stable operation id this command deduplicates on. Derive it
        /// with [`promotion_operation_id`].
        operation_id: AgentOperationId,
        /// What to promote and where.
        promotion: Box<AgentMemoryPromotionRequest>,
    },
    /// Append one provenance-bearing claim into a communal knowledge space
    /// ([specification 8.5 and 13.4](../../../docs/plans/rakka-agent/spec.md)):
    /// commits one idempotent durable `ClaimAppend` effect in a bounded
    /// transition, with the provenance stamped from durable run identity.
    /// Application- or policy-initiated; a model-visible claim tool is a
    /// later slice.
    AppendClaim {
        /// The stable operation id this command deduplicates on. Derive it
        /// with [`claim_append_operation_id`].
        operation_id: AgentOperationId,
        /// The statement to append and the space it lands in.
        append: Box<crate::effect::AgentClaimAppendRequest>,
    },
    /// Evaluate the bound goal's current success-criteria revision against
    /// durable evidence
    /// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)): commits
    /// one read-only durable `Evaluation` effect in a bounded transition. Its
    /// completed record crosses to the coordinating task as the
    /// goal-evaluation exchange — under a configured evaluator, the only
    /// ingress a criteria decision has. Application- or policy-initiated;
    /// model-visible evaluation tools are a later slice.
    EvaluateGoal {
        /// The stable operation id this command deduplicates on. Derive it
        /// with [`evaluation_operation_id`].
        operation_id: AgentOperationId,
        /// What to evaluate, as which evaluator, by which method.
        evaluation: Box<crate::evaluation::AgentGoalEvaluationRequest>,
    },
    /// Read the run's bounded durable projection.
    Describe,
}

impl AgentRunEntityCommand {
    /// Whether the command is a decision the run remembers past its operation
    /// window ([`AgentRunState::decision_ledger`]): a checkpoint resolution or
    /// an indeterminate effect's resolution. A replay of one answers
    /// [`AgentRunEntityReply::Duplicate`] with its original outcome after any
    /// number of later non-decision operations, and up to
    /// [`crate::AGENT_DECISION_LEDGER_CAPACITY`] `- 1` later decisions.
    #[must_use]
    pub const fn records_decision(&self) -> bool {
        matches!(
            self,
            Self::ResolveCheckpoint { .. } | Self::ResolveIndeterminateEffect { .. }
        )
    }

    /// The operation id this command deduplicates on, when it mutates state.
    #[must_use]
    pub const fn operation_id(&self) -> Option<&AgentOperationId> {
        match self {
            Self::RecordEffectResult { operation_id, .. }
            | Self::ResolveIndeterminateEffect { operation_id, .. }
            | Self::ResolveCheckpoint { operation_id, .. }
            | Self::FireCheckpointTimers { operation_id }
            | Self::FireFanInDeadline { operation_id, .. }
            | Self::RecordWorkflowResult { operation_id, .. }
            | Self::Cancel { operation_id, .. }
            | Self::PromoteMemory { operation_id, .. }
            | Self::AppendClaim { operation_id, .. }
            | Self::EvaluateGoal { operation_id, .. } => Some(operation_id),
            Self::Describe => None,
        }
    }

    /// This command with `telemetry` as the trace context it carries, when it
    /// is one of the two commands that can end a run's child wait from
    /// outside the run: [`Self::RecordWorkflowResult`] and
    /// [`Self::FireFanInDeadline`]. Every other command is returned
    /// unchanged. The context is admitted through
    /// [`crate::observability::sanitize_agent_telemetry_context`].
    #[must_use]
    pub fn with_telemetry(mut self, telemetry: AgentTelemetryContext) -> Self {
        match &mut self {
            Self::RecordWorkflowResult {
                telemetry: carried, ..
            }
            | Self::FireFanInDeadline {
                telemetry: carried, ..
            } => {
                *carried = crate::observability::sanitize_agent_telemetry_context(telemetry);
            }
            _ => {}
        }
        self
    }

    /// The trace context of the request that sent this command, for the
    /// `resume-request` link of a resolution it causes: the two child-wait
    /// commands' and the two checkpoint resolutions' own field. `None` for a
    /// command that carries none.
    pub(crate) fn trigger_telemetry(&self) -> Option<&AgentTelemetryContext> {
        match self {
            Self::RecordWorkflowResult { telemetry, .. }
            | Self::FireFanInDeadline { telemetry, .. }
            | Self::ResolveCheckpoint { telemetry, .. }
            | Self::ResolveIndeterminateEffect { telemetry, .. } => Some(telemetry),
            _ => None,
        }
    }

    /// Builds one child workflow run's result command with its derived
    /// operation id, so the relay cannot mis-derive the identity every
    /// re-drive must share. It carries no trace context; set one with
    /// [`Self::with_telemetry`].
    ///
    /// A `result_digest` that is not well formed makes the run refuse the
    /// command with `workflow-result-digest-invalid`, and nothing is
    /// recorded, while the child has no result; the corrected re-send
    /// applies. A resend after the result landed changes nothing.
    #[allow(clippy::too_many_arguments)]
    pub fn record_workflow_result(
        tenant: &TenantId,
        invocation: AgentWorkflowInvocationId,
        child_run: rakka_agent_workflow::AgentRunId,
        status: crate::workflow_tool::AgentWorkflowTerminalStatus,
        terminal_reason: Option<String>,
        result_ref: Option<ArtifactRef>,
        result_digest: Option<crate::task::AgentContentDigest>,
    ) -> Result<Self, AgentIdentityError> {
        let operation_id = crate::workflow_tool::workflow_result_operation_id(tenant, &invocation)?;
        Ok(Self::RecordWorkflowResult {
            operation_id,
            invocation,
            child_run,
            status,
            terminal_reason,
            result_ref: result_ref.map(Box::new),
            result_digest,
            telemetry: AgentTelemetryContext::default(),
        })
    }
}

/// The serializable reply protocol of the run entity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentRunEntityReply {
    /// The command transitioned the run.
    Applied {
        /// The outcome of the transition.
        outcome: AgentRunOutcome,
    },
    /// The operation id was already applied; this is the original outcome, and no
    /// second transition happened.
    Duplicate {
        /// The outcome the original application produced.
        outcome: AgentRunOutcome,
    },
    /// A timer command found nothing due: it wrote nothing and did not record
    /// its operation id.
    ///
    /// Answered by [`AgentRunEntityCommand::FireCheckpointTimers`] and
    /// [`AgentRunEntityCommand::FireFanInDeadline`] when firing would leave the
    /// run exactly as it is. Because the id is not recorded, the same id still
    /// acts once something comes due, and a scheduler that fires blind costs
    /// reads, not writes or operation-log entries.
    Unchanged {
        /// The run's current outcome.
        outcome: AgentRunOutcome,
    },
    /// The run's bounded durable projection, absent if it never accepted an
    /// assignment.
    Snapshot(Option<Box<AgentRunSnapshot>>),
    /// What one settlement pass did.
    Progressed {
        /// The pass's report.
        progress: AgentRunProgress,
    },
    /// The command was rejected.
    ///
    /// A rejection is not proof the command did not apply: a settlement failure
    /// after the transition committed reaches the caller as this reply too.
    /// Retrying with the same operation id is always safe.
    Rejected {
        /// Stable machine-readable error code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
}

impl AgentRunEntityReply {
    fn rejected(error: &AgentRunError) -> Self {
        Self::Rejected {
            code: error.code().to_string(),
            message: error.to_string(),
        }
    }
}

/// The process-local message the run entity accepts.
///
/// The reply channels never cross a node boundary:
/// [`init_agent_run_entity_remote_sharding`] reconstructs the exchange arm on the
/// owning node from the [`AgentExchangeEnvelope`] that arrived over
/// `rakka-remote`, which is the surface every cross-entity command travels.
pub enum AgentRunEntityMessage {
    /// A dispatcher result or an administrative command.
    Command {
        /// The command to apply.
        command: Box<AgentRunEntityCommand>,
        /// Where the reply goes.
        reply_to: ReplyTo<AgentRunEntityReply>,
    },
    /// A cross-entity exchange: the task's assignment.
    Exchange {
        /// The exchange to apply.
        envelope: Box<AgentExchangeEnvelope>,
        /// Where the reply goes.
        reply_to: ReplyTo<AgentExchangeReply>,
    },
    /// Crank the loop, dispatch owed effects, and drive owed exchanges.
    ///
    /// The entity does this itself after every transition. The command exists so
    /// that a recovery sweep or a test can drive a run that was lost between
    /// persisting what it owed and delivering it.
    Settle {
        /// Where the reply goes.
        reply_to: ReplyTo<AgentRunEntityReply>,
    },
}

impl Debug for AgentRunEntityMessage {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Command { command, .. } => f
                .debug_struct("AgentRunEntityMessage::Command")
                .field("command", command)
                .finish_non_exhaustive(),
            Self::Exchange { envelope, .. } => f
                .debug_struct("AgentRunEntityMessage::Exchange")
                .field("envelope", envelope)
                .finish_non_exhaustive(),
            Self::Settle { .. } => f
                .debug_struct("AgentRunEntityMessage::Settle")
                .finish_non_exhaustive(),
        }
    }
}

/// The actor-backed host of one sharded run entity.
///
/// The actor is a routing and recovery shell: every decision lives in
/// [`AgentRunEntityStore`] and every durable fact lives in the state store, so
/// the entity can passivate after any message and recover on another pod
/// ([specification 15](../../../docs/plans/rakka-agent/spec.md)).
pub struct AgentRunEntity<Store, Effects>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    entity: Result<AgentRunEntityStore<Store, Effects>, AgentIdentityError>,
    router: AgentExchangeRouter,
    clock: AgentRunClock,
}

impl<Store, Effects> AgentRunEntity<Store, Effects>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    /// Creates an entity for one sharded entity id.
    #[must_use]
    pub fn new(
        entity_id: &EntityId,
        store: Store,
        effects: Effects,
        router: AgentExchangeRouter,
        clock: AgentRunClock,
        policy: AgentSchemaPolicy,
        effect_policies: AgentEffectPolicies,
    ) -> Self {
        let entity = AgentRunScope::from_entity_id(entity_id).map(|scope| {
            AgentRunEntityStore::new(scope, store, effects)
                .with_schema_policy(policy)
                .with_effect_policies(effect_policies)
        });
        Self {
            entity,
            router,
            clock,
        }
    }

    /// Records the hosted run's bounded `rakka.agent.*` metrics through
    /// `metrics` ([specification 17.12](../../../docs/plans/rakka-agent/spec.md)),
    /// delegating to the wrapped store so a sharded entity measures its own
    /// durable transitions exactly as a directly-driven one does.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.entity = self.entity.map(|entity| entity.with_metrics(metrics));
        self
    }

    /// Wires the hosted run with a decision-event sink
    /// ([specification 17.7](../../../docs/plans/rakka-agent/spec.md)),
    /// delegating to the wrapped store so a sharded entity records the same
    /// bounded decision events a directly-driven one does.
    #[must_use]
    pub fn with_decision_events(mut self, sink: Arc<dyn AgentDecisionEventSink>) -> Self {
        self.entity = self.entity.map(|entity| entity.with_decision_events(sink));
        self
    }

    /// Selects which decision kinds the hosted run writes, delegating to the
    /// wrapped store
    /// ([`AgentRunEntityStore::with_decision_event_vocabulary`]).
    #[must_use]
    pub fn with_decision_event_vocabulary(
        mut self,
        vocabulary: AgentDecisionEventVocabulary,
    ) -> Self {
        self.entity = self
            .entity
            .map(|entity| entity.with_decision_event_vocabulary(vocabulary));
        self
    }

    /// Closes bounded operation segments into `sink`, delegating to the
    /// wrapped store so a sharded entity closes the same segments a
    /// directly-driven one does.
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn AgentSegmentSink>) -> Self {
        self.entity = self.entity.map(|entity| entity.with_segments(sink));
        self
    }

    /// Wires the hosted run with a session-memory backend
    /// ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)),
    /// delegating to the wrapped store so a sharded entity persists session
    /// context and immutable snapshots exactly as a directly-driven one does.
    #[must_use]
    pub fn with_memory(mut self, memory: AgentRunMemory) -> Self {
        self.entity = self.entity.map(|entity| entity.with_memory(memory));
        self
    }

    /// Wires the hosted run to serve delegation
    /// ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)),
    /// delegating to the wrapped store so a sharded entity intercepts the
    /// coordination and await verbs exactly as a directly-driven one does.
    #[must_use]
    pub fn with_delegation(mut self, config: crate::delegation::AgentRunDelegationConfig) -> Self {
        self.entity = self.entity.map(|entity| entity.with_delegation(config));
        self
    }

    /// Wires the hosted run to serve workflow tools
    /// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)),
    /// delegating to the wrapped store so a sharded entity intercepts
    /// workflow-tool calls exactly as a directly-driven one does.
    #[must_use]
    pub fn with_workflow_tools(
        mut self,
        config: crate::workflow_tool::AgentRunWorkflowConfig,
    ) -> Self {
        self.entity = self.entity.map(|entity| entity.with_workflow_tools(config));
        self
    }

    fn store(&mut self) -> Result<&mut AgentRunEntityStore<Store, Effects>, AgentRunError> {
        self.entity
            .as_mut()
            .map_err(|error| AgentRunError::Identity(error.clone()))
    }
}

impl<Store, Effects> Actor for AgentRunEntity<Store, Effects>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    type Msg = AgentRunEntityMessage;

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
                AgentRunEntityMessage::Command { command, reply_to } => {
                    let reply = match self.store() {
                        Err(error) => AgentRunEntityReply::rejected(&error),
                        Ok(entity) => match entity.apply(*command, &router, now).await {
                            Ok(reply) => reply,
                            Err(error) => AgentRunEntityReply::rejected(&error),
                        },
                    };
                    let _reply_dropped = reply_to.reply(reply);
                }
                AgentRunEntityMessage::Exchange { envelope, reply_to } => {
                    let Ok(entity) = self.store() else {
                        // A misrouted entity cannot answer an exchange. Dropping
                        // the reply leaves it outstanding on its initiator, which
                        // re-drives it — exactly what a lost delivery does, and
                        // what the substrate is built to converge from.
                        return Ok(ActorAction::Continue);
                    };
                    if let Ok(reply) = entity.accept(&envelope, &router, now).await {
                        let _reply_dropped = reply_to.reply(reply);
                    }
                }
                AgentRunEntityMessage::Settle { reply_to } => {
                    let reply = match self.store() {
                        Err(error) => AgentRunEntityReply::rejected(&error),
                        Ok(entity) => match entity.settle_side_effects(&router, now).await {
                            Ok(progress) => AgentRunEntityReply::Progressed { progress },
                            Err(error) => AgentRunEntityReply::rejected(&error),
                        },
                    };
                    let _reply_dropped = reply_to.reply(reply);
                }
            }
            Ok(ActorAction::Continue)
        })
    }
}

/// The entity type key of the run entity.
pub type AgentRunEntityTypeKey = EntityTypeKey<AgentRunEntityMessage>;

/// The registration returned after initializing sharded run entities.
pub type AgentRunEntityRegistration = EntityTypeRegistration<AgentRunEntityMessage>;

/// A sharded reference to one run entity.
pub type AgentRunEntityRef = ShardedEntityRef<AgentRunEntityMessage>;

/// The sharding settings of run entities.
#[derive(Clone)]
pub struct AgentRunEntityShardingSettings {
    key: AgentRunEntityTypeKey,
    actor_options: ActorOptions,
    idle_passivation_timeout: Option<Duration>,
    buffer_config: Option<ShardBufferConfig>,
    passivation_buffer_duration: Duration,
    schema_policy: AgentSchemaPolicy,
    effect_policies: AgentEffectPolicies,
    clock: AgentRunClock,
    metrics: Arc<dyn MetricsRecorder>,
    decisions: Option<Arc<dyn AgentDecisionEventSink>>,
    decision_vocabulary: AgentDecisionEventVocabulary,
    segments: Option<Arc<dyn AgentSegmentSink>>,
    memory: Option<AgentRunMemory>,
    delegation: Option<crate::delegation::AgentRunDelegationConfig>,
    workflow_tools: Option<crate::workflow_tool::AgentRunWorkflowConfig>,
}

impl Debug for AgentRunEntityShardingSettings {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentRunEntityShardingSettings")
            .field("entity_type", self.key.entity_type())
            .field("number_of_shards", &self.key.config().number_of_shards())
            .field("idle_passivation_timeout", &self.idle_passivation_timeout)
            .field("schema_policy", &self.schema_policy)
            .finish_non_exhaustive()
    }
}

impl AgentRunEntityShardingSettings {
    /// Creates settings from an explicit entity type key.
    #[must_use]
    pub fn new(key: AgentRunEntityTypeKey) -> Self {
        Self {
            key,
            actor_options: ActorOptions::default(),
            idle_passivation_timeout: None,
            buffer_config: Some(ShardBufferConfig::default()),
            passivation_buffer_duration: DEFAULT_AGENT_RUN_PASSIVATION_BUFFER_DURATION,
            schema_policy: AgentSchemaPolicy::default(),
            effect_policies: AgentEffectPolicies::default(),
            clock: system_run_clock(),
            metrics: Arc::new(NoopMetricsRecorder),
            decisions: None,
            decision_vocabulary: AgentDecisionEventVocabulary::default(),
            segments: None,
            memory: None,
            delegation: None,
            workflow_tools: None,
        }
    }

    /// The entity type key used for run entities.
    #[must_use]
    pub const fn key(&self) -> &AgentRunEntityTypeKey {
        &self.key
    }

    /// Uses an explicit clock for the timestamps hosted entities persist.
    #[must_use]
    pub fn with_clock(mut self, clock: AgentRunClock) -> Self {
        self.clock = clock;
        self
    }

    /// Sets the options used when each run entity actor is spawned.
    #[must_use]
    pub fn with_actor_options(mut self, actor_options: ActorOptions) -> Self {
        self.actor_options = actor_options;
        self
    }

    /// Enables idle passivation for quiescent run entities.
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

    /// Uses explicit effect specs for the effects hosted runs commit.
    #[must_use]
    pub fn with_effect_policies(mut self, policies: AgentEffectPolicies) -> Self {
        self.effect_policies = policies;
        self
    }

    /// Records the bounded `rakka.agent.*` metrics of every hosted run through
    /// `metrics` ([specification 17.12](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Defaults to a no-op recorder, so a deployment opts its agent-domain
    /// metrics in by passing its system recorder here — the same recorder the
    /// substrate measures `rakka.agent_workflow.*` through, kept a distinct
    /// vocabulary so one physical dispatch is never counted as the same concern
    /// twice. Metrics never gate a transition, so an unwired deployment simply
    /// records nothing.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Wires every hosted run with a decision-event sink
    /// ([specification 17.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Absent by default, so an unwired deployment records no decision events;
    /// a wired one records one bounded event per durable decision and flushes
    /// it to the sink in the settle pass, after the deciding transition
    /// committed. The sink is a projection, never the correctness source: an
    /// unavailable sink leaves events owed and never fails a run.
    #[must_use]
    pub fn with_decision_events(mut self, sink: Arc<dyn AgentDecisionEventSink>) -> Self {
        self.decisions = Some(sink);
        self
    }

    /// Selects which decision kinds every hosted run writes once a sink is
    /// wired ([`AgentRunEntityStore::with_decision_event_vocabulary`]); the
    /// default is [`AgentDecisionEventVocabulary::Version1`].
    #[must_use]
    pub fn with_decision_event_vocabulary(
        mut self,
        vocabulary: AgentDecisionEventVocabulary,
    ) -> Self {
        self.decision_vocabulary = vocabulary;
        self
    }

    /// Wires every hosted run with a bounded-segment sink
    /// ([specification 17.4](../../../docs/plans/rakka-agent/spec.md),
    /// [17.6](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Absent by default, so an unwired deployment closes no segments. A
    /// segment is closed after the transition it describes has committed and
    /// is never held open across a durable wait, so a passivating or moving
    /// run leaves nothing in flight.
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn AgentSegmentSink>) -> Self {
        self.segments = Some(sink);
        self
    }

    /// Wires every hosted run with a session-memory backend
    /// ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Absent by default, so an unwired run keeps only the opaque context
    /// reference; a wired one persists session entries and immutable context
    /// snapshots as its loop cranks. The sharded factory is the production
    /// driver of a run, so a deployment that wants session memory must wire it
    /// here exactly as it would on a directly-driven entity.
    #[must_use]
    pub fn with_memory(mut self, memory: AgentRunMemory) -> Self {
        self.memory = Some(memory);
        self
    }

    /// Wires every hosted run to serve delegation
    /// ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Absent by default, so an unwired deployment refuses the coordination
    /// tool. The sharded factory is the production driver of a run, and every
    /// driver must wire it identically — an entity that advances the loop
    /// unwired cannot intercept the delegation or await verbs its durable
    /// state was committed under.
    #[must_use]
    pub fn with_delegation(mut self, config: crate::delegation::AgentRunDelegationConfig) -> Self {
        self.delegation = Some(config);
        self
    }

    /// Wires every hosted run to serve workflow tools
    /// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)), under
    /// the same every-driver rule as [`Self::with_delegation`].
    #[must_use]
    pub fn with_workflow_tools(
        mut self,
        config: crate::workflow_tool::AgentRunWorkflowConfig,
    ) -> Self {
        self.workflow_tools = Some(config);
        self
    }
}

impl Default for AgentRunEntityShardingSettings {
    fn default() -> Self {
        Self::new(agent_run_entity_type_key())
    }
}

/// Creates the default sharded entity type key for run entities.
#[must_use]
pub fn agent_run_entity_type_key() -> AgentRunEntityTypeKey {
    EntityTypeKey::new(DEFAULT_AGENT_RUN_ENTITY_TYPE)
}

/// Maps a run scope to its sharded entity id.
#[must_use]
pub fn agent_run_entity_id(scope: &AgentRunScope) -> EntityId {
    scope.entity_id()
}

/// The durable persistence id of one run entity's state.
#[must_use]
pub fn agent_run_entity_persistence_id(scope: &AgentRunScope) -> PersistenceId {
    scope.persistence_id()
}

/// Initializes node-local sharded run entities.
pub fn init_agent_run_entity_sharding<Store, Effects>(
    sharding: &ClusterSharding,
    store: Store,
    effects: Effects,
    router: AgentExchangeRouter,
    settings: AgentRunEntityShardingSettings,
) -> ClusterShardingResult<AgentRunEntityRegistration>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    sharding.init(agent_run_entity(store, effects, router, &settings))
}

/// Initializes sharded run entities that a non-owning node can reach over
/// `rakka-remote`.
///
/// The remote ask surface is the [`AgentExchangeEnvelope`], because that is what
/// every cross-entity command is: the task's assignment arrives as an exchange,
/// and [`crate::choreography::ShardedExchangeRoute`] delivers it to the owning
/// node unchanged.
pub fn init_agent_run_entity_remote_sharding<Store, Effects>(
    sharding: &ClusterSharding,
    runtime: &mut ClusterNodeRuntime,
    store: Store,
    effects: Effects,
    router: AgentExchangeRouter,
    settings: AgentRunEntityShardingSettings,
) -> ClusterNodeRuntimeResult<AgentRunEntityRegistration>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    let entity = agent_run_entity(store, effects, router, &settings);
    sharding.init_remote_with_ask(
        runtime,
        entity,
        |envelope: AgentExchangeEnvelope, reply_to: ReplyTo<AgentExchangeReply>| {
            AgentRunEntityMessage::Exchange {
                envelope: Box::new(envelope),
                reply_to,
            }
        },
    )
}

/// Builds one hosted run entity with the settings' observability wiring.
///
/// Every driver of a run must wire it identically, or a run that advances its
/// loop unwired records nothing for the transitions it commits: the sharded
/// factory is the production driver, so the settings' metrics recorder
/// ([specification 17.12](../../../docs/plans/rakka-agent/spec.md)) and its
/// decision sink ([17.7](../../../docs/plans/rakka-agent/spec.md)) ride onto
/// every hosted entity through this one path, exactly as a directly-driven run
/// is wired in tests.
fn build_hosted_run_entity<Store, Effects>(
    settings: &AgentRunEntityShardingSettings,
    entity_id: &EntityId,
    store: Store,
    effects: Effects,
    router: AgentExchangeRouter,
) -> AgentRunEntity<Store, Effects>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    let mut entity = AgentRunEntity::new(
        entity_id,
        store,
        effects,
        router,
        settings.clock.clone(),
        settings.schema_policy,
        settings.effect_policies.clone(),
    )
    .with_metrics(settings.metrics.clone())
    .with_decision_event_vocabulary(settings.decision_vocabulary);
    if let Some(decisions) = settings.decisions.clone() {
        entity = entity.with_decision_events(decisions);
    }
    if let Some(segments) = settings.segments.clone() {
        entity = entity.with_segments(segments);
    }
    if let Some(memory) = settings.memory.clone() {
        entity = entity.with_memory(memory);
    }
    if let Some(delegation) = settings.delegation.clone() {
        entity = entity.with_delegation(delegation);
    }
    if let Some(workflow_tools) = settings.workflow_tools.clone() {
        entity = entity.with_workflow_tools(workflow_tools);
    }
    entity
}

// The run entity is generic over its own state store and its effect sink, so the
// entity type it builds is unavoidably wide.
#[allow(clippy::type_complexity)]
fn agent_run_entity<Store, Effects>(
    store: Store,
    effects: Effects,
    router: AgentExchangeRouter,
    settings: &AgentRunEntityShardingSettings,
) -> Entity<
    AgentRunEntityMessage,
    AgentRunEntity<Store, Effects>,
    impl Fn(EntityContext<AgentRunEntityMessage>) -> AgentRunEntity<Store, Effects>
        + Send
        + Sync
        + 'static,
>
where
    Store: DurableStateStore<AgentRunState>,
    Effects: AgentRunEffectSink,
{
    let hosted_settings = settings.clone();
    let mut entity = Entity::of(settings.key.clone(), move |context: EntityContext<_>| {
        build_hosted_run_entity(
            &hosted_settings,
            context.entity_id(),
            store.clone(),
            effects.clone(),
            router.clone(),
        )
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
/// Infrastructure faults are excluded deliberately, and not merely because
/// re-reading would not change them: a run's settlement runs *after* its
/// transition commits, so a post-commit dispatch or persistence failure
/// surfaces from a command that already applied. Re-driving such a command
/// would answer it `Duplicate` from the operation log and swallow the fault
/// the caller must see. Only a domain refusal — a verdict derived from the
/// record's own fences, which by construction wrote nothing — is re-answered.
/// What the run had already recorded when a transition began.
///
/// Read before the transition so the segment it closes can name exactly what
/// *this* transition added — a post-hoc read alone cannot tell a decision this
/// transition made from one an earlier pass owed.
///
/// The mark is a set of **identities**, never a pair of lengths, and
/// [`segment_additions`] is its only reader so the two cannot drift. Neither
/// collection this marks is append-only. The decision outbox is a ring that
/// evicts from the front at
/// [`AGENT_RUN_DECISION_OUTBOX_CAPACITY`](crate::AGENT_RUN_DECISION_OUTBOX_CAPACITY),
/// and `open_checkpoints` is pruned with `retain` when a checkpoint is dropped
/// or a turn is cleared. A length captured before and skipped after therefore
/// reads the wrong suffix the moment either collection shrinks:
///
/// - On a saturated outbox — a wired decision sink whose backend is down, so
///   `flush_decision_events` breaks on its first error and drains nothing —
///   every later transition evicts one and pushes one, the length never moves,
///   and the skip yields *nothing*. Every `rakka.agent.decide` span silently
///   stops carrying its decision events, exactly when they matter most.
/// - When an evict and a push do not cancel out exactly, the skip yields the
///   wrong events: decisions an earlier transition made, attributed to this
///   one.
/// - When a transition both retires a checkpoint and opens another, the length
///   is flat and no `CheckpointOpen` segment is closed — and that span carries
///   `rakka.agent.checkpoint.kind`, the catalogue's only selector for
///   specification 17.16's checkpoint retention class.
///
/// The decision sequence is monotonic per run and consumed even by a dropped
/// event, and a checkpoint id is stable for the checkpoint's life, so both
/// marks survive a prune.
#[derive(Debug, Default, Clone)]
struct AgentSegmentMarks {
    /// The highest decision sequence the run had assigned.
    decision_sequence: u64,
    /// The checkpoints already open.
    checkpoints: BTreeSet<HumanCheckpointId>,
    /// The fan-in group the run was parked on ([`parked_group`]).
    parked: Option<(u64, AgentTimestampMillis)>,
}

/// Reads the marks a transition is measured against.
fn segment_marks(loop_state: &AgentLoopState) -> AgentSegmentMarks {
    AgentSegmentMarks {
        decision_sequence: loop_state.decision_sequence(),
        checkpoints: loop_state
            .open_checkpoints()
            .iter()
            .map(|checkpoint| checkpoint.checkpoint_id.clone())
            .collect(),
        parked: parked_group(loop_state),
    }
}

/// The fan-in group the run is parked on, by its identity
/// `(opened_turn, opened_at)`: its closed, unresolved group, while its phase
/// waits on children (issue #70).
///
/// A run resting on `AwaitingChildren` for a handoff alone has none: a
/// handoff is no child wait. On a parent that is winding down, a resolution
/// leaves the phase where it was, and the group no longer awaits: the wait
/// has ended there too.
fn parked_group(loop_state: &AgentLoopState) -> Option<(u64, AgentTimestampMillis)> {
    if loop_state.phase() != AgentLoopPhase::AwaitingChildren || !loop_state.awaits_fan_in() {
        return None;
    }
    loop_state
        .fan_in()
        .map(|group| (group.opened_turn, group.opened_at))
}

/// The links a resolution of the child wait on `group` carries
/// ([specification 17.5](../../../docs/plans/rakka-agent/spec.md), issue
/// #70): the parked `wait` span, by the identity the park derived from the
/// run's context, the run and the group, and the span of the request, exchange or
/// timer that caused it, when `trigger` holds a valid trace context.
fn parked_wait_links(
    run: &AgentRunScope,
    loop_state: &AgentLoopState,
    group: (u64, AgentTimestampMillis),
    trigger: Option<&AgentTelemetryContext>,
) -> Vec<AgentSpanLink> {
    let mut links = Vec::new();
    if let Some(parked) = loop_state
        .fan_in()
        .filter(|cell| (cell.opened_turn, cell.opened_at) == group)
        .and_then(|cell| cell.parked_span_identity(run, loop_state.telemetry()))
    {
        links.push(agent_span_link(&parked, LINK_KIND_PARKED_WAIT));
    }
    if let Some(request) = trigger.and_then(|trigger| require_agent_trace_context(trigger).ok()) {
        links.push(agent_span_link(&request, LINK_KIND_RESUME_REQUEST));
    }
    links
}

/// One checkpoint a transition opened, as the `checkpoint-open` segment that
/// closes at the park needs it.
#[derive(Debug, Clone)]
struct OpenedCheckpoint {
    checkpoint_id: HumanCheckpointId,
    kind: AgentCheckpointKind,
    effect_id: AgentEffectId,
}

/// The decisions a transition committed and the checkpoints it opened, diffed
/// against [`segment_marks`] by identity.
fn segment_additions(
    loop_state: &AgentLoopState,
    marks: &AgentSegmentMarks,
) -> (Vec<AgentDecisionEvent>, Vec<OpenedCheckpoint>) {
    (
        loop_state
            .decision_outbox()
            .iter()
            .filter(|event| event.sequence > marks.decision_sequence)
            .cloned()
            .collect(),
        loop_state
            .open_checkpoints()
            .iter()
            .filter(|checkpoint| !marks.checkpoints.contains(&checkpoint.checkpoint_id))
            .map(|checkpoint| OpenedCheckpoint {
                checkpoint_id: checkpoint.checkpoint_id.clone(),
                kind: checkpoint.kind,
                effect_id: checkpoint.bound_effect.effect_id.clone(),
            })
            .collect(),
    )
}

/// The links an indeterminate transition carries
/// ([specification 17.9](../../../docs/plans/rakka-agent/spec.md)): the
/// ambiguous attempt — the effect's latest, since the indeterminate outcome
/// is what its attempt returned — and, forward by derived identity, the
/// reconciliation decision that resolves `checkpoint_id`.
fn indeterminate_transition_links(
    effect: &AgentRunEffect,
    checkpoint_id: &HumanCheckpointId,
) -> Vec<AgentSpanLink> {
    let mut links = Vec::new();
    if let Some(attempt) = effect.attempt_span_identity(effect.attempts) {
        links.push(agent_span_link(&attempt, LINK_KIND_AMBIGUOUS_ATTEMPT));
    }
    if let Some(decision) = AgentCheckpoint::resolve_span_identity(&effect.telemetry, checkpoint_id)
    {
        links.push(agent_span_link(
            &decision,
            LINK_KIND_RECONCILIATION_DECISION,
        ));
    }
    links
}

/// What the command in flight had committed when its transition returned,
/// read before the settle pass that follows it.
///
/// The settle pass is the run's next piece of work, and a failure there is
/// reported by the call's `Err`. It can also lose a compare-and-set, which
/// drops the cached record — after which nothing about the transition can
/// be read back. So the facts a segment is decided on are read here,
/// while the record the transition wrote is still the cached one.
#[derive(Debug, Clone, Copy, Default)]
struct CommittedTransition {
    /// The checkpoint the command named is no longer open: it was resolved.
    /// An escalation commits and leaves it open, and resolved nothing.
    resolved: bool,
    /// The run had reached a terminal status once the transition committed.
    terminal: bool,
    /// The run was winding down once the transition committed: the command
    /// found it so, or the transition itself began the wind-down. The settle
    /// pass has not run, so a wind-down the run goes on to within the pass
    /// is not in this.
    winding_down: bool,
}

/// The checkpoint a resolution command names, read before the transition that
/// retires it, with everything the `checkpoint-resolve` segment links.
#[derive(Debug, Clone)]
struct ResolvingCheckpoint {
    kind: AgentCheckpointKind,
    /// The parked span, as the record stored it at open.
    parked: AgentTelemetryContext,
    /// The gated effect's context, which the resolve identity derives from.
    effect_telemetry: AgentTelemetryContext,
    checkpoint_id: HumanCheckpointId,
    /// The incoming request's context, from the command.
    request: AgentTelemetryContext,
    /// The run's own context, read with the rest: a settle pass that loses a
    /// write drops the cached record, and the context with it.
    run: AgentTelemetryContext,
}

impl ResolvingCheckpoint {
    /// The links a resolution carries: the parked span and the request span
    /// ([specification 17.11](../../../docs/plans/rakka-agent/spec.md)).
    fn links(&self) -> Vec<AgentSpanLink> {
        let mut links = Vec::new();
        if let Ok(parked) = require_agent_trace_context(&self.parked) {
            links.push(agent_span_link(&parked, LINK_KIND_PARKED_CHECKPOINT));
        }
        if let Ok(request) = require_agent_trace_context(&self.request) {
            links.push(agent_span_link(&request, LINK_KIND_RESUME_REQUEST));
        }
        links
    }
}

fn run_refusal_may_be_stale(error: &AgentRunError) -> bool {
    !matches!(
        error,
        AgentRunError::Identity(_)
            | AgentRunError::Schema(_)
            | AgentRunError::Choreography(_)
            | AgentRunError::Persistence(_)
            | AgentRunError::Effect(_)
            | AgentRunError::Model(_)
    )
}

/// Returns a sharded reference to one run entity.
pub fn agent_run_entity_ref(
    sharding: &ClusterSharding,
    key: &AgentRunEntityTypeKey,
    scope: &AgentRunScope,
) -> ClusterShardingResult<AgentRunEntityRef> {
    sharding.entity_ref_for(key, scope.key())
}

/// Returns a sharded reference to one run entity from a registration.
#[must_use]
pub fn registered_agent_run_entity_ref(
    registration: &AgentRunEntityRegistration,
    scope: &AgentRunScope,
) -> AgentRunEntityRef {
    registration.entity_ref_for(scope.key())
}

/// Explicitly passivates one local run entity.
pub fn passivate_agent_run_entity(
    sharding: &ClusterSharding,
    key: &AgentRunEntityTypeKey,
    scope: &AgentRunScope,
) -> ClusterShardingResult<bool> {
    sharding.passivate_entity_id(key, &scope.entity_id())
}

/// The rejection of a run operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentRunError {
    /// An identifier or scope key was malformed.
    Identity(AgentIdentityError),
    /// A persisted record carried an unsupported schema version.
    Schema(AgentSchemaError),
    /// The choreography substrate rejected an exchange.
    Choreography(Box<AgentChoreographyError>),
    /// The durable store rejected a load or write.
    Persistence(DurableError),
    /// An effect could not be committed or dispatched.
    Effect(Box<AgentEffectError>),
    /// A model turn could not be bounded.
    Model(Box<AgentModelError>),
    /// The task contract carried by an assignment was rejected.
    Task(Box<AgentTaskError>),
    /// The run has not accepted an assignment.
    NotAccepted {
        /// The scope of the run.
        scope: AgentRunScope,
    },
    /// The run is terminal and accepts no further transition.
    Terminal {
        /// Its terminal status.
        status: AgentRunStatus,
    },
    /// A checkpoint decision's operation id was longer than
    /// [`AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES`]; nothing was recorded.
    CheckpointOperationIdTooLong {
        /// The bytes the operation id's string held.
        bytes: usize,
        /// The most the run accepts.
        maximum: usize,
    },
    /// A result arrived for an effect the run does not hold.
    UnknownEffect {
        /// The effect the result named.
        effect_id: AgentEffectId,
    },
    /// A send receipt named a delegation the run does not hold.
    UnknownDelegation {
        /// The delegation the receipt named.
        delegation: crate::identity::AgentDelegationId,
    },
    /// A send receipt named a handoff the run does not hold.
    UnknownHandoff {
        /// The handoff the receipt named.
        handoff: crate::identity::AgentHandoffId,
    },
    /// A start receipt named a workflow invocation the run does not hold.
    UnknownWorkflowInvocation {
        /// The invocation the receipt named.
        invocation: AgentWorkflowInvocationId,
    },
    /// A workflow result could not be applied to the invocation it named.
    ///
    /// Refused as a non-committing error so a corrected re-send applies; the
    /// code is one of the stable `workflow-result-*` refusals documented on
    /// [`AgentRunEntityCommand::RecordWorkflowResult`].
    WorkflowResultRefused {
        /// The stable machine-readable refusal code.
        code: &'static str,
        /// Bounded human-readable detail.
        message: String,
    },
    /// A checkpoint decision could not be applied.
    Checkpoint(Box<AgentCheckpointError>),
    /// A decision arrived for a checkpoint the run does not hold, or has already
    /// resolved and dropped.
    UnknownCheckpoint {
        /// The checkpoint the decision named.
        checkpoint_id: HumanCheckpointId,
    },
    /// A result arrived for an effect the run has already resolved.
    StaleEffectResult {
        /// The effect the result named.
        effect_id: AgentEffectId,
        /// The status the run holds it under.
        status: AgentRunEffectStatus,
    },
    /// A result arrived for a generation the run does not hold.
    StaleEffectGeneration {
        /// The effect the result named.
        effect_id: AgentEffectId,
        /// The generation the run holds.
        held: AgentEffectGeneration,
        /// The generation the result carried.
        received: AgentEffectGeneration,
    },
    /// A reconciliation authorized a re-invocation the run's budget cannot
    /// afford: the new generation's attempt bound could not be reserved
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The resolution is refused and the effect stays parked `Indeterminate`;
    /// the operator's remaining decision is to cancel the run, whose wind-down
    /// settles the generation without invocation.
    ///
    /// Only a new generation of a call that counts against the run's
    /// attempts is refused so. A compensation is never refused for them, nor
    /// is a new generation of a compensation, a workflow cancel, a memory
    /// promotion or a claim append (issue #257). An earlier build also
    /// refused a compensation with this code.
    RedispatchUnaffordable {
        /// The ceiling the reservation would cross.
        exhaustion: AgentBudgetExhaustion,
    },
    /// A reconciliation authorized a re-invocation after one of the run's
    /// time limits, of a call whose first send the limits bound: a model
    /// call, a tool call, an A2A send or a workflow start (issues #253 and
    /// #257). The code is the same for both limits; the exhaustion's
    /// dimension says which one was reached.
    ///
    /// The resolution is refused and the effect stays parked `Indeterminate`
    /// behind its checkpoint. The operator can still record what happened to
    /// the call. To settle it without sending it, they cancel the run and then
    /// answer again. The deadline never moves, and the active time of a run
    /// parked on the call does not fall, so until then the same answer is
    /// refused again.
    RedispatchPastDeadline {
        /// The limit reached: the wall-clock ceiling and the time the run has
        /// been going, or the active-time limit and the run's active time.
        exhaustion: AgentBudgetExhaustion,
    },
    /// The run's record is too large for what was asked of it.
    ///
    /// An assignment is refused under this code when the record it would make
    /// leaves no room for [`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`] of growth.
    /// After that only the loop's next model call, or the tool calls the model
    /// asked for, is held to [`AGENT_RUN_MATERIALIZED_MAX_BYTES`], and the run
    /// entity then ends the run `Failed` under this code instead of returning
    /// the error. Recording what has already happened is not refused for its
    /// size, and nor are a compensation, a workflow cancel and a re-send after
    /// "it never ran", which start calls without this check (issue #266).
    MaterializedStateTooLarge {
        /// The size of the rejected record, in bytes.
        bytes: usize,
        /// The maximum accepted size, in bytes.
        maximum: usize,
    },
    /// A memory promotion, claim append or goal evaluation, or a person's
    /// escalation of such a write's checkpoint, would leave the record no
    /// room for the growth its unfinished writes can still bring (issue
    /// #259).
    ///
    /// The command was not recorded. A refused promotion, claim append or
    /// evaluation can be sent again, under the same operation id, but room
    /// may never return. A live run regains room only as its finished writes
    /// leave the record when it records a turn, and any run regains it when
    /// its unfinished writes finish. What else the record holds never
    /// leaves: delegation and workflow-tool cells, the run's definition and
    /// input, and the finished effects of other kinds. A run whose record
    /// rests above the room refuses every such command for the rest of its
    /// life, so applications should bound their retries and treat a lasting
    /// refusal as final.
    ///
    /// A refused escalation leaves the checkpoint open, and room need not
    /// return while it waits: the parked write holds a live run on its park,
    /// so no turn is recorded, and an ended run's record never shrinks. The
    /// operator's way forward is to answer the checkpoint another way:
    /// confirm or abandon the write, or, on a live run, compensate it. None
    /// of those is checked for room (Amendment A7).
    NoRoom {
        /// The record's size less its owed decision events, plus the growth
        /// its unfinished writes can still bring, in bytes.
        bytes: usize,
        /// The most those bytes may be:
        /// [`AGENT_RUN_MATERIALIZED_MAX_BYTES`] less
        /// [`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`].
        maximum: usize,
    },
    /// A session-memory append or context-snapshot persist failed.
    ///
    /// Memory is application-domain context, never the correctness source
    /// ([specification 13.1](../../../docs/plans/rakka-agent/spec.md)): a memory
    /// backend outage surfaces here from a settle pass — the run's durable
    /// transition already committed — and a retry re-drives the idempotent write.
    Memory(Box<MemoryError>),
    /// A promotion was requested of a run with no session-memory backend: it
    /// has nothing to promote and no store the executor could read.
    SessionMemoryUnwired,
    /// A promotion was requested of a run that is winding down.
    ///
    /// No longer answered: a promotion is exempt from the wind-down fence and
    /// is accepted while a run winds down and, for the post-terminal window,
    /// after it ends. The variant and its registered code are retained so a
    /// matcher naming it still builds.
    MemoryPromotionFenced {
        /// The status the run held.
        status: AgentRunStatus,
    },
    /// A promotion or claim append reached a run that ended longer ago than
    /// the post-terminal window allows — or whose terminal record carries no
    /// stamp to measure the window from.
    MemoryWindowClosed {
        /// The terminal status the run holds.
        status: AgentRunStatus,
        /// When the run ended, as its record says.
        terminal_at: Option<AgentTimestampMillis>,
        /// The window the deployment configured, in milliseconds.
        window_ms: u64,
    },
    /// A promotion selection was empty, inverted, or wider than its bound.
    MemorySelectionInvalid {
        /// The first selected sequence.
        from: MemorySequence,
        /// The last selected sequence.
        to: MemorySequence,
        /// The most entries one promotion may select.
        maximum: usize,
    },
    /// A promotion selected session sequences the run has not durably
    /// assigned.
    MemorySelectionOutOfRange {
        /// The last selected sequence.
        to: MemorySequence,
        /// The highest sequence the run has assigned.
        latest: u64,
    },
    /// A consolidation selected more than one source entry; it updates exactly
    /// one memory from exactly one entry.
    MemoryConsolidationInvalid,
    /// A promotion named an empty role set, which can select nothing.
    MemoryRolesEmpty,
    /// A promotion could not reserve its attempt bound from the run's budget.
    ///
    /// No longer returned: a promotion is not the agent's own work, so this
    /// build never refuses one for the run's attempts (issue #257). An earlier
    /// build still returns it, and it is kept so a matcher naming it still
    /// builds.
    MemoryPromotionUnaffordable {
        /// The ceiling the reservation would cross.
        exhaustion: AgentBudgetExhaustion,
    },
    /// An evaluation was requested of a run that is winding down; an
    /// evaluation is new work, which the wind-down fence forbids.
    GoalEvaluationFenced {
        /// The status the run held.
        status: AgentRunStatus,
    },
    /// New work was requested of a run whose unresolved handoff fences it:
    /// the run's responsibility is committed to move, and only the task's
    /// handoff-result exchange releases or terminalizes it
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    HandoffPending {
        /// The status the run held.
        status: AgentRunStatus,
    },
    /// An evaluation named a goal this run is not bound to — or the run is
    /// bound to no goal at all.
    GoalEvaluationUnbound {
        /// The goal the request named.
        goal: crate::identity::AgentGoalId,
    },
    /// An evaluation request violated a bounded invariant.
    GoalEvaluationInvalid {
        /// What the validation refused.
        message: String,
    },
    /// An evaluation is already open — committed and unresolved, or completed
    /// and not yet reported. One at a time.
    GoalEvaluationOutstanding,
    /// A verification-workflow evaluation is typed but cannot execute until
    /// a slice bridges the evaluation cell to the workflow-tool invocation
    /// path that slice 4.5 landed.
    GoalEvaluationWorkflowDeferred,
    /// An evaluation could not reserve its attempt bound from the run's
    /// budget.
    GoalEvaluationUnaffordable {
        /// The ceiling the reservation would cross.
        exhaustion: AgentBudgetExhaustion,
    },
    /// A claim append was requested of a run that is winding down.
    ///
    /// No longer answered, for the same reason as
    /// [`Self::MemoryPromotionFenced`]; retained so a matcher naming it still
    /// builds.
    ClaimAppendFenced {
        /// The status the run held.
        status: AgentRunStatus,
    },
    /// A claim-append request violated a bounded invariant.
    ClaimAppendInvalid {
        /// What the validation refused.
        message: String,
    },
    /// A claim append named a communal space outside the run's delegated
    /// grant ([specification 8.5](../../../docs/plans/rakka-agent/spec.md):
    /// children inherit only explicitly delegated access), or the run's
    /// chain carries no grant statement at all — deny-when-unknown.
    ClaimSpaceNotDelegated {
        /// The space the request named.
        space: crate::identity::KnowledgeSpaceId,
    },
    /// A claim append could not reserve its attempt bound from the run's
    /// budget.
    ///
    /// No longer returned, for the same reason as
    /// [`Self::MemoryPromotionUnaffordable`] (issue #257). An earlier build
    /// still returns it, and it is kept so a matcher naming it still builds.
    ClaimAppendUnaffordable {
        /// The ceiling the reservation would cross.
        exhaustion: AgentBudgetExhaustion,
    },
}

impl AgentRunError {
    /// The stable machine-readable error code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Identity(error) => error.code(),
            Self::Schema(error) => error.code(),
            Self::Choreography(error) => error.code(),
            Self::Persistence(error) => error.code(),
            Self::Effect(error) => error.code(),
            Self::Model(error) => error.code(),
            Self::Task(error) => error.code(),
            Self::NotAccepted { .. } => "run-not-accepted",
            Self::Terminal { .. } => "run-terminal",
            Self::CheckpointOperationIdTooLong { .. } => "run-checkpoint-operation-id-too-long",
            Self::UnknownEffect { .. } => "run-unknown-effect",
            Self::UnknownDelegation { .. } => "run-unknown-delegation",
            Self::UnknownHandoff { .. } => "run-unknown-handoff",
            Self::UnknownWorkflowInvocation { .. } => "run-unknown-workflow-invocation",
            Self::WorkflowResultRefused { code, .. } => code,
            Self::Checkpoint(error) => error.code(),
            Self::UnknownCheckpoint { .. } => "run-unknown-checkpoint",
            Self::StaleEffectResult { .. } => "run-stale-effect-result",
            Self::StaleEffectGeneration { .. } => "run-stale-effect-generation",
            Self::RedispatchUnaffordable { .. } => "run-redispatch-unaffordable",
            Self::RedispatchPastDeadline { .. } => "run-redispatch-past-deadline",
            Self::MaterializedStateTooLarge { .. } => RUN_STATE_TOO_LARGE_CODE,
            Self::NoRoom { .. } => "run-state-no-room",
            Self::Memory(error) => error.code(),
            Self::SessionMemoryUnwired => "run-session-memory-unwired",
            Self::MemoryPromotionFenced { .. } => "run-memory-promotion-fenced",
            Self::MemoryWindowClosed { .. } => "run-memory-window-closed",
            Self::MemorySelectionInvalid { .. } => "run-memory-selection-invalid",
            Self::MemorySelectionOutOfRange { .. } => "run-memory-selection-out-of-range",
            Self::MemoryConsolidationInvalid => "run-memory-consolidation-invalid",
            Self::MemoryRolesEmpty => "run-memory-roles-empty",
            Self::MemoryPromotionUnaffordable { .. } => "run-memory-promotion-unaffordable",
            Self::GoalEvaluationFenced { .. } => "run-goal-evaluation-fenced",
            Self::HandoffPending { .. } => "run-handoff-pending",
            Self::GoalEvaluationUnbound { .. } => "run-goal-evaluation-unbound",
            Self::GoalEvaluationInvalid { .. } => "run-goal-evaluation-invalid",
            Self::GoalEvaluationOutstanding => "run-goal-evaluation-outstanding",
            Self::GoalEvaluationWorkflowDeferred => "run-goal-evaluation-workflow-deferred",
            Self::GoalEvaluationUnaffordable { .. } => "run-goal-evaluation-unaffordable",
            Self::ClaimAppendFenced { .. } => "run-claim-append-fenced",
            Self::ClaimAppendInvalid { .. } => "run-claim-append-invalid",
            Self::ClaimSpaceNotDelegated { .. } => "run-claim-space-not-delegated",
            Self::ClaimAppendUnaffordable { .. } => "run-claim-append-unaffordable",
        }
    }
}

impl Display for AgentRunError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity(error) => Display::fmt(error, f),
            Self::Schema(error) => Display::fmt(error, f),
            Self::Choreography(error) => Display::fmt(error, f),
            Self::Persistence(error) => Display::fmt(error, f),
            Self::Effect(error) => Display::fmt(error, f),
            Self::Model(error) => Display::fmt(error, f),
            Self::Task(error) => Display::fmt(error, f),
            Self::NotAccepted { scope } => {
                write!(f, "run {scope} has not accepted an assignment")
            }
            Self::Terminal { status } => write!(
                f,
                "the run is {status} and accepts no further transition"
            ),
            Self::CheckpointOperationIdTooLong { bytes, maximum } => write!(
                f,
                "a checkpoint decision's operation id holds {bytes} bytes, past the {maximum} the run accepts"
            ),
            Self::UnknownEffect { effect_id } => write!(
                f,
                "a result arrived for effect {effect_id}, which this run does not hold"
            ),
            Self::UnknownDelegation { delegation } => write!(
                f,
                "a send receipt named delegation {delegation}, which this run does not hold"
            ),
            Self::UnknownHandoff { handoff } => write!(
                f,
                "a send receipt named handoff {handoff}, which this run does not hold"
            ),
            Self::UnknownWorkflowInvocation { invocation } => write!(
                f,
                "a start receipt named workflow invocation {invocation}, which this run does \
                 not hold"
            ),
            Self::WorkflowResultRefused { code, message } => {
                write!(f, "the workflow result was refused ({code}): {message}")
            }
            Self::Checkpoint(error) => Display::fmt(error, f),
            Self::UnknownCheckpoint { checkpoint_id } => write!(
                f,
                "a decision arrived for checkpoint {checkpoint_id}, which this run does not hold"
            ),
            Self::StaleEffectResult { effect_id, status } => write!(
                f,
                "a result arrived for effect {effect_id}, which this run already resolved as {status}"
            ),
            Self::StaleEffectGeneration {
                effect_id,
                held,
                received,
            } => write!(
                f,
                "a result arrived for generation {received} of effect {effect_id}, but this run \
                 holds generation {held}"
            ),
            Self::RedispatchUnaffordable { exhaustion } => write!(
                f,
                "the authorized re-invocation cannot reserve its attempt bound ({exhaustion}); \
                 cancel the run to settle the generation without invocation"
            ),
            Self::RedispatchPastDeadline { exhaustion } => write!(
                f,
                "the run's time limit has passed ({exhaustion}), so the call is not sent again; \
                 to settle it without sending it, cancel the run and then answer again"
            ),
            Self::MaterializedStateTooLarge { bytes, maximum } => write!(
                f,
                "the materialized run record is {bytes} bytes, which exceeds the {maximum} byte limit"
            ),
            Self::NoRoom { bytes, maximum } => write!(
                f,
                "the run record and the growth its unfinished writes can still bring need \
                 {bytes} bytes, past the {maximum} it keeps for them; the command was not \
                 recorded, because the run has no room for it"
            ),
            Self::Memory(error) => Display::fmt(error, f),
            Self::SessionMemoryUnwired => write!(
                f,
                "the run has no session-memory backend wired, so there is nothing to promote"
            ),
            Self::MemoryPromotionFenced { status } => write!(
                f,
                "the run is {status} and winding down; a promotion is new work the fence forbids"
            ),
            Self::MemoryWindowClosed {
                status,
                terminal_at,
                window_ms,
            } => match terminal_at {
                Some(terminal_at) => write!(
                    f,
                    "the run ended {status} at {} ms and its {window_ms} ms window for a memory \
                     promotion or claim append has closed",
                    terminal_at.as_millis()
                ),
                None => write!(
                    f,
                    "the run ended {status} with no terminal stamp, so its {window_ms} ms window \
                     for a memory promotion or claim append cannot be measured and is closed"
                ),
            },
            Self::MemorySelectionInvalid { from, to, maximum } => write!(
                f,
                "the promotion selection {from}..={to} is empty, inverted, or wider than the \
                 {maximum} entry bound"
            ),
            Self::MemorySelectionOutOfRange { to, latest } => write!(
                f,
                "the promotion selects up to sequence {to}, but the run has only assigned {latest}"
            ),
            Self::MemoryConsolidationInvalid => write!(
                f,
                "a consolidation updates exactly one memory from exactly one source entry"
            ),
            Self::MemoryRolesEmpty => write!(
                f,
                "the promotion names an empty role set, which can select no session entry"
            ),
            Self::MemoryPromotionUnaffordable { exhaustion } => write!(
                f,
                "the promotion cannot reserve its attempt bound ({exhaustion})"
            ),
            Self::GoalEvaluationFenced { status } => write!(
                f,
                "the run is {status} and winding down; an evaluation is new work the fence forbids"
            ),
            Self::HandoffPending { status } => write!(
                f,
                "the run is {status} with an unresolved handoff; new work is fenced until the \
                 transfer resolves"
            ),
            Self::GoalEvaluationUnbound { goal } => write!(
                f,
                "the evaluation names goal {goal}, which this run is not bound to"
            ),
            Self::GoalEvaluationInvalid { message } => {
                write!(f, "the evaluation request is invalid: {message}")
            }
            Self::GoalEvaluationOutstanding => write!(
                f,
                "an evaluation is already open; the goal is evaluated one evaluation at a time"
            ),
            Self::GoalEvaluationWorkflowDeferred => write!(
                f,
                "a verification-workflow evaluation cannot execute until the evaluation cell is \
                 bridged to the workflow-tool invocation path"
            ),
            Self::GoalEvaluationUnaffordable { exhaustion } => write!(
                f,
                "the evaluation cannot reserve its attempt bound ({exhaustion})"
            ),
            Self::ClaimAppendFenced { status } => write!(
                f,
                "the run is {status}; a claim append is new work the wind-down fence forbids"
            ),
            Self::ClaimAppendInvalid { message } => {
                write!(f, "the claim append is invalid: {message}")
            }
            Self::ClaimSpaceNotDelegated { space } => write!(
                f,
                "the communal space {space} is not delegated to this run"
            ),
            Self::ClaimAppendUnaffordable { exhaustion } => write!(
                f,
                "the claim append cannot reserve its attempt bound ({exhaustion})"
            ),
        }
    }
}

impl Error for AgentRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Identity(error) => Some(error),
            Self::Schema(error) => Some(error),
            Self::Choreography(error) => Some(error),
            Self::Persistence(error) => Some(error),
            Self::Effect(error) => Some(error),
            Self::Model(error) => Some(error),
            Self::Task(error) => Some(error),
            Self::Checkpoint(error) => Some(error),
            Self::Memory(error) => Some(error),
            _ => None,
        }
    }
}

impl From<MemoryError> for AgentRunError {
    fn from(error: MemoryError) -> Self {
        Self::Memory(Box::new(error))
    }
}

impl From<AgentCheckpointError> for AgentRunError {
    fn from(error: AgentCheckpointError) -> Self {
        Self::Checkpoint(Box::new(error))
    }
}

impl From<AgentIdentityError> for AgentRunError {
    fn from(error: AgentIdentityError) -> Self {
        Self::Identity(error)
    }
}

impl From<AgentSchemaError> for AgentRunError {
    fn from(error: AgentSchemaError) -> Self {
        Self::Schema(error)
    }
}

impl From<AgentChoreographyError> for AgentRunError {
    fn from(error: AgentChoreographyError) -> Self {
        Self::Choreography(Box::new(error))
    }
}

impl From<DurableError> for AgentRunError {
    fn from(error: DurableError) -> Self {
        Self::Persistence(error)
    }
}

impl From<AgentEffectError> for AgentRunError {
    fn from(error: AgentEffectError) -> Self {
        Self::Effect(Box::new(error))
    }
}

impl From<AgentModelError> for AgentRunError {
    fn from(error: AgentModelError) -> Self {
        Self::Model(Box::new(error))
    }
}

impl From<AgentTaskError> for AgentRunError {
    fn from(error: AgentTaskError) -> Self {
        Self::Task(Box::new(error))
    }
}

impl From<AgentRunError> for AgentChoreographyError {
    fn from(error: AgentRunError) -> Self {
        match error {
            AgentRunError::Identity(error) => Self::Identity(error),
            AgentRunError::Schema(error) => Self::Schema(error),
            AgentRunError::Choreography(error) => *error,
            AgentRunError::Persistence(error) => Self::Persistence(error),
            other => Self::PayloadEncoding {
                message: other.to_string(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::AgentHandoffStatus;
    use crate::definition::{AgentCredentialBindingRef, AgentTaskDefinitionId};
    use crate::effect::{AgentEffectSpec, AgentReconciliationProtocolRef};
    use crate::loop_runtime::CURRENT_AGENT_LOOP_ADAPTER_VERSION;
    use crate::model::{AgentModelTurn, AgentToolCallId, AgentToolCallRequest};
    use crate::schema::CURRENT_AGENT_MODEL_TURN_SCHEMA_VERSION;
    use crate::task::{
        AgentAcceptedResult, AgentSchemaId, AgentSchemaRef, AgentTaskContent, AgentTaskDefinition,
    };
    use crate::AgentToolId;

    /// A fixture loop state with nothing recorded on it yet.
    fn segment_mark_fixture() -> (AgentRunScope, AgentLoopState) {
        let scope = AgentRunScope::new(
            TenantId::new("tenant"),
            AgentId::new("agent").expect("the agent id is valid"),
            AgentRunId::new("run").expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The segment-mark fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let budget = AgentRunBudget::allocate(
            crate::budget::AgentBudgetGrant::from_ceilings(&definition.budgets),
            AgentTimestampMillis::new(1),
        );
        let loop_state = AgentLoopState::started(
            AgentTaskId::new("task").expect("the task id is valid"),
            None,
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            definition.version,
            budget,
        );
        (scope, loop_state)
    }

    /// A reason always explains the code beside it. Compensating an ambiguous
    /// effect overwrites its code with `compensated`, so the reason the
    /// failed attempt left must go with the code it explained.
    #[test]
    fn compensating_an_effect_clears_the_reason_its_code_no_longer_names() {
        let now = AgentTimestampMillis::new(1);
        let (scope, mut loop_state) = segment_mark_fixture();
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The compensation fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let mut effect = AgentRunEffect::new(
            &scope,
            loop_state.turn(),
            0,
            AgentRunEffectRequest::Tool {
                call: Box::new(
                    AgentToolCallRequest::new(
                        AgentToolCallId::new("call-1").expect("the call id is valid"),
                        AgentToolId::new("charge-card").expect("the tool id is valid"),
                        serde_json::json!({}),
                    )
                    .expect("the call is bounded"),
                ),
            },
            &AgentEffectSpec::non_idempotent(),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the effect derives");
        effect.status = AgentRunEffectStatus::Indeterminate;
        effect.last_error_code = Some("dispatch-collaborator-failed".to_string());
        effect.last_error_reason = crate::failure::AgentFailureReason::new("mcp-tool-error");
        assert!(
            effect.last_error_reason.is_some(),
            "the fixture holds a reason"
        );
        let evidence = crate::effect::AgentUnknownOutcomeEvidence::new(
            Some(AgentTimestampMillis::new(4_242)),
            true,
        );
        effect.unknown_outcome = Some(evidence.clone());
        let effect_id = effect.effect_id.clone();
        let generation = effect.generation;
        loop_state
            .record_effect(effect)
            .expect("the effect records");
        let mut state = AgentRunState::unassigned(scope.clone(), now);
        state.run = Some(AgentRun {
            binding: AgentRunBinding::new(
                scope.clone(),
                AgentTaskId::new("task").expect("the task id is valid"),
            ),
            generation: AgentAssignmentGeneration::new(1),
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "input": "x" }))
                .expect("the input is inline-bounded"),
            status: AgentRunStatus::WaitingForEffect,
            loop_state,
            terminal_reason: None,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: now,
            terminal_at: None,
        });

        schedule_compensation(
            &mut state,
            &effect_id,
            generation,
            AgentCompensationRef::new("refund-charge").expect("the ref is valid"),
            &AgentEffectPolicies::default(),
            now,
        )
        .expect("the compensation schedules");

        let compensated = state
            .run()
            .expect("the run exists")
            .loop_state
            .effects()
            .iter()
            .find(|effect| effect.effect_id == effect_id)
            .expect("the compensated effect is held");
        assert_eq!(compensated.status, AgentRunEffectStatus::Compensated);
        assert_eq!(compensated.last_error_code.as_deref(), Some("compensated"));
        assert_eq!(
            compensated.last_error_reason, None,
            "no reason outlives the code it explained"
        );
        assert_eq!(
            compensated.unknown_outcome,
            Some(evidence),
            "the evidence is the generation's history: what it says about the attempt \
             stays true, and only a new generation clears it"
        );
    }

    /// By its status alone, a live run's active clock is stopped by exactly
    /// the three waits for a person (issue #257): `WaitingForApproval`,
    /// `WaitingForAuthorization` and `WaitingForReconciliation`. Every other
    /// status a live run that is not winding down can hold runs it, unless
    /// the run rests on a fan-in wait (issue #336), which is no status and
    /// stops it under any. `Cancelling` is a wind-down and the terminal
    /// statuses are ends, so each stops it for good, as a recorded end does
    /// under any status.
    ///
    /// The match below is exhaustive, so a new status does not compile until
    /// it is decided here. It also names each status's successor in
    /// declaration order, and the walk from `Accepted` checks every status
    /// that chain reaches. The chain is not checked to reach them all: a
    /// new status must be linked into it, and the count below raised, for
    /// the walk to check it.
    #[test]
    fn of_the_statuses_only_the_waits_for_a_person_stop_a_live_runs_active_clock() {
        use AgentRunStatus as S;

        /// What a status does to the active clock of a run with no end
        /// recorded.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Clock {
            /// A live run under it works: its clock runs.
            Runs,
            /// A live run under it waits for a person: its clock stops.
            Stops,
            /// The run winds down under it, or has ended: its clock stops
            /// for good.
            StopsForGood,
        }

        /// What `status` does to the clock, and the status declared after
        /// it.
        const fn decided(status: AgentRunStatus) -> (Clock, Option<AgentRunStatus>) {
            match status {
                S::Accepted => (Clock::Runs, Some(S::Running)),
                S::Running => (Clock::Runs, Some(S::WaitingForTimer)),
                S::WaitingForTimer => (Clock::Runs, Some(S::WaitingForEffect)),
                S::WaitingForEffect => (Clock::Runs, Some(S::WaitingForApproval)),
                S::WaitingForApproval => (Clock::Stops, Some(S::WaitingForAuthorization)),
                S::WaitingForAuthorization => (Clock::Stops, Some(S::WaitingForReconciliation)),
                S::WaitingForReconciliation => (Clock::Stops, Some(S::Suspended)),
                S::Suspended => (Clock::Runs, Some(S::Cancelling)),
                S::Cancelling => (Clock::StopsForGood, Some(S::Compensating)),
                S::Compensating => (Clock::Runs, Some(S::HandedOff)),
                S::HandedOff => (Clock::StopsForGood, Some(S::Superseded)),
                S::Superseded => (Clock::StopsForGood, Some(S::Completed)),
                S::Completed => (Clock::StopsForGood, Some(S::Failed)),
                S::Failed => (Clock::StopsForGood, Some(S::Cancelled)),
                S::Cancelled => (Clock::StopsForGood, None),
            }
        }

        let (scope, loop_state) = segment_mark_fixture();
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The active-clock fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let run_under = |status, terminal_reason| AgentRun {
            binding: AgentRunBinding::new(
                scope.clone(),
                AgentTaskId::new("task").expect("the task id is valid"),
            ),
            generation: AgentAssignmentGeneration::new(1),
            definition: definition.clone(),
            input: AgentTaskContent::inline(serde_json::json!({ "input": "x" }))
                .expect("the input is inline-bounded"),
            status,
            loop_state: loop_state.clone(),
            terminal_reason,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: AgentTimestampMillis::new(1),
            terminal_at: None,
        };

        let at = AgentTimestampMillis::new(1);
        let mut walked = Vec::new();
        let mut next = Some(S::Accepted);
        while let Some(status) = next {
            assert!(
                walked.iter().all(|(seen, _)| *seen != status),
                "the walk comes back to {status:?}"
            );
            let (clock, after) = decided(status);
            let run = run_under(status, None);
            assert_eq!(
                clock == Clock::StopsForGood,
                run.winding_down() || status.is_terminal(),
                "{status:?}: a wind-down or an end exactly when decided so"
            );
            assert_eq!(
                run.stops_the_active_clock(),
                clock != Clock::Runs,
                "{status:?} with no end recorded: decided {clock:?}"
            );
            let ending = run_under(status, Some(AgentRunTerminalReason::ResultAccepted));
            assert!(
                ending.stops_the_active_clock(),
                "{status:?} with an end recorded: the clock stops for good"
            );
            let mut resting = run_under(status, None);
            let member = crate::fan_in::AgentFanInMemberId::Delegation(
                crate::identity::AgentDelegationId::new("child").expect("the id is valid"),
            );
            let state = &mut resting.loop_state;
            state.join_fan_in(crate::fan_in::AgentFanInPolicy::All, member, 1, at);
            state.set_phase(AgentLoopPhase::AwaitingChildren);
            assert_eq!(
                resting.stops_the_active_clock(),
                clock != Clock::Runs,
                "{status:?} with a group still open: the status decides"
            );
            let call = AgentToolCallId::new("await").expect("the call id is valid");
            assert!(resting.loop_state.close_fan_in(call, None, 1));
            assert!(
                resting.stops_the_active_clock(),
                "{status:?} resting on a fan-in wait: the clock stops"
            );
            walked.push((status, clock));
            next = after;
        }
        assert_eq!(walked.len(), 15, "the walk reaches the 15 linked statuses");
        let for_a_person: Vec<AgentRunStatus> = walked
            .iter()
            .filter(|(_, clock)| *clock == Clock::Stops)
            .map(|(status, _)| *status)
            .collect();
        assert_eq!(
            for_a_person,
            [
                S::WaitingForApproval,
                S::WaitingForAuthorization,
                S::WaitingForReconciliation
            ],
            "the stop set"
        );
    }

    /// A saturated decision outbox must not silence the decide span.
    ///
    /// The outbox is a ring, and it saturates exactly when a wired decision
    /// sink cannot be drained — its backend is down, so `flush_decision_events`
    /// breaks on the first error and clears nothing. From then on every
    /// transition evicts one entry and pushes one, so the *length* never moves
    /// and the prefix-length diff this replaced reported that the transition
    /// had committed no decisions at all.
    #[test]
    fn a_saturated_decision_outbox_still_reports_what_a_transition_added() {
        let now = AgentTimestampMillis::new(1);
        let (scope, mut loop_state) = segment_mark_fixture();

        for slot in 0..crate::loop_runtime::AGENT_RUN_DECISION_OUTBOX_CAPACITY {
            loop_state.queue_decision(
                &scope,
                AgentDecisionDraft::new(
                    AgentDecisionKind::Continue,
                    AgentDecisionSource::DeterministicPolicy,
                    format!("fill-{slot}"),
                ),
                now,
            );
        }
        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);
        assert_eq!(
            loop_state.decision_sequence(),
            crate::loop_runtime::AGENT_RUN_DECISION_OUTBOX_CAPACITY as u64,
            "every fill decision was newly owed"
        );
        let saturated = loop_state.decision_outbox().len();
        assert_eq!(
            saturated,
            crate::loop_runtime::AGENT_RUN_DECISION_OUTBOX_CAPACITY,
            "the ring must be full, or this proves nothing"
        );

        // The transition under measurement: it commits two decisions.
        let marks = segment_marks(&loop_state);
        for slot in ["committed-a", "committed-b"] {
            loop_state.queue_decision(
                &scope,
                AgentDecisionDraft::new(
                    AgentDecisionKind::CallTools,
                    AgentDecisionSource::Model,
                    slot,
                ),
                now,
            );
        }
        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);
        assert_eq!(
            loop_state.decision_sequence(),
            marks.decision_sequence + 2,
            "both of the transition's decisions were newly owed"
        );

        assert_eq!(
            loop_state.decision_outbox().len(),
            saturated,
            "the ring evicted as it pushed, which is the whole point"
        );
        let (decisions, _) = segment_additions(&loop_state, &marks);
        assert_eq!(
            decisions.len(),
            2,
            "the segment must carry the decisions this transition committed"
        );
        assert!(decisions
            .iter()
            .all(|event| event.sequence > marks.decision_sequence));

        // The rule this replaced, spelled out: a length captured before and
        // skipped after finds nothing on a ring that evicts as it pushes.
        assert_eq!(
            loop_state.decision_outbox().iter().skip(saturated).count(),
            0,
            "a prefix-length diff reports an empty transition here"
        );
    }

    /// Each terminal status records its own end kind, and a status no
    /// terminal reason yields falls back to `fail`.
    #[test]
    fn each_terminal_status_maps_to_its_end_kind() {
        for (status, kind) in [
            (AgentRunStatus::Completed, AgentDecisionKind::Complete),
            (AgentRunStatus::Failed, AgentDecisionKind::Fail),
            (AgentRunStatus::Cancelled, AgentDecisionKind::Cancel),
            (AgentRunStatus::HandedOff, AgentDecisionKind::Handoff),
            (AgentRunStatus::Superseded, AgentDecisionKind::Supersede),
            (AgentRunStatus::Running, AgentDecisionKind::Fail),
            (AgentRunStatus::Cancelling, AgentDecisionKind::Fail),
        ] {
            assert_eq!(end_kind(status), kind, "{status:?}");
        }
    }

    /// A turn that enters its fan-in wait, leaves it, and enters it again
    /// records each entry under its own identity: the slot's ordinal is the
    /// run's decision sequence before the entering write, which the first
    /// entry's own wait advanced. A seal that re-rests the wait, or leaves
    /// it, records nothing.
    #[test]
    fn each_fan_in_entry_in_one_turn_records_its_own_wait() {
        let now = AgentTimestampMillis::new(10);
        let (scope, loop_state) = segment_mark_fixture();
        let turn = loop_state.turn();
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The wait fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let mut resting = AgentRunState::unassigned(scope.clone(), now);
        resting.run = Some(AgentRun {
            binding: AgentRunBinding::new(scope.clone(), loop_state.task().clone()),
            generation: AgentAssignmentGeneration::new(1),
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            status: AgentRunStatus::Running,
            loop_state,
            terminal_reason: None,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: now,
            terminal_at: None,
        });
        let participant = AgentRunParticipant {
            decisions: Some(AgentDecisionEventVocabulary::Version1),
        };
        let phase = |state: &AgentRunState, phase: AgentLoopPhase| {
            let mut next = state.clone();
            next.run_mut()
                .expect("the run exists")
                .loop_state
                .set_phase(phase);
            next
        };
        let seal = |before: &AgentRunState, mut after: AgentRunState| {
            participant.seal(before, &mut after, now);
            after
        };
        let owed = |state: &AgentRunState| -> Vec<String> {
            state
                .loop_state()
                .expect("the loop exists")
                .decision_outbox()
                .iter()
                .map(|event| event.operation_id.as_str().to_string())
                .collect()
        };

        let resting = phase(&resting, AgentLoopPhase::AwaitingTools);
        let entered = seal(&resting, phase(&resting, AgentLoopPhase::AwaitingChildren));
        let first = owed(&entered);
        assert_eq!(first.len(), 1);
        assert!(first[0].ends_with("/wait-children-q0"), "{first:?}");

        let re_rested = seal(&entered, entered.clone());
        assert_eq!(owed(&re_rested), first, "a re-rest records nothing");
        let left = seal(&re_rested, phase(&re_rested, AgentLoopPhase::AwaitingTools));
        assert_eq!(owed(&left), first, "leaving the wait records nothing");

        let again = seal(&left, phase(&left, AgentLoopPhase::AwaitingChildren));
        let both = owed(&again);
        assert_eq!(both.len(), 2, "{both:?}");
        assert!(both[1].ends_with("/wait-children-q1"), "{both:?}");
        assert_eq!(
            again
                .loop_state()
                .expect("the loop exists")
                .decision_outbox()
                .iter()
                .map(|event| event.turn)
                .collect::<Vec<_>>(),
            [turn, turn],
            "both entries are in one turn"
        );
    }

    /// Queues one draft of `kind` under `slot` on the fixture's loop state.
    fn queue(
        loop_state: &mut AgentLoopState,
        scope: &AgentRunScope,
        kind: AgentDecisionKind,
        slot: &str,
    ) {
        loop_state.queue_decision(
            scope,
            AgentDecisionDraft::new(kind, AgentDecisionSource::DeterministicPolicy, slot),
            AgentTimestampMillis::new(1),
        );
    }

    /// The first vocabulary discards a kind an older reader cannot decode
    /// *before* it is given a sequence, so the stream it writes has no hole
    /// and no drop is counted.
    #[test]
    fn version_one_discards_a_new_kind_without_consuming_a_sequence() {
        let (scope, mut loop_state) = segment_mark_fixture();
        queue(&mut loop_state, &scope, AgentDecisionKind::Continue, "a");
        queue(
            &mut loop_state,
            &scope,
            AgentDecisionKind::ResolveCheckpoint,
            "b",
        );
        queue(&mut loop_state, &scope, AgentDecisionKind::Continue, "c");

        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);

        let outbox = loop_state.decision_outbox();
        assert_eq!(
            outbox.iter().map(|event| event.kind).collect::<Vec<_>>(),
            vec![AgentDecisionKind::Continue, AgentDecisionKind::Continue]
        );
        assert_eq!(
            outbox
                .iter()
                .map(|event| event.sequence)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(loop_state.decision_sequence(), 2);
        assert_eq!(loop_state.decision_drops(), 0);

        // The commit drained the list: a later commit under the wider
        // vocabulary finds nothing left to write.
        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version2);
        assert_eq!(loop_state.decision_outbox().len(), 2);
        assert_eq!(loop_state.decision_sequence(), 2);
    }

    /// A written kind whose identity cannot be formed is lost, and the loss
    /// consumes its sequence so a replay sees the hole.
    #[test]
    fn an_unformable_draft_of_a_written_kind_consumes_a_sequence_and_counts_a_drop() {
        let (scope, mut loop_state) = segment_mark_fixture();
        queue(&mut loop_state, &scope, AgentDecisionKind::Continue, "");
        queue(&mut loop_state, &scope, AgentDecisionKind::Continue, "ok");

        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);

        assert_eq!(
            loop_state
                .decision_outbox()
                .iter()
                .map(|event| event.sequence)
                .collect::<Vec<_>>(),
            vec![2]
        );
        assert_eq!(loop_state.decision_sequence(), 2);
        assert_eq!(loop_state.decision_drops(), 1);
    }

    /// An unformable draft of a kind the vocabulary does not write was never
    /// going to be written, so it costs neither a sequence nor a drop.
    #[test]
    fn an_unformable_draft_of_an_unwritten_kind_consumes_nothing() {
        let (scope, mut loop_state) = segment_mark_fixture();
        queue(&mut loop_state, &scope, AgentDecisionKind::Cancel, "");

        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);

        assert!(loop_state.decision_outbox().is_empty());
        assert_eq!(loop_state.decision_sequence(), 0);
        assert_eq!(loop_state.decision_drops(), 0);
    }

    /// An event larger than the outbox's byte bound on its own is dropped on
    /// arrival, since evicting every owed event would still not make room.
    /// The loss consumes its sequence and counts a drop, and the events
    /// already owed stay owed.
    #[test]
    fn an_event_over_the_byte_bound_on_its_own_is_dropped_and_leaves_the_owed_events() {
        let (scope, mut loop_state) = segment_mark_fixture();
        queue(
            &mut loop_state,
            &scope,
            AgentDecisionKind::Continue,
            "small",
        );
        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);

        // Every event copies the loop's telemetry. The write gate now holds a
        // context to `AGENT_TELEMETRY_CONTEXT_MAX_BYTES`, so no new context
        // can outgrow the bound alone; a record stored before that limit
        // still can, and a read keeps what it finds. Decode one.
        let wide = rakka_agent_workflow::AgentTelemetryContext {
            span_links: vec![rakka_agent_workflow::AgentSpanLink {
                trace_id: "0af7651916cd43dd8448eb211c80319c".to_string(),
                span_id: "b7ad6b7169203331".to_string(),
                trace_state: None,
                attributes: (0..64)
                    .map(|index| (format!("key-{index}"), "v".repeat(1000)))
                    .collect(),
            }],
            ..Default::default()
        };
        let mut stored = serde_json::to_value(&loop_state).expect("the state encodes");
        stored
            .as_object_mut()
            .expect("the state is an object")
            .insert(
                "telemetry".to_string(),
                serde_json::to_value(&wide).expect("the context encodes"),
            );
        let mut loop_state: AgentLoopState =
            serde_json::from_value(stored).expect("a wide stored context decodes");
        queue(
            &mut loop_state,
            &scope,
            AgentDecisionKind::Continue,
            "oversize",
        );
        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);

        assert_eq!(
            loop_state
                .decision_outbox()
                .iter()
                .map(|event| event.sequence)
                .collect::<Vec<_>>(),
            vec![1],
            "the owed event is not evicted for an event that could never fit"
        );
        assert_eq!(loop_state.decision_sequence(), 2);
        assert_eq!(loop_state.decision_drops(), 1);
    }

    /// A draft is positioned when it is queued: a transition that advances
    /// the turn after deciding (the `iterate` decision does) still records
    /// the decision under the turn, phase and context it was made in.
    #[test]
    fn a_queued_draft_keeps_the_turn_and_phase_it_was_queued_under() {
        let (scope, mut loop_state) = segment_mark_fixture();
        loop_state.set_phase(AgentLoopPhase::DecidingContinuation);
        let context =
            AgentContextSnapshotRef::for_turn(&scope, 1).expect("the context reference derives");
        loop_state.set_context_snapshot(context.clone());
        let turn = loop_state.turn();
        queue(
            &mut loop_state,
            &scope,
            AgentDecisionKind::Continue,
            "iterate",
        );

        loop_state.begin_turn(None);
        loop_state.set_phase(AgentLoopPhase::AwaitingModel);
        assert_ne!(
            loop_state.turn(),
            turn,
            "the turn moved, or this proves nothing"
        );
        assert_eq!(loop_state.context_snapshot(), None);

        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version2);

        let event = loop_state
            .decision_outbox()
            .first()
            .expect("the draft was committed");
        assert_eq!(event.turn, turn);
        assert_eq!(event.phase, AgentLoopPhase::DecidingContinuation);
        assert_eq!(event.context_snapshot, Some(context));
    }

    /// The draft list is transient: it never counts in equality — so the
    /// host's unchanged-state comparison and `unchanged_by` behave as before
    /// — and it is never serialized.
    #[test]
    fn pending_drafts_never_count_in_equality() {
        let (scope, mut loop_state) = segment_mark_fixture();
        let before = loop_state.clone();
        queue(&mut loop_state, &scope, AgentDecisionKind::Continue, "a");

        assert_eq!(before, loop_state);
        assert_eq!(
            serde_json::to_value(&before).expect("the state serializes"),
            serde_json::to_value(&loop_state).expect("the state serializes"),
            "a queued draft is never serialized"
        );

        loop_state.commit_decisions(AgentDecisionEventVocabulary::Version1);
        assert_ne!(before, loop_state, "a committed draft does count");
    }

    /// Recording a checkpoint the loop already holds changes nothing and says so,
    /// which is what keeps a re-entered open from recording a second decision.
    #[test]
    fn recording_a_held_checkpoint_reports_it_was_not_new() {
        let now = AgentTimestampMillis::new(1);
        let (scope, mut loop_state) = segment_mark_fixture();
        let context =
            AgentContextSnapshotRef::for_turn(&scope, loop_state.turn()).expect("the ref derives");
        let effect = AgentRunEffect::new(
            &scope,
            loop_state.turn(),
            0,
            AgentRunEffectRequest::Model {
                context,
                profile: None,
            },
            &AgentEffectSpec::read_only(),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the effect derives");
        let held = crate::checkpoints::AgentCheckpoint::open(
            HumanCheckpointId::new("held"),
            crate::checkpoints::AgentCheckpointKind::Approval,
            scope.clone(),
            &effect,
            "summary",
            PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            now,
        )
        .expect("the checkpoint opens");

        assert!(loop_state
            .record_checkpoint(held.clone())
            .expect("the first record succeeds"));
        assert!(!loop_state
            .record_checkpoint(held)
            .expect("the repeat succeeds"));
        assert_eq!(loop_state.open_checkpoints().len(), 1);
    }

    /// A transition that retires one checkpoint and opens another must still
    /// close a `CheckpointOpen` segment.
    ///
    /// `open_checkpoints` is pruned with `retain`, so the length is flat across
    /// such a transition and the prefix-length diff closed no segment — and
    /// that span carries `rakka.agent.checkpoint.kind`, the only selector
    /// specification 17.16's checkpoint retention class has.
    #[test]
    fn retiring_and_opening_a_checkpoint_in_one_transition_still_names_the_opened_one() {
        let now = AgentTimestampMillis::new(1);
        let (scope, mut loop_state) = segment_mark_fixture();

        let context =
            AgentContextSnapshotRef::for_turn(&scope, loop_state.turn()).expect("the ref derives");
        let effect = AgentRunEffect::new(
            &scope,
            loop_state.turn(),
            0,
            AgentRunEffectRequest::Model {
                context,
                profile: None,
            },
            &AgentEffectSpec::read_only(),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the effect derives");

        let checkpoint = |id: &str, kind| {
            crate::checkpoints::AgentCheckpoint::open(
                HumanCheckpointId::new(id),
                kind,
                scope.clone(),
                &effect,
                "summary",
                PrincipalRef {
                    principal_type: "service".to_string(),
                    principal_id: "operator".to_string(),
                    display_name: None,
                },
                now,
            )
            .expect("the checkpoint opens")
        };

        loop_state
            .record_checkpoint(checkpoint(
                "retired",
                crate::checkpoints::AgentCheckpointKind::Approval,
            ))
            .expect("the first checkpoint records");

        // The transition under measurement: it retires one and opens one.
        let marks = segment_marks(&loop_state);
        let held = loop_state.open_checkpoints().len();
        loop_state.drop_checkpoint(&HumanCheckpointId::new("retired"));
        loop_state
            .record_checkpoint(checkpoint(
                "opened",
                crate::checkpoints::AgentCheckpointKind::SecurityAuthorization,
            ))
            .expect("the second checkpoint records");

        assert_eq!(
            loop_state.open_checkpoints().len(),
            held,
            "the retire and the open cancel out in the length, which is the point"
        );
        let (_, opened) = segment_additions(&loop_state, &marks);
        assert_eq!(
            opened
                .iter()
                .map(|checkpoint| checkpoint.kind.as_label())
                .collect::<Vec<_>>(),
            vec!["security-authorization"],
            "the newly opened checkpoint must reach a segment"
        );

        // The rule this replaced, spelled out.
        assert_eq!(
            loop_state.open_checkpoints().iter().skip(held).count(),
            0,
            "a prefix-length diff closes no checkpoint segment here"
        );
    }

    /// The working set the two older growth tests measure, under the longest
    /// identifiers that need no escape: the run holding it, the bytes of the
    /// record acceptance admitted before any of it was recorded, and the scope.
    ///
    /// It holds parts of a run that no moment of one holds together: the
    /// pending turn, its full effect fan-out, every tool result, the proposal,
    /// the accepted result, the feedback, the terminal reason, the count of
    /// attempts uncounted calls made and the active clock at their widest. It
    /// is not every working set: it has no gate, no grant, no reconciliation
    /// checkpoint, no trace context and no escaped character (issue #266). The
    /// decision outbox is left empty: a test that needs it fills it itself.
    fn maximal_working_set() -> (AgentRun, usize, AgentRunScope) {
        let now = AgentTimestampMillis::new(1);
        let maximal_reason = crate::failure::AgentFailureReason::guardrail(
            crate::definition::AgentGuardrailStageId::new(
                "s".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
            )
            .expect("the stage id is valid"),
            "c".repeat(crate::failure::AGENT_FAILURE_REASON_CODE_MAX_LENGTH),
        );
        // Maximal identifiers: every derived id in the working set — effect
        // ids, idempotency keys, the proposal id — scales with these.
        let long = "a".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);
        let scope = AgentRunScope::new(
            TenantId::new(&long),
            AgentId::new(&long).expect("the agent id is valid"),
            AgentRunId::new(&long).expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let task = AgentTaskId::new(&long).expect("the task id is valid");
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The growth-reserve fixture.",
            schema.clone(),
            schema.clone(),
        )
        .expect("the definition is valid");

        let budget = AgentRunBudget::allocate(
            crate::budget::AgentBudgetGrant::from_ceilings(&definition.budgets),
            now,
        );
        // A run serving a goal carries its id from acceptance on, and every
        // decision event copies it.
        let loop_state = AgentLoopState::started(
            task.clone(),
            Some(AgentGoalId::new(&long).expect("the goal id is valid")),
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            definition.version,
            budget,
        );
        let mut run = AgentRun {
            binding: AgentRunBinding::new(scope.clone(), task),
            generation: AgentAssignmentGeneration::new(1),
            definition: definition.clone(),
            input: AgentTaskContent::inline(serde_json::json!({ "input": "x" }))
                .expect("the input is inline-bounded"),
            status: AgentRunStatus::Running,
            loop_state,
            terminal_reason: None,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: now,
            terminal_at: None,
        };
        let baseline = run.materialized_size_bytes();

        // The count of attempts the run's uncounted calls made, at its
        // widest. Acceptance stores none, so the whole field is growth.
        //
        // The active-time limit and its clock, at their widest (issue #257):
        // the time counted and the instant it was counted at the largest
        // figures they can hold, and the clock running, the wider of its two
        // states. Acceptance stores the limit and a clock with nothing
        // counted, so counting the whole of both as growth over-counts it.
        let widest = run
            .loop_state
            .budget()
            .with_uncounted_attempts(u64::MAX)
            .with_active_clock(u64::MAX, u64::MAX, AgentTimestampMillis::new(u64::MAX));
        *run.loop_state.budget_mut() = widest;

        // The feedback of a rejected proposal, at its bound.
        run.loop_state
            .begin_turn(Some("f".repeat(AGENT_RUN_DETAIL_MAX_LENGTH)));
        let turn = run.loop_state.turn();

        // The spec below is deliberately wide: a reconciliation protocol, a
        // credential binding, and a timeout all enlarge the record.
        let spec = AgentEffectSpec::reconcileable(
            AgentReconciliationProtocolRef::new("r".repeat(64)).expect("the protocol ref is valid"),
            3,
        )
        .expect("the spec is valid")
        .with_credential_binding(
            AgentCredentialBindingRef::new("c".repeat(64)).expect("the binding ref is valid"),
        )
        .with_timeout_ms(60_000);

        // The context reference and the completed model effect of the turn.
        let context =
            AgentContextSnapshotRef::for_turn(&scope, turn).expect("the reference derives");
        run.loop_state.set_context_snapshot(context.clone());
        let mut model_effect = AgentRunEffect::new(
            &scope,
            turn,
            0,
            AgentRunEffectRequest::Model {
                context,
                profile: None,
            },
            &spec,
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the model effect derives");
        model_effect.status = AgentRunEffectStatus::Succeeded;
        model_effect.last_error_code = Some("c".repeat(AGENT_RUN_DETAIL_MAX_LENGTH));
        model_effect.last_error_reason = Some(maximal_reason.clone());
        model_effect.unknown_outcome = Some(crate::effect::AgentUnknownOutcomeEvidence::new(
            Some(AgentTimestampMillis::new(u64::MAX)),
            true,
        ));
        run.loop_state
            .record_effect(model_effect)
            .expect("the model effect records");

        // The maximal pending turn: the full tool fan-out, with the arguments
        // sized so the turn sits just under its own bound.
        let calls: Vec<AgentToolCallRequest> = (0..crate::model::AGENT_MODEL_MAX_TOOL_CALLS)
            .map(|index| {
                AgentToolCallRequest::new(
                    AgentToolCallId::new(format!("call-{index}")).expect("the call id is valid"),
                    AgentToolId::new(format!("tool-{index}")).expect("the tool id is valid"),
                    serde_json::json!("b".repeat(1850)),
                )
                .expect("the arguments are bounded")
            })
            .collect();
        let mut pending = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION);
        assert_eq!(
            pending.schema_version(),
            CURRENT_AGENT_MODEL_TURN_SCHEMA_VERSION
        );
        for call in &calls {
            pending = pending.with_tool_call(call.clone());
        }
        pending
            .validate()
            .expect("the maximal turn is still bounded");
        run.loop_state.set_pending_turn(pending);

        // One outstanding effect per call — each copies its call — and one
        // maximal tool result per call besides.
        for (index, call) in calls.into_iter().enumerate() {
            let mut effect = AgentRunEffect::new(
                &scope,
                turn,
                index + 1,
                AgentRunEffectRequest::Tool {
                    call: Box::new(call.clone()),
                },
                &spec,
                AgentRevisionNumber::INITIAL,
                now,
            )
            .expect("the tool effect derives");
            effect.last_error_code = Some("c".repeat(AGENT_RUN_DETAIL_MAX_LENGTH));
            effect.last_error_reason = Some(maximal_reason.clone());
            effect.unknown_outcome = Some(crate::effect::AgentUnknownOutcomeEvidence::new(
                Some(AgentTimestampMillis::new(u64::MAX)),
                true,
            ));
            run.loop_state
                .record_effect(effect)
                .expect("the tool effect records");
            run.loop_state.record_tool_result(AgentToolResult {
                call_id: call.call_id,
                content: AgentTaskContent::inline(serde_json::json!("c".repeat(1900)))
                    .expect("the result is inline-bounded"),
                recorded_at: now,
                tool: None,
                effect_id: None,
            });
        }

        // The proposal, the accepted result at its inline bound, and the
        // terminal reason, none of which coexist with a full fan-out in any
        // reachable state. They are measured together all the same.
        let proposal_id = proposal_operation_id(&scope, turn).expect("the proposal id derives");
        let content = AgentTaskContent::inline(serde_json::json!("d".repeat(7900)))
            .expect("the result is inline-bounded");
        let digest = content.digest();
        run.loop_state.set_proposal(AgentRunProposal {
            proposal_id: proposal_id.clone(),
            turn,
            result_schema: definition.result_schema.clone(),
            definition_id: definition.definition_id.clone(),
            definition_version: definition.version,
            digest: digest.clone(),
            proposed_at: now,
        });
        run.loop_state.set_accepted_result(AgentAcceptedResult {
            proposal_id,
            run: Some(scope.run().clone()),
            principal: None,
            definition_id: definition.definition_id.clone(),
            definition_version: definition.version,
            result_schema: definition.result_schema,
            content,
            digest,
            evidence: Vec::new(),
            accepted_at: now,
        });
        // The largest terminal reason: an effect failure naming the last
        // effect the fan-out derived under the maximal identifiers, with its
        // code at the detail bound and the maximal reason beside it.
        run.terminal_reason = Some(AgentRunTerminalReason::EffectFailed {
            effect_id: effect_id_for(&scope, turn, crate::model::AGENT_MODEL_MAX_TOOL_CALLS)
                .expect("the effect id derives"),
            code: "c".repeat(AGENT_RUN_DETAIL_MAX_LENGTH),
            reason: Some(maximal_reason.clone()),
            attempts: Some(u32::MAX),
            max_attempts: Some(u32::MAX),
        });

        (run, baseline, scope)
    }

    /// The older working set ([`maximal_working_set`]) fits the growth reserve
    /// by itself, and a delegation's whole lifecycle fits the price its door
    /// charges.
    ///
    /// A measurement, kept so that growth in the record is noticed. It does
    /// not show that everything a run may hold fits the reserve: what the
    /// reserve is for is shown by
    /// `the_growth_reserve_covers_an_ordinary_turn_with_gates_a_trace_and_a_full_outbox`.
    /// The outbox is added by
    /// `the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox`.
    #[test]
    fn the_growth_reserve_covers_the_maximal_working_set() {
        let (mut run, baseline, scope) = maximal_working_set();
        let now = AgentTimestampMillis::new(1);
        let turn = run.loop_state.turn();
        let long = "a".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);

        let growth = run.materialized_size_bytes().saturating_sub(baseline);
        assert!(
            growth <= AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
            "the maximal working set grows the record by {growth} bytes, which exceeds the \
             {AGENT_RUN_STATE_GROWTH_RESERVE_BYTES} byte reserve"
        );

        // The delegation lifecycle is priced at the interception door, not on
        // the reserve: each committed delegation reserved twice its record
        // bytes plus [`AGENT_DELEGATION_COMMIT_OVERHEAD_BYTES`] of headroom,
        // and everything the delegation later grows the record by — the cell,
        // the child's terminal result, the group's membership, timeout mark,
        // and resolution share, and the resolution table recorded as the
        // awaiting call's tool result — must fit inside that price. This half
        // holds the overhead constant to that claim, at the same maximal
        // identifiers.
        let before_delegations = run.materialized_size_bytes();
        let mut door_price = 0_usize;
        let mut members = Vec::new();
        for slot in 0..crate::delegation::AGENT_RUN_MAX_DELEGATIONS {
            let delegation = crate::delegation::delegation_id_for(&scope, turn, slot)
                .expect("the delegation id derives");
            members.push(delegation.clone());
            let record = crate::delegation::AgentDelegationRecord {
                environments: Default::default(),
                knowledge_spaces: Default::default(),
                read_capabilities: Default::default(),
                delegation: delegation.clone(),
                goal: None,
                parent_task: AgentTaskId::new(&long).expect("the task id is valid"),
                parent_run: scope.clone(),
                lineage: Vec::new(),
                ancestors: Vec::new(),
                depth: 1,
                requested_skill: crate::definition::AgentCapabilityId::new("skill")
                    .expect("the capability id is valid"),
                resolved: crate::delegation::AgentDelegationTarget::new(
                    AgentId::new("specialist").expect("the agent id is valid"),
                    AgentTaskDefinitionId::new("specialist-definition")
                        .expect("the definition id is valid"),
                ),
                a2a_message_id: delegation.as_str().to_string(),
                deduplication_key: delegation.as_str().to_string(),
                turn,
                slot,
                effect: effect_id_for(&scope, turn, slot).expect("the effect id derives"),
                call_id: AgentToolCallId::new(format!("delegate-{slot}"))
                    .expect("the call id is valid"),
                input: AgentTaskContent::inline(serde_json::json!({"input": "x"}))
                    .expect("the input is inline-bounded"),
                result_schema: None,
                budget: None,
                granted_descendants: Some(u64::MAX),
                deadline: Some(now),
                definition_revision: AgentRevisionNumber::INITIAL,
                settings_revision: AgentRevisionNumber::INITIAL,
                telemetry: Default::default(),
                created_at: now,
            };
            let record_bytes = serde_json::to_vec(&record)
                .expect("the record encodes")
                .len();
            door_price = door_price
                .saturating_add(record_bytes.saturating_mul(2))
                .saturating_add(AGENT_DELEGATION_COMMIT_OVERHEAD_BYTES);
            let mut cell = crate::delegation::AgentDelegationCell::pending(Box::new(record));
            cell.settle_child_created(
                AgentTaskId::new(&long).expect("the task id is valid"),
                Some(AgentRunId::new(&long).expect("the run id is valid")),
                now,
            );
            cell.record_child_result(crate::delegation::AgentDelegationChildResult {
                status: crate::task::AgentTaskStatus::Failed,
                terminal_reason: Some("t".repeat(AGENT_RUN_DETAIL_MAX_LENGTH)),
                result_digest: Some(
                    AgentTaskContent::inline(serde_json::json!("digest"))
                        .expect("the content is inline-bounded")
                        .digest(),
                ),
                child_run: Some(AgentRunId::new(&long).expect("the run id is valid")),
                descendants_created: u64::MAX,
                recorded_at: now,
            });
            // The wind-down's own growth: every chased cell records the
            // settled outcome of its delegation-cancel, and a refusal carries
            // a bounded code besides the timestamp — post-commit growth the
            // door price must cover just like the result above.
            cell.record_cancel_outcome(crate::delegation::AgentDelegationCancelOutcome::Refused {
                code: "c".repeat(AGENT_RUN_DETAIL_MAX_LENGTH),
                settled_at: now,
            });
            run.loop_state.record_delegation(cell);
            run.loop_state.join_fan_in(
                crate::fan_in::AgentFanInPolicy::Quorum { n: 16 },
                crate::fan_in::AgentFanInMemberId::from(delegation),
                turn,
                now,
            );
        }
        let members: Vec<crate::fan_in::AgentFanInMemberId> = members
            .into_iter()
            .map(crate::fan_in::AgentFanInMemberId::from)
            .collect();
        run.loop_state.close_fan_in(
            AgentToolCallId::new("await-children").expect("the call id is valid"),
            Some(now),
            turn,
        );
        if let Some(group) = run.loop_state.fan_in_mut() {
            group.timed_out.extend(members.iter().cloned());
        }
        run.loop_state
            .resolve_fan_in(crate::fan_in::AgentFanInResolution {
                satisfied: false,
                satisfied_by: members,
                code: crate::fan_in::resolution_code::TIMED_OUT.to_string(),
                resolved_at: now,
            });
        let table = crate::fan_in::fan_in_result_table(
            run.loop_state.fan_in().expect("the group is retained"),
            run.loop_state.delegations(),
            run.loop_state.workflow_invocations(),
        );
        run.loop_state.record_tool_result(AgentToolResult {
            call_id: AgentToolCallId::new("await-children").expect("the call id is valid"),
            content: AgentTaskContent::inline(table).expect("the table is inline-bounded"),
            recorded_at: now,
            tool: None,
            effect_id: None,
        });

        let delegation_growth = run
            .materialized_size_bytes()
            .saturating_sub(before_delegations);
        assert!(
            delegation_growth <= door_price,
            "the full delegation lifecycle grows the record by {delegation_growth} bytes, which \
             exceeds the {door_price} bytes the interception door priced for it"
        );
    }

    /// The older working set ([`maximal_working_set`]) and a full decision
    /// outbox of maximal events fit the growth reserve together.
    ///
    /// A transition's decision events are sealed into the record after the
    /// transition has measured it, so a stored record can be larger than what
    /// was measured by the events sealed since. No step is refused for them
    /// ([`AgentRun::check_new_work`]); the reserve still holds room for an
    /// outbox at [`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`], and this measures
    /// that room beside the working set.
    ///
    /// The worst case is asserted directly, not only reached: the working
    /// set's measured growth, plus the outbox's whole byte bound, plus the
    /// largest container the outbox can serialize in (a full ring with both
    /// counters at their widest, measured from a serialized loop state), must
    /// fit the reserve. Maximal events settle a few owed events short of the
    /// byte bound, so the measured record alone would leave the reserve's
    /// margin unchecked. The fill then offers twice the ring's count of maximal
    /// events, as a sink that stays down would leave them, and the byte bound
    /// must have evicted past what the count alone would, or the test proves
    /// nothing about it.
    #[test]
    fn the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox() {
        use crate::loop_runtime::AGENT_RUN_DECISION_OUTBOX_CAPACITY;

        let (mut run, baseline, scope) = maximal_working_set();
        let working_set_growth = run.materialized_size_bytes().saturating_sub(baseline);
        let now = AgentTimestampMillis::new(1);
        let longest = crate::identity::AGENT_IDENTITY_MAX_LENGTH;

        // A maximal event sets every field it can, each at its longest: the
        // checkpoint and effect of the last slot the maximal fan-out could
        // derive, under the largest generation, with both deadlines set; the
        // longest kind, source, outcome, run status and safety-class labels; a
        // reason code at its bound; and a full fan-out of selected tools at the
        // longest tool id. The loop supplies the rest — the maximal scope,
        // task and goal, the context snapshot, and the telemetry — from the
        // working set.
        let effect_id = effect_id_for(&scope, u64::MAX, usize::MAX).expect("the effect id derives");
        let generation = AgentEffectGeneration::new(u32::MAX);
        let kind = AgentCheckpointKind::IndeterminateEffectReconciliation;
        let checkpoint = crate::observability::AgentDecisionCheckpoint {
            checkpoint_id: AgentCheckpoint::id_for_effect(&effect_id, generation, kind),
            kind,
            due_at: Some(AgentTimestampMillis::new(u64::MAX)),
            expires_at: Some(AgentTimestampMillis::new(u64::MAX)),
        };
        let effect = crate::query::AgentCheckpointBoundEffectView {
            effect_id,
            generation,
            target: format!("tool:{}", "t".repeat(longest)),
            safety_class: crate::definition::AgentEffectSafetyClass::NonIdempotent,
        };
        let tools: Vec<AgentToolId> = (0..crate::model::AGENT_MODEL_MAX_TOOL_CALLS)
            .map(|_| AgentToolId::new("t".repeat(longest)).expect("the tool id is valid"))
            .collect();
        // Every event needs its own identity, or the outbox would skip it as
        // a re-driven duplicate; the generation digits vary and keep their
        // length.
        let maximal_draft = |ordinal: u64| {
            AgentDecisionDraft::new(
                AgentDecisionKind::RequestReconciliation,
                AgentDecisionSource::AuthorizationService,
                format!(
                    "ck-escalate-reconcile-t{}-s{}-g{}",
                    u64::MAX,
                    usize::MAX,
                    u64::MAX - ordinal
                ),
            )
            .with_checkpoint(checkpoint.clone())
            .with_effect(effect.clone())
            .with_outcome(crate::observability::AgentDecisionOutcome::ConfirmedNotExecuted)
            .with_run_status(AgentRunStatus::WaitingForReconciliation)
            .with_safety_class(crate::definition::AgentEffectSafetyClass::NonIdempotent)
            .with_reason_code("r".repeat(crate::observability::AGENT_DECISION_REASON_MAX_LENGTH))
            .with_selected_tools(tools.clone())
        };

        // The sink is down: nothing is flushed, so every commit adds to the
        // outbox and the bound alone decides what it keeps.
        let offered = 2 * AGENT_RUN_DECISION_OUTBOX_CAPACITY;
        for ordinal in 0..offered {
            run.loop_state
                .queue_decision(&scope, maximal_draft(ordinal as u64), now);
            run.loop_state
                .commit_decisions(AgentDecisionEventVocabulary::Version2);
        }

        let outbox = run.loop_state.decision_outbox();
        let one_event = serde_json::to_vec(outbox.last().expect("a maximal event is owed"))
            .expect("the event encodes")
            .len();
        assert!(
            one_event <= AGENT_RUN_DECISION_OUTBOX_MAX_BYTES,
            "one maximal event is {one_event} bytes, more than the \
             {AGENT_RUN_DECISION_OUTBOX_MAX_BYTES} byte bound: every such event would be dropped"
        );
        let owed: usize = outbox
            .iter()
            .map(|event| serde_json::to_vec(event).expect("the event encodes").len())
            .sum();
        assert!(
            owed <= AGENT_RUN_DECISION_OUTBOX_MAX_BYTES,
            "the outbox owes {owed} bytes, more than its {AGENT_RUN_DECISION_OUTBOX_MAX_BYTES} \
             byte bound"
        );
        let count_drops = (offered - AGENT_RUN_DECISION_OUTBOX_CAPACITY) as u64;
        assert!(
            run.loop_state.decision_drops() > count_drops,
            "the count bound alone drops {count_drops}; the byte bound must have evicted \
             beyond that, or this proves nothing about it"
        );
        assert_eq!(
            outbox.len() as u64 + run.loop_state.decision_drops(),
            run.loop_state.decision_sequence(),
            "every sequence is either owed or counted as dropped"
        );
        assert_eq!(run.loop_state.decision_sequence(), offered as u64);

        let growth = run.materialized_size_bytes().saturating_sub(baseline);
        assert!(
            growth <= AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
            "the maximal working set and a full decision outbox grow the record by {growth} \
             bytes, which exceeds the {AGENT_RUN_STATE_GROWTH_RESERVE_BYTES} byte reserve"
        );

        // The worst case the bound admits, which the fill above stops short of.
        let container_max = run
            .loop_state
            .decision_outbox_container_max_bytes(outbox.last().expect("a maximal event is owed"));
        let worst_case = working_set_growth + AGENT_RUN_DECISION_OUTBOX_MAX_BYTES + container_max;
        assert!(
            worst_case <= AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
            "the maximal working set ({working_set_growth} bytes), a full outbox \
             ({AGENT_RUN_DECISION_OUTBOX_MAX_BYTES} bytes) and its largest container \
             ({container_max} bytes) need {worst_case} bytes, more than the \
             {AGENT_RUN_STATE_GROWTH_RESERVE_BYTES} byte reserve"
        );
    }

    /// The interception door leaves the owed decision outbox's bound free.
    ///
    /// The door prices delegations and workflow invocations against the
    /// materialized bound, and the seal adds the turn's decision events after
    /// the bounds check. A door that could spend the record up to the bound
    /// would leave a full outbox nowhere to land.
    #[test]
    fn the_coordination_door_holds_the_decision_outbox_bound_back() {
        let (run, _baseline, _scope) = maximal_working_set();
        let size = run.materialized_size_bytes();
        assert!(
            size + AGENT_RUN_DECISION_OUTBOX_MAX_BYTES < AGENT_RUN_MATERIALIZED_MAX_BYTES,
            "the fixture must sit below the door's ceiling, or the headroom saturates"
        );

        assert_eq!(
            run.coordination_door_headroom() + size + AGENT_RUN_DECISION_OUTBOX_MAX_BYTES,
            AGENT_RUN_MATERIALIZED_MAX_BYTES,
            "the door may spend everything below the bound except the outbox's room"
        );
    }

    /// The most bytes a full decision outbox adds to `run`'s record: its whole
    /// byte bound, and the largest container it can be stored in. The container
    /// is measured on an event the run queued itself.
    fn full_outbox_bytes(run: &mut AgentRun) -> usize {
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version2);
        let event = run
            .loop_state
            .decision_outbox()
            .last()
            .expect("the run queued a decision")
            .clone();
        AGENT_RUN_DECISION_OUTBOX_MAX_BYTES
            + run.loop_state.decision_outbox_container_max_bytes(&event)
    }

    /// The growth reserve covers an ordinary turn: the claim
    /// [`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`] makes (issue #266).
    ///
    /// Every identifier is a name and a UUID, and the run has a `traceparent`.
    /// The turn fills its 16 KiB with eight gated tool calls, seven of them
    /// with arguments at [`crate::model::AGENT_TOOL_ARGUMENTS_MAX_BYTES`] and
    /// the eighth with what that leaves. Each result is at
    /// [`crate::effect::AGENT_TOOL_RESULT_MAX_BYTES`], and the decision outbox
    /// counts as full. The run's own transitions commit the calls and their
    /// gates, take the approvals and record the results.
    ///
    /// The eight gates and the eight results are counted together, though a
    /// gate closes before its call is sent.
    #[test]
    fn the_growth_reserve_covers_an_ordinary_turn_with_gates_a_trace_and_a_full_outbox() {
        let (turn_growth, outbox) = ordinary_full_turn_growth(AgentTelemetryContext {
            trace_parent: Some(
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string(),
            ),
            ..AgentTelemetryContext::default()
        });
        let growth = turn_growth + outbox;
        assert!(
            growth <= AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
            "an ordinary full turn ({turn_growth} bytes) and a full decision outbox ({outbox} \
             bytes) grow the record by {growth} bytes, more than the \
             {AGENT_RUN_STATE_GROWTH_RESERVE_BYTES} byte reserve, which exists to cover them"
        );
    }

    /// The reserve's docs say what it does not cover: the same ordinary turn,
    /// with the run's trace context at its 4 KiB limit, which each of the
    /// eight calls copies, grows the record past it (issue #266). Measured on
    /// 2026-12-20, with a context of exactly 4,096 bytes, at 159,241 bytes
    /// against the reserve's 131,072.
    #[test]
    fn the_growth_reserve_does_not_cover_an_ordinary_turn_with_a_full_trace_context() {
        let context = FullRun::trace_of(crate::observability::AGENT_TELEMETRY_CONTEXT_MAX_BYTES);
        let (turn_growth, outbox) = ordinary_full_turn_growth(context);
        let growth = turn_growth + outbox;
        assert!(
            growth > AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
            "the turn ({turn_growth} bytes) and a full decision outbox ({outbox} bytes) grow \
             the record by {growth} bytes, which fits the {AGENT_RUN_STATE_GROWTH_RESERVE_BYTES} \
             byte reserve; its docs say it does not cover a full trace context"
        );
    }

    /// The growth of the ordinary full turn of the test above, with `context`
    /// as the run's trace context: what the turn adds, and what a full decision
    /// outbox adds.
    fn ordinary_full_turn_growth(context: AgentTelemetryContext) -> (usize, usize) {
        use crate::effect::AGENT_TOOL_RESULT_MAX_BYTES;
        use crate::model::{
            AGENT_MODEL_MAX_TOOL_CALLS, AGENT_MODEL_TURN_MAX_BYTES, AGENT_TOOL_ARGUMENTS_MAX_BYTES,
        };

        let now = AgentTimestampMillis::new(1_766_000_000_000);
        let id = |name: &str| format!("{name}-0af76519-16cd-43dd-8448-eb211c80319c");
        let schema = AgentSchemaPolicy::default();
        let policies = AgentEffectPolicies::new()
            .with_default_tool_spec(AgentEffectSpec::non_idempotent().with_checkpoint_required())
            .expect("the spec is valid");
        let mut state = small_run_state_named(id);
        let scope = state.scope.clone();
        let run = state.run_mut().expect("the run is held");
        run.loop_state.record_telemetry(context);
        let accepted = run.materialized_size_bytes();
        let size = |state: &AgentRunState| {
            state
                .run()
                .expect("the run is held")
                .materialized_size_bytes()
        };

        // The model's turn: exactly as large as a turn may be.
        let call = |ordinal: usize, argument_bytes: usize| {
            AgentToolCallRequest::new(
                AgentToolCallId::new(id(&format!("call-{ordinal}"))).expect("the call id is valid"),
                AgentToolId::new(id(&format!("tool-{ordinal}"))).expect("the tool id is valid"),
                serde_json::json!("a".repeat(argument_bytes - "\"\"".len())),
            )
            .expect("the arguments are bounded")
        };
        let turn = |last: usize| {
            let last_call = AGENT_MODEL_MAX_TOOL_CALLS - 1;
            (0..last_call)
                .map(|ordinal| call(ordinal, AGENT_TOOL_ARGUMENTS_MAX_BYTES))
                .chain([call(last_call, last)])
                .fold(
                    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION),
                    AgentModelTurn::with_tool_call,
                )
        };
        let turn = turn(2 + AGENT_MODEL_TURN_MAX_BYTES - turn(2).size_bytes());
        assert_eq!(turn.size_bytes(), AGENT_MODEL_TURN_MAX_BYTES);

        let outstanding = |state: &AgentRunState| -> Vec<AgentRunEffect> {
            let run = state.run().expect("the run is held");
            run.loop_state.outstanding_effects().cloned().collect()
        };
        let answer =
            |state: &mut AgentRunState, effect: &AgentRunEffect, outcome: AgentRunEffectOutcome| {
                state
                    .run_mut()
                    .expect("the run is held")
                    .loop_state
                    .effect_mut(&effect.effect_id)
                    .expect("the effect is held")
                    .mark_ready(now);
                record_effect_result(
                    state,
                    &effect.effect_id,
                    effect.generation,
                    1,
                    1,
                    outcome,
                    &schema,
                    &policies,
                    now,
                )
                .expect("the result records");
            };

        prepare_context(&mut state, &scope, &policies, false, now).expect("the model is called");
        let [model] = &outstanding(&state)[..] else {
            panic!("the run waits for its model call alone");
        };
        answer(
            &mut state,
            model,
            AgentRunEffectOutcome::Model {
                turn: Box::new(turn),
            },
        );
        evaluate_model_output(&mut state, &scope, &policies, None, None, now)
            .expect("the calls commit");
        let gates = state
            .run()
            .expect("the run is held")
            .loop_state
            .open_checkpoints()
            .to_vec();
        assert_eq!(gates.len(), AGENT_MODEL_MAX_TOOL_CALLS);
        let gated = size(&state);

        for (ordinal, gate) in gates.iter().enumerate() {
            resolve_checkpoint(
                &mut state,
                &gate.checkpoint_id,
                operator(),
                AgentCheckpointDecision::Approval(
                    crate::checkpoints::AgentApprovalDecision::Approve {
                        credential_binding: None,
                        expires_at: AgentTimestampMillis::new(now.as_millis() + 60_000),
                        allowed_use_count: 1,
                    },
                ),
                decision_key(&format!("approve-{ordinal}")),
                &schema,
                &policies,
                now,
            )
            .expect("the approval is taken");
        }
        let approved = size(&state);
        assert!(
            approved <= gated,
            "eight grants ({approved} bytes) take no more room than the gates they close \
             ({gated} bytes)"
        );

        let result = |bytes: usize| {
            AgentTaskContent::inline(serde_json::json!("r".repeat(bytes)))
                .expect("the result is inline-bounded")
        };
        let result = result(AGENT_TOOL_RESULT_MAX_BYTES - result(0).size_bytes());
        assert_eq!(result.size_bytes(), AGENT_TOOL_RESULT_MAX_BYTES);
        for effect in outstanding(&state) {
            let call_id = effect
                .request
                .tool_call()
                .expect("the turn holds tool calls alone")
                .call_id
                .clone();
            let content = result.clone();
            answer(
                &mut state,
                &effect,
                AgentRunEffectOutcome::Tool { call_id, content },
            );
        }
        let answered = size(&state);
        assert_eq!(
            state
                .run()
                .expect("the run is held")
                .loop_state
                .tool_results()
                .len(),
            AGENT_MODEL_MAX_TOOL_CALLS
        );

        let turn_growth = gated - accepted + answered - approved;
        let outbox = full_outbox_bytes(state.run_mut().expect("the run is held"));
        (turn_growth, outbox)
    }

    /// A principal with every string at its longest identifier. No door
    /// bounds a principal, so by the plan's ruling for issue #259 the
    /// growth-bound proofs count each one at
    /// [`crate::identity::AGENT_IDENTITY_MAX_LENGTH`].
    fn longest_principal() -> PrincipalRef {
        let longest = crate::identity::AGENT_IDENTITY_MAX_LENGTH;
        PrincipalRef {
            principal_type: "t".repeat(longest),
            principal_id: "p".repeat(longest),
            display_name: Some("d".repeat(longest)),
        }
    }

    /// The room a run's record leaves its unfinished writes (issue #259).
    const WRITES_ROOM_BYTES: usize =
        AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES;

    /// The first stamp of every growth walk: 20 digits, so no stamp a later
    /// step writes is wider than the record's first (issue #259, Amendment
    /// A1).
    const WALK_START_MILLIS: u64 = 10_000_000_000_000_000_000;

    /// The record's size as the room check measures it: a clone with every
    /// owed decision event flushed. Accepting a gated write queues an event,
    /// and the outbox has its own bound.
    fn room_size(run: &AgentRun) -> usize {
        let mut run = run.clone();
        let owed: Vec<AgentOperationId> = run
            .loop_state
            .decision_outbox()
            .iter()
            .map(|event| event.operation_id.clone())
            .collect();
        run.loop_state.clear_flushed_decisions(&owed);
        assert!(run.loop_state.decision_outbox().is_empty());
        run.materialized_size_bytes()
    }

    /// The longest scope segment, made of `\`, a write's identity admits.
    ///
    /// An idempotent write derives an external key from its effect id and
    /// generation, held to 512 bytes, so its run's tenant, agent and run ids
    /// are as long as lets that key derive at the widest generation. Any
    /// other write takes them at the identity limit.
    fn escaped_scope_segment(idempotent: bool) -> String {
        let longest = crate::identity::AGENT_IDENTITY_MAX_LENGTH;
        let derives = |length: usize| {
            let id = "\\".repeat(length);
            let scope = AgentRunScope::new(
                TenantId::new(&id),
                AgentId::new(&id).expect("the agent id is valid"),
                AgentRunId::new(&id).expect("the run id is valid"),
            )
            .expect("the scope is valid");
            crate::effect::external_idempotency_key_for(
                &scope,
                u64::MAX,
                usize::MAX,
                AgentEffectGeneration::new(u32::MAX),
            )
            .is_ok()
        };
        let length = if idempotent {
            (1..=longest)
                .rev()
                .find(|length| derives(*length))
                .expect("a short scope derives")
        } else {
            longest
        };
        "\\".repeat(length)
    }

    /// A trace state at its 512-byte bound, every value made of `\`.
    fn escaped_trace_state() -> String {
        let state = format!("a={},b={}", "\\".repeat(253), "\\".repeat(254));
        assert_eq!(state.len(), 512);
        state
    }

    /// A traced run's context, its trace state at its bound.
    fn escaped_trace() -> AgentTelemetryContext {
        AgentTelemetryContext {
            trace_parent: Some(
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string(),
            ),
            trace_state: Some(escaped_trace_state()),
            ..AgentTelemetryContext::default()
        }
    }

    /// An untraced run's context: no `traceparent`, and the most span links
    /// it keeps, each with a trace state at its bound. Each checkpoint the
    /// run opens copies it whole.
    fn untraced_links() -> AgentTelemetryContext {
        let mut attributes = rakka_agent_workflow::AgentAttributes::new();
        attributes.insert(
            crate::effect::ATTR_AGENT_TELEMETRY_LINK_KIND.to_string(),
            crate::observability::LINK_KIND_PARKED_WAIT.to_string(),
        );
        let link = AgentSpanLink {
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_string(),
            span_id: "00f067aa0ba902b7".to_string(),
            trace_state: Some(escaped_trace_state()),
            attributes,
        };
        AgentTelemetryContext {
            span_links: vec![link; crate::observability::AGENT_TELEMETRY_MAX_SPAN_LINKS],
            ..AgentTelemetryContext::default()
        }
    }

    /// The live run a growth walk starts from (issue #259, Amendment A1):
    /// holding nothing yet, its tenant, agent and run ids `segment`, its task
    /// and goal at the identity limit and made of `\`, so the known strings
    /// carry escaping too.
    ///
    /// Its turn and next slot are at their widest, so every identity derived
    /// from a write's coordinates is at its longest. It has no deadline and
    /// an active-time limit of `u64::MAX`, so no timer's time-limit check
    /// trips. Its session has assigned one entry, which a promotion selects.
    fn escaped_walk_state(segment: &str, telemetry: AgentTelemetryContext) -> AgentRunState {
        let now = AgentTimestampMillis::new(WALK_START_MILLIS);
        let long = "\\".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);
        let scope = AgentRunScope::new(
            TenantId::new(segment),
            AgentId::new(segment).expect("the agent id is valid"),
            AgentRunId::new(segment).expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let task = AgentTaskId::new(&long).expect("the task id is valid");
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The growth-walk fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let budget = AgentRunBudget::allocate(
            crate::budget::AgentBudgetGrant::from_ceilings(&definition.budgets),
            now,
        )
        .with_active_clock(u64::MAX, 0, now);
        let mut loop_state = AgentLoopState::started(
            task.clone(),
            Some(AgentGoalId::new(&long).expect("the goal id is valid")),
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            definition.version,
            budget,
        );
        loop_state.record_telemetry(telemetry);
        let run = AgentRun {
            binding: AgentRunBinding::new(scope.clone(), task),
            generation: AgentAssignmentGeneration::new(1),
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "input": "x" }))
                .expect("the input is inline-bounded"),
            status: AgentRunStatus::Running,
            loop_state,
            terminal_reason: None,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: now,
            terminal_at: None,
        };
        // No transition reaches these figures quickly, so the stored form is
        // set directly.
        let mut value = serde_json::to_value(&run).expect("the run encodes");
        assert!(
            value["loop_state"]["budget"]["deadline"].is_null(),
            "the run has no deadline"
        );
        value["loop_state"]["turn"] = serde_json::json!(u64::MAX);
        value["loop_state"]["next_slot"] = serde_json::json!(usize::MAX);
        value["loop_state"]["session_sequence"] = serde_json::json!(1);
        let run: AgentRun = serde_json::from_value(value).expect("the run decodes");
        let mut state = AgentRunState::unassigned(scope, now);
        state.run = Some(run);
        state
    }

    /// The deployment configuration every growth walk runs under: default
    /// specs, and an SLA that escalates a checkpoint 1 ms after it opens, to
    /// the longest escalation target, and expires a gate far past the walk.
    fn walk_policies() -> AgentEffectPolicies {
        AgentEffectPolicies::new().with_checkpoint_sla(crate::checkpoints::AgentCheckpointSla {
            due_after_ms: Some(1),
            expire_after_ms: Some(1_000_000_000_000_000_000),
            escalation_target: Some(
                "\"".repeat(crate::checkpoints::AGENT_CHECKPOINT_DETAIL_MAX_LENGTH),
            ),
        })
    }

    /// A claim append into a space at the identity limit, made of `\`.
    fn escaped_claim() -> crate::effect::AgentClaimAppendRequest {
        crate::effect::AgentClaimAppendRequest {
            space: crate::identity::KnowledgeSpaceId::new(
                "\\".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
            )
            .expect("the space id is valid"),
            subject: "finding".to_string(),
            predicate: "links".to_string(),
            object: crate::effect::AgentClaimObjectRequest::Node("evidence".to_string()),
            confidence_bps: 5_000,
            classification: crate::memory::MemoryClassification::Unclassified,
            evidence: Vec::new(),
            requested_by: longest_principal(),
        }
    }

    /// A promotion of the one session entry the walk's run has assigned.
    fn walk_promotion() -> AgentMemoryPromotionRequest {
        AgentMemoryPromotionRequest {
            from_sequence: MemorySequence::new(1),
            to_sequence: MemorySequence::new(1),
            kind: crate::memory::AgentPrivateMemoryKind::Application,
            target: None,
            confidence_bps: 9_000,
            requested_by: longest_principal(),
            roles: None,
        }
    }

    /// An evaluation of the walk's goal, its evaluator at the identity limit
    /// and made of `\`.
    fn escaped_evaluation(
        method: crate::evaluation::AgentGoalEvaluationMethod,
    ) -> crate::evaluation::AgentGoalEvaluationRequest {
        let long = "\\".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);
        crate::evaluation::AgentGoalEvaluationRequest {
            goal: AgentGoalId::new(&long).expect("the goal id is valid"),
            evaluator: crate::definition::AgentPolicyRef::new(&long)
                .expect("the evaluator ref is valid"),
            criteria_revision: AgentRevisionNumber::INITIAL,
            method,
            evidence: Vec::new(),
            requested_by: longest_principal(),
        }
    }

    /// A deterministic-assertion method, its assertion at the identity limit.
    fn escaped_assertion() -> crate::evaluation::AgentGoalEvaluationMethod {
        crate::evaluation::AgentGoalEvaluationMethod::DeterministicAssertion {
            assertion: crate::definition::AgentPolicyRef::new(
                "\\".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
            )
            .expect("the policy ref is valid"),
        }
    }

    /// The widest failure reason a result carries: a definitive code at its
    /// bound and a stage at the identity limit, both made of `"`.
    fn walk_failure_reason() -> crate::failure::AgentFailureReason {
        crate::failure::AgentFailureReason::definitive(
            "\"".repeat(crate::failure::AGENT_FAILURE_REASON_CODE_MAX_LENGTH),
        )
        .with_stage(
            crate::definition::AgentGuardrailStageId::new(
                "\"".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
            )
            .expect("the stage id is valid"),
        )
    }

    /// The widest `Indeterminate` result: a code at the stored bound, the
    /// widest reason, and evidence at its widest.
    fn widest_indeterminate() -> AgentRunEffectOutcome {
        AgentRunEffectOutcome::indeterminate(
            "\"".repeat(AGENT_RUN_DETAIL_MAX_LENGTH),
            "the outcome is unknown",
        )
        .with_reason(Some(walk_failure_reason()))
        .with_evidence(Some(crate::effect::AgentUnknownOutcomeEvidence::new(
            Some(AgentTimestampMillis::new(u64::MAX)),
            true,
        )))
    }

    /// An artifact reference whose serialized form is exactly `bytes`.
    fn artifact_of(bytes: usize) -> ArtifactRef {
        let mut artifact = ArtifactRef {
            artifact_id: "artifact".to_string(),
            kind: rakka_agent_workflow::ArtifactKind::File,
            uri: String::new(),
            checksum: None,
            content_type: None,
            byte_len: None,
            retention_class: None,
            encryption: None,
            redaction: rakka_agent_workflow::RedactionStatus::Unredacted,
            created_at: AgentTimestampMillis::new(u64::MAX),
            metadata: rakka_agent_workflow::AgentAttributes::default(),
        };
        let base = serde_json::to_vec(&artifact)
            .expect("the artifact encodes")
            .len();
        artifact.uri = "u".repeat(bytes - base);
        assert_eq!(
            serde_json::to_vec(&artifact)
                .expect("the artifact encodes")
                .len(),
            bytes
        );
        artifact
    }

    /// An evidence list whose serialized form is exactly `bytes`: items with
    /// artifacts at their bound, the overshoot taken back off the first.
    fn evidence_list_of(bytes: usize) -> Vec<crate::evaluation::AgentGoalEvidenceRef> {
        use crate::evaluation::AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES as ARTIFACT;
        let size = |evidence: &[crate::evaluation::AgentGoalEvidenceRef]| {
            serde_json::to_vec(evidence)
                .expect("the evidence encodes")
                .len()
        };
        let mut evidence: Vec<_> = (0..bytes.div_ceil(ARTIFACT))
            .map(|_| crate::evaluation::AgentGoalEvidenceRef {
                class: "report".to_string(),
                artifact: Some(artifact_of(ARTIFACT)),
                digest: None,
            })
            .collect();
        let mut over = size(&evidence) - bytes;
        for item in &mut evidence {
            let take = over.min(ARTIFACT / 2);
            item.artifact = Some(artifact_of(ARTIFACT - take));
            over -= take;
        }
        assert_eq!(over, 0, "the overshoot was taken back");
        assert_eq!(size(&evidence), bytes);
        evidence
    }

    /// The result an evaluation's executor returns at its widest: the
    /// record at exactly its byte budget (Amendment A2), naming the effect's
    /// current generation, `evaluated_by` at the principal limit.
    fn record_at_the_budget(
        scope: &AgentRunScope,
        effect: &AgentRunEffect,
    ) -> crate::evaluation::AgentGoalEvaluationRecord {
        use crate::evaluation::{
            AgentGoalEvaluationOutcome, AgentGoalEvaluationRecord,
            AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES,
        };
        let AgentRunEffectRequest::Evaluation { evaluation } = &effect.request else {
            panic!("the effect is a goal evaluation");
        };
        let build = |evidence| {
            AgentGoalEvaluationRecord::new(
                crate::evaluation::goal_evaluation_record_id(
                    scope,
                    effect.turn,
                    effect.slot,
                    effect.generation,
                )
                .expect("the record id derives"),
                evaluation.goal.clone(),
                evaluation.evaluator.clone(),
                evaluation.method.kind(),
                AgentRevisionNumber::new(u64::MAX),
                AgentGoalEvaluationOutcome::NotSatisfied,
                "\u{1}".repeat(crate::goal::AGENT_GOAL_REASON_MAX_LENGTH),
                evidence,
                Some(control_principal()),
                effect.effect_id.clone(),
                effect.generation,
                AgentTimestampMillis::new(u64::MAX),
            )
        };
        let empty = serde_json::to_vec(&build(Vec::new()).expect("an empty record builds"))
            .expect("the record encodes")
            .len();
        let record = build(evidence_list_of(
            AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES - empty + "[]".len(),
        ))
        .expect("a record at the budget builds");
        assert_eq!(
            serde_json::to_vec(&record)
                .expect("the record encodes")
                .len(),
            AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES
        );
        record
    }

    /// The widest receipt a promotion lands: the most memories, each id at
    /// the identity limit and made of `\`, that keep the receipt list within
    /// its byte budget.
    fn widest_receipt(effect_id: &AgentEffectId) -> Vec<crate::memory::AgentPromotedMemoryRef> {
        use crate::loop_runtime::{
            AgentMemoryPromotionRecord, AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
        };
        let longest = crate::identity::AGENT_IDENTITY_MAX_LENGTH;
        let mut promoted = Vec::new();
        while promoted.len() < AGENT_MEMORY_PROMOTION_MAX_ENTRIES {
            let index = promoted.len();
            let mut next = promoted.clone();
            next.push(crate::memory::AgentPromotedMemoryRef {
                memory_id: crate::memory::AgentPrivateMemoryId::new(format!(
                    "{index:03}{}",
                    "\\".repeat(longest - 3)
                ))
                .expect("the memory id is valid"),
                revision: AgentRevisionNumber::new(u64::MAX),
                source_entry: crate::memory::MemoryEntryId::new(format!(
                    "{index:03}{}",
                    "\\".repeat(longest - 3)
                ))
                .expect("the entry id is valid"),
            });
            let list = [AgentMemoryPromotionRecord {
                effect_id: effect_id.clone(),
                promoted: next.clone(),
                recorded_at: AgentTimestampMillis::new(u64::MAX),
            }];
            if serde_json::to_vec(&list)
                .expect("the receipt encodes")
                .len()
                > AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES
            {
                break;
            }
            promoted = next;
        }
        assert!(!promoted.is_empty(), "one memory fits the receipt budget");
        promoted
    }

    /// A principal at the identity limit with every string a control
    /// character: the widest a resolver or `evaluated_by` is counted at.
    fn control_principal() -> PrincipalRef {
        let control = "\u{1}".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);
        PrincipalRef {
            principal_type: control.clone(),
            principal_id: control.clone(),
            display_name: Some(control),
        }
    }

    /// A checkpoint decision key of exactly `bytes`, made of `\`.
    fn escaped_decision_key(bytes: usize) -> AgentOperationId {
        escaped_decision_key_from("\\", bytes)
    }

    /// [`escaped_decision_key`] with `first` as its first segment, so a test
    /// can hold several that differ.
    fn escaped_decision_key_from(first: &str, bytes: usize) -> AgentOperationId {
        let base = AgentOperationId::new(AgentOperationKind::CheckpointResolution, [first])
            .expect("the base derives")
            .as_str()
            .len();
        let mut segments = vec![first.to_string()];
        let mut remaining = bytes - base;
        while remaining > 0 {
            let take = if remaining > 201 { 100 } else { remaining - 1 };
            segments.push("\\".repeat(take));
            remaining -= take + 1;
        }
        let key = AgentOperationId::new(AgentOperationKind::CheckpointResolution, segments)
            .expect("the key derives");
        assert_eq!(key.as_str().len(), bytes);
        key
    }

    /// One write's widest future, walked through the run's own transitions
    /// (issue #259, Amendment A1).
    ///
    /// The record is measured after every step, as the room check measures
    /// it, and must never grow past `start` by more than `bound`, the
    /// pending growth read at `start`.
    struct GrowthWalk {
        shape: &'static str,
        state: AgentRunState,
        policies: AgentEffectPolicies,
        schema: AgentSchemaPolicy,
        effect_id: AgentEffectId,
        clock: u64,
        keys: usize,
        start: usize,
        bound: usize,
        maximum: usize,
        widest_step: String,
        readings: Vec<(usize, usize)>,
        /// The write's pieces as `growth_of` counted them at the last bound
        /// read.
        pieces: WriteGrowth,
    }

    impl GrowthWalk {
        /// Takes over a run whose command just accepted one write of `kind`,
        /// moves the write to generation `u32::MAX - 16` (the counter
        /// saturates), and reads `start` and the bound.
        ///
        /// Everything that names the generation agrees after the move, so
        /// the walk sends only what the run's send step would. The effect's
        /// keys are derived again there, by the run's own
        /// `begin_next_generation`, with its acceptance telemetry and stamp
        /// kept. A gated write's gate is opened again for that generation by
        /// the run's own builder, which repoints the pending-checkpoint
        /// pointer; the test asserts nothing else about it changed. The one
        /// thing left naming the first generation is the decision event the
        /// command queued: an owed event in the outbox, which the walk never
        /// measures.
        fn accepted(
            shape: &'static str,
            mut state: AgentRunState,
            policies: AgentEffectPolicies,
            kind: AgentRunEffectKind,
        ) -> Self {
            let run = state.run_mut().expect("the run is held");
            let effect_id = run
                .loop_state
                .effects()
                .iter()
                .find(|effect| effect.kind() == kind)
                .expect("the command recorded the write")
                .effect_id
                .clone();
            let scope = run.binding.scope().clone();
            let effect = run
                .loop_state
                .effect_mut(&effect_id)
                .expect("the write is held");
            assert_eq!(effect.status, AgentRunEffectStatus::Pending);
            let (telemetry, created_at) = (effect.telemetry.clone(), effect.created_at);
            effect.generation = AgentEffectGeneration::new(u32::MAX - 17);
            effect
                .begin_next_generation(&scope, created_at)
                .expect("the keys derive at the walk's generation");
            effect.telemetry = telemetry;
            assert_eq!(effect.generation, AgentEffectGeneration::new(u32::MAX - 16));
            let effect = effect.clone();
            if let Some(kind) = effect.gate_kind() {
                let held = run
                    .loop_state
                    .open_checkpoints()
                    .iter()
                    .find(|checkpoint| {
                        checkpoint.bound_effect.effect_id == effect_id && checkpoint.kind == kind
                    })
                    .expect("the command opened the gate")
                    .clone();
                let gate = effect_checkpoint(
                    run,
                    &scope,
                    policies.checkpoint_sla(),
                    &effect,
                    kind,
                    held.created_at,
                )
                .expect("the gate builds");
                // The id names the generation, and the gate's span identity
                // is derived from its id; nothing else moves.
                let mut expected = held.clone();
                expected.checkpoint_id = gate.checkpoint_id.clone();
                expected.bound_effect.generation = effect.generation;
                expected.telemetry = gate.telemetry.clone();
                assert!(
                    gate == expected,
                    "{shape}: only the gate's generation moves"
                );
                assert_eq!(
                    serialized_size(&gate.telemetry),
                    serialized_size(&held.telemetry)
                );
                run.loop_state.drop_checkpoint(&held.checkpoint_id);
                assert!(run
                    .loop_state
                    .record_checkpoint(gate.clone())
                    .expect("the gate records"));
                assert_eq!(
                    run.loop_state.pending_checkpoint(),
                    Some(&gate.checkpoint_id)
                );
            }
            let mut walk = Self {
                shape,
                state,
                policies,
                schema: AgentSchemaPolicy::default(),
                effect_id,
                clock: WALK_START_MILLIS,
                keys: 0,
                start: 0,
                bound: 0,
                maximum: 0,
                widest_step: "accepted".to_string(),
                readings: Vec::new(),
                pieces: WriteGrowth::default(),
            };
            walk.read_bound("accepted");
            walk
        }

        fn run(&self) -> &AgentRun {
            self.state.run().expect("the run is held")
        }

        fn effect(&self) -> &AgentRunEffect {
            self.run()
                .loop_state
                .effects()
                .iter()
                .find(|effect| effect.effect_id == self.effect_id)
                .expect("the write is held")
        }

        fn now(&mut self) -> AgentTimestampMillis {
            self.clock += 10;
            AgentTimestampMillis::new(self.clock)
        }

        fn key(&mut self) -> AgentOperationId {
            self.keys += 1;
            AgentOperationId::new(
                AgentOperationKind::CheckpointResolution,
                [format!("walk-{}", self.keys)],
            )
            .expect("the decision key derives")
        }

        /// Reads `start` and the bound, and asserts the two fit the room.
        fn read_bound(&mut self, step: &str) {
            self.start = room_size(self.run());
            self.bound = self.run().pending_growth();
            self.maximum = self.start;
            self.readings.push((self.start, self.bound));
            // `growth_of` is the sum of these pieces, each its widest form
            // less what is held, so the per-piece check after every step
            // proves every term of the bound.
            self.pieces = self
                .run()
                .write_growth(self.effect())
                .expect("the pieces build");
            assert_eq!(
                self.run().growth_of(self.effect()),
                self.pieces
                    .pieces()
                    .iter()
                    .map(|(_, piece)| piece.widest.saturating_sub(piece.now))
                    .sum::<usize>(),
                "{}: at {step}, the write's growth is the sum of its pieces",
                self.shape
            );
            // A piece counted as held larger than it is would hide its growth
            // as surely as a piece left out: each is what the record holds.
            for ((piece, counted), held) in
                self.pieces.pieces().into_iter().zip(self.held_pieces(step))
            {
                assert_eq!(
                    counted.now, held,
                    "{}: at {step}, the write's {piece} counted as held is what the record holds",
                    self.shape
                );
            }
            assert!(
                self.start + self.bound <= WRITES_ROOM_BYTES,
                "{}: at {step}, the record ({} bytes) and its pending growth ({} bytes) need {} \
                 bytes, more than the {WRITES_ROOM_BYTES} byte room",
                self.shape,
                self.start,
                self.bound,
                self.start + self.bound,
            );
        }

        fn measure(&mut self, step: &str) {
            let size = room_size(self.run());
            assert!(
                size.saturating_sub(self.start) <= self.bound,
                "{}: after {step} the record grew {} bytes past its start ({} bytes), more \
                 than its pending growth ({} bytes)",
                self.shape,
                size - self.start,
                self.start,
                self.bound,
            );
            if size > self.maximum {
                self.maximum = size;
                self.widest_step = step.to_string();
            }
            self.check_pieces(step);
        }

        /// Asserts each piece of the write the record holds serializes to no
        /// more than the widest form `growth_of` counted for it at the last
        /// bound read, so a piece the bound leaves out fails the walk even
        /// where other pieces' slack would cover the record's growth.
        fn check_pieces(&self, step: &str) {
            for ((piece, counted), held) in
                self.pieces.pieces().into_iter().zip(self.held_pieces(step))
            {
                assert!(
                    held <= counted.widest,
                    "{}: after {step}, the write's {piece} holds {held} bytes, more than the \
                     {} bytes of the widest form its growth counted",
                    self.shape,
                    counted.widest,
                );
            }
        }

        /// The serialized size of each piece of the write the record holds,
        /// 0 for one it does not, in the order of `WriteGrowth::pieces`:
        /// worked out here apart from `growth_of`, so the walk can check what
        /// it counted as held as well as its widest forms.
        fn held_pieces(&self, step: &str) -> [usize; 6] {
            let run = self.run();
            let bound_here =
                |checkpoint: &&AgentCheckpoint| checkpoint.bound_effect.effect_id == self.effect_id;
            let checkpoint = |gate: bool| {
                let mut held = run
                    .loop_state
                    .open_checkpoints()
                    .iter()
                    .filter(bound_here)
                    .filter(|checkpoint| {
                        (checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation)
                            != gate
                    });
                let first = held.next();
                assert!(
                    held.next().is_none(),
                    "{}: after {step}, the write holds one checkpoint of each kind",
                    self.shape
                );
                first.map_or(0, serialized_size)
            };
            let mut grants = run
                .loop_state
                .checkpoint_grants()
                .iter()
                .filter(|grant| grant.effect_id == self.effect_id);
            let grant = grants.next().map_or(0, serialized_size);
            assert!(
                grants.next().is_none(),
                "{}: after {step}, the write holds one grant",
                self.shape
            );
            let pointer = run
                .loop_state
                .pending_checkpoint()
                .filter(|pointed| {
                    run.loop_state
                        .open_checkpoints()
                        .iter()
                        .filter(bound_here)
                        .any(|checkpoint| &checkpoint.checkpoint_id == *pointed)
                })
                .map_or(0, serialized_size);
            [
                serialized_size(self.effect()),
                checkpoint(false),
                checkpoint(true),
                grant,
                pointer,
                run.loop_state.goal_evaluation().map_or(0, serialized_size),
            ]
        }

        fn checkpoint(&self, kind: AgentCheckpointKind) -> Option<&AgentCheckpoint> {
            let effect = self.effect();
            let id = AgentCheckpoint::id_for_effect(&effect.effect_id, effect.generation, kind);
            self.run()
                .loop_state
                .open_checkpoints()
                .iter()
                .find(|checkpoint| checkpoint.checkpoint_id == id)
        }

        fn fire_timers(&mut self, step: &str) {
            let now = self.now();
            fire_checkpoint_timers(&mut self.state, now).expect("the timers fire");
            self.measure(step);
        }

        /// Escalates the write's open gate by its SLA, then approves it with
        /// the widest grant.
        fn pass_gate(&mut self, step: &str) {
            let kind = self.effect().gate_kind().expect("the write is gated");
            let gate = self
                .run()
                .loop_state
                .open_checkpoints()
                .iter()
                .find(|checkpoint| {
                    checkpoint.bound_effect.effect_id == self.effect_id && checkpoint.kind == kind
                })
                .expect("the gate is open")
                .checkpoint_id
                .clone();
            self.fire_timers(&format!("{step}: the gate's SLA timer"));
            let status = |walk: &Self| {
                walk.run()
                    .loop_state
                    .open_checkpoints()
                    .iter()
                    .find(|checkpoint| checkpoint.checkpoint_id == gate)
                    .map(|checkpoint| checkpoint.status)
            };
            assert_eq!(
                status(self),
                Some(AgentCheckpointStatus::Escalated),
                "{}: {step}: the SLA timer escalates the gate",
                self.shape
            );
            let (now, key) = (self.now(), self.key());
            resolve_checkpoint(
                &mut self.state,
                &gate,
                control_principal(),
                AgentCheckpointDecision::Approval(
                    crate::checkpoints::AgentApprovalDecision::Approve {
                        credential_binding: Some(
                            AgentCredentialBindingRef::new(
                                "\"".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
                            )
                            .expect("the binding ref is valid"),
                        ),
                        expires_at: AgentTimestampMillis::new(u64::MAX),
                        allowed_use_count: u32::MAX,
                    },
                ),
                key,
                &self.schema,
                &self.policies,
                now,
            )
            .expect("the gate is approved");
            assert_eq!(
                status(self),
                None,
                "{}: {step}: approval drops the gate",
                self.shape
            );
            assert!(
                self.run()
                    .loop_state
                    .checkpoint_grants()
                    .iter()
                    .any(|grant| grant.effect_id == self.effect_id),
                "{}: {step}: approval records the grant",
                self.shape
            );
            self.measure(&format!("{step}: the gate's approval"));
        }

        /// Sends the current generation, then answers it `outcome`.
        fn send(&mut self, outcome: AgentRunEffectOutcome, step: &str) {
            let now = self.now();
            assert!(
                self.run()
                    .loop_state
                    .send_plan(false, now)
                    .ready
                    .contains(&self.effect_id),
                "{}: {step}: the run's send step would send this generation",
                self.shape
            );
            self.state
                .run_mut()
                .expect("the run is held")
                .loop_state
                .effect_mut(&self.effect_id)
                .expect("the write is held")
                .mark_ready(now);
            self.measure(&format!("{step}: sent"));
            let generation = self.effect().generation;
            let now = self.now();
            record_effect_result(
                &mut self.state,
                &self.effect_id,
                generation,
                u32::MAX,
                u64::MAX,
                outcome,
                &self.schema,
                &self.policies,
                now,
            )
            .expect("the result records");
            self.measure(&format!("{step}: answered"));
        }

        /// Steps 2 and 3: the widest `Indeterminate` result parks the write
        /// behind its reconciliation checkpoint, which the SLA timer then
        /// escalates. With `escalation`, a person escalates it first, and the
        /// walk reads its bound again (Amendment A7).
        fn park(&mut self, step: &str, escalation: Option<AgentOperationId>) {
            self.send(widest_indeterminate(), &format!("{step}: step 2"));
            let reconcile = AgentCheckpointKind::IndeterminateEffectReconciliation;
            assert_eq!(self.effect().status, AgentRunEffectStatus::Indeterminate);
            assert_eq!(
                self.checkpoint(reconcile)
                    .map(|checkpoint| checkpoint.status),
                Some(AgentCheckpointStatus::Open),
                "{}: {step}: the park opens the reconciliation checkpoint",
                self.shape
            );
            if let Some(key) = escalation {
                // A7 checks room after applying an escalation, so the bound
                // read before it never promised to cover it: it is read
                // again, and the step measured against it.
                self.resolve_reconciliation(
                    crate::checkpoints::AgentReconciliationDecision::Escalate,
                    key.clone(),
                );
                let checkpoint = self
                    .checkpoint(reconcile)
                    .expect("the reconciliation checkpoint is held");
                assert_eq!(
                    checkpoint.status,
                    AgentCheckpointStatus::Escalated,
                    "{}: {step}: the person's escalation applies",
                    self.shape
                );
                assert!(
                    checkpoint.decision.as_ref().is_some_and(|recorded| {
                        recorded.decision_key == key
                            && matches!(
                                recorded.decision,
                                AgentCheckpointDecision::Reconciliation(
                                    crate::checkpoints::AgentReconciliationDecision::Escalate
                                )
                            )
                    }),
                    "{}: {step}: the escalation's key and decision are recorded",
                    self.shape
                );
                self.read_bound("a person's escalation");
                self.measure(&format!("{step}: a person's escalation"));
            }
            self.fire_timers(&format!("{step}: step 3"));
            assert_eq!(
                self.checkpoint(reconcile)
                    .map(|checkpoint| checkpoint.status),
                Some(AgentCheckpointStatus::Escalated),
                "{}: {step}: the reconciliation checkpoint is escalated",
                self.shape
            );
        }

        /// Applies `decision` to the write's reconciliation checkpoint, and
        /// measures the record.
        fn decide(
            &mut self,
            decision: crate::checkpoints::AgentReconciliationDecision,
            key: AgentOperationId,
            step: &str,
        ) {
            self.resolve_reconciliation(decision, key);
            self.measure(step);
        }

        /// Applies `decision` to the write's reconciliation checkpoint.
        fn resolve_reconciliation(
            &mut self,
            decision: crate::checkpoints::AgentReconciliationDecision,
            key: AgentOperationId,
        ) {
            let checkpoint = self
                .checkpoint(AgentCheckpointKind::IndeterminateEffectReconciliation)
                .expect("the reconciliation checkpoint is open")
                .checkpoint_id
                .clone();
            let now = self.now();
            resolve_checkpoint(
                &mut self.state,
                &checkpoint,
                control_principal(),
                AgentCheckpointDecision::Reconciliation(decision),
                key,
                &self.schema,
                &self.policies,
                now,
            )
            .expect("the decision is applied");
        }

        /// A1's walk from step 1 on: a gated write's gate escalated and
        /// approved; then, `AGENT_TELEMETRY_MAX_SPAN_LINKS` times, the write
        /// parked, escalated and re-sent; then parked once more and confirmed
        /// executed with the result `finish` builds. With `escalate`, the
        /// first park takes a person's escalation under a key at its cap.
        fn walk(
            mut self,
            escalate: bool,
            finish: impl FnOnce(&Self) -> AgentRunEffectOutcome,
        ) -> Self {
            let gated = self.effect().gate_kind().is_some();
            if gated {
                self.pass_gate("step 1");
            }
            let links = crate::observability::AGENT_TELEMETRY_MAX_SPAN_LINKS;
            for round in 0..=links {
                let step = format!("round {round}");
                let escalation = (escalate && round == 0)
                    .then(|| escaped_decision_key(AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES));
                self.park(&step, escalation);
                if round == links {
                    break;
                }
                let generation = self.effect().generation;
                let key = self.key();
                self.decide(
                    crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted,
                    key,
                    &format!("{step}: step 4"),
                );
                assert_eq!(self.effect().status, AgentRunEffectStatus::Pending);
                assert_eq!(
                    self.effect().generation,
                    generation.next(),
                    "{}: {step}: the re-send is the next generation",
                    self.shape
                );
                if gated {
                    self.pass_gate(&format!("{step}: step 4"));
                }
            }
            let outcome = finish(&self);
            let key = self.key();
            self.decide(
                crate::checkpoints::AgentReconciliationDecision::ConfirmedCompleted {
                    resolution: Box::new(AgentEffectResolution::ConfirmedExecuted {
                        outcome: Box::new(outcome),
                    }),
                },
                key,
                "step 6",
            );
            assert!(
                !self.effect().blocks_settlement(),
                "{}: the write finished",
                self.shape
            );
            self
        }

        /// Asserts step 6 left the evaluation's cell holding a record at its
        /// byte budget.
        fn holding_a_record_at_the_budget(self) -> Self {
            let cell = self
                .run()
                .loop_state
                .goal_evaluation()
                .expect("the cell is held");
            assert_eq!(
                serialized_size(&cell.record),
                crate::evaluation::AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES,
                "{}: the cell holds a record at its byte budget",
                self.shape
            );
            assert_eq!(cell.record.effect_id, self.effect_id);
            self
        }

        /// Step 7: the decision door refuses the evaluation's report under
        /// the widest code.
        fn settle_report(mut self) -> Self {
            let now = self.now();
            let envelope = owed_goal_evaluation_exchange(&self.state, now)
                .expect("the report derives")
                .pop()
                .expect("the report is owed");
            let refusal = AgentExchangeResult::rejected(
                "\"".repeat(AGENT_RUN_DETAIL_MAX_LENGTH),
                "refused",
                AgentExchangePayload::empty("refusal"),
            );
            settle_goal_evaluation_exchange(&mut self.state, &envelope, &refusal, now);
            let cell = self
                .run()
                .loop_state
                .goal_evaluation()
                .expect("the cell is held");
            assert!(cell.reported, "{}: the report settled", self.shape);
            assert_eq!(
                serde_json::to_vec(&cell.refusal)
                    .expect("the refusal encodes")
                    .len(),
                AGENT_RUN_DETAIL_MAX_LENGTH + 2,
                "{}: the refusal is at its widest",
                self.shape
            );
            self.measure("step 7");
            self
        }
    }

    /// Accepts the claim append `append` on `state` and walks it.
    fn walk_claim(
        shape: &'static str,
        mut state: AgentRunState,
        policies: AgentEffectPolicies,
        escalate: bool,
    ) -> GrowthWalk {
        append_claim(
            &mut state,
            escaped_claim(),
            &policies,
            AgentTimestampMillis::new(WALK_START_MILLIS),
        )
        .expect("the command records the append");
        GrowthWalk::accepted(shape, state, policies, AgentRunEffectKind::ClaimAppendCall).walk(
            escalate,
            |_| {
                AgentRunEffectOutcome::exhausted(
                    "\"".repeat(AGENT_RUN_DETAIL_MAX_LENGTH),
                    "the attempts are spent",
                )
                .with_reason(Some(walk_failure_reason()))
            },
        )
    }

    /// Accepts the evaluation `evaluation` on `state`, walks it, and settles
    /// its report.
    fn walk_evaluation(
        shape: &'static str,
        mut state: AgentRunState,
        evaluation: crate::evaluation::AgentGoalEvaluationRequest,
    ) -> GrowthWalk {
        let policies = walk_policies();
        evaluate_goal(
            &mut state,
            evaluation,
            &policies,
            AgentTimestampMillis::new(WALK_START_MILLIS),
        )
        .expect("the command records the evaluation");
        GrowthWalk::accepted(
            shape,
            state,
            policies,
            AgentRunEffectKind::GoalEvaluationCall,
        )
        .walk(false, |walk| AgentRunEffectOutcome::Evaluation {
            record: Box::new(record_at_the_budget(&walk.state.scope, walk.effect())),
        })
        .holding_a_record_at_the_budget()
        .settle_report()
    }

    /// A held write's pending growth covers all it can still add to its
    /// run's record (issue #259, Amendment A1).
    ///
    /// Each shape walks a write's widest future through the run's own
    /// transitions: accepted, parked and escalated, re-sent until its trace
    /// carries the most superseded-generation links it keeps, parked once
    /// more and confirmed executed with its widest result, and for an
    /// evaluation, its report refused. Every string a step brings is at its
    /// widest filler, and every principal at the identity limit. The record
    /// is measured after every step and never grows past where the bound was
    /// read by more than the bound. Read at acceptance, the bound and the
    /// record fit the room.
    #[test]
    fn a_writes_growth_bound_covers_its_widest_future() {
        let idempotent = escaped_scope_segment(true);
        let longest = escaped_scope_segment(false);
        let gated_claim = AgentEffectSpec::non_idempotent()
            .with_authorization_required()
            .with_checkpoint_required()
            .with_credential_binding(
                AgentCredentialBindingRef::new(
                    "\"".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
                )
                .expect("the binding ref is valid"),
            );

        let walks = vec![
            walk_claim(
                "a default-spec claim append",
                escaped_walk_state(&idempotent, escaped_trace()),
                walk_policies(),
                false,
            ),
            {
                let policies = walk_policies();
                let mut state = escaped_walk_state(&idempotent, escaped_trace());
                promote_memory(
                    &mut state,
                    walk_promotion(),
                    true,
                    &policies,
                    AgentTimestampMillis::new(WALK_START_MILLIS),
                )
                .expect("the command records the promotion");
                let walk = GrowthWalk::accepted(
                    "a default-spec memory promotion",
                    state,
                    policies,
                    AgentRunEffectKind::MemoryPromotionCall,
                )
                .walk(false, |walk| AgentRunEffectOutcome::MemoryPromotion {
                    promoted: widest_receipt(&walk.effect_id),
                });
                assert!(
                    walk.run()
                        .loop_state
                        .memory_promotions()
                        .iter()
                        .any(|receipt| receipt.effect_id == walk.effect_id
                            && receipt.promoted == widest_receipt(&walk.effect_id)),
                    "{}: the widest receipt lands in the receipt list",
                    walk.shape
                );
                walk
            },
            walk_claim(
                "a gated claim append",
                escaped_walk_state(&longest, escaped_trace()),
                walk_policies()
                    .with_claim_append_spec(gated_claim)
                    .expect("the gated spec is valid"),
                false,
            ),
            walk_evaluation(
                "a default-spec goal evaluation",
                escaped_walk_state(&longest, escaped_trace()),
                escaped_evaluation(escaped_assertion()),
            ),
            walk_evaluation(
                "a human-review goal evaluation",
                escaped_walk_state(&longest, escaped_trace()),
                escaped_evaluation(crate::evaluation::AgentGoalEvaluationMethod::HumanReview),
            ),
            walk_claim(
                "a claim append on an untraced run",
                escaped_walk_state(&idempotent, untraced_links()),
                walk_policies(),
                false,
            ),
            walk_claim(
                "a claim append that takes a person's escalation",
                escaped_walk_state(&idempotent, escaped_trace()),
                walk_policies(),
                true,
            ),
        ];

        for walk in &walks {
            if walk.run().loop_state.telemetry().trace_parent.is_some() {
                // The escaped `tracestate` is wide enough that the byte limit,
                // not the link count, decides how many links stay; the last
                // generation's context sits at the limit, and one more link
                // like its last would pass it.
                let telemetry = &walk.effect().telemetry;
                let size = |context: &AgentTelemetryContext| {
                    serde_json::to_vec(context).expect("encodes").len()
                };
                let limit = crate::observability::AGENT_TELEMETRY_CONTEXT_MAX_BYTES;
                assert!(
                    size(telemetry) <= limit,
                    "{}: the last generation's context is within its byte limit",
                    walk.shape
                );
                let mut one_more = telemetry.clone();
                one_more.span_links.push(
                    telemetry
                        .span_links
                        .last()
                        .expect("the last generation links its superseded one")
                        .clone(),
                );
                assert!(
                    size(&one_more) > limit,
                    "{}: one more link like its last would pass the limit",
                    walk.shape
                );
            }
            // Measured from where the write was accepted: a walk that takes
            // a person's escalation reads its bound again there, and with the
            // context held to its byte limit the later steps no longer outgrow
            // the escalation's long key they replace.
            assert!(
                walk.maximum > walk.readings[0].0,
                "{}: the walk grew the record",
                walk.shape
            );
        }
    }

    /// Each filler `growth_of` counts a not-yet-known string at is the
    /// longest escape its validator accepts, and each label it counts is the
    /// longest of its kind (issue #259, Amendment A1).
    #[test]
    fn the_growth_fillers_are_the_longest_escapes_their_validators_accept() {
        use crate::definition::AgentGuardrailStageId;
        use crate::failure::AgentFailureReason;

        let longest = crate::identity::AGENT_IDENTITY_MAX_LENGTH;
        let escaped = |value: &str| serde_json::to_vec(value).expect("encodes").len() - 2;

        // Held by its serialized size: `"` fills it exactly, a control
        // character (six bytes) cannot.
        assert_eq!(escaped(&widest_escaped(AGENT_RUN_DETAIL_MAX_LENGTH)), 512);
        assert!(escaped(&bounded_escaped("\u{1}".repeat(512), 512)) < 512);

        // A failure reason code flattens a control character to a space.
        let reason = widest_failure_reason();
        assert_eq!(escaped(reason.code()), 256);
        assert_eq!(
            AgentFailureReason::definitive("\u{1}".repeat(128)).code(),
            " ".repeat(128)
        );

        // An identifier refuses a control character and a byte past its
        // limit, and takes `"`.
        assert_eq!(
            reason.stage().map(|stage| escaped(stage.as_str())),
            Some(512)
        );
        assert!(AgentGuardrailStageId::new("\u{1}").is_err());
        assert!(AgentGuardrailStageId::new("\"".repeat(longest + 1)).is_err());
        assert!(AgentCredentialBindingRef::new("\u{1}").is_err());
        assert!(AgentCredentialBindingRef::new("\"".repeat(longest)).is_ok());

        // A principal no door bounds, at the identity limit.
        let principal = widest_principal();
        for string in [
            &principal.principal_type,
            &principal.principal_id,
            principal.display_name.as_ref().expect("a display name"),
        ] {
            assert_eq!(escaped(string), 1_536);
        }

        // The longest labels.
        let reconciliation = AgentRunStatus::WaitingForReconciliation.as_label().len();
        for status in [
            AgentRunStatus::Accepted,
            AgentRunStatus::Running,
            AgentRunStatus::WaitingForTimer,
            AgentRunStatus::WaitingForEffect,
            AgentRunStatus::WaitingForApproval,
            AgentRunStatus::WaitingForAuthorization,
            AgentRunStatus::Suspended,
            AgentRunStatus::Cancelling,
            AgentRunStatus::Compensating,
            AgentRunStatus::HandedOff,
            AgentRunStatus::Superseded,
            AgentRunStatus::Completed,
            AgentRunStatus::Failed,
            AgentRunStatus::Cancelled,
        ] {
            assert!(status.as_label().len() <= reconciliation, "{status}");
        }
        let indeterminate = AgentRunEffectStatus::Indeterminate.as_label().len();
        for status in [
            AgentRunEffectStatus::Pending,
            AgentRunEffectStatus::Ready,
            AgentRunEffectStatus::Succeeded,
            AgentRunEffectStatus::Failed,
            AgentRunEffectStatus::Exhausted,
            AgentRunEffectStatus::Compensated,
            AgentRunEffectStatus::Cancelled,
        ] {
            assert!(status.as_label().len() <= indeterminate, "{status}");
        }
    }

    /// A small run at ordinary identifiers, bound to a goal, whose session
    /// has assigned one entry.
    fn small_run_state() -> AgentRunState {
        small_run_state_named(str::to_string)
    }

    /// [`small_run_state`] with each identifier of the run derived from the
    /// name of what it identifies.
    fn small_run_state_named(id: impl Fn(&str) -> String) -> AgentRunState {
        let now = AgentTimestampMillis::new(1);
        let scope = AgentRunScope::new(
            TenantId::new(id("tenant")),
            AgentId::new(id("agent")).expect("the agent id is valid"),
            AgentRunId::new(id("run")).expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let task = AgentTaskId::new(id("task")).expect("the task id is valid");
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The small-run fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let budget = AgentRunBudget::allocate(
            crate::budget::AgentBudgetGrant::from_ceilings(&definition.budgets),
            now,
        );
        let loop_state = AgentLoopState::started(
            task.clone(),
            Some(AgentGoalId::new(id("goal")).expect("the goal id is valid")),
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            definition.version,
            budget,
        );
        let run = AgentRun {
            binding: AgentRunBinding::new(scope.clone(), task),
            generation: AgentAssignmentGeneration::new(1),
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "input": "x" }))
                .expect("the input is inline-bounded"),
            status: AgentRunStatus::Running,
            loop_state,
            terminal_reason: None,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: now,
            terminal_at: None,
        };
        let mut value = serde_json::to_value(&run).expect("the run encodes");
        value["loop_state"]["session_sequence"] = serde_json::json!(1);
        let run: AgentRun = serde_json::from_value(value).expect("the run decodes");
        let mut state = AgentRunState::unassigned(scope, now);
        state.run = Some(run);
        state
    }

    /// A claim at ordinary identifiers whose object value serializes to 512
    /// bytes, with no evidence.
    fn small_claim(step: usize) -> crate::effect::AgentClaimAppendRequest {
        let envelope = serde_json::to_vec(&serde_json::json!({ "note": "" }))
            .expect("the object encodes")
            .len();
        let object = serde_json::json!({ "note": "n".repeat(512 - envelope) });
        crate::effect::AgentClaimAppendRequest {
            space: crate::identity::KnowledgeSpaceId::new("space").expect("the space id is valid"),
            subject: format!("finding-{step}"),
            predicate: "links".to_string(),
            object: crate::effect::AgentClaimObjectRequest::Value(
                AgentTaskContent::inline(object).expect("the object is inline-bounded"),
            ),
            confidence_bps: 5_000,
            classification: crate::memory::MemoryClassification::Unclassified,
            evidence: Vec::new(),
            requested_by: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "researcher".to_string(),
                display_name: None,
            },
        }
    }

    /// An evaluation of the small run's goal at ordinary identifiers.
    fn small_evaluation() -> crate::evaluation::AgentGoalEvaluationRequest {
        crate::evaluation::AgentGoalEvaluationRequest {
            goal: AgentGoalId::new("goal").expect("the goal id is valid"),
            evaluator: crate::definition::AgentPolicyRef::new("evaluator")
                .expect("the evaluator ref is valid"),
            criteria_revision: AgentRevisionNumber::INITIAL,
            method: crate::evaluation::AgentGoalEvaluationMethod::DeterministicAssertion {
                assertion: crate::definition::AgentPolicyRef::new("assertion")
                    .expect("the policy ref is valid"),
            },
            evidence: Vec::new(),
            requested_by: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "researcher".to_string(),
                display_name: None,
            },
        }
    }

    /// Under default policies and at ordinary identifiers, a small run has
    /// room for several unfinished writes at once (issue #259, Amendment
    /// A1): four small claim appends, or a goal evaluation.
    #[test]
    fn small_default_writes_leave_room_for_several() {
        let now = AgentTimestampMillis::new(1);
        let policies = AgentEffectPolicies::default();

        let mut state = small_run_state();
        for step in 0..4 {
            append_claim(&mut state, small_claim(step), &policies, now)
                .expect("the command records the append");
        }
        let run = state.run().expect("the run is held");
        assert_eq!(
            run.loop_state
                .effects()
                .iter()
                .filter(
                    |effect| effect.kind() == AgentRunEffectKind::ClaimAppendCall
                        && effect.is_pending()
                )
                .count(),
            4
        );
        let needed = run.materialized_size_bytes() + run.pending_growth();
        assert!(
            needed <= WRITES_ROOM_BYTES,
            "four small claim appends need {needed} bytes, more than the {WRITES_ROOM_BYTES} \
             byte room"
        );

        let mut state = small_run_state();
        evaluate_goal(&mut state, small_evaluation(), &policies, now)
            .expect("the command records the evaluation");
        let run = state.run().expect("the run is held");
        let needed = run.materialized_size_bytes() + run.pending_growth();
        assert!(
            needed <= WRITES_ROOM_BYTES,
            "a goal evaluation needs {needed} bytes, more than the {WRITES_ROOM_BYTES} byte room"
        );
    }

    /// Widens a clone of `run` with `widen`, and asserts the record gains
    /// bytes and the run-level term falls by exactly what it gained: the
    /// term counted that growth before it happened.
    fn assert_run_level_term_counts(run: &AgentRun, widen: impl FnOnce(&mut AgentRun), what: &str) {
        let mut widened = run.clone();
        widen(&mut widened);
        let gained = widened
            .materialized_size_bytes()
            .saturating_sub(run.materialized_size_bytes());
        assert!(gained > 0, "{what}: the record grows");
        assert_eq!(
            run.run_level_growth()
                .saturating_sub(widened.run_level_growth()),
            gained,
            "{what}: the run-level term counted the bytes the record gained"
        );
    }

    /// The loop state omits its two decision counters while they are zero,
    /// and a write's decisions can bring each in at up to 20 digits, so the
    /// run-level term counts both, field included (issue #259, Amendment
    /// A1).
    #[test]
    fn the_run_level_term_counts_the_decision_counters() {
        let state = small_run_state();
        let run = state.run().expect("the run is held");
        assert_eq!(run.loop_state.decision_sequence(), 0);
        assert_eq!(run.loop_state.decision_drops(), 0);
        assert_run_level_term_counts(
            run,
            |run| run.loop_state.set_decision_counters(u64::MAX, u64::MAX),
            "both counters from zero to their widest",
        );
        let mut counted = run.clone();
        counted.loop_state.set_decision_counters(7, 7);
        assert_run_level_term_counts(
            &counted,
            |run| run.loop_state.set_decision_counters(u64::MAX, u64::MAX),
            "both counters from one digit to their widest",
        );
    }

    /// A run winding down holds its reason before its end is stamped, so the
    /// run-level term counts the stamp whenever the run has none, whatever its
    /// reason (issue #259, Amendment A1).
    #[test]
    fn the_run_level_term_counts_the_end_stamp_whatever_the_reason() {
        let state = small_run_state();
        let run = state.run().expect("the run is held");
        assert_eq!(run.terminal_reason, None);
        assert_eq!(run.terminal_at, None);
        let stamp = |run: &mut AgentRun| run.terminal_at = Some(WIDEST_TIMESTAMP);
        assert_run_level_term_counts(run, stamp, "the stamp on a live run");
        let mut ending = run.clone();
        ending.terminal_reason = Some(AgentRunTerminalReason::CancellationRequested {
            reason: "stop".to_string(),
        });
        assert_run_level_term_counts(&ending, stamp, "the stamp on a run whose reason is set");
    }

    /// Pending growth counts each unfinished write by its own growth, the
    /// run-level term once, the receipt list's free room once while a
    /// promotion is unfinished, and the settle growth of a goal evaluation's
    /// cell while its report is unsettled (issue #259, Amendment A1). A
    /// finished write and a tool call add nothing.
    #[test]
    fn pending_growth_counts_each_unfinished_write_the_unreported_cell_and_the_receipt_lists_free_room(
    ) {
        use crate::loop_runtime::AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES;

        let now = AgentTimestampMillis::new(1);
        let policies = AgentEffectPolicies::default();
        let mut state = small_run_state();
        append_claim(&mut state, small_claim(0), &policies, now)
            .expect("the command records the append");
        append_claim(&mut state, small_claim(1), &policies, now)
            .expect("the command records the append");
        let promotion = AgentMemoryPromotionRequest {
            requested_by: small_claim(0).requested_by,
            ..walk_promotion()
        };
        promote_memory(&mut state, promotion, true, &policies, now)
            .expect("the command records the promotion");
        let scope = state.scope.clone();
        let run = state.run_mut().expect("the run is held");
        let mut tool = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            run.loop_state.next_effect_slot(),
            AgentRunEffectRequest::Tool {
                call: Box::new(
                    AgentToolCallRequest::new(
                        AgentToolCallId::new("call-1").expect("the call id is valid"),
                        AgentToolId::new("charge-card").expect("the tool id is valid"),
                        serde_json::json!({}),
                    )
                    .expect("the call is bounded"),
                ),
            },
            &AgentEffectSpec::non_idempotent(),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the effect derives");
        tool.mark_ready(now);
        run.loop_state
            .record_effect(tool)
            .expect("the tool call records");

        let of_kind = |run: &AgentRun, kind: AgentRunEffectKind| -> Vec<AgentEffectId> {
            run.loop_state
                .effects()
                .iter()
                .filter(|effect| effect.kind() == kind)
                .map(|effect| effect.effect_id.clone())
                .collect()
        };
        let claims = of_kind(run, AgentRunEffectKind::ClaimAppendCall);
        let promotion = of_kind(run, AgentRunEffectKind::MemoryPromotionCall)[0].clone();
        let tool = of_kind(run, AgentRunEffectKind::ToolCall)[0].clone();
        run.loop_state
            .effect_mut(&claims[1])
            .expect("the claim is held")
            .status = AgentRunEffectStatus::Succeeded;
        run.loop_state
            .effect_mut(&promotion)
            .expect("the promotion is held")
            .status = AgentRunEffectStatus::Indeterminate;
        let effect = |run: &AgentRun, id: &AgentEffectId| -> AgentRunEffect {
            run.loop_state
                .effects()
                .iter()
                .find(|effect| &effect.effect_id == id)
                .expect("the effect is held")
                .clone()
        };
        let (pending, finished, promotion, tool) = (
            effect(run, &claims[0]),
            effect(run, &claims[1]),
            effect(run, &promotion),
            effect(run, &tool),
        );
        assert!(pending.is_pending() && tool.is_outstanding());
        assert!(!finished.blocks_settlement() && promotion.blocks_settlement());
        assert!(run.growth_of(&pending) > 0 && run.growth_of(&promotion) > 0);
        assert_eq!(run.growth_of(&tool), 0, "a tool call is not a write");
        assert!(run.run_level_growth() > 0);

        // A receipt already held leaves the list less than its whole budget.
        assert!(run.loop_state.record_memory_promotion(
            AgentEffectId::new("earlier-promotion"),
            Vec::new(),
            now,
        ));
        let receipts =
            AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES - run.loop_state.memory_promotions_bytes();
        assert!(receipts + 2 < AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES);
        let expected =
            run.growth_of(&pending) + run.growth_of(&promotion) + run.run_level_growth() + receipts;
        assert_eq!(
            run.pending_growth(),
            expected,
            "the unfinished claim and promotion, the run-level term once, and the receipt \
             list's free room"
        );

        // A finished evaluation's cell, its report not yet settled, adds the
        // settle growth: its refusal at its widest, 512 bytes past `null`.
        let record = crate::evaluation::AgentGoalEvaluationRecord::new(
            crate::evaluation::goal_evaluation_record_id(
                &scope,
                1,
                9,
                AgentEffectGeneration::FIRST,
            )
            .expect("the record id derives"),
            AgentGoalId::new("goal").expect("the goal id is valid"),
            crate::definition::AgentPolicyRef::new("evaluator").expect("the ref is valid"),
            crate::evaluation::AgentGoalEvaluationMethodKind::DeterministicAssertion,
            AgentRevisionNumber::INITIAL,
            crate::evaluation::AgentGoalEvaluationOutcome::Satisfied,
            "satisfied",
            Vec::new(),
            None,
            AgentEffectId::new("evaluation"),
            AgentEffectGeneration::FIRST,
            now,
        )
        .expect("the record builds");
        run.loop_state.record_goal_evaluation(
            record,
            goal_evaluation_exchange_operation_id(&scope, 1, 9, AgentEffectGeneration::FIRST)
                .expect("the exchange id derives"),
            now,
        );
        assert_eq!(
            run.evaluation_settle_growth(),
            AGENT_RUN_DETAIL_MAX_LENGTH + 2 - 4
        );
        assert_eq!(
            run.pending_growth(),
            expected + AGENT_RUN_DETAIL_MAX_LENGTH + 2 - 4
        );

        // Once the report settles, the cell adds nothing.
        run.loop_state.settle_goal_evaluation(None);
        assert_eq!(run.evaluation_settle_growth(), 0);
        assert_eq!(run.pending_growth(), expected);
    }

    /// Records a claim append of [`small_claim`] at `step` straight onto the
    /// run, as `append_claim` records one but past no door and no room check,
    /// and sets its status to `status`.
    fn hold_claim_append(
        state: &mut AgentRunState,
        step: usize,
        status: AgentRunEffectStatus,
    ) -> AgentEffectId {
        let now = AgentTimestampMillis::new(1);
        let scope = state.scope.clone();
        let run = state.run_mut().expect("the run is held");
        let provenance = crate::effect::AgentClaimAppendProvenance {
            agent: scope.agent().clone(),
            goal: run.loop_state.goal().cloned(),
            task: run.task().clone(),
            run: scope.run().clone(),
            delegation: None,
        };
        let request = AgentRunEffectRequest::ClaimAppend {
            append: Box::new(small_claim(step)),
            provenance: Box::new(provenance),
        };
        let spec = AgentEffectPolicies::default().spec_for(&request).clone();
        let mut effect = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            run.loop_state.next_effect_slot(),
            request,
            &spec,
            run.loop_state.agent_settings_revision(),
            now,
        )
        .expect("the append derives");
        effect.status = status;
        let effect_id = effect.effect_id.clone();
        run.loop_state
            .record_effect(effect)
            .expect("the append records");
        effect_id
    }

    /// What the room check holds against [`WRITES_ROOM_BYTES`]: the record
    /// less its owed decision events, plus its pending growth.
    fn room_needed(state: &AgentRunState) -> usize {
        let run = state.run().expect("the run is held");
        run.room_measure() + run.pending_growth()
    }

    /// The room check measures the record as if its owed decision events had
    /// been flushed, and leaves out nothing else (issue #259, design §3). A
    /// copy flushed through `clear_flushed_decisions` measures the same: the
    /// outbox's field leaves with its events, since the record omits it when
    /// empty, and the decision counters stay.
    #[test]
    fn the_room_measure_leaves_out_only_the_owed_decision_events() {
        let mut state = small_run_state();
        let scope = state.scope.clone();
        let run = state.run_mut().expect("the run is held");
        for slot in ["owed-a", "owed-b", "owed-c"] {
            queue(
                &mut run.loop_state,
                &scope,
                AgentDecisionKind::Continue,
                slot,
            );
        }
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version1);
        assert!(
            run.loop_state.decision_outbox().len() >= 3,
            "the run owes at least three decision events"
        );

        let mut flushed = run.clone();
        let owed: Vec<AgentOperationId> = flushed
            .loop_state
            .decision_outbox()
            .iter()
            .map(|event| event.operation_id.clone())
            .collect();
        flushed.loop_state.clear_flushed_decisions(&owed);
        assert!(flushed.loop_state.decision_outbox().is_empty());
        assert_eq!(
            flushed.loop_state.decision_sequence(),
            run.loop_state.decision_sequence(),
            "flushing keeps the counters"
        );

        assert_eq!(run.room_measure(), flushed.materialized_size_bytes());
        assert!(
            run.room_measure() < run.materialized_size_bytes(),
            "the owed events are left out"
        );
    }

    /// A run whose sink is down owes a full outbox, which the reserve already
    /// holds room for, so a write that fits without the owed events is not
    /// refused for them (issue #259, design §3).
    #[test]
    fn owed_decision_events_do_not_count_against_the_room() {
        let mut state = small_run_state();
        let scope = state.scope.clone();
        let run = state.run_mut().expect("the run is held");
        for slot in 0..crate::loop_runtime::AGENT_RUN_DECISION_OUTBOX_CAPACITY {
            queue(
                &mut run.loop_state,
                &scope,
                AgentDecisionKind::Continue,
                &format!("owed-{slot}"),
            );
        }
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version1);
        hold_claim_append(&mut state, 0, AgentRunEffectStatus::Pending);
        let with_the_outbox = |state: &AgentRunState| {
            let run = state.run().expect("the run is held");
            run.materialized_size_bytes() + run.pending_growth()
        };
        let mut step = 1;
        while with_the_outbox(&state) <= WRITES_ROOM_BYTES {
            assert!(step < 256, "the padding never filled the room");
            hold_claim_append(&mut state, step, AgentRunEffectStatus::Succeeded);
            step += 1;
        }
        assert!(
            room_needed(&state) <= WRITES_ROOM_BYTES,
            "the padding passed the room without the owed events too: {} bytes",
            room_needed(&state)
        );
        assert_eq!(
            state.run().expect("the run is held").check_room(),
            Ok(()),
            "the owed events are not counted"
        );
    }

    /// Pending growth counts against the room: a run whose record alone fits
    /// is refused while its unfinished writes' growth would pass the room,
    /// and has room again once they finish (issue #259, design §3). An ended
    /// run is held to the same bound. The writes are `Indeterminate`, which
    /// the cap on outstanding effects does not count, so more of them than
    /// the cap can be held.
    #[test]
    fn the_room_check_counts_pending_growth() {
        for ended in [false, true] {
            let mut state = small_run_state();
            if ended {
                let run = state.run_mut().expect("the run is held");
                run.status = AgentRunStatus::Completed;
                run.terminal_at = Some(AgentTimestampMillis::new(1));
            }
            let mut held = Vec::new();
            while room_needed(&state) <= WRITES_ROOM_BYTES {
                assert!(held.len() < 64, "the writes never filled the room");
                held.push(hold_claim_append(
                    &mut state,
                    held.len(),
                    AgentRunEffectStatus::Indeterminate,
                ));
            }
            let run = state.run().expect("the run is held");
            let (measured, pending) = (run.room_measure(), run.pending_growth());
            assert!(
                measured <= WRITES_ROOM_BYTES && WRITES_ROOM_BYTES < measured + pending,
                "ended {ended}: the record ({measured} bytes) fits the room and its pending \
                 growth ({pending} bytes) does not"
            );
            assert!(
                held.len() > crate::effect::AGENT_RUN_MAX_PENDING_EFFECTS,
                "ended {ended}: {} unfinished writes, past the cap on outstanding effects",
                held.len()
            );
            assert_eq!(
                run.check_room(),
                Err(AgentRunError::NoRoom {
                    bytes: measured + pending,
                    maximum: WRITES_ROOM_BYTES,
                }),
                "ended {ended}"
            );

            let run = state.run_mut().expect("the run is held");
            for effect_id in &held {
                run.loop_state
                    .effect_mut(effect_id)
                    .expect("the write is held")
                    .status = AgentRunEffectStatus::Succeeded;
            }
            assert_eq!(run.pending_growth(), 0, "ended {ended}");
            assert_eq!(run.check_room(), Ok(()), "ended {ended}");
        }
    }

    /// Whether a step may start new work is read from the record without the
    /// decision events and the session entries it only owes (issue #266): one
    /// that is exactly at the limit without them passes, however far past it
    /// the owed ones take it, and one byte more of its own is refused.
    #[test]
    fn owed_entries_do_not_count_against_new_work() {
        let mut state = small_run_state();
        let scope = state.scope.clone();
        let run = state.run_mut().expect("the run is held");
        for slot in 0..8 {
            queue(
                &mut run.loop_state,
                &scope,
                AgentDecisionKind::Continue,
                &format!("owed-{slot}"),
            );
        }
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version1);
        let input = run.input.clone();
        run.loop_state
            .record_session_input(&scope, &input, AgentTimestampMillis::new(1))
            .expect("the entry records");
        assert_eq!(run.loop_state.decision_outbox().len(), 8);
        assert_eq!(run.loop_state.session_outbox().len(), 1);

        // What the record weighs once both stores have answered.
        let settled = |run: &AgentRun| {
            let mut value = serde_json::to_value(run).expect("the run encodes");
            value["loop_state"]["decision_outbox"] = serde_json::json!([]);
            value["loop_state"]["session_outbox"] = serde_json::json!([]);
            serde_json::from_value::<AgentRun>(value)
                .expect("the run decodes")
                .materialized_size_bytes()
        };
        let pad = |run: &mut AgentRun, bytes: usize| {
            run.input = AgentTaskContent::Inline(serde_json::json!({ "input": "x".repeat(bytes) }));
        };
        pad(run, 0);
        let room = AGENT_RUN_MATERIALIZED_MAX_BYTES - settled(run);

        pad(run, room);
        assert_eq!(settled(run), AGENT_RUN_MATERIALIZED_MAX_BYTES);
        assert!(run.materialized_size_bytes() > AGENT_RUN_MATERIALIZED_MAX_BYTES);
        assert_eq!(run.check_new_work(), Ok(()));

        pad(run, room + 1);
        let refused = run
            .check_new_work()
            .expect_err("the record's own bytes pass the limit");
        assert_eq!(
            refused,
            AgentRunError::MaterializedStateTooLarge {
                bytes: AGENT_RUN_MATERIALIZED_MAX_BYTES + 1,
                maximum: AGENT_RUN_MATERIALIZED_MAX_BYTES,
            }
        );
        assert_eq!(refused.code(), "run-state-too-large");
    }

    /// The transition that fails a full run cancels the call the run never
    /// sent and closes its gate, so a run with nothing out ends there, and
    /// does not wait on an approval that has nothing left to approve (issue
    /// #266).
    #[test]
    fn a_full_run_cancels_what_it_never_sent() {
        let now = AgentTimestampMillis::new(2);
        let policies = AgentEffectPolicies::default()
            .with_goal_evaluation_spec(AgentEffectSpec::read_only().with_checkpoint_required())
            .expect("the spec is valid");
        let mut state = small_run_state();
        evaluate_goal(&mut state, small_evaluation(), &policies, now)
            .expect("the command records the evaluation");
        let gated = |state: &AgentRunState| {
            let run = state.run().expect("the run is held");
            let [effect] = run.loop_state.effects() else {
                panic!("the run holds the evaluation alone");
            };
            let [gate] = run.loop_state.open_checkpoints() else {
                panic!("the run holds the evaluation's gate alone");
            };
            (effect.status, gate.status.is_waiting())
        };
        assert_eq!(gated(&state), (AgentRunEffectStatus::Pending, true));

        let owed = fail_full_run(&mut state, now).expect("the run fails");

        assert_eq!(gated(&state), (AgentRunEffectStatus::Cancelled, false));
        assert_eq!(state.status(), Some(AgentRunStatus::Failed));
        assert_eq!(
            owed.iter()
                .map(AgentExchangeEnvelope::kind)
                .collect::<Vec<_>>(),
            vec![AgentExchangeKind::BudgetSettlement],
            "the ended run hands its budget back"
        );
    }

    /// How the committed turn of [`FullRun`] is made up.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum FullTurn {
        /// Eight tool calls, each waiting behind an approval gate.
        Gated,
        /// Eight tool calls with no gate.
        Ungated,
        /// Seven tool calls with no gate, and one that awaits the children.
        Awaiting,
    }

    /// A run whose record is at [`AGENT_RUN_MATERIALIZED_MAX_BYTES`] with a
    /// committed turn and its workflow children out, and what still lands on
    /// it, taken through the run's own transitions.
    ///
    /// Its identifiers are at their limit and made of `\`.
    struct FullRun {
        state: AgentRunState,
        policies: AgentEffectPolicies,
        clock: u64,
        /// The calls the committed turn sent.
        calls: Vec<AgentEffectId>,
    }

    impl FullRun {
        /// An effect spec with every reference at the identity limit and made
        /// of `\`.
        fn spec() -> AgentEffectSpec {
            let long = "\\".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);
            AgentEffectSpec::reconcileable(
                AgentReconciliationProtocolRef::new(&long).expect("the protocol ref is valid"),
                u32::MAX,
            )
            .expect("the spec is valid")
            .with_credential_binding(
                AgentCredentialBindingRef::new(&long).expect("the binding ref is valid"),
            )
            .with_execution_policy(
                crate::definition::AgentExecutionPolicyRef::new(&long)
                    .expect("the policy ref is valid"),
            )
            .with_guardrail_revision(AgentRevisionNumber::new(u64::MAX))
            .with_timeout_ms(u64::MAX)
        }

        fn policies(turn: FullTurn) -> AgentEffectPolicies {
            let call = if turn == FullTurn::Gated {
                Self::spec().with_checkpoint_required()
            } else {
                Self::spec()
            };
            walk_policies()
                .with_default_tool_spec(call)
                .expect("the call spec is valid")
                .with_compensation_spec(Self::spec())
                .expect("the compensation spec is valid")
                .with_workflow_cancel_spec(Self::spec())
                .expect("the cancel spec is valid")
        }

        /// The workflow tool every child was started by. Its name is the
        /// longest that needs no escape; the table an await records repeats it
        /// once for each child, cut to its own bound.
        ///
        /// A name of `\`, twice as long once stored, makes the largest record
        /// smaller (issue #275). The run starts at its limit exactly, so the
        /// longer name takes its room from the trace context the run starts
        /// with, and what is recorded later copies that context many times.
        fn workflow_tool(run: &AgentRun) -> crate::workflow_tool::AgentWorkflowToolDescriptor {
            crate::workflow_tool::AgentWorkflowToolDescriptor::new(
                crate::definition::AgentWorkflowToolId::new(
                    "w".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
                )
                .expect("the workflow tool id is valid"),
                "workflow",
                rakka_agent_workflow::WorkflowDefinitionVersion::new("1"),
                "A workflow child of the full run.",
                run.definition.input_schema.clone(),
                run.definition.result_schema.clone(),
            )
            .expect("the descriptor is valid")
            .with_cancellation_support()
        }

        /// A traced run's context of exactly `bytes`: its trace state at its
        /// bound, and span links for the rest.
        fn trace_of(bytes: usize) -> AgentTelemetryContext {
            let links = |notes: [usize; 4]| AgentTelemetryContext {
                span_links: notes
                    .into_iter()
                    .map(|note| {
                        let mut attributes = rakka_agent_workflow::AgentAttributes::new();
                        attributes.insert("note".to_string(), "x".repeat(note));
                        AgentSpanLink {
                            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_string(),
                            span_id: "00f067aa0ba902b7".to_string(),
                            trace_state: None,
                            attributes,
                        }
                    })
                    .collect(),
                ..escaped_trace()
            };
            let spare = bytes - serialized_size(&links([1; 4]));
            let each = 1 + spare / 4;
            let context = links([each, each, each, each + spare % 4]);
            assert_eq!(serialized_size(&context), bytes);
            context
        }

        /// The run with `children` started workflow children and `turn`
        /// committed, the rest of its record filled by its input up to the
        /// limit exactly. `None` when those don't fit the limit: the run's own
        /// check refuses the commit.
        fn committed(
            turn: FullTurn,
            children: usize,
            telemetry: AgentTelemetryContext,
        ) -> Option<Self> {
            let now = AgentTimestampMillis::new(WALK_START_MILLIS);
            let long = "\\".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH);
            let policies = Self::policies(turn);
            let mut state = escaped_walk_state(&long, telemetry);
            let scope = state.scope.clone();
            let run = state.run_mut().expect("the run is held");
            // As wide as the widest slot, with room for each call the walk
            // adds to take one of its own.
            let mut value = serde_json::to_value(&*run).expect("the run encodes");
            value["loop_state"]["next_slot"] = serde_json::json!(usize::MAX - 128);
            *run = serde_json::from_value(value).expect("the run decodes");

            let call = |ordinal: usize| {
                AgentToolCallRequest::new(
                    AgentToolCallId::new(format!("{ordinal:02}{}", &long[2..]))
                        .expect("the call id is valid"),
                    AgentToolId::new(&long).expect("the tool id is valid"),
                    serde_json::json!({}),
                )
                .expect("the call is bounded")
            };

            // The children, as an earlier turn's calls left them: started, and
            // their inputs dropped when that turn closed.
            let earlier = u64::MAX - 1;
            let descriptor = Self::workflow_tool(run);
            for ordinal in 0..children {
                let mut record = plan_workflow_call(
                    &scope,
                    &descriptor,
                    None,
                    &call(ordinal),
                    ordinal,
                    earlier,
                    usize::MAX - 256 + ordinal,
                    run.loop_state.goal().cloned(),
                    run.loop_state.task().clone(),
                    AgentRevisionNumber::new(u64::MAX),
                    AgentRevisionNumber::new(u64::MAX),
                    run.loop_state.telemetry().clone(),
                    now,
                )
                .ok()?;
                record.input = AgentTaskContent::Inline(serde_json::Value::Null);
                let member = crate::fan_in::AgentFanInMemberId::from(record.invocation.clone());
                let mut cell = crate::workflow_tool::AgentWorkflowInvocationCell::pending(record);
                cell.settle_started(false, now);
                run.loop_state.record_workflow_invocation(cell);
                run.loop_state.join_fan_in(
                    crate::fan_in::AgentFanInPolicy::default(),
                    member,
                    earlier,
                    now,
                );
            }

            // The model's turn, answered and waiting to be acted on.
            let context = AgentContextSnapshotRef::for_turn(&scope, run.loop_state.turn())
                .expect("the reference derives");
            run.loop_state.set_context_snapshot(context.clone());
            let mut model = AgentRunEffect::new(
                &scope,
                run.loop_state.turn(),
                run.loop_state.next_effect_slot(),
                AgentRunEffectRequest::Model {
                    context,
                    profile: None,
                },
                &AgentEffectSpec::read_only(),
                AgentRevisionNumber::new(u64::MAX),
                now,
            )
            .expect("the model call derives");
            model.status = AgentRunEffectStatus::Succeeded;
            run.loop_state
                .record_effect(model)
                .expect("the model call records");
            let limit = crate::model::AGENT_MODEL_MAX_TOOL_CALLS;
            let sends = if turn == FullTurn::Awaiting {
                limit - 1
            } else {
                limit
            };
            run.loop_state.set_pending_turn((0..sends).map(call).fold(
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION),
                AgentModelTurn::with_tool_call,
            ));

            let commit = |input_bytes: usize| {
                let mut state = state.clone();
                let run = state.run_mut().expect("the run is held");
                run.input = AgentTaskContent::Inline(serde_json::json!("x".repeat(input_bytes)));
                if turn == FullTurn::Awaiting {
                    assert!(run.loop_state.close_fan_in(
                        call(sends).call_id,
                        Some(now),
                        run.loop_state.turn()
                    ));
                }
                evaluate_model_output(&mut state, &scope, &policies, None, None, now).map(|()| {
                    let bytes = state
                        .run()
                        .expect("the run is held")
                        .materialized_size_bytes();
                    (state, bytes)
                })
            };
            let (_, bytes) = commit(0).ok()?;
            let (state, bytes) = commit(AGENT_RUN_MATERIALIZED_MAX_BYTES - bytes)
                .expect("a record at the limit still commits");
            assert_eq!(bytes, AGENT_RUN_MATERIALIZED_MAX_BYTES);
            let calls: Vec<AgentEffectId> = state
                .run()
                .expect("the run is held")
                .loop_state
                .outstanding_effects()
                .map(|effect| effect.effect_id.clone())
                .collect();
            assert_eq!(calls.len(), sends);
            Some(Self {
                state,
                policies,
                clock: WALK_START_MILLIS,
                calls,
            })
        }

        /// The fullest run of `turn`: as many children as the limit leaves
        /// room for, up to the most a run may have, and then the largest
        /// trace context that still fits, to 256 bytes.
        fn fullest(turn: FullTurn) -> Self {
            let children = (0..=crate::fan_in::AGENT_RUN_MAX_FAN_IN_MEMBERS)
                .rev()
                .find(|children| {
                    Self::committed(turn, *children, AgentTelemetryContext::default()).is_some()
                })
                .expect("a run with no children fits");
            // 7 steps of 256 bytes is the smallest context `trace_of` builds.
            (7..=crate::observability::AGENT_TELEMETRY_CONTEXT_MAX_BYTES / 256)
                .rev()
                .find_map(|steps| Self::committed(turn, children, Self::trace_of(steps * 256)))
                .or_else(|| Self::committed(turn, children, AgentTelemetryContext::default()))
                .expect("the children fit without a trace")
        }

        fn run(&self) -> &AgentRun {
            self.state.run().expect("the run is held")
        }

        fn size(&self) -> usize {
            self.run().materialized_size_bytes()
        }

        fn now(&mut self) -> AgentTimestampMillis {
            self.clock += 10;
            AgentTimestampMillis::new(self.clock)
        }

        fn decide(
            &mut self,
            checkpoint: &HumanCheckpointId,
            key: AgentOperationId,
            decision: AgentCheckpointDecision,
        ) {
            let now = self.now();
            resolve_checkpoint(
                &mut self.state,
                checkpoint,
                control_principal(),
                decision,
                key,
                &AgentSchemaPolicy::default(),
                &self.policies,
                now,
            )
            .expect("the decision is taken");
        }

        /// Approves every gate with the widest grant.
        fn approve_the_gates(&mut self) {
            let binding = FullRun::spec().credential_binding;
            let gates: Vec<AgentCheckpoint> = self
                .run()
                .loop_state
                .open_checkpoints()
                .iter()
                .filter(|checkpoint| checkpoint.kind == AgentCheckpointKind::Approval)
                .cloned()
                .collect();
            for gate in gates {
                self.decide(
                    &gate.checkpoint_id,
                    decision_key("approve"),
                    AgentCheckpointDecision::Approval(
                        crate::checkpoints::AgentApprovalDecision::Approve {
                            credential_binding: binding.clone(),
                            expires_at: AgentTimestampMillis::new(u64::MAX),
                            allowed_use_count: u32::MAX,
                        },
                    ),
                );
            }
        }

        /// Sends `effect` and records that its outcome is unknown, at its
        /// widest. Returns the reconciliation checkpoint that opens.
        fn park(&mut self, effect: &AgentEffectId) -> HumanCheckpointId {
            let now = self.now();
            let held = self
                .state
                .run_mut()
                .expect("the run is held")
                .loop_state
                .effect_mut(effect)
                .expect("the effect is held");
            held.mark_ready(now);
            let generation = held.generation;
            record_effect_result(
                &mut self.state,
                effect,
                generation,
                u32::MAX,
                u64::MAX,
                widest_indeterminate(),
                &AgentSchemaPolicy::default(),
                &self.policies,
                now,
            )
            .expect("an unknown outcome records on a full run");
            self.run()
                .loop_state
                .open_checkpoints()
                .iter()
                .find(|checkpoint| &checkpoint.bound_effect.effect_id == effect)
                .expect("the park opens its checkpoint")
                .checkpoint_id
                .clone()
        }

        /// Parks `call`, and has a person say it never ran, so that it is sent
        /// again, until its trace context has no room for one more link to an
        /// earlier sending. Returns the checkpoint of the last one.
        fn park_until_its_trace_is_full(&mut self, call: &AgentEffectId) -> HumanCheckpointId {
            let mut checkpoint = self.park(call);
            for _ in 0..crate::observability::AGENT_TELEMETRY_MAX_SPAN_LINKS {
                self.decide(
                    &checkpoint,
                    decision_key("never-ran"),
                    AgentCheckpointDecision::Reconciliation(
                        crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted,
                    ),
                );
                self.approve_the_gates();
                checkpoint = self.park(call);
            }
            checkpoint
        }

        /// Escalates `checkpoint` under as many keys as it keeps, each as long
        /// as a key may be.
        fn escalate(&mut self, checkpoint: &HumanCheckpointId) {
            for ordinal in 0..crate::checkpoints::AGENT_CHECKPOINT_APPLIED_KEY_CAPACITY {
                self.decide(
                    checkpoint,
                    escaped_decision_key_from(
                        &ordinal.to_string(),
                        AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES,
                    ),
                    AgentCheckpointDecision::Reconciliation(
                        crate::checkpoints::AgentReconciliationDecision::Escalate,
                    ),
                );
            }
        }

        /// Compensates the call behind `checkpoint`. The compensation's own
        /// outcome is unknown too, and its checkpoint is escalated; returns it.
        fn compensate(&mut self, checkpoint: &HumanCheckpointId) -> HumanCheckpointId {
            self.decide(
                checkpoint,
                decision_key("compensate"),
                AgentCheckpointDecision::Reconciliation(
                    crate::checkpoints::AgentReconciliationDecision::Compensate {
                        compensation: crate::checkpoints::AgentCompensationRef::new(
                            "\\".repeat(crate::identity::AGENT_IDENTITY_MAX_LENGTH),
                        )
                        .expect("the compensation ref is valid"),
                    },
                ),
            );
            let compensation = self
                .run()
                .loop_state
                .outstanding_effects()
                .next()
                .expect("the decision committed a compensation")
                .effect_id
                .clone();
            let own = self.park(&compensation);
            self.escalate(&own);
            own
        }

        /// Cancels the run and sends each child its cancel, as the settle
        /// pass does, none of which is heard from. Returns the checkpoints.
        async fn cancel_the_children(&mut self) -> Vec<HumanCheckpointId> {
            let now = self.now();
            cancel(
                &mut self.state,
                "\u{1}".repeat(AGENT_RUN_DETAIL_MAX_LENGTH),
                now,
            )
            .expect("the cancel is taken");
            let tools = crate::workflow_tool::AgentRunWorkflowConfig::new()
                .with_descriptor(Self::workflow_tool(self.run()))
                .expect("the workflow tool is accepted");
            let mut store = AgentRunEntityStore::new(
                self.state.scope.clone(),
                rakka_persistence::InMemoryDurableStateStore::<AgentRunState>::new(),
                crate::effect::InMemoryAgentRunEffectSink::new(),
            )
            .with_effect_policies(self.policies.clone())
            .with_workflow_tools(tools);
            store.ensure_recovered(now).await.expect("the run recovers");
            let mut parked = Vec::new();
            loop {
                let now = self.now();
                let held = self.state.clone();
                store
                    .host
                    .initiate(now, move |state| {
                        *state = held;
                        Ok(Vec::new())
                    })
                    .await
                    .expect("the store takes the run as it is");
                // As many as the limit on outstanding effects lets out at once.
                let committed = store
                    .commit_workflow_cancels(now)
                    .await
                    .expect("the cancels commit on a full run");
                if committed == 0 {
                    return parked;
                }
                self.state = store.state().expect("the run is held").clone();
                let sent: Vec<AgentEffectId> = self
                    .run()
                    .loop_state
                    .outstanding_effects()
                    .map(|effect| effect.effect_id.clone())
                    .collect();
                assert_eq!(sent.len(), committed, "each child's cancel is an effect");
                for effect in &sent {
                    parked.push(self.park(effect));
                }
            }
        }

        /// Records each child's end, at its widest. No door bounds a
        /// workflow's result reference, so it counts at the limit a goal's
        /// evidence holds one to. The result's digest is SHA-256, the longest
        /// a child's end may carry.
        fn report_the_children(&mut self) {
            let children: Vec<_> = self
                .run()
                .loop_state
                .workflow_invocations()
                .values()
                .map(|cell| {
                    (
                        cell.record.invocation.clone(),
                        cell.record.child_run.clone(),
                    )
                })
                .collect();
            for (invocation, child_run) in children {
                let now = self.now();
                record_workflow_result(
                    &mut self.state,
                    &invocation,
                    &child_run,
                    crate::workflow_tool::AgentWorkflowTerminalStatus::Cancelled,
                    Some("\u{1}".repeat(AGENT_RUN_DETAIL_MAX_LENGTH)),
                    Some(artifact_of(
                        crate::evaluation::AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES,
                    )),
                    Some(crate::task::AgentContentDigest::sha256_of_json(
                        &serde_json::Value::Null,
                    )),
                    now,
                )
                .expect("a child's end records on a full run");
            }
        }
    }

    /// The largest record this build can be shown to write: what still lands
    /// on a run that is full and may start nothing (issue #266). It reaches
    /// 1,729,691 bytes, the run's materialized record (what
    /// `materialized_size_bytes` measures). The operation window, the decision
    /// ledger and the exchange journal stored beside it have limits of their
    /// own and are not in that figure.
    ///
    /// Each run starts with its record at [`AGENT_RUN_MATERIALIZED_MAX_BYTES`]
    /// exactly, a turn just committed and its workflow children out. Then
    /// everything that is recorded without a size check happens to it, each at
    /// its widest:
    ///
    /// - a gated call's approval, for the turn that has gates;
    /// - the children's await timing out, for the turn that has one, with the
    ///   result table it records;
    /// - every call's outcome coming back unknown, with its reconciliation
    ///   checkpoint, again after each time a person says it never ran and it
    ///   is sent again;
    /// - a person's cancel, whose reason each child's cancel copies, and the
    ///   outcome of each of those cancels coming back unknown too;
    /// - every child's end;
    /// - every call's and cancel's checkpoint escalated eight times, then
    ///   compensated, and each compensation's own outcome unknown and
    ///   escalated the same way;
    /// - a full decision outbox, and the budget's figures at their widest.
    ///
    /// **Left out, because they can't be there at the same time:**
    ///
    /// - *A call's result.* A call has a result or an unknown outcome, not
    ///   both, and its checkpoint leaves when its result lands. A result is at
    ///   most 2 KiB, far less than the checkpoint and the compensation.
    /// - *The turn's session entries.* A turn is recorded only once each of
    ///   its calls has a result, so they come in place of those calls'
    ///   checkpoints and compensations: at most nine entries of 8 KiB of
    ///   content.
    /// - *An accepted result, a proposal, or the feedback to one.* Each comes
    ///   after the turn's record has left.
    /// - *A delegation, for a workflow child.* The two share one limit of
    ///   sixteen, and a delegation's cancel is an exchange, not an effect.
    /// - *A handoff.* It excludes any other call and any live child.
    /// - *A memory write or a goal evaluation.* None is accepted on a record
    ///   this full. One that was out before takes the place of a call, and
    ///   gains no more than one: the same checkpoint and compensation, or its
    ///   result.
    ///
    /// **Counted, though nothing limits it:** a person's three strings, at the
    /// identity limit, and a workflow's result reference, at 2 KiB. A
    /// compensation is counted once for each unknown outcome, though a person
    /// may compensate a compensation, again and again: the last step measures
    /// what each further one adds.
    #[tokio::test]
    async fn what_a_full_run_still_takes_is_bounded() {
        // The next 64 KiB step above the widest measured.
        const BOUND: usize = 27 * 64 * 1024;

        let mut totals = Vec::new();
        for turn in [FullTurn::Gated, FullTurn::Ungated, FullTurn::Awaiting] {
            let mut full = FullRun::fullest(turn);
            assert_eq!(full.size(), AGENT_RUN_MATERIALIZED_MAX_BYTES);
            let figures = widest_budget_growth(full.run().loop_state.budget());

            full.approve_the_gates();
            if turn == FullTurn::Awaiting {
                let now = full.now();
                fire_fan_in_deadline(&mut full.state, now).expect("the await times out");
                assert_eq!(
                    full.run().loop_state.tool_results().len(),
                    1,
                    "the await records its table"
                );
            }
            let mut parked = Vec::new();
            for call in full.calls.clone() {
                parked.push(full.park_until_its_trace_is_full(&call));
            }
            parked.extend(Box::pin(full.cancel_the_children()).await);
            full.report_the_children();
            for checkpoint in &parked {
                full.escalate(checkpoint);
            }
            let compensated: Vec<_> = parked
                .iter()
                .map(|checkpoint| full.compensate(checkpoint))
                .collect();
            assert!(!full.run().status.is_terminal(), "{turn:?}");
            let landed = full.size();

            full.compensate(&compensated[0]);
            let further = full.size() - landed;
            let outbox = full_outbox_bytes(full.state.run_mut().expect("the run is held"));
            let children = full.run().loop_state.workflow_invocation_count();
            totals.push((landed + outbox + figures, turn, children, further));
        }

        let widest = totals.iter().map(|(total, ..)| *total).max();
        let widest = widest.expect("three runs were filled");
        assert!(
            widest <= BOUND,
            "a full run's record can reach {widest} bytes, more than {BOUND}; each run's total, \
             turn, children and further compensation: {totals:?}"
        );
    }

    /// A run that has ended, or whose end is already decided, is not failed
    /// for its size: its status and the reason it recorded stand (issue #266).
    #[test]
    fn a_run_already_ending_is_not_failed_for_its_size() {
        let now = AgentTimestampMillis::new(2);
        let cancelled = || AgentRunTerminalReason::CancellationRequested {
            reason: "operator".to_string(),
        };
        for (status, reason) in [
            (AgentRunStatus::Cancelling, None),
            (AgentRunStatus::Cancelling, Some(cancelled())),
            (AgentRunStatus::WaitingForReconciliation, Some(cancelled())),
            (AgentRunStatus::Cancelled, Some(cancelled())),
            (
                AgentRunStatus::Completed,
                Some(AgentRunTerminalReason::ResultAccepted),
            ),
        ] {
            let mut state = small_run_state();
            let run = state.run_mut().expect("the run is held");
            run.status = status;
            run.terminal_reason = reason;
            let before = state.clone();
            assert_eq!(fail_full_run(&mut state, now), Ok(Vec::new()), "{status}");
            assert_eq!(state, before, "{status}");
        }
    }

    /// The call the failure names was never committed, so its slot is used up:
    /// what the run commits as it winds down takes another id. A run that is
    /// already ending uses up nothing more (issue #266).
    #[test]
    fn a_full_runs_failure_uses_up_the_slot_it_names() {
        let now = AgentTimestampMillis::new(2);
        let mut state = small_run_state();
        // A write that is out keeps the run from ending at once.
        let _out = hold_claim_append(&mut state, 0, AgentRunEffectStatus::Ready);
        let slot_of = |state: &AgentRunState| {
            let run = state.run().expect("the run is held");
            (run.loop_state.turn(), run.loop_state.next_effect_slot())
        };
        let (turn, slot) = slot_of(&state);

        fail_full_run(&mut state, now).expect("the run fails");

        let run = state.run().expect("the run is held");
        assert_eq!(run.status, AgentRunStatus::Cancelling);
        let Some(AgentRunTerminalReason::EffectFailed { effect_id, .. }) = &run.terminal_reason
        else {
            panic!("the run failed, got {:?}", run.terminal_reason);
        };
        assert_eq!(
            effect_id,
            &effect_id_for(&state.scope, turn, slot).expect("the effect id derives")
        );
        assert_eq!(slot_of(&state), (turn, slot + 1));

        let before = state.clone();
        assert_eq!(fail_full_run(&mut state, now), Ok(Vec::new()));
        assert_eq!(state, before, "a second failure changes nothing");
    }

    /// The interception door leaves unfinished writes' growth free (issue
    /// #259): the headroom is what the record has left below the bound, less
    /// the decision outbox's bound and less `pending_growth`, and it rises by
    /// that growth once the writes finish.
    #[test]
    fn the_interception_door_holds_pending_growth_back() {
        let mut state = small_run_state();
        let a = hold_claim_append(&mut state, 0, AgentRunEffectStatus::Pending);
        let b = hold_claim_append(&mut state, 1, AgentRunEffectStatus::Pending);
        let run = state.run_mut().expect("the run is held");
        let find = |run: &AgentRun, id: &AgentEffectId| -> AgentRunEffect {
            run.loop_state
                .effects()
                .iter()
                .find(|effect| &effect.effect_id == id)
                .expect("the effect is held")
                .clone()
        };
        let own = run.growth_of(&find(run, &a)) + run.growth_of(&find(run, &b));
        let pending_before = run.pending_growth();
        let size_before = run.materialized_size_bytes();
        assert!(own > 0 && pending_before >= own);
        assert!(
            size_before + AGENT_RUN_DECISION_OUTBOX_MAX_BYTES + pending_before
                < AGENT_RUN_MATERIALIZED_MAX_BYTES
        );
        let before = run.coordination_door_headroom();
        assert_eq!(
            before,
            AGENT_RUN_MATERIALIZED_MAX_BYTES
                - AGENT_RUN_DECISION_OUTBOX_MAX_BYTES
                - size_before
                - pending_before,
            "the door holds the unfinished writes' growth back"
        );

        for id in [&a, &b] {
            run.loop_state
                .effect_mut(id)
                .expect("the write is held")
                .status = AgentRunEffectStatus::Succeeded;
        }
        let size_after = run.materialized_size_bytes();
        assert_eq!(run.pending_growth(), 0, "finished writes hold nothing back");
        assert_eq!(
            run.coordination_door_headroom() - before,
            pending_before - (size_after - size_before),
            "the headroom rises by the held growth, less the bytes the status changes add"
        );
    }

    /// An open goal evaluation's growth holds room against writes: a write
    /// that would fit beside a finished evaluation is refused while the
    /// evaluation is open (issue #259).
    #[test]
    fn an_open_evaluation_holds_room_against_writes() {
        let now = AgentTimestampMillis::new(1);
        let mut state = small_run_state();
        evaluate_goal(
            &mut state,
            small_evaluation(),
            &AgentEffectPolicies::default(),
            now,
        )
        .expect("the command records the evaluation");
        let evaluation = state
            .run()
            .expect("the run is held")
            .loop_state
            .effects()
            .iter()
            .find(|effect| effect.kind() == AgentRunEffectKind::GoalEvaluationCall)
            .expect("the evaluation is held")
            .effect_id
            .clone();
        let growth_of_evaluation = |state: &AgentRunState| {
            let run = state.run().expect("the run is held");
            let effect = run
                .loop_state
                .effects()
                .iter()
                .find(|effect| effect.effect_id == evaluation)
                .expect("the evaluation is held");
            assert!(effect.is_pending());
            run.growth_of(effect)
        };

        let mut step = 0;
        let mut with_a_write = loop {
            assert!(step < 256, "the padding never reached the window");
            hold_claim_append(&mut state, step, AgentRunEffectStatus::Succeeded);
            let mut clone = state.clone();
            hold_claim_append(&mut clone, step + 1_000, AgentRunEffectStatus::Pending);
            let needed = room_needed(&clone);
            // 64 bytes of slack for the evaluation's longer status label.
            if needed - growth_of_evaluation(&clone) + 64 <= WRITES_ROOM_BYTES
                && WRITES_ROOM_BYTES < needed
            {
                break clone;
            }
            assert!(
                needed <= WRITES_ROOM_BYTES,
                "step {step}: the padding passed the window: {needed} bytes"
            );
            step += 1;
        };

        assert!(matches!(
            with_a_write.run().expect("the run is held").check_room(),
            Err(AgentRunError::NoRoom { .. })
        ));
        with_a_write
            .run_mut()
            .expect("the run is held")
            .loop_state
            .effect_mut(&evaluation)
            .expect("the evaluation is held")
            .status = AgentRunEffectStatus::Succeeded;
        assert_eq!(
            with_a_write.run().expect("the run is held").check_room(),
            Ok(()),
            "the write fits beside a finished evaluation"
        );
    }

    /// Each of the three commands trims a receipt list an older build left
    /// over its byte budget, in its own transition and before it checks for
    /// room, dropping the oldest receipt first (issue #259, design test 9).
    #[test]
    fn each_command_trims_a_stored_receipt_list_over_budget() {
        use crate::loop_runtime::{
            AgentMemoryPromotionRecord, AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
        };
        let now = AgentTimestampMillis::new(1);
        let receipts: Vec<AgentMemoryPromotionRecord> = ["older-a", "older-b"]
            .into_iter()
            .map(|id| {
                let effect_id = AgentEffectId::new(id);
                AgentMemoryPromotionRecord {
                    promoted: widest_receipt(&effect_id),
                    effect_id,
                    recorded_at: now,
                }
            })
            .collect();
        // Decoded as an older build that bounded the list only by count
        // stored it: decode keeps it as it is.
        let over_budget = || {
            let mut state = small_run_state();
            let run = state.run.take().expect("the run is held");
            let mut value = serde_json::to_value(&run).expect("the run encodes");
            value["loop_state"]["memory_promotions"] =
                serde_json::to_value(&receipts).expect("the receipts encode");
            let run: AgentRun = serde_json::from_value(value).expect("the run decodes");
            assert_eq!(run.loop_state.memory_promotions(), receipts.as_slice());
            assert!(
                run.loop_state.memory_promotions_bytes() > AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES
            );
            state.run = Some(run);
            state
        };
        type Command = fn(&mut AgentRunState) -> AgentRunResult<()>;
        let commands: [(&str, Command); 3] = [
            ("promote_memory", |state| {
                let promotion = AgentMemoryPromotionRequest {
                    requested_by: small_claim(0).requested_by,
                    ..walk_promotion()
                };
                promote_memory(
                    state,
                    promotion,
                    true,
                    &AgentEffectPolicies::default(),
                    AgentTimestampMillis::new(1),
                )
            }),
            ("append_claim", |state| {
                append_claim(
                    state,
                    small_claim(0),
                    &AgentEffectPolicies::default(),
                    AgentTimestampMillis::new(1),
                )
            }),
            ("evaluate_goal", |state| {
                evaluate_goal(
                    state,
                    small_evaluation(),
                    &AgentEffectPolicies::default(),
                    AgentTimestampMillis::new(1),
                )
            }),
        ];
        for (command, apply) in commands {
            let mut state = over_budget();
            apply(&mut state).unwrap_or_else(|error| panic!("{command}: {error}"));
            let run = state.run().expect("the run is held");
            assert!(
                run.loop_state.memory_promotions_bytes() <= AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
                "{command}: the list is trimmed to its budget"
            );
            assert_eq!(
                run.loop_state.memory_promotions(),
                &receipts[1..],
                "{command}: the oldest receipt is dropped first"
            );
        }
    }

    /// A small run holding one claim append parked behind its reconciliation
    /// checkpoint, and that checkpoint's id.
    fn parked_claim_append() -> (AgentRunState, HumanCheckpointId) {
        let now = AgentTimestampMillis::new(1);
        let policies = AgentEffectPolicies::default();
        let mut state = small_run_state();
        append_claim(&mut state, small_claim(0), &policies, now)
            .expect("the command records the append");
        let effect = state
            .run()
            .expect("the run is held")
            .loop_state
            .effects()
            .iter()
            .find(|effect| effect.kind() == AgentRunEffectKind::ClaimAppendCall)
            .expect("the append is held")
            .clone();
        park_effect(state, &effect)
    }

    /// Sends `effect` and answers it `Indeterminate`, returning the state and
    /// the reconciliation checkpoint the park opens.
    fn park_effect(
        mut state: AgentRunState,
        effect: &AgentRunEffect,
    ) -> (AgentRunState, HumanCheckpointId) {
        let now = AgentTimestampMillis::new(1);
        state
            .run_mut()
            .expect("the run is held")
            .loop_state
            .effect_mut(&effect.effect_id)
            .expect("the effect is held")
            .mark_ready(now);
        record_effect_result(
            &mut state,
            &effect.effect_id,
            effect.generation,
            1,
            0,
            AgentRunEffectOutcome::indeterminate("outcome-unknown", "the call did not answer"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            now,
        )
        .expect("the park records");
        let checkpoint = state
            .run()
            .expect("the run is held")
            .loop_state
            .open_checkpoints()
            .iter()
            .find(|checkpoint| {
                checkpoint.bound_effect.effect_id == effect.effect_id
                    && checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
            })
            .expect("the park opens its checkpoint")
            .checkpoint_id
            .clone();
        (state, checkpoint)
    }

    /// Submits a person's escalation of `checkpoint` under `key`.
    fn escalate(
        state: &mut AgentRunState,
        checkpoint: &HumanCheckpointId,
        key: AgentOperationId,
    ) -> AgentRunResult<()> {
        resolve_checkpoint(
            state,
            checkpoint,
            control_principal(),
            AgentCheckpointDecision::Reconciliation(
                crate::checkpoints::AgentReconciliationDecision::Escalate,
            ),
            key,
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            AgentTimestampMillis::new(2),
        )
    }

    /// Pads `state` with finished claim appends until one more escalation of
    /// `checkpoint` under `key` would leave no room, measuring what one adds
    /// on a copy where it fits; asserts the padded run itself has room.
    fn pad_until_an_escalation_would_not_fit(
        state: &AgentRunState,
        checkpoint: &HumanCheckpointId,
        key: &AgentOperationId,
    ) -> AgentRunState {
        let mut escalated = state.clone();
        escalate(&mut escalated, checkpoint, key.clone()).expect("the escalation fits a small run");
        let adds = room_needed(&escalated) - room_needed(state);
        assert!(adds > 0, "an escalation adds to what the room check counts");
        let mut padded = state.clone();
        let mut step = 1;
        while room_needed(&padded) + adds <= WRITES_ROOM_BYTES {
            assert!(step < 256, "the padding never filled the room");
            hold_claim_append(&mut padded, step, AgentRunEffectStatus::Succeeded);
            step += 1;
        }
        assert!(
            room_needed(&padded) <= WRITES_ROOM_BYTES,
            "the padded run itself has room: {} bytes",
            room_needed(&padded)
        );
        padded
    }

    /// A person's escalation of a write's reconciliation checkpoint is checked
    /// for room after it is applied, and refused `run-state-no-room` when it
    /// leaves none (issue #259, Amendment A7). A decision that confirms the
    /// write is never checked. The refusal is asserted by its code alone: the
    /// free function has already applied the escalation when the check
    /// refuses it, and the entity commits only a transition that succeeds.
    #[test]
    fn an_escalation_on_a_writes_checkpoint_is_refused_when_it_leaves_no_room() {
        let (state, checkpoint) = parked_claim_append();
        let key = escaped_decision_key(AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES);
        let padded = pad_until_an_escalation_would_not_fit(&state, &checkpoint, &key);

        let error = escalate(&mut padded.clone(), &checkpoint, key.clone())
            .expect_err("the escalation leaves no room");
        assert_eq!(error.code(), "run-state-no-room");

        let mut confirmed = padded.clone();
        resolve_checkpoint(
            &mut confirmed,
            &checkpoint,
            control_principal(),
            AgentCheckpointDecision::Reconciliation(
                crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted,
            ),
            key,
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            AgentTimestampMillis::new(2),
        )
        .expect("a confirmation is not checked for room");
        assert!(
            confirmed
                .run()
                .expect("the run is held")
                .loop_state
                .open_checkpoints()
                .iter()
                .all(|held| held.checkpoint_id != checkpoint),
            "the confirmation resolved the checkpoint"
        );
    }

    /// An escalation of a checkpoint bound to anything but a memory write or
    /// a goal evaluation is not checked for room (issue #259, Amendment A7):
    /// a parked tool call's escalation is applied on a run padded as full as
    /// the refused write's.
    #[test]
    fn an_escalation_on_a_tool_calls_checkpoint_is_not_checked_for_room() {
        let now = AgentTimestampMillis::new(1);
        let mut state = small_run_state();
        let scope = state.scope.clone();
        let run = state.run_mut().expect("the run is held");
        let tool = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            run.loop_state.next_effect_slot(),
            AgentRunEffectRequest::Tool {
                call: Box::new(
                    AgentToolCallRequest::new(
                        AgentToolCallId::new("call-1").expect("the call id is valid"),
                        AgentToolId::new("charge-card").expect("the tool id is valid"),
                        serde_json::json!({}),
                    )
                    .expect("the call is bounded"),
                ),
            },
            &AgentEffectSpec::non_idempotent(),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the effect derives");
        run.loop_state
            .record_effect(tool.clone())
            .expect("the tool call records");
        let (state, checkpoint) = park_effect(state, &tool);
        let key = escaped_decision_key(AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES);
        let mut padded = pad_until_an_escalation_would_not_fit(&state, &checkpoint, &key);

        escalate(&mut padded, &checkpoint, key).expect("a tool call's escalation is applied");
        let escalated = padded
            .run()
            .expect("the run is held")
            .loop_state
            .open_checkpoints()
            .iter()
            .find(|held| held.checkpoint_id == checkpoint)
            .expect("the checkpoint stays open")
            .status;
        assert_eq!(escalated, AgentCheckpointStatus::Escalated);
        assert!(
            room_needed(&padded) > WRITES_ROOM_BYTES,
            "the escalation was applied past the room"
        );
    }

    /// The sharded factory's per-entity builder installs the settings'
    /// observability wiring onto the hosted run's inner store — both the
    /// metrics recorder and the decision sink — so a clustered run measures its
    /// transitions and records its decisions exactly as a directly-driven one
    /// does. `Describe` never makes a decision, so the sink half is proven here
    /// rather than through the sharded actor.
    #[test]
    fn a_hosted_run_is_wired_with_the_settings_metrics_and_decision_sink() {
        use std::sync::Arc;

        use rakka_core::{InMemoryMetricsRecorder, MetricsRecorder};
        use rakka_persistence::InMemoryDurableStateStore;

        use crate::effect::InMemoryAgentRunEffectSink;
        use crate::observability::InMemoryAgentDecisionEventSink;

        let recorder = Arc::new(InMemoryMetricsRecorder::new());
        let metrics: Arc<dyn MetricsRecorder> = recorder.clone();
        let sink: Arc<dyn AgentDecisionEventSink> = Arc::new(InMemoryAgentDecisionEventSink::new());
        let settings = AgentRunEntityShardingSettings::new(agent_run_entity_type_key())
            .with_metrics(metrics.clone())
            .with_decision_events(sink)
            .with_decision_event_vocabulary(AgentDecisionEventVocabulary::Version2);

        let scope = AgentRunScope::new(
            TenantId::new("acme"),
            AgentId::new("support-agent").expect("the agent id is valid"),
            AgentRunId::new("run-1").expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let mut entity = build_hosted_run_entity(
            &settings,
            &scope.entity_id(),
            InMemoryDurableStateStore::<AgentRunState>::new(),
            InMemoryAgentRunEffectSink::new(),
            AgentExchangeRouter::new(),
        );
        let inner = entity.store().expect("the entity id is valid");
        assert!(
            inner.decisions.is_some(),
            "the settings' decision sink is wired onto the hosted run"
        );
        assert_eq!(
            *inner.host.participant_mut(),
            AgentRunParticipant {
                decisions: Some(AgentDecisionEventVocabulary::Version2)
            },
            "the settings' vocabulary reaches the participant the host seals with"
        );
        assert!(
            Arc::ptr_eq(&inner.metrics, &metrics),
            "the settings' recorder is wired onto the hosted run, not the no-op default"
        );

        // An unwired deployment records nothing: no decision sink, and the
        // recorder is not the one the wired run carried.
        let bare = AgentRunEntityShardingSettings::new(agent_run_entity_type_key());
        let mut unwired = build_hosted_run_entity(
            &bare,
            &scope.entity_id(),
            InMemoryDurableStateStore::<AgentRunState>::new(),
            InMemoryAgentRunEffectSink::new(),
            AgentExchangeRouter::new(),
        );
        let unwired = unwired.store().expect("the entity id is valid");
        assert!(
            unwired.decisions.is_none(),
            "an unwired deployment records no decision events"
        );
        assert_eq!(
            *unwired.host.participant_mut(),
            AgentRunParticipant::default(),
            "an unwired participant discards what its transitions queue"
        );
        assert!(
            !Arc::ptr_eq(&unwired.metrics, &metrics),
            "an unwired deployment measures through the no-op default"
        );
    }

    /// The participant commits queued decisions only once a sink is wired,
    /// under the store's vocabulary, whichever builder ran first.
    #[test]
    fn the_run_participant_follows_the_sink_and_the_vocabulary_in_either_order() {
        use std::sync::Arc;

        use rakka_persistence::InMemoryDurableStateStore;

        use crate::effect::InMemoryAgentRunEffectSink;
        use crate::observability::InMemoryAgentDecisionEventSink;

        let (scope, _) = segment_mark_fixture();
        let store = || {
            AgentRunEntityStore::new(
                scope.clone(),
                InMemoryDurableStateStore::<AgentRunState>::new(),
                InMemoryAgentRunEffectSink::new(),
            )
        };
        let sink = || -> Arc<dyn AgentDecisionEventSink> {
            Arc::new(InMemoryAgentDecisionEventSink::new())
        };
        let wired = AgentRunParticipant {
            decisions: Some(AgentDecisionEventVocabulary::Version2),
        };

        let mut sink_first = store()
            .with_decision_events(sink())
            .with_decision_event_vocabulary(AgentDecisionEventVocabulary::Version2);
        assert_eq!(*sink_first.host.participant_mut(), wired);
        let mut vocabulary_first = store()
            .with_decision_event_vocabulary(AgentDecisionEventVocabulary::Version2)
            .with_decision_events(sink());
        assert_eq!(*vocabulary_first.host.participant_mut(), wired);

        let mut vocabulary_only =
            store().with_decision_event_vocabulary(AgentDecisionEventVocabulary::Version2);
        assert_eq!(
            *vocabulary_only.host.participant_mut(),
            AgentRunParticipant::default(),
            "a vocabulary without a sink records nothing"
        );
        let mut sink_only = store().with_decision_events(sink());
        assert_eq!(
            *sink_only.host.participant_mut(),
            AgentRunParticipant {
                decisions: Some(AgentDecisionEventVocabulary::Version1)
            },
            "a sink alone writes the default vocabulary"
        );
    }

    /// An accepted resolution contradicting a locally settled failure
    /// corrects the record instead of being absorbed: the task's durable
    /// acceptance is where responsibility actually went. On a live run the
    /// source terminalizes `HandedOff`; on an already-terminal run the cell
    /// alone is corrected and the terminal state stands; a genuine duplicate
    /// — the cell already accepted — still absorbs idempotently.
    #[test]
    fn a_contradicted_accepted_resolution_corrects_the_settled_cell() {
        use crate::coordination::{AgentHandoffCell, AgentHandoffRecord, AgentHandoffStatus};

        let now = AgentTimestampMillis::new(10);
        let scope = AgentRunScope::new(
            TenantId::new("acme"),
            AgentId::new("support-agent").expect("the agent id is valid"),
            AgentRunId::new("ticket-1-gen-1").expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let task = AgentTaskId::new("ticket-1").expect("the task id is valid");
        let task_scope = AgentTaskScope::new(scope.tenant().clone(), task.clone())
            .expect("the task scope is valid");
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("resolve-ticket").expect("the definition id is valid"),
            "The correction fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let handoff_id =
            crate::coordination::handoff_id_for(&scope, 1, 0).expect("the handoff id derives");
        let record = AgentHandoffRecord {
            handoff: handoff_id.clone(),
            goal: None,
            task: task.clone(),
            source_run: scope.clone(),
            source_generation: AgentAssignmentGeneration::new(1),
            requested_skill: crate::AgentCapabilityId::new("billing")
                .expect("the skill id is valid"),
            resolved: crate::delegation::AgentDelegationTarget::new(
                AgentId::new("billing-agent").expect("the agent id is valid"),
                AgentTaskDefinitionId::new("resolve-ticket").expect("the definition id is valid"),
            ),
            reason: "needs billing authority".to_string(),
            policy_revision: AgentRevisionNumber::INITIAL,
            definition_revision: AgentRevisionNumber::INITIAL,
            settings_revision: AgentRevisionNumber::INITIAL,
            context: Vec::new(),
            a2a_message_id: handoff_id.as_str().to_string(),
            deduplication_key: handoff_id.as_str().to_string(),
            turn: 1,
            slot: 0,
            effect: AgentEffectId::new("effect-1"),
            call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
            telemetry: Default::default(),
            created_at: now,
        };
        let build_state = |status: AgentRunStatus,
                           terminal_reason: Option<AgentRunTerminalReason>,
                           cell_status: AgentHandoffStatus| {
            let budget = AgentRunBudget::allocate(
                crate::budget::AgentBudgetGrant::from_ceilings(&definition.budgets),
                now,
            );
            let mut loop_state = AgentLoopState::started(
                task.clone(),
                None,
                AgentRevisionNumber::INITIAL,
                AgentRevisionNumber::INITIAL,
                definition.version,
                budget,
            );
            let mut cell = AgentHandoffCell::pending(Box::new(record.clone()));
            cell.status = cell_status;
            cell.settled_at = Some(now);
            loop_state.record_handoff(cell);
            let mut state = AgentRunState::unassigned(scope.clone(), now);
            state.run = Some(AgentRun {
                binding: AgentRunBinding::new(scope.clone(), task.clone()),
                generation: AgentAssignmentGeneration::new(1),
                definition: definition.clone(),
                input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                    .expect("the input is inline-bounded"),
                status,
                loop_state,
                terminal_at: terminal_reason.as_ref().map(|_| now),
                terminal_reason,
                settlement: AgentRunSettlementStatus::Owed,
                accepted_at: now,
            });
            state
        };
        let operation_id =
            crate::coordination::handoff_result_operation_id(scope.tenant(), &handoff_id)
                .expect("the operation id derives");
        let target_run = AgentRunId::new("ticket-1-gen-2").expect("the run id is valid");
        let notice = crate::task::AgentHandoffResultNotice {
            task: task_scope.clone(),
            handoff: handoff_id.clone(),
            resolution: crate::task::AgentHandoffResolutionNotice::Accepted {
                target_run: target_run.clone(),
                generation: AgentAssignmentGeneration::new(2),
            },
        };
        let envelope = AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::HandoffResult,
            AgentEntityAddress::Task(task_scope),
            AgentEntityAddress::Run(scope.clone()),
            AgentExchangePayload::encode(crate::task::AGENT_HANDOFF_RESULT_PAYLOAD_TYPE, &notice)
                .expect("the payload encodes"),
            rakka_agent_workflow::AgentCorrelationId::new(operation_id.as_str()),
            now,
        )
        .expect("the envelope builds");

        // A live run whose cell settled under a local failure: the
        // acceptance applies as a first resolution would, and the source
        // terminalizes `HandedOff` instead of spending budget on a task it
        // no longer owns.
        let mut live = build_state(
            AgentRunStatus::Running,
            None,
            AgentHandoffStatus::Failed {
                code: "run-winding-down".to_string(),
                reason: None,
            },
        );
        let result = accept_handoff_result(&mut live, &envelope, now);
        assert!(result.is_accepted(), "the correction settles the exchange");
        let run = live.run().expect("the run survives");
        assert!(
            matches!(
                run.loop_state.handoff().expect("the cell survives").status,
                AgentHandoffStatus::Accepted { .. }
            ),
            "the cell is corrected to the durable acceptance"
        );
        assert!(
            matches!(
                run.terminal_reason,
                Some(AgentRunTerminalReason::HandedOff { .. })
            ),
            "responsibility durably moved, so the source hands off"
        );
        assert_eq!(run.status, AgentRunStatus::HandedOff);

        // An already-terminal run: the terminal state is history and stands,
        // but the cell is corrected so the views carry the durable truth.
        let mut terminal = build_state(
            AgentRunStatus::Cancelled,
            Some(AgentRunTerminalReason::CancellationRequested {
                reason: "cancelled".to_string(),
            }),
            AgentHandoffStatus::Failed {
                code: "run-winding-down".to_string(),
                reason: None,
            },
        );
        let result = accept_handoff_result(&mut terminal, &envelope, now);
        assert!(result.is_accepted(), "the correction settles the exchange");
        let run = terminal.run().expect("the run survives");
        assert!(
            matches!(
                run.loop_state.handoff().expect("the cell survives").status,
                AgentHandoffStatus::Accepted { .. }
            ),
            "the cell is corrected to the durable acceptance"
        );
        assert_eq!(run.status, AgentRunStatus::Cancelled, "history stands");
        assert!(matches!(
            run.terminal_reason,
            Some(AgentRunTerminalReason::CancellationRequested { .. })
        ));

        // A genuine duplicate absorbs idempotently: an accepted cell keeps
        // its resolution untouched.
        let mut duplicate = build_state(
            AgentRunStatus::HandedOff,
            Some(AgentRunTerminalReason::HandedOff {
                handoff: handoff_id.clone(),
                target: AgentId::new("billing-agent").expect("the agent id is valid"),
            }),
            AgentHandoffStatus::Accepted {
                target_run,
                generation: AgentAssignmentGeneration::new(2),
            },
        );
        let result = accept_handoff_result(&mut duplicate, &envelope, now);
        assert!(result.is_accepted(), "the duplicate answers idempotently");
        assert_eq!(
            duplicate.run().expect("the run survives").status,
            AgentRunStatus::HandedOff
        );
    }

    /// A run whose handoff cell holds its send: the shape every issue #106
    /// proof starts from. The run serves `ticket-1` as generation 1, its turn
    /// rests `AwaitingTools` on the send, and the send's three attempts are
    /// reserved, exactly as the turn that committed it left them.
    struct HandoffSendFixture {
        state: AgentRunState,
        scope: AgentRunScope,
        task: AgentTaskId,
        effect_id: AgentEffectId,
        generation: AgentEffectGeneration,
        handoff: crate::identity::AgentHandoffId,
        now: AgentTimestampMillis,
    }

    impl HandoffSendFixture {
        fn run(&self) -> &AgentRun {
            self.state.run().expect("the run exists")
        }

        fn send(&self) -> &AgentRunEffect {
            self.run()
                .loop_state
                .effects()
                .iter()
                .find(|effect| effect.effect_id == self.effect_id)
                .expect("the send is held")
        }

        fn cell(&self) -> &crate::coordination::AgentHandoffCell {
            self.run().loop_state.handoff().expect("the cell is held")
        }

        fn checkpoint_id(&self) -> HumanCheckpointId {
            AgentCheckpoint::id_for_effect(
                &self.effect_id,
                self.generation,
                AgentCheckpointKind::IndeterminateEffectReconciliation,
            )
        }

        /// Records the terminal reason an accepted handoff result leaves.
        fn hand_off(&mut self) {
            let handoff = self.handoff.clone();
            self.state
                .run_mut()
                .expect("the run exists")
                .terminal_reason = Some(AgentRunTerminalReason::HandedOff {
                handoff,
                target: AgentId::new("billing-agent").expect("the agent id is valid"),
            });
        }

        /// Records the result the dispatcher returns once the executor's
        /// probe has failed on every attempt: a spent budget.
        fn exhaust(&mut self, policies: &AgentEffectPolicies) -> AgentRunResult<()> {
            self.exhaust_with(
                3,
                AgentRunEffectOutcome::exhausted(
                    "a2a-handoff-attempt-failed",
                    "the probe could not read the task's handoff record",
                ),
                policies,
            )
        }

        /// Records a spent budget the dispatcher reports on `attempt`.
        fn exhaust_with(
            &mut self,
            attempt: u32,
            outcome: AgentRunEffectOutcome,
            policies: &AgentEffectPolicies,
        ) -> AgentRunResult<()> {
            let (effect_id, generation, now) = (self.effect_id.clone(), self.generation, self.now);
            record_effect_result(
                &mut self.state,
                &effect_id,
                generation,
                attempt,
                0,
                outcome,
                &AgentSchemaPolicy::default(),
                policies,
                now,
            )
        }

        /// The handoff-result exchange the task owes this run.
        fn notice(
            &self,
            resolution: crate::task::AgentHandoffResolutionNotice,
        ) -> AgentExchangeEnvelope {
            let task_scope = AgentTaskScope::new(self.scope.tenant().clone(), self.task.clone())
                .expect("the task scope is valid");
            let operation_id = crate::coordination::handoff_result_operation_id(
                self.scope.tenant(),
                &self.handoff,
            )
            .expect("the operation id derives");
            let notice = crate::task::AgentHandoffResultNotice {
                task: task_scope.clone(),
                handoff: self.handoff.clone(),
                resolution,
            };
            AgentExchangeEnvelope::new(
                operation_id.clone(),
                AgentExchangeKind::HandoffResult,
                AgentEntityAddress::Task(task_scope),
                AgentEntityAddress::Run(self.scope.clone()),
                AgentExchangePayload::encode(
                    crate::task::AGENT_HANDOFF_RESULT_PAYLOAD_TYPE,
                    &notice,
                )
                .expect("the payload encodes"),
                rakka_agent_workflow::AgentCorrelationId::new(operation_id.as_str()),
                self.now,
            )
            .expect("the envelope builds")
        }
    }

    fn handoff_send_fixture(
        status: AgentRunStatus,
        cell_status: AgentHandoffStatus,
        effect_status: AgentRunEffectStatus,
    ) -> HandoffSendFixture {
        use crate::coordination::{AgentHandoffCell, AgentHandoffRecord};

        let now = AgentTimestampMillis::new(10);
        let scope = AgentRunScope::new(
            TenantId::new("acme"),
            AgentId::new("support-agent").expect("the agent id is valid"),
            AgentRunId::new("ticket-1-gen-1").expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let task = AgentTaskId::new("ticket-1").expect("the task id is valid");
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("resolve-ticket").expect("the definition id is valid"),
            "The handoff-park fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let budget = AgentRunBudget::allocate(
            crate::budget::AgentBudgetGrant::from_ceilings(&definition.budgets),
            now,
        );
        let mut loop_state = AgentLoopState::started(
            task.clone(),
            None,
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            definition.version,
            budget,
        );
        let turn = loop_state.turn();
        let effect_id = effect_id_for(&scope, turn, 0).expect("the effect id derives");
        let handoff =
            crate::coordination::handoff_id_for(&scope, turn, 0).expect("the handoff id derives");
        let record = AgentHandoffRecord {
            handoff: handoff.clone(),
            goal: None,
            task: task.clone(),
            source_run: scope.clone(),
            source_generation: AgentAssignmentGeneration::new(1),
            requested_skill: crate::AgentCapabilityId::new("billing")
                .expect("the skill id is valid"),
            resolved: crate::delegation::AgentDelegationTarget::new(
                AgentId::new("billing-agent").expect("the agent id is valid"),
                AgentTaskDefinitionId::new("resolve-ticket").expect("the definition id is valid"),
            ),
            reason: "needs billing authority".to_string(),
            policy_revision: AgentRevisionNumber::INITIAL,
            definition_revision: AgentRevisionNumber::INITIAL,
            settings_revision: AgentRevisionNumber::INITIAL,
            context: Vec::new(),
            a2a_message_id: handoff.as_str().to_string(),
            deduplication_key: handoff.as_str().to_string(),
            turn,
            slot: 0,
            effect: effect_id.clone(),
            call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
            telemetry: Default::default(),
            created_at: now,
        };
        let spec = AgentEffectSpec::idempotent(3).expect("the spec is valid");
        let mut effect = AgentRunEffect::new(
            &scope,
            turn,
            0,
            AgentRunEffectRequest::A2aHandoff {
                handoff: Box::new(record.clone()),
            },
            &spec,
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the send derives");
        effect.status = effect_status;
        let generation = effect.generation;
        let held_uncounted = loop_state.attempts_held_uncounted();
        loop_state
            .budget_mut()
            .reserve_attempts(spec.max_attempts, held_uncounted)
            .expect("the send's attempts are affordable");
        loop_state.record_effect(effect).expect("the send records");
        let mut cell = AgentHandoffCell::pending(Box::new(record));
        if cell_status.is_settled() {
            cell.settled_at = Some(now);
        }
        cell.status = cell_status;
        loop_state.record_handoff(cell);
        loop_state.set_phase(AgentLoopPhase::AwaitingTools);
        let mut state = AgentRunState::unassigned(scope.clone(), now);
        state.run = Some(AgentRun {
            binding: AgentRunBinding::new(scope.clone(), task.clone()),
            generation: AgentAssignmentGeneration::new(1),
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            status,
            loop_state,
            terminal_reason: None,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: now,
            terminal_at: None,
        });
        HandoffSendFixture {
            state,
            scope,
            task,
            effect_id,
            generation,
            handoff,
            now,
        }
    }

    /// A deployment SLA: escalate a minute after opening, to `on-call`.
    fn sla_policies() -> AgentEffectPolicies {
        AgentEffectPolicies::default().with_checkpoint_sla(crate::checkpoints::AgentCheckpointSla {
            due_after_ms: Some(60_000),
            expire_after_ms: Some(120_000),
            escalation_target: Some("on-call".to_string()),
        })
    }

    /// Issue #106, Ask 1: an exhausted handoff send parks behind the same
    /// reconciliation checkpoint an ambiguous outcome opens: the same id,
    /// summary, decision set, record surface, and SLA.
    #[test]
    fn an_exhausted_handoff_send_parks_behind_its_reconciliation_checkpoint() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust(&sla_policies())
            .expect("the exhausted result records");

        assert_eq!(fx.run().status, AgentRunStatus::WaitingForReconciliation);
        assert_eq!(fx.send().status, AgentRunEffectStatus::Indeterminate);
        assert!(
            matches!(fx.cell().status, AgentHandoffStatus::Pending),
            "the cell still holds the fence"
        );
        let open = fx.run().loop_state.open_checkpoints();
        assert_eq!(open.len(), 1, "the park carries its checkpoint: {open:?}");
        let checkpoint = &open[0];
        assert_eq!(checkpoint.checkpoint_id, fx.checkpoint_id());
        assert_eq!(
            checkpoint.kind,
            AgentCheckpointKind::IndeterminateEffectReconciliation
        );
        assert_eq!(checkpoint.bound_effect.effect_id, fx.effect_id);
        assert_eq!(checkpoint.bound_effect.generation, fx.generation);
        assert_eq!(checkpoint.scope, fx.scope);
        assert_eq!(checkpoint.task, Some(fx.task.clone()));
        assert_eq!(
            checkpoint.summary,
            "Reconcile indeterminate effect on turn 1"
        );
        assert_eq!(
            checkpoint.allowed_decisions.len(),
            5,
            "the five default reconciliation decisions"
        );
        assert_eq!(
            checkpoint.due_at,
            Some(AgentTimestampMillis::new(fx.now.as_millis() + 60_000))
        );
        assert_eq!(
            checkpoint.expires_at, None,
            "a reconciliation checkpoint never hard-expires"
        );
    }

    /// The SLA the brief found silent: the park's checkpoint escalates at its
    /// due date, and the run keeps waiting for a decision.
    #[test]
    fn a_parked_handoff_sends_checkpoint_escalates_on_its_sla() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust(&sla_policies())
            .expect("the exhausted result records");

        let due = AgentTimestampMillis::new(fx.now.as_millis() + 60_000);
        fire_checkpoint_timers(&mut fx.state, due).expect("the timers fire");

        assert_eq!(fx.run().status, AgentRunStatus::WaitingForReconciliation);
        let open = fx.run().loop_state.open_checkpoints();
        assert_eq!(open.len(), 1, "an escalation keeps the wait: {open:?}");
        assert_eq!(
            open[0].status,
            crate::checkpoints::AgentCheckpointStatus::Escalated
        );
        assert_eq!(fx.send().status, AgentRunEffectStatus::Indeterminate);
    }

    /// Issue #106: a send result that arrives after the task's handoff result
    /// settled the cell proves nothing new. The task's record says the send
    /// executed, so it settles `Succeeded` whatever the dispatcher reported,
    /// and nothing parks.
    #[test]
    fn a_send_result_after_an_accepted_notice_settles_the_send_executed() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Cancelling,
            AgentHandoffStatus::Accepted {
                target_run: AgentRunId::new("ticket-1-gen-2").expect("the run id is valid"),
                generation: AgentAssignmentGeneration::new(2),
            },
            AgentRunEffectStatus::Ready,
        );
        fx.hand_off();
        fx.exhaust(&AgentEffectPolicies::default())
            .expect("the exhausted result records");

        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
        assert_eq!(fx.run().status, AgentRunStatus::HandedOff);
    }

    #[test]
    fn a_send_result_after_a_refused_notice_settles_the_send_executed() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Refused {
                code: "agent-not-instantiated".to_string(),
            },
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust(&AgentEffectPolicies::default())
            .expect("the exhausted result records");

        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
        assert_eq!(fx.run().status, AgentRunStatus::Running);
        assert_eq!(
            fx.run().loop_state.phase(),
            AgentLoopPhase::RecordingTurn,
            "the turn rests and the run resumes"
        );
        assert!(fx.run().terminal_reason.is_none());
    }

    /// The same holds for an unknown outcome: a refusal the task already
    /// recorded proves the send reached it.
    #[test]
    fn an_ambiguous_send_result_after_a_refused_notice_parks_nothing() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Refused {
                code: "agent-not-instantiated".to_string(),
            },
            AgentRunEffectStatus::Ready,
        );
        let (effect_id, generation, now) = (fx.effect_id.clone(), fx.generation, fx.now);
        record_effect_result(
            &mut fx.state,
            &effect_id,
            generation,
            1,
            0,
            AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-send"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            now,
        )
        .expect("the ambiguous result records");

        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
        assert_eq!(fx.run().status, AgentRunStatus::Running);
    }

    /// A run whose handoff send parked on exhaustion, behind its checkpoint.
    fn parked() -> HandoffSendFixture {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust(&AgentEffectPolicies::default())
            .expect("the exhausted result records");
        assert_eq!(
            fx.run().loop_state.open_checkpoints().len(),
            1,
            "the park carries its checkpoint"
        );
        fx
    }

    fn accepted() -> crate::task::AgentHandoffResolutionNotice {
        crate::task::AgentHandoffResolutionNotice::Accepted {
            target_run: AgentRunId::new("ticket-1-gen-2").expect("the run id is valid"),
            generation: AgentAssignmentGeneration::new(2),
        }
    }

    fn refused() -> crate::task::AgentHandoffResolutionNotice {
        crate::task::AgentHandoffResolutionNotice::Refused {
            code: "agent-not-instantiated".to_string(),
        }
    }

    fn operator() -> PrincipalRef {
        PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "operator".to_string(),
            display_name: None,
        }
    }

    fn decision_key(discriminator: &str) -> crate::AgentOperationId {
        crate::AgentOperationId::new(
            crate::AgentOperationKind::CheckpointResolution,
            ["acme", "support-agent", discriminator],
        )
        .expect("the decision key derives")
    }

    fn reconcile(
        decision: crate::checkpoints::AgentReconciliationDecision,
    ) -> AgentCheckpointDecision {
        AgentCheckpointDecision::Reconciliation(decision)
    }

    /// An ended run answers only a checkpoint bound to an effect outside the
    /// turn. An approval checkpoint a failed run left open on a tool effect is
    /// refused `run-terminal` before the checkpoint is read, and nothing moves.
    #[test]
    fn resolve_checkpoint_refuses_an_ended_runs_checkpoint_on_another_kind() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Failed,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        let now = fx.now;
        let scope = fx.scope.clone();
        let run = fx.state.run_mut().expect("the run exists");
        let tool = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            1,
            AgentRunEffectRequest::Tool {
                call: Box::new(
                    AgentToolCallRequest::new(
                        AgentToolCallId::new("call-2").expect("the call id is valid"),
                        AgentToolId::new("charge-card").expect("the tool id is valid"),
                        serde_json::json!({}),
                    )
                    .expect("the call is bounded"),
                ),
            },
            &AgentEffectSpec::non_idempotent().with_checkpoint_required(),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the tool effect derives");
        let checkpoint = AgentCheckpoint::open(
            AgentCheckpoint::id_for_effect(
                &tool.effect_id,
                tool.generation,
                AgentCheckpointKind::Approval,
            ),
            AgentCheckpointKind::Approval,
            scope,
            &tool,
            "charge the card",
            operator(),
            now,
        )
        .expect("the checkpoint opens");
        let checkpoint_id = checkpoint.checkpoint_id.clone();
        run.loop_state
            .record_effect(tool)
            .expect("the tool records");
        run.loop_state
            .record_checkpoint(checkpoint)
            .expect("the checkpoint records");
        let before = fx.state.clone();

        let error = resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            AgentCheckpointDecision::Approval(crate::checkpoints::AgentApprovalDecision::Approve {
                credential_binding: None,
                expires_at: AgentTimestampMillis::new(10_000_000),
                allowed_use_count: 1,
            }),
            decision_key("approve"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            now,
        )
        .expect_err("an ended run refuses a checkpoint on another kind");
        assert!(matches!(
            error,
            AgentRunError::Terminal {
                status: AgentRunStatus::Failed
            }
        ));
        assert_eq!(fx.state, before, "a refused decision changes nothing");
    }

    /// A checkpoint decision key of `bytes` bytes exactly.
    fn decision_key_of_bytes(bytes: usize) -> crate::AgentOperationId {
        let base =
            crate::AgentOperationId::new(crate::AgentOperationKind::CheckpointResolution, ["k"])
                .expect("the base derives")
                .as_str()
                .len();
        let mut segments = vec!["k".to_string()];
        let mut remaining = bytes - base;
        while remaining > 0 {
            let take = if remaining > 201 { 100 } else { remaining - 1 };
            segments.push("x".repeat(take));
            remaining -= take + 1;
        }
        let key =
            crate::AgentOperationId::new(crate::AgentOperationKind::CheckpointResolution, segments)
                .expect("the key derives");
        assert_eq!(key.as_str().len(), bytes);
        key
    }

    /// Amendment A3: a decision key past 1,024 bytes is refused before anything
    /// is recorded; one of exactly 1,024 is applied.
    #[test]
    fn a_checkpoint_decision_key_past_its_byte_bound_is_refused() {
        let policy = AgentSchemaPolicy::default();
        let policies = AgentEffectPolicies::default();

        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        let before = fx.state.clone();
        let error = resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(crate::checkpoints::AgentReconciliationDecision::AbandonAndFail),
            decision_key_of_bytes(AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES + 1),
            &policy,
            &policies,
            fx.now,
        )
        .expect_err("an over-long key is refused");
        assert_eq!(error.code(), "run-checkpoint-operation-id-too-long");
        assert_eq!(fx.state, before, "a refused decision changes nothing");

        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(crate::checkpoints::AgentReconciliationDecision::AbandonAndFail),
            decision_key_of_bytes(AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES),
            &policy,
            &policies,
            fx.now,
        )
        .expect("a key at the bound is applied");
        assert_eq!(fx.run().status, AgentRunStatus::Failed);
    }

    /// Amendment A6: the helper holds a string to its bound as it serializes.
    #[test]
    fn bounded_escaped_holds_a_string_to_its_bound_as_it_serializes() {
        let held = |value: String| bounded_escaped(value, 512);
        assert_eq!(held("a".repeat(600)), "a".repeat(512));
        assert_eq!(held("\"".repeat(600)), "\"".repeat(256));
        assert_eq!(held("\u{1}".repeat(600)).chars().count(), 85);
        assert_eq!(held("a".repeat(512)), "a".repeat(512));
        // A multi-byte character is never split.
        let held = held("é".repeat(400));
        assert_eq!(held.chars().count(), 256);
    }

    /// Amendment A6: an effect's stored code is held to 512 bytes of its JSON
    /// escape, not 512 raw bytes.
    #[test]
    fn a_stored_error_code_is_held_by_its_escaped_size() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust_with(
            1,
            AgentRunEffectOutcome::failed("\"".repeat(600), "the dispatcher failed"),
            &AgentEffectPolicies::default(),
        )
        .expect("the failure records");
        let code = fx
            .send()
            .last_error_code
            .clone()
            .expect("the code is stored");
        assert_eq!(code, "\"".repeat(256));
    }

    /// An approval checkpoint a failed run left open on a tool effect, with a
    /// hard expiry, is never acted on by a timer on the ended run: expiring it
    /// would fail an effect of a run that already ended. The checkpoint stays
    /// waiting and the effect keeps its status.
    #[test]
    fn timers_leave_an_ended_runs_other_checkpoints_alone() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Failed,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        let now = fx.now;
        let scope = fx.scope.clone();
        let run = fx.state.run_mut().expect("the run exists");
        let tool = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            1,
            AgentRunEffectRequest::Tool {
                call: Box::new(
                    AgentToolCallRequest::new(
                        AgentToolCallId::new("call-2").expect("the call id is valid"),
                        AgentToolId::new("charge-card").expect("the tool id is valid"),
                        serde_json::json!({}),
                    )
                    .expect("the call is bounded"),
                ),
            },
            &AgentEffectSpec::non_idempotent().with_checkpoint_required(),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the tool effect derives");
        let mut checkpoint = AgentCheckpoint::open(
            AgentCheckpoint::id_for_effect(
                &tool.effect_id,
                tool.generation,
                AgentCheckpointKind::Approval,
            ),
            AgentCheckpointKind::Approval,
            scope,
            &tool,
            "charge the card",
            operator(),
            now,
        )
        .expect("the checkpoint opens");
        let expires_at = AgentTimestampMillis::new(now.as_millis() + 100);
        checkpoint.expires_at = Some(expires_at);
        let checkpoint_id = checkpoint.checkpoint_id.clone();
        let effect_id = tool.effect_id.clone();
        let effect_status = tool.status;
        run.loop_state
            .record_effect(tool)
            .expect("the tool records");
        run.loop_state
            .record_checkpoint(checkpoint)
            .expect("the checkpoint records");
        let before = fx.state.clone();

        let past = AgentTimestampMillis::new(expires_at.as_millis() + 1);
        fire_checkpoint_timers(&mut fx.state, past).expect("the timer sweep applies");

        let run = fx.state.run().expect("the run exists");
        assert_eq!(run.status, AgentRunStatus::Failed);
        assert_eq!(
            run.terminal_reason,
            before.run().expect("run").terminal_reason
        );
        let held = run
            .loop_state
            .open_checkpoints()
            .iter()
            .find(|held| held.checkpoint_id == checkpoint_id)
            .expect("the checkpoint stays open");
        assert!(held.status.is_waiting(), "the checkpoint stays waiting");
        let effect = run
            .loop_state
            .effects()
            .iter()
            .find(|held| held.effect_id == effect_id)
            .expect("the effect stays");
        assert_eq!(effect.status, effect_status, "the effect is unchanged");
        assert_eq!(fx.state, before, "a timer on another kind changes nothing");
    }

    /// Records a checkpoint-less `Indeterminate` memory promotion on the
    /// fixture's run, returning its effect id.
    fn park_a_promotion(fx: &mut HandoffSendFixture) -> AgentEffectId {
        let now = fx.now;
        let scope = fx.scope.clone();
        let run = fx.state.run_mut().expect("the run exists");
        let mut promotion = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            1,
            AgentRunEffectRequest::MemoryPromotion {
                promotion: Box::new(crate::AgentMemoryPromotionRequest {
                    from_sequence: crate::MemorySequence::new(1),
                    to_sequence: crate::MemorySequence::new(1),
                    kind: crate::AgentPrivateMemoryKind::Semantic,
                    target: None,
                    confidence_bps: 9_000,
                    requested_by: operator(),
                    roles: None,
                }),
            },
            &AgentEffectSpec::idempotent(3).expect("the spec is valid"),
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the promotion derives");
        promotion.status = AgentRunEffectStatus::Indeterminate;
        let effect_id = promotion.effect_id.clone();
        run.loop_state
            .record_effect(promotion)
            .expect("the promotion records");
        effect_id
    }

    /// On an ended run the park repair reads only an `Indeterminate` effect
    /// held outside the turn: a checkpoint-less promotion needs it, and the
    /// same shape on a handoff send does not.
    #[test]
    fn needs_park_repair_reads_only_outside_the_turn_effects_on_an_ended_run() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Failed,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Indeterminate,
        );
        assert!(
            !fx.state.run().expect("run").needs_park_repair(),
            "a checkpoint-less handoff send on an ended run is left as it is"
        );
        park_a_promotion(&mut fx);
        assert!(
            fx.state.run().expect("run").needs_park_repair(),
            "a checkpoint-less promotion on an ended run needs the repair"
        );
    }

    /// The settle pass's park guard asks only a live run that is not winding
    /// down, holds an unknown outcome and is off its park (issue #186). A run
    /// that is already parked and one that has ended are not asked: the
    /// disposition leaves each where it is, so asking would only keep the
    /// settle loop turning. Nor is a run that is winding down, on any
    /// status: that one is the wind-down repair's.
    #[test]
    fn needs_park_asks_only_a_live_run_that_is_off_its_park() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Running,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        assert!(
            !fx.state.run().expect("run").needs_park(),
            "a run that holds no unknown outcome has nothing to park on"
        );
        park_a_promotion(&mut fx);
        assert!(
            fx.state.run().expect("run").needs_park(),
            "live, holding an unknown outcome, and reading `Running`"
        );

        let set = |fx: &mut HandoffSendFixture,
                   status: AgentRunStatus,
                   reason: Option<AgentRunTerminalReason>| {
            let run = fx.state.run_mut().expect("the run exists");
            run.status = status;
            run.terminal_reason = reason;
        };
        set(&mut fx, AgentRunStatus::WaitingForReconciliation, None);
        assert!(!fx.state.run().expect("run").needs_park(), "already parked");
        set(
            &mut fx,
            AgentRunStatus::Cancelled,
            Some(AgentRunTerminalReason::CancellationRequested {
                reason: "operator stopped the work".to_string(),
            }),
        );
        assert!(
            !fx.state.run().expect("run").needs_park(),
            "ended, under a reason that is no decided end"
        );
        set(&mut fx, AgentRunStatus::Failed, None);
        assert!(
            !fx.state.run().expect("run").needs_park(),
            "ended, whatever reason the record carries"
        );
        set(
            &mut fx,
            AgentRunStatus::Cancelling,
            Some(AgentRunTerminalReason::ResultAccepted),
        );
        assert!(
            !fx.state.run().expect("run").needs_park(),
            "its end is decided, and it waits under a status of its own"
        );
        for status in [AgentRunStatus::Cancelling, AgentRunStatus::Running] {
            set(
                &mut fx,
                status,
                Some(AgentRunTerminalReason::CancellationRequested {
                    reason: "operator stopped the work".to_string(),
                }),
            );
            assert!(
                !fx.state.run().expect("run").needs_park(),
                "winding down and reading {status:?}: the wind-down's repair is the one that asks"
            );
        }
        set(&mut fx, AgentRunStatus::Cancelling, None);
        assert!(
            !fx.state.run().expect("run").needs_park(),
            "a cancellation in progress is a wind-down with or without its reason"
        );
    }

    /// What a `run-resume` segment closes on (issue #191). A command that
    /// found the run on a wait of its phase has resumed it when the run has
    /// ended, or when nothing holds it: not its phase, not its status, not a
    /// top-up request, and not a wind-down it was in before the loop could
    /// step. The phase alone was asked.
    #[test]
    fn a_run_has_resumed_when_it_has_ended_or_nothing_holds_it() {
        let fixture = |phase: AgentLoopPhase, status: AgentRunStatus| {
            let mut fx = handoff_send_fixture(
                status,
                AgentHandoffStatus::Pending,
                AgentRunEffectStatus::Succeeded,
            );
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .set_phase(phase);
            fx
        };
        let top_up = || {
            crate::budget::AgentBudgetExhaustion::new(
                crate::budget::AgentBudgetDimension::LoopIterations,
                1,
                1,
            )
        };

        for phase in [
            AgentLoopPhase::AwaitingModel,
            AgentLoopPhase::AwaitingTools,
            AgentLoopPhase::AwaitingChildren,
        ] {
            assert!(
                !fixture(phase, AgentRunStatus::Running)
                    .run()
                    .has_resumed(false),
                "{phase:?} is a wait by itself, under `Running`"
            );
        }
        for phase in [
            AgentLoopPhase::PreparingContext,
            AgentLoopPhase::EvaluatingModelOutput,
            AgentLoopPhase::RecordingTurn,
            AgentLoopPhase::DecidingContinuation,
        ] {
            assert!(
                fixture(phase, AgentRunStatus::Running)
                    .run()
                    .has_resumed(false),
                "{phase:?} under `Running`, with nothing that holds the run"
            );
            for status in [
                AgentRunStatus::WaitingForReconciliation,
                AgentRunStatus::WaitingForApproval,
                AgentRunStatus::WaitingForAuthorization,
                AgentRunStatus::WaitingForEffect,
                AgentRunStatus::WaitingForTimer,
            ] {
                assert!(
                    !fixture(phase, status).run().has_resumed(false),
                    "{phase:?} under {status:?}: the status is the wait"
                );
            }

            let mut fx = fixture(phase, AgentRunStatus::Running);
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .park_for_top_up(top_up());
            assert!(
                !fx.run().has_resumed(false),
                "{phase:?} under `Running`, parked on a top-up request"
            );

            assert!(
                !fixture(phase, AgentRunStatus::Running)
                    .run()
                    .has_resumed(true),
                "{phase:?}: the command found the run winding down, and it has not ended"
            );
            for reason in [
                AgentRunTerminalReason::ResultAccepted,
                AgentRunTerminalReason::CancellationRequested {
                    reason: "task-cancel-requested".to_string(),
                },
            ] {
                let mut fx = fixture(phase, AgentRunStatus::Cancelling);
                fx.state.run_mut().expect("the run exists").terminal_reason = Some(reason.clone());
                assert!(
                    fx.run().has_resumed(false),
                    "{phase:?}, winding down under {}: a wind-down the run went on to within \
                     the pass is no hold, whatever its reason",
                    reason.code()
                );
                assert!(
                    !fx.run().has_resumed(true),
                    "{phase:?}, winding down under {}: the same record, where the run was \
                     winding down before the loop could step",
                    reason.code()
                );
            }
        }

        for status in [
            AgentRunStatus::Completed,
            AgentRunStatus::Failed,
            AgentRunStatus::Cancelled,
            AgentRunStatus::HandedOff,
            AgentRunStatus::Superseded,
        ] {
            let mut fx = fixture(AgentLoopPhase::AwaitingTools, status);
            let run = fx.state.run_mut().expect("the run exists");
            run.terminal_reason = Some(AgentRunTerminalReason::ResultAccepted);
            run.loop_state.park_for_top_up(top_up());
            assert!(
                fx.run().has_resumed(true),
                "{status:?}: a run that has ended has left its wait, whatever its record \
                 still holds and however the command found it"
            );
        }
    }

    /// A run that waits for room under the cap of eight has not resumed
    /// (issue #257). The fixture's run holds one effect, its handoff send.
    /// At `EvaluatingModelOutput` a turn of eight tool calls does not fit
    /// beside it (1 + 8 is more than eight), and a turn of seven does. At
    /// `PreparingContext` the model call does not fit beside eight held
    /// effects, and does beside seven. Each run that waits takes no step,
    /// and each with room takes one.
    #[test]
    fn a_run_that_waits_for_room_has_not_resumed() {
        let turn_of = |calls: usize| {
            (0..calls).fold(
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION),
                |turn, index| {
                    turn.with_tool_call(
                        AgentToolCallRequest::new(
                            AgentToolCallId::new(format!("call-{index}"))
                                .expect("the call id is valid"),
                            AgentToolId::new(format!("tool-{index}"))
                                .expect("the tool id is valid"),
                            serde_json::json!({}),
                        )
                        .expect("the arguments are bounded"),
                    )
                },
            )
        };
        let fixture = |phase: AgentLoopPhase| {
            let mut fx = handoff_send_fixture(
                AgentRunStatus::Running,
                AgentHandoffStatus::Pending,
                AgentRunEffectStatus::Ready,
            );
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .set_phase(phase);
            fx
        };

        for (calls, waits) in [(8, true), (7, false)] {
            let mut fx = fixture(AgentLoopPhase::EvaluatingModelOutput);
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .set_pending_turn(turn_of(calls));
            let run = fx.run();
            assert_eq!(run.loop_state.outstanding_effects().count(), 1);
            assert_eq!(
                run.has_resumed(false),
                !waits,
                "one effect held and a turn of {calls} calls"
            );
            assert_eq!(run.can_advance(), !waits, "a turn of {calls} calls");
        }

        for (held, waits) in [(AGENT_RUN_MAX_PENDING_EFFECTS, true), (7, false)] {
            let mut fx = fixture(AgentLoopPhase::PreparingContext);
            let now = fx.now;
            let scope = fx.scope.clone();
            let run = fx.state.run_mut().expect("the run exists");
            for slot in 1..held {
                let mut promotion = AgentRunEffect::new(
                    &scope,
                    run.loop_state.turn(),
                    slot,
                    AgentRunEffectRequest::MemoryPromotion {
                        promotion: Box::new(crate::AgentMemoryPromotionRequest {
                            from_sequence: crate::MemorySequence::new(1),
                            to_sequence: crate::MemorySequence::new(1),
                            kind: crate::AgentPrivateMemoryKind::Semantic,
                            target: None,
                            confidence_bps: 9_000,
                            requested_by: operator(),
                            roles: None,
                        }),
                    },
                    &AgentEffectSpec::idempotent(3).expect("the spec is valid"),
                    AgentRevisionNumber::INITIAL,
                    now,
                )
                .expect("the promotion derives");
                promotion.status = AgentRunEffectStatus::Ready;
                run.loop_state
                    .record_effect(promotion)
                    .expect("the promotion records");
            }
            let run = fx.run();
            assert_eq!(run.loop_state.outstanding_effects().count(), held);
            assert_eq!(
                run.has_resumed(false),
                !waits,
                "{held} effects held before a model call"
            );
            assert_eq!(run.can_advance(), !waits, "{held} effects held");
        }
    }

    /// What the `run-resume` timer starts on beside a wait of the phase
    /// (issue #193): a reconciliation park that alone holds the run. The
    /// loop would take a step with the park taken away, so the answer sets
    /// the run going. A run on its proposal, one that also asks for a
    /// top-up, one that waits for room under the cap of eight, one that is
    /// winding down, and one on a wait of its phase are each held by more
    /// than the park. So is a run under any other status.
    #[test]
    fn a_park_alone_holds_a_run_the_loop_would_otherwise_step() {
        let fixture = |phase: AgentLoopPhase, status: AgentRunStatus| {
            let mut fx = handoff_send_fixture(
                status,
                AgentHandoffStatus::Pending,
                AgentRunEffectStatus::Succeeded,
            );
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .set_phase(phase);
            fx
        };
        let parked = AgentRunStatus::WaitingForReconciliation;
        let steps = [
            AgentLoopPhase::PreparingContext,
            AgentLoopPhase::EvaluatingModelOutput,
            AgentLoopPhase::RecordingTurn,
            AgentLoopPhase::DecidingContinuation,
        ];

        for phase in steps {
            assert!(
                fixture(phase, parked).run().held_by_its_park_alone(),
                "{phase:?}, parked: the loop would step, so the park is all that holds it"
            );
            assert!(
                !fixture(phase, parked).run().can_advance(),
                "{phase:?}, parked: and the park does hold it"
            );
            assert!(
                fixture(phase, AgentRunStatus::Running).run().can_advance(),
                "{phase:?}, not parked: the loop steps"
            );
            for status in [
                AgentRunStatus::Accepted,
                AgentRunStatus::Running,
                AgentRunStatus::WaitingForTimer,
                AgentRunStatus::WaitingForEffect,
                AgentRunStatus::WaitingForApproval,
                AgentRunStatus::WaitingForAuthorization,
                AgentRunStatus::Suspended,
                AgentRunStatus::Cancelling,
                AgentRunStatus::Compensating,
                AgentRunStatus::HandedOff,
                AgentRunStatus::Superseded,
                AgentRunStatus::Completed,
                AgentRunStatus::Failed,
                AgentRunStatus::Cancelled,
            ] {
                assert!(
                    !fixture(phase, status).run().held_by_its_park_alone(),
                    "{phase:?} under {status:?}: no reconciliation park holds it"
                );
            }

            let mut fx = fixture(phase, parked);
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .park_for_top_up(crate::budget::AgentBudgetExhaustion::new(
                    crate::budget::AgentBudgetDimension::LoopIterations,
                    1,
                    1,
                ));
            assert!(
                !fx.run().held_by_its_park_alone(),
                "{phase:?}, parked and asking for a top-up: the task's reply holds it too"
            );

            let mut fx = fixture(phase, parked);
            fx.state.run_mut().expect("the run exists").terminal_reason =
                Some(AgentRunTerminalReason::ResultAccepted);
            assert!(
                !fx.run().held_by_its_park_alone(),
                "{phase:?}, parked and winding down: nothing sets it going"
            );
        }

        for phase in [
            AgentLoopPhase::AwaitingModel,
            AgentLoopPhase::AwaitingTools,
            AgentLoopPhase::AwaitingChildren,
        ] {
            assert!(
                !fixture(phase, parked).run().held_by_its_park_alone(),
                "{phase:?}, parked: a wait of its phase holds it as well"
            );
        }

        // One that waits for room under the cap (issue #257): it holds one
        // effect, its handoff send, and a turn of eight calls does not fit
        // beside it. A turn of seven does, and then the park alone holds it.
        for (calls, alone) in [(8, false), (7, true)] {
            let mut fx = handoff_send_fixture(
                parked,
                AgentHandoffStatus::Pending,
                AgentRunEffectStatus::Ready,
            );
            let run = fx.state.run_mut().expect("the run exists");
            run.loop_state
                .set_phase(AgentLoopPhase::EvaluatingModelOutput);
            run.loop_state.set_pending_turn((0..calls).fold(
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION),
                |turn, index| {
                    turn.with_tool_call(
                        AgentToolCallRequest::new(
                            AgentToolCallId::new(format!("call-{index}"))
                                .expect("the call id is valid"),
                            AgentToolId::new(format!("tool-{index}"))
                                .expect("the tool id is valid"),
                            serde_json::json!({}),
                        )
                        .expect("the arguments are bounded"),
                    )
                },
            ));
            let run = fx.run();
            assert_eq!(run.loop_state.outstanding_effects().count(), 1);
            assert_eq!(
                run.held_by_its_park_alone(),
                alone,
                "parked at EvaluatingModelOutput, holding one effect, with a turn of {calls} calls"
            );
        }

        let mut fx = fixture(AgentLoopPhase::DecidingContinuation, parked);
        let scope = fx.state.scope.clone();
        let run = fx.state.run_mut().expect("the run exists");
        let definition = run.definition.clone();
        let content = AgentTaskContent::inline(serde_json::json!({ "answer": "resolved" }))
            .expect("the result is inline-bounded");
        run.loop_state.set_proposal(AgentRunProposal {
            proposal_id: proposal_operation_id(&scope, 1).expect("the proposal id derives"),
            turn: 1,
            result_schema: definition.result_schema.clone(),
            definition_id: definition.definition_id.clone(),
            definition_version: definition.version,
            digest: content.digest(),
            proposed_at: AgentTimestampMillis::new(1),
        });
        assert!(
            !fx.run().held_by_its_park_alone(),
            "parked while it stands on its proposal: its task's decision holds it too"
        );
    }

    /// A turn rests when none of its own effects is out or unknown (issue
    /// #189). The fixture's send is a call of the turn: out, it holds the
    /// turn; unknown, it holds it too, which is the half the rest condition
    /// did not ask; back, it does not. A memory promotion is outside the
    /// turn and holds nothing, out or unknown. The settle pass's own rest
    /// asks the same of a turn at `AwaitingTools`.
    #[test]
    fn a_turn_is_open_while_a_call_of_its_own_is_out_or_unknown() {
        use AgentRunEffectStatus::{
            Cancelled, Compensated, Exhausted, Failed, Indeterminate, Pending, Ready, Succeeded,
        };

        for (status, open) in [
            (Pending, true),
            (Ready, true),
            (Indeterminate, true),
            (Succeeded, false),
            (Failed, false),
            (Exhausted, false),
            (Cancelled, false),
            (Compensated, false),
        ] {
            let mut fx =
                handoff_send_fixture(AgentRunStatus::Running, AgentHandoffStatus::Pending, status);
            let loop_state = &fx.run().loop_state;
            assert_eq!(
                (
                    loop_state.has_unsettled_turn_effect(),
                    loop_state.has_unsettled_call_of_this_turn()
                ),
                (open, open),
                "a call of the turn that is {status:?}"
            );
            assert_eq!(
                loop_state.awaits_turn_effect(),
                open && status != Indeterminate,
                "what is out is the half the turn's rest used to ask: {status:?}"
            );
            assert_eq!(
                fx.run().needs_turn_rest(),
                !open,
                "the settle pass rests a turn at `AwaitingTools` only once it is not open: \
                 {status:?}"
            );

            park_a_promotion(&mut fx);
            let loop_state = &fx.run().loop_state;
            assert_eq!(
                (
                    loop_state.has_unsettled_turn_effect(),
                    loop_state.has_unsettled_call_of_this_turn()
                ),
                (open, open),
                "an unknown promotion beside it is outside the turn: {status:?}"
            );
        }
    }

    /// The settle pass opens a turn again only where a binary before issue
    /// #189 could have rested it wrongly: a live run that is not winding
    /// down, whose phase says the turn is over or waits only for its
    /// children, and which holds a call whose outcome moves the run that is
    /// out or unknown. Asked of any other record it would move a phase that
    /// is right, or keep the settle loop turning.
    #[test]
    fn needs_turn_reopen_asks_only_a_live_run_resting_over_a_call_of_its_turn() {
        let at = |fx: &mut HandoffSendFixture, phase: AgentLoopPhase| {
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .set_phase(phase);
        };
        let set = |fx: &mut HandoffSendFixture,
                   status: AgentRunStatus,
                   reason: Option<AgentRunTerminalReason>| {
            let run = fx.state.run_mut().expect("the run exists");
            run.status = status;
            run.terminal_reason = reason;
        };
        let rests = [
            AgentLoopPhase::RecordingTurn,
            AgentLoopPhase::AwaitingChildren,
        ];

        // The call unknown, parked: the record the earlier binary left. And
        // the call out, sent again by the answer to its park.
        for (status, effect) in [
            (
                AgentRunStatus::WaitingForReconciliation,
                AgentRunEffectStatus::Indeterminate,
            ),
            (
                AgentRunStatus::WaitingForEffect,
                AgentRunEffectStatus::Ready,
            ),
            (AgentRunStatus::Running, AgentRunEffectStatus::Pending),
        ] {
            let mut fx = handoff_send_fixture(status, AgentHandoffStatus::Pending, effect);
            for phase in rests {
                at(&mut fx, phase);
                assert!(
                    fx.run().needs_turn_reopen(),
                    "at {phase:?} with its call {effect:?}"
                );
            }
            for phase in [
                AgentLoopPhase::PreparingContext,
                AgentLoopPhase::AwaitingModel,
                AgentLoopPhase::EvaluatingModelOutput,
                AgentLoopPhase::AwaitingTools,
                AgentLoopPhase::DecidingContinuation,
                AgentLoopPhase::Suspended,
                AgentLoopPhase::Complete,
            ] {
                at(&mut fx, phase);
                assert!(
                    !fx.run().needs_turn_reopen(),
                    "at {phase:?} the turn is open, or was recorded, or there is none"
                );
            }
        }

        // A call of an earlier turn, out or unknown beside a later turn that
        // is at rest: the binary that left it had recorded the earlier turn
        // without it, and the later turn is not held for it.
        for effect in [
            AgentRunEffectStatus::Indeterminate,
            AgentRunEffectStatus::Ready,
        ] {
            let mut fx =
                handoff_send_fixture(AgentRunStatus::Running, AgentHandoffStatus::Pending, effect);
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .begin_turn(None);
            for phase in rests {
                at(&mut fx, phase);
                assert!(
                    !fx.run().needs_turn_reopen(),
                    "at {phase:?} of a later turn, a call of the earlier one {effect:?}"
                );
            }
            assert!(
                fx.run().loop_state.has_unsettled_turn_effect(),
                "the rest of a turn is asked of every effect the run holds, as it was"
            );
        }

        // The call back: nothing of the turn's is out or unknown, with or
        // without an unknown promotion beside it.
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Running,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Succeeded,
        );
        for phase in rests {
            at(&mut fx, phase);
            assert!(!fx.run().needs_turn_reopen(), "at {phase:?}, its call back");
        }
        park_a_promotion(&mut fx);
        set(&mut fx, AgentRunStatus::WaitingForReconciliation, None);
        for phase in rests {
            at(&mut fx, phase);
            assert!(
                !fx.run().needs_turn_reopen(),
                "at {phase:?}, parked on a promotion, which is no call of the turn"
            );
        }

        // Ended, or winding down: neither records a turn.
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForReconciliation,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Indeterminate,
        );
        at(&mut fx, AgentLoopPhase::RecordingTurn);
        assert!(fx.run().needs_turn_reopen());
        let cancelled = || {
            Some(AgentRunTerminalReason::CancellationRequested {
                reason: "operator stopped the work".to_string(),
            })
        };
        for (status, reason, why) in [
            (AgentRunStatus::Cancelled, cancelled(), "ended"),
            (AgentRunStatus::Failed, None, "ended, whatever its reason"),
            (
                AgentRunStatus::WaitingForReconciliation,
                cancelled(),
                "winding down, parked",
            ),
            (AgentRunStatus::Cancelling, cancelled(), "winding down"),
            (
                AgentRunStatus::Cancelling,
                None,
                "a cancellation in progress, with or without its reason",
            ),
            (
                AgentRunStatus::WaitingForReconciliation,
                Some(AgentRunTerminalReason::ResultAccepted),
                "its end is decided",
            ),
        ] {
            set(&mut fx, status, reason);
            assert!(!fx.run().needs_turn_reopen(), "{why}");
        }
    }

    /// The repair opens a checkpoint for an ended run's outside-the-turn park
    /// only. A checkpoint-less handoff send held beside the promotion (the
    /// fixture's `A2aHandoff`; a `WorkflowCancel` needs an invocation record)
    /// stays without one, and the pass queues exactly one
    /// `request-reconciliation`, so the terminal record never moves.
    #[test]
    fn repair_park_on_an_ended_run_opens_only_the_outside_the_turn_checkpoint() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Failed,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Indeterminate,
        );
        let promotion = park_a_promotion(&mut fx);
        let before = fx.state.run().expect("run").clone();

        repair_park(&mut fx.state, &AgentEffectPolicies::default(), fx.now)
            .expect("the repair applies");

        let run = fx.state.run_mut().expect("run");
        let open = run.loop_state.open_checkpoints();
        assert_eq!(open.len(), 1, "exactly the promotion's checkpoint opens");
        assert_eq!(open[0].bound_effect.effect_id, promotion);
        assert_eq!(
            open[0].kind,
            AgentCheckpointKind::IndeterminateEffectReconciliation
        );
        let send = run
            .loop_state
            .effects()
            .iter()
            .find(|effect| effect.effect_id == fx.effect_id)
            .expect("the send stays");
        assert!(
            !has_reconciliation_checkpoint(&run.loop_state, send),
            "the handoff send stays checkpoint-less"
        );
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version2);
        let opens: Vec<_> = run
            .loop_state
            .decision_outbox()
            .iter()
            .filter(|event| event.kind == AgentDecisionKind::RequestReconciliation)
            .collect();
        assert_eq!(opens.len(), 1, "one request-reconciliation is queued");
        assert_eq!(run.status, before.status);
        assert_eq!(run.terminal_reason, before.terminal_reason);
        assert_eq!(run.terminal_at, before.terminal_at);
        assert!(
            !fx.state.run().expect("run").needs_park_repair(),
            "the repair leaves nothing owed"
        );
    }

    /// Every site that decides an end goes through the wait, and not only
    /// the ones a whole run reaches easily in a test. Each is driven here on
    /// a run that holds a send whose outcome is unknown: the reason is
    /// recorded, and the run stays parked instead of ending over it.
    #[test]
    fn every_site_that_decides_an_end_waits_for_a_call_whose_outcome_is_unknown() {
        fn waits_under(fx: &HandoffSendFixture, code: &str) {
            let run = fx.run();
            assert_eq!(
                (
                    run.status,
                    run.terminal_reason
                        .as_ref()
                        .map(AgentRunTerminalReason::code)
                ),
                (AgentRunStatus::WaitingForReconciliation, Some(code)),
            );
            assert!(
                run.loop_state.has_indeterminate_call_of_its_own(),
                "the send's outcome is still unknown"
            );
        }

        // The task refuses the proposal.
        let mut fx = parked();
        let now = fx.now;
        let refused = AgentExchangeResult::accepted(
            AgentExchangePayload::encode(
                AGENT_TASK_DECISION_PAYLOAD_TYPE,
                &AgentTaskDecision::Refused {
                    code: "task-terminal".to_string(),
                    status: AgentTaskStatus::Failed,
                },
            )
            .expect("the decision encodes"),
        );
        settle_proposal(&mut fx.state, &refused, now).expect("the refusal settles");
        waits_under(&fx, "task-refused-proposal");

        // The task's decision cannot be decoded.
        let mut fx = parked();
        let undecodable =
            AgentExchangeResult::accepted(AgentExchangePayload::empty("not.a.TaskDecision"));
        settle_proposal(&mut fx.state, &undecodable, now).expect("the decision settles");
        waits_under(&fx, "undecodable-decision");

        // The parent answers a top-up request with nothing.
        let mut fx = parked();
        park_for_top_up(
            &mut fx.state,
            AgentBudgetExhaustion::new(crate::budget::AgentBudgetDimension::Tokens, 10, 10),
            now,
        )
        .expect("the run parks on its top-up request");
        let nothing = AgentExchangeResult::accepted(AgentExchangePayload::empty(
            AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE,
        ));
        apply_top_up_grant(&mut fx.state, &nothing, now);
        waits_under(&fx, "budget-exhausted");
    }

    /// A top-up's grant clears the park and moves no status. A run parks
    /// under `Running`, and is `Running` still when the grant arrives unless
    /// something else has moved it. Where a cancel began its wind-down, or
    /// an outcome came back unknown, the run stays where it waits: `Running`
    /// would let the loop take another turn on a cancelled run, or past an
    /// unknown outcome.
    #[test]
    fn a_top_up_grant_moves_no_status() {
        let relieving = || {
            AgentExchangeResult::accepted(
                AgentExchangePayload::encode(
                    AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE,
                    &AgentBudgetLedgerOutcome {
                        granted: Some(AgentBudgetAllocation {
                            tokens: Some(100),
                            ..AgentBudgetAllocation::nothing()
                        }),
                    },
                )
                .expect("the outcome encodes"),
            )
        };
        let park = |fx: &mut HandoffSendFixture| {
            let now = fx.now;
            park_for_top_up(
                &mut fx.state,
                AgentBudgetExhaustion::new(crate::budget::AgentBudgetDimension::Tokens, 10, 10),
                now,
            )
            .expect("the run parks on its top-up request");
            assert_eq!(
                fx.run().status,
                AgentRunStatus::Running,
                "a run parks under `Running`"
            );
        };

        // Cancelled while parked, and not ended: it holds a send whose
        // outcome is unknown.
        let mut fx = parked();
        let now = fx.now;
        park(&mut fx);
        cancel(&mut fx.state, "operator stopped the work".to_string(), now)
            .expect("the cancellation applies");
        let resting = fx.run().status;
        assert!(
            fx.run().winding_down()
                && !resting.permits_progress()
                && fx.run().loop_state.pending_top_up().is_some(),
            "cancelled, not ended, and still parked on its top-up: {resting}"
        );
        apply_top_up_grant(&mut fx.state, &relieving(), now);
        assert_eq!(
            (
                fx.run().status,
                fx.run().loop_state.pending_top_up().is_some(),
                fx.run()
                    .terminal_reason
                    .as_ref()
                    .map(AgentRunTerminalReason::code)
            ),
            (resting, false, Some("cancellation-requested")),
            "the park is cleared, and the run stays on its wind-down's rest"
        );

        // Not winding down: an outcome came back unknown while it was
        // parked, and it waits for its reconciliation.
        let mut fx = parked();
        park(&mut fx);
        settle_run_disposition(&mut fx.state, now).expect("the disposition settles");
        assert!(
            !fx.run().winding_down()
                && fx.run().status == AgentRunStatus::WaitingForReconciliation
                && fx.run().loop_state.pending_top_up().is_some(),
            "live, parked on an unknown outcome, and on its top-up"
        );
        apply_top_up_grant(&mut fx.state, &relieving(), now);
        assert_eq!(
            (
                fx.run().status,
                fx.run().loop_state.pending_top_up().is_some(),
                fx.run().terminal_reason.is_some()
            ),
            (AgentRunStatus::WaitingForReconciliation, false, false),
            "the park is cleared, and the run stays on its reconciliation"
        );

        // Nothing moved it: it is `Running` as it parked, and with the park
        // cleared the loop's next step takes it.
        let mut fx = parked();
        park(&mut fx);
        apply_top_up_grant(&mut fx.state, &relieving(), now);
        assert_eq!(
            (
                fx.run().status,
                fx.run().loop_state.pending_top_up().is_some()
            ),
            (AgentRunStatus::Running, false),
            "the park is cleared, and the run is `Running` as it parked"
        );
    }

    /// The question the settle pass asks of a run that is winding down reads
    /// the fence's own exemption. A compensation the wind-down scheduled and
    /// has not yet sent is not a call the fence cancels, so it does not put
    /// the run off its rest, and the fence leaves it alone. A call of a kind
    /// the fence does not exempt does, and the fence cancels it.
    #[test]
    fn a_wind_down_that_holds_only_an_unsent_compensation_is_at_rest() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Cancelling,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        let now = fx.now;
        let scope = fx.scope.clone();
        let sent = fx.effect_id.clone();
        let sent_generation = fx.generation;
        let run = fx.state.run_mut().expect("the run exists");
        run.terminal_reason = Some(AgentRunTerminalReason::CancellationRequested {
            reason: "operator stopped the work".to_string(),
        });
        let spec = AgentEffectSpec::idempotent(3).expect("the spec is valid");
        let compensation = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            1,
            AgentRunEffectRequest::Compensation {
                compensation: AgentCompensationRef::new("refund-charge").expect("the ref is valid"),
                compensated: sent.clone(),
                compensated_generation: sent_generation,
            },
            &spec,
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the compensation derives");
        assert!(compensation.is_pending() && compensation.kind().exempt_from_wind_down_fence());
        run.loop_state.budget_mut().hold_attempts(spec.max_attempts);
        run.loop_state
            .record_effect(compensation)
            .expect("the compensation records");

        assert!(
            run.winding_down() && !run.needs_wind_down_rest(),
            "a wind-down that holds only work the fence exempts is at rest"
        );
        assert_eq!(
            run.loop_state.fence_unsent_effects(now),
            0,
            "and the fence cancels nothing"
        );

        run.loop_state
            .effect_mut(&sent)
            .expect("the run holds its send")
            .status = AgentRunEffectStatus::Pending;
        assert!(
            run.needs_wind_down_rest(),
            "a send it never sent puts it off its rest"
        );
        assert_eq!(
            run.loop_state.fence_unsent_effects(now),
            1,
            "and is the one call the fence cancels"
        );
        assert!(!run.needs_wind_down_rest(), "after which it is at rest");
    }

    /// Which reasons are an end decided for the run, and which a wind-down
    /// the run entered (issues #123, #172 and #173). The two wait
    /// differently: a decided end for the calls the run sent, a wind-down
    /// for its proposal and its children as well. And `Cancelling` is read
    /// as a cancelled scope, whose every child is chased, only under a
    /// reason that is not a decided end.
    #[test]
    fn the_decided_ends_are_the_six_the_run_does_not_enter_itself() {
        let effect_id = parked().effect_id;
        let decided = [
            AgentRunTerminalReason::ResultAccepted,
            AgentRunTerminalReason::Superseded,
            AgentRunTerminalReason::TaskRefusedProposal {
                code: "task-terminal".to_string(),
                status: AgentTaskStatus::Completed,
            },
            AgentRunTerminalReason::ResultRejectionsExhausted,
            AgentRunTerminalReason::BudgetExhausted {
                exhaustion: AgentBudgetExhaustion::new(
                    crate::budget::AgentBudgetDimension::WallClock,
                    1,
                    2,
                ),
            },
            AgentRunTerminalReason::UndecodableDecision {
                code: "payload-undecodable".to_string(),
            },
        ];
        for reason in decided {
            assert!(reason.is_decided_end(), "{}", reason.code());
        }
        let entered = [
            AgentRunTerminalReason::CancellationRequested {
                reason: "operator".to_string(),
            },
            AgentRunTerminalReason::EffectFailed {
                effect_id: effect_id.clone(),
                code: "tool-failed".to_string(),
                reason: None,
                attempts: None,
                max_attempts: None,
            },
            AgentRunTerminalReason::EffectCompensated {
                effect_id,
                compensation: AgentCompensationRef::new("refund-charge").expect("the ref is valid"),
            },
            AgentRunTerminalReason::HandedOff {
                handoff: crate::identity::AgentHandoffId::new("handoff-1")
                    .expect("the handoff id is valid"),
                target: AgentId::new("billing-agent").expect("the agent id is valid"),
            },
        ];
        for reason in entered {
            assert!(!reason.is_decided_end(), "{}", reason.code());
        }
    }

    /// A compensation still outstanding when its run ended parks on an
    /// ambiguous result, but opens no checkpoint: it is fence-exempt, so the
    /// ended run takes its result, and it is not held outside the turn, so
    /// its checkpoint would advertise decisions the ended run refuses. It
    /// stays as it was before issue #120 (issue #123), with nothing queued and
    /// the terminal record unmoved.
    #[test]
    fn an_ended_runs_parked_compensation_opens_no_checkpoint() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Failed,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        let now = fx.now;
        let scope = fx.scope.clone();
        let compensated = fx.effect_id.clone();
        let compensated_generation = fx.generation;
        let run = fx.state.run_mut().expect("the run exists");
        run.terminal_reason = Some(AgentRunTerminalReason::ResultRejectionsExhausted);
        run.terminal_at = Some(now);
        let spec = AgentEffectSpec::idempotent(3).expect("the spec is valid");
        let mut compensation = AgentRunEffect::new(
            &scope,
            run.loop_state.turn(),
            1,
            AgentRunEffectRequest::Compensation {
                compensation: AgentCompensationRef::new("refund-charge").expect("the ref is valid"),
                compensated,
                compensated_generation,
            },
            &spec,
            AgentRevisionNumber::INITIAL,
            now,
        )
        .expect("the compensation derives");
        compensation.status = AgentRunEffectStatus::Ready;
        assert_eq!(compensation.kind(), AgentRunEffectKind::CompensationCall);
        assert!(compensation.kind().exempt_from_wind_down_fence());
        assert!(!compensation.kind().outside_the_turn());
        let (effect_id, generation) = (compensation.effect_id.clone(), compensation.generation);
        run.loop_state.budget_mut().hold_attempts(spec.max_attempts);
        run.loop_state
            .record_effect(compensation)
            .expect("the compensation records");
        let before = fx.state.run().expect("run").clone();

        record_effect_result(
            &mut fx.state,
            &effect_id,
            generation,
            1,
            0,
            AgentRunEffectOutcome::indeterminate(
                "dispatcher-lost-after-started",
                "the recovery retry was refused",
            ),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            now,
        )
        .expect("the ended run takes a fence-exempt result");

        let run = fx.state.run_mut().expect("run");
        let parked = run
            .loop_state
            .effects()
            .iter()
            .find(|effect| effect.effect_id == effect_id)
            .expect("the compensation stays");
        assert_eq!(parked.status, AgentRunEffectStatus::Indeterminate);
        assert_eq!(parked.generation, generation);
        assert!(
            run.loop_state.open_checkpoints().is_empty(),
            "no checkpoint opens for a parked compensation on an ended run"
        );
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version2);
        assert!(
            run.loop_state.decision_outbox().is_empty(),
            "nothing is queued"
        );
        assert_eq!(run.status, before.status);
        assert_eq!(run.terminal_reason, before.terminal_reason);
        assert_eq!(run.terminal_at, before.terminal_at);
    }

    /// Issue #106, Ask 2: the task's acceptance is the proof the parked
    /// send's checkpoint waits for. The send settles executed, the checkpoint
    /// drops, and the run hands off, all in the notice's compare-and-set.
    #[test]
    fn an_accepted_notice_settles_a_parked_send_and_hands_off() {
        let mut fx = parked();
        let envelope = fx.notice(accepted());
        let result = accept_handoff_result(&mut fx.state, &envelope, fx.now);

        assert!(result.is_accepted(), "the notice settles the exchange");
        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
        assert!(matches!(
            fx.cell().status,
            AgentHandoffStatus::Accepted { .. }
        ));
        assert_eq!(fx.run().status, AgentRunStatus::HandedOff);
        assert!(matches!(
            fx.run().terminal_reason,
            Some(AgentRunTerminalReason::HandedOff { .. })
        ));
    }

    /// Ruling 1: a refusal is owed only for a transfer the task recorded, so
    /// it too proves the send executed. The send settles `Succeeded` (never
    /// "not executed", which would send the handoff again), and the run
    /// resumes as a refused handoff does.
    #[test]
    fn a_refused_notice_settles_a_parked_send_and_the_run_resumes() {
        let mut fx = parked();
        let envelope = fx.notice(refused());
        let result = accept_handoff_result(&mut fx.state, &envelope, fx.now);

        assert!(result.is_accepted(), "the notice settles the exchange");
        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
        assert!(matches!(
            fx.cell().status,
            AgentHandoffStatus::Refused { .. }
        ));
        assert_eq!(fx.run().status, AgentRunStatus::Running);
        assert_eq!(fx.run().loop_state.phase(), AgentLoopPhase::RecordingTurn);
        assert!(fx.run().terminal_reason.is_none());
        assert!(!fx.run().loop_state.handoff_fenced(), "the fence released");
    }

    /// Review focus 1: a parked run whose cancellation was requested while it
    /// waited ends as an unparked one would. An acceptance wins with
    /// `HandedOff`; a refusal releases it into its cancellation.
    #[test]
    fn a_notice_to_a_parked_cancelled_run_ends_it_as_an_unparked_one_would() {
        let mut fx = parked();
        cancel(&mut fx.state, "operator".to_string(), fx.now).expect("the cancellation records");
        assert_eq!(fx.run().status, AgentRunStatus::WaitingForReconciliation);
        let envelope = fx.notice(refused());
        assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());
        assert_eq!(fx.run().status, AgentRunStatus::Cancelled);

        let mut fx = parked();
        cancel(&mut fx.state, "operator".to_string(), fx.now).expect("the cancellation records");
        let envelope = fx.notice(accepted());
        assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());
        assert_eq!(fx.run().status, AgentRunStatus::HandedOff);
    }

    /// Review focus 2: the courier delivering the same notice again after it
    /// released the park changes nothing. The settled cell absorbs it.
    #[test]
    fn a_replayed_notice_after_the_release_changes_nothing() {
        let mut fx = parked();
        let envelope = fx.notice(refused());
        assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());
        let (status, phase) = (fx.run().status, fx.run().loop_state.phase());

        assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());
        assert_eq!(fx.run().status, status);
        assert_eq!(fx.run().loop_state.phase(), phase);
        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
    }

    /// Review focus 3: a decision submitted after the notice released the
    /// park is refused under the ordinary codes, never applied twice.
    #[test]
    fn a_decision_after_the_release_is_refused() {
        let policy = AgentSchemaPolicy::default();
        let policies = AgentEffectPolicies::default();

        // A run that resumed: the checkpoint is gone, and the send resolved.
        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        let envelope = fx.notice(refused());
        assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());
        let error = resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted),
            decision_key("late"),
            &policy,
            &policies,
            fx.now,
        )
        .expect_err("the checkpoint is gone");
        assert_eq!(error.code(), "run-unknown-checkpoint");
        let (effect_id, generation, now) = (fx.effect_id.clone(), fx.generation, fx.now);
        let error = resolve_indeterminate_effect(
            &mut fx.state,
            &effect_id,
            generation,
            AgentEffectResolution::ConfirmedNotExecuted,
            &policy,
            &policies,
            now,
        )
        .expect_err("the send is resolved");
        assert_eq!(error.code(), "run-stale-effect-result");

        // A run that handed off: it is terminal.
        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        let envelope = fx.notice(accepted());
        assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());
        let error = resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted),
            decision_key("late"),
            &policy,
            &policies,
            fx.now,
        )
        .expect_err("the run is terminal");
        assert_eq!(error.code(), "run-terminal");
    }

    /// An exhausted outcome is what parked the send. Confirming it resolves
    /// nothing, and applying it re-parked the send with its checkpoint
    /// already dropped, so both paths that carry it refuse it.
    #[test]
    fn confirming_an_exhausted_handoff_send_is_refused() {
        let exhausted = || AgentEffectResolution::ConfirmedExecuted {
            outcome: Box::new(AgentRunEffectOutcome::exhausted(
                "a2a-handoff-attempt-failed",
                "the operator saw the budget spend out",
            )),
        };
        let policy = AgentSchemaPolicy::default();
        let policies = AgentEffectPolicies::default();

        let mut fx = parked();
        let (effect_id, generation, now) = (fx.effect_id.clone(), fx.generation, fx.now);
        let error = resolve_indeterminate_effect(
            &mut fx.state,
            &effect_id,
            generation,
            exhausted(),
            &policy,
            &policies,
            now,
        )
        .expect_err("an exhausted confirmation resolves nothing");
        assert_eq!(error.code(), "effect-policy-invalid");
        assert_eq!(fx.send().status, AgentRunEffectStatus::Indeterminate);
        assert_eq!(
            fx.run().loop_state.open_checkpoints().len(),
            1,
            "the wait is untouched"
        );

        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        let error = resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(
                crate::checkpoints::AgentReconciliationDecision::ConfirmedCompleted {
                    resolution: Box::new(exhausted()),
                },
            ),
            decision_key("confirm"),
            &policy,
            &policies,
            fx.now,
        )
        .expect_err("an exhausted confirmation resolves nothing");
        assert_eq!(error.code(), "effect-policy-invalid");
        assert_eq!(fx.send().status, AgentRunEffectStatus::Indeterminate);
    }

    /// Ruling 2: abandoning the transfer fails the run, as the decision's
    /// contract says. Before, the handoff arm's survivable path resumed the
    /// run under the false claim that no transfer was recorded.
    #[test]
    fn abandoning_a_parked_handoff_send_fails_the_run() {
        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(crate::checkpoints::AgentReconciliationDecision::AbandonAndFail),
            decision_key("abandon"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            fx.now,
        )
        .expect("the abandonment applies");

        assert_eq!(fx.run().status, AgentRunStatus::Failed);
        match &fx.run().terminal_reason {
            Some(AgentRunTerminalReason::EffectFailed { code, .. }) => {
                assert_eq!(code, "reconciliation-abandoned");
            }
            other => panic!("expected the abandoned send to fail the run, found {other:?}"),
        }
        assert!(
            matches!(&fx.cell().status, AgentHandoffStatus::Failed { code, .. } if code == "reconciliation-abandoned"),
            "the transfer is abandoned with the send, got {:?}",
            fx.cell().status
        );
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
    }

    /// Issue #119: a decision the checkpoint has already applied under its
    /// key is answered by the checkpoint's own deduplication, which records
    /// no decision, even for an outcome whose first application records one.
    #[test]
    fn a_decision_the_checkpoint_already_applied_records_nothing() {
        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        let decision =
            || reconcile(crate::checkpoints::AgentReconciliationDecision::AbandonAndFail);
        // The record shows the key applied while the checkpoint is still held.
        // No transition leaves a resolved checkpoint held, so this is built by
        // hand: it leaves the deduplicated branch as the only thing between
        // the replay and a recorded `reconcile`.
        fx.state
            .run_mut()
            .expect("the run exists")
            .loop_state
            .open_checkpoint_mut(&checkpoint_id)
            .expect("the checkpoint is held")
            .resolve(decision_key("abandon"), operator(), decision(), fx.now)
            .expect("the checkpoint records the decision");
        let run = fx.state.run_mut().expect("the run exists");
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version2);
        let sequence = run.loop_state.decision_sequence();

        resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            decision(),
            decision_key("abandon"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            fx.now,
        )
        .expect("the replay is answered");

        let run = fx.state.run_mut().expect("the run exists");
        run.loop_state
            .commit_decisions(AgentDecisionEventVocabulary::Version2);
        assert_eq!(run.loop_state.decision_sequence(), sequence);
        assert!(
            !run.status.is_terminal(),
            "the replay applied no consequence either"
        );
    }

    /// Ruling 3: compensating the send settles the transfer in the same
    /// compare-and-set, so the wind-down never waits on a handoff result
    /// that may not come. The run ends once the compensation's outcome lands.
    #[test]
    fn compensating_a_parked_handoff_send_settles_its_cell() {
        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(
                crate::checkpoints::AgentReconciliationDecision::Compensate {
                    compensation: AgentCompensationRef::new("recall-transfer")
                        .expect("the ref is valid"),
                },
            ),
            decision_key("compensate"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            fx.now,
        )
        .expect("the compensation schedules");

        assert!(
            matches!(&fx.cell().status, AgentHandoffStatus::Failed { code, .. } if code == "compensated"),
            "got {:?}",
            fx.cell().status
        );
        assert!(
            !fx.run().loop_state.awaits_children(),
            "the transfer no longer holds the wind-down"
        );
        assert_eq!(fx.run().status, AgentRunStatus::Cancelling);

        let compensation = fx
            .run()
            .loop_state
            .effects()
            .iter()
            .find(|effect| effect.kind() == AgentRunEffectKind::CompensationCall)
            .expect("the compensation is committed")
            .clone();
        record_effect_result(
            &mut fx.state,
            &compensation.effect_id,
            compensation.generation,
            1,
            0,
            AgentRunEffectOutcome::Tool {
                call_id: crate::effect::compensation_call_id(&compensation),
                content: AgentTaskContent::inline(serde_json::json!({ "recalled": true }))
                    .expect("the content is inline-bounded"),
            },
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            fx.now,
        )
        .expect("the compensation's result records");
        assert!(
            fx.run().status.is_terminal(),
            "the run ended, got {:?}",
            fx.run().status
        );
        assert_eq!(
            fx.run()
                .terminal_reason
                .as_ref()
                .map(AgentRunTerminalReason::code),
            Some("effect-compensated")
        );
    }

    /// Review focus 5: `ConfirmedNotExecuted` through the new checkpoint
    /// re-sends under a new generation and the same deduplication key, so a
    /// send that did land converges at the task, and the cell keeps the
    /// fence meanwhile. This behaviour is unchanged; the checkpoint makes it
    /// reachable.
    #[test]
    fn a_not_executed_decision_resends_the_handoff_under_the_fence() {
        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted),
            decision_key("resend"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            fx.now,
        )
        .expect("the decision applies");

        let send = fx.send();
        assert_eq!(send.generation.get(), fx.generation.get() + 1);
        assert_eq!(send.status, AgentRunEffectStatus::Pending);
        match &send.request {
            AgentRunEffectRequest::A2aHandoff { handoff } => {
                assert_eq!(handoff.deduplication_key, fx.handoff.as_str());
            }
            other => panic!("expected the handoff send, found {other:?}"),
        }
        assert!(matches!(fx.cell().status, AgentHandoffStatus::Pending));
        assert!(fx.run().loop_state.handoff_fenced());
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
    }

    /// Shape (b): a park a binary before issue #106 left with no checkpoint.
    /// The settle pass opens the ordinary one.
    #[test]
    fn a_park_without_its_checkpoint_is_repaired_by_the_settle_pass() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForReconciliation,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Indeterminate,
        );
        assert!(
            fx.run().needs_park_repair(),
            "the pre-fix park needs its checkpoint"
        );

        let now = fx.now;
        advance_once(
            &mut fx.state,
            &AgentEffectPolicies::default(),
            false,
            None,
            None,
            now,
        )
        .expect("the repair applies");

        let open = fx.run().loop_state.open_checkpoints();
        assert_eq!(open.len(), 1, "{open:?}");
        assert_eq!(open[0].checkpoint_id, fx.checkpoint_id());
        assert_eq!(fx.run().status, AgentRunStatus::WaitingForReconciliation);
        assert!(!fx.run().needs_park_repair(), "nothing is left to repair");
    }

    /// Shape (a), accepted: the old binary applied the task's acceptance but
    /// left the send parked. The repair settles the send executed, and the
    /// run hands off.
    #[test]
    fn an_accepted_park_is_released_by_the_settle_pass() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForReconciliation,
            AgentHandoffStatus::Accepted {
                target_run: AgentRunId::new("ticket-1-gen-2").expect("the run id is valid"),
                generation: AgentAssignmentGeneration::new(2),
            },
            AgentRunEffectStatus::Indeterminate,
        );
        fx.hand_off();
        assert!(fx.run().needs_park_repair());

        let now = fx.now;
        advance_once(
            &mut fx.state,
            &AgentEffectPolicies::default(),
            false,
            None,
            None,
            now,
        )
        .expect("the repair applies");

        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert_eq!(fx.run().status, AgentRunStatus::HandedOff);
        assert!(fx.run().loop_state.open_checkpoints().is_empty());
    }

    /// Shape (a), refused: the old binary applied the refusal and rested the
    /// turn, but the parked send kept the run in reconciliation. The repair
    /// settles the send, and the run resumes.
    #[test]
    fn a_refused_park_is_released_by_the_settle_pass() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForReconciliation,
            AgentHandoffStatus::Refused {
                code: "agent-not-instantiated".to_string(),
            },
            AgentRunEffectStatus::Indeterminate,
        );
        assert!(fx.run().needs_park_repair());

        let now = fx.now;
        advance_once(
            &mut fx.state,
            &AgentEffectPolicies::default(),
            false,
            None,
            None,
            now,
        )
        .expect("the repair applies");

        assert_eq!(fx.send().status, AgentRunEffectStatus::Succeeded);
        assert_eq!(fx.run().status, AgentRunStatus::Running);
        assert_eq!(fx.run().loop_state.phase(), AgentLoopPhase::RecordingTurn);
        assert!(!fx.run().needs_park_repair());
    }

    /// A terminal run is never repaired. Its checkpoint-less `Indeterminate`
    /// effect is the deliberate shape `record_effect_result` documents.
    #[test]
    fn a_terminal_run_needs_no_park_repair() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::Cancelled,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Indeterminate,
        );
        fx.state.run_mut().expect("the run exists").terminal_reason =
            Some(AgentRunTerminalReason::CancellationRequested {
                reason: "operator".to_string(),
            });
        assert!(!fx.run().needs_park_repair());
    }

    /// Final review of issue #106: a hand-off fences a re-send its decision
    /// authorized but never dispatched. `ConfirmedNotExecuted` mints
    /// generation 2 `Pending`, and the task's acceptance of generation 1's
    /// transfer lands before the dispatch pass: a courier racing the
    /// decision's two writes, or a crash between them. The winding-down run
    /// may not dispatch it, so an unfenced re-send would hold the wind-down
    /// open forever.
    #[test]
    fn an_accepted_notice_fences_a_resend_that_never_left() {
        let mut fx = parked();
        let checkpoint_id = fx.checkpoint_id();
        resolve_checkpoint(
            &mut fx.state,
            &checkpoint_id,
            operator(),
            reconcile(crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted),
            decision_key("resend"),
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            fx.now,
        )
        .expect("the decision applies");
        assert_eq!(fx.send().status, AgentRunEffectStatus::Pending);

        let envelope = fx.notice(accepted());
        assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());

        assert_eq!(
            fx.send().status,
            AgentRunEffectStatus::Cancelled,
            "the unsent re-send is fenced"
        );
        assert!(
            matches!(fx.cell().status, AgentHandoffStatus::Accepted { .. }),
            "the fence leaves the task's acceptance standing, got {:?}",
            fx.cell().status
        );
        assert_eq!(fx.run().status, AgentRunStatus::HandedOff);
    }

    /// Issues #133 and #132: the re-send the notice fences may be gated. A
    /// gated send re-parks behind a fresh approval when its new generation
    /// is minted, and the notice cancels that generation before anyone
    /// grants it. The approval closes with it, in the notice's transition,
    /// recorded as closed, and the attempts the generation reserved are
    /// released. The run used to end `HandedOff` holding both.
    ///
    /// Twice: with nothing else out, so the run ends in the same transition,
    /// and with another call still out, so it winds down first. The second
    /// is what tells the notice's own close from the end's.
    #[test]
    fn an_accepted_notice_closes_the_gate_of_a_resend_it_fences() {
        for still_out in [false, true] {
            let mut fx = parked();
            let effect_id = fx.effect_id.clone();
            fx.state
                .run_mut()
                .expect("the run exists")
                .loop_state
                .effect_mut(&effect_id)
                .expect("the send is held")
                .checkpoint_required = true;
            let checkpoint_id = fx.checkpoint_id();
            resolve_checkpoint(
                &mut fx.state,
                &checkpoint_id,
                operator(),
                reconcile(crate::checkpoints::AgentReconciliationDecision::ConfirmedNotExecuted),
                decision_key("resend"),
                &AgentSchemaPolicy::default(),
                &AgentEffectPolicies::default(),
                fx.now,
            )
            .expect("the decision applies");
            assert_eq!(fx.send().status, AgentRunEffectStatus::Pending);
            let gate = AgentCheckpoint::id_for_effect(
                &effect_id,
                fx.send().generation,
                AgentCheckpointKind::Approval,
            );
            let gate_status = |fx: &HandoffSendFixture| {
                fx.run()
                    .loop_state
                    .open_checkpoints()
                    .iter()
                    .find(|checkpoint| checkpoint.checkpoint_id == gate)
                    .map(|checkpoint| checkpoint.status)
            };
            assert_eq!(
                gate_status(&fx),
                Some(AgentCheckpointStatus::Open),
                "the re-send waits behind a fresh approval"
            );
            let reserved = fx.run().loop_state.budget().reserved_attempts();
            assert_eq!(reserved, u64::from(fx.send().max_attempts));
            if still_out {
                // A second call the run handed to the sink and has no result
                // for yet.
                let mut other = fx.send().clone();
                other.effect_id = AgentEffectId::new(format!("{}-other", effect_id.as_str()));
                other.slot = other.slot.saturating_add(1);
                other.status = AgentRunEffectStatus::Ready;
                other.checkpoint_required = false;
                fx.state
                    .run_mut()
                    .expect("the run exists")
                    .loop_state
                    .record_effect(other)
                    .expect("the second call records");
            }

            let envelope = fx.notice(accepted());
            assert!(accept_handoff_result(&mut fx.state, &envelope, fx.now).is_accepted());

            assert_eq!(fx.send().status, AgentRunEffectStatus::Cancelled);
            assert_eq!(
                gate_status(&fx),
                Some(AgentCheckpointStatus::Cancelled),
                "still out {still_out}: the approval closed with the re-send it gated"
            );
            assert_eq!(
                fx.run().status,
                if still_out {
                    AgentRunStatus::Cancelling
                } else {
                    AgentRunStatus::HandedOff
                }
            );
            assert_eq!(
                fx.run().loop_state.budget().reserved_attempts(),
                0,
                "the cancelled re-send holds no attempts"
            );
            let loop_state = &mut fx.state.run_mut().expect("the run exists").loop_state;
            loop_state.commit_decisions(AgentDecisionEventVocabulary::Version2);
            let recorded: Vec<(AgentDecisionKind, Option<AgentDecisionOutcome>)> = loop_state
                .decision_outbox()
                .iter()
                .filter(|event| {
                    event
                        .checkpoint
                        .as_ref()
                        .is_some_and(|checkpoint| checkpoint.checkpoint_id == gate)
                        || event.kind == AgentDecisionKind::Handoff
                })
                .map(|event| (event.kind, event.outcome))
                .collect();
            let close = (
                AgentDecisionKind::ResolveCheckpoint,
                Some(AgentDecisionOutcome::Cancelled),
            );
            if still_out {
                assert_eq!(
                    recorded.last(),
                    Some(&close),
                    "the close is recorded, and no end yet: {recorded:?}"
                );
            } else {
                assert_eq!(
                    recorded.iter().rev().take(2).collect::<Vec<_>>(),
                    [&(AgentDecisionKind::Handoff, None), &close],
                    "the close is recorded, then the end: {recorded:?}"
                );
            }
        }
    }

    /// A definitive refusal, as the dispatcher delivers it: a spent budget
    /// whose reason carries the marker (issue #85 ask 7, issue #100 ask 4).
    fn definitive_refusal() -> AgentRunEffectOutcome {
        AgentRunEffectOutcome::exhausted(
            "dispatch-collaborator-failed",
            "the peer surface refused the transfer",
        )
        .with_reason(Some(crate::failure::AgentFailureReason::definitive(
            "peer-refused",
        )))
    }

    /// A credential that could not be resolved, as the dispatcher delivers
    /// the spent budget: the attempt never reached the executor.
    fn credential_failure() -> AgentRunEffectOutcome {
        AgentRunEffectOutcome::exhausted(
            crate::dispatch::CREDENTIAL_RESOLUTION_FAILED,
            "the credential binding could not be resolved",
        )
        .with_reason(crate::failure::AgentFailureReason::new("vault-unreachable"))
    }

    /// Asserts the handoff failed as a refused one does: the cell settled
    /// failed under the send's code, the fence released, the run resumed, and
    /// nothing parked.
    fn assert_handoff_failed_and_run_resumed(fx: &HandoffSendFixture, code: &str) {
        assert_eq!(fx.send().status, AgentRunEffectStatus::Exhausted);
        assert!(
            fx.run().loop_state.open_checkpoints().is_empty(),
            "nothing parked: {:?}",
            fx.run().loop_state.open_checkpoints()
        );
        assert!(
            matches!(&fx.cell().status, AgentHandoffStatus::Failed { code: failed, .. } if failed == code),
            "the cell settles failed under the send's code, got {:?}",
            fx.cell().status
        );
        assert!(!fx.run().loop_state.handoff_fenced(), "the fence released");
        assert_eq!(fx.run().status, AgentRunStatus::Running);
        assert!(fx.run().terminal_reason.is_none(), "the run survives");
        // The model is told what is true: nothing was recorded, and nothing
        // says the failure is permanent, since a resolver's may not be.
        let message = fx
            .run()
            .loop_state
            .tool_results()
            .iter()
            .find_map(|result| result.content.inline_value())
            .and_then(|value| value.get("message"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        assert_eq!(
            message.as_deref(),
            Some("the handoff send failed before any transfer was recorded")
        );
    }

    /// Asserts the send parked behind its reconciliation checkpoint.
    fn assert_parked(fx: &HandoffSendFixture) {
        assert_eq!(fx.send().status, AgentRunEffectStatus::Indeterminate);
        assert_eq!(fx.run().status, AgentRunStatus::WaitingForReconciliation);
        assert_eq!(
            fx.run().loop_state.open_checkpoints().len(),
            1,
            "the park carries its checkpoint"
        );
        assert!(matches!(fx.cell().status, AgentHandoffStatus::Pending));
    }

    /// Issue #107: a definitive refusal on the generation's first attempt
    /// proves no attempt delivered the transfer, so the handoff fails as a
    /// refused one does and the run survives, instead of parking.
    #[test]
    fn a_definitive_refusal_on_the_first_attempt_fails_the_handoff_and_the_run_survives() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust_with(1, definitive_refusal(), &AgentEffectPolicies::default())
            .expect("the refusal records");

        assert_handoff_failed_and_run_resumed(&fx, "dispatch-collaborator-failed");
        match &fx.cell().status {
            AgentHandoffStatus::Failed { reason, .. } => assert!(
                reason
                    .as_ref()
                    .is_some_and(crate::failure::AgentFailureReason::is_definitive),
                "the cell keeps the definitive reason"
            ),
            other => panic!("expected a failed cell, found {other:?}"),
        }
    }

    /// Issue #107: a credential that could not be resolved on the
    /// generation's only attempt means the send never reached the executor.
    #[test]
    fn a_credential_failure_on_the_first_attempt_fails_the_handoff_and_the_run_survives() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust_with(1, credential_failure(), &AgentEffectPolicies::default())
            .expect("the failure records");

        assert_handoff_failed_and_run_resumed(&fx, crate::dispatch::CREDENTIAL_RESOLUTION_FAILED);
    }

    /// The dispatcher's own doctrine (`possibly_executed`): on any attempt
    /// after the first, an earlier attempt may have delivered the transfer,
    /// and a refusal speaks only for its own attempt. The send still parks.
    #[test]
    fn a_definitive_refusal_after_an_earlier_attempt_still_parks() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust_with(2, definitive_refusal(), &AgentEffectPolicies::default())
            .expect("the refusal records");

        assert_parked(&fx);
    }

    #[test]
    fn a_credential_failure_after_an_earlier_attempt_still_parks() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust_with(3, credential_failure(), &AgentEffectPolicies::default())
            .expect("the failure records");

        assert_parked(&fx);
    }

    /// A first-attempt exhaustion that is neither definitive nor a
    /// pre-invocation failure is the ambiguity the park exists for: the
    /// attempt reached the executor and its probe could not answer.
    #[test]
    fn an_ordinary_exhaustion_on_the_first_attempt_still_parks() {
        let mut fx = handoff_send_fixture(
            AgentRunStatus::WaitingForEffect,
            AgentHandoffStatus::Pending,
            AgentRunEffectStatus::Ready,
        );
        fx.exhaust_with(
            1,
            AgentRunEffectOutcome::exhausted(
                "handoff-unrecorded",
                "the probe could not read the task's handoff record",
            ),
            &AgentEffectPolicies::default(),
        )
        .expect("the exhaustion records");

        assert_parked(&fx);
    }

    /// An invalid resolution sent to a run that never accepted an assignment
    /// answers the resolution's own validation error, not `NotAccepted`: the
    /// reconcile record is queued only where a run exists, so the core's
    /// ordering decides the refusal (issue #119).
    #[test]
    fn an_invalid_resolution_for_an_unassigned_run_answers_the_validation_error() {
        let now = AgentTimestampMillis::new(10);
        let scope = AgentRunScope::new(
            TenantId::new("tenant"),
            AgentId::new("agent").expect("the agent id is valid"),
            AgentRunId::new("run").expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let mut state = AgentRunState::unassigned(scope, now);
        let resolution = AgentEffectResolution::ConfirmedExecuted {
            outcome: Box::new(AgentRunEffectOutcome::Cancelled {
                reason: "resolves nothing".to_string(),
            }),
        };

        let refusal = resolve_indeterminate_effect(
            &mut state,
            &AgentEffectId::new("effect-1"),
            AgentEffectGeneration::FIRST,
            resolution,
            &AgentSchemaPolicy::default(),
            &AgentEffectPolicies::default(),
            now,
        )
        .expect_err("the resolution resolves nothing");

        assert!(
            matches!(refusal, AgentRunError::Effect(_)),
            "the validation error answers, not NotAccepted: {refusal:?}"
        );
    }

    /// A live run bound to a goal, holding the one goal evaluation its
    /// command just recorded (issue #259).
    fn goal_evaluation_held() -> (AgentRunState, AgentEffectId) {
        use crate::evaluation::{AgentGoalEvaluationMethod, AgentGoalEvaluationRequest};

        let now = AgentTimestampMillis::new(1);
        let scope = AgentRunScope::new(
            TenantId::new("tenant"),
            AgentId::new("agent").expect("the agent id is valid"),
            AgentRunId::new("run").expect("the run id is valid"),
        )
        .expect("the scope is valid");
        let task = AgentTaskId::new("task").expect("the task id is valid");
        let goal = AgentGoalId::for_root_task(&task);
        let schema = AgentSchemaRef::new(
            AgentSchemaId::new("result").expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        );
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("definition").expect("the definition id is valid"),
            "The evaluation record budget fixture.",
            schema.clone(),
            schema,
        )
        .expect("the definition is valid");
        let budget = AgentRunBudget::allocate(
            crate::budget::AgentBudgetGrant::from_ceilings(&definition.budgets),
            now,
        );
        let loop_state = AgentLoopState::started(
            task.clone(),
            Some(goal.clone()),
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            definition.version,
            budget,
        );
        let mut state = AgentRunState::unassigned(scope.clone(), now);
        state.run = Some(AgentRun {
            binding: AgentRunBinding::new(scope, task),
            generation: AgentAssignmentGeneration::new(1),
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "input": "x" }))
                .expect("the input is inline-bounded"),
            status: AgentRunStatus::Running,
            loop_state,
            terminal_reason: None,
            settlement: AgentRunSettlementStatus::Owed,
            accepted_at: now,
            terminal_at: None,
        });
        evaluate_goal(
            &mut state,
            AgentGoalEvaluationRequest {
                goal,
                evaluator: crate::definition::AgentPolicyRef::new("evaluator")
                    .expect("the policy ref is valid"),
                criteria_revision: AgentRevisionNumber::INITIAL,
                method: AgentGoalEvaluationMethod::DeterministicAssertion {
                    assertion: crate::definition::AgentPolicyRef::new("assertion")
                        .expect("the policy ref is valid"),
                },
                evidence: Vec::new(),
                requested_by: operator(),
            },
            &AgentEffectPolicies::default(),
            now,
        )
        .expect("the command records the evaluation");
        let effect_id = held_evaluation(&state).effect_id.clone();
        (state, effect_id)
    }

    /// The goal evaluation the run holds.
    fn held_evaluation(state: &AgentRunState) -> &AgentRunEffect {
        state
            .run()
            .expect("the run is held")
            .loop_state
            .effects()
            .iter()
            .find(|effect| effect.kind() == AgentRunEffectKind::GoalEvaluationCall)
            .expect("the evaluation is held")
    }

    /// A result for the held evaluation whose record names `generation` and
    /// serializes past
    /// [`crate::evaluation::AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES`], built as
    /// an older build could have: a valid record, then items pushed onto its
    /// public evidence.
    fn over_budget_result(
        state: &AgentRunState,
        generation: AgentEffectGeneration,
    ) -> AgentRunEffectOutcome {
        use crate::evaluation::{
            goal_evaluation_record_id, AgentGoalEvaluationOutcome, AgentGoalEvaluationRecord,
            AgentGoalEvidenceRef, AGENT_GOAL_EVALUATION_MAX_EVIDENCE,
            AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES, AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES,
        };

        let effect = held_evaluation(state);
        let AgentRunEffectRequest::Evaluation { evaluation } = &effect.request else {
            panic!("the effect carries an evaluation request");
        };
        let mut record = AgentGoalEvaluationRecord::new(
            goal_evaluation_record_id(&state.scope, effect.turn, effect.slot, generation)
                .expect("the record id derives"),
            evaluation.goal.clone(),
            evaluation.evaluator.clone(),
            evaluation.method.kind(),
            evaluation.criteria_revision,
            AgentGoalEvaluationOutcome::Satisfied,
            "scripted",
            Vec::new(),
            None,
            effect.effect_id.clone(),
            generation,
            AgentTimestampMillis::new(2),
        )
        .expect("a small record builds");
        let mut artifact = ArtifactRef {
            artifact_id: "artifact".to_string(),
            kind: rakka_agent_workflow::ArtifactKind::File,
            uri: String::new(),
            checksum: None,
            content_type: None,
            byte_len: None,
            retention_class: None,
            encryption: None,
            redaction: rakka_agent_workflow::RedactionStatus::Unredacted,
            created_at: AgentTimestampMillis::new(1),
            metadata: rakka_agent_workflow::AgentAttributes::default(),
        };
        let base = serde_json::to_vec(&artifact)
            .expect("the artifact encodes")
            .len();
        artifact.uri = "u".repeat(AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES - base);
        record.evidence = (0..AGENT_GOAL_EVALUATION_MAX_EVIDENCE)
            .map(|_| AgentGoalEvidenceRef {
                class: "test-report".to_string(),
                artifact: Some(artifact.clone()),
                digest: None,
            })
            .collect();
        assert!(
            serde_json::to_vec(&record)
                .expect("the record encodes")
                .len()
                > AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES,
            "the record is over its budget"
        );
        AgentRunEffectOutcome::Evaluation {
            record: Box::new(record),
        }
    }

    /// A dispatcher's evaluation result over the record budget is recorded as
    /// the failure this build's dispatcher reports for the same result
    /// (Amendment A2 of issue #259), so it never fills the cell and is never
    /// refused forever. The identity check runs first, so a record naming
    /// another generation is refused as it always was.
    #[test]
    fn an_oversized_evaluation_result_from_a_dispatcher_is_recorded_as_its_failure() {
        let policy = AgentSchemaPolicy::default();
        let policies = AgentEffectPolicies::default();
        let now = AgentTimestampMillis::new(2);
        let (mut state, effect_id) = goal_evaluation_held();
        let generation = held_evaluation(&state).generation;

        let foreign = over_budget_result(&state, generation.next());
        let error = record_effect_result(
            &mut state, &effect_id, generation, 1, 0, foreign, &policy, &policies, now,
        )
        .expect_err("a record naming another generation is refused");
        assert_eq!(error.code(), "effect-outcome-mismatch");

        let oversized = over_budget_result(&state, generation);
        record_effect_result(
            &mut state, &effect_id, generation, 1, 0, oversized, &policy, &policies, now,
        )
        .expect("the oversized result is recorded as a failure");
        let effect = held_evaluation(&state);
        assert_eq!(effect.status, AgentRunEffectStatus::Failed);
        assert_eq!(
            effect.last_error_code.as_deref(),
            Some("evaluation-record-invalid")
        );
        assert!(
            state
                .run()
                .expect("the run is held")
                .loop_state
                .goal_evaluation()
                .is_none(),
            "no record reaches the cell"
        );
    }

    /// An operator's confirmation carrying an evaluation record over the
    /// budget is refused as one carrying an outcome that fails validation is
    /// (Amendment A2 of issue #259), through both paths that carry it. These
    /// free functions can change the state before they refuse, so only the
    /// code is asserted here; the entity commits nothing for a refused
    /// transition (`tests/evidence_reference_bounds.rs`).
    #[test]
    fn an_oversized_evaluation_record_in_a_confirmation_is_refused() {
        let policy = AgentSchemaPolicy::default();
        let policies = AgentEffectPolicies::default();
        let now = AgentTimestampMillis::new(2);
        let parked = || {
            let (mut state, effect_id) = goal_evaluation_held();
            let generation = held_evaluation(&state).generation;
            record_effect_result(
                &mut state,
                &effect_id,
                generation,
                1,
                0,
                AgentRunEffectOutcome::indeterminate(
                    "dispatcher-lost-after-started",
                    "the outcome is unknown",
                ),
                &AgentSchemaPolicy::default(),
                &AgentEffectPolicies::default(),
                now,
            )
            .expect("the park applies");
            let checkpoint_id = state
                .run()
                .expect("the run is held")
                .loop_state
                .open_checkpoints()
                .iter()
                .find(|checkpoint| {
                    checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
                })
                .expect("the park opened its reconciliation checkpoint")
                .checkpoint_id
                .clone();
            (state, effect_id, generation, checkpoint_id)
        };

        let (mut state, effect_id, generation, _) = parked();
        let resolution = AgentEffectResolution::ConfirmedExecuted {
            outcome: Box::new(over_budget_result(&state, generation)),
        };
        let error = resolve_indeterminate_effect(
            &mut state, &effect_id, generation, resolution, &policy, &policies, now,
        )
        .expect_err("an oversized record in a confirmation is refused");
        assert_eq!(error.code(), "effect-policy-invalid");

        let (mut state, _, generation, checkpoint_id) = parked();
        let resolution = AgentEffectResolution::ConfirmedExecuted {
            outcome: Box::new(over_budget_result(&state, generation)),
        };
        let error = resolve_checkpoint(
            &mut state,
            &checkpoint_id,
            operator(),
            reconcile(
                crate::checkpoints::AgentReconciliationDecision::ConfirmedCompleted {
                    resolution: Box::new(resolution),
                },
            ),
            decision_key("oversized"),
            &policy,
            &policies,
            now,
        )
        .expect_err("an oversized record in a checkpoint decision is refused");
        assert_eq!(error.code(), "effect-policy-invalid");
    }
}
