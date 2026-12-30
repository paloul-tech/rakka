//! The durable agent loop.
//!
//! Owns the loop phase enum and the versioned durable loop-state record, plus
//! the execution rule that governs every handler: a transition is bounded, and
//! it persists the next effect or the next wait before it returns. Nothing that
//! matters to the loop lives only in memory, so a crash at any point resumes
//! from the last persisted transition rather than replaying model or tool work.
//!
//! Specification: sections 9.4 and 9.5. Filled by slice 1.5, and retrofitted
//! onto the full effect state machine of [`crate::effect`] in slice 1.7.
//!
//! # The execution rule
//!
//! [Specification 9.5](../../../docs/plans/rakka-agent/spec.md) is two
//! sentences, and everything here follows from them: a handler performs bounded
//! state transitions and never awaits a model, tool, human, peer, or long timer
//! inside itself; and **the run transition persists the next effect or the next
//! wait before it returns**.
//!
//! The loop is therefore not a `while` loop that calls a provider. It is a state
//! machine whose every arrow is one compare-and-set on the run's durable state,
//! and whose every rest position is a durable wait:
//!
//! ```text
//!   PreparingContext ──[persist model effect]──▶ AwaitingModel
//!          ▲                                          ┆
//!          │                                          ┆ (dispatcher returns a durable result command)
//!          │                                          ▼
//!          │                                 EvaluatingModelOutput
//!          │                                     │            │
//!          │              [persist tool effects] │            │ (no tools)
//!          │                                     ▼            │
//!          │                              AwaitingTools       │
//!          │                                     ┆            │
//!          │                                     ┆ (dispatcher)
//!          │                                     ▼            │
//!          │                              RecordingTurn ◀─────┘
//!          │                                     │
//!          │                                     ▼
//!          └────[another iteration]──── DecidingContinuation
//!                                               │
//!                          [persist the result  │
//!                           proposal + exchange]▼
//!                                     the task entity decides
//!                                               ┆
//!                                    ┌──────────┴──────────┐
//!                                    ▼                     ▼
//!                                 Complete        another iteration
//! ```
//!
//! A dotted line (`┆`) is where the run is **not running**: it has persisted a
//! wait, holds no live execution resource, and its entity has passivated. What
//! resumes it is a durable command — an effect result the dispatcher returned
//! through the inbox, or an exchange reply — routed to whichever node owns the
//! shard at that moment
//! ([specification 15](../../../docs/plans/rakka-agent/spec.md)).
//!
//! Two arrows are where the correctness lives:
//!
//! - **`PreparingContext` → `AwaitingModel`** persists the effect *and* the wait
//!   in one compare-and-set. There is no instant at which a run is durably
//!   waiting for an effect that was never recorded. See [`crate::effect`] for
//!   why the effect record must be a field of the run's own state for that to be
//!   true.
//! - **`DecidingContinuation` → the task** persists the result proposal and the
//!   exchange that carries it in one compare-and-set, and then waits for the
//!   task's decision. The run never makes the public task terminal by mutating
//!   its own state ([specification 9.5](../../../docs/plans/rakka-agent/spec.md)):
//!   the task entity's persisted decision is the source of truth for the
//!   validation outcome, and the run's state is the source of truth only for
//!   what the run does about it.

use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};

use rakka_agent_workflow::{
    AgentEffectId, AgentTelemetryContext, AgentTimerId, AgentTimestampMillis, HumanCheckpointId,
    StateSchemaVersion,
};
use serde::{Deserialize, Serialize};

use crate::budget::{AgentBudgetExhaustion, AgentRunBudget};
use crate::checkpoints::{AgentCheckpoint, AgentCheckpointGrant};
use crate::definition::{AgentRevisionNumber, AgentTaskDefinitionId, AgentToolId};
use crate::delegation::{AgentDelegationCell, AgentDelegationStatus, AgentRunDelegationEnvelope};
use crate::effect::{
    AgentEffectError, AgentRunEffect, AgentRunEffectKind, AgentRunEffectStatus, AgentToolResult,
    AGENT_RUN_MAX_PENDING_EFFECTS,
};
use crate::failure::AgentFailureReason;
use crate::identity::{
    AgentDelegationId, AgentGoalId, AgentOperationId, AgentRunScope, AgentTaskId,
    AgentWorkflowInvocationId,
};
use crate::memory::{
    AgentContextSnapshotRef, AgentPromotedMemoryRef, MemoryClassification, MemoryEntryId,
    MemoryEntryRole, MemoryError, MemoryOperationId, MemorySequence, SessionMemoryEntry,
};
use crate::model::AgentModelTurn;
use crate::observability::{
    AgentDecisionDraft, AgentDecisionEvent, AgentDecisionEventVocabulary, AgentDecisionKind,
};
use crate::schema::{
    AgentRecordKind, AgentSchemaError, AgentSchemaPolicy, VersionedAgentRecord,
    CURRENT_AGENT_LOOP_STATE_SCHEMA_VERSION,
};
use crate::task::{
    AgentAcceptedResult, AgentContentDigest, AgentSchemaRef, AgentTaskContent,
    AGENT_TASK_INLINE_CONTENT_MAX_BYTES,
};

/// Version of the loop adapter whose turns a loop-state record carries.
///
/// It is persisted alongside the loop-state schema version
/// ([specification 9.4](../../../docs/plans/rakka-agent/spec.md)) because the
/// two evolve independently: the *shape* of the record is the schema version,
/// and the semantics an adapter gives a turn is this one. Upgrading a model
/// adapter is therefore an explicit migration rather than a silent
/// reinterpretation of the turns the previous adapter wrote
/// ([specification 10.2](../../../docs/plans/rakka-agent/spec.md)).
pub const CURRENT_AGENT_LOOP_ADAPTER_VERSION: AgentRevisionNumber = AgentRevisionNumber::INITIAL;

/// Most session-memory entries a run may owe its store before a flush drains
/// them ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// A turn records at most one assistant entry plus one entry per tool result, so
/// the outbox holds a bounded working set: it is drained on every settle pass,
/// and a transition that would cross the bound fails closed rather than persist an
/// unbounded record — the same discipline the effect list and the task history
/// outbox keep. A run with no session memory configured never records into it, so
/// it stays empty and adds nothing to the run's durable state.
pub const AGENT_RUN_SESSION_OUTBOX_CAPACITY: usize = 32;

/// Most decision events a run may owe its sink before the oldest are dropped.
///
/// Decision events are observability, never correctness
/// ([specification 17.1](../../../docs/plans/rakka-agent/spec.md)): where the
/// session-memory outbox fails a transition closed at its bound — a snapshot
/// depends on what it holds — the decision outbox is a bounded ring that
/// drops its *oldest unflushed* event and counts the drop, because a
/// transition that failed over telemetry would make observability a
/// correctness input. Drops are visible through
/// [`AgentLoopState::decision_drops`]. The ring is bounded by bytes as well,
/// at [`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`], and whichever bound an event
/// would cross first is the one that drops.
pub const AGENT_RUN_DECISION_OUTBOX_CAPACITY: usize = 32;

/// Most bytes the decision events a run owes its sink may hold, summed over
/// each owed event's serialized `serde_json` length.
///
/// The count bound alone does not bound the record. Under maximal
/// identifiers one event is about 8.5 KiB, so a full ring of
/// [`AGENT_RUN_DECISION_OUTBOX_CAPACITY`] events, which is what a sink that
/// stays down leaves, would be over 270 KiB, past the run's materialized
/// bound. A decision whose event would cross either bound drops the oldest
/// owed events until it fits, counting each drop. An event larger than this
/// bound on its own is dropped and counted instead, its sequence consumed,
/// so a replay reader sees the hole.
///
/// The room for it is in the run's growth reserve, not in its admission
/// budget:
/// [`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`](crate::AGENT_RUN_STATE_GROWTH_RESERVE_BYTES)
/// holds an ordinary turn *and* a full outbox at this bound. A transition's
/// decision events are sealed into the record after the transition has
/// measured it, so a stored record can be larger than what was measured by the
/// events sealed since. No transition is refused over them, however full the
/// outbox is
/// ([specification 17.1](../../../docs/plans/rakka-agent/spec.md)): a step that
/// starts new work and a command that writes memory or evaluates a goal can be
/// refused for the record's size, and both measure it without the events it
/// owes.
///
/// Sized by measurement on 2026-11-03, at `f3e7653`, by
/// `the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox`.
/// The maximal working set grows the record by 89538 bytes. One maximal
/// event, with maximal identifiers and goal, is 8726 bytes. The former 96 KiB
/// reserve left 8766 bytes of slack: 40 bytes over one event, and short of
/// one once the outbox's own field names are counted. So, by the owner's
/// ruling, the reserve and the materialized bound both rose by 32 KiB,
/// keeping the admission budget at 80 KiB. The outbox takes 40 KiB of the
/// 128 KiB reserve, room for four maximal events: 89538 + 40960, plus the
/// outbox's own field names, separators and counters (at most 131 bytes),
/// fits 131072 with 443 to spare; the proof asserts that worst case directly.
/// Its fill of maximal events ends owing four, 34904 bytes, with the record
/// grown by 124509.
pub const AGENT_RUN_DECISION_OUTBOX_MAX_BYTES: usize = 40 * 1024;

/// Most settled memory-promotion receipts a run's loop state retains.
///
/// A receipt is provenance, never correctness — the private store is the
/// source of truth for what a promotion wrote
/// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)) — so the
/// list is a bounded ring: one past the bound drops the oldest receipt rather
/// than growing the run's durable state. The list is also held to a byte
/// budget, [`AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES`].
pub const AGENT_RUN_MAX_MEMORY_PROMOTIONS: usize = 16;

/// Most bytes the settled memory-promotion receipt list may serialize to.
///
/// The count bound alone left the list's size to the receipts: a receipt
/// names as many memories as the promotion wrote, so sixteen of them could
/// fill a run's record. Past this budget the oldest receipts drop first, and
/// a receipt larger than the whole budget is not kept at all — the private
/// store, not the list, is the source of truth. The budget applies where a
/// receipt is recorded or the list is trimmed, never when a stored loop state
/// decodes.
pub const AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES: usize = 16 * 1024;

/// The bounded receipt of one settled memory promotion: which effect promoted,
/// and the identities and revisions the store now holds — never content
/// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentMemoryPromotionRecord {
    /// The promotion effect the receipt settles.
    pub effect_id: AgentEffectId,
    /// The memories the promotion wrote or converged on.
    pub promoted: Vec<AgentPromotedMemoryRef>,
    /// When the receipt was recorded.
    pub recorded_at: AgentTimestampMillis,
}

/// How a goal evaluation or a memory promotion failed (issue #294).
///
/// The run goes on after either fails, and the failed effect leaves the record
/// when the run next records a turn. This stays, so that whoever asked for the
/// effect can still read how it ended. Codes and identities only, never
/// content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AgentRunEffectFailure {
    /// The effect that failed.
    pub effect_id: AgentEffectId,
    /// `failed` when it was refused or could not run, `exhausted` when its
    /// attempts were spent.
    pub status: AgentRunEffectStatus,
    /// Stable code of the failure, as the effect recorded it: the executor's
    /// own code when it refused, or a code such as
    /// `evaluation-executor-missing`. At most 512 serialized bytes.
    pub error_code: String,
    /// Which decision failed it, when the outcome named one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_reason: Option<AgentFailureReason>,
    /// When the run recorded the failure.
    pub failed_at: AgentTimestampMillis,
}

/// Where one run stands in its durable loop
/// ([specification 9.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// The phase is durable state, not a program counter: it is what a run
/// re-materialized on another pod reads in order to know what to do next,
/// without rerunning a decision it has already made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentLoopPhase {
    /// Assemble the immutable context snapshot and persist the model effect.
    PreparingContext,
    /// A model effect is outstanding. The run is not executing.
    AwaitingModel,
    /// A model turn has been recorded and is being acted on.
    EvaluatingModelOutput,
    /// One or more tool effects are outstanding. The run is not executing.
    AwaitingTools,
    /// A closed fan-in group awaits its children's durable results. The run
    /// is not executing and not resident: each result is an inter-entity
    /// exchange that re-activates the owner, and the fan-in resolution is
    /// what completes the awaiting turn ([specification 8.7]).
    ///
    /// [specification 8.7]: ../../../docs/plans/rakka-agent/spec.md
    AwaitingChildren,
    /// Fold the turn into the durable session.
    RecordingTurn,
    /// Decide what follows the turn: propose the result, or iterate again.
    DecidingContinuation,
    /// The run is suspended by policy or by an administrative decision.
    Suspended,
    /// The loop is finished.
    Complete,
}

impl AgentLoopPhase {
    /// Stable kebab-case label for errors, logs, and bounded metric labels.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::PreparingContext => "preparing-context",
            Self::AwaitingModel => "awaiting-model",
            Self::EvaluatingModelOutput => "evaluating-model-output",
            Self::AwaitingTools => "awaiting-tools",
            Self::AwaitingChildren => "awaiting-children",
            Self::RecordingTurn => "recording-turn",
            Self::DecidingContinuation => "deciding-continuation",
            Self::Suspended => "suspended",
            Self::Complete => "complete",
        }
    }

    /// Whether the run can advance this phase on its own, with no external
    /// input.
    ///
    /// This is what makes the loop crank: the entity performs *executable*
    /// phases one bounded transition at a time until it reaches one that is not
    /// — which is by definition a durable wait — and then it passivates.
    ///
    /// [`Self::DecidingContinuation`] is executable only until the run has
    /// proposed its result. After that it is waiting for the task's decision, so
    /// the run consults its own persisted proposal and not this flag alone.
    #[must_use]
    pub const fn is_executable(self) -> bool {
        matches!(
            self,
            Self::PreparingContext
                | Self::EvaluatingModelOutput
                | Self::RecordingTurn
                | Self::DecidingContinuation
        )
    }

    /// Whether the phase is a durable wait on an effect or on children.
    #[must_use]
    pub const fn is_waiting(self) -> bool {
        matches!(
            self,
            Self::AwaitingModel | Self::AwaitingTools | Self::AwaitingChildren
        )
    }
}

impl Display for AgentLoopPhase {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// The result proposal a run has persisted and not yet settled
/// ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)).
///
/// The run persists it *before* the exchange that carries it, so a run lost
/// before the send re-drives the same proposal under the same id rather than
/// composing a second one — and a duplicate proposal id returns the task's
/// original decision rather than validating twice.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRunProposal {
    /// The stable proposal identity, derived from the run and the turn.
    pub proposal_id: AgentOperationId,
    /// The turn that proposed it.
    pub turn: u64,
    /// The schema the proposed result is expressed in.
    pub result_schema: AgentSchemaRef,
    /// The task definition it was proposed under.
    pub definition_id: AgentTaskDefinitionId,
    /// The revision of that definition. A mismatch fails closed at the task.
    pub definition_version: AgentRevisionNumber,
    /// A fingerprint of the proposed content, so an operator reading history can
    /// tell one proposal from another.
    pub digest: AgentContentDigest,
    /// When the run persisted it.
    pub proposed_at: AgentTimestampMillis,
}

/// The top-up a run is waiting on after it exhausted its escrowed allocation
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// A run that exhausts its budget parks with this record rather than failing at
/// once: it asks its parent for more allocation through a deduplicated
/// `BudgetAllocation` exchange, and resumes if the grant relieves the ceiling it
/// hit. The record carries the exhaustion so the run can terminate with the
/// original structured reason if the parent has nothing to give, and the
/// sequence so a re-driven request returns the parent's original grant rather
/// than debiting it twice.
///
/// The run's status stays `Running` while it holds this: a pending inter-entity
/// exchange is the run's own durable outbox, re-driven by the courier, not a
/// residency wait — the same argument the result-proposal exchange makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentPendingTopUp {
    /// Which top-up this is for the run, counting from one. It fences the
    /// replay window the exchange journal's bounded ring cannot.
    pub sequence: u64,
    /// The ceiling the run reached, carried to the parent so it decides on
    /// facts and kept so the run can fail with the original reason.
    pub exhaustion: AgentBudgetExhaustion,
}

/// What the send step makes `Ready` in one transition
/// ([`AgentLoopState::send_plan`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AgentSendPlan {
    /// Effects to make `Ready`, in the order they are marked.
    pub(crate) ready: Vec<AgentEffectId>,
    /// Set when step 3 would take a call and either of the run's time limits
    /// is reached: it carries that limit's exhaustion, the elapsed limit's
    /// when both are reached, as that one is checked first. `ready` then
    /// holds step 1's effects alone, and the run ends for time instead of
    /// sending the calls step 3 took.
    ///
    /// A caller that finds it set must end the run, then plan again as a
    /// run that is winding down, and mark only that plan's `ready`. It must
    /// never mark this plan's: step 1 took its effects for a live run, and a
    /// kind the wind-down fence forbids, made `Ready` beside the end, would
    /// never be sent.
    pub(crate) past_deadline: Option<AgentBudgetExhaustion>,
}

/// The durable, versioned loop state of one run
/// ([specification 9.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// It carries what the next transition needs and nothing that could grow without
/// bound: no conversation, no tool-payload history, no observations. A turn's
/// content belongs in session memory (slice 1.11) and in artifacts; the loop
/// keeps only the working set of the turn in flight, and clears it when the turn
/// is recorded, so a run that iterates a hundred times persists no more than a
/// run that iterates once
/// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)).
///
/// Content capture is off by default
/// ([specification 17.14](../../../docs/plans/rakka-agent/spec.md)), and a
/// resolved credential never appears here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentLoopState {
    schema_version: StateSchemaVersion,
    adapter_version: AgentRevisionNumber,
    goal: Option<AgentGoalId>,
    task: AgentTaskId,
    turn: u64,
    phase: AgentLoopPhase,
    agent_definition_revision: AgentRevisionNumber,
    agent_settings_revision: AgentRevisionNumber,
    task_definition_version: AgentRevisionNumber,
    context_snapshot: Option<AgentContextSnapshotRef>,
    effects: Vec<AgentRunEffect>,
    /// The slot the next effect of the current turn takes: monotonic within
    /// the turn, reset by [`Self::begin_turn`], and *not* reset by
    /// [`Self::clear_turn`]. Counting only the effects still held — the
    /// derivation before this field — restarted at zero once a turn's
    /// resolved effects were dropped, so an effect committed while the run
    /// rested on its result proposal, or after it had ended, re-derived the
    /// identity of the turn's resolved model call. Serde-defaulted to zero
    /// for a record persisted before it; [`Self::next_effect_slot`] keeps the
    /// held count as a floor so such a record allocates exactly as before.
    #[serde(default)]
    next_slot: usize,
    /// Whether a new run may repeat this one (issue #254). Set when the run
    /// starts, and cleared for good by the first of these:
    ///
    /// - a call that is not safe to repeat;
    /// - a definitive failure that fails the run;
    /// - a checkpoint that was denied or expired;
    /// - an abandoned reconciliation;
    /// - a cancel;
    /// - a record too full for the run's next call (issue #266).
    ///
    /// `None` is a record an older build wrote, and reads as not repeatable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repeatable: Option<bool>,
    pending_turn: Option<Box<AgentModelTurn>>,
    tool_results: Vec<AgentToolResult>,
    proposal: Option<AgentRunProposal>,
    accepted_result: Option<Box<AgentAcceptedResult>>,
    feedback: Option<String>,
    budget: AgentRunBudget,
    #[serde(default)]
    pending_top_up: Option<AgentPendingTopUp>,
    pending_checkpoint: Option<HumanCheckpointId>,
    pending_timer: Option<AgentTimerId>,
    /// The checkpoints the run has opened ([specification 12](../../../docs/plans/rakka-agent/spec.md)).
    /// The gates still waiting for an answer are bounded by
    /// [`AGENT_RUN_MAX_PENDING_EFFECTS`]: at most one per effect a turn gates.
    /// A reconciliation checkpoint is never refused by count, so an unknown
    /// outcome always gets its checkpoint.
    #[serde(default)]
    open_checkpoints: Vec<AgentCheckpoint>,
    /// The digest-bound grants a resolved checkpoint issued, keyed implicitly by
    /// the effect id and generation each binds. A grant lives only until its
    /// effect resolves, then leaves with the turn.
    #[serde(default)]
    checkpoint_grants: Vec<AgentCheckpointGrant>,
    /// The session-memory entries a recorded turn owes its store, drained by the
    /// run entity's flush ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
    /// It is populated only when the run entity is wired with a session-memory
    /// backend; an unwired run leaves it empty, so an existing run's durable
    /// state is unchanged. The loop keeps no turn content of its own — the outbox
    /// holds only what it still owes the store, and it is cleared as each entry
    /// is durably appended.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    session_outbox: Vec<SessionMemoryEntry>,
    /// How many session-memory entries this run has assigned a sequence, so the
    /// next entry's monotonic order key is stable across a re-driven transition.
    #[serde(default, skip_serializing_if = "is_zero")]
    session_sequence: u64,
    /// Trace context of the assignment that created this run, recorded once
    /// when the run is created and never changed by a later exchange (issue
    /// #224). It is what a resume after plain passivation links back to when
    /// no checkpoint, effect, or timer holds the parked span
    /// ([specification 17.5](../../../docs/plans/rakka-agent/spec.md)). Every
    /// effect a transition commits is stamped from it. Observability only,
    /// never correctness: a loop state persisted before this field decodes to
    /// the empty context, and no transition reads it to decide anything.
    #[serde(default)]
    telemetry: AgentTelemetryContext,
    /// The decision events recorded transitions owe the sink, drained by the
    /// settle pass after each transition commits
    /// ([specification 17.7](../../../docs/plans/rakka-agent/spec.md),
    /// [17.13](../../../docs/plans/rakka-agent/spec.md)). Populated only when
    /// the run entity is wired with a decision-event sink; a ring bounded by
    /// count and by bytes, so overflow drops the oldest owed event rather
    /// than failing the transition.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    decision_outbox: Vec<AgentDecisionEvent>,
    /// How many decision events this run has assigned a sequence, so an
    /// event's monotonic order key is stable across a re-driven transition.
    #[serde(default, skip_serializing_if = "is_zero")]
    decision_sequence: u64,
    /// How many owed decision events the bounded ring has dropped, which is
    /// the bounded visibility [specification 17.1](../../../docs/plans/rakka-agent/spec.md)
    /// requires of telemetry loss.
    #[serde(default, skip_serializing_if = "is_zero")]
    decision_drops: u64,
    /// The decisions the transition in flight has queued and the seal has not
    /// yet committed ([`AgentLoopState::queue_decision`],
    /// [`AgentLoopState::commit_decisions`]). Transient: never serialized, so
    /// every loaded record starts with an empty list, and never counted in
    /// equality, so a state comparison sees only what the record persists.
    #[serde(skip)]
    pending_decisions: AgentPendingDecisions,
    /// Bounded receipts of settled memory promotions
    /// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)):
    /// identities and revisions only, never content. A ring capped at
    /// [`AGENT_RUN_MAX_MEMORY_PROMOTIONS`]; the private store is the source of
    /// truth, so overflow drops the oldest receipt. A loop state persisted
    /// before this field decodes to the empty list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    memory_promotions: Vec<AgentMemoryPromotionRecord>,
    /// The completed goal evaluation the run holds until — and after — the
    /// exchange carrying it to the coordinating task settles
    /// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)). One
    /// cell: a run evaluates its goal one evaluation at a time, and a new
    /// evaluation replaces a settled cell. A loop state persisted before this
    /// field decodes without one.
    #[serde(default)]
    goal_evaluation: Option<Box<AgentGoalEvaluationCell>>,
    /// The delegations this run has committed, keyed by their derived
    /// identity ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)).
    /// Each cell holds the record persisted before its send and where the
    /// delegation stands; the map is bounded by
    /// [`crate::delegation::AGENT_RUN_MAX_DELEGATIONS`] at the interception
    /// door. A loop state persisted before this field decodes to the empty
    /// map.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    delegations: BTreeMap<AgentDelegationId, Box<AgentDelegationCell>>,
    /// The delegation authority the assignment carried: goal-scope skill and
    /// tool narrowing, advisory ceilings, and the lineage/depth of the task
    /// this run serves. A loop state persisted before this field decodes
    /// without one, which means no goal narrowing.
    #[serde(default)]
    delegation_envelope: Option<Box<AgentRunDelegationEnvelope>>,
    /// The run's one durable fan-out group, opened in the compare-and-set
    /// that commits its first delegation and replaced by the next delegation
    /// after resolution ([specification 8.7]). A loop state persisted before
    /// this field decodes without one.
    ///
    /// [specification 8.7]: ../../../docs/plans/rakka-agent/spec.md
    #[serde(default)]
    fan_in: Option<Box<crate::fan_in::AgentFanInCell>>,
    /// The workflow invocations this run has committed, keyed by their
    /// derived identity ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)).
    /// Each cell holds the record persisted before its start and where the
    /// invocation stands; the combined delegation-and-invocation count is
    /// bounded by [`crate::fan_in::AGENT_RUN_MAX_FAN_IN_MEMBERS`] at the
    /// interception door. A loop state persisted before this field decodes to
    /// the empty map.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    workflow_invocations:
        BTreeMap<AgentWorkflowInvocationId, Box<crate::workflow_tool::AgentWorkflowInvocationCell>>,
    /// The run's one handoff, committed in the same compare-and-set as its
    /// send effect ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    /// At most one, ever unsettled: an unresolved or accepted cell fences the
    /// run from new work, a settled refusal or failure may be replaced by a
    /// later attempt, and an accepted transfer terminates the run. A loop
    /// state persisted before this field decodes without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    handoff: Option<Box<crate::coordination::AgentHandoffCell>>,
    /// How the last goal evaluation to fail did so, until the next one is
    /// committed (issue #294). A loop state persisted before this field
    /// decodes without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed_evaluation: Option<Box<AgentRunEffectFailure>>,
    /// The same for the last memory promotion to fail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed_promotion: Option<Box<AgentRunEffectFailure>>,
}

/// One completed goal evaluation and where its report to the coordinating
/// task stands ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// The exchange operation id is derived when the outcome is applied — a pure
/// function of the effect generation that produced the record — so a re-drive
/// after any crash re-owes the identical exchange and the journal deduplicates
/// it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentGoalEvaluationCell {
    /// The completed record.
    pub record: Box<crate::evaluation::AgentGoalEvaluationRecord>,
    /// The derived operation id of the exchange that reports the record.
    pub exchange_operation_id: AgentOperationId,
    /// When the evaluation's outcome was applied.
    pub completed_at: AgentTimestampMillis,
    /// Whether the exchange settled — the task accepted or refused it. For a
    /// root's own run, acceptance is the decision door's: the goal was
    /// decided. For an epoch's run it means only that the epoch's task kept
    /// the verdict; the root decides when the epoch's result arrives, and may
    /// still turn it down (issue #293).
    #[serde(default)]
    pub reported: bool,
    /// The task's refusal code, when it refused. A refused evaluation is
    /// settled, never re-driven: the caller re-evaluates.
    #[serde(default)]
    pub refusal: Option<String>,
}

/// One decision a transition queued, waiting for the seal to commit it.
#[derive(Debug, Clone)]
enum AgentPendingDecision {
    /// The event, assembled when it was queued and owed only its sequence.
    Assembled(Box<AgentDecisionEvent>),
    /// A draft of this kind whose derived identity could not be formed.
    Unformable(AgentDecisionKind),
}

impl AgentPendingDecision {
    /// What the queued decision decides.
    fn kind(&self) -> AgentDecisionKind {
        match self {
            Self::Assembled(event) => event.kind,
            Self::Unformable(kind) => *kind,
        }
    }
}

/// The decisions the transition in flight has queued, in the order it queued
/// them.
///
/// The list is transient by construction: it is never serialized, and two
/// lists always compare equal, so the host's unchanged-state comparison and
/// every other comparison of a loop state behave exactly as they did before
/// decisions were queued rather than recorded in place.
#[derive(Debug, Clone, Default)]
struct AgentPendingDecisions(Vec<AgentPendingDecision>);

impl PartialEq for AgentPendingDecisions {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// Whether a defaulted count is zero, so it is omitted from a run's serialized
/// state until the run actually uses session memory.
fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// The bytes one owed decision event adds to the run's serialized record,
/// as [`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`] counts them. An event that
/// cannot be encoded could not be persisted either, so it measures as too
/// large to keep.
fn encoded_len(event: &AgentDecisionEvent) -> usize {
    serde_json::to_vec(event).map_or(usize::MAX, |bytes| bytes.len())
}

impl AgentLoopState {
    /// The loop state of a run that has just accepted its assignment.
    #[must_use]
    pub fn started(
        task: AgentTaskId,
        goal: Option<AgentGoalId>,
        agent_definition_revision: AgentRevisionNumber,
        agent_settings_revision: AgentRevisionNumber,
        task_definition_version: AgentRevisionNumber,
        budget: AgentRunBudget,
    ) -> Self {
        Self {
            schema_version: CURRENT_AGENT_LOOP_STATE_SCHEMA_VERSION,
            adapter_version: CURRENT_AGENT_LOOP_ADAPTER_VERSION,
            goal,
            task,
            turn: 1,
            phase: AgentLoopPhase::PreparingContext,
            agent_definition_revision,
            agent_settings_revision,
            task_definition_version,
            context_snapshot: None,
            effects: Vec::new(),
            next_slot: 0,
            repeatable: Some(true),
            pending_turn: None,
            tool_results: Vec::new(),
            proposal: None,
            accepted_result: None,
            feedback: None,
            budget,
            pending_top_up: None,
            pending_checkpoint: None,
            pending_timer: None,
            open_checkpoints: Vec::new(),
            checkpoint_grants: Vec::new(),
            session_outbox: Vec::new(),
            session_sequence: 0,
            telemetry: AgentTelemetryContext::default(),
            decision_outbox: Vec::new(),
            decision_sequence: 0,
            decision_drops: 0,
            pending_decisions: AgentPendingDecisions::default(),
            memory_promotions: Vec::new(),
            goal_evaluation: None,
            delegations: BTreeMap::new(),
            delegation_envelope: None,
            fan_in: None,
            workflow_invocations: BTreeMap::new(),
            handoff: None,
            failed_evaluation: None,
            failed_promotion: None,
        }
    }

    /// Whether a new run may repeat this one (issue #254). A record without
    /// the flag says no.
    pub(crate) fn is_repeatable(&self) -> bool {
        self.repeatable == Some(true)
    }

    /// Records that no new run may repeat this one, for any of the reasons the
    /// `repeatable` field lists. A record without the flag stays without it.
    pub(crate) fn clear_repeatable(&mut self) {
        if self.repeatable.is_some() {
            self.repeatable = Some(false);
        }
    }

    /// Records the run's trace context.
    ///
    /// The run participant calls it once, when an assignment creates the run,
    /// with the context that assignment carried (issue #224). A refusal or a
    /// repeat of the assignment never reaches it, so the context does not
    /// follow later exchanges. A caller that records a context afterwards
    /// replaces the one every later segment and derived span identity reads.
    ///
    /// The context is admitted through
    /// [`crate::observability::sanitize_agent_telemetry_context`]: strict on
    /// write so the read side never has to fail closed over telemetry. An
    /// entity never invents context: a run created without one keeps none.
    pub fn record_telemetry(&mut self, telemetry: AgentTelemetryContext) {
        self.telemetry = crate::observability::sanitize_agent_telemetry_context(telemetry);
    }

    /// Trace context of the assignment that created this run.
    #[must_use]
    pub const fn telemetry(&self) -> &AgentTelemetryContext {
        &self.telemetry
    }

    /// Queues one decision the committing transition made
    /// ([specification 17.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The event is assembled *now*, from the loop's turn, phase, task and
    /// goal, revisions, context snapshot and telemetry as they stand at the
    /// moment of the decision — so a decision a transition makes before it
    /// advances the turn keeps the turn it was made in. Its identity is
    /// derived from the run, that turn, and the draft's slot. Only the
    /// sequence is left for [`Self::commit_decisions`], which the run
    /// participant's seal calls once per write; a site never needs to know
    /// whether decision events are on. A draft whose identity cannot be
    /// formed is queued as such, for the commit to count.
    pub(crate) fn queue_decision(
        &mut self,
        scope: &AgentRunScope,
        draft: AgentDecisionDraft,
        now: AgentTimestampMillis,
    ) {
        let kind = draft.kind();
        let pending = match AgentDecisionEvent::assemble(
            scope,
            Some(self.task.clone()),
            self.goal.clone(),
            self.turn,
            self.phase,
            self.agent_definition_revision,
            self.agent_settings_revision,
            self.context_snapshot.clone(),
            self.telemetry.clone(),
            draft,
            now,
        ) {
            Ok(event) => AgentPendingDecision::Assembled(Box::new(event)),
            Err(_) => AgentPendingDecision::Unformable(kind),
        };
        self.pending_decisions.0.push(pending);
    }

    /// Commits the queued decisions into the owed outbox, in the order they
    /// were queued, and leaves the list empty.
    ///
    /// A decision of a kind `vocabulary` does not write is discarded before it
    /// is given a sequence, so it leaves neither a hole nor a drop. An event
    /// whose derived identity is already owed is the same decision recorded
    /// again by a re-driven transition, and is skipped without a sequence.
    ///
    /// The outbox is a bounded ring, bounded by count
    /// ([`AGENT_RUN_DECISION_OUTBOX_CAPACITY`]) and by serialized bytes
    /// ([`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`]): a decision that would cross
    /// either bound drops the oldest owed events until it fits and counts each
    /// drop, never failing the transition — telemetry is not a correctness
    /// input. An event larger than the byte bound on its own, and a draft
    /// whose derived identity could not be formed, are dropped and counted the
    /// same way. Either way the sequence is *consumed*, so the loss leaves a
    /// hole a replay can see. A drop that silently reused its sequence would
    /// hand the sink a contiguous stream missing an event, which is precisely
    /// the silent gap [specification 17.13](../../../docs/plans/rakka-agent/spec.md)
    /// forbids a replay cursor to cross.
    pub(crate) fn commit_decisions(&mut self, vocabulary: AgentDecisionEventVocabulary) {
        let pending = std::mem::take(&mut self.pending_decisions.0);
        if pending.is_empty() {
            return;
        }
        // Summed once per commit, then kept current as events leave and
        // join, rather than re-summed for every event the commit adds.
        let mut owed_bytes = self
            .decision_outbox
            .iter()
            .map(encoded_len)
            .fold(0_usize, usize::saturating_add);
        for pending in pending {
            if !vocabulary.writes(pending.kind()) {
                continue;
            }
            let mut event = match pending {
                AgentPendingDecision::Assembled(event) => event,
                AgentPendingDecision::Unformable(_) => {
                    self.decision_sequence = self.decision_sequence.saturating_add(1);
                    self.decision_drops = self.decision_drops.saturating_add(1);
                    continue;
                }
            };
            if self
                .decision_outbox
                .iter()
                .any(|owed| owed.operation_id == event.operation_id)
            {
                continue;
            }
            // Stamped, and cut to the fields its vocabulary writes, before it
            // is measured: the bound counts the bytes the record will hold.
            let sequence = self.decision_sequence.saturating_add(1);
            event.stamp(sequence, vocabulary);
            self.decision_sequence = sequence;
            let size = encoded_len(&event);
            if size > AGENT_RUN_DECISION_OUTBOX_MAX_BYTES {
                // Evicting every owed event would still not make room.
                self.decision_drops = self.decision_drops.saturating_add(1);
                continue;
            }
            while !self.decision_outbox.is_empty()
                && (self.decision_outbox.len() >= AGENT_RUN_DECISION_OUTBOX_CAPACITY
                    || owed_bytes.saturating_add(size) > AGENT_RUN_DECISION_OUTBOX_MAX_BYTES)
            {
                let evicted = self.decision_outbox.remove(0);
                owed_bytes = owed_bytes.saturating_sub(encoded_len(&evicted));
                self.decision_drops = self.decision_drops.saturating_add(1);
            }
            owed_bytes = owed_bytes.saturating_add(size);
            self.decision_outbox.push(*event);
        }
    }

    /// Discards the queued decisions: what the seal does for a run with no
    /// decision-event sink, which records nothing.
    pub(crate) fn discard_pending_decisions(&mut self) {
        self.pending_decisions.0.clear();
    }

    /// The decision events recorded transitions still owe the sink.
    #[must_use]
    pub fn decision_outbox(&self) -> &[AgentDecisionEvent] {
        &self.decision_outbox
    }

    /// How many owed decision events the bounded ring has dropped.
    #[must_use]
    pub const fn decision_drops(&self) -> u64 {
        self.decision_drops
    }

    /// The durable decision-event cursor: how many decisions this run has
    /// assigned a sequence.
    #[must_use]
    pub const fn decision_sequence(&self) -> u64 {
        self.decision_sequence
    }

    /// Drops the owed decision events the sink durably accepted.
    pub(crate) fn clear_flushed_decisions(&mut self, flushed: &[AgentOperationId]) {
        self.decision_outbox
            .retain(|owed| !flushed.contains(&owed.operation_id));
    }

    /// The version of the adapter whose turns this state carries.
    #[must_use]
    pub const fn adapter_version(&self) -> AgentRevisionNumber {
        self.adapter_version
    }

    /// The task this run serves. Fixed for the run's lifetime.
    #[must_use]
    pub const fn task(&self) -> &AgentTaskId {
        &self.task
    }

    /// The collaborative goal the run contributes to.
    #[must_use]
    pub const fn goal(&self) -> Option<&AgentGoalId> {
        self.goal.as_ref()
    }

    /// The current turn, counting from one.
    #[must_use]
    pub const fn turn(&self) -> u64 {
        self.turn
    }

    /// Where the loop stands.
    #[must_use]
    pub const fn phase(&self) -> AgentLoopPhase {
        self.phase
    }

    /// The agent definition revision the run was assigned under.
    #[must_use]
    pub const fn agent_definition_revision(&self) -> AgentRevisionNumber {
        self.agent_definition_revision
    }

    /// The agent settings revision the run pinned at acceptance.
    ///
    /// Run-pinned settings fields resolve against this revision for the run's
    /// whole life; turn-bound and immediate-safety fields resolve against the
    /// agent's *current* revision at each turn
    /// ([specification 7.2](../../../docs/plans/rakka-agent/spec.md), and
    /// [`crate::definition::effective_settings_for_turn`], which is that
    /// resolution). Slice 1.8 performs it at dispatch, which is the only place
    /// an immediate-safety revocation can be enforced.
    #[must_use]
    pub const fn agent_settings_revision(&self) -> AgentRevisionNumber {
        self.agent_settings_revision
    }

    /// The task definition revision the run proposes its result under.
    #[must_use]
    pub const fn task_definition_version(&self) -> AgentRevisionNumber {
        self.task_definition_version
    }

    /// The snapshot the current model effect was prepared against.
    #[must_use]
    pub const fn context_snapshot(&self) -> Option<&AgentContextSnapshotRef> {
        self.context_snapshot.as_ref()
    }

    /// Every effect the run holds.
    #[must_use]
    pub fn effects(&self) -> &[AgentRunEffect] {
        &self.effects
    }

    /// Every effect the run is still waiting on.
    pub fn outstanding_effects(&self) -> impl Iterator<Item = &AgentRunEffect> {
        self.effects.iter().filter(|effect| effect.is_outstanding())
    }

    /// The attempts the run's uncounted calls still out hold (issue #257):
    /// the sum of `max_attempts` over every `Pending` or `Ready`
    /// compensation, workflow cancel, memory promotion and claim append.
    ///
    /// Each reserved its `max_attempts` when it was committed, or when its
    /// new generation began, and releases them when it resolves, so this is
    /// what those calls hold in the run's reserved attempts. It is worked out
    /// from the calls, never stored: a stored count would not be lowered by
    /// an older build that settles one of them. A reservation an earlier
    /// build leaked belongs to no call here, so it stays counted against the
    /// agent. The run's attempts are checked against its own, less this
    /// ([`AgentRunBudget::reserve_attempts`]).
    #[must_use]
    pub fn attempts_held_uncounted(&self) -> u64 {
        self.outstanding_effects()
            .filter(|effect| !effect.kind().counts_against_attempts())
            .map(|effect| u64::from(effect.max_attempts))
            .fold(0, u64::saturating_add)
    }

    /// How many calls the run has out against its limit on calls at once:
    /// every `Ready` effect whose kind is not
    /// [`outside_the_turn`](crate::AgentRunEffectKind::outside_the_turn).
    ///
    /// This is the one count of slots taken. The send step reads it to decide
    /// how many waiting calls it may send, and nothing else counts the level.
    ///
    /// A `Pending` effect holds no slot, whether it waits behind its gate or
    /// for a slot. A memory promotion and a claim append hold none either:
    /// each copies work the run already recorded, and the run never waits
    /// for one. Every other kind holds a slot while it is `Ready`. For a
    /// delegation or a workflow start, that is only while it is handed over:
    /// its effect settles then, and the child's own work is bound by limits
    /// of its own. A call whose outcome is unknown gives its slot up.
    #[must_use]
    pub fn calls_at_once(&self) -> usize {
        self.effects
            .iter()
            .filter(|effect| {
                effect.status == crate::effect::AgentRunEffectStatus::Ready
                    && effect.kind().holds_a_slot()
            })
            .count()
    }

    /// Which `Pending` effects the send step makes `Ready` now, decided from
    /// this state alone.
    ///
    /// 1. Every dispatchable `Pending` effect of a kind a turn does not commit
    ///    ([`committed_by_a_turn`](crate::AgentRunEffectKind::committed_by_a_turn)):
    ///    a compensation, a memory write, a goal evaluation and a workflow
    ///    cancel go out at once, as they always did. When `winding_down`, only
    ///    the kinds exempt from the fence go
    ///    ([`exempt_from_wind_down_fence`](crate::AgentRunEffectKind::exempt_from_wind_down_fence)),
    ///    and the plan stops there.
    /// 2. The free slots: the limit on calls at once, less the calls out
    ///    ([`Self::calls_at_once`]), less the effects step 1 takes that will
    ///    hold one. With no limit, every slot is free.
    /// 3. The dispatchable `Pending` effects a turn commits — model calls,
    ///    tool calls, A2A sends and workflow starts — up to the free slots:
    ///    those that hold a grant first, then the rest, each in the order the
    ///    run recorded them.
    ///
    /// A goal evaluation or a workflow cancel that goes out at once in step 1
    /// can take the level past the limit. The turn's calls then wait until it
    /// is below the limit again. A call behind its gate is not dispatchable,
    /// so it is skipped and holds nobody up.
    ///
    /// Approved calls go first because an approval can run out. Going first
    /// shortens the wait, and cannot rule the case out: an approval that runs
    /// out while its call waits behind a longer one is refused by the
    /// dispatcher once the call goes out, and that ends the run as a late
    /// approval does. The gate is not opened again.
    ///
    /// **The time limits.** A turn checks the run's two time limits when it
    /// commits its calls, and a call can go out long after: it waits for a
    /// slot, or behind its gate for a person, or a crash leaves it unsent
    /// until recovery. So, in every run, step 3 checks both limits at `now`
    /// before it sends a call it took: the elapsed deadline, then active
    /// time (`AgentRunBudget::check_time`). If either is reached, it sends
    /// none of the calls it took, however late a person approved them:
    /// `ready` holds step 1's effects alone, and `past_deadline` carries the
    /// exhaustion the run ends under (issue #257).
    pub(crate) fn send_plan(&self, winding_down: bool, now: AgentTimestampMillis) -> AgentSendPlan {
        let unsent = || {
            self.effects
                .iter()
                .filter(|effect| effect.is_pending() && self.is_dispatchable(effect))
        };
        let mut ready = Vec::new();
        let mut taking = 0_usize;
        for effect in unsent().filter(|effect| !effect.kind().committed_by_a_turn()) {
            if winding_down && !effect.kind().exempt_from_wind_down_fence() {
                continue;
            }
            if effect.kind().holds_a_slot() {
                taking += 1;
            }
            ready.push(effect.effect_id.clone());
        }
        if winding_down {
            return AgentSendPlan {
                ready,
                past_deadline: None,
            };
        }
        let limit = self.budget.limits().max_concurrent_effects;
        let free = limit.map_or(usize::MAX, |limit| {
            usize::try_from(limit)
                .unwrap_or(usize::MAX)
                .saturating_sub(self.calls_at_once())
                .saturating_sub(taking)
        });
        let mut waiting: Vec<&AgentRunEffect> = unsent()
            .filter(|effect| effect.kind().committed_by_a_turn())
            .collect();
        // Stable, so each group keeps the order the run recorded it in.
        waiting.sort_by_key(|effect| self.grant_for(effect).is_none());
        let taken: Vec<&AgentRunEffect> = waiting.into_iter().take(free).collect();
        if !taken.is_empty() {
            if let Err(exhaustion) = self.budget.check_time(now) {
                return AgentSendPlan {
                    ready,
                    past_deadline: Some(exhaustion),
                };
            }
        }
        ready.extend(taken.into_iter().map(|effect| effect.effect_id.clone()));
        AgentSendPlan {
            ready,
            past_deadline: None,
        }
    }

    /// Every effect committed by a transition but not yet `Ready`: one behind
    /// its gate, one waiting for a slot under the run's limit on calls at
    /// once ([`Self::calls_at_once`]), and one no send step has reached yet.
    #[must_use]
    pub fn undispatched_effects(&self) -> Vec<AgentRunEffect> {
        self.effects
            .iter()
            .filter(|effect| effect.is_pending())
            .cloned()
            .collect()
    }

    /// Every effect that is dispatchable and not yet resolved.
    ///
    /// The flush re-drives the sink for exactly this set: `Ready` proves the
    /// effect was made dispatchable, not that the sink write landed, so the
    /// idempotent write is repeated until a result resolves the effect.
    #[must_use]
    pub fn ready_effects(&self) -> Vec<AgentRunEffect> {
        self.effects
            .iter()
            .filter(|effect| effect.status == crate::effect::AgentRunEffectStatus::Ready)
            .cloned()
            .collect()
    }

    /// Every effect whose generation is parked as indeterminate, awaiting an
    /// explicit reconciliation decision
    /// ([specification 11.5](../../../docs/plans/rakka-agent/spec.md)).
    pub fn indeterminate_effects(&self) -> impl Iterator<Item = &AgentRunEffect> {
        self.effects
            .iter()
            .filter(|effect| effect.status == crate::effect::AgentRunEffectStatus::Indeterminate)
    }

    /// Whether any effect is parked as indeterminate.
    #[must_use]
    pub fn has_indeterminate_effect(&self) -> bool {
        self.indeterminate_effects().next().is_some()
    }

    /// Whether the run is waiting on any effect, of any kind — a memory
    /// promotion or a claim append included.
    ///
    /// Kind-blind by design, for a caller that needs "anything at all is
    /// outstanding". It is *not* the turn's rest condition: a turn rests on
    /// the turn's own effects, the kinds [`Self::awaits_turn_effect`]
    /// counts.
    #[must_use]
    pub fn awaits_effect(&self) -> bool {
        self.outstanding_effects().next().is_some()
    }

    /// Whether the turn is waiting on any effect: an outstanding effect of a
    /// kind inside the turn — a model or tool call, a compensation, a
    /// delegation or handoff send, a workflow start or cancel, a goal
    /// evaluation — with a memory promotion and a claim append excluded
    /// ([`AgentRunEffectKind::outside_the_turn`](crate::AgentRunEffectKind::outside_the_turn)).
    ///
    /// These are the kinds every turn-completing site counts: the last of the
    /// turn's effects to come back rests the turn whatever else the run
    /// holds, and an effect outside the turn — committed by a command beside
    /// the turn's in-flight work — can neither hold the turn open nor, when
    /// its own outcome lands, rest one
    /// ([specification 9.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// It asks only what is out. A turn also stays open while an effect of
    /// one of these kinds has an unknown outcome, which this does not
    /// answer: the turn rests when that effect's reconciliation decision
    /// says what it returned, or when the generation the decision sends
    /// again comes back (issue #189).
    #[must_use]
    pub fn awaits_turn_effect(&self) -> bool {
        self.outstanding_effects()
            .any(|effect| !effect.kind().outside_the_turn())
    }

    /// Whether the turn still has an effect of its own to hear from: one of
    /// a kind inside the turn that is out, or whose outcome is unknown.
    ///
    /// This is the turn's rest condition. A turn rests when the last of its
    /// effects has come back, and an effect whose outcome is unknown has not:
    /// its answer may send it again, and the turn it belongs to has to be
    /// open when that call returns. [`Self::awaits_turn_effect`] is the half
    /// of this that asks only what is out, and a turn rested on that half
    /// alone was recorded without the result of a call answered "never
    /// executed" (issue #189).
    #[must_use]
    pub(crate) fn has_unsettled_turn_effect(&self) -> bool {
        self.effects
            .iter()
            .any(|effect| !effect.kind().outside_the_turn() && effect.blocks_settlement())
    }

    /// Whether the run still has work in flight whose outcome must settle
    /// before it may become terminal: an outstanding effect, an indeterminate
    /// effect whose outcome is unknown, or a result proposal awaiting the
    /// task's decision.
    ///
    /// This is the quiesce condition of
    /// [specification 8.7](../../../docs/plans/rakka-agent/spec.md): work whose
    /// outcome is unknown must not be abandoned as though it never happened.
    /// An indeterminate effect is the sharpest case — the run stays
    /// nonterminal in reconciliation until an explicit decision resolves it,
    /// cancellation requested or not.
    #[must_use]
    pub fn awaits_settlement(&self) -> bool {
        self.effects.iter().any(AgentRunEffect::blocks_settlement) || self.proposal.is_some()
    }

    /// Whether the run holds a call of its own that an end must wait for: one
    /// it sent and has not heard back from, one whose outcome is unknown, or
    /// one the wind-down fence leaves for it to send.
    ///
    /// This is what holds a run whose end was decided for it (issues #123,
    /// #172 and #173). It is narrower than [`Self::awaits_settlement`] in
    /// three ways, each of which is what such an end already did:
    ///
    /// - a memory promotion and a claim append do not count. Each is owed
    ///   after the run's end, where the ended run takes its result and
    ///   answers its park;
    /// - a call that was never sent does not count, but for the kinds the
    ///   fence exempts. The end cancels it in place;
    /// - the proposal does not count. The end was decided by its answer.
    pub(crate) fn holds_call_an_end_waits_for(&self) -> bool {
        self.effects.iter().any(|effect| {
            let kind = effect.kind();
            !kind.outside_the_turn()
                && effect.blocks_settlement()
                && (!effect.is_pending() || kind.exempt_from_wind_down_fence())
        })
    }

    /// The workflows this run started, has no result from, and has decided no
    /// cancel for: the ones a cancel is still to be decided for, once the run
    /// wants them stopped.
    ///
    /// The cell's disposition is the once-guard. One that an earlier build
    /// recorded `Unaffordable` counts as undecided (issue #257).
    pub(crate) fn workflows_owed_a_cancel(
        &self,
    ) -> impl Iterator<Item = &AgentWorkflowInvocationId> {
        self.workflow_invocations
            .iter()
            .filter(|(_, cell)| {
                matches!(
                    cell.status,
                    crate::workflow_tool::AgentWorkflowInvocationStatus::Started { .. }
                ) && !cell.child_settled()
                    && cell.cancel_undecided()
            })
            .map(|(id, _)| id)
    }

    /// Whether a call of the run's own, one not outside the turn, has an
    /// unknown outcome.
    pub(crate) fn has_indeterminate_call_of_its_own(&self) -> bool {
        self.indeterminate_effects()
            .any(|effect| !effect.kind().outside_the_turn())
    }

    /// Whether a child this run created has not yet recorded its terminal
    /// outcome: a delegation or workflow-invocation cell still pending, or
    /// settled with a live child and no result.
    ///
    /// This is the subtree half of the specification-8.7 quiesce condition a
    /// winding-down parent holds against: every started child is a started
    /// consequential effect, and the parent must not project terminal
    /// `Cancelled` until each has a known outcome — a child parked in its own
    /// reconciliation deliberately holds the whole ancestry nonterminal until
    /// an explicit decision resolves it. A cell settled `Conflicted` or
    /// `Failed` never had a child and blocks nothing.
    ///
    /// A child whose delegation-cancel was *definitively refused* blocks
    /// nothing either, and that release is what keeps the wait finite: the
    /// child's own settle rule accepts only `delegation-cancel-forged` and
    /// `delegation-cancel-not-delegated` as definitive, and both prove the
    /// addressed task will never report to this run — it carries no
    /// provenance naming this delegation, so its terminal transition owes
    /// this parent nothing. Waiting on it would be waiting for a report that
    /// cannot arrive.
    ///
    /// # The workflow half makes the result relay load-bearing
    ///
    /// A started workflow invocation is released only by its recorded child
    /// result, and nothing in this crate delivers one: the application owes
    /// [`crate::run::AgentRunEntityCommand::RecordWorkflowResult`]. A
    /// deployment that invokes workflow tools without wiring that relay
    /// therefore has no way to complete a cancellation — which is the honest
    /// reading of [specification 8.7](../../../docs/plans/rakka-agent/spec.md),
    /// not a regression to route around: the parent genuinely does not know
    /// whether the child stopped, and terminalizing anyway would be the false
    /// claim the specification forbids. Delivering the relay command *is* the
    /// "explicit reconciliation decision" the specification names as the
    /// other way out, so an operator can always resolve a child whose real
    /// outcome was established out of band.
    ///
    /// # The handoff half holds the wind-down for its resolution
    ///
    /// An unresolved handoff — committed, or recorded at the task with the
    /// target's assignment still open — holds the disposition exactly like an
    /// unsettled child: the task owes the source one handoff-result exchange
    /// either way ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)),
    /// and a wind-down that completed before it arrived could terminalize
    /// `Cancelled` a run whose responsibility had already durably moved.
    #[must_use]
    pub fn awaits_children(&self) -> bool {
        let delegation_open = self.delegations.values().any(|cell| match &cell.status {
            crate::delegation::AgentDelegationStatus::Pending => true,
            crate::delegation::AgentDelegationStatus::ChildCreated { .. } => {
                !cell.child_settled() && !cell.cancel_refused()
            }
            _ => false,
        });
        if delegation_open {
            return true;
        }
        if self
            .handoff
            .as_ref()
            .is_some_and(|cell| cell.status.awaits_target())
        {
            return true;
        }
        self.workflow_invocations
            .values()
            .any(|cell| match &cell.status {
                crate::workflow_tool::AgentWorkflowInvocationStatus::Pending => true,
                crate::workflow_tool::AgentWorkflowInvocationStatus::Started { .. } => {
                    !cell.child_settled()
                }
                _ => false,
            })
    }

    /// Settles failed the cell that holds an effect which never reached its
    /// peer: the delegation, handoff or workflow-start cell whose record
    /// names `effect_id`, under `code`. A delegation or handoff cell keeps
    /// `reason` beside the code. A workflow-start cell records no reason, so
    /// there `reason` is dropped. A cell already settled keeps its first
    /// settlement, and an effect no cell holds changes nothing.
    ///
    /// It is the one walk every never-sent settlement takes: the wind-down
    /// fence ([`Self::fence_unsent_effects`]), a generation the dispatch layer
    /// settled `Cancelled`, and a dispatch the run's own lifecycle refused
    /// (issue #231).
    pub(crate) fn settle_unsent_cell(
        &mut self,
        effect_id: &AgentEffectId,
        code: &str,
        reason: Option<&crate::failure::AgentFailureReason>,
        now: AgentTimestampMillis,
    ) {
        if let Some(cell) = self
            .delegations
            .values_mut()
            .find(|cell| cell.record.effect == *effect_id)
        {
            cell.settle_failed_because(code, reason.cloned(), now);
            return;
        }
        if let Some(cell) = self
            .handoff
            .as_deref_mut()
            .filter(|cell| cell.record.effect == *effect_id)
        {
            cell.settle_failed_because(code, reason.cloned(), now);
            return;
        }
        if let Some(cell) = self
            .workflow_invocations
            .values_mut()
            .find(|cell| cell.record.effect == *effect_id)
        {
            cell.settle_failed(code, now);
        }
    }

    /// Fences every effect that provably never reached the sink, marking it
    /// cancelled in place.
    ///
    /// Only a `Pending` effect qualifies: the flush hands an effect to the
    /// sink strictly after the transition that marked it `Ready` committed, so
    /// `Pending` proves no dispatch ticket exists and no invocation can be
    /// abandoned by the fence
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A fenced delegation send, handoff send, or workflow start settles its
    /// cell as failed in the same pass: the send provably never left the run,
    /// so the winding-down parent never spawned the child — or never recorded
    /// the transfer at the task — and recovery after the wind-down uses a new
    /// delegation, handoff, or invocation, never this one. Fencing anywhere
    /// else would leave a `Pending` cell under a cancelled effect — exactly
    /// the disagreement the cell's commit discipline forbids.
    ///
    /// The four exempt kinds — the scheduled compensation and chased
    /// workflow-cancel the wind-down itself authorizes, and the memory
    /// promotion and claim append that copy work already recorded — are left
    /// alone ([`crate::effect::AgentRunEffectKind::exempt_from_wind_down_fence`]),
    /// the same exemption the flush and the dispatcher's claim path apply.
    /// Without it a *re-entered* wind-down (a duplicate run-cancel past the
    /// journal's bounded window, or a second cancel command) would fence the
    /// very work the first one committed, and the cell's recorded disposition
    /// would then claim a request that was never delivered.
    ///
    /// Each effect it cancels gives back the attempts it reserved when it was
    /// committed, and consumes none: it was never sent, so it made none
    /// (issue #132). The fence is the one place an effect is resolved outside
    /// the outcome path, which is where every other reservation is settled.
    ///
    /// It leaves the checkpoints alone. An effect it cancels may have been
    /// waiting behind an approval or an authorization, and that gate now
    /// gates nothing: [`Self::close_stranded_gates`] closes it, and every
    /// caller but a cancel, which closes every such gate anyway, runs the two
    /// together.
    pub(crate) fn fence_unsent_effects(&mut self, now: AgentTimestampMillis) -> usize {
        let mut fenced = 0;
        let mut held_by_cells = Vec::new();
        for effect in &mut self.effects {
            if fenced_by_wind_down(effect) {
                effect.status = crate::effect::AgentRunEffectStatus::Cancelled;
                if effect.kind().counts_against_attempts() {
                    self.budget.settle_effect(effect.max_attempts, 0);
                } else {
                    self.budget.settle_uncounted_effect(effect.max_attempts, 0);
                }
                if matches!(
                    effect.kind(),
                    crate::effect::AgentRunEffectKind::A2aSendCall
                        | crate::effect::AgentRunEffectKind::WorkflowStartCall
                ) {
                    held_by_cells.push(effect.effect_id.clone());
                }
                fenced += 1;
            }
        }
        for effect_id in &held_by_cells {
            self.settle_unsent_cell(effect_id, "run-winding-down", None, now);
        }
        fenced
    }

    /// The turn the model produced and the loop has not yet recorded.
    #[must_use]
    pub fn pending_turn(&self) -> Option<&AgentModelTurn> {
        self.pending_turn.as_deref()
    }

    /// What the held turn's model call billed, while the run has not been
    /// charged for it (issue #357).
    ///
    /// The phase tells the two apart, so the record needs no mark of its own.
    /// Recording a turn charges it and moves the run to
    /// [`AgentLoopPhase::DecidingContinuation`] in one write, and the turn is
    /// cleared before the run leaves that phase. A run at
    /// [`AgentLoopPhase::Complete`] has ended, and its end charged the turn.
    ///
    /// One record breaks that rule. A binary before issue #189 could go on to
    /// a later turn with a call of an earlier one out. That call's result can
    /// land at `DecidingContinuation` and rest the turn a second time, which
    /// charges it again.
    pub(crate) fn uncharged_turn_usage(&self) -> Option<crate::model::AgentModelUsage> {
        match self.phase {
            AgentLoopPhase::DecidingContinuation | AgentLoopPhase::Complete => None,
            _ => self.pending_turn().map(|turn| turn.usage),
        }
    }

    /// The tool results the current turn has collected.
    #[must_use]
    pub fn tool_results(&self) -> &[AgentToolResult] {
        &self.tool_results
    }

    /// The result proposal the run has persisted and not yet settled.
    #[must_use]
    pub const fn proposal(&self) -> Option<&AgentRunProposal> {
        self.proposal.as_ref()
    }

    /// The typed result the task accepted.
    #[must_use]
    pub fn accepted_result(&self) -> Option<&AgentAcceptedResult> {
        self.accepted_result.as_deref()
    }

    /// The sanitized feedback a rejected proposal returned for the next bounded
    /// iteration ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
    #[must_use]
    pub fn feedback(&self) -> Option<&str> {
        self.feedback.as_deref()
    }

    /// The run's own durable budget ledger.
    #[must_use]
    pub const fn budget(&self) -> &AgentRunBudget {
        &self.budget
    }

    /// The top-up the run is parked waiting on, when it has exhausted its
    /// budget and asked its parent for more
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    #[must_use]
    pub const fn pending_top_up(&self) -> Option<&AgentPendingTopUp> {
        self.pending_top_up.as_ref()
    }

    /// The checkpoint the run is waiting on. Filled by slice 1.10.
    #[must_use]
    pub const fn pending_checkpoint(&self) -> Option<&HumanCheckpointId> {
        self.pending_checkpoint.as_ref()
    }

    /// The timer the run is waiting on. Filled by slice 1.10.
    #[must_use]
    pub const fn pending_timer(&self) -> Option<&AgentTimerId> {
        self.pending_timer.as_ref()
    }

    /// The approval/authorization checkpoints the run is waiting on.
    #[must_use]
    pub fn open_checkpoints(&self) -> &[AgentCheckpoint] {
        &self.open_checkpoints
    }

    /// Whether the run is waiting on any checkpoint that is not yet resolved.
    #[must_use]
    pub fn has_open_checkpoint(&self) -> bool {
        self.open_checkpoints
            .iter()
            .any(|checkpoint| checkpoint.status.is_waiting())
    }

    /// The kind of approval-family wait the run is parked on, when any: an
    /// open [`crate::checkpoints::AgentCheckpointKind::Approval`] checkpoint
    /// wins over an open
    /// [`crate::checkpoints::AgentCheckpointKind::SecurityAuthorization`] one,
    /// because a pending human decision is the wait an operator can act on
    /// first. A reconciliation checkpoint is not an approval-family wait — the
    /// indeterminate effect it gates drives the run's status instead.
    ///
    /// Nor is the gate of an effect held outside the turn (a memory promotion
    /// or a claim append). Its own command opened it, and it is not the
    /// turn's wait: the turn neither waits on such an effect nor rests on its
    /// outcome, so its gate is visible among the open checkpoints but moves
    /// no status (issue #126).
    #[must_use]
    pub fn approval_family_wait(&self) -> Option<crate::checkpoints::AgentCheckpointKind> {
        self.approval_family_wait_among(|kind| !kind.outside_the_turn())
    }

    /// [`Self::approval_family_wait`], over the gates of the effects whose
    /// outcome moves the run and no others
    /// ([`crate::AgentRunEffectKind::moves_the_run`]).
    ///
    /// A goal evaluation's gate is an approval-family wait of the turn, and
    /// the run reports it when the turn's dispatch wait is computed with it
    /// open: when the turn commits, when another gate of the turn is
    /// granted, or when the last gate of a kind closes without a grant. Its
    /// own command opens it at any rest and moves no status. A
    /// reconciliation park can end at any rest too,
    /// so the status a park's end writes is read from this and never puts a
    /// run on a review's wait it was not on.
    #[must_use]
    pub(crate) fn approval_family_wait_of_the_run(
        &self,
    ) -> Option<crate::checkpoints::AgentCheckpointKind> {
        self.approval_family_wait_among(crate::AgentRunEffectKind::moves_the_run)
    }

    /// Whether an effect whose outcome moves the run is outstanding
    /// ([`crate::AgentRunEffectKind::moves_the_run`]).
    #[must_use]
    pub(crate) fn awaits_effect_that_moves_the_run(&self) -> bool {
        self.outstanding_effects()
            .any(|effect| effect.kind().moves_the_run())
    }

    /// Whether a call of the turn the run is on, of a kind whose outcome
    /// moves the run ([`crate::AgentRunEffectKind::moves_the_run`]), is out
    /// or has an unknown outcome.
    ///
    /// A turn at rest holds none. Its model call is back before it commits
    /// its tool calls, A2A sends and workflow starts, and the arm that takes
    /// the outcome of the last of those rests the turn. A record that shows
    /// one beside a rested turn was rested by a binary before issue #189.
    ///
    /// A call of an earlier turn is not asked. Such a call is out beside a
    /// later turn only where that binary had already recorded the earlier
    /// turn without it, and the later turn is not that call's to hold.
    #[must_use]
    pub(crate) fn has_unsettled_call_of_this_turn(&self) -> bool {
        self.effects.iter().any(|effect| {
            effect.turn == self.turn && effect.kind().moves_the_run() && effect.blocks_settlement()
        })
    }

    /// The waiting checkpoints whose bound effect is of a kind `counts`
    /// admits. A checkpoint whose effect the loop state no longer holds is
    /// counted.
    ///
    /// The one definition of which gates count, for the wait they add up to
    /// ([`Self::approval_family_wait_among`]) and for whether one of a kind
    /// stands ([`Self::turn_gate_waits`]). The two are asked together when a
    /// wait is released, and if they read different gates a wait could be
    /// judged unheld and then rewritten as it was, at every settle
    /// (issue #166).
    fn waiting_gates_among<'a>(
        &'a self,
        counts: impl Fn(crate::AgentRunEffectKind) -> bool + 'a,
    ) -> impl Iterator<Item = &'a crate::checkpoints::AgentCheckpoint> + 'a {
        self.open_checkpoints.iter().filter(move |checkpoint| {
            checkpoint.status.is_waiting()
                && !self.effects.iter().any(|effect| {
                    effect.effect_id == checkpoint.bound_effect.effect_id && !counts(effect.kind())
                })
        })
    }

    /// The approval-family wait among the waiting checkpoints whose bound
    /// effect is of a kind `counts` admits: an approval ahead of a security
    /// authorization.
    fn approval_family_wait_among(
        &self,
        counts: impl Fn(crate::AgentRunEffectKind) -> bool,
    ) -> Option<crate::checkpoints::AgentCheckpointKind> {
        let mut wait = None;
        for checkpoint in self.waiting_gates_among(counts) {
            match checkpoint.kind {
                crate::checkpoints::AgentCheckpointKind::Approval => {
                    return Some(crate::checkpoints::AgentCheckpointKind::Approval)
                }
                crate::checkpoints::AgentCheckpointKind::SecurityAuthorization => {
                    wait = Some(crate::checkpoints::AgentCheckpointKind::SecurityAuthorization);
                }
                crate::checkpoints::AgentCheckpointKind::IndeterminateEffectReconciliation => {}
            }
        }
        wait
    }

    /// Whether a gate of `kind` among the turn's waits: the gates
    /// [`Self::approval_family_wait`] reads, asked of one kind alone.
    #[must_use]
    pub(crate) fn turn_gate_waits(&self, kind: crate::checkpoints::AgentCheckpointKind) -> bool {
        self.waiting_gates_among(|effect| !effect.outside_the_turn())
            .any(|checkpoint| checkpoint.kind == kind)
    }

    /// The digest-bound grant the run holds for exactly this effect intent, when
    /// a checkpoint for it has been resolved.
    #[must_use]
    pub fn grant_for(&self, effect: &AgentRunEffect) -> Option<&AgentCheckpointGrant> {
        self.checkpoint_grants.iter().find(|grant| {
            grant.effect_id == effect.effect_id && grant.generation == effect.generation
        })
    }

    /// Whether the effect may be handed to the sink: either it needs no
    /// checkpoint or authorization, or a valid grant for its exact generation
    /// is held. The grant's *kind* is enforced at the dispatch authority, not
    /// here: the run only ever stores the grant its own checkpoint issued.
    #[must_use]
    pub fn is_dispatchable(&self, effect: &AgentRunEffect) -> bool {
        !(effect.checkpoint_required || effect.authorization_required)
            || self.grant_for(effect).is_some()
    }

    pub(crate) fn open_checkpoint_mut(
        &mut self,
        checkpoint_id: &HumanCheckpointId,
    ) -> Option<&mut AgentCheckpoint> {
        self.open_checkpoints
            .iter_mut()
            .find(|checkpoint| &checkpoint.checkpoint_id == checkpoint_id)
    }

    /// Records a newly opened checkpoint and tracks its id in
    /// [`Self::pending_checkpoint`]. A checkpoint whose id the run already
    /// holds is a replay and adds nothing. A reconciliation checkpoint is never
    /// refused by count: it is how an unknown outcome gets answered. Any other
    /// kind is refused once the run holds [`AGENT_RUN_MAX_PENDING_EFFECTS`]
    /// gates still waiting for an answer.
    pub(crate) fn record_checkpoint(
        &mut self,
        checkpoint: AgentCheckpoint,
    ) -> Result<bool, AgentEffectError> {
        use crate::checkpoints::AgentCheckpointKind::IndeterminateEffectReconciliation as Reconciliation;
        if self
            .open_checkpoints
            .iter()
            .any(|held| held.checkpoint_id == checkpoint.checkpoint_id)
        {
            return Ok(false);
        }
        if checkpoint.kind != Reconciliation
            && self
                .open_checkpoints
                .iter()
                .filter(|held| held.kind != Reconciliation && held.status.is_waiting())
                .count()
                >= AGENT_RUN_MAX_PENDING_EFFECTS
        {
            return Err(AgentEffectError::PendingOverflow {
                maximum: AGENT_RUN_MAX_PENDING_EFFECTS,
            });
        }
        self.pending_checkpoint = Some(checkpoint.checkpoint_id.clone());
        self.open_checkpoints.push(checkpoint);
        Ok(true)
    }

    /// The grants held.
    pub(crate) fn checkpoint_grants(&self) -> &[AgentCheckpointGrant] {
        &self.checkpoint_grants
    }

    /// Records the grant a resolved checkpoint issued.
    ///
    /// A grant binds one effect generation exactly, and every reader matches
    /// the effect's current generation ([`Self::grant_for`]), so the effect
    /// keeps one grant: this removes its grants of every other generation, and
    /// the same generation's, before it pushes. A record an older build wrote
    /// with several converges to one.
    pub(crate) fn record_grant(&mut self, grant: AgentCheckpointGrant) {
        self.checkpoint_grants
            .retain(|held| held.effect_id != grant.effect_id);
        self.checkpoint_grants.push(grant);
    }

    /// Removes the effect's grants of every generation other than `generation`.
    ///
    /// Called when the effect starts its next generation (the reconciliation
    /// re-send): a grant binds only the generation it was issued for, so the
    /// earlier ones can authorize nothing again.
    pub(crate) fn drop_superseded_grants(
        &mut self,
        effect_id: &AgentEffectId,
        generation: crate::effect::AgentEffectGeneration,
    ) {
        self.checkpoint_grants
            .retain(|held| &held.effect_id != effect_id || held.generation == generation);
    }

    /// Drops the resolved (or otherwise terminal) checkpoint from the waiting
    /// set, and points [`Self::pending_checkpoint`] at whatever remains open.
    pub(crate) fn drop_checkpoint(&mut self, checkpoint_id: &HumanCheckpointId) {
        self.open_checkpoints
            .retain(|checkpoint| &checkpoint.checkpoint_id != checkpoint_id);
        self.resync_pending_checkpoint();
    }

    fn resync_pending_checkpoint(&mut self) {
        self.pending_checkpoint = self
            .open_checkpoints
            .iter()
            .find(|checkpoint| checkpoint.status.is_waiting())
            .map(|checkpoint| checkpoint.checkpoint_id.clone());
    }

    /// Cancels every waiting approval-family checkpoint the run holds, because
    /// the run itself is winding down.
    ///
    /// A reconciliation checkpoint survives: cancellation does not make an
    /// unknown outcome known, and the parked ambiguity must stay resolvable
    /// through its checkpoint until an explicit decision settles it
    /// ([specification 18](../../../docs/plans/rakka-agent/spec.md) scenario 57).
    ///
    /// Answers the checkpoints this call moved from waiting to cancelled, in
    /// the order the run holds them: one already terminal is left as it was
    /// and is not among them, so a repeated cancellation answers nothing.
    pub(crate) fn cancel_open_checkpoints(
        &mut self,
        now: AgentTimestampMillis,
    ) -> Vec<HumanCheckpointId> {
        let mut cancelled = Vec::new();
        for checkpoint in &mut self.open_checkpoints {
            if checkpoint.kind
                != crate::checkpoints::AgentCheckpointKind::IndeterminateEffectReconciliation
                && checkpoint.status.is_waiting()
            {
                checkpoint.cancel(now);
                cancelled.push(checkpoint.checkpoint_id.clone());
            }
        }
        self.resync_pending_checkpoint();
        cancelled
    }

    /// Whether `checkpoint` is an approval or an authorization that still
    /// waits and that no decision can be applied to (issue #133).
    ///
    /// Such a gate holds back an effect that is `Pending` until it is
    /// granted. It is stranded when that is no longer so:
    /// - the effect it is bound to is held and is not `Pending`: the
    ///   wind-down fence cancelled it before it was sent;
    /// - the run has `ended` and the effect is not one held outside the turn
    ///   (a memory promotion or a claim append), or is not held at all. An
    ///   ended run answers a checkpoint bound to an effect outside the turn
    ///   and refuses every other, and its timer sweep reads the same rule.
    ///
    /// A reconciliation checkpoint is never one: it is bound to an effect
    /// whose outcome is unknown, and stays until that is decided.
    pub(crate) fn strands(
        &self,
        checkpoint: &crate::checkpoints::AgentCheckpoint,
        ended: bool,
    ) -> bool {
        if checkpoint.kind
            == crate::checkpoints::AgentCheckpointKind::IndeterminateEffectReconciliation
            || !checkpoint.status.is_waiting()
        {
            return false;
        }
        match self
            .effects
            .iter()
            .find(|effect| effect.effect_id == checkpoint.bound_effect.effect_id)
        {
            Some(effect) => !effect.is_pending() || (ended && !effect.kind().outside_the_turn()),
            None => ended,
        }
    }

    /// Closes every approval and authorization that waits and that no
    /// decision can be applied to ([`Self::strands`]), as a cancel closes
    /// one: cancelled, and kept on the record.
    ///
    /// Answers the checkpoints this call closed, in the order the run holds
    /// them. One already closed is not among them, so a repeated call answers
    /// nothing.
    pub(crate) fn close_stranded_gates(
        &mut self,
        ended: bool,
        now: AgentTimestampMillis,
    ) -> Vec<HumanCheckpointId> {
        let stranded: Vec<HumanCheckpointId> = self
            .open_checkpoints
            .iter()
            .filter(|checkpoint| self.strands(checkpoint, ended))
            .map(|checkpoint| checkpoint.checkpoint_id.clone())
            .collect();
        for checkpoint in &mut self.open_checkpoints {
            if stranded.contains(&checkpoint.checkpoint_id) {
                checkpoint.cancel(now);
            }
        }
        self.resync_pending_checkpoint();
        stranded
    }

    /// Fails closed on a loop state, or a record inside it, that this binary
    /// cannot interpret ([specification 20](../../../docs/plans/rakka-agent/spec.md)).
    pub fn check_schema(&self, policy: &AgentSchemaPolicy) -> Result<(), AgentSchemaError> {
        policy.check_record(self)?;
        if let Some(turn) = &self.pending_turn {
            policy.check_record(turn.as_ref())?;
        }
        for effect in &self.effects {
            policy.check_record(effect)?;
        }
        for checkpoint in &self.open_checkpoints {
            policy.check_record(checkpoint)?;
        }
        for entry in &self.session_outbox {
            policy.check_record(entry)?;
        }
        Ok(())
    }

    pub(crate) fn set_phase(&mut self, phase: AgentLoopPhase) {
        self.phase = phase;
    }

    pub(crate) fn budget_mut(&mut self) -> &mut AgentRunBudget {
        &mut self.budget
    }

    /// Reserves a model turn's attempts against the run's budget, with the
    /// figure [`Self::attempts_held_uncounted`] gives now.
    ///
    /// The held figure is read in the same place it is used, so a stale or
    /// wrong figure cannot be passed
    /// ([`AgentRunBudget::reserve_model_turn`]).
    pub(crate) fn reserve_model_turn(
        &mut self,
        max_attempts: u32,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        let held_uncounted = self.attempts_held_uncounted();
        self.budget
            .reserve_model_turn(max_attempts, held_uncounted, now)
    }

    /// Reserves a tool turn's calls and attempts against the run's budget,
    /// with the figure [`Self::attempts_held_uncounted`] gives now.
    ///
    /// The held figure is read in the same place it is used, so a stale or
    /// wrong figure cannot be passed
    /// ([`AgentRunBudget::reserve_tool_turn`]).
    pub(crate) fn reserve_tool_turn(
        &mut self,
        count: u64,
        total_attempts: u64,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        let held_uncounted = self.attempts_held_uncounted();
        self.budget
            .reserve_tool_turn(count, total_attempts, held_uncounted, now)
    }

    /// Reserves one effect's attempts against the run's budget, with the
    /// figure [`Self::attempts_held_uncounted`] gives now.
    ///
    /// The held figure is read in the same place it is used, so a stale or
    /// wrong figure cannot be passed ([`AgentRunBudget::reserve_attempts`]).
    pub(crate) fn reserve_attempts(
        &mut self,
        max_attempts: u32,
    ) -> Result<(), AgentBudgetExhaustion> {
        let held_uncounted = self.attempts_held_uncounted();
        self.budget.reserve_attempts(max_attempts, held_uncounted)
    }

    /// Parks the run on a top-up request after a charge exhausted a ceiling.
    ///
    /// The phase is deliberately left where it was, so the transition that hit
    /// the ceiling re-runs and re-attempts the *same* charge once the parent's
    /// grant relieves it — the charge that failed never mutated the budget, so
    /// there is nothing to undo.
    pub(crate) fn park_for_top_up(&mut self, exhaustion: AgentBudgetExhaustion) {
        let sequence = self.budget.top_ups().saturating_add(1);
        self.pending_top_up = Some(AgentPendingTopUp {
            sequence,
            exhaustion,
        });
    }

    pub(crate) fn clear_pending_top_up(&mut self) {
        self.pending_top_up = None;
    }

    pub(crate) fn set_context_snapshot(&mut self, context: AgentContextSnapshotRef) {
        self.context_snapshot = Some(context);
    }

    /// The slot the next effect of the current turn takes.
    ///
    /// Slots are counted per turn, so the effect id a re-driven transition
    /// derives is the same value it derived the first time — and they are
    /// never reused within a turn, whatever the turn has dropped: the durable
    /// counter outlives [`Self::clear_turn`]. The held effects supply a floor
    /// for a record persisted before the counter, which decodes it as zero.
    pub(crate) fn next_effect_slot(&self) -> usize {
        let held = self
            .effects
            .iter()
            .filter(|effect| effect.turn == self.turn)
            .map(|effect| effect.slot.saturating_add(1))
            .max()
            .unwrap_or(0);
        self.next_slot.max(held)
    }

    /// Uses up the slot [`Self::next_effect_slot`] gives and returns it, for a
    /// call the run names but never commits. No later effect of the turn takes
    /// that slot, so none takes the id the name derives from it.
    pub(crate) fn use_up_effect_slot(&mut self) -> usize {
        let slot = self.next_effect_slot();
        self.next_slot = slot.saturating_add(1);
        slot
    }

    /// Commits one effect a transition decided.
    ///
    /// A run may not hold more outstanding effects than
    /// [`AGENT_RUN_MAX_PENDING_EFFECTS`]: an unbounded pending list is an
    /// unbounded durable record. A transition that would cross the bound fails
    /// closed rather than persisting a wait the run cannot hold. A turn does
    /// not reach it: its model call and its tool calls wait for room first
    /// (issue #257).
    pub(crate) fn record_effect(
        &mut self,
        mut effect: AgentRunEffect,
    ) -> Result<(), AgentEffectError> {
        if self
            .effects
            .iter()
            .any(|held| held.effect_id == effect.effect_id)
        {
            // The derived id already names an effect this run holds, so the
            // transition is a replay and there is nothing to add.
            return Ok(());
        }
        if self.outstanding_effects().count() >= AGENT_RUN_MAX_PENDING_EFFECTS {
            return Err(AgentEffectError::PendingOverflow {
                maximum: AGENT_RUN_MAX_PENDING_EFFECTS,
            });
        }
        // The committing segment's context rides the effect to its dispatch
        // ticket; a replayed transition returned above, so the stamp is
        // first-commit-only and a re-drive cannot re-stamp a newer segment.
        effect.telemetry = self.telemetry.clone();
        self.next_slot = self.next_slot.max(effect.slot.saturating_add(1));
        if !effect.is_repeatable() {
            self.clear_repeatable();
        }
        // The kept failure answers for the last evaluation or promotion, so
        // the next one starts without it (issue #294).
        if let Some(kept) = self.kept_failure_mut(effect.kind()) {
            *kept = None;
        }
        self.effects.push(effect);
        Ok(())
    }

    /// Keeps how the failed effect `effect_id` failed, when it is a goal
    /// evaluation or a memory promotion: the run goes on after either, and its
    /// next turn drops the effect (issue #294).
    pub(crate) fn keep_failure(&mut self, effect_id: &AgentEffectId, now: AgentTimestampMillis) {
        let Some(effect) = self.effect_mut(effect_id) else {
            return;
        };
        let kind = effect.kind();
        let failure = AgentRunEffectFailure {
            effect_id: effect.effect_id.clone(),
            status: effect.status,
            error_code: effect.last_error_code.clone().unwrap_or_default(),
            error_reason: effect.last_error_reason.clone(),
            failed_at: now,
        };
        if let Some(kept) = self.kept_failure_mut(kind) {
            *kept = Some(Box::new(failure));
        }
    }

    /// Where the last failure of a `kind` is kept, for the two kinds that have
    /// such a place.
    fn kept_failure_mut(
        &mut self,
        kind: AgentRunEffectKind,
    ) -> Option<&mut Option<Box<AgentRunEffectFailure>>> {
        match kind {
            AgentRunEffectKind::GoalEvaluationCall => Some(&mut self.failed_evaluation),
            AgentRunEffectKind::MemoryPromotionCall => Some(&mut self.failed_promotion),
            _ => None,
        }
    }

    pub(crate) fn effect_mut(&mut self, effect_id: &AgentEffectId) -> Option<&mut AgentRunEffect> {
        self.effects
            .iter_mut()
            .find(|effect| &effect.effect_id == effect_id)
    }

    pub(crate) fn set_pending_turn(&mut self, turn: AgentModelTurn) {
        self.pending_turn = Some(Box::new(turn));
    }

    pub(crate) fn record_tool_result(&mut self, result: AgentToolResult) {
        if self
            .tool_results
            .iter()
            .any(|held| held.call_id == result.call_id)
        {
            return;
        }
        self.tool_results.push(result);
    }

    /// The session-memory entries this run still owes its store.
    #[must_use]
    pub fn session_outbox(&self) -> &[SessionMemoryEntry] {
        &self.session_outbox
    }

    /// How many more session-memory entries the outbox can hold before it is
    /// full.
    #[must_use]
    pub fn session_outbox_headroom(&self) -> usize {
        AGENT_RUN_SESSION_OUTBOX_CAPACITY.saturating_sub(self.session_outbox.len())
    }

    /// The highest session-memory sequence this run has durably assigned.
    ///
    /// A promotion may only select sequences at or below it: an entry with a
    /// sequence is either already in the store or owed by the outbox the
    /// settle pass flushes before dispatching effects.
    #[must_use]
    pub const fn session_sequence(&self) -> u64 {
        self.session_sequence
    }

    /// The completed goal evaluation the run holds, when one exists.
    #[must_use]
    pub fn goal_evaluation(&self) -> Option<&AgentGoalEvaluationCell> {
        self.goal_evaluation.as_deref()
    }

    /// Whether an evaluation is open — a committed evaluation effect not yet
    /// resolved, or a completed record whose exchange has not settled. One
    /// evaluation at a time: the commit door refuses a second while one is
    /// open.
    #[must_use]
    pub fn has_open_goal_evaluation(&self) -> bool {
        if self
            .goal_evaluation
            .as_deref()
            .is_some_and(|cell| !cell.reported)
        {
            return true;
        }
        self.effects.iter().any(|effect| {
            effect.kind() == crate::effect::AgentRunEffectKind::GoalEvaluationCall
                && effect.is_outstanding()
        })
    }

    /// Records one completed evaluation, replacing any settled predecessor.
    pub(crate) fn record_goal_evaluation(
        &mut self,
        record: crate::evaluation::AgentGoalEvaluationRecord,
        exchange_operation_id: AgentOperationId,
        now: AgentTimestampMillis,
    ) {
        self.goal_evaluation = Some(Box::new(AgentGoalEvaluationCell {
            record: Box::new(record),
            exchange_operation_id,
            completed_at: now,
            reported: false,
            refusal: None,
        }));
    }

    /// Marks the held evaluation reported — the exchange settled — with the
    /// decision door's refusal code when it refused.
    pub(crate) fn settle_goal_evaluation(&mut self, refusal: Option<String>) {
        if let Some(cell) = self.goal_evaluation.as_deref_mut() {
            cell.reported = true;
            cell.refusal = refusal;
        }
    }

    /// How the last goal evaluation to fail did so, until the next one is
    /// committed.
    #[must_use]
    pub fn failed_evaluation(&self) -> Option<&AgentRunEffectFailure> {
        self.failed_evaluation.as_deref()
    }

    /// How the last memory promotion to fail did so, until the next one is
    /// committed.
    #[must_use]
    pub fn failed_promotion(&self) -> Option<&AgentRunEffectFailure> {
        self.failed_promotion.as_deref()
    }

    /// The delegations this run has committed, keyed by their identity.
    #[must_use]
    pub const fn delegations(&self) -> &BTreeMap<AgentDelegationId, Box<AgentDelegationCell>> {
        &self.delegations
    }

    /// One delegation's cell, when the run holds it.
    #[must_use]
    pub fn delegation(&self, delegation: &AgentDelegationId) -> Option<&AgentDelegationCell> {
        self.delegations.get(delegation).map(Box::as_ref)
    }

    /// Mutable access to one delegation's cell, for the outcome transition
    /// that settles it.
    pub(crate) fn delegation_mut(
        &mut self,
        delegation: &AgentDelegationId,
    ) -> Option<&mut AgentDelegationCell> {
        self.delegations.get_mut(delegation).map(Box::as_mut)
    }

    /// Commits one delegation cell alongside its send effect.
    ///
    /// Idempotent on the delegation identity: a replayed transition finds the
    /// cell already present and leaves the original in place.
    pub(crate) fn record_delegation(&mut self, cell: AgentDelegationCell) {
        self.delegations
            .entry(cell.record.delegation.clone())
            .or_insert_with(|| Box::new(cell));
    }

    /// How many delegation cells this run retains.
    #[must_use]
    pub fn delegation_count(&self) -> usize {
        self.delegations.len()
    }

    /// The run's one handoff cell, when it holds one
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    #[must_use]
    pub fn handoff(&self) -> Option<&crate::coordination::AgentHandoffCell> {
        self.handoff.as_deref()
    }

    /// Whether the run awaits the answer to a handoff whose send has left
    /// it (issue #257): the task recorded the transfer (`Sent`), or the
    /// cell is `Pending` and its send is no longer `Pending` (it is out, in
    /// flight or of unknown outcome).
    ///
    /// A `Pending` send has provably not reached the outbox: it waits behind
    /// its gate or for room, and no target can accept a handoff it never
    /// sent. A send the record does not hold cannot be shown unsent, so it
    /// counts as left. This is narrower than
    /// [`AgentHandoffStatus::awaits_target`](crate::coordination::AgentHandoffStatus::awaits_target),
    /// which the run's rest reads and which holds from the commit on.
    pub(crate) fn awaits_handoff_sent_out(&self) -> bool {
        use crate::coordination::AgentHandoffStatus;
        self.handoff
            .as_deref()
            .is_some_and(|cell| match cell.status {
                AgentHandoffStatus::Sent { .. } => true,
                AgentHandoffStatus::Pending => !self
                    .effects
                    .iter()
                    .any(|effect| effect.effect_id == cell.record.effect && effect.is_pending()),
                _ => false,
            })
    }

    /// Mutable access to the handoff cell, for the transitions that mark it
    /// sent or settle it.
    pub(crate) fn handoff_mut(&mut self) -> Option<&mut crate::coordination::AgentHandoffCell> {
        self.handoff.as_deref_mut()
    }

    /// Commits the handoff cell alongside its send effect.
    ///
    /// Idempotent on the handoff identity: a replayed transition finds the
    /// cell already present and leaves the original in place. A settled
    /// refusal or failure is replaced — a later attempt is a new handoff
    /// under a new `(turn, slot)` identity — while an unsettled or accepted
    /// cell is never overwritten: the interception door refuses a second
    /// handoff while one holds the fence.
    pub(crate) fn record_handoff(&mut self, cell: crate::coordination::AgentHandoffCell) {
        match &self.handoff {
            Some(existing)
                if existing.record.handoff == cell.record.handoff
                    || existing.status.holds_fence() => {}
            _ => self.handoff = Some(Box::new(cell)),
        }
    }

    /// Whether an unresolved or accepted handoff fences this run from new
    /// work ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Derived from the cell's status, never a separate marker: the cell
    /// commits in the same compare-and-set as its send effect, so the fence
    /// can never disagree with what was committed.
    #[must_use]
    pub fn handoff_fenced(&self) -> bool {
        self.handoff
            .as_ref()
            .is_some_and(|cell| cell.status.holds_fence())
    }

    /// Direct children this run has spent against its fan-out ceiling: every
    /// cell whose send is pending or created a child. A `Failed` or
    /// `Conflicted` cell provably created nothing, which is the known terminal
    /// send outcome that releases its debit.
    #[must_use]
    pub fn delegation_fan_out_spent(&self) -> u64 {
        self.delegations
            .values()
            .filter(|cell| {
                matches!(
                    cell.status,
                    AgentDelegationStatus::Pending | AgentDelegationStatus::ChildCreated { .. }
                )
            })
            .count() as u64
    }

    /// Concurrently unsettled direct children: a pending send counts —
    /// deny-when-unknown — and a created child counts until its terminal
    /// result is recorded.
    #[must_use]
    pub fn delegation_active_children(&self) -> u64 {
        self.delegations
            .values()
            .filter(|cell| match cell.status {
                AgentDelegationStatus::Pending => true,
                AgentDelegationStatus::ChildCreated { .. } => !cell.child_settled(),
                _ => false,
            })
            .count() as u64
    }

    /// The descendants this run's live delegations hold: one per child plus
    /// its granted sub-quota, over every cell whose send is pending or created
    /// a child.
    ///
    /// `None` when the spend is unaccountable: a live cell committed before
    /// the descendants dimension existed carries no grant, and a bounded run
    /// cannot know what that child's subtree may still create — the door then
    /// refuses further delegation, deny-when-unknown. A run whose allocation
    /// is unbounded never consults this.
    #[must_use]
    pub fn delegation_descendants_spent(&self) -> Option<u64> {
        let mut spent = 0_u64;
        for cell in self.delegations.values() {
            if !matches!(
                cell.status,
                AgentDelegationStatus::Pending | AgentDelegationStatus::ChildCreated { .. }
            ) {
                continue;
            }
            let granted = cell.record.granted_descendants?;
            spent = spent.saturating_add(1).saturating_add(granted);
        }
        Some(spent)
    }

    /// The descendants spend the run's terminal transition folds into its
    /// consumption: the same live cells as
    /// [`Self::delegation_descendants_spent`], with an unaccountable pre-slice
    /// grant folded at its known floor of one — the child itself — rather than
    /// blocking the settlement the parent is owed.
    #[must_use]
    pub fn delegation_descendants_consumed(&self) -> u64 {
        self.delegations
            .values()
            .filter(|cell| {
                matches!(
                    cell.status,
                    AgentDelegationStatus::Pending | AgentDelegationStatus::ChildCreated { .. }
                )
            })
            .map(|cell| 1_u64.saturating_add(cell.record.granted_descendants.unwrap_or(0)))
            .fold(0, u64::saturating_add)
    }

    /// The workflow invocations this run has committed, keyed by their
    /// identity.
    #[must_use]
    pub const fn workflow_invocations(
        &self,
    ) -> &BTreeMap<AgentWorkflowInvocationId, Box<crate::workflow_tool::AgentWorkflowInvocationCell>>
    {
        &self.workflow_invocations
    }

    /// One workflow invocation's cell, when the run holds it.
    #[must_use]
    pub fn workflow_invocation(
        &self,
        invocation: &AgentWorkflowInvocationId,
    ) -> Option<&crate::workflow_tool::AgentWorkflowInvocationCell> {
        self.workflow_invocations.get(invocation).map(Box::as_ref)
    }

    /// Mutable access to one workflow invocation's cell, for the outcome and
    /// result transitions that settle it.
    pub(crate) fn workflow_invocation_mut(
        &mut self,
        invocation: &AgentWorkflowInvocationId,
    ) -> Option<&mut crate::workflow_tool::AgentWorkflowInvocationCell> {
        self.workflow_invocations
            .get_mut(invocation)
            .map(Box::as_mut)
    }

    /// Commits one workflow-invocation cell alongside its start effect.
    ///
    /// Idempotent on the invocation identity: a replayed transition finds the
    /// cell already present and leaves the original in place.
    pub(crate) fn record_workflow_invocation(
        &mut self,
        cell: crate::workflow_tool::AgentWorkflowInvocationCell,
    ) {
        self.workflow_invocations
            .entry(cell.record.invocation.clone())
            .or_insert_with(|| Box::new(cell));
    }

    /// How many workflow-invocation cells this run retains.
    #[must_use]
    pub fn workflow_invocation_count(&self) -> usize {
        self.workflow_invocations.len()
    }

    /// The delegation authority the assignment carried, when it carried one.
    #[must_use]
    pub fn delegation_envelope(&self) -> Option<&AgentRunDelegationEnvelope> {
        self.delegation_envelope.as_deref()
    }

    /// Stores the delegation authority the accepted assignment carried.
    pub(crate) fn set_delegation_envelope(&mut self, envelope: AgentRunDelegationEnvelope) {
        self.delegation_envelope = Some(Box::new(envelope));
    }

    /// The run's one durable fan-out group, when it holds one.
    #[must_use]
    pub fn fan_in(&self) -> Option<&crate::fan_in::AgentFanInCell> {
        self.fan_in.as_deref()
    }

    /// Mutable access to the group, for the transitions that close, mark, and
    /// resolve it.
    pub(crate) fn fan_in_mut(&mut self) -> Option<&mut crate::fan_in::AgentFanInCell> {
        self.fan_in.as_deref_mut()
    }

    /// Whether a closed, unresolved group awaits its children — the run's
    /// non-resident wait between the await verb and the fan-in resolution.
    #[must_use]
    pub fn awaits_fan_in(&self) -> bool {
        self.fan_in.as_deref().is_some_and(|cell| cell.awaiting())
    }

    /// Joins one committed delegation to the group, opening it — or replacing
    /// a resolved, absorbing predecessor — with the policy fixed from trusted
    /// state in the same compare-and-set
    /// ([specification 8.7]: the fan-in rule is durable before any child can
    /// report). Idempotent on the member: a replayed transition re-inserts
    /// into the same set.
    ///
    /// A closed-but-unresolved group is unreachable here — the planner
    /// refuses a delegation planned after the same turn's await
    /// (`delegation-after-await`), and a parked run plans nothing — and left
    /// untouched if it ever were.
    ///
    /// [specification 8.7]: ../../../docs/plans/rakka-agent/spec.md
    pub(crate) fn join_fan_in(
        &mut self,
        policy: crate::fan_in::AgentFanInPolicy,
        member: crate::fan_in::AgentFanInMemberId,
        turn: u64,
        now: AgentTimestampMillis,
    ) {
        match self.fan_in.as_deref_mut() {
            Some(cell) if cell.resolution.is_none() => {
                if !cell.closed {
                    cell.members.insert(member);
                }
            }
            _ => {
                self.fan_in = Some(Box::new(crate::fan_in::AgentFanInCell::open(
                    policy, member, turn, now,
                )));
            }
        }
    }

    /// Closes the group's membership under the model's await call, returning
    /// whether an open group with members was there to close. Replay-
    /// idempotent: a group already closed under the same call reports closed.
    pub(crate) fn close_fan_in(
        &mut self,
        call_id: crate::model::AgentToolCallId,
        deadline: Option<AgentTimestampMillis>,
        turn: u64,
    ) -> bool {
        let Some(cell) = self.fan_in.as_deref_mut() else {
            return false;
        };
        if cell.resolution.is_some() || cell.members.is_empty() {
            return false;
        }
        if cell.closed {
            return cell.await_call.as_ref() == Some(&call_id);
        }
        cell.closed = true;
        cell.await_call = Some(call_id);
        cell.await_turn = Some(turn);
        cell.deadline = deadline;
        true
    }

    /// Persists the group's resolution, first-writer-wins: the resolution is
    /// absorbing, and a recomputation can never rewrite it.
    pub(crate) fn resolve_fan_in(&mut self, resolution: crate::fan_in::AgentFanInResolution) {
        if let Some(cell) = self.fan_in.as_deref_mut() {
            if cell.resolution.is_none() {
                cell.resolution = Some(resolution);
            }
        }
    }

    /// Bounded receipts of the run's settled memory promotions, newest last:
    /// at most [`AGENT_RUN_MAX_MEMORY_PROMOTIONS`] receipts and
    /// [`AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES`] serialized bytes.
    #[must_use]
    pub fn memory_promotions(&self) -> &[AgentMemoryPromotionRecord] {
        &self.memory_promotions
    }

    /// Records the bounded receipt of one settled memory promotion, returning
    /// whether it was newly recorded.
    ///
    /// Idempotent on the effect id, so a redelivered result records one
    /// receipt; a receipt past [`AGENT_RUN_MAX_MEMORY_PROMOTIONS`] or past
    /// [`AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES`] drops the oldest — a receipt
    /// larger than the whole budget drops itself — because the private store,
    /// not this list, is the source of truth for what a promotion wrote.
    pub(crate) fn record_memory_promotion(
        &mut self,
        effect_id: AgentEffectId,
        promoted: Vec<AgentPromotedMemoryRef>,
        now: AgentTimestampMillis,
    ) -> bool {
        if self
            .memory_promotions
            .iter()
            .any(|receipt| receipt.effect_id == effect_id)
        {
            return false;
        }
        self.memory_promotions.push(AgentMemoryPromotionRecord {
            effect_id,
            promoted,
            recorded_at: now,
        });
        self.trim_memory_promotions();
        true
    }

    /// The serialized size of the receipt list, `usize::MAX` if it cannot be
    /// encoded.
    pub(crate) fn memory_promotions_bytes(&self) -> usize {
        serde_json::to_vec(&self.memory_promotions).map_or(usize::MAX, |bytes| bytes.len())
    }

    /// Drops the oldest receipts while the list is past its count bound or
    /// its byte budget.
    pub(crate) fn trim_memory_promotions(&mut self) {
        while !self.memory_promotions.is_empty()
            && (self.memory_promotions.len() > AGENT_RUN_MAX_MEMORY_PROMOTIONS
                || self.memory_promotions_bytes() > AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES)
        {
            self.memory_promotions.remove(0);
        }
    }

    /// Records the current turn — the assistant turn and every tool result it
    /// collected — into the session-memory outbox, to be flushed to the store
    /// after the transition ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// This is where slice 1.11 hands a turn to session memory; the loop keeps no
    /// content of its own. It is called only when the run entity is wired with a
    /// session-memory backend, and it is idempotent on each entry's derived
    /// operation id, so a re-driven `RecordingTurn` transition records the same
    /// entries at the same sequences rather than duplicating them.
    pub(crate) fn record_session_turn(
        &mut self,
        scope: &AgentRunScope,
        now: AgentTimestampMillis,
    ) -> Result<usize, MemoryError> {
        let turn = self.turn;
        let mut recorded = 0;

        if let Some(model_turn) = self.pending_turn.as_deref() {
            let tools: Vec<String> = model_turn
                .tool_calls
                .iter()
                .map(|call| call.tool.to_string())
                .collect();
            let has_proposal = model_turn.proposal.is_some();
            let payload = serde_json::json!({
                "text": model_turn.text,
                "has_proposal": has_proposal,
                "tool_calls": tools,
            });
            let encoding = |error: String| MemoryError::Encoding { message: error };
            let size = |payload: &serde_json::Value| {
                serde_json::to_vec(payload)
                    .map(|bytes| bytes.len())
                    .map_err(|error| encoding(error.to_string()))
            };
            // The entry holds at most the inline bound of its JSON encoding,
            // and a quote or a control character grows when stored, so a text
            // that fits the turn can pass it. Then the copy is cut, by its
            // escaped size and between characters, to what the rest of the
            // entry leaves, and marked (issue #266). A turn that fits is
            // stored as it always was. The cut depends on the turn alone, so
            // a re-driven transition derives the same entry.
            let payload = match &model_turn.text {
                Some(text) if size(&payload)? > AGENT_TASK_INLINE_CONTENT_MAX_BYTES => {
                    let rest = size(&serde_json::json!({
                        "text": "",
                        "has_proposal": has_proposal,
                        "tool_calls": tools,
                        "text_truncated": true,
                    }))?;
                    let cut = crate::run::bounded_escaped(
                        text.as_str(),
                        AGENT_TASK_INLINE_CONTENT_MAX_BYTES.saturating_sub(rest),
                    );
                    serde_json::json!({
                        "text": cut,
                        "has_proposal": has_proposal,
                        "tool_calls": tools,
                        "text_truncated": true,
                    })
                }
                _ => payload,
            };
            let content =
                AgentTaskContent::inline(payload).map_err(|error| encoding(error.to_string()))?;
            if self.push_session_entry(
                scope,
                turn,
                MemoryEntryRole::Assistant,
                "assistant",
                content,
                None,
                (None, None),
                now,
            )? {
                recorded += 1;
            }
        }

        for result in self.tool_results.clone() {
            let discriminator = format!("tool-{}", result.call_id);
            // The tool and effect ride the entry as provenance beside the call
            // id: this is the last transition that knows them, since the
            // effect record leaves the loop with the turn
            // ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
            if self.push_session_entry(
                scope,
                turn,
                MemoryEntryRole::ToolResult,
                &discriminator,
                result.content,
                Some(result.call_id.to_string()),
                (result.tool, result.effect_id),
                now,
            )? {
                recorded += 1;
            }
        }

        Ok(recorded)
    }

    /// Records the task's bounded input as the run's opening
    /// [`MemoryEntryRole::User`] session entry, so the first turn's context
    /// snapshot carries the input the run was created to serve
    /// ([specification 13.2](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The entry is recorded at turn zero — turns count from one, so zero names
    /// what preceded them all — in the same compare-and-set that prepares the
    /// first model call. It is called only when the run entity is wired with a
    /// session-memory backend, and it is idempotent on the entry's derived
    /// operation id, so a re-driven transition records the same entry at the
    /// same sequence rather than duplicating it. The input fits by
    /// construction: task content and session entries share one inline bound.
    pub(crate) fn record_session_input(
        &mut self,
        scope: &AgentRunScope,
        input: &AgentTaskContent,
        now: AgentTimestampMillis,
    ) -> Result<bool, MemoryError> {
        self.push_session_entry(
            scope,
            0,
            MemoryEntryRole::User,
            "input",
            input.clone(),
            None,
            (None, None),
            now,
        )
    }

    /// Builds one session entry and pushes it to the outbox, returning whether it
    /// was new. A slot whose derived operation id is already owed is a replay and
    /// adds nothing; a full outbox fails closed.
    ///
    /// `provenance` is the tool and effect a [`MemoryEntryRole::ToolResult`]
    /// entry records; every other role passes `(None, None)`. It is stamped
    /// after construction because it is outside every derived identity.
    #[allow(clippy::too_many_arguments)]
    fn push_session_entry(
        &mut self,
        scope: &AgentRunScope,
        turn: u64,
        role: MemoryEntryRole,
        slot: &str,
        content: AgentTaskContent,
        source: Option<String>,
        provenance: (Option<AgentToolId>, Option<AgentEffectId>),
        now: AgentTimestampMillis,
    ) -> Result<bool, MemoryError> {
        let discriminator = format!("turn-{turn}-{slot}");
        let operation_id = MemoryOperationId::derive(scope, &discriminator).map_err(|error| {
            MemoryError::Encoding {
                message: error.to_string(),
            }
        })?;
        if self
            .session_outbox
            .iter()
            .any(|entry| entry.operation_id == operation_id)
        {
            return Ok(false);
        }
        if self.session_outbox.len() >= AGENT_RUN_SESSION_OUTBOX_CAPACITY {
            return Err(MemoryError::OutboxOverflow {
                maximum: AGENT_RUN_SESSION_OUTBOX_CAPACITY,
            });
        }
        let entry_id = MemoryEntryId::derive(scope, &discriminator).map_err(|error| {
            MemoryError::Encoding {
                message: error.to_string(),
            }
        })?;
        let sequence = MemorySequence::new(self.session_sequence.saturating_add(1));
        let entry = SessionMemoryEntry::new(
            entry_id,
            operation_id,
            sequence,
            role,
            content,
            turn,
            source,
            MemoryClassification::Unclassified,
            now,
        )?
        .with_tool_provenance(provenance.0, provenance.1);
        self.session_sequence = sequence.get();
        self.session_outbox.push(entry);
        Ok(true)
    }

    /// Drops the session-memory entries a flush has durably appended, keyed by
    /// their operation ids.
    pub(crate) fn clear_flushed_session_entries(&mut self, flushed: &[MemoryOperationId]) {
        self.session_outbox
            .retain(|entry| !flushed.contains(&entry.operation_id));
    }

    /// Clears the working set of the turn that has just been recorded.
    ///
    /// The turn's content is not kept: it belongs in session memory (slice 1.11)
    /// and in artifacts. Resolved effects of the turn leave with it, so the loop
    /// holds only what it is still waiting on — and what it still *owes*: an
    /// indeterminate effect stays until its reconciliation decision, because
    /// dropping it would drop the record that a decision is owed.
    ///
    /// Finished memory writes, the kinds held
    /// [outside the turn](crate::AgentRunEffectKind::outside_the_turn), leave
    /// at every recorded turn, whatever turn they were stamped with. Such a
    /// write often finishes after its own turn was recorded, and would
    /// otherwise stay for the life of the run until the record could hold no
    /// more (issue #259). A finished effect of any other kind from an earlier
    /// turn stays as before. An ended run records no turn, so it keeps the
    /// writes it finished. A run resting on its proposal records none either,
    /// and keeps the writes it finishes there until its next turn is recorded.
    ///
    /// A delegation or workflow cell whose send effect has left the record
    /// has its stored `input` replaced by an inline `null`; while the send is
    /// held, its outcome may be unknown and the input stays (issue #266).
    pub(crate) fn clear_turn(&mut self) {
        self.pending_turn = None;
        self.tool_results.clear();
        let turn = self.turn;
        self.effects.retain(|effect| {
            effect.blocks_settlement() || (effect.turn != turn && !effect.kind().outside_the_turn())
        });
        // A grant or checkpoint outlives its effect no longer than the effect
        // itself: once the effect leaves with the turn, the authorization it
        // carried is spent and the checkpoint is history.
        let held: std::collections::BTreeSet<&AgentEffectId> = self
            .effects
            .iter()
            .map(|effect| &effect.effect_id)
            .collect();
        // A delegation or workflow cell keeps the input it sent only while its
        // send effect is still on the record: nothing reads the cell's copy,
        // and a re-send after an unknown outcome uses the effect's own copy
        // (issue #266). A handoff cell is not touched.
        for cell in self.delegations.values_mut() {
            if !held.contains(&cell.record.effect) {
                cell.record.input = AgentTaskContent::Inline(serde_json::Value::Null);
            }
        }
        for cell in self.workflow_invocations.values_mut() {
            if !held.contains(&cell.record.effect) {
                cell.record.input = AgentTaskContent::Inline(serde_json::Value::Null);
            }
        }
        self.checkpoint_grants
            .retain(|grant| held.contains(&grant.effect_id));
        self.open_checkpoints
            .retain(|checkpoint| held.contains(&checkpoint.bound_effect.effect_id));
        self.resync_pending_checkpoint();
    }

    pub(crate) fn begin_turn(&mut self, feedback: Option<String>) {
        self.turn = self.turn.saturating_add(1);
        self.next_slot = 0;
        self.phase = AgentLoopPhase::PreparingContext;
        self.context_snapshot = None;
        self.proposal = None;
        self.feedback = feedback;
    }

    pub(crate) fn set_proposal(&mut self, proposal: AgentRunProposal) {
        self.proposal = Some(proposal);
    }

    /// Drops a proposal the task has answered, on a run that does not end in
    /// the same transition. A wind-down waits for a proposal's answer
    /// ([`Self::awaits_settlement`]), and one that has had it must not go on
    /// waiting; and a run that waits for a call it sent must not report the
    /// proposal as pending.
    pub(crate) fn clear_answered_proposal(&mut self) {
        self.proposal = None;
    }

    /// Whether the state holds a call [`Self::fence_unsent_effects`] would
    /// cancel: one that was never handed to the sink, of a kind the
    /// wind-down fence does not exempt.
    ///
    /// The fence and this question read one predicate, so what is asked and
    /// what is done cannot drift apart.
    pub(crate) fn holds_unsent_call_the_fence_cancels(&self) -> bool {
        self.effects.iter().any(fenced_by_wind_down)
    }

    pub(crate) fn set_accepted_result(&mut self, result: AgentAcceptedResult) {
        self.accepted_result = Some(Box::new(result));
    }
}

/// Whether the wind-down fence cancels `effect`: it is `Pending`, which the
/// flush ordering guarantees was never handed to the sink, and its kind is
/// not one the fence exempts
/// ([`crate::effect::AgentRunEffectKind::exempt_from_wind_down_fence`]).
fn fenced_by_wind_down(effect: &AgentRunEffect) -> bool {
    effect.is_pending() && !effect.kind().exempt_from_wind_down_fence()
}

impl VersionedAgentRecord for AgentLoopState {
    const RECORD_KIND: AgentRecordKind = AgentRecordKind::LoopState;

    fn schema_version(&self) -> StateSchemaVersion {
        self.schema_version
    }
}

#[cfg(test)]
impl AgentLoopState {
    /// The most bytes the owed outbox adds to the serialized record beyond
    /// its events' own: the `decision_outbox` field with its brackets and the
    /// separators of a full ring, and the `decision_sequence` and
    /// `decision_drops` counters at their widest.
    ///
    /// Measured, not counted by hand: this state is serialized once with an
    /// empty outbox and zeroed counters, and once with a ring of
    /// [`AGENT_RUN_DECISION_OUTBOX_CAPACITY`] copies of `event` and both
    /// counters at `u64::MAX`, and the events' own bytes are subtracted from
    /// the difference. The ring is full because every owed event past the
    /// first adds a separator; the outbox can be full by count and by bytes
    /// at once, since a small event is well under its share of
    /// [`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`].
    pub(crate) fn decision_outbox_container_max_bytes(&self, event: &AgentDecisionEvent) -> usize {
        let encoded = |state: &Self| {
            serde_json::to_vec(state)
                .expect("the loop state encodes")
                .len()
        };
        let mut empty = self.clone();
        empty.decision_outbox.clear();
        empty.decision_sequence = 0;
        empty.decision_drops = 0;
        let mut full = empty.clone();
        full.decision_outbox = vec![event.clone(); AGENT_RUN_DECISION_OUTBOX_CAPACITY];
        full.decision_sequence = u64::MAX;
        full.decision_drops = u64::MAX;
        encoded(&full) - encoded(&empty) - AGENT_RUN_DECISION_OUTBOX_CAPACITY * encoded_len(event)
    }

    /// Sets the two decision counters, for a test that measures what they add
    /// to the record.
    pub(crate) fn set_decision_counters(&mut self, sequence: u64, drops: u64) {
        self.decision_sequence = sequence;
        self.decision_drops = drops;
    }
}

#[cfg(test)]
mod tests {
    use rakka_agent_workflow::AgentTelemetryContext;

    use super::*;
    use crate::budget::{AgentBudgetAllocation, AgentBudgetGrant, AgentBudgetLimits};
    use crate::definition::AgentToolId;
    use crate::effect::{AgentEffectSpec, AgentRunEffectRequest};
    use crate::identity::{AgentId, AgentRunId, AgentRunScope, TenantId};
    use crate::model::{AgentToolCallId, AgentToolCallRequest};

    const TRACE_PARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    fn scope() -> AgentRunScope {
        AgentRunScope::new(
            TenantId::new("acme"),
            AgentId::new("support-agent").expect("the agent id is valid"),
            AgentRunId::new("run-1").expect("the run id is valid"),
        )
        .expect("the scope is valid")
    }

    fn state() -> AgentLoopState {
        AgentLoopState::started(
            AgentTaskId::new("ticket-1").expect("the task id is valid"),
            None,
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            AgentRevisionNumber::INITIAL,
            AgentRunBudget::allocate(
                AgentBudgetGrant::new(
                    AgentBudgetAllocation::unbounded(),
                    AgentBudgetLimits::unbounded(),
                ),
                AgentTimestampMillis::new(1),
            ),
        )
    }

    fn tool_effect(slot: usize) -> AgentRunEffect {
        let call = AgentToolCallRequest::new(
            AgentToolCallId::new(format!("call-{slot}")).expect("the call id is valid"),
            AgentToolId::new("charge-card").expect("the tool id is valid"),
            serde_json::json!({ "amount": 42 }),
        )
        .expect("the call is bounded");
        AgentRunEffect::new(
            &scope(),
            1,
            slot,
            AgentRunEffectRequest::Tool {
                call: Box::new(call),
            },
            &AgentEffectSpec::non_idempotent(),
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives")
    }

    fn stamped_context() -> AgentTelemetryContext {
        AgentTelemetryContext {
            trace_parent: Some(TRACE_PARENT.to_string()),
            ..AgentTelemetryContext::default()
        }
    }

    /// A memory promotion in `slot` that may make `max_attempts` attempts.
    fn promotion_effect(slot: usize, max_attempts: u32) -> AgentRunEffect {
        AgentRunEffect::new(
            &scope(),
            1,
            slot,
            AgentRunEffectRequest::MemoryPromotion {
                promotion: Box::new(crate::effect::AgentMemoryPromotionRequest {
                    from_sequence: crate::memory::MemorySequence::new(1),
                    to_sequence: crate::memory::MemorySequence::new(1),
                    kind: crate::memory::AgentPrivateMemoryKind::Semantic,
                    target: None,
                    confidence_bps: 9_000,
                    requested_by: rakka_agent_workflow::PrincipalRef {
                        principal_type: "service".to_string(),
                        principal_id: "memory-curator".to_string(),
                        display_name: None,
                    },
                    roles: None,
                }),
            },
            &AgentEffectSpec::idempotent(max_attempts).expect("the spec is valid"),
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives")
    }

    /// A claim append stamped with `turn`, in `slot`.
    fn claim_append_effect(turn: u64, slot: usize) -> AgentRunEffect {
        AgentRunEffect::new(
            &scope(),
            turn,
            slot,
            AgentRunEffectRequest::ClaimAppend {
                append: Box::new(crate::effect::AgentClaimAppendRequest {
                    space: crate::identity::KnowledgeSpaceId::new("space-alpha")
                        .expect("the space id is valid"),
                    subject: "finding".to_string(),
                    predicate: "links".to_string(),
                    object: crate::effect::AgentClaimObjectRequest::Node("evidence".to_string()),
                    confidence_bps: 5_000,
                    classification: MemoryClassification::Unclassified,
                    evidence: Vec::new(),
                    requested_by: rakka_agent_workflow::PrincipalRef {
                        principal_type: "service".to_string(),
                        principal_id: "researcher".to_string(),
                        display_name: None,
                    },
                }),
                provenance: Box::new(crate::effect::AgentClaimAppendProvenance {
                    agent: AgentId::new("support-agent").expect("the agent id is valid"),
                    goal: None,
                    task: AgentTaskId::new("ticket-1").expect("the task id is valid"),
                    run: AgentRunId::new("run-1").expect("the run id is valid"),
                    delegation: None,
                }),
            },
            &AgentEffectSpec::idempotent(3).expect("the spec is valid"),
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives")
    }

    /// The approval gate of `effect`, opened at `status`.
    fn approval_gate(
        effect: &AgentRunEffect,
        status: crate::checkpoints::AgentCheckpointStatus,
    ) -> AgentCheckpoint {
        let kind = crate::checkpoints::AgentCheckpointKind::Approval;
        let mut gate = AgentCheckpoint::open(
            AgentCheckpoint::id_for_effect(&effect.effect_id, effect.generation, kind),
            kind,
            scope(),
            effect,
            "review the write",
            rakka_agent_workflow::PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "reviewer".to_string(),
                display_name: None,
            },
            AgentTimestampMillis::new(1),
        )
        .expect("the gate opens");
        gate.status = status;
        gate
    }

    /// Issue #259: recording a turn drops every finished memory write, whatever
    /// turn it was stamped with, and nothing else the rule did not drop before.
    /// A write that blocks settlement stays, and so does the gate bound to it;
    /// a finished effect of another kind from an earlier turn stays; the gate
    /// of a write that left goes with it.
    #[test]
    fn clear_turn_drops_finished_memory_writes_of_every_turn_and_nothing_else() {
        use crate::checkpoints::AgentCheckpointStatus as Gate;
        use crate::effect::AgentRunEffectKind::{ClaimAppendCall, MemoryPromotionCall, ToolCall};
        use crate::effect::AgentRunEffectStatus::{
            Exhausted, Failed, Indeterminate, Pending, Ready, Succeeded,
        };
        let mut state = state();
        let with = |mut effect: AgentRunEffect, status| {
            effect.status = status;
            effect
        };
        let failed_append = with(claim_append_effect(1, 2), Failed);
        let failed_append_id = failed_append.effect_id.clone();
        let pending_promotion = with(promotion_effect(5, 3), Pending);
        let pending_promotion_id = pending_promotion.effect_id.clone();
        let failed_gate = approval_gate(&failed_append, Gate::Denied);
        let pending_gate = approval_gate(&pending_promotion, Gate::Open);
        for effect in [
            with(promotion_effect(0, 3), Succeeded),
            with(claim_append_effect(1, 1), Exhausted),
            failed_append,
            with(claim_append_effect(1, 3), Indeterminate),
            with(claim_append_effect(1, 4), Ready),
            pending_promotion,
            with(tool_effect(6), Succeeded),
            with(claim_append_effect(2, 0), Succeeded),
        ] {
            state.record_effect(effect).expect("the effect records");
        }
        state
            .record_checkpoint(failed_gate)
            .expect("the gate records");
        state
            .record_checkpoint(pending_gate)
            .expect("the gate records");
        state.turn = 2;

        state.clear_turn();

        let kept: Vec<_> = state
            .effects()
            .iter()
            .map(|e| (e.turn, e.kind(), e.status))
            .collect();
        assert_eq!(
            kept,
            vec![
                (1, ClaimAppendCall, Indeterminate),
                (1, ClaimAppendCall, Ready),
                (1, MemoryPromotionCall, Pending),
                (1, ToolCall, Succeeded),
            ]
        );
        assert!(state
            .open_checkpoints()
            .iter()
            .all(|c| c.bound_effect.effect_id != failed_append_id));
        assert!(state
            .open_checkpoints()
            .iter()
            .any(|c| c.bound_effect.effect_id == pending_promotion_id));
    }

    /// A checkpoint of `kind` on the promotion in `slot`, at `status`.
    fn gate_of_kind(
        slot: usize,
        kind: crate::checkpoints::AgentCheckpointKind,
        status: crate::checkpoints::AgentCheckpointStatus,
    ) -> AgentCheckpoint {
        let effect = promotion_effect(slot, 3);
        let mut gate = AgentCheckpoint::open(
            AgentCheckpoint::id_for_effect(&effect.effect_id, effect.generation, kind),
            kind,
            scope(),
            &effect,
            "review the write",
            rakka_agent_workflow::PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "reviewer".to_string(),
                display_name: None,
            },
            AgentTimestampMillis::new(1),
        )
        .expect("the checkpoint opens");
        gate.status = status;
        gate
    }

    /// Issue #266: a reconciliation checkpoint is never refused by count, and
    /// the cap of eight is on the gates still waiting for an answer.
    #[test]
    fn a_reconciliation_checkpoint_is_never_refused_by_count() {
        use crate::checkpoints::AgentCheckpointKind::{
            Approval, IndeterminateEffectReconciliation,
        };
        use crate::checkpoints::AgentCheckpointStatus::Open;
        let mut state = state();
        for slot in 0..AGENT_RUN_MAX_PENDING_EFFECTS {
            assert!(state
                .record_checkpoint(gate_of_kind(slot, Approval, Open))
                .expect("a waiting gate under the cap records"));
        }
        for slot in 0..AGENT_RUN_MAX_PENDING_EFFECTS {
            assert!(state
                .record_checkpoint(gate_of_kind(
                    100 + slot,
                    IndeterminateEffectReconciliation,
                    Open
                ))
                .expect("a reconciliation checkpoint is never refused by count"));
        }
        assert_eq!(
            state.open_checkpoints().len(),
            2 * AGENT_RUN_MAX_PENDING_EFFECTS
        );
        assert_eq!(
            state.record_checkpoint(gate_of_kind(8, Approval, Open)),
            Err(AgentEffectError::PendingOverflow {
                maximum: AGENT_RUN_MAX_PENDING_EFFECTS
            })
        );
        assert_eq!(
            state.open_checkpoints().len(),
            2 * AGENT_RUN_MAX_PENDING_EFFECTS
        );
    }

    /// Issue #266: a gate already answered or closed does not count toward the
    /// cap.
    #[test]
    fn closed_gates_do_not_count_toward_the_cap() {
        use crate::checkpoints::AgentCheckpointKind::Approval;
        use crate::checkpoints::AgentCheckpointStatus::{Cancelled, Open};
        let mut state = state();
        for slot in 0..AGENT_RUN_MAX_PENDING_EFFECTS {
            assert!(state
                .record_checkpoint(gate_of_kind(slot, Approval, Cancelled))
                .expect("a closed gate records"));
        }
        assert!(state
            .record_checkpoint(gate_of_kind(8, Approval, Open))
            .expect("a waiting gate records beside eight closed ones"));
        assert_eq!(
            state.open_checkpoints().len(),
            AGENT_RUN_MAX_PENDING_EFFECTS + 1
        );
    }

    #[test]
    fn only_uncounted_calls_still_out_hold_attempts_uncounted() {
        use crate::effect::AgentRunEffectStatus as Status;
        let mut state = state();
        let with = |mut effect: AgentRunEffect, status: Status| {
            effect.status = status;
            effect
        };
        // Held: an uncounted call `Ready`, and one `Pending`.
        state
            .record_effect(with(promotion_effect(0, 3), Status::Ready))
            .expect("the effect records");
        state
            .record_effect(with(promotion_effect(1, 5), Status::Pending))
            .expect("the effect records");
        // Not held: an uncounted call with an outcome, and one whose outcome
        // is unknown, which settled its reservation when it was reported.
        state
            .record_effect(with(promotion_effect(2, 7), Status::Succeeded))
            .expect("the effect records");
        state
            .record_effect(with(promotion_effect(3, 11), Status::Indeterminate))
            .expect("the effect records");
        // Not held: the agent's own call, out.
        let tool = with(tool_effect(4), Status::Ready);
        assert!(tool.kind().counts_against_attempts());
        state.record_effect(tool).expect("the effect records");

        assert_eq!(state.attempts_held_uncounted(), 3 + 5);
    }

    #[test]
    fn a_committed_effect_is_stamped_with_the_committing_segments_context() {
        let mut state = state();
        state.record_telemetry(stamped_context());

        state
            .record_effect(tool_effect(0))
            .expect("the effect commits");

        assert_eq!(
            state.effects()[0].telemetry,
            stamped_context(),
            "the committing segment's context rides the effect to its ticket"
        );
    }

    #[test]
    fn a_replayed_effect_keeps_the_context_of_its_first_commit() {
        let mut state = state();
        state.record_telemetry(stamped_context());
        state
            .record_effect(tool_effect(0))
            .expect("the effect commits");

        // The re-driven transition arrives inside a different segment.
        state.record_telemetry(AgentTelemetryContext::default());
        state
            .record_effect(tool_effect(0))
            .expect("the replay is absorbed");

        assert_eq!(state.effects().len(), 1);
        assert_eq!(
            state.effects()[0].telemetry,
            stamped_context(),
            "a replay must not re-stamp a newer segment onto the first commit"
        );
    }

    #[test]
    fn a_malformed_recorded_context_is_dropped_before_it_is_durable() {
        let mut state = state();
        state.record_telemetry(AgentTelemetryContext {
            trace_parent: Some("not-a-traceparent".to_string()),
            ..AgentTelemetryContext::default()
        });
        assert_eq!(state.telemetry(), &AgentTelemetryContext::default());
    }

    fn promoted_refs(count: usize, id_len: usize, seed: usize) -> Vec<AgentPromotedMemoryRef> {
        (0..count)
            .map(|index| AgentPromotedMemoryRef {
                memory_id: crate::memory::AgentPrivateMemoryId::new(format!(
                    "{:x<id_len$}",
                    format!("mem-{seed}-{index}-")
                ))
                .expect("the memory id is valid"),
                revision: AgentRevisionNumber::INITIAL,
                source_entry: MemoryEntryId::new(format!(
                    "{:e<id_len$}",
                    format!("entry-{seed}-{index}-")
                ))
                .expect("the entry id is valid"),
            })
            .collect()
    }

    #[test]
    fn receipts_past_the_byte_budget_drop_the_oldest_first() {
        let mut state = state();
        let mut recorded = 0;
        // 40 refs of ~45-byte ids are ~5 KiB: a handful pass the 16 KiB budget
        // well before the 16-receipt count bound.
        while recorded < 8 {
            let id = AgentEffectId::new(format!("promotion-{recorded}"));
            assert!(state.record_memory_promotion(
                id,
                promoted_refs(40, 45, recorded),
                AgentTimestampMillis::new(1),
            ));
            assert!(
                state.memory_promotions_bytes() <= AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
                "the list stays within the byte budget"
            );
            recorded += 1;
        }
        let held = state.memory_promotions();
        assert!(held.len() < 8, "the budget, not the count, bound the list");
        assert_eq!(
            held.last().expect("the newest receipt is held").effect_id,
            AgentEffectId::new("promotion-7")
        );
        assert!(held
            .iter()
            .all(|receipt| receipt.effect_id != AgentEffectId::new("promotion-0")));
    }

    #[test]
    fn a_receipt_larger_than_the_whole_budget_is_not_kept() {
        let mut state = state();
        let recorded = state.record_memory_promotion(
            AgentEffectId::new("promotion-big"),
            promoted_refs(64, crate::identity::AGENT_IDENTITY_MAX_LENGTH, 0),
            AgentTimestampMillis::new(1),
        );
        assert!(recorded, "the effect id was not already held");
        assert!(state.memory_promotions().is_empty());
    }

    #[test]
    fn a_stored_receipt_list_over_budget_decodes_unchanged_and_trims_to_budget() {
        let mut state = state();
        for index in 0..AGENT_RUN_MAX_MEMORY_PROMOTIONS {
            state.memory_promotions.push(AgentMemoryPromotionRecord {
                effect_id: AgentEffectId::new(format!("promotion-{index}")),
                promoted: promoted_refs(36, 100, index),
                recorded_at: AgentTimestampMillis::new(1),
            });
        }
        assert!(state.memory_promotions_bytes() > AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES);
        let encoded = serde_json::to_vec(&state).expect("the loop state encodes");
        let decoded: AgentLoopState =
            serde_json::from_slice(&encoded).expect("an over-budget list still decodes");
        assert_eq!(decoded, state);

        state.trim_memory_promotions();
        assert!(state.memory_promotions_bytes() <= AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES);
        let held = state.memory_promotions();
        assert!(!held.is_empty() && held.len() < AGENT_RUN_MAX_MEMORY_PROMOTIONS);
        let first = AGENT_RUN_MAX_MEMORY_PROMOTIONS - held.len();
        for (offset, receipt) in held.iter().enumerate() {
            assert_eq!(
                receipt.effect_id,
                AgentEffectId::new(format!("promotion-{}", first + offset))
            );
        }
    }

    /// Amendment A4: a grant binds one generation, so recording a new
    /// generation's grant drops the effect's others.
    #[test]
    fn recording_a_grant_drops_the_effects_other_generations() {
        use crate::checkpoints::{
            AgentApprovalDecision, AgentCheckpointDecision, AgentCheckpointKind,
            AgentCheckpointOutcome,
        };
        use crate::effect::AgentEffectGeneration;
        use crate::identity::{AgentOperationId, AgentOperationKind};
        use rakka_agent_workflow::{HumanCheckpointId, PrincipalRef};

        let principal = || PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "operator".to_string(),
            display_name: None,
        };
        let effect = tool_effect(0);
        let mut checkpoint = AgentCheckpoint::open(
            HumanCheckpointId::new("ck-1"),
            AgentCheckpointKind::Approval,
            scope(),
            &effect,
            "Approve charging the card.",
            principal(),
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
                principal(),
                AgentCheckpointDecision::Approval(AgentApprovalDecision::Approve {
                    credential_binding: None,
                    expires_at: AgentTimestampMillis::new(1_000),
                    allowed_use_count: 1,
                }),
                AgentTimestampMillis::new(2),
            )
            .expect("the approval resolves");
        let AgentCheckpointOutcome::Granted(grant) = report.outcome else {
            panic!("an approval issues a grant");
        };
        let at = |generation: u32| AgentCheckpointGrant {
            generation: AgentEffectGeneration::new(generation),
            ..(*grant).clone()
        };

        let mut state = state();
        state.record_grant(at(1));
        state.record_grant(at(2));
        assert_eq!(state.checkpoint_grants().len(), 1, "one grant per effect");
        state.record_grant(at(3));
        assert_eq!(state.checkpoint_grants().len(), 1);
        assert_eq!(
            state.checkpoint_grants()[0].generation,
            AgentEffectGeneration::new(3)
        );
    }

    /// A delegation cell in `slot` whose send effect is `effect`, with a real
    /// input.
    fn sent_delegation(slot: usize, turn: u64, effect: &AgentEffectId) -> AgentDelegationCell {
        let delegation = crate::delegation::delegation_id_for(&scope(), turn, slot)
            .expect("the delegation id derives");
        AgentDelegationCell::pending(Box::new(crate::delegation::AgentDelegationRecord {
            environments: Default::default(),
            knowledge_spaces: Default::default(),
            read_capabilities: Default::default(),
            delegation: delegation.clone(),
            goal: None,
            parent_task: AgentTaskId::new("ticket-1").expect("the task id is valid"),
            parent_run: scope(),
            lineage: Vec::new(),
            ancestors: Vec::new(),
            depth: 1,
            requested_skill: crate::definition::AgentCapabilityId::new("translation")
                .expect("the capability id is valid"),
            resolved: crate::delegation::AgentDelegationTarget::new(
                AgentId::new("translator").expect("the agent id is valid"),
                crate::definition::AgentTaskDefinitionId::new("translate-document")
                    .expect("the definition id is valid"),
            ),
            a2a_message_id: delegation.as_str().to_string(),
            deduplication_key: delegation.as_str().to_string(),
            turn,
            slot,
            effect: effect.clone(),
            call_id: AgentToolCallId::new(format!("delegate-{turn}-{slot}"))
                .expect("the call id is valid"),
            input: AgentTaskContent::inline(serde_json::json!({"text": "hello"}))
                .expect("the input is bounded"),
            result_schema: None,
            budget: None,
            granted_descendants: None,
            deadline: None,
            definition_revision: AgentRevisionNumber::INITIAL,
            settings_revision: AgentRevisionNumber::INITIAL,
            telemetry: AgentTelemetryContext::default(),
            created_at: AgentTimestampMillis::new(1),
        }))
    }

    /// A workflow cell in `slot` whose start effect is `effect`, with a real
    /// input.
    fn started_workflow(
        slot: usize,
        turn: u64,
        effect: &AgentEffectId,
    ) -> crate::workflow_tool::AgentWorkflowInvocationCell {
        let invocation = crate::workflow_tool::workflow_invocation_id_for(&scope(), turn, slot)
            .expect("the invocation id derives");
        crate::workflow_tool::AgentWorkflowInvocationCell::pending(Box::new(
            crate::workflow_tool::AgentWorkflowInvocationRecord {
                invocation: invocation.clone(),
                goal: None,
                parent_task: AgentTaskId::new("ticket-1").expect("the task id is valid"),
                parent_run: scope(),
                workflow_tool: crate::definition::AgentWorkflowToolId::new("refund-flow")
                    .expect("the tool id is valid"),
                descriptor_version: AgentRevisionNumber::new(1),
                descriptor_digest: AgentContentDigest::sha256_of_bytes(b"descriptor"),
                workflow_type: "refund".to_string(),
                definition_version: rakka_agent_workflow::WorkflowDefinitionVersion::new("v1"),
                required_capabilities: std::collections::BTreeSet::new(),
                child_run: crate::workflow_tool::child_workflow_run_id(&invocation),
                deduplication_key: invocation.as_str().to_string(),
                turn,
                slot,
                effect: effect.clone(),
                call_id: AgentToolCallId::new(format!("start-{turn}-{slot}"))
                    .expect("the call id is valid"),
                input: AgentTaskContent::inline(serde_json::json!({"order": "o-1"}))
                    .expect("the input is bounded"),
                deadline: None,
                definition_revision: AgentRevisionNumber::new(1),
                settings_revision: AgentRevisionNumber::new(1),
                telemetry: AgentTelemetryContext::default(),
                created_at: AgentTimestampMillis::new(1),
            },
        ))
    }

    fn dropped_input() -> AgentTaskContent {
        AgentTaskContent::Inline(serde_json::Value::Null)
    }

    /// A state with one delegation and one workflow cell, whose send effects
    /// are real effects of the turn (only their ids matter to the cells),
    /// recorded at `status`.
    fn state_with_sends(status: crate::effect::AgentRunEffectStatus) -> AgentLoopState {
        let mut state = state();
        let mut send = tool_effect(0);
        send.status = status;
        let mut start = tool_effect(1);
        start.status = status;
        state.record_delegation(sent_delegation(0, 1, &send.effect_id));
        state.record_workflow_invocation(started_workflow(1, 1, &start.effect_id));
        state.record_effect(send).expect("the effect records");
        state.record_effect(start).expect("the effect records");
        state.turn = 1;
        state
    }

    /// The assistant entry a turn of `text` and `tools` records.
    fn recorded_assistant(text: Option<&str>, tools: &[String]) -> serde_json::Value {
        let mut turn = AgentModelTurn::new(crate::CURRENT_AGENT_LOOP_ADAPTER_VERSION);
        if let Some(text) = text {
            turn = turn.with_text(text);
        }
        for (index, tool) in tools.iter().enumerate() {
            turn = turn.with_tool_call(
                AgentToolCallRequest::new(
                    AgentToolCallId::new(format!("call-{index}")).expect("the call id is valid"),
                    AgentToolId::new(tool.as_str()).expect("the tool id is valid"),
                    serde_json::json!({}),
                )
                .expect("the call is bounded"),
            );
        }
        let mut state = state();
        state.turn = 1;
        state.set_pending_turn(turn);
        let recorded = state
            .record_session_turn(&scope(), AgentTimestampMillis::new(1))
            .expect("the turn records");
        assert_eq!(recorded, 1);
        let entry = state.session_outbox().first().expect("one entry").clone();
        match entry.content {
            AgentTaskContent::Inline(value) => {
                assert!(
                    serde_json::to_vec(&value).expect("encodes").len()
                        <= AGENT_TASK_INLINE_CONTENT_MAX_BYTES
                );
                value
            }
            other => panic!("the entry is inline, not {other:?}"),
        }
    }

    fn assert_cut(value: &serde_json::Value, original: &str) {
        let text = value["text"].as_str().expect("text is kept");
        assert!(!text.is_empty());
        assert!(text.len() < original.len());
        assert!(original.starts_with(text));
        assert_eq!(value["text_truncated"], serde_json::json!(true));
    }

    #[test]
    fn text_that_grows_when_stored_is_cut_to_fit() {
        let quotes = "\"".repeat(4096);
        let escapes = format!("{}{}", "\u{1b}".repeat(850), "x".repeat(3246));
        for original in [&quotes, &escapes] {
            let value = recorded_assistant(Some(original), &[]);
            assert_cut(&value, original);
        }
        let names: Vec<String> = (0..8).map(|_| "\"".repeat(256)).collect();
        let value = recorded_assistant(Some(&quotes), &names);
        assert_cut(&value, &quotes);
        assert_eq!(value["tool_calls"].as_array().expect("names").len(), 8);
        for name in &names {
            assert!(value["tool_calls"]
                .as_array()
                .expect("names")
                .contains(&serde_json::json!(name)));
        }
    }

    /// The cut keeps as much as fits: the stored entry is within one
    /// character of the limit.
    #[test]
    fn a_cut_fills_the_entry_to_the_limit() {
        let original = "\"".repeat(4096);
        let value = recorded_assistant(Some(&original), &[]);
        let size = serde_json::to_vec(&value).expect("encodes").len();
        assert!(size <= AGENT_TASK_INLINE_CONTENT_MAX_BYTES);
        assert!(
            size + 2 > AGENT_TASK_INLINE_CONTENT_MAX_BYTES,
            "size {size}"
        );
    }

    #[test]
    fn a_cut_never_splits_a_character() {
        let mut original = "\u{1b}".repeat(900);
        while original.len() < 900 * 3 + 4096 {
            original.push_str("\"é");
        }
        original.truncate(
            (0..=900 * 3 + 4096)
                .rev()
                .find(|index| original.is_char_boundary(*index))
                .unwrap_or(0),
        );
        let value = recorded_assistant(Some(&original), &[]);
        assert_cut(&value, &original);
    }

    #[test]
    fn a_turn_that_fits_is_stored_as_before() {
        let original = "x".repeat(4096);
        let value = recorded_assistant(Some(&original), &[]);
        assert_eq!(
            value,
            serde_json::json!({
                "text": original,
                "has_proposal": false,
                "tool_calls": [],
            })
        );
        assert!(value.get("text_truncated").is_none());
    }

    #[test]
    fn a_turn_with_no_text_is_stored_as_before() {
        let value = recorded_assistant(None, &[]);
        assert_eq!(value["text"], serde_json::Value::Null);
        assert!(value.get("text_truncated").is_none());
    }

    #[test]
    fn a_sent_input_leaves_when_its_turn_closes() {
        let mut state = state_with_sends(crate::effect::AgentRunEffectStatus::Succeeded);
        let before = state.clone();

        state.clear_turn();

        let mut want = before;
        for cell in want.delegations.values_mut() {
            cell.record.input = dropped_input();
        }
        for cell in want.workflow_invocations.values_mut() {
            cell.record.input = dropped_input();
        }
        // Everything else about both cells is as it was; the effects left
        // with the turn, so compare the cells and not the whole state.
        assert_eq!(state.delegations, want.delegations);
        assert_eq!(state.workflow_invocations, want.workflow_invocations);
        let wire = serde_json::to_vec(&state).expect("the state encodes");
        let decoded: AgentLoopState = serde_json::from_slice(&wire).expect("the state decodes");
        assert_eq!(decoded, state);
        assert!(String::from_utf8(wire)
            .expect("the wire is text")
            .contains(r#""input":{"inline":null}"#));
    }

    #[test]
    fn an_input_stays_while_its_send_is_held() {
        let mut state = state_with_sends(crate::effect::AgentRunEffectStatus::Indeterminate);
        let before = state.clone();

        state.clear_turn();

        assert_eq!(state.delegations, before.delegations);
        assert_eq!(state.workflow_invocations, before.workflow_invocations);
        assert!(state
            .delegations
            .values()
            .all(|cell| cell.record.input != dropped_input()));
    }

    #[test]
    fn an_older_records_sent_inputs_leave_at_the_next_turn() {
        let mut state = state();
        state.record_delegation(sent_delegation(0, 1, &AgentEffectId::new("gone-1")));
        state.record_delegation(sent_delegation(0, 2, &AgentEffectId::new("gone-2")));
        state.record_workflow_invocation(started_workflow(1, 1, &AgentEffectId::new("gone-3")));
        state.record_workflow_invocation(started_workflow(1, 2, &AgentEffectId::new("gone-4")));
        state.turn = 3;

        state.clear_turn();

        assert_eq!(state.delegations.len(), 2);
        assert_eq!(state.workflow_invocations.len(), 2);
        assert!(state
            .delegations
            .values()
            .all(|cell| cell.record.input == dropped_input()));
        assert!(state
            .workflow_invocations
            .values()
            .all(|cell| cell.record.input == dropped_input()));
    }
}
