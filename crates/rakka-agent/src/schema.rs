//! Schema versions and fail-closed compatibility for persisted agent records.
//!
//! Every durable record in this crate carries a [`StateSchemaVersion`], and a
//! version this binary does not understand is rejected instead of being
//! interpreted with guessed semantics. That rule is cross-cutting: it binds from
//! M1 for every record any later milestone persists, so a rolling update never
//! reads a newer record optimistically and never silently reinterprets an older
//! one ([specification section 20](../../../docs/plans/rakka-agent/spec.md)).
//!
//! The default policy is N/N+1: a binary reads the version it writes and the
//! version immediately before it, which is what a Kubernetes rolling update
//! needs while both generations share a cluster. Anything older must be
//! backfilled before the next deployment; anything newer means an older binary
//! is reading a record written by a newer peer, and it fails closed. The run
//! state and the escrow ledger are the kinds whose default window reaches
//! further back: see [`AgentSchemaPolicy::n_plus_one`].

use std::error::Error;
use std::fmt::{self, Display, Formatter};

use rakka_agent_workflow::StateSchemaVersion;
use serde::{Deserialize, Serialize};

/// Current schema version of the durable [`crate::agent::AgentEntityState`].
///
/// Version 2 adds the active-time limit
/// ([`crate::definition::AgentBudgetCeilings::max_active_millis`], issue #257)
/// to the envelopes the agent's record holds: its definition's, and the one
/// its admission decision admitted. A version-1 build would drop it when it
/// rewrote the record, which every agent command does, and the agent's
/// envelope would stop bounding the limit for a later setup's narrowing or an
/// admission's check, even after a roll forward. Under the N/N+1 policy it
/// fails closed on a version-2 record instead.
///
/// The stamp is by content. An agent is stored at
/// [`INITIAL_AGENT_ENTITY_STATE_SCHEMA_VERSION`] unless one of those envelopes
/// carries `max_active_millis`, and the write that first gives the record the
/// field raises it to version 2. No write lowers a stamp. An agent without the
/// limit stays at version 1, encodes byte for byte as before, and both
/// generations keep reading and writing it. The definition and admission
/// records nested in it keep their own versions: the agent's stamp is the one
/// an older build checks first, on every load.
pub const CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(2);

/// The schema version of an [`crate::agent::AgentEntityState`] that holds none
/// of what version 2 added.
///
/// An agent is stored at it until its definition's envelope, or the envelope
/// its admission decision admitted, carries an active-time limit
/// ([`crate::definition::AgentBudgetCeilings::max_active_millis`]). The write
/// that puts the limit there stamps
/// [`CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION`].
pub const INITIAL_AGENT_ENTITY_STATE_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::definition::AgentDefinitionRevision`].
pub const CURRENT_AGENT_DEFINITION_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::definition::SettingsRevision`].
pub const CURRENT_AGENT_SETTINGS_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::definition::AgentSetupRevision`].
pub const CURRENT_AGENT_SETUP_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// The schema version of an [`crate::task::AgentTaskState`] that holds none of
/// what versions 2 and 3 added. A new task is stored at it, unless its
/// definition, or its continuous goal's epoch definition, allows retries: that
/// one is stamped version 2 in its first write. A task whose `last_refusal`
/// is a `work-held` refusal is stamped version 3, and keeps it after the hold
/// clears.
pub const INITIAL_AGENT_TASK_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of the durable [`crate::task::AgentTaskState`].
///
/// Version 2 adds [`crate::task::AgentTaskTerminalReason::RunFailed`], the
/// count of retries a task has used ([`crate::task::AgentTask::run_retries`]),
/// and the limit a definition sets
/// ([`crate::task::AgentTaskLimits::max_run_retries`], issue #254). An older
/// build cannot decode the new terminal reason, and would drop the two numbers
/// when it re-persisted the record: a task keeps accepting settlement, and
/// nothing would write them back.
///
/// Version 3 adds the `work-held` assignment refusal
/// ([`crate::task::AgentAssignmentRefusalReason::WorkHeld`], issue #305): a
/// task a deployment's work gate holds records it in `last_refusal`, and a
/// build that predates the reason cannot decode it. Under the N/N+1 policy a
/// build behind the record fails closed on it instead of rewriting it.
///
/// A record is stamped by what it holds: the participant raises the version in
/// the write that first gives the record any of that content, and never lowers
/// it. A task that holds none of it stays at version 1, encodes byte for byte
/// as before, and every generation keeps reading and writing it. The task kind
/// reads versions 1 through 3, which is why its window is an exception to the
/// N/N+1 default, as the run state's is
/// ([`CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION`]).
pub const CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(3);

/// Current schema version of a persisted [`crate::task::AgentTaskDefinition`].
pub const CURRENT_AGENT_TASK_DEFINITION_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::task::AgentTaskHistoryEntry`].
pub const CURRENT_AGENT_TASK_HISTORY_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of the durable [`crate::run::AgentRunState`].
///
/// Version 2 adds [`crate::run::AgentRun::terminal_at`], the clock short-term
/// retention is measured from. The bump is what stops a rolling update from
/// *erasing* it. Serde drops a field it does not know; a terminal run keeps
/// accepting settlement and return commands, so an older peer would apply one
/// and re-persist the record without the stamp; and the stamp is written
/// exactly once, under an already-terminal guard, so nothing could ever put it
/// back. Under the N/N+1 policy a version-1 binary fails closed on a version-2
/// record instead, which is the whole point of versioning a durable shape.
///
/// A record created before the bump keeps saying version 1 until the run
/// terminalizes, which is the transition that gives it the version-2 field;
/// [`crate::run::AgentRunState`] raises its own stamp to at least version 2
/// there. Until then both generations round-trip it losslessly, so a live run
/// is never stalled by the bump.
///
/// Version 3 adds the run's active-time limit
/// ([`crate::budget::AgentBudgetLimits::max_active_millis`], issue #257) and
/// what the run counts against it. A version-2 build would drop both when it
/// re-persisted the record, and the run would carry on with no active limit,
/// so under the N/N+1 policy it fails closed on a version-3 record instead.
///
/// The stamp is by content, as the task state's is. A new run is stored at
/// [`INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION`], and is raised to version 3 when
/// it accepts a grant whose limits carry `max_active_millis`, and only then.
/// A run without the limit stays at version 2, encodes byte for byte as
/// before, and both generations keep reading and writing it. No write lowers
/// a stamp.
///
/// Version 3 changes nothing about how a version-1 record decodes, so the
/// default policy still reads version 1 (see [`AgentSchemaPolicy::n_plus_one`]).
pub const CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(3);

/// The schema version of an [`crate::run::AgentRunState`] that holds none of
/// what version 3 added: every new run is stored at it.
///
/// A run stays at it unless the grant it accepts carries an active-time limit
/// ([`crate::budget::AgentBudgetLimits::max_active_millis`]). That run is
/// stamped [`CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION`] in the transition that
/// accepts its assignment.
pub const INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(2);

/// Current schema version of the durable [`crate::team::AgentTeamState`].
pub const CURRENT_AGENT_TEAM_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::team::AgentTeamHistoryEntry`].
pub const CURRENT_AGENT_TEAM_HISTORY_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of the durable
/// [`crate::conversation::AgentConversationState`].
pub const CURRENT_AGENT_CONVERSATION_STATE_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::conversation::AgentConversationHistoryEntry`].
pub const CURRENT_AGENT_CONVERSATION_HISTORY_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::loop_runtime::AgentLoopState`].
///
/// The loop state versions separately from the run state that carries it,
/// because the loop is the part that evolves: a new phase or a new pending
/// reference must not force every run record to be rewritten
/// ([specification 9.4](../../../docs/plans/rakka-agent/spec.md)).
pub const CURRENT_AGENT_LOOP_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::effect::AgentRunEffect`].
pub const CURRENT_AGENT_RUN_EFFECT_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::model::AgentModelTurn`].
///
/// The Rakka-owned turn is the only durable format for what a model produced, so
/// it carries its own version: an adapter upgrade migrates *this* record, and no
/// provider type is ever the compatibility contract
/// ([specification 10.2](../../../docs/plans/rakka-agent/spec.md)).
pub const CURRENT_AGENT_MODEL_TURN_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::budget::AgentEscrowLedger`].
///
/// The ledger versions separately from the entity state that carries it: the
/// escrow hierarchy grows a scope — a goal, an epoch — without any of that
/// touching the records of the entities it hangs under
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Version 3 adds a per-child cap
/// ([`crate::budget::AgentChildEscrow::cap`], issue #257, part 4): the most a
/// run may hold in total, top-ups included. A build that did not know the cap
/// would drop it when it rewrote the ledger, which every assignment,
/// settlement and return does, and would top the run up past it. Under the
/// default policy it fails closed on the task that holds a version-3 ledger
/// instead.
///
/// A ledger is stamped by what it carries, and the stamp is never lowered: 1
/// ([`INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`]) by default, 2
/// ([`AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION`]) when its limits carry
/// the active-time limit, and 3 once any child has been opened with a cap
/// ([`crate::budget::AgentEscrowLedger::open_child_with_cap`]). A ledger that
/// carries neither stays at version 1 and encodes byte for byte as before. The
/// task state that carries the ledger keeps its own version: the ledger's
/// stamp is the one an older build checks.
pub const CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(3);

/// The schema version of an [`crate::budget::AgentEscrowLedger`] whose limits
/// carry the active-time limit
/// ([`crate::budget::AgentBudgetLimits::max_active_millis`], issue #257, part
/// 3) and that holds no capped child.
///
/// [`crate::budget::AgentEscrowLedger::new`] stamps it. A build that predates
/// the limit would drop it when it rewrote the ledger, so it must refuse the
/// ledger instead.
pub const AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(2);

/// The schema version of an [`crate::budget::AgentEscrowLedger`] whose limits
/// carry no active-time limit.
///
/// A ledger is opened at it unless its limits carry
/// [`crate::budget::AgentBudgetLimits::max_active_millis`]: that one is opened
/// at [`AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION`]. A capped child
/// raises either to [`CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`].
pub const INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::admission::AutonomyAdmissionDecision`].
///
/// An admission decision is immutable and outlives the definition revision it
/// admitted, so it carries its own version rather than the agent state's: a
/// decision recorded by an earlier binary must still be interpretable, or fail
/// closed ([specification 7.4](../../../docs/plans/rakka-agent/spec.md)).
pub const CURRENT_AGENT_ADMISSION_DECISION_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a durable [`crate::choreography::AgentExchangeJournal`].
pub const CURRENT_AGENT_EXCHANGE_JOURNAL_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of an [`crate::choreography::AgentExchangeEnvelope`].
pub const CURRENT_AGENT_EXCHANGE_ENVELOPE_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of an [`crate::choreography::AgentExchangeReply`].
pub const CURRENT_AGENT_EXCHANGE_REPLY_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::memory::SessionMemoryEntry`].
///
/// A session entry outlives the run that wrote it — terminal-run retention is
/// tenant policy ([specification 13.2](../../../docs/plans/rakka-agent/spec.md))
/// — and it is persisted in a store independent of the run's own state, so it
/// carries its own version and fails closed on one this binary cannot read.
pub const CURRENT_AGENT_SESSION_MEMORY_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::memory::MemoryContextSnapshot`].
///
/// A snapshot is immutable and content-addressed, and a model-effect retry reads
/// it back long after it was assembled
/// ([specification 13.5](../../../docs/plans/rakka-agent/spec.md)), so it carries
/// its own version rather than the run state's. Slice 2.2 reshaped the
/// private-selection field from bare identities to content-embedding
/// selections without bumping this version, under the unreleased-branch rule
/// the slice 1.7 amendment recorded: no released writer has ever persisted
/// the earlier shape, and every record written so far carries an empty
/// selection, which the reshaped field still loads. The first reshape after a
/// release must bump it.
///
/// Version 2 is that bump (issue #69): the communal selection became
/// claim-shaped, and a record of the communal search was added. The stamp is
/// staged, as [`CURRENT_AGENT_DECISION_EVENT_SCHEMA_VERSION`]'s is. A
/// snapshot is written as version 2 exactly when a communal search ran, and
/// as [`AGENT_MEMORY_CONTEXT_SNAPSHOT_WITHOUT_COMMUNAL_SCHEMA_VERSION`]
/// otherwise, with the bytes and digest it had before. This constant is the
/// highest version this binary reads and writes.
pub const CURRENT_AGENT_MEMORY_CONTEXT_SNAPSHOT_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(2);

/// The schema version of a [`crate::memory::MemoryContextSnapshot`] that
/// records no communal search: version 1, the only version there was before
/// the communal read path.
///
/// A run with no communal bundle, or one whose turn searched no knowledge
/// space, writes this version, so a binary from before the read path still
/// reads everything such a run writes.
pub const AGENT_MEMORY_CONTEXT_SNAPSHOT_WITHOUT_COMMUNAL_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::observability::AgentDecisionEvent`].
///
/// A decision event is a projection record, never the correctness source, but
/// it is persisted with bounded retention and read back by the session view,
/// so it evolves under the same fail-closed rule as every other record.
///
/// The stamp follows the writer's decision-event vocabulary
/// ([`crate::observability::AgentDecisionEventVocabulary::schema_version`]):
/// the first vocabulary writes version 1, so a binary at the earlier pin still
/// decodes it, and the second writes version 2. This constant is the highest
/// version this binary reads and writes; the next bump belongs to the next
/// vocabulary that adds a kind, a field or an outcome.
pub const CURRENT_AGENT_DECISION_EVENT_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(2);

/// Current schema version of a persisted
/// [`crate::memory::AgentPrivateMemory`].
///
/// A private memory outlives every run that touched it — it is the agent's
/// long-term record, scoped `(TenantId, AgentId)` and persisted in a store
/// independent of any run's state
/// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)) — so it
/// carries its own version and fails closed on one this binary cannot read.
/// Slice 2.1 reshaped the record declared by slice 1.11 without bumping this
/// version, under the unreleased-branch rule the slice 1.7 amendment recorded:
/// no released writer has ever persisted the earlier shape. The first reshape
/// after a release must bump it.
pub const CURRENT_AGENT_PRIVATE_MEMORY_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of a persisted [`crate::checkpoints::AgentCheckpoint`].
///
/// A checkpoint outlives the effect generation it gates — it is resolved by a
/// human or authorization service after the run has passivated — so it carries
/// its own version rather than the run state's: a checkpoint opened by an
/// earlier binary must still be interpretable on resolution, or fail closed
/// ([specification 12.2](../../../docs/plans/rakka-agent/spec.md)).
pub const CURRENT_AGENT_CHECKPOINT_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::wake::AgentWakePolicyRevision`].
///
/// A wake-policy revision outlives every wake constructed under it — a wake
/// binds the policy revision in force at construction, and an operator reads
/// that contract back long after the policy moved on — so it carries its own
/// version rather than the goal or task state's, and fails closed on one this
/// binary cannot read.
pub const CURRENT_AGENT_WAKE_POLICY_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::goal::AgentGoalSpecRevision`].
///
/// A goal-spec revision outlives every decision made under it — a terminal
/// decision names the criteria revision it evaluated, and an operator reads
/// that contract back long after the goal ended — so it carries its own
/// version rather than the coordinating task state's, and fails closed on one
/// this binary cannot read.
pub const CURRENT_AGENT_GOAL_SPEC_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Current schema version of a persisted
/// [`crate::evaluation::AgentGoalEvaluationRecord`].
///
/// An evaluation record outlives the transition that produced it — it crosses
/// the goal-evaluation exchange, and the terminal decision derived from it is
/// read back long after the run that held it ended — so it carries its own
/// version rather than the run state's, and fails closed on one this binary
/// cannot read.
pub const CURRENT_AGENT_GOAL_EVALUATION_SCHEMA_VERSION: StateSchemaVersion =
    StateSchemaVersion::new(1);

/// Current schema version of the persisted
/// [`crate::wake_timers::AgentWakeTimerStoreState`].
///
/// The wake-timer store is the shared scanner's durable index of parked
/// occurrences. It is scanned by whichever pod hosts a scanner, so it
/// versions independently of any entity's state and fails closed on a record
/// this binary cannot read.
pub const CURRENT_AGENT_WAKE_TIMER_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);

/// Result type for schema compatibility checks.
pub type AgentSchemaResult<T> = Result<T, AgentSchemaError>;

/// Durable agent record kinds that carry an independent schema version.
///
/// Each kind versions separately: a settings-revision change must not force a
/// rewrite of every stored definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentRecordKind {
    /// Durable state of the sharded agent entity.
    EntityState,
    /// Versioned agent definition revision.
    DefinitionRevision,
    /// Versioned agent settings revision.
    SettingsRevision,
    /// Versioned per-run agent setup revision.
    SetupRevision,
    /// Durable state of the sharded typed-task entity.
    TaskState,
    /// Versioned typed-task definition.
    TaskDefinition,
    /// One append-only typed-task history entry.
    TaskHistoryEntry,
    /// Durable state of the sharded run entity.
    RunState,
    /// The versioned durable loop state one run carries.
    LoopState,
    /// One durable effect a run committed and is waiting on.
    RunEffect,
    /// The Rakka-owned versioned record of one model turn.
    ModelTurn,
    /// The escrow ledger one scope owns, carried inside its own state.
    EscrowLedger,
    /// One immutable autonomy admission decision.
    AdmissionDecision,
    /// Durable inter-entity exchange journal carried inside a participant's
    /// own state.
    ExchangeJournal,
    /// Inter-entity exchange envelope, which is both persisted by the initiator
    /// and sent across a node boundary.
    ExchangeEnvelope,
    /// Reply to an inter-entity exchange.
    ExchangeReply,
    /// One durable HITL checkpoint a run is waiting on.
    Checkpoint,
    /// One ordered short-term session-memory entry.
    SessionMemoryEntry,
    /// One immutable memory context snapshot a model effect was prepared
    /// against.
    MemoryContextSnapshot,
    /// One structured loop-decision event, retained by a bounded sink.
    DecisionEvent,
    /// One agent-private long-term memory, scoped `(TenantId, AgentId)`.
    PrivateMemory,
    /// One accepted revision of a continuous goal's wake policy.
    WakePolicyRevision,
    /// The shared scanner's durable index of parked wake occurrences.
    WakeTimerState,
    /// One accepted revision of a goal's spec.
    GoalSpec,
    /// One completed goal evaluation.
    GoalEvaluation,
    /// Durable state of the sharded team entity, whose shared task board it
    /// holds.
    TeamState,
    /// One append-only team history entry.
    TeamHistoryEntry,
    /// Durable state of the sharded moderated-conversation entity, whose
    /// ordered turn protocol it holds.
    ConversationState,
    /// One append-only conversation history entry.
    ConversationHistoryEntry,
}

impl AgentRecordKind {
    /// Every record kind this binary versions.
    pub const ALL: [Self; 29] = [
        Self::EntityState,
        Self::DefinitionRevision,
        Self::SettingsRevision,
        Self::SetupRevision,
        Self::TaskState,
        Self::TaskDefinition,
        Self::TaskHistoryEntry,
        Self::RunState,
        Self::LoopState,
        Self::RunEffect,
        Self::ModelTurn,
        Self::EscrowLedger,
        Self::AdmissionDecision,
        Self::ExchangeJournal,
        Self::ExchangeEnvelope,
        Self::ExchangeReply,
        Self::Checkpoint,
        Self::SessionMemoryEntry,
        Self::MemoryContextSnapshot,
        Self::DecisionEvent,
        Self::PrivateMemory,
        Self::WakePolicyRevision,
        Self::WakeTimerState,
        Self::GoalSpec,
        Self::GoalEvaluation,
        Self::TeamState,
        Self::TeamHistoryEntry,
        Self::ConversationState,
        Self::ConversationHistoryEntry,
    ];

    /// Stable kebab-case label for errors, logs, and metrics.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::EntityState => "agent-entity-state",
            Self::DefinitionRevision => "agent-definition-revision",
            Self::SettingsRevision => "agent-settings-revision",
            Self::SetupRevision => "agent-setup-revision",
            Self::TaskState => "agent-task-state",
            Self::TaskDefinition => "agent-task-definition",
            Self::TaskHistoryEntry => "agent-task-history-entry",
            Self::RunState => "agent-run-state",
            Self::LoopState => "agent-loop-state",
            Self::RunEffect => "agent-run-effect",
            Self::ModelTurn => "agent-model-turn",
            Self::EscrowLedger => "agent-escrow-ledger",
            Self::AdmissionDecision => "agent-admission-decision",
            Self::ExchangeJournal => "agent-exchange-journal",
            Self::ExchangeEnvelope => "agent-exchange-envelope",
            Self::ExchangeReply => "agent-exchange-reply",
            Self::Checkpoint => "agent-checkpoint",
            Self::SessionMemoryEntry => "agent-session-memory-entry",
            Self::MemoryContextSnapshot => "agent-memory-context-snapshot",
            Self::DecisionEvent => "agent-decision-event",
            Self::PrivateMemory => "agent-private-memory",
            Self::WakePolicyRevision => "agent-wake-policy-revision",
            Self::WakeTimerState => "agent-wake-timer-state",
            Self::GoalSpec => "agent-goal-spec",
            Self::GoalEvaluation => "agent-goal-evaluation",
            Self::TeamState => "agent-team-state",
            Self::TeamHistoryEntry => "agent-team-history-entry",
            Self::ConversationState => "agent-conversation-state",
            Self::ConversationHistoryEntry => "agent-conversation-history-entry",
        }
    }

    /// Version of this record kind that the running binary writes.
    #[must_use]
    pub const fn current_schema_version(self) -> StateSchemaVersion {
        match self {
            Self::EntityState => CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION,
            Self::DefinitionRevision => CURRENT_AGENT_DEFINITION_SCHEMA_VERSION,
            Self::SettingsRevision => CURRENT_AGENT_SETTINGS_SCHEMA_VERSION,
            Self::SetupRevision => CURRENT_AGENT_SETUP_SCHEMA_VERSION,
            Self::TaskState => CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION,
            Self::TaskDefinition => CURRENT_AGENT_TASK_DEFINITION_SCHEMA_VERSION,
            Self::TaskHistoryEntry => CURRENT_AGENT_TASK_HISTORY_SCHEMA_VERSION,
            Self::RunState => CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION,
            Self::LoopState => CURRENT_AGENT_LOOP_STATE_SCHEMA_VERSION,
            Self::RunEffect => CURRENT_AGENT_RUN_EFFECT_SCHEMA_VERSION,
            Self::ModelTurn => CURRENT_AGENT_MODEL_TURN_SCHEMA_VERSION,
            Self::EscrowLedger => CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
            Self::AdmissionDecision => CURRENT_AGENT_ADMISSION_DECISION_SCHEMA_VERSION,
            Self::ExchangeJournal => CURRENT_AGENT_EXCHANGE_JOURNAL_SCHEMA_VERSION,
            Self::ExchangeEnvelope => CURRENT_AGENT_EXCHANGE_ENVELOPE_SCHEMA_VERSION,
            Self::ExchangeReply => CURRENT_AGENT_EXCHANGE_REPLY_SCHEMA_VERSION,
            Self::Checkpoint => CURRENT_AGENT_CHECKPOINT_SCHEMA_VERSION,
            Self::SessionMemoryEntry => CURRENT_AGENT_SESSION_MEMORY_SCHEMA_VERSION,
            Self::MemoryContextSnapshot => CURRENT_AGENT_MEMORY_CONTEXT_SNAPSHOT_SCHEMA_VERSION,
            Self::DecisionEvent => CURRENT_AGENT_DECISION_EVENT_SCHEMA_VERSION,
            Self::PrivateMemory => CURRENT_AGENT_PRIVATE_MEMORY_SCHEMA_VERSION,
            Self::WakePolicyRevision => CURRENT_AGENT_WAKE_POLICY_SCHEMA_VERSION,
            Self::WakeTimerState => CURRENT_AGENT_WAKE_TIMER_SCHEMA_VERSION,
            Self::GoalSpec => CURRENT_AGENT_GOAL_SPEC_SCHEMA_VERSION,
            Self::GoalEvaluation => CURRENT_AGENT_GOAL_EVALUATION_SCHEMA_VERSION,
            Self::TeamState => CURRENT_AGENT_TEAM_STATE_SCHEMA_VERSION,
            Self::TeamHistoryEntry => CURRENT_AGENT_TEAM_HISTORY_SCHEMA_VERSION,
            Self::ConversationState => CURRENT_AGENT_CONVERSATION_STATE_SCHEMA_VERSION,
            Self::ConversationHistoryEntry => CURRENT_AGENT_CONVERSATION_HISTORY_SCHEMA_VERSION,
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::EntityState => 0,
            Self::DefinitionRevision => 1,
            Self::SettingsRevision => 2,
            Self::SetupRevision => 3,
            Self::TaskState => 4,
            Self::TaskDefinition => 5,
            Self::TaskHistoryEntry => 6,
            Self::RunState => 7,
            Self::LoopState => 8,
            Self::RunEffect => 9,
            Self::ModelTurn => 10,
            Self::EscrowLedger => 11,
            Self::AdmissionDecision => 12,
            Self::ExchangeJournal => 13,
            Self::ExchangeEnvelope => 14,
            Self::ExchangeReply => 15,
            Self::Checkpoint => 16,
            Self::SessionMemoryEntry => 17,
            Self::MemoryContextSnapshot => 18,
            Self::DecisionEvent => 19,
            Self::PrivateMemory => 20,
            Self::WakePolicyRevision => 21,
            Self::WakeTimerState => 22,
            Self::GoalSpec => 23,
            Self::GoalEvaluation => 24,
            Self::TeamState => 25,
            Self::TeamHistoryEntry => 26,
            Self::ConversationState => 27,
            Self::ConversationHistoryEntry => 28,
        }
    }
}

impl Display for AgentRecordKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// A durable record that declares its own schema version.
pub trait VersionedAgentRecord {
    /// Record kind this type persists as.
    const RECORD_KIND: AgentRecordKind;

    /// Schema version carried by this record instance.
    fn schema_version(&self) -> StateSchemaVersion;
}

/// Accepted schema-version window for one record kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSchemaCompatibility {
    current: StateSchemaVersion,
    minimum_supported: StateSchemaVersion,
}

impl AgentSchemaCompatibility {
    /// Creates a compatibility window.
    ///
    /// A minimum above the current version is not a legal window, so it is
    /// clamped to the current version: the constructor cannot produce a policy
    /// that rejects the version this binary writes.
    #[must_use]
    pub const fn new(current: StateSchemaVersion, minimum_supported: StateSchemaVersion) -> Self {
        let minimum_supported = if minimum_supported.get() > current.get() {
            current
        } else {
            minimum_supported
        };
        Self {
            current,
            minimum_supported,
        }
    }

    /// Creates the default N/N+1 window: this version and the one before it.
    #[must_use]
    pub const fn n_plus_one(current: StateSchemaVersion) -> Self {
        Self::new(current, previous_schema_version(current))
    }

    /// Version this binary writes.
    #[must_use]
    pub const fn current(self) -> StateSchemaVersion {
        self.current
    }

    /// Oldest version this binary reads.
    #[must_use]
    pub const fn minimum_supported(self) -> StateSchemaVersion {
        self.minimum_supported
    }

    /// Accepts a persisted version, or fails closed.
    pub const fn check(
        self,
        record: AgentRecordKind,
        version: StateSchemaVersion,
    ) -> AgentSchemaResult<()> {
        if version.get() > self.current.get() {
            return Err(AgentSchemaError::VersionAhead {
                record,
                version,
                current: self.current,
            });
        }
        if version.get() < self.minimum_supported.get() {
            return Err(AgentSchemaError::VersionTooOld {
                record,
                version,
                minimum_supported: self.minimum_supported,
            });
        }
        Ok(())
    }
}

/// Schema-compatibility policy for every durable record this crate writes.
///
/// The policy carries one window per [`AgentRecordKind`], so a milestone that
/// introduces a record kind widens this type without disturbing the windows
/// already in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSchemaPolicy {
    windows: [AgentSchemaCompatibility; AgentRecordKind::ALL.len()],
}

impl AgentSchemaPolicy {
    /// Creates the default N/N+1 policy: for every record kind, the version this
    /// binary writes and the version immediately before it, with two
    /// exceptions.
    ///
    /// The run state ([`AgentRecordKind::RunState`]) and the escrow ledger
    /// ([`AgentRecordKind::EscrowLedger`]) read every version from 1 to the one
    /// this binary writes. Under N/N+1 the run state's version 3 would stop
    /// reading version 1, which records still carry: runs created before the
    /// run state's version 2 that never ended, and ended ones the opt-in
    /// [`crate::memory_retention::AgentRunTerminalStampBackfill`] has not
    /// repaired yet. Reading them stays safe, because version 3 changes nothing
    /// about how a version-1 record decodes. And it is needed, because the
    /// backfill checks this same policy, and must keep reading the records it
    /// exists to repair. The escrow ledger is the same: its version 3 would
    /// stop reading version 1, which most tasks still hold, and its versions 2
    /// and 3 change nothing about how a version-1 ledger decodes. The task
    /// state is the same: its version 3 (issue #305) must not stop reading the
    /// version-1 and version-2 records most tasks hold. Every other kind keeps
    /// N/N+1.
    #[must_use]
    pub const fn n_plus_one() -> Self {
        let mut windows = [AgentSchemaCompatibility::n_plus_one(StateSchemaVersion::new(1));
            AgentRecordKind::ALL.len()];
        let mut index = 0;
        while index < AgentRecordKind::ALL.len() {
            let record = AgentRecordKind::ALL[index];
            windows[index] = AgentSchemaCompatibility::n_plus_one(record.current_schema_version());
            index += 1;
        }
        Self { windows }
            .with_compatibility(
                AgentRecordKind::RunState,
                AgentSchemaCompatibility::new(
                    CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION,
                    StateSchemaVersion::new(1),
                ),
            )
            .with_compatibility(
                AgentRecordKind::EscrowLedger,
                AgentSchemaCompatibility::new(
                    CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
                    StateSchemaVersion::new(1),
                ),
            )
            .with_compatibility(
                AgentRecordKind::TaskState,
                AgentSchemaCompatibility::new(
                    CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION,
                    StateSchemaVersion::new(1),
                ),
            )
    }

    /// Replaces the accepted window for one record kind.
    #[must_use]
    pub const fn with_compatibility(
        mut self,
        record: AgentRecordKind,
        compatibility: AgentSchemaCompatibility,
    ) -> Self {
        self.windows[record.index()] = compatibility;
        self
    }

    /// Accepted window for one record kind.
    #[must_use]
    pub const fn compatibility(&self, record: AgentRecordKind) -> AgentSchemaCompatibility {
        self.windows[record.index()]
    }

    /// Accepts a persisted version for one record kind, or fails closed.
    pub const fn check(
        &self,
        record: AgentRecordKind,
        version: StateSchemaVersion,
    ) -> AgentSchemaResult<()> {
        self.compatibility(record).check(record, version)
    }

    /// Accepts a loaded record, or fails closed.
    pub fn check_record<R>(&self, record: &R) -> AgentSchemaResult<()>
    where
        R: VersionedAgentRecord,
    {
        self.check(R::RECORD_KIND, record.schema_version())
    }
}

impl Default for AgentSchemaPolicy {
    fn default() -> Self {
        Self::n_plus_one()
    }
}

/// Schema version immediately before `version`, saturating at the first version.
#[must_use]
pub const fn previous_schema_version(version: StateSchemaVersion) -> StateSchemaVersion {
    if version.get() <= 1 {
        StateSchemaVersion::new(1)
    } else {
        StateSchemaVersion::new(version.get() - 1)
    }
}

/// Fail-closed schema rejection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentSchemaError {
    /// The record was written by a newer binary than this one.
    VersionAhead {
        /// Record kind that failed the check.
        record: AgentRecordKind,
        /// Version carried by the record.
        version: StateSchemaVersion,
        /// Newest version this binary understands.
        current: StateSchemaVersion,
    },
    /// The record predates the oldest version this binary reads.
    VersionTooOld {
        /// Record kind that failed the check.
        record: AgentRecordKind,
        /// Version carried by the record.
        version: StateSchemaVersion,
        /// Oldest version this binary understands.
        minimum_supported: StateSchemaVersion,
    },
}

impl AgentSchemaError {
    /// Stable machine-readable error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::VersionAhead { .. } => "schema-version-ahead",
            Self::VersionTooOld { .. } => "schema-version-too-old",
        }
    }

    /// Record kind that failed the check.
    #[must_use]
    pub const fn record(&self) -> AgentRecordKind {
        match self {
            Self::VersionAhead { record, .. } | Self::VersionTooOld { record, .. } => *record,
        }
    }
}

impl Display for AgentSchemaError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::VersionAhead {
                record,
                version,
                current,
            } => write!(
                f,
                "{record} schema version {} was written by a newer binary; this binary understands up to {}",
                version.get(),
                current.get()
            ),
            Self::VersionTooOld {
                record,
                version,
                minimum_supported,
            } => write!(
                f,
                "{record} schema version {} is older than the minimum supported version {}",
                version.get(),
                minimum_supported.get()
            ),
        }
    }
}

impl Error for AgentSchemaError {}
