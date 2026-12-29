#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! Durable agent domain, loop runtime, and provider-neutral model adapter.
//!
//! This crate is the Rakka agent surface: the goal, typed-task, run,
//! evaluation, handoff, delegation, team, moderation, and workflow-tool
//! domain, the typed client, the durable loop runtime, the model adapter trait,
//! the continuous wake controller, the escrow budget ledger, autonomy
//! admission, guardrails, gates, tool binding and dispatch grants, execution
//! policy references, bounded operational queries, memory traits and
//! retrieval, structured telemetry, the schema policy, and deterministic test
//! support. Each module documents the specification section it implements
//! and the slice that filled it; the surface as a whole, and where each claim
//! is proven, is described in `docs/rakka-agents.md`.
//!
//! # Boundaries
//!
//! `rakka-agent-workflow` remains the durable execution substrate: inbox,
//! outbox, dispatcher, effect bridge, timers, and triggers. This crate adds the
//! agent domain on top of it and does not weaken the reliability boundaries
//! below it. Core actor, remote, and sharded delivery are at-most-once; every
//! stronger agent guarantee is built from durable state, durable inbox
//! acceptance, durable outbox effects, stable operation identifiers, and
//! recovery.
//!
//! Two rules cut across every module and hold from the first commit:
//!
//! - Resolved credentials and secret material are never persisted in durable
//!   state, effects, memory, runtime events, telemetry, or snapshots.
//!   Credentials are resolved at dispatch time and never outlive the attempt.
//! - Every persisted record carries a schema version, and an unsupported
//!   version fails closed rather than being interpreted optimistically.
//!
//! Sibling crates own the rest of the agent surface: `rakka-agent-postgres` the
//! PostgreSQL memory and retrieval adapters, `rakka-agent-knowledge-graph` the
//! communal graph, and the `rakka-a2a` `agents` feature the external protocol
//! boundary. This crate does not depend on any of them.
//!
//! # Features
//!
//! - `rig` (default): the Rig-backed implementation of [`model`]'s adapter
//!   trait, owning the pinned Rig version. The crate builds and passes its
//!   tests with `--no-default-features`, the deterministic [`testkit`] adapter
//!   never requires this feature, and Rig types never appear in the non-`rig`
//!   public API or in persisted state.
//! - `otel`: the pinned OpenTelemetry GenAI semantic-convention mapping over
//!   the existing agent-workflow OTLP bridge. It does not own application
//!   exporter credentials and does not install a global SDK.
//!
//! Both features are propagated by the `rakka` facade as `rakka-agent?/rig` and
//! `rakka-agent?/otel`.

pub mod admission;
pub mod agent;
pub mod budget;
pub mod checkpoints;
pub mod choreography;
pub mod client;
pub mod communal;
pub mod conversation;
pub mod coordination;
pub mod decision_ledger;
pub mod definition;
pub mod delegation;
pub mod dispatch;
pub mod effect;
pub mod evaluation;
pub mod events;
pub mod failure;
pub mod fan_in;
pub mod goal;
pub mod guardrails;
pub mod identity;
pub mod loop_runtime;
pub mod memory;
pub mod memory_conformance;
pub mod memory_retention;
pub mod model;
pub mod model_profile;
pub mod observability;
#[cfg(feature = "otel")]
pub mod otel;
pub mod query;
pub mod retrieval;
#[cfg(feature = "rig")]
pub mod rig;
pub mod run;
pub mod schema;
pub mod task;
pub mod team;
pub mod testkit;
pub mod tool_names;
pub mod tool_router;
pub mod tools;
pub mod wake;
pub mod wake_scanner;
pub mod wake_timers;
pub mod work_gate;
pub mod workflow_tool;

pub use admission::{
    AgentAdmissionError, AgentAdmissionEvaluator, AgentAdmissionRefusal, AgentAdmissionRequirement,
    AgentAdmissionResult, AutonomyAdmissionDecision, AGENT_ADMISSION_CONSTRAINT_CAPACITY,
    AGENT_ADMISSION_DETAIL_MAX_LENGTH,
};
pub use agent::{
    agent_entity_id, agent_entity_persistence_id, agent_entity_ref, agent_entity_type_key,
    init_agent_entity_remote_sharding, init_agent_entity_sharding, load_agent_entity_state,
    passivate_agent_entity, registered_agent_entity_ref, AgentAdmissionRetraction, AgentEntity,
    AgentEntityCommand, AgentEntityError, AgentEntityMessage, AgentEntityOutcome, AgentEntityRef,
    AgentEntityRegistration, AgentEntityReply, AgentEntityResult, AgentEntityShardingSettings,
    AgentEntitySnapshot, AgentEntityState, AgentEntityStore, AgentEntityTypeKey,
    AgentLifecycleStatus, AgentOperationLog, AGENT_ENTITY_OPERATION_LOG_CAPACITY,
    AGENT_TERMINATED_CODE, DEFAULT_AGENT_ENTITY_TYPE,
};
pub use budget::{
    AgentBudgetAllocation, AgentBudgetConsumption, AgentBudgetDimension, AgentBudgetExhaustion,
    AgentBudgetGrant, AgentBudgetLimits, AgentChildEscrow, AgentEscrowChildId, AgentEscrowError,
    AgentEscrowLedger, AgentEscrowResult, AgentRunBudget, AgentRunCapBinder,
    AGENT_ESCROW_CHILD_CAPACITY, AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN,
};
pub use checkpoints::{
    AgentApprovalDecision, AgentCheckpoint, AgentCheckpointDecision, AgentCheckpointDecisionOption,
    AgentCheckpointEffectBinding, AgentCheckpointError, AgentCheckpointGrant,
    AgentCheckpointGrantError, AgentCheckpointKind, AgentCheckpointOutcome,
    AgentCheckpointResolutionReport, AgentCheckpointResult, AgentCheckpointSla,
    AgentCheckpointStatus, AgentCheckpointTimerOutcome, AgentCompensationRef,
    AgentReconciliationDecision, AgentRecordedDecision, AGENT_CHECKPOINT_APPLIED_KEY_CAPACITY,
    AGENT_CHECKPOINT_DETAIL_MAX_LENGTH, AGENT_CHECKPOINT_MAX_AUDIT_EVENTS,
    AGENT_CHECKPOINT_MAX_CAPABILITIES, AGENT_CHECKPOINT_MAX_CONTEXT_ARTIFACTS,
    AGENT_CHECKPOINT_MAX_ROLES, AGENT_CHECKPOINT_ROLE_MAX_LENGTH,
    AGENT_CHECKPOINT_SUMMARY_MAX_LENGTH,
};
pub use choreography::{
    drive_pending_exchanges, register_agent_exchange_codecs, AgentChoreographyError,
    AgentChoreographyResult, AgentEntityAddress, AgentEntityClass, AgentExchangeDeliveryError,
    AgentExchangeDeliveryFuture, AgentExchangeDeliveryResult, AgentExchangeDriveReport,
    AgentExchangeEnvelope, AgentExchangeHost, AgentExchangeInitiation, AgentExchangeJournal,
    AgentExchangeKind, AgentExchangeMessage, AgentExchangeParticipant, AgentExchangePayload,
    AgentExchangeReply, AgentExchangeResult, AgentExchangeRouter, AgentExchangeSettlement,
    AgentExchangeState, AgentExchangeStatus, AgentExchangeTransport, AgentExchangeUnsettleable,
    PendingExchange, ShardedExchangeRoute, AGENT_EXCHANGE_CODEC_ID,
    AGENT_EXCHANGE_ENVELOPE_TYPE_ID, AGENT_EXCHANGE_LOG_CAPACITY, AGENT_EXCHANGE_PAYLOAD_MAX_BYTES,
    AGENT_EXCHANGE_PENDING_CAPACITY, AGENT_EXCHANGE_REMOTE_SCHEMA_VERSION,
    AGENT_EXCHANGE_REPLY_TYPE_ID,
};
pub use client::{
    AgentClientAgentStatus, AgentClientError, AgentClientFuture, AgentClientManagementCommand,
    AgentClientManagementResponse, AgentClientPollPolicy, AgentClientResult, AgentClientTaskEvent,
    AgentClientTaskRequest, AgentClientTaskResultRequest, AgentClientTaskState,
    AgentClientTaskView, AgentClientTransport, RakkaAgentClient,
};
pub use communal::{
    derive_communal_query, AgentCommunalClaimAuthority, AgentCommunalClaimRetriever,
    AgentCommunalClaimTrust, AgentCommunalReadGrant, AgentCommunalReadGrantSource,
    AgentCommunalRetrieval, AgentEntityCommunalReadGrants, CommunalClaimObject,
    CommunalClaimProvenance, CommunalClaimRecord, CommunalClaimStatement, CommunalRetrievalOutcome,
    CommunalRetrievalPolicy, CommunalRetrievalQuery, CommunalRetrievalReport, RankedCommunalClaim,
    AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES, AGENT_COMMUNAL_CLAIM_MAX_EVIDENCE,
    AGENT_COMMUNAL_CLAIM_MAX_READ_CAPABILITIES, AGENT_COMMUNAL_CLAIM_OBJECT_INLINE_MAX_BYTES,
    AGENT_COMMUNAL_RETRIEVAL_MAX_SPACES, AGENT_SNAPSHOT_COMMUNAL_CLAIM_MAX_BYTES,
    AGENT_SNAPSHOT_COMMUNAL_CLAIM_MAX_ENTRIES,
};
pub use decision_ledger::{AgentDecisionLedger, AGENT_DECISION_LEDGER_CAPACITY};
pub use dispatch::{
    accept_model_response_unchanged, accept_tool_response_unchanged, workflow_run_id,
    AgentA2aHandoffFinding, AgentA2aHandoffSendExecutor, AgentA2aSendExecutor, AgentA2aSendFinding,
    AgentClaimAppendExecutor, AgentClaimAppendFinding, AgentCompensationExecutor,
    AgentDispatchAuthority, AgentDispatchDecision, AgentDispatchError, AgentDispatchFuture,
    AgentDispatchPass, AgentDispatchProbe, AgentDispatchResult, AgentDispatchToolExecutor,
    AgentDispatchWindow, AgentEffectCredentialResolver, AgentEffectReconciler,
    AgentEntityAuthority, AgentGoalEvaluationExecutor, AgentGoalEvaluationFinding,
    AgentMemoryPromotionExecutor, AgentMemoryPromotionFinding, AgentModelResponseDecision,
    AgentReconciliationFinding, AgentRunEffectDispatcher, AgentRunResultDelivery,
    AgentRunSetupResolver, AgentToolResponseDecision, AgentUnknownOutcomeReport,
    AgentWorkflowCancelExecutor, AgentWorkflowCancelFinding, AgentWorkflowStartExecutor,
    AgentWorkflowStartFinding, SessionMemoryPromotionExecutor, WorkflowAgentRunEffectSink,
    AGENT_DISPATCH_FAILURE_CODE_MAX_LENGTH, AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH,
};
pub use effect::{
    compensation_call_id, effect_id_for, effect_result_operation_id, external_idempotency_key_for,
    AgentClaimAppendProvenance, AgentClaimAppendRequest, AgentClaimObjectRequest, AgentEffectError,
    AgentEffectFuture, AgentEffectGeneration, AgentEffectPolicies, AgentEffectResolution,
    AgentEffectResult, AgentEffectSafety, AgentEffectSpec, AgentExternalIdempotencyKey,
    AgentMemoryConsolidationTarget, AgentMemoryPromotionRequest, AgentReconciliationProtocolRef,
    AgentRunEffect, AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEffectRequest,
    AgentRunEffectSink, AgentRunEffectStatus, AgentToolResult, AgentUnknownOutcomeEvidence,
    InMemoryAgentRunEffectSink, AGENT_CLAIM_APPEND_DEFAULT_MAX_ATTEMPTS,
    AGENT_CLAIM_APPEND_MAX_EVIDENCE, AGENT_CLAIM_APPEND_OBJECT_MAX_BYTES,
    AGENT_EXTERNAL_IDEMPOTENCY_KEY_MAX_LENGTH, AGENT_MEMORY_PROMOTION_DEFAULT_MAX_ATTEMPTS,
    AGENT_MEMORY_PROMOTION_MAX_ENTRIES, AGENT_POST_TERMINAL_MEMORY_WINDOW_DEFAULT_MS,
    AGENT_RUN_MAX_PENDING_EFFECTS, AGENT_TOOL_RESULT_MAX_BYTES, ATTR_AGENT_EFFECT_ARGUMENT_DIGEST,
    ATTR_AGENT_EFFECT_EXECUTION_POLICY, ATTR_AGENT_EFFECT_GENERATION, ATTR_AGENT_EFFECT_ID,
    ATTR_AGENT_EFFECT_RECONCILIATION_PROTOCOL, ATTR_AGENT_EFFECT_SAFETY_CLASS,
    ATTR_AGENT_EFFECT_SETTINGS_REVISION, ATTR_AGENT_TELEMETRY_LINK_KIND,
    LINK_KIND_SUPERSEDED_GENERATION,
};
pub use evaluation::{
    goal_evaluation_record_id, AgentGoalEvaluationError, AgentGoalEvaluationMethod,
    AgentGoalEvaluationMethodKind, AgentGoalEvaluationOutcome, AgentGoalEvaluationRecord,
    AgentGoalEvaluationRequest, AgentGoalEvaluationResult, AgentGoalEvidenceRef,
    AgentGoalStagnationAction, AgentGoalStagnationPolicy, AgentStagnationTrigger,
    AGENT_GOAL_EVALUATION_DEFAULT_MAX_ATTEMPTS, AGENT_GOAL_EVALUATION_HUMAN_DECISION_CLASS,
    AGENT_GOAL_EVALUATION_MAX_EVIDENCE, AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES,
    AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES,
};
pub use events::{
    replay_conversation_coordination_events, replay_run_coordination_events,
    replay_task_coordination_events, replay_team_coordination_events, AgentCoordinationCoordinate,
    AgentCoordinationCursor, AgentCoordinationEvent, AgentCoordinationEventKind,
    AgentCoordinationPage, AgentCoordinationReplay, AgentCoordinationReplayError,
    AgentCoordinationReplayResult, AgentCoordinationSources, AGENT_COORDINATION_CURSOR_SEPARATOR,
    AGENT_COORDINATION_DEFAULT_PAGE_SIZE, AGENT_COORDINATION_MAX_PAGE_SIZE,
};
pub use failure::{AgentFailureReason, AGENT_FAILURE_REASON_CODE_MAX_LENGTH};
pub use guardrails::builtin::{
    DenySubstrings, MaxTextLength, ReportOnly, RequireResultTool, AGENT_BUILTIN_DENY_MAX_ENTRIES,
    AGENT_BUILTIN_DENY_MAX_ENTRY_BYTES, AGENT_GUARDRAIL_REASON_DENIED_SUBSTRING,
    AGENT_GUARDRAIL_REASON_TEXT_TOO_LONG, AGENT_GUARDRAIL_REASON_UNDECLARED_TOOL_CALL,
};
pub use guardrails::{
    AgentGuardrail, AgentGuardrailBoundary, AgentGuardrailChain, AgentGuardrailContext,
    AgentGuardrailDecision, AgentGuardrailDisposition, AgentGuardrailError, AgentGuardrailOutcome,
    AgentGuardrailReport, AgentGuardrailResult, AgentGuardrailStage, AgentGuardrailSubject,
    AgentGuardrailTransform, AGENT_GUARDRAIL_CONTENT_MAX_BYTES, AGENT_GUARDRAIL_MAX_STAGES,
    AGENT_GUARDRAIL_REASON_MAX_LENGTH, AGENT_GUARDRAIL_REASON_TRANSFORM_OVERSIZED,
};
pub use loop_runtime::{
    AgentGoalEvaluationCell, AgentLoopPhase, AgentLoopState, AgentMemoryPromotionRecord,
    AgentPendingTopUp, AgentRunEffectFailure, AgentRunProposal,
    AGENT_RUN_DECISION_OUTBOX_MAX_BYTES, AGENT_RUN_MAX_MEMORY_PROMOTIONS,
    AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
pub use memory::{
    assemble_session_context, check_memory_schema, check_private_memory_schema,
    AgentContextSnapshotId, AgentContextSnapshotRef, AgentPrivateMemory, AgentPrivateMemoryId,
    AgentPrivateMemoryKind, AgentPrivateMemorySource, AgentPrivateMemoryStore,
    AgentPromotedMemoryRef, AgentRunMemory, ContextSnapshotStore, InMemoryAgentPrivateMemoryStore,
    InMemoryContextSnapshotStore, InMemorySessionMemoryStore, MemoryClassification,
    MemoryContextSnapshot, MemoryEmbeddingRef, MemoryEntryId, MemoryEntryRole, MemoryError,
    MemoryFuture, MemoryOperationId, MemoryRetention, MemorySequence, MemoryTombstone,
    MemoryTombstoneReason, MemoryTrust, PrivateMemoryCursor, PrivateMemoryDeleteRequest,
    PrivateMemoryExpectation, PrivateMemoryPage, PrivateMemoryScope, PrivateMemoryTombstoneRequest,
    SessionMemoryCursor, SessionMemoryEntry, SessionMemoryPage, SessionMemoryStore,
    SessionPurgeOutcome, SessionRetentionPolicy, SessionWindowPolicy, SnapshotBudget,
    SnapshotCommunalClaim, SnapshotCommunalRetrieval, SnapshotIngressRecord, SnapshotPrivateMemory,
    SnapshotRetrieval, SnapshotSessionEntry, AGENT_MEMORY_EMBEDDING_MODEL_MAX_LENGTH,
    AGENT_PRIVATE_MEMORY_INLINE_MAX_BYTES, AGENT_PRIVATE_MEMORY_PAGE_MAX_ENTRIES,
    AGENT_SESSION_MEMORY_ENTRY_MAX_BYTES, AGENT_SESSION_WINDOW_MAX_ENTRIES,
    AGENT_SNAPSHOT_PRIVATE_MEMORY_MAX_BYTES, AGENT_SNAPSHOT_PRIVATE_MEMORY_MAX_ENTRIES,
};
pub use memory_retention::{
    backfill_run_terminal_stamp, discharge_run_memory_retention, AgentMemoryRetentionReport,
    AgentMemoryRetentionSweep, AgentRunRetentionOutcome, AgentRunTerminalStampBackfill,
    AgentRunTerminalStampOutcome, AgentRunTerminalStampReport,
};
pub use model::{
    AgentModelAdapter, AgentModelError, AgentModelFuture, AgentModelRequest,
    AgentModelResponseMetadata, AgentModelResult, AgentModelRetryPolicy, AgentModelTurn,
    AgentModelUsage, AgentToolCallId, AgentToolCallRequest, AGENT_MODEL_MAX_TOOL_CALLS,
    AGENT_MODEL_RESPONSE_FIELD_MAX_BYTES, AGENT_MODEL_TEXT_MAX_LENGTH, AGENT_MODEL_TURN_MAX_BYTES,
    AGENT_TOOL_ARGUMENTS_MAX_BYTES,
};
pub use model_profile::{
    AgentModelCapabilities, AgentModelProfile, AgentModelProfileCatalog, AgentModelProfileError,
    AgentModelProviderKind, AgentModelRouter, StaticAgentModelProfileCatalog,
    AGENT_MODEL_PROFILE_ATTRIBUTE_MAX_BYTES, AGENT_MODEL_PROFILE_FORBIDDEN_ATTRIBUTE_KEYS,
    AGENT_MODEL_PROFILE_MODEL_MAX_BYTES,
};
pub use observability::{
    agent_domain_instrument_views, agent_domain_metric_instrument, agent_durable_span_identity,
    agent_linked_telemetry_context, agent_span_link, record_agent_domain_counter,
    record_agent_domain_duration, record_agent_domain_gauge, record_agent_domain_histogram,
    record_unsettleable_exchanges, sanitize_agent_telemetry_context,
    validate_agent_domain_metric_attributes, AgentDecisionCheckpoint, AgentDecisionDraft,
    AgentDecisionEvent, AgentDecisionEventPage, AgentDecisionEventSink,
    AgentDecisionEventVocabulary, AgentDecisionKind, AgentDecisionOutcome, AgentDecisionSource,
    AgentDecisionWriteStatus, AgentDomainMetricInstrument, AgentObservabilityError,
    AgentObservabilityFuture, AgentObservabilityResult, AgentSegmentIdentity,
    AgentSegmentOperation, AgentSegmentOutcome, AgentSegmentSink, AgentSegmentSinkHealth,
    AgentSegmentTimer, AgentTelemetrySegment, InMemoryAgentDecisionEventSink,
    InMemoryAgentSegmentSink, AGENT_COUNT_BUCKETS, AGENT_DECISION_EVENT_RETENTION,
    AGENT_DECISION_REASON_MAX_LENGTH, AGENT_DOMAIN_METRIC_INSTRUMENTS, AGENT_LATENCY_BUCKETS_MS,
    AGENT_METRIC_FIELDS, AGENT_SEGMENT_ERROR_CODE_MAX_LENGTH, AGENT_SEGMENT_ERROR_TYPES,
    AGENT_TELEMETRY_CONTEXT_MAX_BYTES, AGENT_TELEMETRY_LINK_KINDS, AGENT_TELEMETRY_MAX_SPAN_LINKS,
    AGENT_TELEMETRY_SIGNALS, AGENT_WAIT_KIND_CHILDREN, AGENT_WAIT_KIND_WAKE,
    AGENT_WAIT_RESOLUTION_ADMITTED, AGENT_WAIT_RESOLUTION_ENDED,
    DEFAULT_AGENT_SEGMENT_SINK_CAPACITY, LINK_KIND_AMBIGUOUS_ATTEMPT, LINK_KIND_PARKED_CHECKPOINT,
    LINK_KIND_PARKED_WAIT, LINK_KIND_RECONCILIATION_DECISION, LINK_KIND_RESUME_REQUEST,
    METRIC_AGENT_COMMUNAL_INGRESS_OUTCOMES, METRIC_AGENT_COMMUNAL_RETRIEVALS,
    METRIC_AGENT_DECISIONS, METRIC_AGENT_DECISION_DROPS, METRIC_AGENT_DELEGATION_RESULTS,
    METRIC_AGENT_DEPENDENCY_OUTCOMES, METRIC_AGENT_DISPATCH_WRITE_RETRIES,
    METRIC_AGENT_EFFECT_OUTCOMES, METRIC_AGENT_EFFECT_OUTSTANDING_DURATION, METRIC_AGENT_EPOCHS,
    METRIC_AGENT_EXCHANGE_UNSETTLEABLE, METRIC_AGENT_FAN_IN_RESOLUTIONS,
    METRIC_AGENT_GOAL_LIFECYCLE, METRIC_AGENT_GOAL_STAGNATION, METRIC_AGENT_GOAL_STATUS,
    METRIC_AGENT_HANDOFF_RESULTS, METRIC_AGENT_HUMAN_RESULTS, METRIC_AGENT_MEMORY_INGRESS_OUTCOMES,
    METRIC_AGENT_MEMORY_RETRIEVALS, METRIC_AGENT_MODEL_TOKENS, METRIC_AGENT_MODERATION_TURNS,
    METRIC_AGENT_RECOVERY_DURATION, METRIC_AGENT_RECOVERY_EVENTS, METRIC_AGENT_RUN_TRANSITIONS,
    METRIC_AGENT_TEAM_OPERATIONS, METRIC_AGENT_TELEMETRY_EXPORT_DROPS,
    METRIC_AGENT_TELEMETRY_EXPORT_QUEUE, METRIC_AGENT_TELEMETRY_EXPORT_UNMAPPABLE,
    METRIC_AGENT_TELEMETRY_FLUSH_FAILURES, METRIC_AGENT_TURN_DURATION,
    METRIC_AGENT_WAKE_DISPOSITIONS, METRIC_AGENT_WORKFLOW_RESULTS, METRIC_AGENT_WORK_GATE_FAULTS,
    SEGMENT_ATTR_CHECKPOINT_KIND, SEGMENT_ATTR_EFFECT_ATTEMPT, SEGMENT_ATTR_EFFECT_STATUS,
    SEGMENT_ATTR_FAN_IN_POLICY, SEGMENT_ATTR_FAN_IN_RESOLUTION, SEGMENT_ATTR_LOOP_TRANSITIONS,
    SEGMENT_ATTR_SETTINGS_REVISION, SEGMENT_ATTR_WAIT_KIND, SEGMENT_ATTR_WAIT_RESOLUTION,
    SEGMENT_ATTR_WAKE_DISPOSITION, SEGMENT_ATTR_WAKE_TRIGGER,
};
#[cfg(feature = "otel")]
pub use otel::{
    agent_instrumentation_scope, allowlist_agent_log, decision_span_event, genai_operation,
    is_agent_log_attribute, is_agent_span_attribute, segment_span, usage_attributes,
    validate_agent_span_attributes, AgentGenAiIdentity, AgentGenAiOperation,
    AgentGenAiSpanExporter, AGENT_DECISION_SPAN_EVENT, AGENT_GENAI_CONVENTION_REVISION,
    AGENT_GENAI_SCHEMA_URL, AGENT_LOG_ATTRIBUTE_KEYS, AGENT_OTEL_SCOPE_NAME,
    AGENT_OTEL_SCOPE_VERSION, AGENT_SPAN_ATTRIBUTE_KEYS, AGENT_SPAN_ATTRIBUTE_VALUE_MAX_BYTES,
    ATTR_ERROR_TYPE, ATTR_GEN_AI_AGENT_ID, ATTR_GEN_AI_AGENT_NAME, ATTR_GEN_AI_AGENT_VERSION,
    ATTR_GEN_AI_CONVERSATION_ID, ATTR_GEN_AI_OPERATION_NAME, ATTR_GEN_AI_PROVIDER_NAME,
    ATTR_GEN_AI_REQUEST_MODEL, ATTR_GEN_AI_RESPONSE_FINISH_REASONS, ATTR_GEN_AI_RESPONSE_MODEL,
    ATTR_GEN_AI_TOOL_NAME, ATTR_GEN_AI_TOOL_TYPE, ATTR_GEN_AI_USAGE_INPUT_TOKENS,
    ATTR_GEN_AI_USAGE_OUTPUT_TOKENS, ATTR_RAKKA_AGENT_CHECKPOINT_KIND,
    ATTR_RAKKA_AGENT_DELEGATION_ID, ATTR_RAKKA_AGENT_EFFECT_ATTEMPT,
    ATTR_RAKKA_AGENT_EFFECT_STATUS, ATTR_RAKKA_AGENT_GOAL_ID, ATTR_RAKKA_AGENT_LOOP_TRANSITIONS,
    ATTR_RAKKA_AGENT_MODEL_CACHED_INPUT_TOKENS, ATTR_RAKKA_AGENT_MODEL_REASONING_TOKENS,
    ATTR_RAKKA_AGENT_SETTINGS_REVISION, ATTR_RAKKA_AGENT_TASK_ID, ATTR_RAKKA_AGENT_WAIT_RESOLUTION,
    ATTR_RAKKA_AGENT_WAKE_DISPOSITION, ATTR_RAKKA_AGENT_WAKE_TRIGGER, ATTR_RAKKA_ERROR_CODE,
    DEFAULT_AGENT_SPAN_BUFFER_CAPACITY,
};
pub use query::{
    agent_conversation_struggle_signals, agent_goal_view_omission_code, agent_operational_snapshot,
    agent_run_struggle_signals, agent_task_operational_snapshot, agent_task_struggle_signals,
    agent_team_struggle_signals, assemble_agent_goal_view, assemble_agent_goal_view_bounded,
    assemble_agent_session_view, authorized_agent_goal_view, authorized_agent_goal_view_bounded,
    next_pending_wake_for_task, AgentCancellationProgress, AgentCheckpointBoundEffectView,
    AgentCheckpointView, AgentGoalAssignmentView, AgentGoalBudgetView, AgentGoalClaimAppendView,
    AgentGoalClaimFuture, AgentGoalClaimRef, AgentGoalClaimSource, AgentGoalClaimSourceError,
    AgentGoalContractView, AgentGoalDelegationEdgeView, AgentGoalEvaluationView,
    AgentGoalFanInView, AgentGoalHandoffView, AgentGoalRunNode, AgentGoalTaskHandoffView,
    AgentGoalTaskNode, AgentGoalView, AgentGoalViewError, AgentGoalViewOmission,
    AgentGoalViewResult, AgentGoalWorkflowInvocationView, AgentOperationalSnapshot,
    AgentPendingEffectView, AgentRunCollaborationView, AgentSessionSegmentSource,
    AgentSessionTraceSegment, AgentSessionView, AgentStrugglePolicy, AgentStruggleSignal,
    AgentStruggleSignalKind, AgentTaskOperationalSnapshot, AGENT_GOAL_VIEW_MAX_CLAIMS,
    AGENT_GOAL_VIEW_MAX_TASKS,
};
pub use retrieval::{
    assemble_context, derive_retrieval_query, embed_memory_vector, memory_embedding_text,
    tokenize_search_text, AgentMemoryEmbedder, AgentMemoryRetrieval, AgentPrivateMemoryRetriever,
    AssembledContext, InMemoryPrivateMemoryRetriever, MemoryRetrievalOutcome,
    MemoryRetrievalPolicy, MemoryRetrievalQuery, RetrievalReport, RetrievedPrivateMemory,
    AGENT_MEMORY_INDEX_WATERMARK_MAX_LENGTH, AGENT_MEMORY_RETRIEVAL_MAX_RESOLUTIONS,
    AGENT_MEMORY_RETRIEVAL_QUERY_MAX_BYTES, AGENT_MEMORY_RETRIEVAL_QUERY_SOURCE_ENTRIES,
    AGENT_MEMORY_RETRIEVAL_RESOLUTION_FACTOR, AGENT_MEMORY_RETRIEVAL_SCAN_MAX_ENTRIES,
};
pub use run::{
    agent_run_entity_id, agent_run_entity_persistence_id, agent_run_entity_ref,
    agent_run_entity_type_key, claim_append_operation_id, evaluation_operation_id,
    init_agent_run_entity_remote_sharding, init_agent_run_entity_sharding, ledger_operation_id,
    load_agent_run_state, passivate_agent_run_entity, promotion_operation_id,
    proposal_operation_id, registered_agent_run_entity_ref, system_run_clock, AgentRun,
    AgentRunClock, AgentRunEntity, AgentRunEntityCommand, AgentRunEntityMessage, AgentRunEntityRef,
    AgentRunEntityRegistration, AgentRunEntityReply, AgentRunEntityShardingSettings,
    AgentRunEntityStore, AgentRunEntityTypeKey, AgentRunError, AgentRunOperationLog,
    AgentRunOutcome, AgentRunParticipant, AgentRunProgress, AgentRunResult,
    AgentRunSettlementStatus, AgentRunSnapshot, AgentRunState, AgentRunStatus,
    AgentRunTerminalReason, AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES,
    AGENT_RUN_DETAIL_MAX_LENGTH, AGENT_RUN_MATERIALIZED_MAX_BYTES,
    AGENT_RUN_MAX_LOOP_STEPS_PER_PASS, AGENT_RUN_MAX_SETTLE_ROUNDS,
    AGENT_RUN_OPERATION_LOG_CAPACITY, AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
    DEFAULT_AGENT_RUN_ENTITY_TYPE,
};

pub use goal::{
    AgentContinuousGoalSpec, AgentEpochSpec, AgentGoalCriteria, AgentGoalCriteriaSource,
    AgentGoalDecision, AgentGoalDelegationBudget, AgentGoalError, AgentGoalEvaluationRef,
    AgentGoalExhaustionAction, AgentGoalExhaustionPolicy, AgentGoalMode, AgentGoalObjective,
    AgentGoalOutcome, AgentGoalResult, AgentGoalSpec, AgentGoalSpecDraft, AgentGoalSpecRevision,
    AgentGoalState, AgentGoalStatus, AgentGoalStatusView, AgentGoalTerminalDecision,
    AgentGoalTerminalReason, AgentGoalWaitReason, AGENT_GOAL_EVIDENCE_CLASS_MAX_LENGTH,
    AGENT_GOAL_MAX_ALLOWED_REFS, AGENT_GOAL_REASON_MAX_LENGTH, AGENT_GOAL_SPEC_MAX_BYTES,
    AGENT_GOAL_SUMMARY_MAX_LENGTH,
};
pub use wake::{
    epoch_admission_operation_id, epoch_result_operation_id, epoch_task_id_for_wake,
    wake_admission_operation_id, wake_id_for_occurrence, AgentActiveWake, AgentBudgetWindow,
    AgentCalendarUnit, AgentEpochOutcomeClass, AgentEpochRef, AgentGoalLifecycleState,
    AgentGoalLifecycleStatus, AgentGoalWindowCeiling, AgentMissedOccurrencePolicy,
    AgentWakeBackoffPolicy, AgentWakeBinding, AgentWakeCallbackId, AgentWakeControllerState,
    AgentWakeCounters, AgentWakeDisposition, AgentWakeError, AgentWakeEventId,
    AgentWakeLifecyclePolicy, AgentWakeOccurrence, AgentWakeOutcome, AgentWakeOverlapPolicy,
    AgentWakePolicy, AgentWakePolicyRevision, AgentWakeRelease, AgentWakeRenewalPolicy,
    AgentWakeResult, AgentWakeRetirementPolicy, AgentWakeRewake, AgentWakeRewakeCause,
    AgentWakeRewakes, AgentWakeStatusView, AgentWakeSuspensionPolicy, AgentWakeTriggerKind,
    AgentWakeWindowLedger, ScheduleRevision, AGENT_WAKE_ACTIVE_CAPACITY, AGENT_WAKE_ID_PREFIX,
    AGENT_WAKE_PENDING_CAPACITY, AGENT_WAKE_REASON_MAX_LENGTH, AGENT_WAKE_RECENT_CAPACITY,
};
pub use wake_scanner::{
    wake_admission_command, AgentWakeDelivery, AgentWakeDeliveryFuture, AgentWakeScan,
    AgentWakeScanError, AgentWakeScanOutcome, AgentWakeScanResult, AgentWakeScanner,
    AgentWakeScannerSettings, ShardedWakeDelivery, METRIC_AGENT_WAKES,
};
pub use wake_timers::{
    agent_wake_timer_store_persistence_id, AgentWakeRewakeParkFuture, AgentWakeRewakeParker,
    AgentWakeTimerEntry, AgentWakeTimerError, AgentWakeTimerResult, AgentWakeTimerScheduled,
    AgentWakeTimerStatus, AgentWakeTimerStore, AgentWakeTimerStoreState, SharedWakeTimerParker,
    AGENT_WAKE_TIMER_PERSISTENCE_PREFIX, DEFAULT_AGENT_WAKE_TIMER_STORE_ID,
};

pub use conversation::{
    agent_conversation_entity_id, agent_conversation_entity_persistence_id,
    agent_conversation_entity_ref, agent_conversation_entity_type_key,
    init_agent_conversation_entity_remote_sharding, init_agent_conversation_entity_sharding,
    passivate_agent_conversation_entity, registered_agent_conversation_entity_ref,
    system_conversation_clock, AgentConversation, AgentConversationBudgets, AgentConversationClock,
    AgentConversationCompletionRule, AgentConversationCreation, AgentConversationDirection,
    AgentConversationEntity, AgentConversationEntityCommand, AgentConversationEntityMessage,
    AgentConversationEntityRef, AgentConversationEntityRegistration, AgentConversationEntityReply,
    AgentConversationEntityShardingSettings, AgentConversationEntityStore,
    AgentConversationEntityTypeKey, AgentConversationError, AgentConversationHistoryCursor,
    AgentConversationHistoryEntry, AgentConversationHistoryFuture, AgentConversationHistoryKind,
    AgentConversationHistoryPage, AgentConversationHistorySequence, AgentConversationHistoryStore,
    AgentConversationMessage, AgentConversationMode, AgentConversationOperationLog,
    AgentConversationOutcome, AgentConversationParticipant, AgentConversationProgress,
    AgentConversationResult, AgentConversationSnapshot, AgentConversationSpeaker,
    AgentConversationState, AgentConversationStatus, AgentConversationTerminalReason,
    AgentConversationTurnRecord, AgentConversationTurnSubmit,
    InMemoryAgentConversationHistoryStore, AGENT_CONVERSATION_DETAIL_MAX_LENGTH,
    AGENT_CONVERSATION_DIGEST_PREFIX_LENGTH, AGENT_CONVERSATION_FIXED_OVERHEAD_BYTES,
    AGENT_CONVERSATION_HISTORY_DEFAULT_PAGE_SIZE, AGENT_CONVERSATION_HISTORY_ENTRY_RESERVE_BYTES,
    AGENT_CONVERSATION_HISTORY_MAX_PAGE_SIZE, AGENT_CONVERSATION_MATERIALIZED_MAX_BYTES,
    AGENT_CONVERSATION_MAX_HISTORY_PER_TRANSITION, AGENT_CONVERSATION_MESSAGE_RECORD_RESERVE_BYTES,
    AGENT_CONVERSATION_OPERATION_LOG_CAPACITY,
    AGENT_CONVERSATION_OPERATION_LOG_ENTRY_RESERVE_BYTES,
    AGENT_CONVERSATION_PENDING_HISTORY_CAPACITY, AGENT_CONVERSATION_REASON_MAX_BYTES,
    AGENT_CONVERSATION_STATE_GROWTH_RESERVE_BYTES, AGENT_CONVERSATION_TRANSCRIPT_REF_MAX_BYTES,
    AGENT_CONVERSATION_TURN_RECORD_RESERVE_BYTES, DEFAULT_AGENT_CONVERSATION_ENTITY_TYPE,
};
pub use coordination::{
    conversation_create_content_operation_id, conversation_create_operation_id,
    conversation_end_operation_id, conversation_end_reason_digest,
    conversation_expiry_operation_id, conversation_terminal_notice_operation_id,
    conversation_turn_content_digest, conversation_turn_operation_id, handoff_id_for,
    handoff_result_operation_id, team_claim_id_for, team_claim_operation_id,
    team_claim_release_operation_id, team_claim_result_operation_id,
    team_terminal_notice_operation_id, AgentA2aHandoffReceipt, AgentConversationTerminalNotice,
    AgentCoordinationCapability, AgentCoordinationError, AgentCoordinationResult,
    AgentDelegationPolicy, AgentHandoffCell, AgentHandoffPolicy, AgentHandoffRecord,
    AgentHandoffStatus, AgentHandoffToolCall, AgentModerationPolicy, AgentTeamClaimAction,
    AgentTeamClaimCommand, AgentTeamClaimOutcome, AgentTeamClaimResultNotice, AgentTeamPolicy,
    AgentTeamTerminalNotice, AGENT_CONVERSATION_DEFAULT_MAX_TURN_TOKENS,
    AGENT_CONVERSATION_MAX_MESSAGES, AGENT_CONVERSATION_MAX_PARTICIPANTS,
    AGENT_CONVERSATION_MAX_ROUNDS, AGENT_CONVERSATION_MAX_TURNS_PER_ROUND,
    AGENT_CONVERSATION_MESSAGE_MAX_BYTES, AGENT_CONVERSATION_TERMINAL_NOTICE_PAYLOAD_TYPE,
    AGENT_HANDOFF_CONTEXT_REF_MAX_BYTES, AGENT_HANDOFF_ID_PREFIX, AGENT_HANDOFF_MAX_CONTEXT_REFS,
    AGENT_HANDOFF_REASON_MAX_BYTES, AGENT_HANDOFF_RECORD_MAX_BYTES, AGENT_TEAM_CLAIM_ID_PREFIX,
    AGENT_TEAM_CLAIM_PAYLOAD_TYPE, AGENT_TEAM_CLAIM_RESULT_PAYLOAD_TYPE,
    AGENT_TEAM_MAX_BOARD_ENTRIES, AGENT_TEAM_MAX_MEMBERS, AGENT_TEAM_MAX_MESSAGES,
    AGENT_TEAM_MESSAGE_MAX_BYTES, AGENT_TEAM_TERMINAL_NOTICE_PAYLOAD_TYPE,
};
pub use definition::{
    effective_settings_for_turn, AgentAuthorityEnvelope, AgentBudgetCeilings, AgentCapabilityId,
    AgentCoordinationCapabilityKind, AgentCredentialBindingRef, AgentDefinition,
    AgentDefinitionError, AgentDefinitionId, AgentDefinitionResult, AgentDefinitionRevision,
    AgentEffectSafetyClass, AgentEnvelopeDimension, AgentEnvelopeViolation,
    AgentExecutionPolicyRef, AgentGuardrailStageId, AgentModelProfileId, AgentOperationClass,
    AgentPolicyRef, AgentPolicyRefs, AgentRevisionNumber, AgentRevisionProvenance,
    AgentSamplingSettings, AgentSettings, AgentSettingsChange, AgentSetupRevision,
    AgentTaskDefinitionId, AgentToolDeclaration, AgentToolId, AgentWorkflowToolId,
    SettingsRevision, SettingsTimingClass, AGENT_DESCRIPTION_MAX_LENGTH,
    AGENT_SETTINGS_MAX_CHANGES,
};
pub use delegation::{
    delegation_cancel_operation_id, delegation_id_for, delegation_result_operation_id,
    AgentA2aSendReceipt, AgentDelegationCancelOutcome, AgentDelegationCatalog, AgentDelegationCell,
    AgentDelegationChildResult, AgentDelegationError, AgentDelegationRecord,
    AgentDelegationResolutionError, AgentDelegationResult, AgentDelegationStatus,
    AgentDelegationTarget, AgentDelegationToolCall, AgentRunDelegationConfig,
    AgentRunDelegationEnvelope, AgentTaskDelegationProvenance, StaticAgentDelegationCatalog,
    AGENT_A2A_SEND_DEFAULT_MAX_ATTEMPTS, AGENT_A2A_SEND_STATUS_MAX_BYTES,
    AGENT_DELEGATION_ENDPOINT_MAX_BYTES, AGENT_DELEGATION_ID_PREFIX, AGENT_DELEGATION_MAX_LINEAGE,
    AGENT_DELEGATION_PROVENANCE_MAX_BYTES, AGENT_DELEGATION_RECORD_MAX_BYTES,
    AGENT_RUN_MAX_DELEGATIONS,
};
pub use fan_in::{
    evaluate_fan_in, AgentFanInCell, AgentFanInMemberId, AgentFanInPolicy, AgentFanInResolution,
    AgentFanInToolCall, AGENT_RUN_MAX_FAN_IN_MEMBERS,
};
pub use identity::{
    validate_identity_segment, validate_tenant, AgentCommunalClaimId, AgentConversationId,
    AgentConversationScope, AgentDelegationId, AgentEnvironmentRef, AgentGoalId, AgentHandoffId,
    AgentId, AgentIdentityError, AgentIdentityResult, AgentMemoryNamespace, AgentOperationId,
    AgentOperationKind, AgentRunBinding, AgentRunId, AgentRunScope, AgentScope, AgentTaskId,
    AgentTaskScope, AgentTeamClaimId, AgentTeamId, AgentTeamScope, AgentWakeId,
    AgentWorkflowInvocationId, KnowledgeSpaceId, TenantId,
    AGENT_CONVERSATION_ENTITY_PERSISTENCE_PREFIX, AGENT_ENTITY_PERSISTENCE_PREFIX,
    AGENT_IDENTITY_MAX_LENGTH, AGENT_MEMORY_NAMESPACE_PREFIX, AGENT_PERSISTENCE_SEPARATOR,
    AGENT_RUN_ENTITY_PERSISTENCE_PREFIX, AGENT_SCOPE_SEPARATOR,
    AGENT_TASK_ENTITY_PERSISTENCE_PREFIX, AGENT_TEAM_ENTITY_PERSISTENCE_PREFIX,
};
pub use schema::{
    previous_schema_version, AgentRecordKind, AgentSchemaCompatibility, AgentSchemaError,
    AgentSchemaPolicy, AgentSchemaResult, VersionedAgentRecord,
    AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION,
    AGENT_MEMORY_CONTEXT_SNAPSHOT_WITHOUT_COMMUNAL_SCHEMA_VERSION,
    CURRENT_AGENT_CHECKPOINT_SCHEMA_VERSION, CURRENT_AGENT_DECISION_EVENT_SCHEMA_VERSION,
    CURRENT_AGENT_DEFINITION_SCHEMA_VERSION, CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION,
    CURRENT_AGENT_EXCHANGE_ENVELOPE_SCHEMA_VERSION, CURRENT_AGENT_EXCHANGE_JOURNAL_SCHEMA_VERSION,
    CURRENT_AGENT_EXCHANGE_REPLY_SCHEMA_VERSION, CURRENT_AGENT_GOAL_EVALUATION_SCHEMA_VERSION,
    CURRENT_AGENT_GOAL_SPEC_SCHEMA_VERSION, CURRENT_AGENT_LOOP_STATE_SCHEMA_VERSION,
    CURRENT_AGENT_MODEL_TURN_SCHEMA_VERSION, CURRENT_AGENT_RUN_EFFECT_SCHEMA_VERSION,
    CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION, CURRENT_AGENT_SETTINGS_SCHEMA_VERSION,
    CURRENT_AGENT_SETUP_SCHEMA_VERSION, CURRENT_AGENT_TASK_DEFINITION_SCHEMA_VERSION,
    CURRENT_AGENT_TASK_HISTORY_SCHEMA_VERSION, CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION,
    CURRENT_AGENT_WAKE_POLICY_SCHEMA_VERSION, CURRENT_AGENT_WAKE_TIMER_SCHEMA_VERSION,
    INITIAL_AGENT_ENTITY_STATE_SCHEMA_VERSION, INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
    INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION, INITIAL_AGENT_TASK_STATE_SCHEMA_VERSION,
};
pub use task::{
    agent_task_entity_id, agent_task_entity_persistence_id, agent_task_entity_ref,
    agent_task_entity_type_key, assignment_operation_id, dependency_outcome_operation_id,
    dependency_registration_operation_id, human_result_operation_id,
    init_agent_task_entity_remote_sharding, init_agent_task_entity_sharding, load_agent_task_state,
    passivate_agent_task_entity, registered_agent_task_entity_ref, run_cancel_operation_id,
    run_id_for_assignment, run_outcome_operation_id, system_task_clock, AgentAcceptedResult,
    AgentAssignmentGeneration, AgentAssignmentReadiness, AgentAssignmentRefusal,
    AgentAssignmentRefusalReason, AgentAssignmentStatus, AgentBudgetLedgerOutcome,
    AgentBudgetReturn, AgentBudgetSettlement, AgentBudgetTopUpRequest, AgentContentDigest,
    AgentDelegationCancelReceipt, AgentDelegationCancelRequest, AgentDelegationReport,
    AgentDependencyFailurePolicy, AgentDependencyOutcomeNotice, AgentDependencyOutcomeReceipt,
    AgentDependencyRegistration, AgentDependencyRegistrationReceipt, AgentDigestAlgorithm,
    AgentEpochResult, AgentHandoffResolutionNotice, AgentHandoffResultNotice,
    AgentHumanResultSubmission, AgentRunAcceptance, AgentRunAssignment, AgentRunCancelReceipt,
    AgentRunCancelRequest, AgentRunEndReport, AgentSchemaId, AgentSchemaRef, AgentTask,
    AgentTaskCancellation, AgentTaskClock, AgentTaskContent, AgentTaskConversation,
    AgentTaskCreation, AgentTaskDecision, AgentTaskDefinition, AgentTaskDependency,
    AgentTaskDependencyDeclaration, AgentTaskDependencyOutcome, AgentTaskDependentRecord,
    AgentTaskEntity, AgentTaskEntityCommand, AgentTaskEntityMessage, AgentTaskEntityRef,
    AgentTaskEntityRegistration, AgentTaskEntityReply, AgentTaskEntityShardingSettings,
    AgentTaskEntityStore, AgentTaskEntityTypeKey, AgentTaskError, AgentTaskHandoff,
    AgentTaskHandoffRequest, AgentTaskHandoffStatus, AgentTaskHistoryCursor, AgentTaskHistoryEntry,
    AgentTaskHistoryFuture, AgentTaskHistoryKind, AgentTaskHistoryPage, AgentTaskHistorySequence,
    AgentTaskHistoryStore, AgentTaskLimits, AgentTaskOperationLog, AgentTaskOutcome,
    AgentTaskOwnership, AgentTaskParticipant, AgentTaskProgress, AgentTaskRejection,
    AgentTaskRejectionCause, AgentTaskResult, AgentTaskResultCheck, AgentTaskResultProposal,
    AgentTaskResultRule, AgentTaskRuleId, AgentTaskSnapshot, AgentTaskState, AgentTaskStatus,
    AgentTaskSubmissionDecision, AgentTaskSubmissionDisposition, AgentTaskTeamClaim,
    AgentTaskTeamClaimStatus, AgentTaskTerminalReason, AgentTeamClaimApplyOutcome,
    InMemoryAgentTaskHistoryStore, TypedTask, AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE,
    AGENT_BUDGET_RETURN_PAYLOAD_TYPE, AGENT_BUDGET_SETTLEMENT_PAYLOAD_TYPE,
    AGENT_BUDGET_TOP_UP_PAYLOAD_TYPE, AGENT_CONVERSATION_TERMINAL_RECEIPT_PAYLOAD_TYPE,
    AGENT_DELEGATION_CANCEL_PAYLOAD_TYPE, AGENT_DELEGATION_CANCEL_RECEIPT_PAYLOAD_TYPE,
    AGENT_DELEGATION_RESULT_OUTCOME_PAYLOAD_TYPE, AGENT_DELEGATION_RESULT_PAYLOAD_TYPE,
    AGENT_DEPENDENCY_OUTCOME_PAYLOAD_TYPE, AGENT_DEPENDENCY_OUTCOME_RECEIPT_PAYLOAD_TYPE,
    AGENT_DEPENDENCY_REGISTRATION_PAYLOAD_TYPE, AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE,
    AGENT_EPOCH_RESULT_OUTCOME_PAYLOAD_TYPE, AGENT_EPOCH_RESULT_PAYLOAD_TYPE,
    AGENT_GOAL_EVALUATION_OUTCOME_PAYLOAD_TYPE, AGENT_GOAL_EVALUATION_PAYLOAD_TYPE,
    AGENT_HANDOFF_RESULT_PAYLOAD_TYPE, AGENT_HANDOFF_RESULT_RECEIPT_PAYLOAD_TYPE,
    AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE, AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE,
    AGENT_RUN_CANCELLED_REASON, AGENT_RUN_CANCEL_PAYLOAD_TYPE,
    AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE, AGENT_RUN_END_UNREPORTED_CODE,
    AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH, AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE,
    AGENT_TASK_CREATION_PAYLOAD_TYPE, AGENT_TASK_DECISION_PAYLOAD_TYPE,
    AGENT_TASK_DEFAULT_MAX_UNCLAIMED_MILLIS, AGENT_TASK_DESCRIPTION_MAX_LENGTH,
    AGENT_TASK_DETAIL_MAX_LENGTH, AGENT_TASK_HISTORY_DEFAULT_PAGE_SIZE,
    AGENT_TASK_HISTORY_MAX_PAGE_SIZE, AGENT_TASK_INLINE_CONTENT_MAX_BYTES,
    AGENT_TASK_MATERIALIZED_MAX_BYTES, AGENT_TASK_MAX_DEPENDENCIES,
    AGENT_TASK_MAX_DEPENDENCY_DEPTH, AGENT_TASK_MAX_DEPENDENTS, AGENT_TASK_MAX_EVIDENCE_ARTIFACTS,
    AGENT_TASK_MAX_HISTORY_PER_TRANSITION, AGENT_TASK_MAX_RESULT_RULES,
    AGENT_TASK_OPERATION_LOG_CAPACITY, AGENT_TASK_PENDING_HISTORY_CAPACITY,
    AGENT_TASK_REJECTED_SUBMISSION_ECHO_CAPACITY, AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE,
    AGENT_TASK_RULE_ONE_OF_MAX_VALUES, AGENT_TASK_RULE_POINTER_MAX_LENGTH,
    AGENT_TASK_RULE_VALUE_MAX_LENGTH, AGENT_TASK_STATE_GROWTH_RESERVE_BYTES,
    AGENT_TEAM_CLAIM_OUTCOME_PAYLOAD_TYPE, DEFAULT_AGENT_TASK_ENTITY_TYPE,
};
pub use team::{
    agent_team_entity_id, agent_team_entity_persistence_id, agent_team_entity_ref,
    agent_team_entity_type_key, init_agent_team_entity_remote_sharding,
    init_agent_team_entity_sharding, passivate_agent_team_entity, registered_agent_team_entity_ref,
    system_team_clock, AgentTeam, AgentTeamBoardClaim, AgentTeamBoardEntry,
    AgentTeamBoardEntryStatus, AgentTeamClock, AgentTeamCreation, AgentTeamEntity,
    AgentTeamEntityCommand, AgentTeamEntityMessage, AgentTeamEntityRef,
    AgentTeamEntityRegistration, AgentTeamEntityReply, AgentTeamEntityShardingSettings,
    AgentTeamEntityStore, AgentTeamEntityTypeKey, AgentTeamError, AgentTeamHistoryCursor,
    AgentTeamHistoryEntry, AgentTeamHistoryFuture, AgentTeamHistoryKind, AgentTeamHistoryPage,
    AgentTeamHistorySequence, AgentTeamHistoryStore, AgentTeamMember, AgentTeamMessage,
    AgentTeamOperationLog, AgentTeamOutcome, AgentTeamParticipant, AgentTeamProgress,
    AgentTeamResult, AgentTeamSnapshot, AgentTeamState, AgentTeamStatus,
    InMemoryAgentTeamHistoryStore, AGENT_TEAM_DETAIL_MAX_LENGTH,
    AGENT_TEAM_HISTORY_DEFAULT_PAGE_SIZE, AGENT_TEAM_HISTORY_MAX_PAGE_SIZE,
    AGENT_TEAM_MATERIALIZED_MAX_BYTES, AGENT_TEAM_MAX_HISTORY_PER_TRANSITION,
    AGENT_TEAM_MEMBER_SCOPES_MAX_BYTES, AGENT_TEAM_OPERATION_ID_MAX_BYTES,
    AGENT_TEAM_OPERATION_LOG_CAPACITY, AGENT_TEAM_PENDING_HISTORY_CAPACITY,
    AGENT_TEAM_STATE_GROWTH_RESERVE_BYTES, DEFAULT_AGENT_TEAM_ENTITY_TYPE,
};
pub use tool_names::{
    is_provider_safe_tool_name, provider_tool_name, AgentProviderToolNames, AgentToolNameCollision,
    AGENT_PROVIDER_TOOL_NAME_MAX_BYTES, AGENT_PROVIDER_TOOL_NAME_SUFFIX_HEX,
};
pub use tool_router::{AgentToolExecutorRouter, AgentToolSlot};
pub use tools::{
    refuse_guardrail_disposition, AgentAuthorityContext, AgentAuthorityRefusal, AgentDispatchGrant,
    AgentEnvironmentConcurrencyProtocol, AgentExecutionPolicyRouter, AgentGrantDescriptor,
    AgentGrantedDispatch, AgentModelResponseReview, AgentToolAuthority, AgentToolBinding,
    AgentToolDescriptor, AgentToolError, AgentToolKind, AgentToolRegistry, AgentToolResponseReview,
    AgentToolResultBehavior, AGENT_A2A_ATTESTED_GUARDRAIL_BOUNDARIES,
    AGENT_AUTHORITY_EVALUATED_GUARDRAIL_BOUNDARIES, AGENT_DISPATCH_GRANT_DEFAULT_TTL_MS,
    AGENT_EVALUATED_GUARDRAIL_BOUNDARIES, AGENT_LIFECYCLE_REFUSAL_REASON,
    AGENT_MEMORY_ATTESTED_GUARDRAIL_BOUNDARIES, AGENT_TOOL_DESCRIPTION_MAX_LENGTH,
    AGENT_TOOL_PARAMETERS_MAX_BYTES, AGENT_TOOL_REGISTRY_MAX_TOOLS,
};
pub use work_gate::{
    validate_work_hold_code, AgentWorkAdmission, AgentWorkGate, AgentWorkGateError,
    AgentWorkGateFuture, AgentWorkOrigin, AgentWorkRequest, AGENT_WORK_HELD_CODE,
    AGENT_WORK_HOLD_CODE_MAX_BYTES,
};
pub use workflow_tool::{
    child_workflow_run_id, workflow_cancel_command, workflow_cancel_command_id,
    workflow_invocation_id_for, workflow_result_operation_id, workflow_start_command,
    workflow_start_command_id, AgentRunWorkflowConfig, AgentWorkflowCancelDisposition,
    AgentWorkflowChildResult, AgentWorkflowInvocationCell, AgentWorkflowInvocationRecord,
    AgentWorkflowInvocationStatus, AgentWorkflowStartReceipt, AgentWorkflowTerminalStatus,
    AgentWorkflowToolDescriptor, AgentWorkflowToolError, AgentWorkflowToolResult,
    AGENT_RUN_MAX_WORKFLOW_INVOCATIONS, AGENT_RUN_MAX_WORKFLOW_TOOLS,
    AGENT_WORKFLOW_CANCEL_DEFAULT_MAX_ATTEMPTS, AGENT_WORKFLOW_INVOCATION_CONFLICT_CODE,
    AGENT_WORKFLOW_INVOCATION_ID_PREFIX, AGENT_WORKFLOW_INVOCATION_RECORD_MAX_BYTES,
    AGENT_WORKFLOW_START_DEFAULT_MAX_ATTEMPTS, AGENT_WORKFLOW_TOOL_DESCRIPTOR_MAX_BYTES,
};
