//! The durable effect dispatch pipeline over the `rakka-agent-workflow`
//! outbox and dispatcher fleet.
//!
//! This module is the dispatch half of the effect model
//! ([specification 11.4](../../../docs/plans/rakka-agent/spec.md),
//! [11.5](../../../docs/plans/rakka-agent/spec.md)): the run's transitions
//! commit effect intents into the run's own durable state
//! ([`crate::effect`]), and this pipeline carries each generation's dispatch
//! ticket through the substrate that already knows how to lease, fence, retry,
//! and cancel durable work — the per-run agent-workflow outbox and the
//! dispatcher fleet of `rakka-agent-workflow`'s `dispatcher.rs`.
//!
//! # The dispatch invariants, and where each one lives
//!
//! - **Durable `Started` with a lease and fence before invocation.** A worker
//!   first claims the fleet entry (a durable lease with a monotonic fencing
//!   token), then marks the outbox row `Dispatching` — both committed before
//!   any external call. A worker that dies afterwards leaves exactly that
//!   durable evidence, which is what recovery reads.
//! - **Dispatch-time credential resolution only.** The ticket names a logical
//!   [`crate::definition::AgentCredentialBindingRef`]; the pipeline resolves it
//!   through an [`AgentEffectCredentialResolver`] inside the bounded attempt,
//!   hands the [`rakka_agent_workflow::AgentEphemeralCredential`] to the
//!   executor, and drops it with the attempt. Nothing resolved is ever
//!   persisted, and the resolver is consulted only between `Started` and the
//!   invocation.
//! - **Stale-result rejection.** Every result command carries the effect id,
//!   generation, attempt, and the claim's fencing token; the run's own fence
//!   refuses what does not match ([`crate::run`]). The pipeline additionally
//!   refuses stale *tickets*: a claimed ticket whose run-side intent has moved
//!   on — resolved, superseded by a newer generation, or gone — settles as
//!   cancelled without invoking anything.
//! - **A dispatch grant before every attempt.** The required
//!   [`AgentDispatchAuthority`] is consulted before durable `Started`, per
//!   attempt, against the agent's *current* durable authority state: tool
//!   binding, definition/setup envelope, immediate-safety revocations,
//!   credential class, execution-policy routing, checkpoint requirements, and
//!   the guardrail chain ([specification 11.8](../../../docs/plans/rakka-agent/spec.md),
//!   [16](../../../docs/plans/rakka-agent/spec.md)). A refused attempt
//!   invokes nothing. A *definitive* refusal fails the effect with the
//!   refusal's stable code — unless a prior attempt of the generation may
//!   already have executed, in which case the generation parks
//!   `Indeterminate`, because "nothing was invoked" would be a lie. A
//!   *transient* refusal — a suspension — spends nothing: the outbox row is
//!   untouched and only the fleet entry is rescheduled, so the intent's
//!   attempt budget keeps meaning "external invocation attempts" and a
//!   resumed agent's next attempt rechecks and proceeds, whatever the budget.
//!
//! # Crash and timeout recovery per safety class
//!
//! The outbox row's status is the ambiguity marker. A row still `Scheduled`
//! proves the lost worker never reached the invocation — `Dispatching` is
//! committed first — so redispatch is safe for every class (scenario 5). A
//! row found `Dispatching` under an expired lease means the invocation *may*
//! have happened, and the class decides
//! ([specification 11.5](../../../docs/plans/rakka-agent/spec.md)):
//!
//! | Class | Recovery |
//! | --- | --- |
//! | `ReadOnly` | retry under the intent's bounded attempt policy |
//! | `Idempotent` | retry, reusing the generation's external idempotency key |
//! | `Reconcileable` | query the protocol; retry only when proven absent |
//! | `NonIdempotent` | one durable `Indeterminate`; never auto-retry |
//!
//! A retry-scheduled row proves only that no attempt is in flight *now* — a
//! prior attempt may still have reached the target. A `ReadOnly` or
//! `Idempotent` retry is safe by class; a `Reconcileable` retry re-queries
//! the protocol first and invokes only when proven absent, so an `Unknown`
//! finding burns an attempt without ever converting the ambiguity into a
//! routine retry; and a `NonIdempotent` row is never retry-scheduled, because
//! its validated single-attempt budget exhausts on the first failure.
//!
//! A parked `Indeterminate` generation revokes its own dispatch eligibility:
//! the outbox row and fleet entry settle as cancelled, so no worker can ever
//! claim it again, and only the explicit reconciliation decision of
//! [`crate::effect::AgentEffectResolution`] — which mints a *new* generation
//! and therefore a new ticket — can put the work back in flight.
//!
//! # Cancellation fencing
//!
//! When a run is winding down, [`AgentRunEffectDispatcher::pump_run`] (or its
//! per-run half, [`AgentRunEffectDispatcher::register_run`]) fences at the
//! dispatch layer: tickets whose next attempt has not started are cancelled
//! (with a tombstone row planted for a ticket a laggard flush might still
//! write), attempts under an active lease finish truthfully, and an ambiguous
//! attempt is treated exactly as above — a cancelled run's ambiguous
//! non-idempotent effect still parks as `Indeterminate`, which is what keeps
//! the run nonterminal in reconciliation
//! ([specification 8.7](../../../docs/plans/rakka-agent/spec.md); scenario 57).
//! So does an idempotent effect with an attempt already started, which the
//! fence parks rather than cancels: that attempt may have reached the target
//! (issue #206). A model call or a goal evaluation acts on nothing outside the
//! run and is cancelled whatever its class.
//!
//! Everything the pipeline does is idempotent: outbox rows deduplicate on the
//! generation's dispatch ticket id, fleet transitions are fenced by the claim
//! token, and result delivery deduplicates on the derived result operation id,
//! backed by the run's own effect fence. Running a pass twice — or from two
//! workers racing across a partition — converges on the same durable state.

use std::collections::VecDeque;
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use rakka_agent_workflow::substrate::{
    OutboxCommand, OutboxEntry, OutboxMessageId, OutboxStatus, RetryPolicy, WorkflowClock,
    WorkflowState, WorkflowTelemetryEvent,
};
use rakka_agent_workflow::{
    agent_dispatch_id, agent_effect_to_outbox_command, AgentDispatchClaim, AgentDispatchId,
    AgentDispatcherError, AgentDispatcherFleet, AgentDispatcherFleetSettings,
    AgentDispatcherFleetState, AgentDispatcherWorkerId, AgentEffect, AgentEphemeralCredential,
    AgentInboxError, AgentOutboxError, AgentRunId as WorkflowRunId, AgentRunInbox,
    AgentTelemetryContext, AgentTimestampMillis, PrincipalRef,
};
use rakka_core::{MetricsRecorder, NoopMetricsRecorder};
use rakka_persistence::DurableStateStore;

use self::owed_outcome::{
    owed_by_exhausted_row, OwedByExhaustedRow, UnknownFinding, AMBIGUOUS_BUDGET_SPENT_MESSAGE,
    INDETERMINATE_OUTCOME_MESSAGE, OUTCOME_MISMATCH, RECONCILIATION_UNKNOWN, TICKET_ROW_SETTLED,
    WORKER_LOST_CODE, WORKER_LOST_LINE,
};
use crate::agent::{load_agent_entity_state, AgentEntityError, AgentEntityState};
use crate::checkpoints::{AgentCheckpoint, AgentCheckpointKind};
use crate::definition::{
    AgentCredentialBindingRef, AgentEffectSafetyClass, AgentSetupRevision, AgentToolId,
};
use crate::effect::{
    compensation_call_id, AgentEffectError, AgentEffectGeneration, AgentEffectOutcomeSource,
    AgentMemoryPromotionRequest, AgentReconciliationProtocolRef, AgentRunEffect,
    AgentRunEffectOutcome, AgentRunEffectRequest, AgentRunEffectSink, AgentRunEffectStatus,
    AgentUnknownOutcomeEvidence, AGENT_MEMORY_PROMOTION_MAX_ENTRIES, ATTR_AGENT_EFFECT_GENERATION,
    ATTR_AGENT_EFFECT_ID,
};
use crate::identity::{AgentIdentityError, AgentRunScope, AgentScope};
use crate::memory::{
    AgentPrivateMemory, AgentPrivateMemoryId, AgentPrivateMemorySource, AgentPrivateMemoryStore,
    AgentPromotedMemoryRef, MemoryError, MemoryOperationId, MemorySequence,
    PrivateMemoryExpectation, SessionMemoryCursor, SessionMemoryEntry, SessionMemoryStore,
};
use crate::model::{
    AgentModelAdapter, AgentModelRequest, AgentModelResponseMetadata, AgentModelTurn,
    AgentModelUsage, AgentToolCallId, AgentToolCallRequest,
};
use crate::observability::{
    agent_linked_telemetry_context, agent_span_link, record_agent_domain_counter,
    AgentSegmentOperation, AgentSegmentTimer, LINK_KIND_AMBIGUOUS_ATTEMPT,
    LINK_KIND_RECONCILIATION_DECISION, SEGMENT_ATTR_EFFECT_ATTEMPT, SEGMENT_ATTR_EFFECT_STATUS,
    SEGMENT_ATTR_SETTINGS_REVISION,
};
use crate::run::{
    load_agent_run_state, AgentRun, AgentRunEntityCommand, AgentRunEntityReply, AgentRunError,
    AgentRunState, AgentRunStatus,
};
use crate::schema::{AgentSchemaError, AgentSchemaPolicy};
use crate::task::AgentTaskContent;
use crate::tools::{
    AgentAuthorityContext, AgentAuthorityRefusal, AgentGrantedDispatch, AgentModelResponseReview,
    AgentToolAuthority, AgentToolResponseReview,
};

/// Result type for dispatch pipeline operations.
pub type AgentDispatchResult<T> = Result<T, AgentDispatchError>;

/// The pipeline code of an attempt whose credential binding could not be
/// resolved: the attempt failed before it reached the executor. The run reads
/// it too, to tell a handoff send that never left from one that may have
/// (issue #107).
pub(crate) const CREDENTIAL_RESOLUTION_FAILED: &str = "credential-resolution-failed";

/// The code a ticket whose outbox row is gone settles under: the fleet
/// entry's `last_error_code`, and the indeterminate code of the effect a run
/// was still waiting on (issue #150).
const TICKET_ROW_MISSING: &str = "ticket-row-missing";

/// The code a winding-down run's call is parked under when the wind-down
/// fence finds an attempt of it already started that may have reached the
/// target ([`earlier_attempt_may_have_executed`], issue #206): the call is
/// not cancelled as never started, and a reconciliation decision is owed.
const RUN_CANCELLED_AFTER_ATTEMPT: &str = "run-cancelled-after-attempt";

/// The reason the per-run sweep cancels a live row under an entry a
/// cancellation request fenced: the workflow tier's `refresh_run` cancels
/// such a row under it too (issue #211).
const DISPATCH_CANCELLED: &str = "dispatch-cancelled";

/// The reason a parked generation's ticket is settled as cancelled under:
/// the fleet entry's `last_error_code` once its effect is `Indeterminate`.
const PARKED_INDETERMINATE: &str = "indeterminate";

/// Whether an attempt of `intent` that has started may have reached the
/// target, given that `started` of its attempts have.
///
/// For an idempotent effect every attempt after the first follows a
/// possibly delivered one — that is why its retries reuse the external key —
/// so once one has started, nothing the dispatch layer holds says the target
/// was not reached. Read-only history is inconsequential, a reconcileable
/// retry runs only once absence is proven, and a non-idempotent effect never
/// retries.
///
/// One predicate for the two places that ask it, so they cannot drift: a
/// refusal of an idempotent retry parks instead of failing the call
/// (`possibly_executed` in [`AgentRunEffectDispatcher::attempt_invocation`]),
/// and the wind-down fence parks instead of cancelling it
/// ([`the_wind_down_parks`], issue #206).
fn earlier_attempt_may_have_executed(intent: &AgentRunEffect, started: u32) -> bool {
    intent.safety.class() == AgentEffectSafetyClass::Idempotent && started > 0
}

/// Whether the wind-down fence parks `intent` rather than cancelling it,
/// given that `started` of its attempts have started, and whether its
/// cancelled row carries the witness that the workflow tier's cancellation
/// cancelled it while an attempt was in flight (`witnessed`,
/// [`rakka_agent_workflow::DISPATCH_CANCELLED_IN_FLIGHT_LINE`]). It parks
/// when an attempt may have reached the target, and reaching it may have
/// acted on something outside the run ([`produces_only_its_result`]).
///
/// An attempt may have reached the target:
/// - for an idempotent call with an attempt started
///   ([`earlier_attempt_may_have_executed`], issue #206);
/// - for a reconcileable call with an attempt counted, which the claim path
///   would have asked the reconciler about before anything followed it
///   (issue #209, the owner's ruling). The claim's own fence never meets
///   one: such a row takes the ambiguous branch first. Only a row cancelled
///   without the reconciler's word does;
/// - for any call but a read-only one whose row carries the witness: an
///   attempt whose worker was lost, with its outcome unknown (issue #209).
///
/// A model call or a goal evaluation is cancelled as a read-only call is,
/// whatever its class or its row: the cancelled run throws its result away,
/// and a person asked whether a completion "executed" has nothing to decide.
/// A refusal of its retry still parks it, as before issue #206.
fn the_wind_down_parks(intent: &AgentRunEffect, started: u32, witnessed: bool) -> bool {
    if produces_only_its_result(intent.kind()) {
        return false;
    }
    let class = intent.safety.class();
    (witnessed && class != AgentEffectSafetyClass::ReadOnly)
        || earlier_attempt_may_have_executed(intent, started)
        || (class == AgentEffectSafetyClass::Reconcileable && started > 0)
}

/// Whether an effect of `kind` produces nothing but its result: a model call
/// a turn, a goal evaluation a verdict. Nothing outside the run is acted on,
/// so a winding-down run that throws the result away abandons nothing
/// consequential. Every other kind acts outside the run: a tool, a send, a
/// workflow start or cancel, a compensation, a memory promotion or a claim
/// append.
///
/// The match names every kind, so a new kind is decided here when it is
/// added.
const fn produces_only_its_result(kind: crate::effect::AgentRunEffectKind) -> bool {
    use crate::effect::AgentRunEffectKind as Kind;
    match kind {
        Kind::ModelCall | Kind::GoalEvaluationCall => true,
        Kind::ToolCall
        | Kind::CompensationCall
        | Kind::MemoryPromotionCall
        | Kind::A2aSendCall
        | Kind::WorkflowStartCall
        | Kind::WorkflowCancelCall
        | Kind::ClaimAppendCall => false,
    }
}

/// The detail carried by the `Indeterminate` outcome of an effect whose
/// ticket lost its outbox row.
const TICKET_ROW_MISSING_MESSAGE: &str =
    "the dispatch ticket's outbox row is gone; whether an attempt invoked the target cannot be established";

/// The most bytes of failure detail one dispatch attempt persists.
///
/// A failed attempt's detail is written to the run's durable outbox row, to
/// the generation-final outcome the run entity keeps, and — through the
/// telemetry event — to the dispatcher fleet's index entry. A collaborator
/// that returns a multi-kilobyte error body would otherwise become durable
/// state readable by every worker in the fleet.
///
/// One bound, declared once: the fleet index is owned by the substrate, which
/// bounds the field it keeps, so this is that same bound rather than a second
/// number that could drift from it.
pub const AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH: usize =
    rakka_agent_workflow::AGENT_DISPATCH_LAST_ERROR_MAX_LENGTH;

/// The most bytes of a stable *code* one dispatch attempt persists.
///
/// Rakka's own codes are far under this, but an application-implemented
/// [`AgentDispatchAuthority`] supplies its own on every refusal, and a refusal
/// code reaches the fleet index, the outbox row, and the run's durable
/// outcome. Bounded separately from the detail, and tighter, so a verbose code
/// cannot crowd the detail out of a record they share.
///
/// A code longer than this is truncated, which by construction leaves a string
/// equal to no registered code — the honest outcome for something that was
/// never a stable identifier.
pub const AGENT_DISPATCH_FAILURE_CODE_MAX_LENGTH: usize = 128;

/// Bounds one persisted attempt detail: single line, truncated on a character
/// boundary at [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`].
///
/// This is *bounding*, not sanitizing. It cannot remove secret material a
/// collaborator chose to put in its error text — that is the collaborator's
/// own contract, documented on every executor trait in this module — but it
/// does keep an unbounded body out of three durable records
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
fn bounded_failure_detail(detail: &str) -> String {
    rakka_agent_workflow::bounded_dispatch_detail(detail)
}

/// Bounds one persisted stable code at
/// [`AGENT_DISPATCH_FAILURE_CODE_MAX_LENGTH`], on a character boundary.
fn bounded_failure_code(code: &str) -> String {
    let bounded = bounded_failure_detail(code);
    if bounded.len() <= AGENT_DISPATCH_FAILURE_CODE_MAX_LENGTH {
        return bounded;
    }
    let mut end = AGENT_DISPATCH_FAILURE_CODE_MAX_LENGTH;
    while end > 0 && !bounded.is_char_boundary(end) {
        end -= 1;
    }
    bounded[..end].to_string()
}

/// Composes one persisted `code: detail` line and bounds the whole of it.
///
/// The code is bounded first so a verbose one cannot crowd out the detail
/// beside it, and the composition is bounded again so the *record* — not each
/// half of it — is what
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] describes.
fn bounded_failure_line(prefix: &str, code: &str, detail: &str) -> String {
    bounded_failure_detail(&format!(
        "{prefix}{}: {}",
        bounded_failure_code(code),
        bounded_failure_detail(detail)
    ))
}

/// The collaborator's own stable code, when the failure came from one.
///
/// [`AgentDispatchError::code`] answers `dispatch-collaborator-failed` for
/// every collaborator failure, which is the right *pipeline* code but hides
/// which condition the collaborator reported. Diagnostics want the inner code;
/// it is bounded here because a collaborator supplies it.
fn collaborator_code(error: &AgentDispatchError) -> String {
    match error {
        AgentDispatchError::Collaborator { code, .. }
        | AgentDispatchError::Definitive { code, .. } => bounded_failure_code(code),
        other => other.code().to_string(),
    }
}

/// The durable evidence of a report, on the dispatcher's clock: the send
/// time is the invocation's start plus the executor's offset, in whole
/// milliseconds and saturating. `None` when the report knows neither a send
/// time nor a cancellation, so a record gains no empty object.
fn unknown_outcome_evidence(
    report: &AgentUnknownOutcomeReport,
    invoked_at: AgentTimestampMillis,
) -> Option<AgentUnknownOutcomeEvidence> {
    let sent_at = report.handed_over_after.map(|after| {
        let after_ms = u64::try_from(after.as_millis()).unwrap_or(u64::MAX);
        AgentTimestampMillis::new(invoked_at.as_millis().saturating_add(after_ms))
    });
    (sent_at.is_some() || report.cancellation_issued)
        .then(|| AgentUnknownOutcomeEvidence::new(sent_at, report.cancellation_issued))
}

/// Which decision failed an attempt, when a collaborator decided it: the
/// collaborator's own code, marked definitive when the collaborator said
/// retrying cannot change its answer. `None` for every other failure, whose
/// pipeline code already is the whole identity.
fn collaborator_reason(error: &AgentDispatchError) -> Option<crate::failure::AgentFailureReason> {
    match error {
        AgentDispatchError::Collaborator { .. } => {
            crate::failure::AgentFailureReason::new(collaborator_code(error))
        }
        AgentDispatchError::Definitive { .. } => Some(
            crate::failure::AgentFailureReason::definitive(collaborator_code(error)),
        ),
        _ => None,
    }
}

/// Boxed future returned by the pipeline's pluggable collaborators.
pub type AgentDispatchFuture<'a, T> =
    Pin<Box<dyn Future<Output = AgentDispatchResult<T>> + Send + 'a>>;

/// Maps one agent-domain run scope onto the workflow substrate's run id.
///
/// The scope key is injective, so two distinct runs can never share a durable
/// outbox, and the mapping is pure, so any node derives the same id.
#[must_use]
pub fn workflow_run_id(scope: &AgentRunScope) -> WorkflowRunId {
    WorkflowRunId::new(scope.key())
}

/// The [`AgentRunEffectSink`] backed by the run's durable agent-workflow
/// outbox.
///
/// [`AgentRunEffectSink::dispatch`] schedules the generation's dispatch ticket
/// as an outbox row, deduplicated on the ticket id, with the row's retry
/// budget aligned to the intent's attempt bound — so the outbox can never
/// retry an attempt the intent's policy does not permit
/// ([specification 11.4](../../../docs/plans/rakka-agent/spec.md)).
pub struct WorkflowAgentRunEffectSink<Store, Clock>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    store: Store,
    clock: Clock,
    retry_backoff_ms: u64,
}

impl<Store, Clock> WorkflowAgentRunEffectSink<Store, Clock>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    /// Creates a sink over the given durable workflow store.
    #[must_use]
    pub fn new(store: Store, clock: Clock) -> Self {
        Self {
            store,
            clock,
            retry_backoff_ms: 0,
        }
    }

    /// Sets the backoff applied between an attempt's failure and its retry.
    #[must_use]
    pub const fn with_retry_backoff_ms(mut self, retry_backoff_ms: u64) -> Self {
        self.retry_backoff_ms = retry_backoff_ms;
        self
    }
}

impl<Store, Clock> Clone for WorkflowAgentRunEffectSink<Store, Clock>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            clock: self.clock.clone(),
            retry_backoff_ms: self.retry_backoff_ms,
        }
    }
}

impl<Store, Clock> Debug for WorkflowAgentRunEffectSink<Store, Clock>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkflowAgentRunEffectSink")
            .field("backend", &self.store.backend_name())
            .field("retry_backoff_ms", &self.retry_backoff_ms)
            .finish_non_exhaustive()
    }
}

impl<Store, Clock> AgentRunEffectSink for WorkflowAgentRunEffectSink<Store, Clock>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    fn backend_name(&self) -> &'static str {
        "agent-workflow-outbox"
    }

    fn dispatch<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        effect: &'a AgentEffect,
    ) -> crate::effect::AgentEffectFuture<'a, ()> {
        Box::pin(async move {
            let mut inbox = AgentRunInbox::with_clock(
                workflow_run_id(scope),
                self.store.clone(),
                self.clock.clone(),
            );
            inbox.recover().await.map_err(sink_error)?;

            let command = ticket_outbox_command(effect, self.retry_backoff_ms)?;

            // Scheduling deduplicates on the ticket id, so a re-driven flush —
            // or two owners racing across a shard movement — lands one row.
            let _acceptance =
                inbox
                    .inner_mut()
                    .schedule_outbox(command)
                    .await
                    .map_err(|error| AgentEffectError::Sink {
                        code: "outbox-schedule-failed".to_string(),
                        message: error.to_string(),
                    })?;
            Ok(())
        })
    }

    /// Loads the run's workflow record once and schedules every effect
    /// against it (issue #25), rather than one load per effect.
    ///
    /// Each schedule deduplicates on the ticket id, as [`Self::dispatch`]
    /// does. A schedule that loses its compare-and-set — another writer, such
    /// as the dispatcher marking an earlier row `Dispatching`, moved the
    /// record after the batch loaded it — reloads and re-applies that effect,
    /// at most three more times, and the batch carries on
    /// against the reloaded record. Any other failure, or a conflict still
    /// losing past the bound, ends the batch with the error `dispatch` would
    /// return.
    fn dispatch_all<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        effects: &'a [AgentEffect],
        accepted: &'a mut (dyn FnMut(usize) + Send),
    ) -> crate::effect::AgentEffectFuture<'a, ()> {
        Box::pin(async move {
            if effects.is_empty() {
                return Ok(());
            }
            let mut inbox = AgentRunInbox::with_clock(
                workflow_run_id(scope),
                self.store.clone(),
                self.clock.clone(),
            );
            inbox.recover().await.map_err(sink_error)?;

            for (index, effect) in effects.iter().enumerate() {
                let mut reapplications = 0;
                loop {
                    let command = ticket_outbox_command(effect, self.retry_backoff_ms)?;
                    match inbox.inner_mut().schedule_outbox(command).await {
                        Ok(_acceptance) => break,
                        Err(error)
                            if error.code() == "revision-conflict"
                                && reapplications < INBOX_WRITE_REAPPLICATIONS =>
                        {
                            reapplications += 1;
                            inbox.recover().await.map_err(sink_error)?;
                        }
                        Err(error) => {
                            return Err(AgentEffectError::Sink {
                                code: "outbox-schedule-failed".to_string(),
                                message: error.to_string(),
                            });
                        }
                    }
                }
                accepted(index);
            }
            Ok(())
        })
    }
}

/// How many times one of the dispatcher's own inbox writes is re-read and
/// re-applied after losing its compare-and-set before the pass gives up
/// ([`AgentRunEffectDispatcher::write_outbox`]).
const INBOX_WRITE_REAPPLICATIONS: u32 = 3;

/// Why an attempt's outcome is unknown, as the ambiguity recovery records it
/// when it burns the attempt: the line the outbox row keeps, and the code the
/// run's record carries if the burned attempts spend the budget.
struct Ambiguity<'a> {
    /// The stable code an exhausted generation is recorded under.
    code: &'a str,
    /// The failure line the burned attempt's outbox row keeps.
    line: &'a str,
    /// Whether the attempt was made under the claim that is recovering it.
    /// An attempt whose worker was lost was made under an earlier claim, and
    /// the attempt that follows its recovery is this claim's first. One this
    /// claim made itself is followed by a later attempt of the same claim,
    /// which the claim's lease must cover (issue #171).
    under_this_claim: bool,
}

/// The ambiguity of an attempt whose worker was lost after `Started`.
const WORKER_LOST: Ambiguity<'static> = Ambiguity {
    code: WORKER_LOST_CODE,
    line: WORKER_LOST_LINE,
    under_this_claim: false,
};

/// What a worker would have told the run had its own failure spent the
/// ticket's row: owed to the run when the row was exhausted under a claim
/// the worker still holds
/// ([`AgentRunEffectDispatcher::conclude_on_finished_row`]).
struct OwedOutcome<'a> {
    scope: &'a AgentRunScope,
    intent: &'a AgentRunEffect,
    attempt: u32,
    outcome: AgentRunEffectOutcome,
}

/// What a finished outbox row says of an effect its run still waits on
/// ([`owed_by_finished_row`]).
enum RowVerdict {
    /// The ticket was cancelled before its next attempt could start, under a
    /// wind-down that fences it, and no attempt it made can have reached
    /// anything consequential: the run is told `Cancelled`.
    NeverStarted,
    /// The budget was spent on failures: the run is told `Exhausted`.
    Exhausted {
        /// The stable code of the failure that spent the budget.
        code: String,
        /// The failure's detail.
        detail: String,
    },
    /// The row does not establish an outcome: the run is parked
    /// `Indeterminate` under this code.
    Unknown {
        /// The stable code of the park.
        code: &'static str,
    },
}

/// Reads a finished outbox row as what it owes a run that still waits on
/// its effect, with the attempt number the run is told (issue #134).
///
/// A worker finishes a ticket's row before it tells the run, on every path
/// that spends the ticket's budget, so a worker lost in between leaves a
/// finished row and a run that was never told. A settle write never
/// rewrites a finished row, so what the row says stays true, whoever reads
/// it and whenever.
///
/// | The row | The run is owed |
/// |---|---|
/// | `Exhausted` | what the row's last failure line says the lost worker was about to deliver ([`owed_by_exhausted_row`]), with the row's attempt count |
/// | `Cancelled`, and `fence_applies`, of a call the fence parks ([`the_wind_down_parks`]) | `Indeterminate` under `run-cancelled-after-attempt`, with the row's attempt count: what the fence answers such a call (issue #206) |
/// | `Cancelled`, and `fence_applies`, carrying the workflow tier's witness of an attempt in flight ([`rakka_agent_workflow::DISPATCH_CANCELLED_IN_FLIGHT_LINE`]), or of a reconcileable call with attempts counted, unless the call is read-only or produces only its result | `Indeterminate` under `run-cancelled-after-attempt`, with the row's attempt count: an attempt may have reached the target, and nothing asked (issue #209) |
/// | `Cancelled`, and `fence_applies`, otherwise | `Cancelled`: the wind-down fence's own answer for a ticket whose next attempt never started |
/// | `Cancelled` otherwise | `Indeterminate`: the ticket was ended, and nothing says with what |
/// | `Dispatched` | `Indeterminate`: the call succeeded, and its result reached nobody |
///
/// The outcome carries no failure reason. The collaborator's reason was in
/// the lost worker's memory and on no durable record.
fn owed_by_finished_row(
    row: &OutboxEntry,
    intent: &AgentRunEffect,
    fence_applies: bool,
) -> (RowVerdict, u32) {
    let counted = row.attempts().attempts();
    match row.status() {
        OutboxStatus::Exhausted => {
            let verdict =
                match owed_by_exhausted_row(row.attempts().last_error(), intent.safety.class()) {
                    OwedByExhaustedRow::Exhausted { code, detail } => {
                        RowVerdict::Exhausted { code, detail }
                    }
                    OwedByExhaustedRow::Indeterminate { code } => RowVerdict::Unknown { code },
                };
            (verdict, counted)
        }
        // The fence cancels a ticket whose next attempt never started, so
        // the attempts made are the ones the row counts (issue #182). Since
        // issue #206 it parks a call an attempt of which may have reached
        // the target, and cancels its row only once the run is told. A
        // cancelled row of such a call with the run untold was written by a
        // fence before that, or by the workflow tier's own cancellation
        // (`AgentDispatcherWorker::cancel_run_dispatches`), and is read as
        // the fence now answers it.
        OutboxStatus::Cancelled if fence_applies => {
            let witnessed = row.attempts().last_error()
                == Some(rakka_agent_workflow::DISPATCH_CANCELLED_IN_FLIGHT_LINE);
            let verdict = if the_wind_down_parks(intent, counted, witnessed) {
                RowVerdict::Unknown {
                    code: RUN_CANCELLED_AFTER_ATTEMPT,
                }
            } else {
                RowVerdict::NeverStarted
            };
            (verdict, counted)
        }
        _ => (
            RowVerdict::Unknown {
                code: TICKET_ROW_SETTLED,
            },
            counted.max(intent.attempts),
        ),
    }
}

/// What [`AgentRunEffectDispatcher::apply_outbox`] did.
enum OutboxWritten {
    /// The write was applied; the substrate's event, where it produces one.
    Applied(Option<WorkflowTelemetryEvent>),
    /// A settle write, or the `Dispatching` mark, found its row already
    /// finished and wrote nothing: the row as it stands.
    RowFinished(Box<OutboxEntry>),
}

/// One of the dispatcher's own writes to a run's inbox store.
///
/// Each names what to write, never the record it is written against, so a
/// write that lost its compare-and-set is recomputed from the record it is
/// re-applied to.
enum InboxWrite<'a> {
    /// A ticket scheduled into the outbox: the wind-down fence's tombstone.
    Scheduled(&'a OutboxCommand),
    /// The durable `Dispatching` mark, before an invocation.
    Dispatching,
    /// The success record, after a result was delivered or reconciled.
    Succeeded,
    /// A failed attempt's record.
    Failed {
        /// The bounded failure line the row keeps.
        line: &'a str,
        /// Whether the attempt timed out.
        timed_out: bool,
    },
    /// A definitive failure's record, exhausting the entry on this attempt.
    Exhausted {
        /// The bounded failure line the row keeps.
        line: &'a str,
    },
    /// A ticket's settlement as cancelled.
    Cancelled {
        /// The bounded settle reason.
        reason: &'a str,
    },
    /// A fenced ticket's settlement as cancelled, as the workflow tier's
    /// cancellation settles it (issues #209 and #211). The row is read in
    /// the record the write is applied to: a `Dispatching` row has its
    /// attempt in flight counted under `line`, and any other live row is
    /// cancelled under `reason`. So a worker that moves the row between the
    /// sweep's read and this write cannot leave it live.
    CancelledFenced {
        /// The witness line a `Dispatching` row keeps:
        /// [`rakka_agent_workflow::DISPATCH_CANCELLED_IN_FLIGHT_LINE`].
        line: &'a str,
        /// The settle reason for any other live row.
        reason: &'a str,
    },
}

impl InboxWrite<'_> {
    /// The write's label on
    /// [`crate::observability::METRIC_AGENT_DISPATCH_WRITE_RETRIES`].
    const fn operation(&self) -> &'static str {
        match self {
            Self::Scheduled(_) => "scheduled",
            Self::Dispatching => "dispatching",
            Self::Succeeded => "succeeded",
            Self::Failed { .. } => "failed",
            Self::Exhausted { .. } => "exhausted",
            Self::Cancelled { .. } => "cancelled",
            Self::CancelledFenced { .. } => "cancelled-fenced",
        }
    }
}

/// The outbox command one dispatch ticket schedules: the ticket, under the
/// retry policy its intent declared.
///
/// The sink's flush and the wind-down fence's tombstone both schedule a
/// ticket, and they must schedule the same row.
fn ticket_outbox_command(
    effect: &AgentEffect,
    retry_backoff_ms: u64,
) -> Result<OutboxCommand, AgentEffectError> {
    let command = agent_effect_to_outbox_command(effect).map_err(sink_error)?;
    let max_attempts = effect
        .target
        .attributes
        .get(crate::effect::ATTR_AGENT_EFFECT_MAX_ATTEMPTS)
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(1)
        .max(1);
    Ok(command.retry_policy(RetryPolicy::new(
        max_attempts,
        retry_backoff_ms,
        retry_backoff_ms.max(1),
    )))
}

fn sink_error(error: impl Display) -> AgentEffectError {
    AgentEffectError::Sink {
        code: "outbox-schedule-failed".to_string(),
        message: error.to_string(),
    }
}

/// Delivers durable result commands to the owning run entity.
///
/// In production this is a sharded ask to the run entity's owner; in tests it
/// is an in-process application against the entity store. Either way the
/// command is deduplicated by its derived operation id and fenced by the run's
/// own state, so delivering twice cannot advance the run twice.
pub trait AgentRunResultDelivery: Send + Sync {
    /// Delivers one command, returning the entity's reply.
    fn deliver<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        command: AgentRunEntityCommand,
    ) -> AgentDispatchFuture<'a, AgentRunEntityReply>;
}

/// Executes one tool call inside a bounded dispatch attempt.
///
/// This is the interim execution surface until the slice 1.8 tool registry.
/// The intent rides along because the *target* needs parts of it: the
/// idempotency key every retry of the generation must hand over unchanged
/// ([specification 11.4](../../../docs/plans/rakka-agent/spec.md)), and the
/// attempt's timeout. The resolved credential — when the intent names a
/// binding — lives only for the call and is never persisted.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentDispatchToolExecutor: Send + Sync {
    /// Performs the call and returns its bounded result.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        call: &'a AgentToolCallRequest,
        credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentTaskContent>;
}

/// Executes one explicitly scheduled compensation inside a bounded dispatch
/// attempt ([specification 12.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// Rakka persists and routes the
/// [`crate::checkpoints::AgentCompensationRef`]; the application owns the
/// compensation behind it. The resolved credential — when the intent names a
/// binding — lives only for the call and is never persisted.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentCompensationExecutor: Send + Sync {
    /// Performs the compensation and returns its bounded result.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        compensation: &'a crate::checkpoints::AgentCompensationRef,
        credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentTaskContent>;
}

/// What one bounded memory-promotion attempt established.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AgentMemoryPromotionFinding {
    /// Every selected entry is durably promoted; the receipt is bounded —
    /// identities and revisions only, never content.
    Promoted {
        /// The memories the promotion wrote or converged on.
        promoted: Vec<AgentPromotedMemoryRef>,
    },
    /// Definitively refused: no retry can change the answer — a stale
    /// consolidation revision, a withdrawn target, a validation bound. The
    /// generation settles `Failed` under the stable code.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
}

/// Executes one memory-promotion effect inside a bounded dispatch attempt
/// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)): reads the
/// selected session entries and idempotently upserts agent-private memories
/// under purely derived identities, so any replay — attempt retry, crash
/// re-drive, shard movement — converges on one logical write per entry.
///
/// An `Err` from `execute` is a *retryable* attempt failure under the
/// effect's attempt bound; a [`AgentMemoryPromotionFinding::Refused`] is
/// definitive. An absent executor fails closed at `invoke`.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentMemoryPromotionExecutor: Send + Sync {
    /// Performs the promotion and returns its bounded finding.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        promotion: &'a AgentMemoryPromotionRequest,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentMemoryPromotionFinding>;
}

/// What one bounded goal-evaluation attempt established
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AgentGoalEvaluationFinding {
    /// The evaluation reached a verdict. The evidence is the *complete*
    /// classed set the verdict rests on — the executor starts from the
    /// request's evidence and may extend it — references and stable codes
    /// only, never content.
    ///
    /// Both verdicts end the goal: `Satisfied` decides it satisfied,
    /// `NotSatisfied` decides it unsatisfied, and neither is reversible. An
    /// executor that means *not met yet, keep working* returns
    /// [`Self::Refused`] instead, which leaves the goal `Active`.
    Evaluated {
        /// The verdict. Terminal either way — see the variant's own note.
        outcome: crate::evaluation::AgentGoalEvaluationOutcome,
        /// Bounded, stable reason code for the verdict.
        reason_code: String,
        /// The complete classed evidence the verdict rests on.
        evidence: Vec<crate::evaluation::AgentGoalEvidenceRef>,
        /// The human principal whose authorized decision produced the
        /// verdict, when one did.
        evaluated_by: Option<PrincipalRef>,
    },
    /// Definitively refused: no retry can change the answer. The generation
    /// settles `Failed` under the stable code, the goal stays undecided, and
    /// the caller re-evaluates.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
}

/// Executes one goal-evaluation effect inside a bounded dispatch attempt
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)): judges the
/// request's criteria revision against durable evidence, as the deterministic
/// assertion, authoritative query, or evaluator model the request names. The
/// evaluator-model contract is the request's pinned profile — the authority
/// resolved it from the request alone, so the agent's turn-bound settings
/// profile never stands in for it.
///
/// An `Err` from `execute` is a *retryable* attempt failure under the effect's
/// read-only attempt bound; a [`AgentGoalEvaluationFinding::Refused`] is
/// definitive. An absent executor fails closed at `invoke`. Human review never
/// reaches this trait — the effect-bound approval grant is its verdict.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentGoalEvaluationExecutor: Send + Sync {
    /// Performs the evaluation and returns its bounded finding.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        evaluation: &'a crate::evaluation::AgentGoalEvaluationRequest,
        credential: Option<&'a AgentEphemeralCredential>,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentGoalEvaluationFinding>;
}

/// What one outbound A2A send established
/// ([specification 14.4](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentA2aSendFinding {
    /// The peer durably created — or replayed to — the delegation's one
    /// logical child.
    Sent {
        /// The child task the peer reported.
        child_task: crate::identity::AgentTaskId,
        /// The child's initial run, when the peer reported one.
        child_run: Option<crate::identity::AgentRunId>,
        /// The peer's bounded task-state label.
        peer_status: String,
    },
    /// The peer holds a child this delegation's identity does not own — the
    /// explicit conflict of
    /// [specification 6.6](../../../docs/plans/rakka-agent/spec.md). The
    /// generation settles `Failed` under the code and the cell records the
    /// conflict; recovery uses a new delegation, never this one.
    Conflict {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
    /// Definitively refused without creating a child: no retry can change
    /// the answer.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
        /// Which decision refused, when one party decided: the guardrail
        /// stage and reason code of an egress or ingress block.
        reason: Option<crate::failure::AgentFailureReason>,
    },
}

/// Executes one outbound A2A send inside a bounded dispatch attempt
/// ([specification 14.4](../../../docs/plans/rakka-agent/spec.md)): carries
/// the delegation record — verbatim, exactly as it was persisted — to the
/// peer surface with the versioned collaboration metadata, the record's
/// message id, and its deduplication key, so a retried attempt converges on
/// the same logical child.
///
/// An `Err` from `execute` is a *retryable* attempt failure under the
/// effect's idempotent attempt bound; a [`AgentA2aSendFinding::Conflict`] or
/// [`AgentA2aSendFinding::Refused`] is definitive. An absent executor fails
/// closed at `invoke`. The `rakka-a2a` crate provides the in-process
/// implementation over its agents surface; this crate deliberately has no
/// A2A dependency, which is one half of why a generic tool cannot reach a
/// peer.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record and the delegation's cell — and `EffectFailed`, when the failure
/// ends the run — as the failure's reason, bounded at
/// `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentA2aSendExecutor: Send + Sync {
    /// Performs the send and returns its bounded finding.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        delegation: &'a crate::delegation::AgentDelegationRecord,
        credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aSendFinding>;
}

/// What one outbound handoff send established
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentA2aHandoffFinding {
    /// The task durably recorded — or replayed onto — the handoff's one
    /// logical transfer and offered the target its assignment generation.
    /// Never proof the target accepted: acceptance returns later through
    /// the handoff-result exchange.
    Recorded {
        /// The assignment generation the task minted toward the target,
        /// when the surface reported one.
        target_generation: Option<crate::task::AgentAssignmentGeneration>,
        /// The peer's bounded task-state label.
        peer_status: String,
    },
    /// The task holds a transfer this handoff's identity does not own — the
    /// explicit conflict of
    /// [specification 14.4](../../../docs/plans/rakka-agent/spec.md). The
    /// generation settles `Failed` under the code and the cell records the
    /// conflict; recovery uses a new handoff, never this one.
    Conflict {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
    /// Definitively refused without recording a transfer: no retry can
    /// change the answer, and the source run resumes with the failed tool
    /// result.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
        /// Which decision refused, when one party decided: the guardrail
        /// stage and reason code of an egress or ingress block.
        reason: Option<crate::failure::AgentFailureReason>,
    },
}

/// Executes one outbound handoff send inside a bounded dispatch attempt
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)): carries
/// the handoff record — verbatim, exactly as it was persisted — to the
/// task's surface with the versioned collaboration metadata, the record's
/// message id, and its deduplication key, so a retried attempt converges on
/// the same logical transfer.
///
/// An [`AgentDispatchError::Invocation`] or [`AgentDispatchError::Collaborator`]
/// error from `execute` is a *retryable* attempt failure under the effect's
/// idempotent attempt bound; a finding is definitive. On an
/// ambiguous transport loss the implementation probes the task's durable
/// state before giving up: a recorded provenance echoing this handoff id
/// proves delivery, while its *absence* stays retryable — a read cannot
/// prove the ambiguously failed write will never land — so only a durable
/// record held under a foreign, unresolved identity answers definitively in
/// the negative. A retry budget that spends out without an answer parks the
/// run behind an indeterminate-effect reconciliation checkpoint rather than
/// resuming it beside a possibly-live transfer. The task's handoff result
/// settles the parked send as executed when it arrives, since the task owes
/// one only for a transfer it recorded. A send whose budget is spent on the
/// generation's first attempt by a definitive refusal, or by a credential
/// that could not be resolved, provably delivered nothing, so it fails the
/// call as a refusal does instead of parking. An absent executor fails closed
/// at `invoke`.
///
/// # What a definitive error claims
///
/// An [`AgentDispatchError::Definitive`] error ends the generation on the
/// attempt that returns it. On the generation's first attempt the run takes
/// it as proof that no transfer was recorded: the handoff fails and the run
/// continues (issue #107). An implementation MUST therefore return
/// `Definitive` only when no transfer could have been recorded, such as a
/// refusal before the request was sent. Anything that happens after the send
/// is an `Invocation` or `Collaborator` error, or an `OutcomeUnknown`. Nor
/// may it answer under a pipeline code, such as `credential-resolution-failed`:
/// the run reads that code as a failure before the executor was reached.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentA2aHandoffSendExecutor: Send + Sync {
    /// Performs the send and returns its bounded finding.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        handoff: &'a crate::coordination::AgentHandoffRecord,
        credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aHandoffFinding>;
}

/// What one workflow start established
/// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentWorkflowStartFinding {
    /// The derived `StartRun` was durably accepted by the child run's inbox:
    /// the invocation's one logical child now exists.
    Started,
    /// The child already existed and the derived `StartRun` deduplicated
    /// against its inbox or run state: adoption, not an error.
    Adopted,
    /// A child run exists that this invocation's identity does not own — a
    /// deduplication-key match under a foreign command id, or an existing run
    /// whose workflow type or definition version differs from what the record
    /// pinned. The dispatch layer normalizes every conflict onto
    /// [`crate::workflow_tool::AGENT_WORKFLOW_INVOCATION_CONFLICT_CODE`] —
    /// this code is detail folded into the failure message, so the executor
    /// may report any code it likes and the cell still settles `Conflicted`;
    /// recovery uses a new invocation, never this one.
    Conflict {
        /// Machine-readable detail code, preserved in the failure message.
        code: String,
        /// Human-readable detail.
        message: String,
    },
    /// Definitively refused without reaching the child: no retry can change
    /// the answer.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
}

/// Executes one workflow start inside a bounded dispatch attempt
/// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)): delivers
/// the derived, generation-free `StartRun` command —
/// [`crate::workflow_tool::workflow_start_command`] builds it verbatim from
/// the persisted record — to the child workflow run's own durable inbox.
///
/// The hosting application owes this executor: resolving the record's pinned
/// workflow type and definition version against its workflow registry,
/// delivering the command to the sharded child `AgentRunInbox` entity,
/// mapping acceptance to [`AgentWorkflowStartFinding::Started`] and duplicate
/// acceptance to [`AgentWorkflowStartFinding::Adopted`], driving accepted
/// `StartRun` entries into its workflow runner, and later relaying the
/// child's terminal outcome back as the parent's deduplicated
/// `RecordWorkflowResult` command. A deduplication-key match under a
/// different command id — or an existing run whose pinned fields disagree —
/// must return [`AgentWorkflowStartFinding::Conflict`], never adopt.
///
/// An `Err` from `execute` is a *retryable* attempt failure under the
/// effect's idempotent attempt bound; a finding is definitive. An absent
/// executor fails closed at `invoke`. The receipt is derived from the record,
/// never from the acceptance, so `Started` and `Adopted` produce
/// byte-identical outcomes apart from the adoption flag.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentWorkflowStartExecutor: Send + Sync {
    /// Performs the start and returns its bounded finding.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        invocation: &'a crate::workflow_tool::AgentWorkflowInvocationRecord,
        credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentWorkflowStartFinding>;
}

/// What one workflow-cancel attempt established
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentWorkflowCancelFinding {
    /// The derived `CancelRun` was durably accepted — or answered as a
    /// duplicate — by the child run's inbox: the request exists in the
    /// child's own durable record. Never proof its started internal effects
    /// stopped.
    Requested,
    /// The child was already terminal when the request arrived; its result
    /// relay carries — or already carried — the outcome.
    AlreadyFinished,
    /// Definitively refused without reaching the child: no retry can change
    /// the answer. The parent then waits for the child's natural terminal
    /// result.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
}

/// Executes one workflow cancel inside a bounded dispatch attempt
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)): delivers
/// the derived, generation-free `CancelRun` command —
/// [`crate::workflow_tool::workflow_cancel_command`] builds it verbatim from
/// the persisted record — to the child workflow run's own durable inbox.
///
/// The hosting application owes this executor, exactly as it owes the start's:
/// delivering the command to the sharded child `AgentRunInbox` entity, driving
/// the accepted `CancelRun` into its workflow runner's cancellation surface,
/// mapping acceptance and duplicate acceptance to
/// [`AgentWorkflowCancelFinding::Requested`], and still relaying the child's
/// terminal outcome — `Cancelled` or otherwise — back as the parent's
/// deduplicated `RecordWorkflowResult` command. Delivery is the whole claim:
/// the child's scheduler quiesces under its own durable cancellation record,
/// and its indeterminate internal effects stay in its own reconciliation.
///
/// An `Err` from `execute` is a *retryable* attempt failure under the
/// effect's idempotent attempt bound; a finding is definitive. An absent
/// executor fails closed at `invoke`.
///
/// The record the cancel carries is a copy of the run's cell, and a cell's
/// `input` is an inline `null` once its start was sent and its turn closed.
/// The cancel is identified by its other fields.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentWorkflowCancelExecutor: Send + Sync {
    /// Performs the cancel delivery and returns its bounded finding.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        invocation: &'a crate::workflow_tool::AgentWorkflowInvocationRecord,
        reason: &'a str,
        credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentWorkflowCancelFinding>;
}

/// What one claim-append attempt established
/// ([specification 8.5 and 13.4](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentClaimAppendFinding {
    /// The claim durably landed — or the derived operation replayed onto the
    /// original claim, which is the same logical write.
    Appended {
        /// The appended claim's stable id, as the store recorded it.
        claim: crate::identity::AgentCommunalClaimId,
    },
    /// Definitively refused without a durable write: no retry can change the
    /// answer.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
}

/// Executes one communal claim append inside a bounded dispatch attempt
/// ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// The graph-backed implementation lives beside the knowledge-graph store —
/// the dependency runs graph → agent, so this crate declares only the trait —
/// and derives the store's append operation id from the intent's external
/// idempotency key: stable across every attempt of a generation, so the
/// store's operation ledger answers a replay with the original claim. The
/// provenance it writes is the transition-stamped record riding on the
/// intent, never anything the executor invents.
///
/// An `Err` from `execute` is a *retryable* attempt failure under the
/// effect's idempotent attempt bound; a finding is definitive. An absent
/// executor fails closed at `invoke`.
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Once the retry budget is spent, the code of an
/// [`AgentDispatchError::Collaborator`] error also reaches the run's effect
/// record — and `EffectFailed`, when the failure ends the run — as the
/// failure's reason, bounded at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`.
pub trait AgentClaimAppendExecutor: Send + Sync {
    /// Performs the append and returns its bounded finding.
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        append: &'a crate::effect::AgentClaimAppendRequest,
        provenance: &'a crate::effect::AgentClaimAppendProvenance,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentClaimAppendFinding>;
}

/// The runtime-provided promotion executor: the session store in, the private
/// store out, every identity derived
/// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// A promoted memory's identity derives from the agent scope, the source
/// entry, and the kind; its operation id derives from the run scope, the
/// effect, the generation, and the entry. Within one generation every attempt
/// therefore upserts the same records — the store's operation ledger answers
/// replays with the original result — and a *second* promotion of the same
/// entry converges on the existing memory instead of duplicating or updating
/// it (session entries are immutable, so its content is already what the
/// promotion would write; and a withdrawn memory stays withdrawn).
pub struct SessionMemoryPromotionExecutor {
    session: Arc<dyn SessionMemoryStore>,
    private: Arc<dyn AgentPrivateMemoryStore>,
}

impl SessionMemoryPromotionExecutor {
    /// Wires the executor over the two stores it bridges.
    ///
    /// Prefer [`Self::for_memory`] wherever an
    /// [`crate::memory::AgentRunMemory`] exists: the
    /// store named here must be the same one retrieval resolves through, and
    /// naming it twice is a pairing nothing can check.
    #[must_use]
    pub fn new(
        session: Arc<dyn SessionMemoryStore>,
        private: Arc<dyn AgentPrivateMemoryStore>,
    ) -> Self {
        Self { session, private }
    }

    /// Wires the executor from one run-memory bundle, so promotions write the
    /// store retrieval resolves through.
    ///
    /// This is the pairing that matters and the one nothing can verify after
    /// the fact. An `Arc<dyn AgentPrivateMemoryStore>` carries no identity a
    /// wiring check could compare, so a deployment that hands promotion one
    /// store and retrieval another gets an agent whose every promoted memory
    /// is written where nothing reads it: each ranked identity resolves to
    /// `None`, the snapshot is byte-identical to one assembled from an empty
    /// ranking, and the only signal is `RetrievalReport::unverified` — the
    /// same counter a hostile retriever moves. Deriving both from one
    /// declaration removes the question instead of answering it.
    ///
    /// Answers `None` when the bundle names no private store at all, which is
    /// a deployment that does not promote.
    #[must_use]
    pub fn for_memory(memory: &crate::memory::AgentRunMemory) -> Option<Self> {
        Some(Self {
            session: Arc::clone(memory.session_handle()),
            private: Arc::clone(memory.private()?),
        })
    }

    /// The private store promotions are written to.
    ///
    /// The store retrieval resolves through must be this one; see
    /// [`Self::for_memory`], which is how a deployment guarantees it rather
    /// than asserting it.
    #[must_use]
    pub const fn private_store(&self) -> &Arc<dyn AgentPrivateMemoryStore> {
        &self.private
    }

    /// Reads the selected session entries in one bounded page.
    async fn read_selection(
        &self,
        scope: &AgentRunScope,
        promotion: &AgentMemoryPromotionRequest,
    ) -> AgentDispatchResult<Vec<SessionMemoryEntry>> {
        let from = promotion.from_sequence;
        let to = promotion.to_sequence;
        let count = usize::try_from(to.get().saturating_sub(from.get()).saturating_add(1))
            .map_err(|_| AgentDispatchError::Invocation {
                code: "memory-promotion-selection-invalid",
                message: "the promotion selection cannot be sized".to_string(),
            })?;
        let cursor = if from.get() <= 1 {
            SessionMemoryCursor::start()
        } else {
            SessionMemoryCursor::after(MemorySequence::new(from.get() - 1))
        }
        .with_limit(count);
        let page = self.session.read(scope, cursor).await.map_err(|error| {
            AgentDispatchError::Invocation {
                code: "memory-promotion-source-read-failed",
                message: error.to_string(),
            }
        })?;
        let entries: Vec<SessionMemoryEntry> = page
            .entries
            .into_iter()
            .filter(|entry| entry.sequence >= from && entry.sequence <= to)
            .collect();
        if entries.len() != count {
            // Retryable, deliberately: the run only commits a promotion for
            // sequences it has durably assigned, so a missing entry is an
            // outbox flush the settle pass has not landed yet — the next
            // attempt reads it.
            return Err(AgentDispatchError::Invocation {
                code: "memory-promotion-source-missing",
                message: format!(
                    "the selection {from}..={to} names {count} entries and the session store \
                     holds {}; the owed flush lands them before the next attempt",
                    entries.len()
                ),
            });
        }
        Ok(entries)
    }
}

/// Classifies a private-store write failure: a backend or encoding fault is a
/// retryable attempt failure; everything else — a stale revision, a withdrawn
/// or missing target, a validation bound, an erased operation — is definitive.
fn classify_promotion_error(error: &MemoryError) -> AgentMemoryPromotionOutcomeClass {
    match error {
        MemoryError::Backend { .. } | MemoryError::Encoding { .. } => {
            AgentMemoryPromotionOutcomeClass::Retryable
        }
        _ => AgentMemoryPromotionOutcomeClass::Definitive,
    }
}

/// How a private-store failure resolves an attempt.
enum AgentMemoryPromotionOutcomeClass {
    /// Retry under the attempt bound.
    Retryable,
    /// Settle the generation `Failed` under the error's stable code.
    Definitive,
}

impl AgentMemoryPromotionExecutor for SessionMemoryPromotionExecutor {
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        promotion: &'a AgentMemoryPromotionRequest,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentMemoryPromotionFinding> {
        Box::pin(async move {
            let window = self.read_selection(scope, promotion).await?;
            // The role filter applies to the durably read window. A window
            // that selects nothing is refused definitively rather than
            // succeeding silently with an empty receipt, and the selected
            // set is held to the same bound the window met at commit — it
            // cannot exceed it, and saying so here is what keeps that a
            // checked invariant rather than an inferred one.
            let entries: Vec<SessionMemoryEntry> = window
                .into_iter()
                .filter(|entry| promotion.selects_role(entry.role))
                .collect();
            if entries.is_empty() {
                return Ok(AgentMemoryPromotionFinding::Refused {
                    code: "memory-promotion-selection-empty".to_string(),
                    message: format!(
                        "the selection {}..={} holds no entry of the requested roles",
                        promotion.from_sequence, promotion.to_sequence
                    ),
                });
            }
            if entries.len() > AGENT_MEMORY_PROMOTION_MAX_ENTRIES {
                return Ok(AgentMemoryPromotionFinding::Refused {
                    code: "memory-promotion-selection-invalid".to_string(),
                    message: format!(
                        "the selection names {} entries; at most {} may be promoted at once",
                        entries.len(),
                        AGENT_MEMORY_PROMOTION_MAX_ENTRIES
                    ),
                });
            }
            let agent_scope = scope.agent_scope();
            let mut promoted = Vec::with_capacity(entries.len());

            if let Some(target) = &promotion.target {
                // Consolidation: update exactly one existing memory under
                // compare-and-set, from exactly one source entry (the run
                // transition enforced the shape).
                let entry = &entries[0];
                let operation_id = MemoryOperationId::derive(
                    scope,
                    format!("consolidate|{}|g{}", intent.effect_id, intent.generation),
                )
                .map_err(|error| AgentDispatchError::Invocation {
                    code: "memory-promotion-identity",
                    message: error.to_string(),
                })?;
                let current = self
                    .private
                    .get(&agent_scope, &target.memory_id, now)
                    .await
                    .map_err(|error| AgentDispatchError::Invocation {
                        code: "memory-promotion-target-read-failed",
                        message: error.to_string(),
                    })?;
                let Some(current) = current else {
                    return Ok(AgentMemoryPromotionFinding::Refused {
                        code: "memory-not-found".to_string(),
                        message: format!(
                            "the consolidation target {} does not exist in this scope",
                            target.memory_id
                        ),
                    });
                };
                let record = match consolidation_record(
                    scope,
                    intent,
                    promotion,
                    entry,
                    &current,
                    operation_id,
                    now,
                ) {
                    Ok(record) => record,
                    Err(error) => {
                        return Ok(AgentMemoryPromotionFinding::Refused {
                            code: error.code().to_string(),
                            message: error.to_string(),
                        })
                    }
                };
                match self
                    .private
                    .upsert(
                        &agent_scope,
                        &record,
                        PrivateMemoryExpectation::Revision(target.expected_revision),
                    )
                    .await
                {
                    Ok(stored) => promoted.push(AgentPromotedMemoryRef {
                        memory_id: stored.memory_id.clone(),
                        revision: stored.revision,
                        source_entry: entry.entry_id.clone(),
                    }),
                    Err(error) => match classify_promotion_error(&error) {
                        AgentMemoryPromotionOutcomeClass::Retryable => {
                            return Err(AgentDispatchError::Invocation {
                                code: "memory-promotion-write-failed",
                                message: error.to_string(),
                            })
                        }
                        AgentMemoryPromotionOutcomeClass::Definitive => {
                            return Ok(AgentMemoryPromotionFinding::Refused {
                                code: error.code().to_string(),
                                message: error.to_string(),
                            })
                        }
                    },
                }
                return Ok(AgentMemoryPromotionFinding::Promoted { promoted });
            }

            for entry in &entries {
                let memory_id = AgentPrivateMemoryId::derive_promoted(
                    &agent_scope,
                    &entry.entry_id,
                    promotion.kind,
                )
                .map_err(|error| AgentDispatchError::Invocation {
                    code: "memory-promotion-identity",
                    message: error.to_string(),
                })?;
                let operation_id = MemoryOperationId::derive(
                    scope,
                    format!(
                        "promote|{}|g{}|{}",
                        intent.effect_id, intent.generation, entry.entry_id
                    ),
                )
                .map_err(|error| AgentDispatchError::Invocation {
                    code: "memory-promotion-identity",
                    message: error.to_string(),
                })?;
                let record = match promotion_record(
                    scope,
                    intent,
                    promotion,
                    entry,
                    memory_id.clone(),
                    operation_id,
                    now,
                ) {
                    Ok(record) => record,
                    Err(error) => {
                        return Ok(AgentMemoryPromotionFinding::Refused {
                            code: error.code().to_string(),
                            message: error.to_string(),
                        })
                    }
                };
                match self
                    .private
                    .upsert(&agent_scope, &record, PrivateMemoryExpectation::Absent)
                    .await
                {
                    Ok(stored) => promoted.push(AgentPromotedMemoryRef {
                        memory_id: stored.memory_id.clone(),
                        revision: stored.revision,
                        source_entry: entry.entry_id.clone(),
                    }),
                    Err(MemoryError::AlreadyExists { .. }) => {
                        // Convergence: a distinct earlier promotion already
                        // wrote this entry's memory. Session entries are
                        // immutable, so the existing record is what this
                        // write would have produced; report it rather than
                        // duplicate or churn its revision. A withdrawn
                        // memory stays withdrawn the same way.
                        let existing = self
                            .private
                            .get(&agent_scope, &memory_id, now)
                            .await
                            .map_err(|error| AgentDispatchError::Invocation {
                                code: "memory-promotion-convergence-failed",
                                message: error.to_string(),
                            })?;
                        let Some(existing) = existing else {
                            // Deleted or expired between the refusal and the
                            // read: retry re-establishes the truth.
                            return Err(AgentDispatchError::Invocation {
                                code: "memory-promotion-convergence-failed",
                                message: format!(
                                    "memory {memory_id} vanished while converging; the next \
                                     attempt re-reads it"
                                ),
                            });
                        };
                        promoted.push(AgentPromotedMemoryRef {
                            memory_id: existing.memory_id.clone(),
                            revision: existing.revision,
                            source_entry: entry.entry_id.clone(),
                        });
                    }
                    Err(error) => match classify_promotion_error(&error) {
                        AgentMemoryPromotionOutcomeClass::Retryable => {
                            return Err(AgentDispatchError::Invocation {
                                code: "memory-promotion-write-failed",
                                message: error.to_string(),
                            })
                        }
                        AgentMemoryPromotionOutcomeClass::Definitive => {
                            return Ok(AgentMemoryPromotionFinding::Refused {
                                code: error.code().to_string(),
                                message: error.to_string(),
                            })
                        }
                    },
                }
            }

            Ok(AgentMemoryPromotionFinding::Promoted { promoted })
        })
    }
}

/// Builds the record one entry promotes into, provenance included.
fn promotion_record(
    scope: &AgentRunScope,
    intent: &AgentRunEffect,
    promotion: &AgentMemoryPromotionRequest,
    entry: &SessionMemoryEntry,
    memory_id: AgentPrivateMemoryId,
    operation_id: MemoryOperationId,
    now: AgentTimestampMillis,
) -> Result<AgentPrivateMemory, MemoryError> {
    let memory = AgentPrivateMemory::new(
        memory_id,
        operation_id,
        promotion.kind,
        entry.content.clone(),
        promotion.confidence_bps,
        entry.classification,
        now,
    )?
    .with_source(AgentPrivateMemorySource {
        run: Some(scope.run().clone()),
        effect: Some(intent.effect_id.clone()),
        entry: Some(entry.entry_id.clone()),
    });
    memory.validate()?;
    Ok(memory)
}

/// Builds the consolidated record: the target's identity and history, the
/// selected entry's content.
fn consolidation_record(
    scope: &AgentRunScope,
    intent: &AgentRunEffect,
    promotion: &AgentMemoryPromotionRequest,
    entry: &SessionMemoryEntry,
    current: &AgentPrivateMemory,
    operation_id: MemoryOperationId,
    now: AgentTimestampMillis,
) -> Result<AgentPrivateMemory, MemoryError> {
    let mut memory = AgentPrivateMemory::new(
        current.memory_id.clone(),
        operation_id,
        promotion.kind,
        entry.content.clone(),
        promotion.confidence_bps,
        entry.classification,
        current.created_at,
    )?
    .with_source(AgentPrivateMemorySource {
        run: Some(scope.run().clone()),
        effect: Some(intent.effect_id.clone()),
        entry: Some(entry.entry_id.clone()),
    })
    .with_retention(current.retention);
    memory.updated_at = now;
    memory.validate()?;
    Ok(memory)
}

/// Resolves a logical credential binding for one dispatch attempt
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// The resolver is consulted only after the attempt's durable `Started`, and
/// the resolved value is dropped with the attempt.
///
/// The effect handed over carries two time fields: `timeout_ms`, the attempt's
/// bound, and `deadline_at`, which the dispatcher stamps per attempt as the
/// attempt's start plus that bound and never persists. The bound is the one
/// the spec declared, but for an attempt a claim makes after its first: that
/// one is handed what is left of the bound, counted from the instant the
/// claim asked whether its lease covers the attempt (issue #171). A
/// resolver derives the lease it asks for from `deadline_at`; when both are
/// `None` the effect declared no bound, and a resolver may only ask for its
/// minimum lease — which is why a credential-bearing model call without a
/// timeout is refused at the authority.
///
/// # The error's code becomes durable state; its text does not
///
/// A failing resolution burns the attempt under the pipeline's
/// `credential-resolution-failed` and a detail the dispatcher authors itself.
/// An [`AgentDispatchError::Definitive`] refusal (a revoked binding, say)
/// also ends the generation on that attempt, whatever budget remains, and
/// marks the failure's reason definitive; any other error is retried under
/// the effect's budget.
/// The error's text is never persisted and never logged. Its **code** is: it
/// is written on the dispatcher's log line and, once the retry budget is
/// spent, recorded beside the pipeline code as the failure's reason, bounded
/// at `AGENT_FAILURE_REASON_CODE_MAX_LENGTH`. A code is a stable identifier
/// — `vault-unreachable`, `lease-too-short` — and MUST carry no credential,
/// argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
pub trait AgentEffectCredentialResolver: Send + Sync {
    /// Resolves the binding into an ephemeral in-memory credential.
    fn resolve<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        binding: &'a AgentCredentialBindingRef,
        effect: &'a AgentRunEffect,
    ) -> AgentDispatchFuture<'a, AgentEphemeralCredential>;
}

/// What a reconciliation protocol established about an ambiguous attempt.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AgentReconciliationFinding {
    /// The invocation happened; this is its authoritative outcome.
    Executed {
        /// The established outcome.
        outcome: Box<AgentRunEffectOutcome>,
    },
    /// The invocation provably never happened.
    NotExecuted,
    /// The protocol could not establish the outcome yet.
    Unknown,
}

/// Queries the authoritative outcome of an ambiguous `Reconcileable` attempt
/// ([specification 11.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// # The error text this returns becomes durable state
///
/// A failing attempt's error text is persisted — bounded to
/// [`AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`] — on the run's durable
/// outbox row and echoed onto the dispatcher fleet's index entry, where
/// every worker in the fleet can read it. Bounding is not sanitizing:
/// what the text *contains* is this implementation's contract, and it
/// MUST carry no credential, argument, or content material
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
pub trait AgentEffectReconciler: Send + Sync {
    /// Runs the named protocol against the external system of record.
    fn reconcile<'a>(
        &'a self,
        protocol: &'a AgentReconciliationProtocolRef,
        scope: &'a AgentRunScope,
        effect: &'a AgentRunEffect,
    ) -> AgentDispatchFuture<'a, AgentReconciliationFinding>;
}

/// What the authority decided about one dispatch attempt.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AgentDispatchDecision {
    /// The attempt is authorized under the carried grant.
    Granted(Box<AgentGrantedDispatch>),
    /// The attempt is refused; the effect stays undispatchable.
    Refused(AgentAuthorityRefusal),
}

/// Issues (or refuses) the dispatch grant one attempt needs, from the agent's
/// current durable authority state
/// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md),
/// [16](../../../docs/plans/rakka-agent/spec.md)).
///
/// The pipeline consults it before every attempt's durable `Started` — never
/// once per effect — which is what makes immediate revocation and grant
/// validity per-attempt facts rather than commit-time ones. There is no
/// permissive default: a pipeline cannot be constructed without an authority,
/// because a dispatcher that skips the check is exactly the universally
/// privileged worker [specification 16](../../../docs/plans/rakka-agent/spec.md)
/// forbids claiming isolation from.
///
/// All three methods are required. A wrapping authority that forgot to forward
/// [`Self::review_tool_response`] would silently drop the `ToolResponse`
/// evaluation point, so every implementation states what it does at that
/// boundary; [`accept_tool_response_unchanged`] is the one-line body for an
/// authority that evaluates no response chain, and a wrapper forwards to the
/// authority it wraps. An implementation without it does not build:
///
/// ```compile_fail,E0046
/// use rakka_agent::{
///     AgentDispatchAuthority, AgentDispatchDecision, AgentDispatchFuture, AgentRunEffect,
///     AgentRunScope, AgentRunState,
/// };
/// use rakka_agent_workflow::AgentTimestampMillis;
///
/// struct Gate;
///
/// impl AgentDispatchAuthority for Gate {
///     fn authorize<'a>(
///         &'a self,
///         _scope: &'a AgentRunScope,
///         _run: &'a AgentRunState,
///         _intent: &'a AgentRunEffect,
///         _attempt: u32,
///         _now: AgentTimestampMillis,
///     ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
///         unimplemented!()
///     }
///     // `review_tool_response` and `review_model_response` are missing: the impl is incomplete.
/// }
/// ```
pub trait AgentDispatchAuthority: Send + Sync {
    /// Authorizes one dispatch attempt of one effect intent, or refuses it.
    ///
    /// `attempt` is the 1-based attempt number the pipeline is about to make:
    /// a checkpoint grant's allowed use count is enforced against it, so a
    /// spent grant does not cover a retry
    /// ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
    fn authorize<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        run: &'a AgentRunState,
        intent: &'a AgentRunEffect,
        attempt: u32,
        now: rakka_agent_workflow::AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentDispatchDecision>;

    /// Reviews one executed tool's result at the `ToolResponse` boundary,
    /// before the pipeline delivers it
    /// ([`AgentToolAuthority::review_tool_response`]).
    ///
    /// Required, not defaulted: an authority that evaluates no response chain
    /// says so with [`accept_tool_response_unchanged`], and one that wraps
    /// another forwards to it — [`AgentEntityAuthority`] delegates to the tool
    /// authority it wraps. A defaulted accept would let a wrapper drop the
    /// boundary by omission.
    fn review_tool_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        tool: Option<&'a AgentToolId>,
        content: AgentTaskContent,
    ) -> AgentDispatchFuture<'a, AgentToolResponseDecision>;

    /// Reviews one model turn at the `ModelResponse` boundary, before the
    /// pipeline records it ([`AgentToolAuthority::review_model_response`]).
    ///
    /// Required, not defaulted, for the reason [`Self::review_tool_response`]
    /// is: an authority that evaluates no response chain says so with
    /// [`accept_model_response_unchanged`], and a wrapper forwards to the
    /// authority it wraps. A defaulted accept would let a wrapper drop the
    /// boundary by omission.
    fn review_model_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        turn: AgentModelTurn,
    ) -> AgentDispatchFuture<'a, AgentModelResponseDecision>;
}

/// The accept-unchanged body of
/// [`AgentDispatchAuthority::review_tool_response`]: the result is delivered
/// exactly as the tool produced it, with no transform and no report.
///
/// For an authority that evaluates no `ToolResponse` chain. A wrapping
/// authority does not use it — it forwards to the authority it wraps, or the
/// wrapped chain is silently dropped.
///
/// ```
/// use rakka_agent::{
///     accept_model_response_unchanged, accept_tool_response_unchanged, AgentDispatchAuthority,
///     AgentDispatchDecision, AgentDispatchFuture, AgentModelResponseDecision, AgentModelTurn,
///     AgentRunEffect, AgentRunScope, AgentRunState, AgentTaskContent, AgentToolId,
///     AgentToolResponseDecision,
/// };
/// use rakka_agent_workflow::AgentTimestampMillis;
///
/// struct Gate;
///
/// impl AgentDispatchAuthority for Gate {
///     fn authorize<'a>(
///         &'a self,
///         _scope: &'a AgentRunScope,
///         _run: &'a AgentRunState,
///         _intent: &'a AgentRunEffect,
///         _attempt: u32,
///         _now: AgentTimestampMillis,
///     ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
///         unimplemented!()
///     }
///
///     fn review_tool_response<'a>(
///         &'a self,
///         _scope: &'a AgentRunScope,
///         _intent: &'a AgentRunEffect,
///         _tool: Option<&'a AgentToolId>,
///         content: AgentTaskContent,
///     ) -> AgentDispatchFuture<'a, AgentToolResponseDecision> {
///         accept_tool_response_unchanged(content)
///     }
///
///     fn review_model_response<'a>(
///         &'a self,
///         _scope: &'a AgentRunScope,
///         _intent: &'a AgentRunEffect,
///         turn: AgentModelTurn,
///     ) -> AgentDispatchFuture<'a, AgentModelResponseDecision> {
///         accept_model_response_unchanged(turn)
///     }
/// }
/// ```
pub fn accept_tool_response_unchanged<'a>(
    content: AgentTaskContent,
) -> AgentDispatchFuture<'a, AgentToolResponseDecision> {
    Box::pin(async move {
        Ok(AgentToolResponseDecision::Accepted(Box::new(
            AgentToolResponseReview::unchanged(content),
        )))
    })
}

/// What the `ToolResponse` boundary decided about an executed tool's result.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AgentToolResponseDecision {
    /// The run receives the reviewed content.
    Accepted(Box<AgentToolResponseReview>),
    /// The result is refused: the effect fails under the refusal's code.
    Refused(AgentAuthorityRefusal),
}

/// What the `ModelResponse` boundary decided about a model turn.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AgentModelResponseDecision {
    /// The run records the reviewed turn.
    Accepted(Box<AgentModelResponseReview>),
    /// The turn is refused: the effect fails under the refusal's code.
    Refused(AgentAuthorityRefusal),
}

/// The accept-unchanged body of
/// [`AgentDispatchAuthority::review_model_response`]: the turn is recorded
/// exactly as the model produced it, with no transform and no report.
///
/// For an authority that evaluates no `ModelResponse` chain. A wrapping
/// authority does not use it — it forwards to the authority it wraps.
pub fn accept_model_response_unchanged<'a>(
    turn: AgentModelTurn,
) -> AgentDispatchFuture<'a, AgentModelResponseDecision> {
    Box::pin(async move {
        Ok(AgentModelResponseDecision::Accepted(Box::new(
            AgentModelResponseReview::unchanged(turn),
        )))
    })
}

/// Resolves the setup revision one run was created under, so the dispatch
/// gate can enforce the *right* setup for whichever run's ticket a fleet
/// worker happens to claim
/// ([specification 7.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// The claim batch is fleet-wide: one worker serves every run whose tickets
/// are due, so a setup fixed per authority instance would be enforced against
/// runs it does not govern — a false, terminal `setup-excludes-tool` refusal
/// for one run, and a silently skipped narrowing for another. Until runs
/// carry a durable setup reference of their own, this resolver is the seam a
/// deployment maps run scopes onto setups through; returning `None` means the
/// run was created under no setup.
pub trait AgentRunSetupResolver: Send + Sync {
    /// The setup revision the given run was created under, when any.
    fn setup_for(&self, scope: &AgentRunScope) -> Option<AgentSetupRevision>;
}

/// An [`AgentRunSetupResolver`] binding one setup to exactly one run.
struct SingleRunSetup {
    scope: AgentRunScope,
    setup: AgentSetupRevision,
}

impl AgentRunSetupResolver for SingleRunSetup {
    fn setup_for(&self, scope: &AgentRunScope) -> Option<AgentSetupRevision> {
        (scope == &self.scope).then(|| self.setup.clone())
    }
}

/// The [`AgentDispatchAuthority`] backed by the agent entity's durable state.
///
/// It reads the same record the [`crate::agent::AgentEntity`] transitions —
/// definition revision, current settings revision, lifecycle status — so a
/// suspension or an immediate-safety revocation accepted by the entity is
/// honored by the very next dispatch attempt, with the agent fully
/// passivated. The run's setup is resolved per claimed run through the
/// [`AgentRunSetupResolver`] until runs carry their setup reference; a
/// deployment that creates runs under setups wires the resolver that knows
/// which run got which.
pub struct AgentEntityAuthority<Agents>
where
    Agents: DurableStateStore<AgentEntityState>,
{
    agents: Agents,
    authority: AgentToolAuthority,
    schema_policy: AgentSchemaPolicy,
    setups: Option<Arc<dyn AgentRunSetupResolver>>,
}

impl<Agents> AgentEntityAuthority<Agents>
where
    Agents: DurableStateStore<AgentEntityState>,
{
    /// Creates an authority gate over the agent entity store.
    #[must_use]
    pub fn new(agents: Agents, authority: AgentToolAuthority) -> Self {
        Self {
            agents,
            authority,
            schema_policy: AgentSchemaPolicy::default(),
            setups: None,
        }
    }

    /// Uses an explicit schema-compatibility policy for the agent states it
    /// reads.
    #[must_use]
    pub const fn with_schema_policy(mut self, policy: AgentSchemaPolicy) -> Self {
        self.schema_policy = policy;
        self
    }

    /// Resolves run setups at dispatch through the given resolver
    /// ([specification 7.3](../../../docs/plans/rakka-agent/spec.md)).
    #[must_use]
    pub fn with_setup_resolver(mut self, setups: Arc<dyn AgentRunSetupResolver>) -> Self {
        self.setups = Some(setups);
        self
    }

    /// Enforces the given run setup at dispatch, for exactly the given run —
    /// never for the other runs a fleet worker's claim batch may carry.
    #[must_use]
    pub fn with_setup_for_run(self, scope: AgentRunScope, setup: AgentSetupRevision) -> Self {
        self.with_setup_resolver(Arc::new(SingleRunSetup { scope, setup }))
    }
}

impl<Agents> Debug for AgentEntityAuthority<Agents>
where
    Agents: DurableStateStore<AgentEntityState>,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentEntityAuthority")
            .field("agents", &self.agents.backend_name())
            .field("authority", &self.authority)
            .finish_non_exhaustive()
    }
}

impl<Agents> AgentDispatchAuthority for AgentEntityAuthority<Agents>
where
    Agents: DurableStateStore<AgentEntityState>,
{
    fn authorize<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        run: &'a AgentRunState,
        intent: &'a AgentRunEffect,
        attempt: u32,
        now: rakka_agent_workflow::AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
        Box::pin(async move {
            let agent_scope = AgentScope::new(scope.tenant().clone(), scope.agent().clone())?;
            let state = load_agent_entity_state(&self.agents, &agent_scope, &self.schema_policy)
                .await
                .map_err(agent_state_error)?;
            let Some(state) = state else {
                // No durable agent, no authority to dispatch under: fail
                // closed rather than inventing a permissive default.
                return Ok(AgentDispatchDecision::Refused(AgentAuthorityRefusal::of(
                    "agent-state-missing",
                    format!("no durable agent state exists for {agent_scope:?}"),
                )));
            };

            // The setup is a per-run fact: resolve it for the run this claim
            // belongs to, not for whichever run the authority happened to be
            // built beside.
            let setup = self
                .setups
                .as_ref()
                .and_then(|setups| setups.setup_for(scope));
            let mut context = AgentAuthorityContext::for_entity(&state);
            if let Some(setup) = &setup {
                context = context.with_setup(setup);
            }
            // A checkpoint-gated effect carries no grant until the run has
            // resolved its checkpoint; the run holds the digest-bound grant in
            // its own durable state, and the authority revalidates it against
            // the exact intent before dispatch
            // ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
            if let Some(grant) = run
                .loop_state()
                .and_then(|loop_state| loop_state.grant_for(intent))
            {
                context = context.with_checkpoint_grant(grant);
            }
            // The goal-scope envelope binds per attempt
            // ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)):
            // its environment narrowing and knowledge grant are read from the
            // run's own durable state, so a revised assignment reaches the
            // very next dispatch.
            if let Some(envelope) = run
                .loop_state()
                .and_then(|loop_state| loop_state.delegation_envelope())
            {
                context = context.with_delegation_envelope(envelope);
            }
            let task = run.run().map(AgentRun::task);
            let goal = run.loop_state().and_then(|loop_state| loop_state.goal());
            let decision = match self
                .authority
                .authorize(&context, scope, task, goal, intent, attempt, now)
            {
                Ok(granted) => AgentDispatchDecision::Granted(Box::new(granted)),
                Err(refusal) => AgentDispatchDecision::Refused(refusal),
            };
            Ok(decision)
        })
    }

    fn review_tool_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        tool: Option<&'a AgentToolId>,
        content: AgentTaskContent,
    ) -> AgentDispatchFuture<'a, AgentToolResponseDecision> {
        Box::pin(async move {
            Ok(
                match self.authority.review_tool_response(scope, tool, content) {
                    Ok(review) => AgentToolResponseDecision::Accepted(Box::new(review)),
                    Err(refusal) => AgentToolResponseDecision::Refused(refusal),
                },
            )
        })
    }

    fn review_model_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        turn: AgentModelTurn,
    ) -> AgentDispatchFuture<'a, AgentModelResponseDecision> {
        Box::pin(async move {
            Ok(match self.authority.review_model_response(scope, turn) {
                Ok(review) => AgentModelResponseDecision::Accepted(Box::new(review)),
                Err(refusal) => AgentModelResponseDecision::Refused(refusal),
            })
        })
    }
}

fn agent_state_error(error: AgentEntityError) -> AgentDispatchError {
    AgentDispatchError::Collaborator {
        code: error.code().to_string(),
        message: error.to_string(),
    }
}

/// The durable boundaries of one dispatch attempt, in order.
///
/// Each window sits between two durable writes, so killing a worker at one
/// leaves exactly the durable evidence a real crash leaves there. The probe
/// that observes them exists for fault injection; slice 1.14 extends the same
/// windows across the whole M1 suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentDispatchWindow {
    /// The claim is leased; durable `Started` has not been written.
    BeforeStarted,
    /// Durable `Started` is written; the target has not been invoked.
    AfterStarted,
    /// A credential has been resolved and is live in memory; the target has
    /// not been invoked.
    ///
    /// Reached only by an attempt whose intent names a credential binding —
    /// there is no window where a credential is live if none was resolved —
    /// so an armed probe that never fires here is telling the caller its
    /// intent carries no binding, not that the window is unreachable.
    CredentialResolved,
    /// The target committed; no receipt has been recorded anywhere.
    AfterInvocation,
    /// The run durably holds the result; the outbox row is not yet settled.
    AfterResultDelivery,
}

impl AgentDispatchWindow {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::BeforeStarted => "before-started",
            Self::AfterStarted => "after-started",
            Self::CredentialResolved => "credential-resolved",
            Self::AfterInvocation => "after-invocation",
            Self::AfterResultDelivery => "after-result-delivery",
        }
    }
}

/// Observes the durable boundaries of every dispatch attempt.
pub trait AgentDispatchProbe: Send + Sync {
    /// Returns false to kill the worker at this window: the pass abandons the
    /// attempt exactly where a crash would, leaving its lease to expire.
    fn survives(&self, window: AgentDispatchWindow) -> bool;
}

/// What one [`AgentRunEffectDispatcher::pump_run`] pass, or one of its halves
/// ([`AgentRunEffectDispatcher::register_run`],
/// [`AgentRunEffectDispatcher::claim_and_execute`]), did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AgentDispatchPass {
    /// Dispatch tickets registration inserted into the fleet index from the
    /// run's outbox, or changed there. A ticket already indexed exactly as
    /// the outbox describes it — a call in flight under a live lease — is not
    /// counted, and is not rewritten.
    pub registered: usize,
    /// Fleet claims taken.
    pub claimed: usize,
    /// External invocations performed.
    pub invoked: usize,
    /// Result commands durably delivered to run entities.
    pub delivered: usize,
    /// Tickets settled as cancelled without invocation.
    pub cancelled: usize,
    /// Generations this pass parked as indeterminate: the ones the run's
    /// record holds so on this pass's word. A generation the run settled
    /// another way first, or that another worker parked, is not counted
    /// (issue #297).
    ///
    /// It is never more than the parks this pass made, and can be fewer. Not
    /// counted: a park answered before the pass read the record back; one
    /// whose delivery failed after the run took it, or was answered as a
    /// duplicate for a ticket the pass held no claim on; one made for a
    /// finding that established nothing about a row another worker had
    /// finished; and a handoff send whose attempts ran out, which the run
    /// parks on.
    pub parked_indeterminate: usize,
    /// Attempts recorded as failed (retry scheduled or exhausted).
    pub failed_attempts: usize,
    /// Claims deferred by a transient refusal, spending nothing durable.
    pub deferred: usize,
    /// Due tickets this worker's claim filter refused, because they name an
    /// execution class it does not serve.
    ///
    /// Never a failure: the ticket stays claimable for a worker that serves
    /// the class. A value that stays non-zero across passes while work is due
    /// is the signal that *no* worker serves it.
    ///
    /// Complete over the due tickets rather than over the ones a pass had room
    /// to consider, so a busy fleet reports the same number an idle one would
    /// — which matters because a busy fleet is when an unservable class is
    /// most likely to be sitting behind work that keeps getting claimed.
    pub class_filtered: usize,
    /// Due tickets the claim left where they were because their target
    /// class, or their target, already had as many calls in flight as its
    /// limit allows ([`rakka_agent_workflow::AgentDispatchConcurrencyLimits`]).
    ///
    /// Never a failure: the ticket stays claimable. A value that stays
    /// non-zero while work is due says the limit, not the workers, is what
    /// bounds the fleet. A claimed ticket counts against its limit from the
    /// claim until it is settled or its lease lapses, so a batch's claimed
    /// and unstarted tickets count too.
    ///
    /// Not complete, unlike [`Self::class_filtered`]: the claim stops
    /// counting once its batch is full, so a pass that filled its batch can
    /// report zero with a class at its limit. Zero says the limit did not
    /// turn a ticket away before the batch filled, and nothing more.
    pub concurrency_limited: usize,
    /// Claims this pass ended with their ticket unsettled, mostly because
    /// they ran out of lease.
    ///
    /// One kind is a claim the pass took and did not start, because its
    /// lease had lapsed by the time the pass reached it. A pass renews the
    /// claims it holds every time it settles one, so that counts only when
    /// a single claim outlasted the lease and the pass went on.
    ///
    /// The other is a claim that stopped between two attempts (issue #171).
    /// A reconcileable effect's attempt that ends unknown and is found not
    /// executed is followed by another under the same claim, and that one
    /// is made only if the claim's lease is still active for the length of
    /// an attempt (the effect's `timeout_ms`; the instant itself when none
    /// is declared). A value that stays above zero says some effect's
    /// attempts together outlast the lease, and its budget is being spent
    /// over several claims. A pass counts at most one such claim, because its
    /// batch ends there. The claims behind it are not started: each whose
    /// lease still stands is given back, claimable at once, and none is
    /// counted here. They are in [`Self::claimed`] and in nothing else.
    ///
    /// Two more are counted with the second kind and end their batch the
    /// same way (issues #195 and #212). One is a claim whose lease had
    /// lapsed by the time the reconciler answered, during the answer or
    /// during the claim's own call before it: whatever the finding, it is
    /// not acted on, no attempt is made, burned or delivered, nothing is
    /// parked, and the claim that follows asks again. A value that stays
    /// above zero can say the reconciler answers slower than the lease: its
    /// findings are then never acted on, and the call waits, asked once by
    /// each claim. The other follows a finding of
    /// "not executed" about a failed attempt an earlier claim made, before
    /// the attempt that would follow, which is the claim's first. It reads
    /// the ticket's row again: a row still unfinished and no longer
    /// where the claim first read it was written meanwhile by a worker whose
    /// own lease had lapsed, and the claim makes no attempt beside that
    /// worker's. Such a claim can end with its own lease standing in full,
    /// so neither of these says an effect's attempts outlast the lease.
    ///
    /// One more is counted with them and ends its batch the same way (issues
    /// #196 and #207): a claim whose lease lapsed while the dispatch
    /// authority answered. Whatever the answer, a grant, a refusal
    /// definitive or transient, or an answer to the question asked before
    /// the reconciler after a failed attempt, it is not acted on: no attempt
    /// is made, no refusal is delivered, the reconciler is not asked, and
    /// the ticket is left to the claim that follows. A model call's policy
    /// conflict, which the dispatcher decides without asking the authority,
    /// is counted here too when the lease has lapsed before it is delivered.
    /// Such a claim used to end its pass in a `claim-fenced` error after a
    /// late grant or a late transient refusal; it ends here now, and the
    /// pass returns its report. A value that stays above zero can say the
    /// authority answers slower than the lease: its answers are then never
    /// acted on, grants included, and the run waits, spending nothing. Each
    /// late answer, finding and policy conflict also leaves a warning that
    /// names its effect and generation, which this count does not (issue
    /// #297).
    ///
    /// Nothing is written to the ticket of any of these as its claim ends:
    /// once the lease is over any worker can take it. A pass that ends in an
    /// error returns no report, and the claims it passed over are then
    /// counted nowhere.
    pub lapsed: usize,
    /// True when the probe killed the worker mid-pass.
    pub died: bool,
    /// The status of the run the pass was given, as the pass read it: `None`
    /// when that run has no record, and on a pass that reads no run.
    ///
    /// Read once, before the per-run half's look at the effects the run
    /// waits on, by [`AgentRunEffectDispatcher::register_run`] and
    /// [`AgentRunEffectDispatcher::pump_run`];
    /// [`AgentRunEffectDispatcher::claim_and_execute`] serves the fleet rather
    /// than one run and leaves it `None`. A terminal status is final. A
    /// non-terminal one can be a pass behind, because that look, the
    /// wind-down fence in it, and the claims a pump executes may each move
    /// the run after the read.
    pub run_status: Option<AgentRunStatus>,
}

/// How one claimed ticket was concluded.
enum ClaimConclusion {
    /// The attempt ran to a settled outbox row.
    Settled,
    /// The probe killed the worker; durable state is exactly as a crash
    /// leaves it.
    Died,
    /// The claim's lease had lapsed before the pass reached it. Nothing was
    /// started and nothing was written.
    Lapsed,
    /// The claim made an attempt that was found not executed, and could not
    /// make another in the time its lease covers (issue #171): the lease did
    /// not cover one, or the attempt's bound, counted from the instant the
    /// claim asked, was spent before the attempt could start. Or the
    /// reconciler answered once the claim's lease had lapsed, and the
    /// finding, whatever it was, was not acted on (issues #195 and #212).
    /// Or, before its first attempt, the ticket's row had been moved while
    /// the reconciler answered by a worker whose own lease had lapsed
    /// (issue #195). Or the dispatch authority answered once its lease had
    /// lapsed, and the answer, whatever it was, was not acted on (issues
    /// #196 and #207), or a model call's policy conflict was met on a lease
    /// that had lapsed. Its ticket is unsettled, and no settle renewed the
    /// claims its pass holds behind it.
    OutOfLease,
}

/// Whether an attempt bounded from `bound_from` has none of its bound left
/// at `now`. A claim's first attempt is bounded from its own start
/// (`bound_from` is `None`), and an effect with no `timeout_ms` has no
/// bound: neither is ever spent.
fn bound_is_spent(
    bound_from: Option<AgentTimestampMillis>,
    timeout_ms: Option<u64>,
    now: AgentTimestampMillis,
) -> bool {
    match (bound_from, timeout_ms) {
        (Some(bound_from), Some(timeout_ms)) => {
            now.as_millis() >= bound_from.as_millis().saturating_add(timeout_ms)
        }
        _ => false,
    }
}

/// How one step of a claim ended: with the claim concluded, or with another
/// attempt to make under it.
///
/// An attempt that may be made again is handed back to the function that
/// holds the claim ([`AgentRunEffectDispatcher::execute_claim`]), which makes
/// it. The functions that decide a retry do not call the next attempt
/// themselves: a reconcileable effect whose every attempt ends unknown and is
/// found not executed is re-invoked once for each attempt of its budget, and
/// calling would nest each inside the one before it, to a depth nothing
/// bounds (issue #165).
#[must_use = "an attempt handed back must be made, or the claim ends without a conclusion"]
enum ClaimStep {
    /// The claim is over.
    Concluded(ClaimConclusion),
    /// The budget permits another attempt and nothing forbids it: invoke
    /// under this claim, as attempt `attempt`.
    Invoke {
        /// The claim the attempt runs under.
        claim: AgentDispatchClaim,
        /// The attempt's number.
        attempt: u32,
        /// When the attempt's bound is counted from, for an attempt after
        /// the claim's first: the instant the claim asked whether its lease
        /// covers the attempt (issue #171). `None` for a claim's first
        /// attempt, whose bound is counted from its own start.
        bound_from: Option<AgentTimestampMillis>,
    },
}

/// What a claim learned from the dispatch authority
/// ([`AgentRunEffectDispatcher::authorize_attempt`], issue #207).
enum Authorized {
    /// The authority answered while the claim's lease was still current.
    Answered {
        /// The authority's decision.
        decision: AgentDispatchDecision,
        /// The instant the authority was asked, which a grant is validated
        /// against.
        asked_at: AgentTimestampMillis,
    },
    /// The claim's lease lapsed while the authority answered: the answer is
    /// not acted on, and the claim ends out of lease.
    OutOfLease,
}

/// What [`AgentRunEffectDispatcher::read_claim`] found of a claim's ticket.
enum ClaimRead {
    /// The claim is over, with nothing to attempt.
    Concluded(ClaimConclusion),
    /// The ticket's row is unfinished and the ticket's own, under an intent
    /// the run still waits on.
    Live {
        /// The claim.
        claim: AgentDispatchClaim,
        /// The ticket's row, as read.
        row: Box<OutboxEntry>,
        /// The run's intent for the ticket.
        intent: Box<AgentRunEffect>,
        /// The run's state the intent was read from.
        run_state: Box<AgentRunState>,
        /// Whether the run is winding down.
        winding_down: bool,
    },
}

/// How a park ends its claim's ticket.
enum ParkedTicket {
    /// The outbox row and the fleet entry, as every park but one does.
    BothLayers,
    /// The fleet entry alone: the outbox row is gone, and nothing is written
    /// to it.
    FleetOnly,
    /// The outbox row and the fleet entry, under the missing row's code:
    /// the row is one the run put back in the lost row's place
    /// ([`AgentRunEffectDispatcher::conclude_on_replaced_row`]).
    ReplacedRow,
}

/// The durable effect dispatcher for agent runs.
///
/// It composes the run's agent-workflow outbox (the dispatch tickets), the
/// dispatcher fleet (leases and fencing), the model adapter and tool executor
/// (the bounded external I/O), the credential resolver (dispatch-time
/// resolution only), the reconciler (the `Reconcileable` protocol), and the
/// result delivery back to the owning run entity.
///
/// The pipeline holds no state of its own beyond the durable stores it reads;
/// killing it at any point and building a new one is recovery, not repair.
pub struct AgentRunEffectDispatcher<Flow, Fleet, Runs, Clock>
where
    Flow: DurableStateStore<WorkflowState>,
    Fleet: DurableStateStore<AgentDispatcherFleetState>,
    Runs: DurableStateStore<AgentRunState>,
    Clock: WorkflowClock,
{
    worker_id: AgentDispatcherWorkerId,
    workflow_store: Flow,
    fleet_store: Fleet,
    fleet: AgentDispatcherFleet<Fleet, Clock>,
    fleet_settings: AgentDispatcherFleetSettings,
    claim_filter: rakka_agent_workflow::AgentDispatchClaimFilter,
    fleet_write_pause: rakka_agent_workflow::AgentFleetWritePause,
    runs: Runs,
    clock: Clock,
    schema_policy: AgentSchemaPolicy,
    retry_backoff_ms: u64,
    model: Arc<dyn AgentModelAdapter>,
    tools: Arc<dyn AgentDispatchToolExecutor>,
    authority: Arc<dyn AgentDispatchAuthority>,
    credentials: Option<Arc<dyn AgentEffectCredentialResolver>>,
    reconciler: Option<Arc<dyn AgentEffectReconciler>>,
    compensations: Option<Arc<dyn AgentCompensationExecutor>>,
    memory_promotions: Option<Arc<dyn AgentMemoryPromotionExecutor>>,
    goal_evaluations: Option<Arc<dyn AgentGoalEvaluationExecutor>>,
    a2a_sends: Option<Arc<dyn AgentA2aSendExecutor>>,
    a2a_handoffs: Option<Arc<dyn AgentA2aHandoffSendExecutor>>,
    workflow_starts: Option<Arc<dyn AgentWorkflowStartExecutor>>,
    workflow_cancels: Option<Arc<dyn AgentWorkflowCancelExecutor>>,
    claim_appends: Option<Arc<dyn AgentClaimAppendExecutor>>,
    delivery: Arc<dyn AgentRunResultDelivery>,
    probe: Option<Arc<dyn AgentDispatchProbe>>,
    segments: Option<Arc<dyn crate::observability::AgentSegmentSink>>,
    metrics: Arc<dyn MetricsRecorder>,
}

impl<Flow, Fleet, Runs, Clock> AgentRunEffectDispatcher<Flow, Fleet, Runs, Clock>
where
    Flow: DurableStateStore<WorkflowState>,
    Fleet: DurableStateStore<AgentDispatcherFleetState>,
    Runs: DurableStateStore<AgentRunState>,
    Clock: WorkflowClock,
{
    /// Creates a dispatcher worker over the durable stores it reads.
    ///
    /// The authority is a required collaborator, not an option: every attempt
    /// is authorized against it before durable `Started`
    /// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md)), and a
    /// pipeline that could skip that check would be the universally
    /// privileged worker [specification 16](../../../docs/plans/rakka-agent/spec.md)
    /// forbids.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        worker_id: AgentDispatcherWorkerId,
        workflow_store: Flow,
        fleet_store: Fleet,
        runs: Runs,
        clock: Clock,
        model: Arc<dyn AgentModelAdapter>,
        tools: Arc<dyn AgentDispatchToolExecutor>,
        authority: Arc<dyn AgentDispatchAuthority>,
        delivery: Arc<dyn AgentRunResultDelivery>,
    ) -> Self {
        let fleet_settings = AgentDispatcherFleetSettings::default();
        let claim_filter = rakka_agent_workflow::AgentDispatchClaimFilter::any();
        let fleet = AgentDispatcherFleet::with_clock_and_metrics(
            fleet_store.clone(),
            rakka_agent_workflow::agent_dispatcher_fleet_persistence_id(),
            fleet_settings.clone(),
            clock.clone(),
            Arc::new(rakka_core::NoopMetricsRecorder),
        )
        .with_claim_filter(claim_filter.clone());
        Self {
            worker_id,
            workflow_store,
            fleet_store,
            fleet,
            fleet_settings,
            claim_filter,
            fleet_write_pause: rakka_agent_workflow::AgentFleetWritePause::default(),
            runs,
            clock,
            schema_policy: AgentSchemaPolicy::default(),
            retry_backoff_ms: 0,
            model,
            tools,
            authority,
            credentials: None,
            reconciler: None,
            compensations: None,
            memory_promotions: None,
            goal_evaluations: None,
            a2a_sends: None,
            a2a_handoffs: None,
            workflow_starts: None,
            workflow_cancels: None,
            claim_appends: None,
            delivery,
            probe: None,
            segments: None,
            metrics: Arc::new(NoopMetricsRecorder),
        }
    }

    /// Uses explicit fleet settings (lease duration, batch size, concurrency).
    #[must_use]
    pub fn with_fleet_settings(mut self, settings: AgentDispatcherFleetSettings) -> Self {
        self.fleet_settings = settings;
        self.rebuild_fleet();
        self
    }

    /// Serves only the execution classes this worker is trusted for.
    ///
    /// A ticket whose intent names a class outside this set is never *claimed*
    /// by this worker — it stays claimable for one that serves it. That is the
    /// whole routing mechanism, and it needs no durable schema change: the
    /// intent's [`crate::definition::AgentExecutionPolicyRef`] already rides the
    /// dispatch ticket's target attributes and into the fleet index
    /// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Filtering at the claim, rather than refusing after it, is what makes a
    /// heterogeneous fleet correct. A worker that claimed first and refused
    /// afterwards would hold the lease while it did so — starving the worker
    /// that can actually run the effect — and its refusal would settle the
    /// effect as *failed*, permanently killing work merely because the wrong
    /// worker won a race.
    ///
    /// A worker with no declared classes serves everything: the pre-existing
    /// behaviour, and the right default for a homogeneous fleet. Unclassified
    /// intents stay claimable by every worker; refusing *those* is a policy
    /// decision belonging to
    /// [`crate::tools::AgentToolAuthority::with_required_execution_policy`],
    /// not to the fleet.
    ///
    /// The authority's own `execution-policy-unroutable` check remains the
    /// backstop for a ticket retagged between claim and grant.
    #[must_use]
    pub fn with_execution_classes(
        mut self,
        classes: impl IntoIterator<Item = crate::definition::AgentExecutionPolicyRef>,
    ) -> Self {
        self.claim_filter = rakka_agent_workflow::AgentDispatchClaimFilter::by_target_attribute(
            crate::effect::ATTR_AGENT_EFFECT_EXECUTION_POLICY,
            classes.into_iter().map(|class| class.as_str().to_string()),
        );
        self.rebuild_fleet();
        self
    }

    /// Rebuilds the fleet handle from the settings, the filter and the
    /// metrics recorder this worker currently holds.
    ///
    /// Every builder that changes one of the three routes through here so
    /// none discards another's configuration — which the independent
    /// constructions they used to perform did, silently, depending on call
    /// order.
    fn rebuild_fleet(&mut self) {
        self.fleet = AgentDispatcherFleet::with_clock_and_metrics(
            self.fleet_store.clone(),
            rakka_agent_workflow::agent_dispatcher_fleet_persistence_id(),
            self.fleet_settings.clone(),
            self.clock.clone(),
            self.metrics.clone(),
        )
        .with_claim_filter(self.claim_filter.clone())
        .with_write_pause(self.fleet_write_pause.clone());
    }

    /// Replaces how this dispatcher's fleet waits before it makes a lost
    /// write to the fleet record again
    /// ([`rakka_agent_workflow::AgentFleetWritePause`]).
    ///
    /// A registration, a claim or a settle that loses its compare-and-set
    /// is made again, and most re-applications wait a short random time
    /// first: under 70 ms in all for one write. The default wait is a
    /// thread that sleeps, which needs no runtime and no timer. An
    /// application replaces it to wait on its runtime's timer or in a
    /// simulated time of its own; a wait that ends at once turns the
    /// waiting off. The fleet never waits on its own clock.
    #[must_use]
    pub fn with_fleet_write_pause(
        mut self,
        pause: rakka_agent_workflow::AgentFleetWritePause,
    ) -> Self {
        self.fleet_write_pause = pause;
        self.rebuild_fleet();
        self
    }

    /// Uses an explicit schema-compatibility policy for the run states it
    /// reads.
    #[must_use]
    pub const fn with_schema_policy(mut self, policy: AgentSchemaPolicy) -> Self {
        self.schema_policy = policy;
        self
    }

    /// Resolves credential bindings through the given resolver.
    #[must_use]
    pub fn with_credential_resolver(
        mut self,
        resolver: Arc<dyn AgentEffectCredentialResolver>,
    ) -> Self {
        self.credentials = Some(resolver);
        self
    }

    /// Reconciles `Reconcileable` effects through the given protocol runner.
    #[must_use]
    pub fn with_reconciler(mut self, reconciler: Arc<dyn AgentEffectReconciler>) -> Self {
        self.reconciler = Some(reconciler);
        self
    }

    /// Executes operator-scheduled compensation effects through the given
    /// application-owned executor
    /// ([specification 12.5](../../../docs/plans/rakka-agent/spec.md)). Without
    /// one, a compensation dispatch fails closed with a stable code.
    #[must_use]
    pub fn with_compensation_executor(
        mut self,
        compensations: Arc<dyn AgentCompensationExecutor>,
    ) -> Self {
        self.compensations = Some(compensations);
        self
    }

    /// Executes memory-promotion effects through the given executor
    /// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)) —
    /// usually a [`SessionMemoryPromotionExecutor`] over the deployment's
    /// session and private stores. Without one, a promotion dispatch fails
    /// closed with a stable code.
    #[must_use]
    pub fn with_memory_promotion_executor(
        mut self,
        memory_promotions: Arc<dyn AgentMemoryPromotionExecutor>,
    ) -> Self {
        self.memory_promotions = Some(memory_promotions);
        self
    }

    /// Executes goal-evaluation effects through the given application-owned
    /// executor ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
    /// Without one, an evaluation dispatch fails closed with a stable code —
    /// except human review, whose effect-bound approval grant is its verdict.
    #[must_use]
    pub fn with_goal_evaluation_executor(
        mut self,
        goal_evaluations: Arc<dyn AgentGoalEvaluationExecutor>,
    ) -> Self {
        self.goal_evaluations = Some(goal_evaluations);
        self
    }

    /// Executes outbound A2A sends through the given executor
    /// ([specification 14.4](../../../docs/plans/rakka-agent/spec.md)) —
    /// usually `rakka-a2a`'s in-process delegation-send executor over the
    /// deployment's agents surface. Without one, a send dispatch fails
    /// closed with a stable code.
    #[must_use]
    pub fn with_a2a_send_executor(mut self, a2a_sends: Arc<dyn AgentA2aSendExecutor>) -> Self {
        self.a2a_sends = Some(a2a_sends);
        self
    }

    /// Executes outbound handoff sends through the given executor
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)) —
    /// usually `rakka-a2a`'s in-process handoff-send executor over the
    /// deployment's agents surface. Without one, a handoff dispatch fails
    /// closed with a stable code.
    #[must_use]
    pub fn with_a2a_handoff_executor(
        mut self,
        a2a_handoffs: Arc<dyn AgentA2aHandoffSendExecutor>,
    ) -> Self {
        self.a2a_handoffs = Some(a2a_handoffs);
        self
    }

    /// Executes workflow starts through the given executor
    /// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)) — the
    /// application-owned bridge that delivers the derived `StartRun` to the
    /// child workflow run's inbox. Without one, a workflow start dispatch
    /// fails closed with a stable code.
    #[must_use]
    pub fn with_workflow_start_executor(
        mut self,
        workflow_starts: Arc<dyn AgentWorkflowStartExecutor>,
    ) -> Self {
        self.workflow_starts = Some(workflow_starts);
        self
    }

    /// Executes workflow cancels through the given executor
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)) — the
    /// application-owned bridge that delivers the derived `CancelRun` to the
    /// child workflow run's inbox. Without one, a workflow cancel dispatch
    /// fails closed with a stable code and the parent waits for the child's
    /// natural terminal result.
    #[must_use]
    pub fn with_workflow_cancel_executor(
        mut self,
        workflow_cancels: Arc<dyn AgentWorkflowCancelExecutor>,
    ) -> Self {
        self.workflow_cancels = Some(workflow_cancels);
        self
    }

    /// Executes communal claim appends through the given executor
    /// ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)) — the
    /// graph-backed bridge the application wires. Without one, a claim
    /// append dispatch fails closed with a stable code.
    #[must_use]
    pub fn with_claim_append_executor(
        mut self,
        claim_appends: Arc<dyn AgentClaimAppendExecutor>,
    ) -> Self {
        self.claim_appends = Some(claim_appends);
        self
    }

    /// Observes (and, in tests, kills) the worker at each durable boundary.
    #[must_use]
    pub fn with_probe(mut self, probe: Arc<dyn AgentDispatchProbe>) -> Self {
        self.probe = Some(probe);
        self
    }

    /// Closes the dispatcher's bounded operation segments into `sink`
    /// ([specification 17.6](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The dispatcher is where the external world is actually touched — the
    /// provider call, the tool call, the peer send — and it is the only
    /// vantage point from which those latencies are visible. A run entity
    /// sees the effect's durable acceptance and its durable result and
    /// nothing in between, so a segment for the attempt itself can only be
    /// closed here.
    ///
    /// Segments are closed on the worker holding the lease, after the durable
    /// write that makes the attempt real, and never block or fail it.
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn crate::observability::AgentSegmentSink>) -> Self {
        self.segments = Some(sink);
        self
    }

    /// Records the dispatcher's own metrics
    /// ([`crate::observability::METRIC_AGENT_DISPATCH_WRITE_RETRIES`]) and
    /// its fleet's into `metrics`. Without it they are recorded nowhere.
    ///
    /// The fleet's are the counter
    /// [`rakka_agent_workflow::METRIC_AGENT_DISPATCHER_FLEET`] and the gauges
    /// [`rakka_agent_workflow::METRIC_AGENT_DISPATCHER_IN_FLIGHT`],
    /// [`rakka_agent_workflow::METRIC_AGENT_DISPATCHER_BACKLOG`] and
    /// [`rakka_agent_workflow::METRIC_AGENT_DISPATCHER_ENTRIES`]. The last is
    /// the fleet record's entry count by status: the series that shows the
    /// record growing when nothing calls [`Self::prune_fleet`]. None of them
    /// carries a run, effect, tenant or worker id.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self.rebuild_fleet();
        self
    }

    /// Removes the finished entries of this dispatcher's fleet record that
    /// finished before `before`.
    ///
    /// The fleet record is one durable record per database that every
    /// dispatcher reads and writes whole, and nothing else removes an entry
    /// from it: without a prune it holds one entry for every effect the
    /// deployment ever dispatched. An application calls this on its own
    /// schedule, with its own horizon. It is
    /// [`AgentDispatcherFleet::prune_terminal`] and nothing more, so an
    /// operator command that holds only the fleet store can call that
    /// directly.
    ///
    /// It is safe while other dispatchers run and at any horizon: only an
    /// entry that is `Completed`, `Exhausted` or `Cancelled` is removed, an
    /// entry is finished only after its outbox row is, and a settle that
    /// loses its write to the prune reads the record again and re-applies.
    /// What goes with an entry is its `last_error_code`, the only durable
    /// copy of a cancelled ticket's settle reason.
    ///
    /// # Errors
    ///
    /// The fleet store's error, or `revision-conflict` when the prune lost
    /// its write more times than it re-applies.
    pub async fn prune_fleet(
        &mut self,
        before: AgentTimestampMillis,
    ) -> AgentDispatchResult<rakka_agent_workflow::AgentDispatcherPrune> {
        Ok(self.fleet.prune_terminal(before).await?)
    }

    /// Closes one segment into the wired sink, attaching the run's identity
    /// and the trace context the effect carried across the durable boundary.
    fn close_segment(
        &self,
        scope: &AgentRunScope,
        telemetry: &AgentTelemetryContext,
        segment: crate::observability::AgentTelemetrySegment,
    ) {
        let Some(sink) = self.segments.as_ref() else {
            return;
        };
        sink.record(
            &segment
                .identity(crate::observability::AgentSegmentIdentity::of_run(scope))
                .telemetry(telemetry.clone()),
        );
    }

    /// The sink runs served by this pipeline should flush through.
    #[must_use]
    pub fn sink(&self) -> WorkflowAgentRunEffectSink<Flow, Clock> {
        WorkflowAgentRunEffectSink::new(self.workflow_store.clone(), self.clock.clone())
            .with_retry_backoff_ms(self.retry_backoff_ms)
    }

    fn inbox(&self, scope: &AgentRunScope) -> AgentRunInbox<Flow, Clock> {
        AgentRunInbox::with_clock(
            workflow_run_id(scope),
            self.workflow_store.clone(),
            self.clock.clone(),
        )
    }

    /// Applies one of the dispatcher's own writes to a run's inbox store,
    /// re-reading and re-applying it when it loses the store's
    /// compare-and-set.
    ///
    /// The store has a second writer in production — anything that schedules
    /// an effect into a live run — so a write the dispatcher computed from
    /// the record it just recovered can meet a revision that moved
    /// microseconds later. Re-applying the same write against that stale
    /// revision would lose again by construction, so every attempt recovers
    /// first and the substrate recomputes the write from the record it is
    /// applied to. A write that loses [`INBOX_WRITE_REAPPLICATIONS`] more
    /// times fails the pass exactly as an unretried one did, and the claim's
    /// lease carries the ticket: this is a convergence aid, never the fence.
    ///
    /// Only a lost compare-and-set is retried, recognized by its stable code
    /// (`revision-conflict`) rather than by the error's shape, so it is
    /// caught under whichever wrapper carries it. A store outage, a codec
    /// fault, or an unrecovered record is a different answer, and asking
    /// again would only ask it again. Each re-application counts once on
    /// [`crate::observability::METRIC_AGENT_DISPATCH_WRITE_RETRIES`].
    ///
    /// Answers the substrate's telemetry event, where the write produces one.
    async fn write_outbox(
        &self,
        scope: &AgentRunScope,
        message_id: &OutboxMessageId,
        write: InboxWrite<'_>,
    ) -> AgentDispatchResult<Option<WorkflowTelemetryEvent>> {
        match self.apply_outbox(scope, message_id, write, false).await? {
            OutboxWritten::Applied(event) => Ok(event),
            OutboxWritten::RowFinished(_) => {
                unreachable!("only a settle write and the mark look at the row before they write")
            }
        }
    }

    /// Records how a claim's attempt ended at the run's outbox: one of
    /// [`InboxWrite::Succeeded`], [`InboxWrite::Failed`] and
    /// [`InboxWrite::Exhausted`]. It is [`Self::write_outbox`] with one
    /// difference: **it never rewrites a finished row.**
    ///
    /// The substrate sets the row's status whatever it held. A call that
    /// outlives its lease is still running when another worker takes the
    /// ticket over and finishes it, and when that call finally answers, its
    /// worker comes here with a failure for a row that already says
    /// `Dispatched`. Written, that failure would make a finished row due
    /// again. So the row is looked at in the same read the write is computed
    /// from, and a row that is `Dispatched`, `Exhausted` or `Cancelled` is
    /// left exactly as it is. The check and the write share the inbox
    /// record's revision, so nothing can finish the row between them.
    ///
    /// Answers the substrate's event when the write was applied, and the row
    /// as it stands when it was already finished. The caller of the second
    /// goes to [`Self::conclude_on_finished_row`].
    ///
    /// A row that is not finished is written as before, whoever holds the
    /// claim: fencing every outbox write on the claim is a larger change.
    async fn settle_outbox(
        &self,
        scope: &AgentRunScope,
        message_id: &OutboxMessageId,
        write: InboxWrite<'_>,
    ) -> AgentDispatchResult<Result<WorkflowTelemetryEvent, Box<OutboxEntry>>> {
        debug_assert!(
            matches!(
                write,
                InboxWrite::Succeeded | InboxWrite::Failed { .. } | InboxWrite::Exhausted { .. }
            ),
            "a settle write is a success, a failure or an exhaustion"
        );
        match self.apply_outbox(scope, message_id, write, true).await? {
            OutboxWritten::Applied(event) => {
                Ok(Ok(event.expect("a settle write answers its event")))
            }
            OutboxWritten::RowFinished(row) => Ok(Err(row)),
        }
    }

    /// The durable `Started` mark: the row turns `Dispatching` before any
    /// external call. Like a settle write, **it never rewrites a finished
    /// row** (issue #134).
    ///
    /// The substrate sets the row's status whatever it held, so a mark
    /// written over a row that is `Dispatched`, `Exhausted` or `Cancelled`
    /// makes finished work startable again, and the invocation that follows
    /// the mark is one more than the ticket allows. The row is looked at in
    /// the same read the mark is computed from, so nothing can finish it
    /// between the look and the write.
    ///
    /// Answers the row as it stands when it was already finished. The
    /// caller goes to [`Self::conclude_on_untold_row`].
    async fn mark_dispatching(
        &self,
        scope: &AgentRunScope,
        message_id: &OutboxMessageId,
    ) -> AgentDispatchResult<Result<(), Box<OutboxEntry>>> {
        match self
            .apply_outbox(scope, message_id, InboxWrite::Dispatching, true)
            .await?
        {
            OutboxWritten::Applied(_) => Ok(Ok(())),
            OutboxWritten::RowFinished(row) => Ok(Err(row)),
        }
    }

    /// The one loop behind [`Self::write_outbox`], [`Self::settle_outbox`]
    /// and [`Self::mark_dispatching`]. `keep_finished_row` is the check the
    /// last two make.
    async fn apply_outbox(
        &self,
        scope: &AgentRunScope,
        message_id: &OutboxMessageId,
        write: InboxWrite<'_>,
        keep_finished_row: bool,
    ) -> AgentDispatchResult<OutboxWritten> {
        let mut reapplied = 0;
        loop {
            let mut inbox = self.inbox(scope);
            inbox.recover().await?;
            if keep_finished_row {
                let finished = inbox
                    .inner()
                    .state()
                    .map_err(AgentInboxError::from)?
                    .outbox_entry(message_id)
                    .filter(|row| {
                        matches!(
                            row.status(),
                            OutboxStatus::Dispatched
                                | OutboxStatus::Exhausted
                                | OutboxStatus::Cancelled
                        )
                    })
                    .cloned();
                if let Some(row) = finished {
                    return Ok(OutboxWritten::RowFinished(Box::new(row)));
                }
            }
            let written = match &write {
                InboxWrite::Scheduled(command) => inbox
                    .inner_mut()
                    .schedule_outbox((*command).clone())
                    .await
                    .map(|_| None),
                InboxWrite::Dispatching => inbox
                    .inner_mut()
                    .mark_outbox_dispatching(message_id)
                    .await
                    .map(|_| None),
                InboxWrite::Succeeded => inbox
                    .inner_mut()
                    .record_outbox_success(message_id)
                    .await
                    .map(Some),
                InboxWrite::Failed { line, timed_out } => inbox
                    .inner_mut()
                    .record_outbox_failure(message_id, *line, *timed_out)
                    .await
                    .map(Some),
                InboxWrite::Exhausted { line } => inbox
                    .inner_mut()
                    .record_outbox_exhausted(message_id, *line)
                    .await
                    .map(Some),
                InboxWrite::Cancelled { reason } => {
                    inbox
                        .inner_mut()
                        .record_outbox_cancelled(message_id, *reason)
                        .await
                }
                InboxWrite::CancelledFenced { line, reason } => {
                    let in_flight = inbox
                        .inner()
                        .state()
                        .map_err(AgentInboxError::from)?
                        .outbox_entry(message_id)
                        .is_some_and(|row| row.status() == OutboxStatus::Dispatching);
                    if in_flight {
                        inbox
                            .inner_mut()
                            .record_outbox_cancelled_in_flight(message_id, *line)
                            .await
                    } else {
                        inbox
                            .inner_mut()
                            .record_outbox_cancelled(message_id, *reason)
                            .await
                    }
                }
            };
            match written.map_err(AgentInboxError::from) {
                Err(error)
                    if error.code() == "revision-conflict"
                        && reapplied < INBOX_WRITE_REAPPLICATIONS =>
                {
                    reapplied += 1;
                    record_agent_domain_counter(
                        self.metrics.as_ref(),
                        crate::observability::METRIC_AGENT_DISPATCH_WRITE_RETRIES,
                        1,
                        &[("operation", write.operation())],
                    )
                    .ok();
                }
                written => return Ok(OutboxWritten::Applied(written?)),
            }
        }
    }

    /// Ends a claim whose outbox row was already finished when this worker
    /// came to settle it ([`Self::settle_outbox`]).
    ///
    /// The claim is over, and this worker writes nothing more to the outbox.
    /// What is left is the fleet entry, which is brought in line with the
    /// row if this worker's claim is still current, and, in one case, the
    /// run.
    ///
    /// **A worker whose lease lapsed** is how a row usually comes to be
    /// finished under it: another worker took the ticket over and finished
    /// it. The fleet answers that worker `claim-fenced`, which is the
    /// expected answer here and not a failure of the pass. It delivers
    /// nothing: the worker that holds the claim owns the outcome.
    ///
    /// **A worker that still holds the claim** can find its row exhausted
    /// too, and then it is the one the run must hear from. A late worker's
    /// failure is written to a row that is not finished yet, and that worker
    /// is fenced at the fleet before it delivers anything. So the row is
    /// `Exhausted`, nobody has told the run, and once the fleet entry
    /// follows the row nothing will ever claim the ticket again. `owed` is
    /// what this worker would have told the run had its own failure spent
    /// the row; it is delivered when, and only when, the claim was still
    /// current and the row is `Exhausted`. The run's own guard refuses it if
    /// the effect is already resolved.
    ///
    /// The fleet entry is settled first and the run is told second, the
    /// order every exhausting site keeps: only a worker that still holds the
    /// claim may deliver a failure, and settling the entry is what
    /// establishes that.
    async fn conclude_on_finished_row(
        &mut self,
        claim: &AgentDispatchClaim,
        row: &OutboxEntry,
        owed: Option<OwedOutcome<'_>>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        match self.fleet.settle_claim_from_row(claim, Some(row)).await {
            Ok(_) => {
                if let Some(owed) = owed.filter(|_| row.status() == OutboxStatus::Exhausted) {
                    self.deliver_outcome(
                        owed.scope,
                        owed.intent,
                        owed.attempt,
                        claim.fencing_token,
                        owed.outcome,
                        pass,
                    )
                    .await?;
                }
            }
            Err(rakka_agent_workflow::AgentDispatcherError::ClaimFenced { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(ClaimConclusion::Settled)
    }

    /// Ends a claim whose outbox row is gone (issue #150).
    ///
    /// A fleet entry can outlive its row: a run's workflow record is purged,
    /// or one store is restored without the other. Nothing can be executed
    /// from such a claim, and nothing is written to the row that is not
    /// there. The fleet entry is finished as `Cancelled` under
    /// `ticket-row-missing`, so it is never claimed again, and the run is
    /// told if it is still waiting.
    ///
    /// **The run is told `Indeterminate`, not `Cancelled`.** `Cancelled`
    /// says the generation was fenced before any invocation could have
    /// happened. The row was the only record of whether an attempt started,
    /// so with the row gone nobody can say that. The effect is parked for
    /// an explicit reconciliation decision, whatever its safety class, and
    /// nothing is invoked. The ticket is matched to the run's effect by its
    /// ticket id, which carries the generation; the row's payload, which the
    /// ordinary path matches on, went with the row.
    ///
    /// **Nobody is told** when the run is gone, when it holds no such
    /// effect at this generation, or when it is no longer waiting on it:
    /// the entry is settled and that is all.
    ///
    /// **Telling the run makes it flush.** The park is a command the run
    /// handles, and a run that handles one sends its other ready effects to
    /// the outbox again. Where their rows were lost with this one, they come
    /// back as new rows with no attempt history. The claims on those do not
    /// run them as first attempts: each ticket's fleet entry was registered
    /// from the row that was lost, and
    /// [`Self::conclude_on_replaced_row`] parks it too.
    ///
    /// **The run is told first and the entry is settled second**, the
    /// park's own order and the reverse of
    /// [`Self::conclude_on_finished_row`]'s. A crash between the two leaves
    /// the entry `Claimed`: the next lease finds the row still missing and
    /// the effect no longer outstanding, and settles the entry. Settled
    /// first, a crash would leave the entry finished and the run waiting on
    /// an effect nothing will ever claim again, which is the wait this path
    /// exists to prevent. The cost is that a worker whose lease lapsed can
    /// park an effect another worker is running, if the run flushed the row
    /// again in between. The run then holds "unknown, an operator decides"
    /// for an effect that ran, which a decision recovers.
    ///
    /// The attempt reported is the larger of the run's own count and the
    /// fleet entry's, the last the fleet learned from the row. It can miss
    /// an attempt that was in flight when the row was lost.
    async fn conclude_on_missing_row(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        let run_state = self.run_state(scope).await?;
        let intent = run_state
            .as_ref()
            .and_then(AgentRunState::loop_state)
            .and_then(|loop_state| {
                loop_state.effects().iter().find(|effect| {
                    effect.is_outstanding()
                        && effect.dispatch_ticket_id().as_str() == claim.effect_id.as_str()
                })
            })
            .cloned();
        let Some(intent) = intent else {
            self.settle_orphan_claim(&claim, pass).await?;
            return Ok(ClaimConclusion::Settled);
        };
        let attempt = self.attempts_counted(&claim.dispatch_id, &intent);
        self.park_indeterminate_with(
            scope,
            claim,
            &intent,
            attempt,
            TICKET_ROW_MISSING,
            TICKET_ROW_MISSING_MESSAGE,
            None,
            None,
            ParkedTicket::FleetOnly,
            pass,
        )
        .await
    }

    /// Ends a claim that found a row other than the one its fleet entry was
    /// registered from (issue #153).
    ///
    /// The row the entry indexed is gone, and the run scheduled the ticket
    /// again: a run that settles sends every ready effect to the outbox, and
    /// the sink writes a row that is not there as a new one, `Pending`, with
    /// no attempts. That row says nothing about the one that was lost, which
    /// was the only record of whether an attempt started. Run as the first
    /// attempt it looks like, it could invoke a target a second time.
    ///
    /// So the ticket is a lost row's ticket, and gets a lost row's answer
    /// ([`Self::conclude_on_missing_row`]): the effect is parked as
    /// `Indeterminate` under `ticket-row-missing`, whatever its safety
    /// class, and nothing is invoked. Here there is a row to write to. It is
    /// finished as cancelled, so a later flush lands on a finished row, and
    /// the fleet entry is finished under the same code a missing row's is.
    ///
    /// A ticket with no fleet entry never comes here. Nothing registered
    /// it, so no worker can have held it, and the row the run put back is a
    /// first attempt in fact.
    async fn conclude_on_replaced_row(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        let attempt = self.attempts_counted(&claim.dispatch_id, intent);
        self.park_indeterminate_with(
            scope,
            claim,
            intent,
            attempt,
            TICKET_ROW_MISSING,
            TICKET_ROW_MISSING_MESSAGE,
            None,
            None,
            ParkedTicket::ReplacedRow,
            pass,
        )
        .await
    }

    /// The attempts a lost row's ticket is known to have made: the larger of
    /// the run's own count and the fleet entry's, the last the fleet learned
    /// from the row. It can miss an attempt that was in flight when the row
    /// was lost.
    fn attempts_counted(&self, dispatch_id: &AgentDispatchId, intent: &AgentRunEffect) -> u32 {
        let counted_by_fleet = self
            .fleet
            .state()
            .ok()
            .and_then(|state| state.entry(dispatch_id))
            .map_or(0, |entry| entry.attempts);
        intent.attempts.max(counted_by_fleet)
    }

    /// Whether `row` is the row this claim's fleet entry was registered
    /// from, as far as the entry can tell
    /// ([`AgentDispatchEntry::indexes_row`]). An entry that is no longer in
    /// the record cannot say otherwise; the claim on it is over, and its
    /// settle is answered `claim-fenced`.
    fn claim_indexes_row(&self, claim: &AgentDispatchClaim, row: &OutboxEntry) -> bool {
        self.fleet
            .state()
            .ok()
            .and_then(|state| state.entry(&claim.dispatch_id))
            .is_none_or(|entry| entry.indexes_row(row))
    }

    /// Ends a claim that found its outbox row finished while the run still
    /// waits on the effect (issue #134), and starts no attempt.
    ///
    /// The worker that finished the row was lost before it told the run, or
    /// before it finished the fleet entry too. The entry is settled to
    /// follow the row, and then the run is told what the row says
    /// ([`owed_by_finished_row`]).
    ///
    /// **Fleet first, run second**, the order
    /// [`Self::conclude_on_finished_row`] keeps, and for its reason. The
    /// settle is fenced on the claim, so it is what establishes that this
    /// worker still holds the ticket. A worker whose lease lapsed while it
    /// worked through its batch is answered `claim-fenced` and tells the
    /// run nothing: the worker that took the ticket over may be between its
    /// own fleet write and its own delivery, and would be beaten to the run
    /// by an outcome that carries no reason. A crash between this settle
    /// and the delivery leaves the entry finished and the run untold, which
    /// the per-run half of a pass repairs.
    ///
    /// A row cancelled under a wind-down that fences the ticket keeps the
    /// two steps it always had: the ticket is settled as cancelled at both
    /// layers, and the run is told `Cancelled`. Not a cancelled row of an
    /// idempotent call that counts an attempt, unless the call is a model
    /// call or a goal evaluation: that call may have reached its target, and
    /// is parked from the row as any other unknown outcome is (issue #206).
    async fn conclude_on_untold_row(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        row: &OutboxEntry,
        intent: &AgentRunEffect,
        fence_applies: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        let (verdict, attempt) = owed_by_finished_row(row, intent, fence_applies);
        if matches!(verdict, RowVerdict::NeverStarted) {
            self.settle_ticket_cancelled(scope, claim, "run-cancelled", pass)
                .await?;
            self.tell_owed(scope, intent, attempt, claim.fencing_token, verdict, pass)
                .await?;
            return Ok(ClaimConclusion::Settled);
        }
        match self.fleet.settle_claim_from_row(claim, Some(row)).await {
            Ok(_) => {
                if row.status() == OutboxStatus::Cancelled {
                    pass.cancelled += 1;
                }
                self.tell_owed(scope, intent, attempt, claim.fencing_token, verdict, pass)
                    .await?;
            }
            Err(rakka_agent_workflow::AgentDispatcherError::ClaimFenced { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(ClaimConclusion::Settled)
    }

    /// Tells the run what a finished row owes it. An unknown outcome is a
    /// park like any other and goes through [`Self::tell_indeterminate`].
    async fn tell_owed(
        &mut self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        attempt: u32,
        fence: u64,
        verdict: RowVerdict,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<()> {
        let outcome = match verdict {
            RowVerdict::Unknown { code } => {
                return self
                    .tell_indeterminate(
                        scope,
                        intent,
                        attempt,
                        ToldUnder::EndedTicket(fence),
                        code,
                        INDETERMINATE_OUTCOME_MESSAGE,
                        None,
                        None,
                        pass,
                    )
                    .await;
            }
            RowVerdict::Exhausted { code, detail } => AgentRunEffectOutcome::exhausted(
                bounded_failure_code(&code),
                bounded_failure_detail(&detail),
            ),
            RowVerdict::NeverStarted => AgentRunEffectOutcome::Cancelled {
                reason: "run-cancelled".to_string(),
            },
        };
        self.deliver_outcome(scope, intent, attempt, fence, outcome, pass)
            .await?;
        Ok(())
    }

    /// Finishes the fleet entry of a claim whose outbox row is gone, and
    /// writes nothing to the outbox.
    ///
    /// `claim-fenced` is an expected answer and not a failure of the pass.
    /// The claim is no longer current: its lease lapsed, with or without
    /// another worker taking the ticket over, or the entry was already
    /// finished and pruned. Whoever claims the entry next settles it.
    /// Nothing is counted for it.
    async fn settle_orphan_claim(
        &mut self,
        claim: &AgentDispatchClaim,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<()> {
        match self.fleet.settle_claim_from_row(claim, None).await {
            Ok(_) => {
                pass.cancelled += 1;
                Ok(())
            }
            Err(rakka_agent_workflow::AgentDispatcherError::ClaimFenced { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// The dispatcher's own clock, as an agent-domain timestamp.
    fn now(&self) -> AgentTimestampMillis {
        AgentTimestampMillis::new(self.clock.now().as_millis())
    }

    fn survives(&self, window: AgentDispatchWindow) -> bool {
        self.probe
            .as_ref()
            .is_none_or(|probe| probe.survives(window))
    }

    async fn run_state(&self, scope: &AgentRunScope) -> AgentDispatchResult<Option<AgentRunState>> {
        Ok(load_agent_run_state(&self.runs, scope, &self.schema_policy).await?)
    }

    /// One bounded dispatch pass: register the given run's due tickets, tell
    /// the run what it is owed for a ticket no claim will come for, fence it
    /// if it is winding down, then claim and execute what the fleet has due.
    ///
    /// Only the per-run half ([`Self::register_run`]) is scoped to the given
    /// run. The claim batch is *fleet-wide* — a worker serves every run whose
    /// tickets are due, so a pass may execute tickets other runs registered;
    /// each claim re-derives its own run scope and is recovered under that
    /// run's intent.
    ///
    /// It is [`Self::register_run`] then [`Self::claim_and_execute`] under one
    /// report, which share one read of the fleet record where the halves
    /// would each make their own. A deployment that
    /// pumps every run from several workers can call the halves instead: the
    /// per-run half once per run, and the per-worker half once per worker.
    ///
    /// The pass reads only durable state, so calling it after a crash, after a
    /// clock advance past a lease, or twice in a row are all the same
    /// operation.
    ///
    /// # Errors
    ///
    /// A registration or a claim that loses its compare-and-set on the fleet
    /// record is made again, each at most three more times; the loss after
    /// that ends the pass as `revision-conflict`, with nothing claimed
    /// ([`Self::register_run`] and [`Self::claim_and_execute`] have the
    /// rules). The per-run look's write finishing an entry a cancellation
    /// request fenced (issue #211) is one try: lost, it ends the pass as
    /// `revision-conflict` before anything is claimed, and the next pass
    /// finishes the entry.
    ///
    /// The first error a claim meets ends the pass. The claims of the batch
    /// that were not started are given back before the error is returned
    /// ([`Self::claim_and_execute`] has the rule); the claim that failed
    /// keeps its lease.
    pub async fn pump_run(
        &mut self,
        scope: &AgentRunScope,
    ) -> AgentDispatchResult<AgentDispatchPass> {
        let mut pass = AgentDispatchPass::default();
        // Boxed: the per-run half holds a copy of the run's state, 6.5 KiB
        // in all, and a caller that pumps many runs would carry that for
        // each call (issue #162).
        let fleet_current = Box::pin(self.register_run_into(scope, &mut pass)).await?;
        self.claim_into(fleet_current, &mut pass).await?;
        Ok(pass)
    }

    /// The per-run half of a pass: registers the given run's due tickets into
    /// the fleet, then looks at the effects the run waits on. Claims nothing.
    ///
    /// **The look** does two things, for a live run and a winding-down one
    /// alike. It tells the run what it is owed for a ticket no claim will
    /// come for (issue #134): one whose outbox row is finished and whose
    /// fleet entry has been finished for a lease, after a worker was lost
    /// between finishing the ticket and telling the run; and one whose
    /// fleet entry is finished and whose row was lost, which it parks as
    /// `Indeterminate`, cancelling a row the run put back. And it fences a
    /// winding-down run: a ready effect whose flush never landed, or whose
    /// row an earlier fence cancelled, is told `Cancelled`. A ticket a
    /// worker holds or can still claim is left to the claim.
    ///
    /// That repair runs only when the run is registered or pumped. A run
    /// left waiting by a lost worker is told on the first such call at
    /// least a lease after its ticket finished, so a deployment that pumps
    /// a run only when something happens to it should also pump the runs
    /// that are waiting on an effect.
    ///
    /// The report carries what registration added or changed
    /// ([`AgentDispatchPass::registered`]), what the look delivered, parked
    /// and cancelled, and the status it read
    /// ([`AgentDispatchPass::run_status`]). Registration happens only here
    /// and in [`Self::pump_run`], so a ticket the run's outbox holds is
    /// claimable only once one of them has run for that run.
    ///
    /// It reads the run's outbox and the run, and reads and writes the fleet
    /// record only when the outbox has a due ticket — and writes it only when
    /// registration inserts or changes an entry. When it does read the fleet
    /// record, it reads the run's outbox once more afterwards and registers
    /// what that read finds due, so a ticket finished between the two reads
    /// is never registered again. The look reads nothing more unless an
    /// effect the run waits on has a finished row or none, or a live row
    /// under a finished entry, or under one a cancellation request fenced
    /// that no worker holds. Then it reads the run's outbox again, once
    /// for each effect the run waits on, and the fleet record once if the
    /// registration did not just read it. What the look writes is the run,
    /// the run's outbox when it cancels a row or plants the fence's
    /// cancelled one, and the fleet record when it finishes an entry a
    /// cancellation request fenced (issue #211). That fleet write is one
    /// try: lost, it fails the call, and the next call finishes the entry
    /// from the row the lost one left cancelled.
    ///
    /// **A registration that loses its compare-and-set is made again**
    /// (issue #159), at most three more times: the fleet record is read
    /// again, then the run's outbox again, and what that read finds due is
    /// registered. Both reads are repeated because the list is only safe to
    /// register against a record no newer than it. Each try after the first
    /// waits a short random time before it reads
    /// ([`AgentDispatcherFleet::registration_lost`]), under 70 ms asked for
    /// in all ([`Self::with_fleet_write_pause`] replaces the wait).
    /// [`AgentDispatchPass::registered`] is what the write that landed
    /// changed: a ticket another worker registered in between counts for
    /// nothing.
    ///
    /// # Errors
    ///
    /// The lost compare-and-set (`revision-conflict`) once a registration
    /// has lost four writes. Nothing is registered then, and the next call
    /// starts over. Also the lost compare-and-set of the look's one try at
    /// finishing an entry a cancellation request fenced (issue #211); the
    /// next call finishes it.
    pub async fn register_run(
        &mut self,
        scope: &AgentRunScope,
    ) -> AgentDispatchResult<AgentDispatchPass> {
        let mut pass = AgentDispatchPass::default();
        // Boxed, as in `Self::pump_run`.
        Box::pin(self.register_run_into(scope, &mut pass)).await?;
        Ok(pass)
    }

    /// The per-worker half of a pass: reads the fleet record, claims what
    /// the fleet has due under this worker's class filter — including
    /// expired-lease entries, whose re-claim under a fresh fencing token *is*
    /// the recovery path — and executes each claim to a settled conclusion.
    ///
    /// It registers nothing and reads no run's outbox, so it claims only what
    /// [`Self::register_run`] or [`Self::pump_run`] has registered, for any
    /// run. It reads no run of its own, so its
    /// [`AgentDispatchPass::run_status`] is `None`.
    ///
    /// **The batch and its leases** (issue #157). The fleet leases every
    /// claim of a batch at one instant, and the claims run one after
    /// another. Every settle the pass writes also renews the claims it has
    /// not started yet, in the same write: each is leased for a full lease
    /// from that settle. So the lease has to cover the longest single call,
    /// not their sum, and whatever the pass still does for one claim after
    /// its settle, such as telling the run of an exhausted attempt, is
    /// spent from the next claim's lease. The claim being run is renewed by
    /// nothing: a call that outlives the lease loses its claim as before,
    /// and the unstarted claims behind it lapse with it. A claim whose lease
    /// has lapsed by the time the pass reaches it is not started and is
    /// counted in [`AgentDispatchPass::lapsed`]; any worker can then take
    /// it.
    ///
    /// **A claim's later attempts** (issue #171). One claim makes more than
    /// one attempt only for a reconcileable effect whose attempt ends
    /// unknown and is found not executed. Each attempt after the first is
    /// made only if the lease is still active for the length of an attempt:
    /// the effect's `timeout_ms`, or the instant itself when it declares
    /// none. The attempt's bound is counted from the instant the claim
    /// asked, so the `deadline_at` its executor is handed falls inside the
    /// lease, and what the dispatcher does between asking and invoking
    /// comes out of the attempt's time: the `timeout_ms` it is handed is
    /// what is left of the bound when it starts. Otherwise the claim ends there,
    /// writes nothing and is counted in [`AgentDispatchPass::lapsed`]. The
    /// claim that takes the ticket next, once the lease has lapsed, asks
    /// the reconciler about the attempt this one left and goes on from its
    /// answer, as it does for an attempt whose worker was lost. The lease
    /// therefore has to cover one attempt and not a budget. A claim's first
    /// attempt is not asked: a call that outlives the lease loses its claim
    /// as before.
    ///
    /// Such a claim has spent lease and written no settle, so the claims
    /// behind it were not renewed. The batch ends with it, and the pass
    /// gives those claims back as a failed pass does
    /// (`release_unstarted`): each whose lease still stands is
    /// claimable at once, under a full lease, and one whose lease has
    /// lapsed is left as it is, which is anyone's. They are counted in
    /// [`AgentDispatchPass::claimed`] and in nothing else.
    ///
    /// A later attempt whose bound is spent before it can start is not made
    /// either: the claim ends the same way.
    ///
    /// A renewed batch stays with its worker. A ticket claimed behind long
    /// calls waits for every one of them, and no other worker can take it
    /// meanwhile, where one lease used to bound that wait. The batch size
    /// bounds it now.
    ///
    /// **A claim that loses its compare-and-set is made again** by the fleet
    /// (issue #159), at most three more times, each time whole from the
    /// record it read again
    /// ([`AgentDispatcherFleet::claim_due`]). The batch the pass runs is the
    /// one whose write landed.
    ///
    /// # Errors
    ///
    /// The lost compare-and-set (`revision-conflict`) once the claim has
    /// lost four writes, with nothing claimed.
    ///
    /// The first error a claim meets ends the pass, and no report is
    /// returned. **The claims the pass had not started are given back
    /// first**: one fenced write puts each of them back to pending, with no
    /// lease, so the next pass of any worker can claim them at once. The
    /// claim that failed keeps its lease, which can be a full lease from the
    /// settle before it, and is recovered when it lapses like any attempt
    /// that disappeared. When that release fails too, it is
    /// logged, the pass still returns the error it had, and the unstarted
    /// claims wait out their lease. A worker killed mid-pass, or a pass
    /// whose future is dropped, gives nothing back.
    pub async fn claim_and_execute(&mut self) -> AgentDispatchResult<AgentDispatchPass> {
        let mut pass = AgentDispatchPass::default();
        self.claim_into(false, &mut pass).await?;
        Ok(pass)
    }

    /// [`Self::register_run`] into `pass`. Answers whether it left the fleet
    /// record current — read, and written if registration changed it — so a
    /// claim right behind it need not read the record again.
    async fn register_run_into(
        &mut self,
        scope: &AgentRunScope,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<bool> {
        // Register the run's due dispatch tickets into the fleet.
        let mut inbox = self.inbox(scope);
        inbox.recover().await?;
        // This first read only decides whether the fleet record is read at
        // all: a run with nothing due costs no read of the shared record.
        let fleet_current = !inbox.due_effects()?.is_empty();
        if fleet_current {
            let mut reapplied = 0;
            loop {
                // Read here, not once per worker: the registration's
                // compare-and-set is fenced on the revision it read, and a
                // long-lived worker's copy is whatever its last pass left.
                self.fleet.recover().await?;
                // The list that is registered is read after the fleet
                // record, never before it. The fence only protects a
                // registration whose due list is no older than the revision
                // it writes against: a list read first can name a ticket
                // that another worker has since claimed, run and settled,
                // and whose finished entry a prune has since removed.
                // Registering it would put a finished effect back in the
                // fleet. Read in this order, either nothing wrote the fleet
                // after this read, and the list is newer than every
                // finished entry and every prune it could miss; or
                // something did, and the write below loses.
                inbox.recover().await?;
                let due = inbox.due_effects()?;
                if due.is_empty() {
                    break;
                }
                match self
                    .fleet
                    .register_due_effects(workflow_run_id(scope), None, due)
                    .await
                {
                    Ok(registration) => {
                        // What the write that landed changed, and nothing
                        // from a try that lost: a ticket another worker
                        // registered in between counts for nothing here.
                        pass.registered = registration.registered_effects;
                        break;
                    }
                    Err(error) => {
                        // A registration that lost its write is made again
                        // from the top of this loop, so both reads are made
                        // again and in the same order: the fleet cannot
                        // re-apply a list it was handed. The fleet says
                        // whether to, counts the loss, and makes the later
                        // tries wait. Boxed: a path taken only after a lost
                        // write should not widen every pass's future.
                        Box::pin(self.fleet.registration_lost(reapplied, error)).await?;
                        reapplied += 1;
                    }
                }
            }
        }

        // Fence a winding-down run at the dispatch layer before anything can
        // be claimed on its behalf, and tell any run what it is owed for a
        // ticket no claim will come for.
        let run_state = self.run_state(scope).await?;
        pass.run_status = run_state.as_ref().and_then(AgentRunState::status);
        if let Some(state) = &run_state {
            let winding_down = state
                .run()
                .is_some_and(|run| run.terminal_reason.is_some() || run.status.is_terminal());
            self.settle_waited_effects(scope, state, winding_down, fleet_current, &inbox, pass)
                .await?;
        }
        Ok(fleet_current)
    }

    /// [`Self::claim_and_execute`] into `pass`, reading the fleet record first
    /// unless the caller just left it current.
    async fn claim_into(
        &mut self,
        fleet_current: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<()> {
        if !fleet_current {
            self.fleet.recover().await?;
        }
        // Claim and execute what is due — including expired-lease entries,
        // whose re-claim under a fresh fencing token *is* the recovery path.
        let batch = self.fleet.claim_due(self.worker_id.clone()).await?;
        pass.claimed = batch.claims.len();
        pass.class_filtered = batch.class_filtered;
        pass.concurrency_limited = batch.concurrency_limited;
        let mut unstarted: VecDeque<AgentDispatchClaim> = batch.claims.into();
        let mut failure = None;
        let mut stopped_short = false;
        while let Some(claim) = unstarted.pop_front() {
            match self.execute_batch_claim(claim, &unstarted, pass).await {
                Ok(ClaimConclusion::Settled) => {}
                Ok(ClaimConclusion::Lapsed) => pass.lapsed += 1,
                Ok(ClaimConclusion::OutOfLease) => {
                    // The claim spent lease and ended with no settle, so
                    // nothing renewed the claims behind it: they hold what
                    // is left of the lease the batch was claimed under, and
                    // a claim's first attempt is not asked whether its lease
                    // covers it. The batch ends here and those claims are
                    // given back, to be claimed again under a full lease.
                    pass.lapsed += 1;
                    stopped_short = true;
                    break;
                }
                Ok(ClaimConclusion::Died) => {
                    // A killed worker gives nothing back: the claims behind
                    // this one wait out their lease, as after a crash.
                    pass.died = true;
                    break;
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        // The batch is over, however it ended. Nothing will start a claim
        // it left behind, so the handle holds none of them for a later
        // settle to renew. No settle of this dispatcher's is written
        // outside this loop, so this is a rule kept, not a defect closed.
        self.fleet.hold_claims(Vec::new());
        if failure.is_some() || stopped_short {
            self.release_unstarted(unstarted.into()).await;
        }
        failure.map_or(Ok(()), Err)
    }

    /// Runs one claim of a batch, with the claims behind it still unstarted.
    ///
    /// A batch is leased at one instant and run one claim at a time, so two
    /// things are done for every claim before it starts.
    ///
    /// **A claim whose lease has lapsed is not started.** The fleet handle
    /// is asked, from the copy of the record it holds and with no read.
    /// While a lease is active only its own worker's writes move it, and the
    /// handle's copy holds every write the handle made, so the copy's
    /// expiry for a claim this worker holds is the record's. Past it the
    /// ticket is any worker's to take, and starting it here could run it
    /// beside that worker. Nothing is written for it.
    ///
    /// **The claims behind it are held**
    /// ([`AgentDispatcherFleet::hold_claims`]), so the settle that ends this
    /// claim renews them: each is then leased for a full lease from that
    /// settle. A hold is spent by the settle that lands, and the list is
    /// named again before every claim; the last claim of a batch holds
    /// nothing behind it.
    async fn execute_batch_claim(
        &mut self,
        claim: AgentDispatchClaim,
        unstarted: &VecDeque<AgentDispatchClaim>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        if !self.fleet.is_current_claim(&claim)? {
            return Ok(ClaimConclusion::Lapsed);
        }
        self.fleet.hold_claims(unstarted.iter().cloned().collect());
        let claim_scope = AgentRunScope::parse(claim.run_id.as_str())?;
        // Boxed: the claim's future is the largest in a pass, and awaited
        // in place it sits in this future and in the pass's, one level
        // deeper than it did before this function existed. In a debug build
        // that level cost enough stack to overflow a test thread in
        // `coordination-capability-acceptance`, whose walk at the time ran
        // within 64 KiB of the 2 MiB a test thread has. On the heap the
        // same walk needs less than it did without the level. Issue #162
        // has since brought the walk under half a default stack.
        Box::pin(self.execute_claim(&claim_scope, claim, pass)).await
    }

    /// Gives back the claims a pass that stopped short never started
    /// ([`AgentDispatcherFleet::release_claims`]), so they are claimable at
    /// once instead of leased until the batch's lease lapses. A pass stops
    /// short when a claim fails it, and when a claim runs out of lease
    /// between two attempts (issue #171).
    ///
    /// The claim that stopped the pass is not among them. Its lease is its
    /// backoff: a ticket that fails every pass would otherwise be first in
    /// every pass's batch and fail the claims behind it each time, and one
    /// that ran out of lease is waiting for that lease to end.
    ///
    /// A failed pass returns the error it had. A release that fails too is
    /// logged, and those claims wait out their lease as they did before.
    async fn release_unstarted(&mut self, unstarted: Vec<AgentDispatchClaim>) {
        if let Err(error) = self.fleet.release_claims(&unstarted).await {
            tracing::warn!(
                worker_id = self.worker_id.as_str(),
                claims = unstarted.len(),
                code = error.code(),
                "a dispatch pass that stopped short could not give back the claims it did \
                 not start; they stay leased until their lease lapses"
            );
        }
    }

    /// Reads a claim's ticket row and its run, and settles what needs no
    /// attempt: a row gone, a ticket the run has moved past, an intent
    /// already resolved, a row put back in a lost row's place, and a finished
    /// row the run may not have heard of. Anything else is answered live, for
    /// the claim to go on with.
    ///
    /// A claim reads these once as it starts, and again after the reconciler
    /// has answered about a failed attempt, when other workers may have
    /// written the row and told the run meanwhile (issue #195).
    async fn read_claim(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimRead> {
        let message_id = OutboxMessageId::new(claim.effect_id.as_str());
        let mut inbox = self.inbox(scope);
        inbox.recover().await?;

        let Some(row) = inbox
            .inner()
            .state()
            .map_err(AgentInboxError::from)?
            .outbox_entry(&message_id)
            .cloned()
        else {
            // A fleet entry without its outbox row cannot be executed, and
            // there is no row to write a cancellation to. The entry is
            // settled at the fleet alone, so it is never claimed again, and
            // a run still waiting on the effect is told.
            return self
                .conclude_on_missing_row(scope, claim, pass)
                .await
                .map(ClaimRead::Concluded);
        };

        // The run's durable intent is the source of truth for what this ticket
        // is and what its policy permits.
        let run_state = self.run_state(scope).await?;
        let ticket: AgentEffect = serde_json::from_slice(row.payload()).map_err(|error| {
            AgentDispatchError::TicketUndecodable {
                message: error.to_string(),
            }
        })?;
        let intent = run_state.as_ref().and_then(|state| {
            let effect_id = ticket.target.attributes.get(ATTR_AGENT_EFFECT_ID)?;
            let generation = ticket
                .target
                .attributes
                .get(ATTR_AGENT_EFFECT_GENERATION)?
                .parse::<u32>()
                .ok()
                .map(AgentEffectGeneration::new)?;
            let effect = state
                .loop_state()?
                .effects()
                .iter()
                .find(|effect| effect.effect_id.as_str() == effect_id)?
                .clone();
            (effect.generation == generation).then_some(effect)
        });

        // Stale-ticket rejection: a ticket whose intent has moved on — the
        // generation was superseded, the effect resolved, or the run is gone —
        // is settled without invoking anything.
        let Some(intent) = intent else {
            self.settle_ticket_cancelled(scope, &claim, "ticket-stale", pass)
                .await?;
            return Ok(ClaimRead::Concluded(ClaimConclusion::Settled));
        };
        let run_state =
            run_state.expect("a resolved intent implies the run state it was read from");
        if intent.status.is_resolved() {
            self.settle_ticket_cancelled(scope, &claim, "intent-already-resolved", pass)
                .await?;
            return Ok(ClaimRead::Concluded(ClaimConclusion::Settled));
        }

        // A row the run put back in a lost row's place is not the ticket's
        // history. Before the ambiguity and wind-down branches, which both
        // read the row: this one shows no attempt because it never saw the
        // lost row's, and a wind-down would cancel it as never started.
        if !self.claim_indexes_row(&claim, &row) {
            return self
                .conclude_on_replaced_row(scope, claim, &intent, pass)
                .await
                .map(ClaimRead::Concluded);
        }

        let winding_down = run_state
            .run()
            .is_some_and(|run| run.terminal_reason.is_some() || run.status.is_terminal());

        // A finished row under an effect the run still waits on is never
        // started. The worker that finished it was lost before the run
        // heard, and the row holds what there is to say.
        if matches!(
            row.status(),
            OutboxStatus::Dispatched | OutboxStatus::Exhausted | OutboxStatus::Cancelled
        ) {
            let fence_applies = winding_down && !intent.kind().exempt_from_wind_down_fence();
            return self
                .conclude_on_untold_row(scope, &claim, &row, &intent, fence_applies, pass)
                .await
                .map(ClaimRead::Concluded);
        }
        Ok(ClaimRead::Live {
            claim,
            row: Box::new(row),
            intent: Box::new(intent),
            run_state: Box::new(run_state),
            winding_down,
        })
    }

    /// Executes one claimed dispatch ticket to a settled conclusion.
    async fn execute_claim(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        let (claim, row, intent, run_state, winding_down) =
            match self.read_claim(scope, claim, pass).await? {
                ClaimRead::Concluded(conclusion) => return Ok(conclusion),
                ClaimRead::Live {
                    claim,
                    row,
                    intent,
                    run_state,
                    winding_down,
                } => (claim, *row, *intent, *run_state, winding_down),
            };
        let state: &AgentRunState = &run_state;
        let attempt = row.attempts().attempts().saturating_add(1);

        // `Dispatching` is the durable ambiguity marker: a previous attempt
        // wrote its `Started` and disappeared, so the invocation may have
        // happened ([specification 11.5]). A `Reconcileable` intent is
        // ambiguous on a retry-scheduled row too: burning an attempt — for an
        // ambiguous loss the protocol could not yet resolve, or a failure
        // whose report may itself be wrong about the target — rewrites the
        // row to a retryable failure without proving anything about what the
        // prior attempt did, and a retry of this class is only ever safe when
        // the protocol proves absence. So every non-first attempt re-queries
        // before it may invoke.
        let ambiguous = row.status() == OutboxStatus::Dispatching
            || (row.status() == OutboxStatus::Failed
                && intent.safety.class() == AgentEffectSafetyClass::Reconcileable);
        let mut step = if ambiguous {
            // What the run is told when this recovery ends without another
            // attempt (a cancellation, a reconciled outcome, a park at
            // once): the attempts that have started. A `Dispatching` row's
            // lost attempt started, and the row has not counted it. A
            // `Failed` row counted its last attempt when it ended, and the
            // attempt this claim was about to make has not started (issues
            // #182 and #195).
            let started = if row.status() == OutboxStatus::Dispatching {
                attempt
            } else {
                attempt.saturating_sub(1)
            };
            // A failed attempt's claim asks the authority before the
            // reconciler, and a deferral goes no further. Not where the fence
            // applies, as the finding then decides with no attempt to
            // authorize, and not with no reconciler wired, as the claim then
            // parks with no question to save.
            if started < attempt
                && self.reconciler.is_some()
                && !(winding_down && !intent.kind().exempt_from_wind_down_fence())
            {
                if let Some(conclusion) = self
                    .defer_before_reconciling(scope, &claim, state, &intent, attempt, pass)
                    .await?
                {
                    return Ok(conclusion);
                }
            }
            self.recover_ambiguous(scope, claim, &intent, attempt, started, winding_down, pass)
                .await?
        } else if winding_down && !intent.kind().exempt_from_wind_down_fence() {
            // The fence: a ticket whose next attempt has not started is never
            // dispatched after the cancellation. A compensation or
            // workflow-cancel is exempt — it is exactly the work the
            // wind-down authorized after the fence, and cancelling its ticket
            // here would strand the wind-down on it forever — and so is a
            // promotion or claim append, which copies work already recorded
            // and may be accepted after the run has ended.
            //
            // The run is told the attempts the row counts, and not the one
            // this claim was about to make: that attempt never started, and
            // the run charges every attempt it is told of (issue #182).
            let started = attempt.saturating_sub(1);
            // An idempotent call with an attempt started may have reached
            // the target, so it is parked for a reconciliation decision, not
            // cancelled as though it never started: cancelled, it read as
            // never executed, and nothing asked (issue #206). Not a model
            // call or a goal evaluation, which act on nothing outside the
            // run ([`the_wind_down_parks`]).
            if the_wind_down_parks(&intent, started, false) {
                return self
                    .park_indeterminate(
                        scope,
                        claim,
                        &intent,
                        started,
                        RUN_CANCELLED_AFTER_ATTEMPT,
                        INDETERMINATE_OUTCOME_MESSAGE,
                        pass,
                    )
                    .await;
            }
            // Otherwise the cancel abandons nothing consequential: no attempt
            // has started, or the call is read-only (a reconcileable call's
            // failed row is recovered above, and a non-idempotent call has
            // no retry). The ticket is cancelled and its intent settled.
            self.settle_ticket_cancelled(scope, &claim, "run-cancelled", pass)
                .await?;
            self.deliver_outcome(
                scope,
                &intent,
                started,
                claim.fencing_token,
                AgentRunEffectOutcome::Cancelled {
                    reason: "run-cancelled".to_string(),
                },
                pass,
            )
            .await?;
            return Ok(ClaimConclusion::Settled);
        } else {
            ClaimStep::Invoke {
                claim,
                attempt,
                bound_from: None,
            }
        };

        // The attempts of this claim, one after another. An attempt that
        // ends with another to make hands it back here, so a claim that
        // spends a budget of any size is as deep as its first attempt
        // (issue #165).
        loop {
            match step {
                ClaimStep::Concluded(conclusion) => return Ok(conclusion),
                ClaimStep::Invoke {
                    claim,
                    attempt,
                    bound_from,
                } => {
                    step = self
                        .attempt_invocation(scope, claim, state, &intent, attempt, bound_from, pass)
                        .await?;
                }
            }
        }
    }

    /// Asks the dispatch authority whether `attempt` may be made now, and
    /// closes the `tool-authorize` segment of that question. Answers the
    /// decision with the instant it was asked at, which a grant is validated
    /// against.
    ///
    /// The decision is answered only while `claim`'s lease is still current
    /// (issue #207). The authority can answer after the lease lapsed, and by
    /// then another worker may hold the ticket and have the attempt out.
    /// Acted on, a late grant made a second call beside it, of a
    /// non-idempotent tool too, and a late refusal failed the run beside it
    /// (issue #196). So whatever the answer, a lapsed lease answers
    /// [`Authorized::OutOfLease`], and the claim ends there and leaves the
    /// ticket to the claim that follows. Only that the lease is current is
    /// asked, not that it covers the call: the lease has to cover the
    /// authority's answer, and an authority that always answers slower than
    /// the lease leaves the call waiting, spending nothing. An error from the
    /// authority is not an answer and is returned as it is.
    async fn authorize_attempt(
        &self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        state: &AgentRunState,
        intent: &AgentRunEffect,
        attempt: u32,
    ) -> AgentDispatchResult<Authorized> {
        let now = rakka_agent_workflow::AgentTimestampMillis::new(self.clock.now().as_millis());
        // A distinct segment from the attempt, because it is a distinct
        // interval with a distinct meaning: it ends before the durable
        // `Started` write, so a refusal here provably invoked nothing.
        let authorize_timer = AgentSegmentTimer::start(now);
        let authorized = self
            .authority
            .authorize(scope, state, intent, attempt, now)
            .await;
        let authorize_segment = authorize_timer.close(AgentSegmentOperation::ToolAuthorize {
            effect_kind: intent.kind().as_label(),
        });
        self.close_segment(
            scope,
            &intent.telemetry,
            match &authorized {
                Ok(AgentDispatchDecision::Granted(_)) => authorize_segment.ok(),
                Ok(AgentDispatchDecision::Refused(refusal)) => {
                    authorize_segment.failed("rakka.agent.authority", &refusal.code)
                }
                Err(error) => authorize_segment.failed("rakka.agent.authority", error.code()),
            },
        );
        let decision = authorized?;
        if !self.fleet.is_current_claim_for(claim, 0)? {
            // The answer is thrown away, and the pass's `lapsed` count does
            // not say whose it was. The refusal's message is the
            // application's text and stays out of the log.
            let (answer, code) = match &decision {
                AgentDispatchDecision::Granted(_) => ("granted", None),
                AgentDispatchDecision::Refused(refusal) => {
                    ("refused", Some(bounded_failure_code(&refusal.code)))
                }
            };
            tracing::warn!(
                effect_id = intent.effect_id.as_str(),
                generation = %intent.generation,
                attempt,
                worker = self.worker_id.as_str(),
                fence = claim.fencing_token,
                answer,
                code = code.as_deref(),
                "the dispatch authority answered after the claim's lease lapsed; the answer is \
                 not acted on, and the next claim asks again"
            );
            return Ok(Authorized::OutOfLease);
        }
        Ok(Authorized::Answered {
            decision,
            asked_at: now,
        })
    }

    /// Asks the dispatch authority, before the reconciler, about the attempt
    /// a claim would make on a reconcileable call whose last attempt failed
    /// and was counted (issue #195). A transient refusal (a suspended agent,
    /// say) defers the ticket there, as the attempt itself would, and the
    /// reconciler is not asked: a finding of "not executed" spends nothing,
    /// so asking on every claim while the retry is deferred cost a question
    /// to the deployment's system of record on every pass. Any other
    /// decision answers `None`, and the claim goes on to the reconciler; the
    /// attempt it then makes asks the authority again.
    ///
    /// The question only saves the reconciler one, so an error from the
    /// authority answers `None` too, and is left for the attempt to meet: a
    /// finding that needs no attempt, such as "executed", is not withheld
    /// for it.
    ///
    /// An answer that comes after the claim's lease lapsed ends the claim
    /// out of lease, and the reconciler is not asked (issue #207): another
    /// worker may hold the ticket by then.
    async fn defer_before_reconciling(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        state: &AgentRunState,
        intent: &AgentRunEffect,
        attempt: u32,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<Option<ClaimConclusion>> {
        match self
            .authorize_attempt(scope, claim, state, intent, attempt)
            .await
        {
            Ok(Authorized::OutOfLease) => Ok(Some(ClaimConclusion::OutOfLease)),
            Ok(Authorized::Answered {
                decision: AgentDispatchDecision::Refused(refusal),
                ..
            }) if refusal.retryable => self
                .defer_dispatch(claim, attempt, &refusal.code, &refusal.message, pass)
                .await
                .map(Some),
            _ => Ok(None),
        }
    }

    /// One fresh, unambiguous dispatch attempt: authorization, durable
    /// `Started`, bounded invocation, result delivery, settlement.
    ///
    /// `bound_from` is when the attempt's bound is counted from, when that
    /// is not its own start ([`ClaimStep::Invoke`]).
    #[allow(clippy::too_many_arguments)]
    async fn attempt_invocation(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        state: &AgentRunState,
        intent: &AgentRunEffect,
        attempt: u32,
        bound_from: Option<AgentTimestampMillis>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimStep> {
        let message_id = OutboxMessageId::new(claim.effect_id.as_str());

        // Whether an earlier attempt of this generation may already have
        // reached the target ([`earlier_attempt_may_have_executed`]): the
        // attempts before this one have started. An undispatchable verdict
        // on such an attempt must park the ambiguity, not assert that
        // nothing was invoked.
        let possibly_executed =
            earlier_attempt_may_have_executed(intent, attempt.saturating_sub(1));

        // The adapter's declared retry policy is re-enforced at dispatch
        // ([specification 11.2](../../../docs/plans/rakka-agent/spec.md): the
        // adapter supplies the permitted safety declaration). An intent whose
        // configured policy is *weaker* — a laxer safety class, or more
        // attempts than the adapter permits — fails closed before durable
        // `Started` is even written: a ticket the ceiling refuses must never
        // be recorded as possibly in flight, and recovery would read the
        // intent and retry what the adapter declared unsafe.
        if matches!(intent.request, AgentRunEffectRequest::Model { .. }) {
            let declared = self.model.retry_policy();
            let weaker = intent.safety.class().strictness() < declared.safety_class.strictness()
                || intent.max_attempts > declared.max_attempts;
            if weaker {
                let refusal = AgentAuthorityRefusal::of(
                    "model-policy-conflict",
                    format!(
                        "the effect's policy ({} class, {} attempts) is weaker than the \
                         adapter's declaration ({} class, {} attempts)",
                        intent.safety.class(),
                        intent.max_attempts,
                        declared.safety_class,
                        declared.max_attempts
                    ),
                );
                return self
                    .settle_refused_before_started(
                        scope,
                        &claim,
                        intent,
                        attempt,
                        &refusal,
                        possibly_executed,
                        pass,
                    )
                    .await
                    .map(ClaimStep::Concluded);
            }
        }

        // Layer 4, the dispatch grant ([specification 11.8]): every attempt is
        // authorized against the agent's *current* durable authority state
        // before durable `Started` is written, and the issued grant is
        // revalidated against the exact intent it must cover. A transient
        // refusal — a suspension — defers the ticket without spending the
        // intent's budget, so a resumed agent's next attempt rechecks and
        // proceeds whatever that budget is; a definitive refusal — an
        // undeclared or revoked tool, a widened intent, a missing checkpoint,
        // an unroutable execution policy, a blocked guardrail — settles the
        // generation (scenario 54).
        //
        // An answer that comes after the claim's lease lapsed ends the claim
        // here, before anything is written, whatever the answer (issue #207).
        let (decision, now) = match self
            .authorize_attempt(scope, &claim, state, intent, attempt)
            .await?
        {
            Authorized::Answered { decision, asked_at } => (decision, asked_at),
            Authorized::OutOfLease => {
                return Ok(ClaimStep::Concluded(ClaimConclusion::OutOfLease));
            }
        };
        let granted = match decision {
            AgentDispatchDecision::Granted(granted) => {
                if let Err(refusal) = granted.grant.validate_for(scope, intent, attempt, now) {
                    return self
                        .settle_refusal(
                            scope,
                            &claim,
                            intent,
                            attempt,
                            &refusal,
                            possibly_executed,
                            pass,
                        )
                        .await
                        .map(ClaimStep::Concluded);
                }
                granted
            }
            AgentDispatchDecision::Refused(refusal) => {
                return self
                    .settle_refusal(
                        scope,
                        &claim,
                        intent,
                        attempt,
                        &refusal,
                        possibly_executed,
                        pass,
                    )
                    .await
                    .map(ClaimStep::Concluded);
            }
        };

        // Transform determinism across the generation ([specification 16]):
        // when a guardrail transform decides the executed payload — or a
        // prior attempt of this generation may already have sent one — the
        // chain evaluated now must be provably the chain the intent was
        // committed under, or one external idempotency key could carry two
        // different payloads.
        if matches!(intent.request, AgentRunEffectRequest::Tool { .. })
            && (granted.tool_call.is_some() || attempt > 1)
            && intent.guardrail_revision != granted.grant.guardrail_revision
        {
            let refusal = AgentAuthorityRefusal::of(
                "guardrail-revision-mismatch",
                match (intent.guardrail_revision, granted.grant.guardrail_revision) {
                    (None, _) => "the intent pins no guardrail chain revision while the \
                                  deployment evaluates one; commit intents through the \
                                  chain-pinned policies of AgentToolAuthority::effect_policies"
                        .to_string(),
                    (Some(pinned), Some(current)) => format!(
                        "the intent was committed under guardrail chain revision {pinned} and \
                         the deployment now evaluates revision {current}; the executed payload \
                         could differ across attempts of one generation"
                    ),
                    (Some(pinned), None) => format!(
                        "the intent was committed under guardrail chain revision {pinned} and \
                         the deployment no longer evaluates a chain"
                    ),
                },
            );
            return self
                .settle_refusal(
                    scope,
                    &claim,
                    intent,
                    attempt,
                    &refusal,
                    possibly_executed,
                    pass,
                )
                .await
                .map(ClaimStep::Concluded);
        }

        // Applied transforms and report-only findings are recorded, not
        // silent: they surface on the dispatch trace before the invocation.
        for transform in &granted.transforms {
            tracing::info!(
                effect_id = intent.effect_id.as_str(),
                generation = %intent.generation,
                stage = %transform.stage,
                stage_revision = %transform.revision,
                reason_code = %transform.reason_code,
                "guardrail transform applied to the dispatched call"
            );
        }
        for report in &granted.reports {
            tracing::info!(
                effect_id = intent.effect_id.as_str(),
                generation = %intent.generation,
                stage = %report.stage,
                stage_revision = %report.revision,
                reason_code = %report.reason_code,
                evidence = report
                    .evidence
                    .as_ref()
                    .map(|artifact| artifact.artifact_id.as_str()),
                "guardrail report-only finding"
            );
        }

        // A later attempt whose bound is already spent is not made. Its
        // bound is counted from the instant its claim asked about the lease,
        // and the dispatcher has since recorded the attempt before and
        // authorized this one. Where that took as long as the bound, the
        // attempt would be handed a deadline already past and no time at
        // all, and would still be counted. The claim ends instead, as one
        // that ran out of lease, and the claim that follows makes the
        // attempt as its first, with its whole bound (issue #171).
        if bound_is_spent(bound_from, intent.timeout_ms, self.now()) {
            return Ok(ClaimStep::Concluded(ClaimConclusion::OutOfLease));
        }

        if !self.survives(AgentDispatchWindow::BeforeStarted) {
            return Ok(ClaimStep::Concluded(ClaimConclusion::Died));
        }

        // Durable `Started`: the outbox row turns `Dispatching` under the
        // claim's lease and fence, before any external call
        // ([specification 11.4]).
        if let Err(row) = self.mark_dispatching(scope, &message_id).await? {
            // The row was finished after this claim looked at it: a late
            // worker's failure spent the budget, or its success landed. It
            // is not marked and nothing is invoked; the claim ends as it
            // does when it finds the row finished at once.
            let winding_down = state
                .run()
                .is_some_and(|run| run.terminal_reason.is_some() || run.status.is_terminal());
            let fence_applies = winding_down && !intent.kind().exempt_from_wind_down_fence();
            return self
                .conclude_on_untold_row(scope, &claim, &row, intent, fence_applies, pass)
                .await
                .map(ClaimStep::Concluded);
        }

        if !self.survives(AgentDispatchWindow::AfterStarted) {
            return Ok(ClaimStep::Concluded(ClaimConclusion::Died));
        }

        // The attempt bound, stamped once per attempt and never persisted:
        // a durable deadline would outlive the generation it bounds.
        //
        // A claim's first attempt is bounded from here. A later one is
        // bounded from the instant its claim asked whether the lease covers
        // it, which is earlier by the time the dispatcher took to record the
        // attempt before, authorize this one and write its `Started`. So the
        // deadline an executor is handed for a later attempt falls inside
        // the lease, and that time comes out of the attempt's bound
        // (issue #171).
        //
        // The `timeout_ms` handed on with it is what is left of the bound at
        // this instant, never more than the spec declared, so `deadline_at`
        // is still the attempt's start plus the bound it is handed. An
        // executor that bounds an attempt from its own start by
        // `timeout_ms`, as the MCP executor does, then overruns the deadline
        // only by what it overran before: the time a credential takes to
        // resolve, which comes after this stamp, and its own close.
        let attempt_started_at = self.now();
        if bound_is_spent(bound_from, intent.timeout_ms, attempt_started_at) {
            // The `Started` write used up what was left. The row says
            // `Dispatching` for an attempt that is not made, which is what
            // a worker lost here leaves, and the next claim recovers it so.
            return Ok(ClaimStep::Concluded(ClaimConclusion::OutOfLease));
        }
        let bounded_from = bound_from.unwrap_or(attempt_started_at);
        let mut attempt_intent = intent.clone();
        attempt_intent.deadline_at = intent.timeout_ms.map(|timeout_ms| {
            AgentTimestampMillis::new(bounded_from.as_millis().saturating_add(timeout_ms))
        });
        attempt_intent.timeout_ms = intent.timeout_ms.map(|timeout_ms| {
            // Never more than the spec declared, should the clock have
            // stepped back since the claim asked.
            bounded_from
                .as_millis()
                .saturating_add(timeout_ms)
                .saturating_sub(attempt_started_at.as_millis())
                .min(timeout_ms)
        });
        let attempt_intent = &attempt_intent;
        // The binding: the intent's own, or the one the grant carries from
        // the selected model profile.
        let credential_binding = intent
            .credential_binding
            .clone()
            .or_else(|| granted.grant.credential_binding.clone());

        // Dispatch-time credential resolution, inside the bounded attempt. The
        // resolved value never outlives `outcome` below.
        let credential = match &credential_binding {
            None => None,
            Some(binding) => match &self.credentials {
                None => {
                    // Fail closed: an intent that names a binding no resolver
                    // can honor is a definitive failure, not a retry loop.
                    let refusal = AgentAuthorityRefusal::of(
                        "credential-resolver-missing",
                        format!("no credential resolver is configured for binding {binding}"),
                    );
                    // Refused after `Started`: this attempt started, and the
                    // run is told of it (issue #196).
                    return self
                        .settle_undispatchable(
                            scope,
                            &claim,
                            intent,
                            attempt,
                            &refusal,
                            possibly_executed,
                            pass,
                        )
                        .await
                        .map(ClaimStep::Concluded);
                }
                Some(resolver) => match resolver.resolve(scope, binding, attempt_intent).await {
                    Ok(credential) => Some(credential),
                    Err(error) => {
                        // Resolution failures may be transient: burn the
                        // attempt under the intent's policy.
                        //
                        // What the attempt *persists* is Rakka-authored, save
                        // one identifier. A resolver's own failure text is
                        // application-supplied and may quote a secret store's
                        // response verbatim, and `record_attempt_failure` writes
                        // what it is given into the durable outbox row and the
                        // fleet index — two records every worker in the fleet
                        // can read. The substrate already draws this line for
                        // itself (`AgentCredentialError::to_outbox_dispatch_result`
                        // emits its code alone), and
                        // [specification 16](../../../docs/plans/rakka-agent/spec.md)
                        // requires that credentials never be logged or
                        // persisted. The resolver keeps its own detail; the
                        // operator gets the logical binding, which is what
                        // they act on. The one thing of the resolver's that is
                        // persisted is its stable code: once the retry budget
                        // is spent, it rides the `Exhausted` word as the
                        // failure's reason. Its detail never does.
                        tracing::warn!(
                            effect_id = intent.effect_id.as_str(),
                            generation = intent.generation.get(),
                            attempt,
                            credential_binding = binding.as_str(),
                            resolver_code = collaborator_code(&error).as_str(),
                            "credential resolution failed; the resolver's detail is not persisted"
                        );
                        let detail = format!(
                            "the credential binding {binding} could not be resolved; the \
                             resolver's detail is deliberately not persisted"
                        );
                        // A resolver that refuses definitively (a revoked
                        // binding) ends the generation on this attempt, as
                        // every collaborator's definitive refusal does, and
                        // its reason carries the marker that says so
                        // (issue #107).
                        let definitive = matches!(error, AgentDispatchError::Definitive { .. });
                        // The resolver's own code, which the line above
                        // already logs: a stable identifier, never the
                        // resolver's words.
                        let resolver_code = collaborator_code(&error);
                        let reason = if definitive {
                            Some(crate::failure::AgentFailureReason::definitive(
                                resolver_code,
                            ))
                        } else {
                            crate::failure::AgentFailureReason::new(resolver_code)
                        };
                        return self
                            .record_attempt_failure(
                                scope,
                                &claim,
                                intent,
                                attempt,
                                CREDENTIAL_RESOLUTION_FAILED,
                                &detail,
                                reason,
                                None,
                                definitive,
                                pass,
                            )
                            .await
                            .map(ClaimStep::Concluded);
                    }
                },
            },
        };

        // The only window at which a resolved credential is live in memory.
        // A worker killed here abandons the value exactly as a crash does —
        // it is dropped, never written — and the recovery attempt resolves
        // again rather than reusing anything persisted
        // ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
        if credential.is_some() && !self.survives(AgentDispatchWindow::CredentialResolved) {
            return Ok(ClaimStep::Concluded(ClaimConclusion::Died));
        }

        pass.invoked += 1;
        // The attempt segment brackets the external call only. It begins after
        // the durable `Started` write, so a segment exists exactly when an
        // invocation may have happened — which is the window that decides
        // whether an outcome is indeterminate.
        // Read once, here, just before the executor runs: it anchors both the
        // attempt segment and an unknown outcome's send time, which an
        // executor reports as an offset from its own start of the call. It is
        // deliberately not `attempt_started_at` above, the deadline stamp
        // taken before credential resolution: anchoring there would move the
        // recorded send time earlier by however long the resolver took.
        let invoked_at = self.now();
        let attempt_timer = AgentSegmentTimer::start(invoked_at);
        // What the provider billed for a model answer, whatever became of it.
        let mut billed = None;
        let invoked = self
            .invoke(
                scope,
                attempt_intent,
                &granted,
                credential.as_ref(),
                &mut billed,
            )
            .await;
        drop(credential);
        // The three attributes a retention policy selects on, and the reason
        // each is here: the resolved status carries `indeterminate`, which
        // specification 17.9 requires to be retainable; the attempt number is
        // what "excessive retry" means; and the settings revision is what
        // "a newly deployed version under investigation" means.
        // The attempt exports under the identity the run can derive from the
        // effect record alone, so an indeterminate transition recorded on
        // another node can link to exactly this attempt
        // ([specification 17.9](../../../docs/plans/rakka-agent/spec.md)).
        let mut attempt_segment = attempt_timer
            .close(AgentSegmentOperation::EffectDispatch {
                effect_kind: intent.kind().as_label(),
            })
            .attribute(SEGMENT_ATTR_EFFECT_ATTEMPT, attempt.to_string())
            .attribute(
                SEGMENT_ATTR_SETTINGS_REVISION,
                granted.grant.settings_revision.get().to_string(),
            );
        if let Some(identity) = intent.attempt_span_identity(attempt) {
            attempt_segment = attempt_segment.span_id(identity.span_id);
        }
        let attempt_segment = match &invoked {
            Ok(outcome) => attempt_segment
                .attribute(
                    SEGMENT_ATTR_EFFECT_STATUS,
                    outcome.resolved_status().as_label(),
                )
                .ok(),
            Err(error) => attempt_segment.failed("rakka.agent.dispatch", error.code()),
        };
        // Provider-reported usage rides the attempt that produced it, so a
        // token count and the latency that produced it are one record. A
        // refused answer's does too: it is the only trace of the tokens an
        // attempt used when the run hears of another one (issue #358).
        let attempt_segment = match billed {
            Some(usage) => attempt_segment.usage(usage),
            None => attempt_segment,
        };
        let attempt_segment = match &invoked {
            Ok(AgentRunEffectOutcome::Model { turn }) => {
                attempt_segment.model_response(AgentModelResponseMetadata {
                    model: turn.response_model.clone(),
                    finish_reason: turn.finish_reason.clone(),
                })
            }
            _ => attempt_segment,
        };
        self.close_segment(scope, &intent.telemetry, attempt_segment);

        if !self.survives(AgentDispatchWindow::AfterInvocation) {
            return Ok(ClaimStep::Concluded(ClaimConclusion::Died));
        }

        let outcome = match invoked {
            // A failure is told what its refused answer billed. A completed
            // call carries it on its turn, and is returned unchanged.
            Ok(outcome) => outcome.with_usage(billed),
            Err(error @ AgentDispatchError::OutcomeUnknown { .. }) => {
                return self
                    .settle_unknown_outcome(
                        scope, claim, intent, attempt, invoked_at, &error, billed, pass,
                    )
                    .await;
            }
            Err(error) => {
                return self
                    .record_attempt_failure(
                        scope,
                        &claim,
                        intent,
                        attempt,
                        error.code(),
                        &error.to_string(),
                        collaborator_reason(&error),
                        billed,
                        matches!(error, AgentDispatchError::Definitive { .. }),
                        pass,
                    )
                    .await
                    .map(ClaimStep::Concluded);
            }
        };

        self.deliver_outcome(scope, intent, attempt, claim.fencing_token, outcome, pass)
            .await?;

        if !self.survives(AgentDispatchWindow::AfterResultDelivery) {
            return Ok(ClaimStep::Concluded(ClaimConclusion::Died));
        }

        if let Err(row) = self
            .settle_outbox(scope, &message_id, InboxWrite::Succeeded)
            .await?
        {
            // The outcome was delivered before this write.
            return self
                .conclude_on_finished_row(&claim, &row, None, pass)
                .await
                .map(ClaimStep::Concluded);
        }
        self.fleet.complete_claim(&claim).await?;
        Ok(ClaimStep::Concluded(ClaimConclusion::Settled))
    }

    /// Recovery of an attempt that wrote durable `Started` and disappeared,
    /// per the intent's safety class
    /// ([specification 11.5](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// `started` is how many of the ticket's attempts have started, which the
    /// run is told when the recovery ends without another attempt. It is
    /// `attempt` where the row was left `Dispatching`, and one fewer where a
    /// `Reconcileable` intent's row was left `Failed`: that row already
    /// counted the attempt being asked about, and a finding of "not executed"
    /// on it goes straight to the next attempt (issue #195).
    #[allow(clippy::too_many_arguments)]
    async fn recover_ambiguous(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        started: u32,
        winding_down: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimStep> {
        match intent.safety.class() {
            AgentEffectSafetyClass::ReadOnly => {
                if winding_down {
                    // A read-only outcome cannot matter to a cancelled run:
                    // discarding it abandons nothing consequential.
                    self.settle_ticket_cancelled(scope, &claim, "run-cancelled", pass)
                        .await?;
                    self.deliver_outcome(
                        scope,
                        intent,
                        started,
                        claim.fencing_token,
                        AgentRunEffectOutcome::Cancelled {
                            reason: "run-cancelled".to_string(),
                        },
                        pass,
                    )
                    .await?;
                    return Ok(ClaimStep::Concluded(ClaimConclusion::Settled));
                }
                self.retry_ambiguous(scope, claim, intent, &WORKER_LOST, None, pass)
                    .await
            }
            AgentEffectSafetyClass::Idempotent => {
                // Retry with the generation's external idempotency key — the
                // key rides the durable intent, so every attempt of this
                // generation hands the target the same one. Under a wind-down
                // the retry still runs: it is the truthful way to learn what
                // the ambiguous attempt did, and the target deduplicates it.
                self.retry_ambiguous(scope, claim, intent, &WORKER_LOST, None, pass)
                    .await
            }
            AgentEffectSafetyClass::Reconcileable => {
                self.reconcile_ambiguous(
                    scope,
                    claim,
                    intent,
                    attempt,
                    started,
                    winding_down,
                    &WORKER_LOST,
                    pass,
                )
                .await
            }
            AgentEffectSafetyClass::NonIdempotent => {
                // Exactly one durable Indeterminate, and no automatic
                // re-invocation — cancellation requested or not. Delivery is
                // deduplicated on the derived result operation id and fenced
                // by the run's effect record, so a second recovery pass
                // resolves to the same single outcome.
                //
                // Through `park_indeterminate` rather than beside it. This arm
                // used to hand-roll the same delivery, counter, and ticket
                // settlement without the segment, so the *canonical* indeterminate
                // — a non-idempotent effect whose worker died after the durable
                // `Started` write — was the one case a retention policy keyed on
                // `rakka.agent.effect.status = indeterminate` retained nothing
                // for. One outcome, one code path.
                self.park_indeterminate(
                    scope,
                    claim,
                    intent,
                    attempt,
                    "dispatcher-lost-after-started",
                    "the attempt may have invoked the target; its outcome must be reconciled",
                    pass,
                )
                .await
                .map(ClaimStep::Concluded)
            }
        }
    }

    /// Settles an attempt whose executor reported that the target may have
    /// acted and the outcome is unknown, by the intent's safety class
    /// ([specification 11.5](../../../docs/plans/rakka-agent/spec.md)): the
    /// table [`Self::recover_ambiguous`] applies to an attempt whose worker
    /// died after `Started`, with the executor's code in place of the
    /// worker-loss code.
    ///
    /// A read-only or idempotent effect records a failed attempt and is
    /// retried under its budget with the same idempotency key, exactly as an
    /// invocation failure is; a reconcileable one asks the reconciler now; a
    /// non-idempotent one parks for reconciliation and is never re-invoked.
    /// This runs only from a fresh attempt, which the wind-down fence has
    /// already admitted, so the worker-loss path's wind-down arm does not
    /// apply.
    ///
    /// `billed` is set only for a model call whose *review* ended unknown: the
    /// adapter's own errors are never unknown outcomes, so the answer was read
    /// before.
    #[allow(clippy::too_many_arguments)]
    async fn settle_unknown_outcome(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        invoked_at: AgentTimestampMillis,
        error: &AgentDispatchError,
        billed: Option<AgentModelUsage>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimStep> {
        let AgentDispatchError::OutcomeUnknown {
            code,
            message,
            report,
        } = error
        else {
            unreachable!("only an unknown outcome is settled here");
        };
        match intent.safety.class() {
            AgentEffectSafetyClass::ReadOnly | AgentEffectSafetyClass::Idempotent => self
                .record_attempt_failure(
                    scope,
                    &claim,
                    intent,
                    attempt,
                    code,
                    &error.to_string(),
                    None,
                    billed,
                    false,
                    pass,
                )
                .await
                .map(ClaimStep::Concluded),
            AgentEffectSafetyClass::Reconcileable => {
                // An attempt the reconciliation finds not executed is burned
                // under the executor's code, not a lost dispatcher's.
                let line = bounded_failure_line("", code, message);
                let ambiguity = Ambiguity {
                    code,
                    line: &line,
                    under_this_claim: true,
                };
                // A finding of not executed hands the next attempt back
                // ([`ClaimStep::Invoke`]); it is not made from here.
                self.reconcile_ambiguous(
                    scope, claim, intent, attempt, attempt, false, &ambiguity, pass,
                )
                .await
            }
            AgentEffectSafetyClass::NonIdempotent => {
                // Only the park records what the executor knew: a retried
                // attempt is replaced by the next one, and a reconciler's park
                // records the reconciler's own code.
                let (reason, evidence) = match report.as_deref() {
                    Some(report) => (
                        report.reason.clone(),
                        unknown_outcome_evidence(report, invoked_at),
                    ),
                    None => (None, None),
                };
                self.park_indeterminate_with(
                    scope,
                    claim,
                    intent,
                    attempt,
                    code,
                    message,
                    reason,
                    evidence,
                    ParkedTicket::BothLayers,
                    pass,
                )
                .await
                .map(ClaimStep::Concluded)
            }
        }
    }

    /// Burns one attempt for the ambiguous loss, then — if the intent's budget
    /// still permits — hands the next attempt back to be made
    /// ([`ClaimStep::Invoke`]). `ambiguity` names why the outcome was
    /// unknown: the row's line, and the code an exhausted generation carries.
    /// `bound_from` is handed on with the next attempt.
    async fn retry_ambiguous(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        ambiguity: &Ambiguity<'_>,
        bound_from: Option<AgentTimestampMillis>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimStep> {
        let timer = AgentSegmentTimer::start(self.now());
        let message_id = OutboxMessageId::new(claim.effect_id.as_str());
        let event = match self
            .settle_outbox(
                scope,
                &message_id,
                InboxWrite::Failed {
                    line: ambiguity.line,
                    timed_out: true,
                },
            )
            .await?
        {
            Ok(event) => event,
            Err(row) => {
                let owed = OwedOutcome {
                    scope,
                    intent,
                    attempt: row.attempts().attempts(),
                    outcome: AgentRunEffectOutcome::exhausted(
                        ambiguity.code.to_string(),
                        AMBIGUOUS_BUDGET_SPENT_MESSAGE.to_string(),
                    ),
                };
                return self
                    .conclude_on_finished_row(&claim, &row, Some(owed), pass)
                    .await
                    .map(ClaimStep::Concluded);
            }
        };
        pass.failed_attempts += 1;

        if let WorkflowTelemetryEvent::OutboxDispatchExhausted { attempts, .. } = &event {
            let attempts = *attempts;
            self.fleet.record_claim_failure(&claim, &event).await?;
            let outcome = AgentRunEffectOutcome::exhausted(
                ambiguity.code.to_string(),
                AMBIGUOUS_BUDGET_SPENT_MESSAGE.to_string(),
            );
            let status = outcome.resolved_status();
            self.deliver_outcome(scope, intent, attempts, claim.fencing_token, outcome, pass)
                .await?;
            // Spending the last of a generation's budget on ambiguous losses
            // is a terminal decision the attempt segments cannot describe:
            // every attempt that reached this arm was lost before it could
            // close one, and the invocation that would have closed the last
            // never ran. Without this the generation ends with no span at all.
            self.close_segment(
                scope,
                &intent.telemetry,
                timer
                    .close(AgentSegmentOperation::EffectDispatch {
                        effect_kind: intent.kind().as_label(),
                    })
                    .attribute(SEGMENT_ATTR_EFFECT_STATUS, status.as_label())
                    .attribute(SEGMENT_ATTR_EFFECT_ATTEMPT, attempts.to_string())
                    .failed("rakka.agent.effect", ambiguity.code),
            );
            return Ok(ClaimStep::Concluded(ClaimConclusion::Settled));
        }

        // The budget permits another attempt: it runs now, under this claim,
        // as a fresh invocation, and the function that holds the claim makes
        // it. The attempt number moves past the burned one.
        let attempt = {
            let mut inbox = self.inbox(scope);
            inbox.recover().await?;
            inbox
                .inner()
                .state()
                .map_err(AgentInboxError::from)?
                .outbox_entry(&message_id)
                .map(|row| row.attempts().attempts())
                .unwrap_or(0)
                .saturating_add(1)
        };
        Ok(ClaimStep::Invoke {
            claim,
            attempt,
            bound_from,
        })
    }

    /// The next attempt of a reconcileable call whose last attempt failed and
    /// was counted, once the reconciler has found the call not executed
    /// (issue #195). Nothing is burned: the row counted the attempt asked
    /// about, and `attempt` is the one after it, inside the budget because a
    /// `Failed` row is one with a retry left.
    ///
    /// The row and the run are read again first ([`Self::read_claim`]),
    /// since the reconciler can be slow and others can write both meanwhile:
    /// a worker on a lapsed lease of its own, which may also have told the
    /// run, or the run putting a lost row back. What they say now decides:
    ///
    /// | The row and the run | The claim |
    /// |---|---|
    /// | what a claim that read them first settles with no attempt: a row gone, the ticket moved past, its intent resolved, a row put back, a finished row | settles it so |
    /// | `Failed`, counting the `counted` attempts the claim read | makes `attempt` |
    /// | anything else | ends as out of lease and writes nothing |
    ///
    /// The last is a row another worker's attempt has moved: one in flight,
    /// or one that failed after this claim read the row. Going on, the claim
    /// made a second call beside it under the number that worker had used.
    async fn retry_counted_attempt(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        counted: u32,
        attempt: u32,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimStep> {
        // Boxed: this is awaited inside the recovery, which every attempt of
        // a claim holds, and the read holds each of the conclusions above.
        match Box::pin(self.read_claim(scope, claim, pass)).await? {
            ClaimRead::Concluded(conclusion) => Ok(ClaimStep::Concluded(conclusion)),
            ClaimRead::Live { claim, row, .. } => {
                if row.status() == OutboxStatus::Failed && row.attempts().attempts() == counted {
                    Ok(ClaimStep::Invoke {
                        claim,
                        attempt,
                        bound_from: None,
                    })
                } else {
                    Ok(ClaimStep::Concluded(ClaimConclusion::OutOfLease))
                }
            }
        }
    }

    /// Queries the reconciliation protocol before any retry
    /// ([specification 11.5](../../../docs/plans/rakka-agent/spec.md):
    /// "retry only when proven absent").
    ///
    /// `attempt` is one more than the attempts the ticket's row counts: the
    /// attempt a burned finding is recorded as, and the next attempt when
    /// there is nothing to burn. `started` is how many of the ticket's
    /// attempts have started, and is what the run is told when the recovery
    /// ends without another attempt: a finding of "executed", a park at once,
    /// a cancellation. The two are equal where the row has not counted the
    /// attempt asked about. `started` is one fewer where the row counted it
    /// when it failed ([`Self::recover_ambiguous`], issue #195).
    ///
    /// A finding is acted on only while the claim's lease is still current
    /// (issue #212). One that comes after the lease lapsed, whatever it is,
    /// ends the claim out of lease with nothing written, and the claim that
    /// follows asks again.
    #[allow(clippy::too_many_arguments)]
    async fn reconcile_ambiguous(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        started: u32,
        winding_down: bool,
        ambiguity: &Ambiguity<'_>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimStep> {
        let Some(protocol) = intent.safety.reconciliation_protocol().cloned() else {
            // The spec validation makes this unreachable; parking is the only
            // honest fallback for a record that somehow lost its protocol.
            return self
                .park_indeterminate(
                    scope,
                    claim,
                    intent,
                    started,
                    "reconciliation-protocol-missing",
                    INDETERMINATE_OUTCOME_MESSAGE,
                    pass,
                )
                .await
                .map(ClaimStep::Concluded);
        };
        let Some(reconciler) = self.reconciler.clone() else {
            return self
                .park_indeterminate(
                    scope,
                    claim,
                    intent,
                    started,
                    "reconciler-missing",
                    INDETERMINATE_OUTCOME_MESSAGE,
                    pass,
                )
                .await
                .map(ClaimStep::Concluded);
        };

        let finding = reconciler.reconcile(&protocol, scope, intent).await?;
        // The reconciler can answer after the claim's lease lapsed, and by
        // then another worker may hold the ticket and have the attempt out.
        // Acted on, a late `Unknown` recorded a failure over that worker's
        // call and could park a call that succeeded, and a late `Executed`
        // was delivered beside it. So whatever the finding, the claim acts on
        // it only while its lease is still current, and otherwise ends here,
        // writes nothing, and leaves the ticket to the claim that follows,
        // which asks again (issue #212). An attempt this claim asked about
        // stays as the row holds it, and the claim that follows counts it
        // once.
        //
        // Only that the lease has not lapsed is asked, not that it covers
        // what follows: every claim on this path starts with the
        // reconciler's question, so one whose lease could not cover the
        // question and a whole attempt would never make one, and nothing
        // would ever retry the effect (issue #195). The lease has to cover
        // the reconciler's answer: a reconciler that always answers slower
        // than the lease is asked once by each claim, and the call waits.
        if !self.fleet.is_current_claim_for(&claim, 0)? {
            // As a late authority answer: named here, because the pass only
            // counts it. An executed finding's outcome is content, and stays
            // out of the log.
            tracing::warn!(
                effect_id = intent.effect_id.as_str(),
                generation = %intent.generation,
                attempt,
                worker = self.worker_id.as_str(),
                fence = claim.fencing_token,
                answer = match &finding {
                    AgentReconciliationFinding::Executed { .. } => "executed",
                    AgentReconciliationFinding::NotExecuted => "not-executed",
                    AgentReconciliationFinding::Unknown => "unknown",
                },
                "the reconciler answered after the claim's lease lapsed; the finding is not \
                 acted on, and the next claim asks again"
            );
            return Ok(ClaimStep::Concluded(ClaimConclusion::OutOfLease));
        }
        match finding {
            AgentReconciliationFinding::Executed { outcome } => {
                if let Err(error) =
                    intent.check_outcome(&outcome, AgentEffectOutcomeSource::Dispatcher)
                {
                    // The reconciler is application code, and an outcome that
                    // belongs to another kind of effect or another call or
                    // cell establishes nothing about this one. The run would
                    // refuse it, and the ticket would be claimed and the
                    // protocol asked again without bound, so it is handled as
                    // the `Unknown` finding it is, under the mismatch code.
                    tracing::warn!(
                        effect_id = intent.effect_id.as_str(),
                        generation = %intent.generation,
                        %error,
                        "the reconciler's outcome does not belong to the effect; handled as unknown"
                    );
                    return self
                        .settle_unknown_finding(
                            scope,
                            claim,
                            intent,
                            attempt,
                            started,
                            winding_down,
                            &OUTCOME_MISMATCH,
                            pass,
                        )
                        .await
                        .map(ClaimStep::Concluded);
                }
                // The authoritative outcome, recorded without re-invocation,
                // for the attempts that started: the claim makes none.
                self.deliver_outcome(scope, intent, started, claim.fencing_token, *outcome, pass)
                    .await?;
                let message_id = OutboxMessageId::new(claim.effect_id.as_str());
                if let Err(row) = self
                    .settle_outbox(scope, &message_id, InboxWrite::Succeeded)
                    .await?
                {
                    // The reconciled outcome was delivered before this write.
                    return self
                        .conclude_on_finished_row(&claim, &row, None, pass)
                        .await
                        .map(ClaimStep::Concluded);
                }
                self.fleet.complete_claim(&claim).await?;
                Ok(ClaimStep::Concluded(ClaimConclusion::Settled))
            }
            AgentReconciliationFinding::NotExecuted => {
                if winding_down && !intent.kind().exempt_from_wind_down_fence() {
                    // Proven absent, and the run wants nothing further. That
                    // is so only of an effect the wind-down's fence applies
                    // to. A compensation or a workflow cancel is what the
                    // wind-down is waiting for, and a memory promotion or a
                    // claim append is accepted after the run has ended:
                    // cancelling one here left it `Cancelled` with budget
                    // unspent, for a worker lost after `Started` and for a
                    // claim that ran out of lease alike (issue #171).
                    //
                    // The run is told the attempts that started. Where the
                    // row had already counted the attempt asked about, the
                    // one this claim was about to make is not among them
                    // (issue #182).
                    self.settle_ticket_cancelled(scope, &claim, "run-cancelled", pass)
                        .await?;
                    self.deliver_outcome(
                        scope,
                        intent,
                        started,
                        claim.fencing_token,
                        AgentRunEffectOutcome::Cancelled {
                            reason: "run-cancelled".to_string(),
                        },
                        pass,
                    )
                    .await?;
                    return Ok(ClaimStep::Concluded(ClaimConclusion::Settled));
                }
                // Another attempt under the same claim needs a lease that
                // covers it, not only one that is current, as every finding
                // needs above. Nothing renews the claim being run, and once
                // its lease has lapsed any worker may take the ticket, ask the
                // reconciler while this claim's attempt is in flight, be told
                // "not executed", and invoke beside it. So the claim asks
                // whether its lease is still active for the length of one
                // more attempt, and ends here when it is not (issue #171).
                //
                // It ends before the burn and writes nothing: the row stays
                // `Dispatching`, the claim that follows asks the reconciler
                // about this attempt and burns it, and the budget counts it
                // once. A claim's first attempt after the answer needs only
                // the current lease found above (issue #195).
                //
                // The next attempt's bound is counted from this instant, read
                // before the fleet reads its own clock, so the deadline it is
                // handed is inside the lease the fleet just answered for.
                let asked_at = self.now();
                let another_follows = ambiguity.under_this_claim && attempt < intent.max_attempts;
                if another_follows
                    && !self
                        .fleet
                        .is_current_claim_for(&claim, intent.timeout_ms.unwrap_or(0))?
                {
                    return Ok(ClaimStep::Concluded(ClaimConclusion::OutOfLease));
                }
                // Proven absent: a retry is a fresh invocation, under budget.
                // A row that counted the attempt asked about when it failed
                // has nothing to burn, and the next attempt is made at once:
                // burning it again charged that attempt twice and spent a
                // budget of six in three calls (issue #195).
                if started < attempt {
                    return self
                        .retry_counted_attempt(scope, claim, started, attempt, pass)
                        .await;
                }
                // An attempt the row has not counted reached a durable
                // `Started`, and is counted before the retry. Counting it is
                // also what moves the retry past it: handed back uncounted,
                // a claim whose own attempt ended unknown would make that
                // same attempt again, without end.
                self.retry_ambiguous(
                    scope,
                    claim,
                    intent,
                    ambiguity,
                    another_follows.then_some(asked_at),
                    pass,
                )
                .await
            }
            AgentReconciliationFinding::Unknown => self
                .settle_unknown_finding(
                    scope,
                    claim,
                    intent,
                    attempt,
                    started,
                    winding_down,
                    &RECONCILIATION_UNKNOWN,
                    pass,
                )
                .await
                .map(ClaimStep::Concluded),
        }
    }

    /// Settles a reconciliation finding that establishes nothing about the
    /// intent: the reconciler's `Unknown`, or an `Executed` whose outcome does
    /// not belong to it. `finding` holds the burned attempt's failure line
    /// and the codes the two parks carry; the line is what a later reader of
    /// the exhausted row recognizes the finding by
    /// ([`owed_outcome`]).
    ///
    /// Either park settles the ticket, once: [`Self::park_indeterminate`]
    /// records the claim's end as cancelled `indeterminate`, as every park
    /// does, so the spent-budget branch records nothing for the claim before
    /// it. A second record of the same claim is fenced, and the pass that
    /// parked would answer an error.
    ///
    /// `attempt` and `started` are [`Self::reconcile_ambiguous`]'s. A
    /// winding-down run's park is made at once and charged `started`. On a
    /// live run the finding burns an attempt whatever row it was asked about,
    /// which is what keeps the queries inside the budget while the
    /// reconciler answers inside the lease (a later finding is not acted on
    /// and burns nothing, issue #212), and a park after a
    /// burn that spent the budget is charged what the row then counts:
    /// `attempt`.
    #[allow(clippy::too_many_arguments)]
    async fn settle_unknown_finding(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        started: u32,
        winding_down: bool,
        finding: &UnknownFinding,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        let UnknownFinding {
            line,
            winding_down_code,
            exhausted_code,
        } = *finding;
        if winding_down {
            // A cancelled run cannot wait for a better answer forever; the
            // outcome is unknown and consequential, so it parks for the
            // explicit decision (scenario 57), charged the attempts that
            // started (issue #195).
            return self
                .park_indeterminate(
                    scope,
                    claim,
                    intent,
                    started,
                    winding_down_code,
                    INDETERMINATE_OUTCOME_MESSAGE,
                    pass,
                )
                .await;
        }
        // Burn an attempt and leave the row retry-scheduled. A `Reconcileable`
        // row re-enters recovery as ambiguous, so the later claim queries the
        // protocol again rather than invoking; a spent budget parks the
        // generation.
        let message_id = OutboxMessageId::new(claim.effect_id.as_str());
        let event = match self
            .settle_outbox(
                scope,
                &message_id,
                InboxWrite::Failed {
                    line,
                    timed_out: true,
                },
            )
            .await?
        {
            Ok(event) => event,
            Err(row) => {
                // The finding established nothing, and the row's budget is
                // spent: the run is told the outcome is unknown, as a park
                // tells it.
                let owed = OwedOutcome {
                    scope,
                    intent,
                    attempt,
                    outcome: AgentRunEffectOutcome::indeterminate(
                        bounded_failure_code(exhausted_code),
                        bounded_failure_detail(INDETERMINATE_OUTCOME_MESSAGE),
                    ),
                };
                return self
                    .conclude_on_finished_row(&claim, &row, Some(owed), pass)
                    .await;
            }
        };
        pass.failed_attempts += 1;
        if matches!(
            event,
            WorkflowTelemetryEvent::OutboxDispatchExhausted { .. }
        ) {
            // The budget is spent: the park settles the ticket and records
            // the claim's end, so nothing is recorded for the claim here.
            return self
                .park_indeterminate(
                    scope,
                    claim,
                    intent,
                    attempt,
                    exhausted_code,
                    INDETERMINATE_OUTCOME_MESSAGE,
                    pass,
                )
                .await;
        }
        self.fleet.record_claim_failure(&claim, &event).await?;
        Ok(ClaimConclusion::Settled)
    }

    /// Parks one generation as indeterminate, with nothing known beyond its
    /// code, and revokes its dispatch eligibility.
    #[allow(clippy::too_many_arguments)]
    async fn park_indeterminate(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        code: &str,
        message: &str,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        self.park_indeterminate_with(
            scope,
            claim,
            intent,
            attempt,
            code,
            message,
            None,
            None,
            ParkedTicket::BothLayers,
            pass,
        )
        .await
    }

    /// Parks one generation as indeterminate with what is known about it, and
    /// revokes its dispatch eligibility.
    ///
    /// `ticket` says how the claim's ticket is ended once the run has been
    /// told: at the outbox row and the fleet entry, or at the fleet entry
    /// alone when the row is gone ([`Self::conclude_on_missing_row`]).
    #[allow(clippy::too_many_arguments)]
    async fn park_indeterminate_with(
        &mut self,
        scope: &AgentRunScope,
        claim: AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        code: &str,
        message: &str,
        reason: Option<crate::failure::AgentFailureReason>,
        evidence: Option<AgentUnknownOutcomeEvidence>,
        ticket: ParkedTicket,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        self.tell_indeterminate(
            scope,
            intent,
            attempt,
            ToldUnder::HeldClaim(claim.fencing_token),
            code,
            message,
            reason,
            evidence,
            pass,
        )
        .await?;
        match ticket {
            ParkedTicket::BothLayers => {
                self.settle_ticket_cancelled(scope, &claim, PARKED_INDETERMINATE, pass)
                    .await?;
            }
            ParkedTicket::FleetOnly => self.settle_orphan_claim(&claim, pass).await?,
            ParkedTicket::ReplacedRow => {
                self.settle_ticket_cancelled(scope, &claim, TICKET_ROW_MISSING, pass)
                    .await?;
            }
        }
        Ok(ClaimConclusion::Settled)
    }

    /// Tells the run one generation is indeterminate: the delivery, the
    /// park's segment and its count, and no ticket.
    ///
    /// The segment and the count are of a park the run took on this tell, and
    /// no other ([`Self::run_took_the_park`], issue #297). The run may hold
    /// another word for the generation by now, and the tell then changed
    /// nothing. The caller ends the ticket either way.
    ///
    /// Every park a pass decides goes through here, so each one is the same
    /// outcome on the run, the same segment and the same count. (Two more
    /// words the run takes as a park do not: an unknown finding whose row
    /// another worker had finished ([`Self::conclude_on_finished_row`]), and
    /// a handoff send's exhausted budget.) A park under a claim ends
    /// the claim's ticket afterwards ([`Self::park_indeterminate_with`]).
    /// The wind-down fence parks without a claim, for a ticket no claim
    /// will come for ([`Self::settle_waited_effects`]), and has no ticket to end.
    #[allow(clippy::too_many_arguments)]
    async fn tell_indeterminate(
        &mut self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        attempt: u32,
        under: ToldUnder,
        code: &str,
        message: &str,
        reason: Option<crate::failure::AgentFailureReason>,
        evidence: Option<AgentUnknownOutcomeEvidence>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<()> {
        let timer = AgentSegmentTimer::start(self.now());
        let applied = self
            .deliver_outcome(
                scope,
                intent,
                attempt,
                under.fence(),
                // Bounded here rather than at the callers: one of them composes
                // this message from an application refusal, and a bound that
                // depends on every caller remembering it is not a bound.
                AgentRunEffectOutcome::indeterminate(
                    bounded_failure_code(code),
                    bounded_failure_detail(message),
                )
                .with_reason(reason)
                .with_evidence(evidence),
                pass,
            )
            .await?;
        if !self.run_took_the_park(scope, intent, under, applied).await {
            return Ok(());
        }
        // An indeterminate outcome is an error event a retention policy must
        // be able to keep ([specification 17.9]) — and it is the one outcome
        // the dispatch attempt's own segment cannot describe, because the
        // attempt did not conclude: this is the *decision* that its outcome is
        // unknowable, taken after the fact and often on a different worker.
        // The park links the attempt whose outcome could not be established
        // and, forward, the reconciliation decision the run now waits for: the
        // decision's identity is derived from the checkpoint id, which is a
        // pure function of the effect and generation, so it can be named here
        // before the run has even opened the checkpoint.
        let mut links = Vec::new();
        if let Some(ambiguous) = intent.attempt_span_identity(attempt) {
            links.push(agent_span_link(&ambiguous, LINK_KIND_AMBIGUOUS_ATTEMPT));
        }
        let checkpoint_id = AgentCheckpoint::id_for_effect(
            &intent.effect_id,
            intent.generation,
            AgentCheckpointKind::IndeterminateEffectReconciliation,
        );
        if let Some(decision) =
            AgentCheckpoint::resolve_span_identity(&intent.telemetry, &checkpoint_id)
        {
            links.push(agent_span_link(
                &decision,
                LINK_KIND_RECONCILIATION_DECISION,
            ));
        }
        self.close_segment(
            scope,
            &agent_linked_telemetry_context(&intent.telemetry, links),
            timer
                .close(AgentSegmentOperation::EffectDispatch {
                    effect_kind: intent.kind().as_label(),
                })
                .attribute(
                    SEGMENT_ATTR_EFFECT_STATUS,
                    AgentRunEffectStatus::Indeterminate.as_label(),
                )
                .attribute(SEGMENT_ATTR_EFFECT_ATTEMPT, attempt.to_string())
                .failed("rakka.agent.effect", bounded_failure_code(code)),
        );
        pass.parked_indeterminate += 1;
        Ok(())
    }

    /// Whether the run's record holds the generation parked on the word this
    /// dispatcher just told it.
    ///
    /// The reply alone does not say. Every worker's word for a generation
    /// carries one operation id, so a duplicate can be another worker's
    /// result or park; it can also be this very park, applied by a delivery
    /// that lost its first answer and applied the command again. And an
    /// applied word is not always a park: a handoff send whose transfer the
    /// task already answered is recorded as executed, whatever it is told. So
    /// the record is read: the generation, its status, and the fencing token
    /// of the claim that last spoke for it.
    ///
    /// That token says whose word it was only while the teller holds the
    /// claim. Told for an ended ticket, it is the ticket's last one, which
    /// every worker that sweeps the run passes too, so there only a word the
    /// run `applied` on this delivery is this dispatcher's.
    ///
    /// The answer decides a segment and a count and nothing else. A read that
    /// fails is therefore no failure of the pass, and the reply stands in for
    /// it: a word the run `applied` on this delivery is taken for a park, and
    /// one it answered as a duplicate or refused is not.
    async fn run_took_the_park(
        &self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        under: ToldUnder,
        applied: bool,
    ) -> bool {
        if !applied && matches!(under, ToldUnder::EndedTicket(_)) {
            return false;
        }
        match self.run_state(scope).await {
            Ok(state) => state
                .as_ref()
                .and_then(AgentRunState::loop_state)
                .is_some_and(|held| {
                    held.effects().iter().any(|effect| {
                        effect.effect_id == intent.effect_id
                            && effect.generation == intent.generation
                            && effect.status == AgentRunEffectStatus::Indeterminate
                            && effect.last_fence == Some(under.fence())
                    })
                }),
            Err(_) => applied,
        }
    }

    /// Routes one authority refusal to its truthful settlement: a transient
    /// refusal defers the ticket without spending anything durable; a
    /// definitive one settles the generation per
    /// [`Self::settle_refused_before_started`]. Every refusal routed here
    /// comes before `Started`.
    #[allow(clippy::too_many_arguments)]
    async fn settle_refusal(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        refusal: &AgentAuthorityRefusal,
        possibly_executed: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        if refusal.retryable {
            return self
                .defer_dispatch(claim, attempt, &refusal.code, &refusal.message, pass)
                .await;
        }
        self.settle_refused_before_started(
            scope,
            claim,
            intent,
            attempt,
            refusal,
            possibly_executed,
            pass,
        )
        .await
    }

    /// Settles one definitive refusal of `attempt` made before its `Started`
    /// (issue #196), per [`Self::settle_undispatchable`].
    ///
    /// The refused attempt did not start, so the run is told the attempts
    /// before it, which the row counts by then.
    ///
    /// The refusal is delivered, or parked, only while the claim's lease is
    /// still current. The authority can answer after the lease lapsed, and
    /// by then another worker may hold the ticket and have made the attempt
    /// this one refused, or have it out. Told now, the run would fail beside
    /// that attempt, and the ticket cancelled with it would lose that
    /// attempt's outcome. So the claim ends as one out of lease does,
    /// writing nothing more (a lost attempt it counted first stays counted),
    /// and the ticket is left to the claim that follows.
    /// A worker that stalls between this check and the delivery can still
    /// deliver.
    ///
    /// Since issue #207 the authority's refusals arrive here already checked,
    /// right after the authority answered
    /// ([`AgentRunEffectDispatcher::authorize_attempt`]), and nothing is
    /// written or called in between, so this check reads the same lease
    /// again. It is the model-policy conflict's own check: that refusal is
    /// decided before any authority is asked.
    #[allow(clippy::too_many_arguments)]
    async fn settle_refused_before_started(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        refusal: &AgentAuthorityRefusal,
        possibly_executed: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        if !self.fleet.is_current_claim_for(claim, 0)? {
            tracing::warn!(
                effect_id = intent.effect_id.as_str(),
                generation = %intent.generation,
                attempt,
                worker = self.worker_id.as_str(),
                fence = claim.fencing_token,
                code = bounded_failure_code(&refusal.code).as_str(),
                "the attempt was refused after the claim's lease lapsed; the refusal is not \
                 delivered, and the next claim decides again"
            );
            return Ok(ClaimConclusion::OutOfLease);
        }
        self.settle_undispatchable(
            scope,
            claim,
            intent,
            attempt.saturating_sub(1),
            refusal,
            possibly_executed,
            pass,
        )
        .await
    }

    /// Settles one undispatchable attempt truthfully. When no prior attempt
    /// of the generation can have executed, the generation fails with the
    /// refusal's stable code and the ticket cancels — nothing was invoked.
    /// When a prior attempt *may* have executed — the refusal arrived on the
    /// recovery retry of an ambiguous idempotent loss — the generation parks
    /// `Indeterminate` under the same code instead: the refusal prevented the
    /// truth-finding retry, so "failed, nothing invoked" would erase exactly
    /// the ambiguity [specification 11.5](../../../docs/plans/rakka-agent/spec.md)
    /// preserves, and the explicit reconciliation decision stays owed.
    ///
    /// `started` is how many of the generation's attempts have started, which
    /// is what the run is told and charges: a refusal before `Started` does
    /// not count the attempt it refused, and one after it does (issue #196).
    /// A park's `ambiguous-attempt` link is to the last attempt that started:
    /// after a refusal before `Started`, the attempt before the refused one,
    /// which may have executed; after `credential-resolver-missing`, the
    /// refused attempt itself, which invoked nothing.
    #[allow(clippy::too_many_arguments)]
    async fn settle_undispatchable(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        intent: &AgentRunEffect,
        started: u32,
        refusal: &AgentAuthorityRefusal,
        possibly_executed: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        if possibly_executed {
            let message = format!(
                "a prior attempt may have invoked the target, and the recovery retry was \
                 refused ({}); an explicit reconciliation decision is owed",
                bounded_failure_detail(&refusal.message)
            );
            return self
                .park_indeterminate(
                    scope,
                    claim.clone(),
                    intent,
                    started,
                    &refusal.code,
                    &message,
                    pass,
                )
                .await;
        }
        self.refuse_dispatch(scope, claim, intent, started, refusal, pass)
            .await
    }

    /// Defers one claimed ticket without spending anything durable at the
    /// outbox: no attempt is burned — the budget keeps meaning "external
    /// invocation attempts" — and no `Failed` row is written that recovery
    /// could misread as a possibly-executed attempt. Only the fleet entry is
    /// rescheduled, so the ticket is claimable again once the transient
    /// condition may have cleared.
    async fn defer_dispatch(
        &mut self,
        claim: &AgentDispatchClaim,
        attempt: u32,
        code: &str,
        message: &str,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        let event = WorkflowTelemetryEvent::OutboxDispatchRetried {
            message_id: OutboxMessageId::new(claim.effect_id.as_str()),
            attempt: attempt.saturating_sub(1),
            next_retry_at: self.clock.now().add_millis(self.retry_backoff_ms),
            // Both halves are application-supplied — an `AgentDispatchAuthority`
            // authors the refusal this carries — and deferral is the *retry*
            // path, so whatever lands here is re-persisted onto the shared
            // fleet index every backoff interval until the condition clears.
            message: bounded_failure_line("deferred: ", code, message),
        };
        self.fleet.record_claim_failure(claim, &event).await?;
        pass.deferred += 1;
        Ok(ClaimConclusion::Settled)
    }

    /// Records one failed attempt against the outbox's aligned retry budget,
    /// delivering the generation's `Exhausted` word when the budget is spent.
    ///
    /// `reason` is the collaborator's own code, when a collaborator failed the
    /// attempt; it rides the `Exhausted` word to the run's record and is
    /// written nowhere else.
    ///
    /// `billed` is what the provider billed for the model answer this attempt
    /// refused, when it said. It rides the same word, so the run is charged for
    /// the attempt that tells it and for no other: a failed attempt that
    /// leaves tries over tells the run nothing (issue #358).
    ///
    /// A `definitive` failure exhausts the entry on this attempt, whatever
    /// budget remains; it then follows the exhausted branch below exactly as
    /// a spent budget does.
    #[allow(clippy::too_many_arguments)]
    async fn record_attempt_failure(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        intent: &AgentRunEffect,
        attempt: u32,
        code: &str,
        message: &str,
        reason: Option<crate::failure::AgentFailureReason>,
        billed: Option<AgentModelUsage>,
        definitive: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        let message_id = OutboxMessageId::new(claim.effect_id.as_str());
        // Bounded once, here, so the outbox row, the fleet index entry, and
        // the `Exhausted` word all carry the same bounded code and detail —
        // and so does the line composed from them, which is the record the
        // documented bound actually describes.
        let code = bounded_failure_code(code);
        let detail = bounded_failure_detail(message);
        let line = bounded_failure_line("", &code, &detail);
        let write = if definitive {
            InboxWrite::Exhausted { line: &line }
        } else {
            InboxWrite::Failed {
                line: &line,
                timed_out: false,
            }
        };
        let event = match self.settle_outbox(scope, &message_id, write).await? {
            Ok(event) => event,
            Err(row) => {
                let owed = OwedOutcome {
                    scope,
                    intent,
                    attempt,
                    outcome: AgentRunEffectOutcome::exhausted(code.to_string(), detail)
                        .with_reason(reason)
                        .with_usage(billed),
                };
                return self
                    .conclude_on_finished_row(claim, &row, Some(owed), pass)
                    .await;
            }
        };
        pass.failed_attempts += 1;
        self.fleet.record_claim_failure(claim, &event).await?;

        if matches!(
            event,
            WorkflowTelemetryEvent::OutboxDispatchExhausted { .. }
        ) {
            self.deliver_outcome(
                scope,
                intent,
                attempt,
                claim.fencing_token,
                AgentRunEffectOutcome::exhausted(code.to_string(), detail)
                    .with_reason(reason)
                    .with_usage(billed),
                pass,
            )
            .await?;
        }
        Ok(ClaimConclusion::Settled)
    }

    /// Performs the bounded external invocation for one authorized intent.
    ///
    /// The grant is where the turn-bound settings of
    /// [specification 7.2](../../../docs/plans/rakka-agent/spec.md) reach the
    /// model call: the authority resolved the profile and sampling the current
    /// settings revision selects, and the request carries them along with the
    /// revision it validated. A guardrail-transformed tool call executes the
    /// transformed arguments, re-derived identically on every attempt of the
    /// generation — identically because the attempt was refused upstream
    /// unless the current chain revision matches the one the intent pinned at
    /// commit.
    /// The outcome the run receives for an executed tool or compensation,
    /// once the `ToolResponse` boundary has reviewed the result.
    ///
    /// The review sits here — after execution, before the outcome exists —
    /// because this is the last point at which the result is in memory and
    /// nothing durable has recorded it: the attempt segment, the delivery,
    /// the run's effect record, its session memory, and every later context
    /// snapshot all lie downstream. A refusal becomes a determinate `Failed`
    /// outcome under the refusal's stable code: the tool ran, its result is
    /// not admissible, and the effect fails exactly as a blocked request
    /// does — delivered once, never retried, so the target is never invoked
    /// again to produce a result the chain would refuse again.
    async fn reviewed_tool_outcome(
        &self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        tool: Option<&AgentToolId>,
        call_id: AgentToolCallId,
        content: AgentTaskContent,
    ) -> AgentDispatchResult<AgentRunEffectOutcome> {
        match self
            .authority
            .review_tool_response(scope, intent, tool, content)
            .await?
        {
            AgentToolResponseDecision::Accepted(review) => {
                for transform in &review.transforms {
                    tracing::info!(
                        effect_id = intent.effect_id.as_str(),
                        generation = %intent.generation,
                        stage = %transform.stage,
                        stage_revision = %transform.revision,
                        reason_code = %transform.reason_code,
                        "guardrail transform applied to the tool response"
                    );
                }
                for report in &review.reports {
                    tracing::info!(
                        effect_id = intent.effect_id.as_str(),
                        generation = %intent.generation,
                        stage = %report.stage,
                        stage_revision = %report.revision,
                        reason_code = %report.reason_code,
                        evidence = report
                            .evidence
                            .as_ref()
                            .map(|artifact| artifact.artifact_id.as_str()),
                        "guardrail report-only finding on the tool response"
                    );
                }
                Ok(AgentRunEffectOutcome::Tool {
                    call_id,
                    content: review.content,
                })
            }
            AgentToolResponseDecision::Refused(refusal) => {
                tracing::warn!(
                    effect_id = intent.effect_id.as_str(),
                    generation = %intent.generation,
                    code = %refusal.code,
                    "guardrail refused the tool response; the effect fails"
                );
                Ok(AgentRunEffectOutcome::failed(
                    bounded_failure_code(&refusal.code),
                    bounded_failure_detail(&refusal.message),
                )
                .with_reason(refusal.reason.clone()))
            }
        }
    }

    /// The outcome the run receives for a model call, once the
    /// `ModelResponse` boundary has reviewed the turn.
    ///
    /// The review sits here — after the call, after `validate`, before the
    /// outcome exists — for the reason [`Self::reviewed_tool_outcome`] sits
    /// where it does: this is the last point at which the turn is only in
    /// memory. A refusal becomes a determinate `Failed` outcome under the
    /// refusal's stable code: the model answered, its answer is not
    /// admissible, and the effect fails once, never retried.
    ///
    /// A response is always reviewed under the chain the authority *currently*
    /// holds, never one pinned at commit time: the intent's
    /// `guardrail_revision` pin is enforced for `Tool` requests only, because
    /// the pin exists to keep a transformed *request* payload identical across
    /// attempts of one generation — something a response review, which
    /// transforms nothing the outside world has already seen, never needs. So
    /// a chain upgraded while a run was parked reviews the next model response
    /// under the new chain by construction, with no dedicated proof.
    async fn reviewed_model_outcome(
        &self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        turn: AgentModelTurn,
    ) -> AgentDispatchResult<AgentRunEffectOutcome> {
        match self
            .authority
            .review_model_response(scope, intent, turn)
            .await?
        {
            AgentModelResponseDecision::Accepted(review) => {
                for transform in &review.transforms {
                    tracing::info!(
                        effect_id = intent.effect_id.as_str(),
                        generation = %intent.generation,
                        stage = %transform.stage,
                        stage_revision = %transform.revision,
                        reason_code = %transform.reason_code,
                        "guardrail transform applied to the model response"
                    );
                }
                for report in &review.reports {
                    tracing::info!(
                        effect_id = intent.effect_id.as_str(),
                        generation = %intent.generation,
                        stage = %report.stage,
                        stage_revision = %report.revision,
                        reason_code = %report.reason_code,
                        evidence = report
                            .evidence
                            .as_ref()
                            .map(|artifact| artifact.artifact_id.as_str()),
                        "guardrail report-only finding on the model response"
                    );
                }
                Ok(AgentRunEffectOutcome::Model {
                    turn: Box::new(review.turn),
                })
            }
            AgentModelResponseDecision::Refused(refusal) => {
                tracing::warn!(
                    effect_id = intent.effect_id.as_str(),
                    generation = %intent.generation,
                    code = %refusal.code,
                    "guardrail refused the model response; the effect fails"
                );
                Ok(AgentRunEffectOutcome::failed(
                    bounded_failure_code(&refusal.code),
                    bounded_failure_detail(&refusal.message),
                )
                .with_reason(refusal.reason.clone()))
            }
        }
    }

    async fn invoke(
        &self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        granted: &AgentGrantedDispatch,
        credential: Option<&AgentEphemeralCredential>,
        billed: &mut Option<AgentModelUsage>,
    ) -> AgentDispatchResult<AgentRunEffectOutcome> {
        match &intent.request {
            AgentRunEffectRequest::Model { context, profile } => {
                let mut request = AgentModelRequest::new(context.clone(), intent.turn)
                    .with_settings_revision(granted.grant.settings_revision)
                    .with_telemetry(intent.telemetry.clone());
                if let Some(sampling) = granted.sampling {
                    request = request.with_sampling(sampling);
                }
                let profile = granted.model_profile.clone().or_else(|| profile.clone());
                if let Some(profile) = profile {
                    request = request.with_profile(profile);
                }
                request = request.with_tools(granted.tools.clone());
                // No `unwrap_or_default`: an unprofiled deployment has no
                // model profile, and an empty string is not the name of one.
                let model_profile = request
                    .profile
                    .as_ref()
                    .map(|profile| profile.as_str().to_string());
                let timer = AgentSegmentTimer::start(self.now());
                let called = self.model.call_with(&request, credential).await;
                let segment = timer.close(AgentSegmentOperation::ModelInference { model_profile });
                self.close_segment(
                    scope,
                    &intent.telemetry,
                    match &called {
                        Ok(_) => segment.ok(),
                        Err(error) => segment.failed("rakka.agent.model", error.code()),
                    },
                );
                // Read before anything can refuse the turn. A stage of the
                // review never writes the usage (a transform that does is
                // refused), so this stays what the provider reported.
                *billed = match &called {
                    Ok(turn) => Some(turn.usage),
                    Err(error) => error.usage(),
                };
                let turn = called.map_err(|error| AgentDispatchError::Invocation {
                    code: error.code(),
                    message: error.to_string(),
                })?;
                turn.validate()
                    .map_err(|error| AgentDispatchError::Invocation {
                        code: error.code(),
                        message: error.to_string(),
                    })?;
                self.reviewed_model_outcome(scope, intent, turn).await
            }
            AgentRunEffectRequest::Tool { call } => {
                // The result settles under the intent's own call id, whatever
                // id a transformed call carries: the model asked for this
                // call, and the run records the answer against it.
                let call_id = call.call_id.clone();
                let call: &AgentToolCallRequest = granted.tool_call.as_deref().unwrap_or(call);
                // The tool name is a bounded class from the configured
                // registry, which 17.6 permits in a span name; the call's
                // arguments are not, and never leave the dispatch path.
                let timer = AgentSegmentTimer::start(self.now());
                let executed = self.tools.execute(scope, intent, call, credential).await;
                let segment = timer.close(AgentSegmentOperation::ExecuteTool {
                    tool_name: call.tool.as_str().to_string(),
                });
                self.close_segment(
                    scope,
                    &intent.telemetry,
                    match &executed {
                        Ok(_) => segment.ok(),
                        Err(error) => segment.failed("rakka.agent.tool", error.code()),
                    },
                );
                let content = executed?;
                self.reviewed_tool_outcome(scope, intent, Some(&call.tool), call_id, content)
                    .await
            }
            AgentRunEffectRequest::Compensation { compensation, .. } => {
                let Some(executor) = self.compensations.as_ref() else {
                    // Fail closed, definitively: nothing was invoked, an absent
                    // executor will not appear mid-generation, and the run's
                    // wind-down settles truthfully on the failure.
                    return Ok(AgentRunEffectOutcome::failed(
                        "compensation-executor-missing".to_string(),
                        "no compensation executor is configured for this dispatcher".to_string(),
                    ));
                };
                let content = executor
                    .execute(scope, intent, compensation, credential)
                    .await?;
                self.reviewed_tool_outcome(
                    scope,
                    intent,
                    None,
                    compensation_call_id(intent),
                    content,
                )
                .await
            }
            AgentRunEffectRequest::MemoryPromotion { promotion } => {
                let Some(executor) = self.memory_promotions.as_ref() else {
                    // Fail closed, definitively, the compensation precedent:
                    // nothing was invoked, and an absent executor will not
                    // appear mid-generation.
                    return Ok(AgentRunEffectOutcome::failed(
                        "memory-promotion-executor-missing".to_string(),
                        "no memory-promotion executor is configured for this dispatcher"
                            .to_string(),
                    ));
                };
                let now = AgentTimestampMillis::new(self.clock.now().as_millis());
                match executor.execute(scope, intent, promotion, now).await? {
                    AgentMemoryPromotionFinding::Promoted { promoted } => {
                        Ok(AgentRunEffectOutcome::MemoryPromotion { promoted })
                    }
                    AgentMemoryPromotionFinding::Refused { code, message } => {
                        Ok(AgentRunEffectOutcome::failed(code, message))
                    }
                }
            }
            AgentRunEffectRequest::Evaluation { evaluation } => {
                self.invoke_goal_evaluation(scope, intent, granted, evaluation, credential)
                    .await
            }
            AgentRunEffectRequest::A2aSend { delegation } => {
                let Some(executor) = self.a2a_sends.as_ref() else {
                    // Fail closed, definitively, the compensation precedent:
                    // nothing was invoked, and an absent executor will not
                    // appear mid-generation.
                    return Ok(AgentRunEffectOutcome::failed(
                        "a2a-send-executor-missing".to_string(),
                        "no A2A send executor is configured for this dispatcher".to_string(),
                    ));
                };
                match executor
                    .execute(scope, intent, delegation, credential)
                    .await?
                {
                    AgentA2aSendFinding::Sent {
                        child_task,
                        child_run,
                        peer_status,
                    } => Ok(AgentRunEffectOutcome::A2aSend {
                        receipt: crate::delegation::AgentA2aSendReceipt {
                            delegation: delegation.delegation.clone(),
                            child_task,
                            child_run,
                            peer_status,
                        },
                    }),
                    AgentA2aSendFinding::Conflict { code, message } => {
                        Ok(AgentRunEffectOutcome::failed(code, message))
                    }
                    AgentA2aSendFinding::Refused {
                        code,
                        message,
                        reason,
                    } => Ok(AgentRunEffectOutcome::failed(code, message).with_reason(reason)),
                }
            }
            AgentRunEffectRequest::A2aHandoff { handoff } => {
                let Some(executor) = self.a2a_handoffs.as_ref() else {
                    // Fail closed, definitively, the compensation precedent:
                    // nothing was invoked, and an absent executor will not
                    // appear mid-generation.
                    return Ok(AgentRunEffectOutcome::failed(
                        "a2a-handoff-executor-missing".to_string(),
                        "no A2A handoff executor is configured for this dispatcher".to_string(),
                    ));
                };
                match executor.execute(scope, intent, handoff, credential).await? {
                    AgentA2aHandoffFinding::Recorded {
                        target_generation,
                        peer_status,
                    } => Ok(AgentRunEffectOutcome::A2aHandoff {
                        receipt: crate::coordination::AgentA2aHandoffReceipt {
                            handoff: handoff.handoff.clone(),
                            target_generation,
                            peer_status,
                        },
                    }),
                    AgentA2aHandoffFinding::Conflict { code, message } => {
                        Ok(AgentRunEffectOutcome::failed(code, message))
                    }
                    AgentA2aHandoffFinding::Refused {
                        code,
                        message,
                        reason,
                    } => Ok(AgentRunEffectOutcome::failed(code, message).with_reason(reason)),
                }
            }
            AgentRunEffectRequest::WorkflowStart { invocation } => {
                let Some(executor) = self.workflow_starts.as_ref() else {
                    // Fail closed, definitively, the compensation precedent:
                    // nothing was invoked, and an absent executor will not
                    // appear mid-generation.
                    return Ok(AgentRunEffectOutcome::failed(
                        "workflow-start-executor-missing".to_string(),
                        "no workflow start executor is configured for this dispatcher".to_string(),
                    ));
                };
                match executor
                    .execute(scope, intent, invocation, credential)
                    .await?
                {
                    // The receipt derives from the record, never from the
                    // acceptance: started and adopted outcomes are identical
                    // apart from the flag, which is what keeps a replayed
                    // start's outcome convergent.
                    finding @ (AgentWorkflowStartFinding::Started
                    | AgentWorkflowStartFinding::Adopted) => {
                        Ok(AgentRunEffectOutcome::WorkflowStart {
                            receipt: crate::workflow_tool::AgentWorkflowStartReceipt {
                                invocation: invocation.invocation.clone(),
                                child_run: invocation.child_run.clone(),
                                adopted: matches!(finding, AgentWorkflowStartFinding::Adopted),
                            },
                        })
                    }
                    // Conflict-ness is normalized onto the canonical code
                    // here, so the run entity's `Conflicted` settlement never
                    // depends on an executor picking the right string.
                    AgentWorkflowStartFinding::Conflict { code, message } => {
                        Ok(AgentRunEffectOutcome::failed(
                            crate::workflow_tool::AGENT_WORKFLOW_INVOCATION_CONFLICT_CODE
                                .to_string(),
                            format!("{code}: {message}"),
                        ))
                    }
                    AgentWorkflowStartFinding::Refused { code, message } => {
                        Ok(AgentRunEffectOutcome::failed(code, message))
                    }
                }
            }
            AgentRunEffectRequest::WorkflowCancel { invocation, reason } => {
                let Some(executor) = self.workflow_cancels.as_ref() else {
                    // Fail closed, definitively, the compensation precedent:
                    // nothing was invoked, and an absent executor will not
                    // appear mid-generation. The child is left to report on
                    // its own: a winding-down parent waits for that result,
                    // and a live parent chasing a straggler goes on
                    // (issue #197).
                    return Ok(AgentRunEffectOutcome::failed(
                        "workflow-cancel-executor-missing".to_string(),
                        "no workflow cancel executor is configured for this dispatcher".to_string(),
                    ));
                };
                match executor
                    .execute(scope, intent, invocation, reason, credential)
                    .await?
                {
                    AgentWorkflowCancelFinding::Requested => {
                        Ok(AgentRunEffectOutcome::WorkflowCancel {
                            already_finished: false,
                        })
                    }
                    AgentWorkflowCancelFinding::AlreadyFinished => {
                        Ok(AgentRunEffectOutcome::WorkflowCancel {
                            already_finished: true,
                        })
                    }
                    AgentWorkflowCancelFinding::Refused { code, message } => {
                        Ok(AgentRunEffectOutcome::failed(code, message))
                    }
                }
            }
            AgentRunEffectRequest::ClaimAppend { append, provenance } => {
                let Some(executor) = self.claim_appends.as_ref() else {
                    // Fail closed, definitively, the compensation precedent:
                    // nothing was invoked, and an absent executor will not
                    // appear mid-generation.
                    return Ok(AgentRunEffectOutcome::failed(
                        "claim-append-executor-missing".to_string(),
                        "no claim-append executor is configured for this dispatcher".to_string(),
                    ));
                };
                let now = AgentTimestampMillis::new(self.clock.now().as_millis());
                match executor
                    .execute(scope, intent, append, provenance, now)
                    .await?
                {
                    AgentClaimAppendFinding::Appended { claim } => {
                        Ok(AgentRunEffectOutcome::ClaimAppend { claim })
                    }
                    AgentClaimAppendFinding::Refused { code, message } => {
                        Ok(AgentRunEffectOutcome::failed(code, message))
                    }
                }
            }
        }
    }

    /// The goal-evaluation arm of [`Self::invoke`]
    /// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Human review never calls an executor: the effect-bound approval grant
    /// the authority validated *is* the verdict, and the record it produces
    /// names the resolver and carries the durable human decision as its
    /// evidence. Every other method runs through the application-owned
    /// executor, or fails closed definitively when none is configured. A
    /// verification workflow fails closed until the evaluation cell is
    /// bridged to the workflow-tool invocation path — defense in depth
    /// behind the commit-time refusal.
    async fn invoke_goal_evaluation(
        &self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        granted: &AgentGrantedDispatch,
        evaluation: &crate::evaluation::AgentGoalEvaluationRequest,
        credential: Option<&AgentEphemeralCredential>,
    ) -> AgentDispatchResult<AgentRunEffectOutcome> {
        use crate::evaluation::{
            goal_evaluation_record_id, AgentGoalEvaluationMethod, AgentGoalEvaluationOutcome,
            AgentGoalEvaluationRecord, AgentGoalEvidenceRef,
        };

        let now = AgentTimestampMillis::new(self.clock.now().as_millis());
        let evaluation_id =
            goal_evaluation_record_id(scope, intent.turn, intent.slot, intent.generation).map_err(
                |error| AgentDispatchError::Invocation {
                    code: "evaluation-identity-invalid",
                    message: error.to_string(),
                },
            )?;
        let build = |outcome: AgentGoalEvaluationOutcome,
                     reason_code: String,
                     evidence: Vec<AgentGoalEvidenceRef>,
                     evaluated_by| {
            AgentGoalEvaluationRecord::new(
                evaluation_id.clone(),
                evaluation.goal.clone(),
                evaluation.evaluator.clone(),
                evaluation.method.kind(),
                evaluation.criteria_revision,
                outcome,
                reason_code,
                evidence,
                evaluated_by,
                intent.effect_id.clone(),
                intent.generation,
                now,
            )
        };
        let finding = match &evaluation.method {
            AgentGoalEvaluationMethod::HumanReview => {
                let Some(grant) = granted.checkpoint.as_deref() else {
                    // The commit marked the effect checkpoint-required, so an
                    // approved dispatch always carries its grant; an absent
                    // one is a definitive wiring failure, never a retry.
                    return Ok(AgentRunEffectOutcome::failed(
                        "evaluation-grant-missing".to_string(),
                        "a human-review evaluation dispatched without its approval \
                                  grant"
                            .to_string(),
                    ));
                };
                // The commit door reserved this slot, so the append always
                // fits ([`AgentGoalEvaluationMethod::evidence_reserve`]).
                let mut evidence = evaluation.evidence.clone();
                evidence.push(AgentGoalEvidenceRef {
                    class: crate::evaluation::AGENT_GOAL_EVALUATION_HUMAN_DECISION_CLASS
                        .to_string(),
                    artifact: None,
                    digest: Some(grant.argument_digest.clone()),
                });
                AgentGoalEvaluationFinding::Evaluated {
                    outcome: AgentGoalEvaluationOutcome::Satisfied,
                    reason_code: "human-approved".to_string(),
                    evidence,
                    evaluated_by: Some(grant.resolver.clone()),
                }
            }
            AgentGoalEvaluationMethod::VerificationWorkflow { .. } => {
                return Ok(AgentRunEffectOutcome::failed(
                    "evaluation-workflow-deferred".to_string(),
                    "a verification-workflow evaluation cannot execute until the \
                              evaluation cell is bridged to the workflow-tool invocation path"
                        .to_string(),
                ));
            }
            _ => {
                let Some(executor) = self.goal_evaluations.as_ref() else {
                    return Ok(AgentRunEffectOutcome::failed(
                        "evaluation-executor-missing".to_string(),
                        "no goal-evaluation executor is configured for this dispatcher".to_string(),
                    ));
                };
                executor
                    .execute(scope, intent, evaluation, credential, now)
                    .await?
            }
        };
        match finding {
            AgentGoalEvaluationFinding::Evaluated {
                outcome,
                reason_code,
                evidence,
                evaluated_by,
            } => {
                let record =
                    build(outcome, reason_code, evidence, evaluated_by).map_err(|error| {
                        AgentDispatchError::Invocation {
                            code: "evaluation-record-invalid",
                            message: error.to_string(),
                        }
                    })?;
                Ok(AgentRunEffectOutcome::Evaluation {
                    record: Box::new(record),
                })
            }
            AgentGoalEvaluationFinding::Refused { code, message } => {
                Ok(AgentRunEffectOutcome::failed(code, message))
            }
        }
    }

    /// Settles one definitively refused dispatch: the generation fails with
    /// the refusal's stable code, and the ticket is cancelled so it can never
    /// be claimed again. Nothing was invoked by the refused attempt. The run
    /// is told the `started` attempts ([`Self::settle_undispatchable`]).
    async fn refuse_dispatch(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        intent: &AgentRunEffect,
        started: u32,
        refusal: &AgentAuthorityRefusal,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<ClaimConclusion> {
        self.deliver_outcome(
            scope,
            intent,
            started,
            claim.fencing_token,
            // The refusal is authored by an application-implemented
            // [`AgentDispatchAuthority`], and this outcome is durable run
            // state.
            AgentRunEffectOutcome::failed(
                bounded_failure_code(&refusal.code),
                bounded_failure_detail(&refusal.message),
            )
            .with_reason(refusal.reason.clone()),
            pass,
        )
        .await?;
        self.settle_ticket_cancelled(scope, claim, &refusal.code, pass)
            .await?;
        Ok(ClaimConclusion::Settled)
    }

    /// Delivers one generation-final outcome to the owning run entity.
    ///
    /// Delivery is idempotent end to end: the operation id derives from the
    /// effect and its generation, and the run's own fence refuses what the
    /// log has forgotten. A refusal for an effect the run has already
    /// resolved is convergence, not an error. The answer is whether the run
    /// recorded the outcome on this delivery, for the one caller that reports
    /// on it.
    async fn deliver_outcome(
        &mut self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        attempt: u32,
        fence: u64,
        outcome: AgentRunEffectOutcome,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<bool> {
        let command = AgentRunEntityCommand::RecordEffectResult {
            operation_id: intent.result_operation_id(scope)?,
            effect_id: intent.effect_id.clone(),
            generation: intent.generation,
            attempt,
            fence,
            outcome: Box::new(outcome),
        };
        match self.delivery.deliver(scope, command).await {
            Ok(reply) => {
                pass.delivered += 1;
                Ok(matches!(reply, AgentRunEntityReply::Applied { .. }))
            }
            Err(AgentDispatchError::Run(error))
                if matches!(
                    error.as_ref(),
                    AgentRunError::StaleEffectResult { .. }
                        | AgentRunError::StaleEffectGeneration { .. }
                        | AgentRunError::UnknownEffect { .. }
                        | AgentRunError::Terminal { .. }
                ) =>
            {
                // The run already holds this generation's word — or has moved
                // past it. That is the fence doing its job.
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Settles one claimed ticket as cancelled at both durable layers, so it
    /// can never be dispatched or claimed again.
    async fn settle_ticket_cancelled(
        &mut self,
        scope: &AgentRunScope,
        claim: &AgentDispatchClaim,
        reason: &str,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<()> {
        let message_id = OutboxMessageId::new(claim.effect_id.as_str());
        // One caller passes an application refusal's code straight through,
        // so the reason is bounded here. The outbox row stores only the
        // cancelled status; the reason rides the substrate's event to the
        // fleet index entry, whose `last_error_code` is where it is durable.
        let reason = bounded_failure_code(reason);
        let event = self
            .write_outbox(
                scope,
                &message_id,
                InboxWrite::Cancelled { reason: &reason },
            )
            .await?
            .unwrap_or_else(|| WorkflowTelemetryEvent::OutboxDispatchCancelled {
                message_id: message_id.clone(),
                at: self.clock.now(),
                message: reason,
            });
        self.fleet.record_claim_failure(claim, &event).await?;
        pass.cancelled += 1;
        Ok(())
    }

    /// The per-run half's look at the effects a run waits on: it settles
    /// what the run is owed where no claim will, and fences a winding-down
    /// run at the dispatch layer
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The claim path owns every ticket a worker holds or can still claim.
    /// It applies the wind-down fence under its claim, recovers an ambiguous
    /// attempt per its safety class, parks a ticket whose row is gone or was
    /// put back, and tells a run what a finished row says. This sweep acts
    /// only where the claim path cannot: on a ticket no claim will come for.
    ///
    /// | The effect's outbox row | The ticket's fleet entry | What happens |
    /// |---|---|---|
    /// | live | finished | the row is cancelled and the effect parked `ticket-row-missing` |
    /// | live | fenced by a cancellation request, not finished, and held by no active lease | settled as the workflow tier's `refresh_run` settles it (issue #211): the row cancelled as it stands when written, a `Dispatching` one counting its attempt; then, once the row is finished, the entry finished and a winding-down run told what the row owes it. A row the entry does not index is parked `ticket-row-missing` |
    /// | live | anything else | nothing |
    /// | `Cancelled`, and the wind-down fences the effect | none, or one that does not rule out a ticket that never started (an entry that does not index the row rules it out) | the run is told `Cancelled`, or the effect is parked `run-cancelled-after-attempt` where the fence parks it (`the_wind_down_parks`) |
    /// | finished | a worker holds or can claim it | nothing |
    /// | finished | finished, or fenced by a cancellation request, for a lease | the run is told what the row says; a row the entry does not index is parked `ticket-row-missing` |
    /// | finished | none, and the row finished a lease ago | the same |
    /// | none | finished, or fenced by a cancellation request | the effect is parked `ticket-row-missing` |
    /// | none | a worker can claim it | nothing: the claim parks it |
    /// | none | none, and the wind-down fences the effect | a cancelled row is planted and the run told `Cancelled` |
    /// | none | none, otherwise | nothing: the run's own flush lands, or is sent again |
    ///
    /// **A finished row whose run was never told** (issue #134). A worker
    /// finishes a ticket's row, then its fleet entry, then tells the run. A
    /// worker lost after the second leaves a finished entry nothing will
    /// ever claim, and a run that waits for good. The run is told from the
    /// row ([`owed_by_finished_row`]), but only once the entry has been
    /// finished for a lease: a worker that has just finished it is about to
    /// tell the run itself, with the collaborator's reason the row does not
    /// keep, and a lease is how long a claim's worker may still be acting.
    /// An entry that is absent was finished and pruned, and the row's own
    /// finishing time stands in for it.
    ///
    /// **A lost row** (issues #154 and #134). A ticket with a fleet entry
    /// once had a row a worker could have claimed, so an effect with an
    /// entry and without its row is never told `Cancelled`. An entry a
    /// worker can still claim is left to that claim
    /// ([`Self::conclude_on_missing_row`]). An entry no claim will come for
    /// is parked here. A live row under a finished entry is the same case
    /// after the run settled: an entry is finished only once its row is
    /// finished or gone, and nothing makes a finished row live again, so
    /// the row is one the run put back, whatever the entry's stamp says.
    /// It is cancelled first, so it does not sit due under an entry that
    /// will never be claimed, and then the effect is parked. An entry that
    /// finished and was pruned is absent, and a row-less effect with no
    /// entry reads as a ticket that was never registered: nothing durable
    /// is left to say otherwise.
    ///
    /// **The fence**, for a winding-down run, for every effect kind the
    /// wind-down does not exempt:
    ///
    /// - a `Ready` effect with no outbox row and no fleet entry — the flush
    ///   never landed. A tombstone is planted (schedule the ticket
    ///   idempotently, then cancel it) so a laggard flush racing this fence
    ///   lands on a terminal row instead of creating dispatchable work
    ///   post-fence, and the cancelled word is delivered to the run;
    /// - a `Ready` effect whose row is already cancelled — an earlier fence
    ///   died between settling the row and delivering the word. The row
    ///   alone does not say that: this sweep cancels a row the run put
    ///   back, and the claim path settles a ticket's entry to follow a row
    ///   cancelled by another hand. So the fleet entry is asked. One that
    ///   finished `Exhausted` or `Completed`, or was finished as cancelled
    ///   under `ticket-row-missing`, `ticket-row-settled` or
    ///   `indeterminate`, is a ticket whose history is not "never started",
    ///   and its cancelled row is read as any other finished row is.
    ///   Otherwise the run is told what the claim's replay of the fence
    ///   tells it ([`owed_by_finished_row`]): `Cancelled`, or, for an
    ///   idempotent call whose row counts an attempt and that acts outside the
    ///   run, a park under `run-cancelled-after-attempt` (issue #206). A row the workflow
    ///   tier's own cancellation wrote (`cancel_run_dispatches`) is read the
    ///   same way.
    ///
    /// The compensation and workflow-cancel the wind-down itself authorized,
    /// and the promotion or claim append that copies work already recorded,
    /// stay dispatchable: the fence plants nothing for them and cancels
    /// nothing of theirs.
    ///
    /// **What it reads.** Nothing, on an ordinary pass. It looks first at
    /// the outbox rows the registration just read (`registered_from`) and,
    /// when the registration read the fleet record too (`fleet_current`),
    /// at the entries. Only an effect whose row is finished or absent
    /// there, or live under a finished entry or under one a cancellation
    /// request fenced that no worker holds, makes it read: the run's
    /// outbox again for each effect, since telling a live run makes it
    /// flush, and the fleet record once unless it is already current.
    ///
    /// **What it writes to the fleet record.** Only the finish of an entry
    /// a cancellation request fenced and left unfinished, once that
    /// entry's row is finished, whether the sweep cancelled the row or
    /// found it finished (issue #211). The write is one try.
    #[allow(clippy::too_many_lines)]
    async fn settle_waited_effects(
        &mut self,
        scope: &AgentRunScope,
        state: &AgentRunState,
        winding_down: bool,
        fleet_current: bool,
        registered_from: &AgentRunInbox<Flow, Clock>,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<()> {
        let Some(loop_state) = state.loop_state() else {
            return Ok(());
        };
        let waited = loop_state.ready_effects();
        if waited.is_empty() {
            return Ok(());
        }
        let run_id = workflow_run_id(scope);

        // The look that costs nothing. A live row under an entry no claim
        // will come for, because a cancellation request fenced it and no
        // worker holds it, is owed a settlement too (issue #211).
        {
            let rows = registered_from
                .inner()
                .state()
                .map_err(AgentInboxError::from)?;
            let entries = if fleet_current {
                self.fleet.state().ok()
            } else {
                None
            };
            let looked_at = self.now();
            let nothing_owed = waited.iter().all(|intent| {
                let ticket_id = intent.dispatch_ticket_id();
                let live = rows
                    .outbox_entry(&OutboxMessageId::new(ticket_id.as_str()))
                    .is_some_and(|row| !row_is_finished(row.status()));
                let entry = entries
                    .and_then(|entries| entries.entry(&agent_dispatch_id(&run_id, &ticket_id)));
                let entry_finished = entry.is_some_and(|entry| entry.status.is_terminal());
                let awaits_settlement =
                    entry.is_some_and(|entry| entry.awaits_cancellation_settlement(looked_at));
                live && !entry_finished && !awaits_settlement
            });
            if nothing_owed {
                return Ok(());
            }
        }
        if !fleet_current {
            self.fleet.recover().await?;
        }
        let lease_ms = self.fleet.settings().lease_duration_ms();

        for intent in waited {
            let fenced = winding_down && !intent.kind().exempt_from_wind_down_fence();
            let ticket_id = intent.dispatch_ticket_id();
            let message_id = OutboxMessageId::new(ticket_id.as_str());
            let dispatch_id = agent_dispatch_id(&run_id, &ticket_id);
            let mut inbox = self.inbox(scope);
            inbox.recover().await?;
            let row = inbox
                .inner()
                .state()
                .map_err(AgentInboxError::from)?
                .outbox_entry(&message_id)
                .cloned();
            let at = self.now();
            let entry = self
                .fleet
                .state()?
                .entry(&dispatch_id)
                .map(|entry| WaitedTicket::of(entry, row.as_ref(), at));
            let now = at.as_millis();
            let effect_id = rakka_agent_workflow::AgentEffectId::new(ticket_id.as_str());

            // A finished row under an entry a cancellation request fenced
            // and left unfinished: the cancellation's settlement lost its
            // last write, or a worker finished the row after the fence. The
            // entry is finished first, as the workflow tier's `refresh_run`
            // finishes it, so that it does not stay fenced and unfinished
            // where no prune removes it; the row is not written again.
            if row
                .as_ref()
                .is_some_and(|row| row_is_finished(row.status()))
                && entry.is_some_and(|entry| entry.awaits_settlement)
            {
                self.fleet
                    .finalize_run_cancellations(&run_id, std::slice::from_ref(&effect_id))
                    .await?;
            }

            match (row, entry) {
                // A live row under an entry a cancellation request fenced, no
                // worker holds and nothing has finished: no claim will come
                // for it. It is settled as the workflow tier's `refresh_run`
                // settles it (issue #211), so an agent-only deployment needs
                // no `refresh_run` to end such a run.
                (Some(row), Some(entry))
                    if !row_is_finished(row.status()) && entry.awaits_settlement =>
                {
                    Box::pin(self.settle_fenced_live_row(
                        scope,
                        &intent,
                        entry,
                        &effect_id,
                        &dispatch_id,
                        fenced,
                        pass,
                    ))
                    .await?;
                }
                (Some(row), entry) if !row_is_finished(row.status()) => {
                    let Some(last_fence) = entry
                        .filter(|entry| entry.finished)
                        .map(|entry| entry.last_fence)
                    else {
                        // A worker holds the ticket, can claim it, or will
                        // once it is registered.
                        continue;
                    };
                    let attempt = self.attempts_counted(&dispatch_id, &intent);
                    let cancelled = self
                        .write_outbox(
                            scope,
                            &message_id,
                            InboxWrite::Cancelled {
                                reason: TICKET_ROW_MISSING,
                            },
                        )
                        .await?;
                    if cancelled.is_some() {
                        pass.cancelled += 1;
                    }
                    self.tell_indeterminate(
                        scope,
                        &intent,
                        attempt,
                        ToldUnder::EndedTicket(last_fence),
                        TICKET_ROW_MISSING,
                        TICKET_ROW_MISSING_MESSAGE,
                        None,
                        None,
                        pass,
                    )
                    .await?;
                }
                (Some(row), entry)
                    if fenced
                        && row.status() == OutboxStatus::Cancelled
                        && entry.is_none_or(|entry| entry.may_never_have_started) =>
                {
                    // The fence's own answer, told again from the row, with
                    // the count the claim's replay reads from it. The run's
                    // own count knows only what it was told, and a failed
                    // attempt that was retried was never told (issue #182).
                    // The answer is the claim's replay's too: `Cancelled`, or
                    // a park for a call an attempt of which may have reached
                    // the target (issue #206).
                    let (verdict, attempt) = owed_by_finished_row(&row, &intent, true);
                    self.tell_owed(scope, &intent, attempt, 0, verdict, pass)
                        .await?;
                }
                (Some(row), entry) => {
                    let (settled_at, fence) = match entry {
                        // A worker holds the ticket or can claim it: the
                        // claim path owns the row.
                        Some(entry) if !entry.past_claiming => continue,
                        Some(entry) => (entry.since, entry.last_fence),
                        None => (row.updated_at().as_millis(), 0),
                    };
                    if now < settled_at.saturating_add(lease_ms) {
                        continue;
                    }
                    if entry.is_some_and(|entry| !entry.indexes_row) {
                        // A row the run put back after the ticket's own was
                        // lost, finished by whoever settled it: its count
                        // says nothing of the row that was lost, so the
                        // call is parked as the claim path parks such a row
                        // (issue #153), never read from the row.
                        let attempt = self.attempts_counted(&dispatch_id, &intent);
                        self.tell_indeterminate(
                            scope,
                            &intent,
                            attempt,
                            ToldUnder::EndedTicket(fence),
                            TICKET_ROW_MISSING,
                            TICKET_ROW_MISSING_MESSAGE,
                            None,
                            None,
                            pass,
                        )
                        .await?;
                    } else {
                        let (verdict, attempt) = owed_by_finished_row(&row, &intent, false);
                        self.tell_owed(scope, &intent, attempt, fence, verdict, pass)
                            .await?;
                    }
                }
                (None, Some(entry)) if entry.past_claiming => {
                    let attempt = self.attempts_counted(&dispatch_id, &intent);
                    self.tell_indeterminate(
                        scope,
                        &intent,
                        attempt,
                        ToldUnder::EndedTicket(entry.last_fence),
                        TICKET_ROW_MISSING,
                        TICKET_ROW_MISSING_MESSAGE,
                        None,
                        None,
                        pass,
                    )
                    .await?;
                }
                (None, Some(_)) => {
                    // A worker can still claim the ticket, and the claim
                    // parks it.
                }
                (None, None) if fenced => {
                    let ticket = intent.to_workflow_effect(scope);
                    let command = ticket_outbox_command(&ticket, self.retry_backoff_ms)
                        .map_err(|error| AgentDispatchError::Effect(Box::new(error)))?;
                    self.write_outbox(scope, &message_id, InboxWrite::Scheduled(&command))
                        .await?;
                    let _event = self
                        .write_outbox(
                            scope,
                            &message_id,
                            InboxWrite::Cancelled {
                                reason: "run-cancelled",
                            },
                        )
                        .await?;
                    pass.cancelled += 1;
                    self.deliver_outcome(
                        scope,
                        &intent,
                        intent.attempts,
                        0,
                        AgentRunEffectOutcome::Cancelled {
                            reason: "run-cancelled".to_string(),
                        },
                        pass,
                    )
                    .await?;
                }
                (None, None) => {
                    // The run's own flush has not landed yet, or will be
                    // sent again when the run next settles.
                }
            }
        }
        Ok(())
    }

    /// Settles a live row under an entry a cancellation request fenced and
    /// no worker holds, as the workflow tier's `refresh_run` settles it
    /// (issue #211), and tells the run where the wind-down fence applies.
    ///
    /// - A row the run put back after the ticket's own was lost (the entry
    ///   does not index it, issue #153) is cancelled with nothing
    ///   witnessed, the entry finished, and the call parked
    ///   `ticket-row-missing`, as the claim path parks such a row: its count
    ///   says nothing of the row that was lost, which may have been
    ///   `Dispatching`.
    /// - Any other row is cancelled as it stands in the record the write is
    ///   applied to ([`InboxWrite::CancelledFenced`]): a `Dispatching` row,
    ///   an attempt whose worker was lost, with that attempt counted under
    ///   [`rakka_agent_workflow::DISPATCH_CANCELLED_IN_FLIGHT_LINE`] (issue
    ///   #209), and any other live row as `refresh_run` cancels it. On a
    ///   winding-down run the run is then told what the cancelled row owes
    ///   it ([`owed_by_finished_row`]). On a live run the sweep's general
    ///   arm tells it, once a lease has passed since the entry finished.
    ///
    /// The entry is finished only once the row is: a fleet entry finished
    /// over a live row could be pruned and the row registered again as a
    /// new ticket. A row a worker finished meanwhile is told by a later
    /// pass, as any finished row is.
    #[allow(clippy::too_many_arguments)]
    async fn settle_fenced_live_row(
        &mut self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        entry: WaitedTicket,
        effect_id: &rakka_agent_workflow::AgentEffectId,
        dispatch_id: &AgentDispatchId,
        fenced: bool,
        pass: &mut AgentDispatchPass,
    ) -> AgentDispatchResult<()> {
        let run_id = workflow_run_id(scope);
        let message_id = OutboxMessageId::new(effect_id.as_str());
        let write = if entry.indexes_row {
            InboxWrite::CancelledFenced {
                line: rakka_agent_workflow::DISPATCH_CANCELLED_IN_FLIGHT_LINE,
                reason: DISPATCH_CANCELLED,
            }
        } else {
            InboxWrite::Cancelled {
                reason: DISPATCH_CANCELLED,
            }
        };
        if self
            .write_outbox(scope, &message_id, write)
            .await?
            .is_some()
        {
            pass.cancelled += 1;
        }
        let mut inbox = self.inbox(scope);
        inbox.recover().await?;
        let Some(settled) = inbox
            .inner()
            .state()
            .map_err(AgentInboxError::from)?
            .outbox_entry(&message_id)
            .filter(|row| row_is_finished(row.status()))
            .cloned()
        else {
            return Ok(());
        };
        self.fleet
            .finalize_run_cancellations(&run_id, std::slice::from_ref(effect_id))
            .await?;
        if !entry.indexes_row {
            let attempt = self.attempts_counted(dispatch_id, intent);
            return self
                .tell_indeterminate(
                    scope,
                    intent,
                    attempt,
                    ToldUnder::EndedTicket(entry.last_fence),
                    TICKET_ROW_MISSING,
                    TICKET_ROW_MISSING_MESSAGE,
                    None,
                    None,
                    pass,
                )
                .await;
        }
        if fenced && settled.status() == OutboxStatus::Cancelled {
            let (verdict, attempt) = owed_by_finished_row(&settled, intent, true);
            self.tell_owed(scope, intent, attempt, 0, verdict, pass)
                .await?;
        }
        Ok(())
    }
}

/// Under what a worker tells the run that a generation's outcome is unknown
/// ([`AgentRunEffectDispatcher::tell_indeterminate`]), with the fencing token
/// it passes.
#[derive(Clone, Copy)]
enum ToldUnder {
    /// The claim the worker holds. No other worker's word carries its token.
    HeldClaim(u64),
    /// A ticket already ended, by the worker itself or by another. The token
    /// is the ticket's last, or 0, and every worker that finds the ticket so
    /// passes the same one.
    EndedTicket(u64),
}

impl ToldUnder {
    const fn fence(self) -> u64 {
        match self {
            Self::HeldClaim(fence) | Self::EndedTicket(fence) => fence,
        }
    }
}

/// What the per-run sweep reads of the fleet entry of a ticket a run waits
/// on ([`AgentRunEffectDispatcher::settle_waited_effects`]).
#[derive(Clone, Copy)]
struct WaitedTicket {
    /// The entry is finished: nothing will claim it.
    finished: bool,
    /// No claim will come: the entry is finished, or a cancellation request
    /// fenced it.
    past_claiming: bool,
    /// Nothing the entry records rules out that the ticket was cancelled
    /// before any attempt could start.
    may_never_have_started: bool,
    /// The last fencing token the entry issued.
    last_fence: u64,
    /// When the entry was last written, in milliseconds: when it finished,
    /// or was fenced.
    since: u64,
    /// A cancellation request fenced the entry, it is not finished, and no
    /// worker holds it: its row is the next thing to settle, and then the
    /// entry can be finished (`awaits_cancellation_settlement`, issue #211).
    awaits_settlement: bool,
    /// The entry was registered from the ticket's row as it stands, as far
    /// as the entry can tell. A row the run put back after the ticket's own
    /// was lost is not (issue #153).
    indexes_row: bool,
}

impl WaitedTicket {
    fn of(
        entry: &rakka_agent_workflow::AgentDispatchEntry,
        row: Option<&OutboxEntry>,
        now: AgentTimestampMillis,
    ) -> Self {
        use rakka_agent_workflow::AgentDispatchStatus;
        // An entry that finished `Exhausted` or `Completed` records
        // attempts. One this dispatcher finished as cancelled because the
        // ticket's row was lost, was settled by another's hand, or was
        // parked, records that the ticket's history is not known. For any
        // of those, "fenced before any attempt could start" is not
        // something a cancelled row can be read as saying. Nor of a row the
        // run put back after the ticket's own was lost (issue #153): its
        // count says nothing of the row that was lost, whoever cancelled it.
        let indexes_row = row.is_none_or(|row| entry.indexes_row(row));
        let may_never_have_started = indexes_row
            && match entry.status {
                AgentDispatchStatus::Exhausted | AgentDispatchStatus::Completed => false,
                AgentDispatchStatus::Cancelled => !matches!(
                    entry.last_error_code.as_deref(),
                    Some(TICKET_ROW_MISSING | TICKET_ROW_SETTLED | PARKED_INDETERMINATE)
                ),
                _ => true,
            };
        Self {
            finished: entry.status.is_terminal(),
            past_claiming: entry.status.is_terminal() || entry.cancellation_requested,
            may_never_have_started,
            last_fence: entry.last_fencing_token,
            since: entry.updated_at.as_millis(),
            awaits_settlement: entry.awaits_cancellation_settlement(now),
            indexes_row,
        }
    }
}

/// Whether an outbox row is finished: nothing will dispatch it again.
const fn row_is_finished(status: OutboxStatus) -> bool {
    matches!(
        status,
        OutboxStatus::Dispatched | OutboxStatus::Exhausted | OutboxStatus::Cancelled
    )
}

/// What an executor knows about an attempt whose outcome is unknown,
/// attached to [`AgentDispatchError::OutcomeUnknown`] with
/// [`AgentDispatchError::with_report`].
///
/// Observability only: the dispatcher settles the attempt by the intent's
/// safety class exactly as it would without a report, and a non-idempotent
/// park records the report — the reason as the effect's failure reason,
/// the rest as [`crate::effect::AgentUnknownOutcomeEvidence`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct AgentUnknownOutcomeReport {
    /// Which situation made the outcome unknown: the executor's own stable
    /// code.
    pub reason: Option<crate::failure::AgentFailureReason>,
    /// How long after the attempt began the request was handed over,
    /// measured on a monotonic clock. `None` when it never was. The
    /// dispatcher adds it to the attempt's start on its own clock.
    pub handed_over_after: Option<Duration>,
    /// Whether a cancellation was issued for the request: accepted by the
    /// client, never known to be received or honoured.
    pub cancellation_issued: bool,
}

impl AgentUnknownOutcomeReport {
    /// A report that knows nothing yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Names the situation. A blank code identifies nothing and sets no
    /// reason.
    #[must_use]
    pub fn with_reason(mut self, code: impl AsRef<str>) -> Self {
        self.reason = crate::failure::AgentFailureReason::new(code);
        self
    }

    /// Records how long after the attempt began the request was handed over.
    #[must_use]
    pub fn with_handed_over_after(mut self, after: Duration) -> Self {
        self.handed_over_after = Some(after);
        self
    }

    /// Records whether a cancellation was issued for the request.
    #[must_use]
    pub fn with_cancellation_issued(mut self, issued: bool) -> Self {
        self.cancellation_issued = issued;
        self
    }
}

/// Rejection of a dispatch pipeline operation.
#[derive(Debug)]
#[non_exhaustive]
pub enum AgentDispatchError {
    /// An identifier or scope key was malformed.
    Identity(AgentIdentityError),
    /// A persisted record carried an unsupported schema version.
    Schema(AgentSchemaError),
    /// The dispatcher fleet rejected an operation.
    Fleet(AgentDispatcherError),
    /// The run's durable outbox rejected an operation.
    Inbox(AgentInboxError),
    /// An outbox effect could not be scheduled or read.
    Outbox(AgentOutboxError),
    /// The run entity rejected a delivered command.
    Run(Box<AgentRunError>),
    /// An effect record could not be composed or projected.
    Effect(Box<AgentEffectError>),
    /// A dispatch ticket's payload could not be decoded.
    TicketUndecodable {
        /// The decode failure detail.
        message: String,
    },
    /// The bounded external invocation failed.
    Invocation {
        /// Stable machine-readable code.
        code: &'static str,
        /// The failure detail.
        message: String,
    },
    /// A pluggable collaborator — executor, resolver, reconciler, delivery —
    /// failed.
    Collaborator {
        /// Stable machine-readable code.
        code: String,
        /// The failure detail.
        message: String,
    },
    /// A collaborator refused, and retrying cannot change its answer: the
    /// attempt's ticket is exhausted on this attempt, whatever budget the
    /// effect has left.
    ///
    /// The collaborator's own code rides the failure detail and the
    /// failure's reason exactly as a [`Self::Collaborator`] code does, and
    /// [`Self::code`] is the same pipeline code, so a definitive refusal ends
    /// in the state a retryable one reaches once its budget is spent — only
    /// sooner. What tells the two apart is the reason's marker
    /// ([`crate::failure::AgentFailureReason::is_definitive`]), which only a
    /// definitive refusal sets, even under a blank code.
    Definitive {
        /// Stable machine-readable code: the collaborator's own.
        code: String,
        /// The failure detail. It becomes durable state: no credential,
        /// argument, or content material.
        message: String,
    },
    /// The attempt may have invoked the target and its outcome is unknown:
    /// no answer was read. The dispatcher settles it by
    /// the intent's safety class, as it settles an attempt whose worker died
    /// after `Started`
    /// ([specification 11.5](../../../docs/plans/rakka-agent/spec.md)).
    #[non_exhaustive]
    OutcomeUnknown {
        /// Stable machine-readable code: the executor's own.
        code: &'static str,
        /// The failure detail. It becomes durable state: no credential,
        /// argument, or content material.
        message: String,
        /// What the executor knew about the attempt, when it said
        /// ([`Self::with_report`]). Observability only.
        report: Option<Box<AgentUnknownOutcomeReport>>,
    },
}

impl AgentDispatchError {
    /// Stable machine-readable error code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Identity(error) => error.code(),
            Self::Schema(error) => error.code(),
            Self::Fleet(error) => error.code(),
            Self::Inbox(error) => error.code(),
            Self::Outbox(error) => error.code(),
            Self::Run(error) => error.code(),
            Self::Effect(error) => error.code(),
            Self::TicketUndecodable { .. } => "dispatch-ticket-undecodable",
            Self::Invocation { code, .. } | Self::OutcomeUnknown { code, .. } => code,
            Self::Collaborator { .. } | Self::Definitive { .. } => "dispatch-collaborator-failed",
        }
    }

    /// A collaborator failure with a stable code.
    #[must_use]
    pub fn collaborator(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Collaborator {
            code: code.into(),
            message: message.into(),
        }
    }

    /// A collaborator's definitive refusal: one retrying cannot change.
    #[must_use]
    pub fn definitive(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Definitive {
            code: code.into(),
            message: message.into(),
        }
    }

    /// An attempt that may have invoked the target, whose outcome is unknown.
    #[must_use]
    pub fn outcome_unknown(code: &'static str, message: impl Into<String>) -> Self {
        Self::OutcomeUnknown {
            code,
            message: message.into(),
            report: None,
        }
    }

    /// Attaches what the executor knew to an unknown outcome. Every other
    /// error is returned unchanged.
    #[must_use]
    pub fn with_report(mut self, found: AgentUnknownOutcomeReport) -> Self {
        if let Self::OutcomeUnknown { report, .. } = &mut self {
            *report = Some(Box::new(found));
        }
        self
    }

    /// What the executor knew about an unknown outcome, when it said.
    #[must_use]
    pub fn unknown_outcome_report(&self) -> Option<&AgentUnknownOutcomeReport> {
        match self {
            Self::OutcomeUnknown { report, .. } => report.as_deref(),
            _ => None,
        }
    }
}

impl Display for AgentDispatchError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity(error) => Display::fmt(error, f),
            Self::Schema(error) => Display::fmt(error, f),
            Self::Fleet(error) => Display::fmt(error, f),
            Self::Inbox(error) => Display::fmt(error, f),
            Self::Outbox(error) => Display::fmt(error, f),
            Self::Run(error) => Display::fmt(error, f),
            Self::Effect(error) => Display::fmt(error, f),
            Self::TicketUndecodable { message } => {
                write!(f, "the dispatch ticket could not be decoded: {message}")
            }
            Self::Invocation { code, message } => {
                write!(f, "the invocation failed ({code}): {message}")
            }
            Self::Collaborator { code, message } => {
                write!(f, "a dispatch collaborator failed ({code}): {message}")
            }
            Self::Definitive { code, message } => {
                write!(
                    f,
                    "a dispatch collaborator refused definitively ({code}): {message}"
                )
            }
            Self::OutcomeUnknown { code, message, .. } => {
                write!(f, "the invocation's outcome is unknown ({code}): {message}")
            }
        }
    }
}

impl Error for AgentDispatchError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Identity(error) => Some(error),
            Self::Schema(error) => Some(error),
            Self::Fleet(error) => Some(error),
            Self::Inbox(error) => Some(error),
            Self::Outbox(error) => Some(error),
            Self::Run(error) => Some(error),
            Self::Effect(error) => Some(error),
            _ => None,
        }
    }
}

impl From<AgentIdentityError> for AgentDispatchError {
    fn from(error: AgentIdentityError) -> Self {
        Self::Identity(error)
    }
}

impl From<AgentSchemaError> for AgentDispatchError {
    fn from(error: AgentSchemaError) -> Self {
        Self::Schema(error)
    }
}

impl From<AgentDispatcherError> for AgentDispatchError {
    fn from(error: AgentDispatcherError) -> Self {
        Self::Fleet(error)
    }
}

impl From<AgentInboxError> for AgentDispatchError {
    fn from(error: AgentInboxError) -> Self {
        Self::Inbox(error)
    }
}

impl From<AgentOutboxError> for AgentDispatchError {
    fn from(error: AgentOutboxError) -> Self {
        Self::Outbox(error)
    }
}

impl From<AgentRunError> for AgentDispatchError {
    fn from(error: AgentRunError) -> Self {
        Self::Run(Box::new(error))
    }
}

impl From<AgentEffectError> for AgentDispatchError {
    fn from(error: AgentEffectError) -> Self {
        Self::Effect(Box::new(error))
    }
}

/// What an exhausted outbox row says its run is owed (issue #134).
///
/// A dispatch worker spends a ticket's budget by writing the outbox row
/// `Exhausted`, and tells the run afterwards. A worker lost between the two
/// leaves a row that is finished and a run that was never told. The row's
/// last failure line is the line of the write that exhausted it, and each
/// site that exhausts a row writes a line of a known shape, so the line says
/// which outcome the lost worker was about to deliver.
///
/// The lines live here, beside the function that reads them back, so the
/// sites that write a line and the reader cannot drift apart.
mod owed_outcome {
    use crate::definition::AgentEffectSafetyClass;

    /// The code of a generation whose budget was spent on attempts whose worker
    /// was lost after `Started`.
    pub(crate) const WORKER_LOST_CODE: &str = "dispatcher-lost-after-started";

    /// The failure line a burned attempt's outbox row keeps when its worker was
    /// lost after `Started`.
    pub(crate) const WORKER_LOST_LINE: &str = "dispatcher lost after started";

    /// The detail of the `Exhausted` outcome of a budget spent recovering
    /// ambiguous attempts.
    pub(crate) const AMBIGUOUS_BUDGET_SPENT_MESSAGE: &str =
        "the retry budget was spent recovering ambiguous attempts";

    /// The detail carried by an `Indeterminate` outcome parked for an ambiguity
    /// the pipeline could not resolve.
    pub(crate) const INDETERMINATE_OUTCOME_MESSAGE: &str =
        "the attempt's outcome could not be established; an explicit reconciliation decision is owed";

    /// The code of a ticket whose outbox row was finished and whose run was
    /// told from the row: an `Exhausted` row whose line names no code, and a
    /// `Dispatched` or `Cancelled` row whose result reached nobody.
    pub(crate) const TICKET_ROW_SETTLED: &str = "ticket-row-settled";

    /// A reconciliation finding that establishes nothing about its intent: the
    /// line its burned attempt's row keeps, and the codes its two parks carry.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct UnknownFinding {
        /// The failure line the burned attempt's outbox row keeps.
        pub(crate) line: &'static str,
        /// The code of the park of a run that is winding down.
        pub(crate) winding_down_code: &'static str,
        /// The code of the park of a spent budget.
        pub(crate) exhausted_code: &'static str,
    }

    /// The reconciler answered that it does not know.
    pub(crate) const RECONCILIATION_UNKNOWN: UnknownFinding = UnknownFinding {
        line: "reconciliation outcome unknown",
        winding_down_code: "reconciliation-unknown",
        exhausted_code: "reconciliation-exhausted",
    };

    /// The reconciler answered with an outcome that does not belong to the
    /// effect.
    pub(crate) const OUTCOME_MISMATCH: UnknownFinding = UnknownFinding {
        line: "effect-outcome-mismatch: the reconciled outcome does not fit the effect",
        winding_down_code: "effect-outcome-mismatch",
        exhausted_code: "effect-outcome-mismatch",
    };

    /// What the worker that exhausted a row was about to tell its run.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum OwedByExhaustedRow {
        /// The budget was spent on failures: the generation is exhausted under
        /// this code.
        Exhausted {
            /// The stable code of the failure that spent the budget.
            code: String,
            /// The failure's detail.
            detail: String,
        },
        /// The budget was spent and nothing was established: the generation
        /// parks for a reconciliation decision under this code.
        Indeterminate {
            /// The stable code of the park.
            code: &'static str,
        },
    }

    /// Reads an exhausted row's last failure line back into the outcome its
    /// worker was about to deliver.
    ///
    /// | The line | Written by | The outcome |
    /// |---|---|---|
    /// | a finding's line | a reconciliation that established nothing | `Indeterminate` under the finding's code |
    /// | the worker-lost line | a budget spent on attempts lost after `Started` | `Exhausted` under the worker-lost code |
    /// | `code: detail` | a failed attempt, or an unknown outcome found not executed | `Exhausted` under `code` |
    ///
    /// The finding lines are matched first: one of them has the `code: detail`
    /// shape itself. A line is split at its first `": "`, and only when what
    /// precedes it is a code: not empty, and without whitespace.
    ///
    /// A line of no known shape, or no line, says the budget is spent and not
    /// how. This dispatcher writes no such line, but another writer of the
    /// same outbox can: the substrate lets a dispatcher exhaust a row
    /// because an outcome is unknown, under words of its own. So the effect
    /// gets what its class gets when nothing is known:
    ///
    /// - a reconcileable effect parks under `reconciliation-exhausted`,
    ///   since only its protocol establishes an outcome and the budget to
    ///   ask it is gone;
    /// - a non-idempotent effect parks under [`TICKET_ROW_SETTLED`], as its
    ///   unknown outcome always does;
    /// - a read-only or idempotent effect is exhausted under
    ///   [`TICKET_ROW_SETTLED`], with the line as its detail, as its
    ///   unknown outcome is once the budget is spent.
    pub(crate) fn owed_by_exhausted_row(
        line: Option<&str>,
        class: AgentEffectSafetyClass,
    ) -> OwedByExhaustedRow {
        let line = line.unwrap_or_default();
        for finding in [RECONCILIATION_UNKNOWN, OUTCOME_MISMATCH] {
            if line == finding.line {
                return OwedByExhaustedRow::Indeterminate {
                    code: finding.exhausted_code,
                };
            }
        }
        if line == WORKER_LOST_LINE {
            return OwedByExhaustedRow::Exhausted {
                code: WORKER_LOST_CODE.to_string(),
                detail: AMBIGUOUS_BUDGET_SPENT_MESSAGE.to_string(),
            };
        }
        if let Some((code, detail)) = line.split_once(": ") {
            if !code.is_empty() && !code.contains(char::is_whitespace) {
                return OwedByExhaustedRow::Exhausted {
                    code: code.to_string(),
                    detail: detail.to_string(),
                };
            }
        }
        match class {
            AgentEffectSafetyClass::Reconcileable => OwedByExhaustedRow::Indeterminate {
                code: RECONCILIATION_UNKNOWN.exhausted_code,
            },
            AgentEffectSafetyClass::NonIdempotent => OwedByExhaustedRow::Indeterminate {
                code: TICKET_ROW_SETTLED,
            },
            AgentEffectSafetyClass::ReadOnly | AgentEffectSafetyClass::Idempotent => {
                OwedByExhaustedRow::Exhausted {
                    code: TICKET_ROW_SETTLED.to_string(),
                    detail: line.to_string(),
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        const CLASSES: [AgentEffectSafetyClass; 4] = [
            AgentEffectSafetyClass::ReadOnly,
            AgentEffectSafetyClass::Idempotent,
            AgentEffectSafetyClass::Reconcileable,
            AgentEffectSafetyClass::NonIdempotent,
        ];

        fn exhausted(code: &str, detail: &str) -> OwedByExhaustedRow {
            OwedByExhaustedRow::Exhausted {
                code: code.to_string(),
                detail: detail.to_string(),
            }
        }

        #[test]
        fn a_failed_attempts_line_gives_back_its_code_and_detail() {
            for class in CLASSES {
                assert_eq!(
                    owed_by_exhausted_row(Some("tool-refused: the tool refused the call"), class),
                    exhausted("tool-refused", "the tool refused the call"),
                    "{class:?}"
                );
            }
        }

        #[test]
        fn a_line_is_split_at_its_first_separator() {
            for class in CLASSES {
                assert_eq!(
                    owed_by_exhausted_row(Some("a: b: c"), class),
                    exhausted("a", "b: c"),
                    "{class:?}"
                );
            }
        }

        #[test]
        fn the_worker_lost_line_gives_back_its_code() {
            for class in CLASSES {
                assert_eq!(
                    owed_by_exhausted_row(Some(WORKER_LOST_LINE), class),
                    exhausted(WORKER_LOST_CODE, AMBIGUOUS_BUDGET_SPENT_MESSAGE),
                    "{class:?}"
                );
            }
        }

        #[test]
        fn a_finding_that_established_nothing_parks_under_its_code() {
            for class in CLASSES {
                assert_eq!(
                    owed_by_exhausted_row(Some(RECONCILIATION_UNKNOWN.line), class),
                    OwedByExhaustedRow::Indeterminate {
                        code: "reconciliation-exhausted"
                    },
                    "{class:?}"
                );
            }
        }

        #[test]
        fn the_mismatch_line_is_a_finding_and_not_a_failed_attempt() {
            for class in CLASSES {
                assert_eq!(
                    owed_by_exhausted_row(Some(OUTCOME_MISMATCH.line), class),
                    OwedByExhaustedRow::Indeterminate {
                        code: "effect-outcome-mismatch"
                    },
                    "{class:?}"
                );
            }
        }

        /// Lines no exhausting site of this dispatcher writes.
        const UNKNOWN_SHAPES: [Option<&str>; 5] = [
            Some("no colon here"),
            Some("two words: detail"),
            Some(": detail"),
            Some(""),
            None,
        ];

        #[test]
        fn a_line_of_no_known_shape_parks_a_reconcileable_effect() {
            for line in UNKNOWN_SHAPES {
                assert_eq!(
                    owed_by_exhausted_row(line, AgentEffectSafetyClass::Reconcileable),
                    OwedByExhaustedRow::Indeterminate {
                        code: "reconciliation-exhausted"
                    },
                    "{line:?}"
                );
            }
        }

        /// Another writer can exhaust a row because an outcome is unknown,
        /// under a line of its own. For a non-idempotent effect an unknown
        /// outcome always parks, so a line that does not say otherwise
        /// parks it.
        #[test]
        fn a_line_of_no_known_shape_parks_a_non_idempotent_effect() {
            for line in UNKNOWN_SHAPES {
                assert_eq!(
                    owed_by_exhausted_row(line, AgentEffectSafetyClass::NonIdempotent),
                    OwedByExhaustedRow::Indeterminate {
                        code: "ticket-row-settled"
                    },
                    "{line:?}"
                );
            }
        }

        #[test]
        fn a_line_of_no_known_shape_exhausts_an_effect_that_is_safe_to_have_run() {
            for class in [
                AgentEffectSafetyClass::ReadOnly,
                AgentEffectSafetyClass::Idempotent,
            ] {
                for line in UNKNOWN_SHAPES {
                    assert_eq!(
                        owed_by_exhausted_row(line, class),
                        exhausted("ticket-row-settled", line.unwrap_or_default()),
                        "{class:?} {line:?}"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod fence_tests {
    use super::*;

    /// A model call produces a turn and a goal evaluation a verdict; every
    /// other kind acts on something outside the run.
    #[test]
    fn only_a_model_call_and_a_goal_evaluation_produce_nothing_but_their_result() {
        use crate::effect::AgentRunEffectKind as Kind;
        let every_kind = [
            Kind::ModelCall,
            Kind::ToolCall,
            Kind::CompensationCall,
            Kind::MemoryPromotionCall,
            Kind::GoalEvaluationCall,
            Kind::A2aSendCall,
            Kind::WorkflowStartCall,
            Kind::WorkflowCancelCall,
            Kind::ClaimAppendCall,
        ];
        let only: Vec<Kind> = every_kind
            .into_iter()
            .filter(|kind| produces_only_its_result(*kind))
            .collect();
        assert_eq!(only, vec![Kind::ModelCall, Kind::GoalEvaluationCall]);
    }
}
