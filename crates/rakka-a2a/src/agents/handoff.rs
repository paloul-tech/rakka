//! The in-process handoff-send executor.
//!
//! Implements [`rakka_agent::AgentA2aHandoffSendExecutor`] over the
//! agents-surface service core: a source run's outbound handoff enters the
//! exact normalization, authorization, durable deduplicated acceptance, and
//! projection path an external A2A caller uses (specification 8.9 and 14.4).
//! There is no local entity shortcut, including when source and target are
//! colocated.
//!
//! The send carries the persisted [`rakka_agent::AgentHandoffRecord`]
//! verbatim: its handoff id as the message id, its deduplication key as the
//! `io.rakka.command.deduplication_key`, the *same* `AgentTaskId` as
//! `message.task_id` — a handoff continues a task, never creates one — and
//! its handoff cluster under [`super::collaboration::META_COLLABORATION`]
//! with the v1 extension URI declared.
//!
//! On an ambiguous failure the executor probes the task's authoritative
//! durable state before giving up: a task whose materialized handoff
//! provenance names this handoff proves the transfer was durably recorded —
//! the finding is `Recorded`, converged exactly as an in-window replay would
//! have been — while an *unresolved* transfer under a different identity is
//! the explicit conflict. On an open task the probe never answers
//! definitively in the negative: an absent record at read time cannot prove
//! the ambiguously failed write will never land, so that case — like a probe
//! that cannot answer at all — leaves the attempt as a retryable error, and
//! the deduplicated re-send converges on the recorded transfer or records it
//! fresh. When the attempt budget spends out, the source run parks
//! indeterminate rather than resuming beside a possibly-live transfer. On a
//! task that has ended, nothing lands any more, and the probe refuses
//! `task-terminal` when the task holds no pending or accepted transfer under
//! this handoff (issue #299).

use std::sync::Arc;

use a2a::{Message, Part, PartContent, Role, SendMessageRequest, Task, TaskState};
use a2a_server::ServiceParams;
use rakka_agent::{
    AgentA2aHandoffFinding, AgentA2aHandoffSendExecutor, AgentAssignmentGeneration,
    AgentDispatchError, AgentDispatchFuture, AgentEntityState, AgentHandoffRecord, AgentRunEffect,
    AgentRunScope, AgentRunState, AgentTaskError, AgentTaskHistoryStore, AgentTaskState,
};
use rakka_agent_workflow::PrincipalRef;
use rakka_persistence::DurableStateStore;
use serde_json::{Map, Value};

use crate::mapping::{META_DEDUPLICATION_KEY, META_PRINCIPAL_REF};

use super::collaboration::{
    AgentHandoffCollaborationMetadata, AGENT_COLLABORATION_EXTENSION_URI, META_COLLABORATION,
};
use super::error::RakkaAgentA2AError;
use super::ingress::{META_AGENT_ID, META_TASK_DEFINITION};
use super::projection::{agent_task_state, AgentTaskCondition};
use super::service::SharedRakkaAgentA2AService;

/// In-process [`AgentA2aHandoffSendExecutor`] over the agents-surface
/// service core.
pub struct A2AAgentHandoffSendExecutor<
    Tasks,
    Agents,
    History,
    Runs,
    Teams,
    TeamHistory,
    Conversations,
    ConversationHistory,
> where
    Tasks: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore + Clone,
    Runs: DurableStateStore<AgentRunState>,
    Teams: DurableStateStore<rakka_agent::AgentTeamState>,
    TeamHistory: rakka_agent::AgentTeamHistoryStore + Clone,
    Conversations: rakka_persistence::DurableStateStore<rakka_agent::AgentConversationState>,
    ConversationHistory: rakka_agent::AgentConversationHistoryStore + Clone,
{
    service: SharedRakkaAgentA2AService<
        Tasks,
        Agents,
        History,
        Runs,
        Teams,
        TeamHistory,
        Conversations,
        ConversationHistory,
    >,
    principal: Option<PrincipalRef>,
    /// The chain the `A2aEgress` boundary evaluates over the outbound
    /// message, when a deployment installed one.
    egress_guardrails: Option<Arc<rakka_agent::AgentGuardrailChain>>,
}

impl<Tasks, Agents, History, Runs, Teams, TeamHistory, Conversations, ConversationHistory>
    A2AAgentHandoffSendExecutor<
        Tasks,
        Agents,
        History,
        Runs,
        Teams,
        TeamHistory,
        Conversations,
        ConversationHistory,
    >
where
    Tasks: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore + Clone,
    Runs: DurableStateStore<AgentRunState>,
    Teams: DurableStateStore<rakka_agent::AgentTeamState>,
    TeamHistory: rakka_agent::AgentTeamHistoryStore + Clone,
    Conversations: rakka_persistence::DurableStateStore<rakka_agent::AgentConversationState>,
    ConversationHistory: rakka_agent::AgentConversationHistoryStore + Clone,
{
    /// Wraps a service.
    #[must_use]
    pub const fn new(
        service: SharedRakkaAgentA2AService<
            Tasks,
            Agents,
            History,
            Runs,
            Teams,
            TeamHistory,
            Conversations,
            ConversationHistory,
        >,
    ) -> Self {
        Self {
            service,
            principal: None,
            egress_guardrails: None,
        }
    }

    /// Sets the principal recorded as the handing-off caller's identity.
    #[must_use]
    pub fn with_principal(mut self, principal: PrincipalRef) -> Self {
        self.principal = Some(principal);
        self
    }

    /// Installs the guardrail chain the `A2aEgress` boundary evaluates over
    /// every outbound handoff message, including the cluster's `reason` and
    /// `context` text, before the service sees it. A block is a determinate
    /// `Refused` finding under `guardrail-blocked`; a transform is what is
    /// sent.
    #[must_use]
    pub fn with_egress_guardrails(mut self, chain: Arc<rakka_agent::AgentGuardrailChain>) -> Self {
        self.egress_guardrails = Some(chain);
        self
    }

    fn request_for(&self, record: &AgentHandoffRecord) -> SendMessageRequest {
        let mut message = Message::new(
            Role::User,
            vec![Part {
                content: PartContent::Data(serde_json::json!({
                    "handoff": record.handoff.as_str(),
                })),
                filename: None,
                media_type: Some("application/json".to_string()),
                metadata: None,
            }],
        );
        message.message_id = record.a2a_message_id.clone();
        // The same task, continued: this is what routes the send into the
        // handoff arm rather than a creation.
        message.task_id = Some(record.task.as_str().to_string());
        message.extensions = Some(vec![AGENT_COLLABORATION_EXTENSION_URI.to_string()]);

        let mut metadata = Map::new();
        metadata.insert(
            META_DEDUPLICATION_KEY.to_string(),
            Value::String(record.deduplication_key.clone()),
        );
        metadata.insert(
            META_AGENT_ID.to_string(),
            Value::String(record.resolved.agent.as_str().to_string()),
        );
        metadata.insert(
            META_TASK_DEFINITION.to_string(),
            Value::String(record.resolved.task_definition.as_str().to_string()),
        );
        metadata.insert(
            META_COLLABORATION.to_string(),
            AgentHandoffCollaborationMetadata::from_record(record).to_value(),
        );
        if let Some(principal) = self.principal.as_ref() {
            // The shared encoder keeps colon-free principals on the compact
            // string and spells colon-bearing ids (SPIFFE, ARN) as the
            // object form, so the identity the authorizer binds is the one
            // that was configured, never a truncation at the first colon.
            metadata.insert(
                META_PRINCIPAL_REF.to_string(),
                crate::mapping::principal_ref_to_value(principal),
            );
        }
        // Egress injection (specification 17.5): the record's committed
        // context rides the standard W3C keys; invalid context injects
        // nothing rather than failing the send.
        let mut carrier = rakka_agent_workflow::AgentAttributes::new();
        if rakka_agent_workflow::inject_agent_trace_context(&record.telemetry, &mut carrier).is_ok()
        {
            for (key, value) in carrier {
                metadata.insert(key, Value::String(value));
            }
        }
        SendMessageRequest {
            message,
            configuration: None,
            metadata: Some(metadata.into_iter().collect()),
            tenant: Some(record.source_run.tenant().as_str().to_string()),
        }
    }

    /// Probes the task's authoritative durable state for this handoff.
    ///
    /// Reads the durable task snapshot directly — never the public
    /// projection, which is an observability read model that may lag the
    /// commit, and never `tasks/get`, whose deployment authorization gates
    /// external callers while this probe is the deployment's own recovery
    /// step. `Ok(Some(finding))` is a definitive answer; `Ok(None)` means
    /// the task's durable state records no transfer under this handoff's
    /// identity *at read time* — a task carrying no handoff, or only a
    /// settled previous hop. That is deliberately not definitive: the write
    /// that failed ambiguously may still land after this read, so the
    /// caller keeps the attempt retryable rather than resuming the source;
    /// `Err` means the probe itself could not answer.
    ///
    /// One absence is definitive: a task that has **ended** and holds no
    /// pending or accepted transfer under this handoff answers
    /// `Refused { code: "task-terminal" }` (issue #299). Nothing records a
    /// transfer on an ended task, so no late write can land. That is read
    /// from durable facts only: the task holds no transfer cell, or its cell
    /// names another handoff made from a generation no later than this
    /// record's `source_generation`. Recording this handoff writes a cell
    /// from this record's generation. A hop that later replaces it from the
    /// *same* generation comes only after this one was refused and the task
    /// restored its source (the restore keeps the generation), so this hop
    /// was then never recorded, or recorded and refused; either way no
    /// transfer under it is pending or accepted. A hop made from a *later*
    /// generation (the target's, or a reassignment's) may be hiding a
    /// transfer this handoff recorded and the target accepted, so that cell
    /// keeps the answer below it.
    async fn probe(
        &self,
        record: &AgentHandoffRecord,
    ) -> Result<Option<AgentA2aHandoffFinding>, RakkaAgentA2AError> {
        let Some((snapshot, run)) = self
            .service
            .authoritative_task_view(record.source_run.tenant().as_str(), record.task.as_str())
            .await?
        else {
            // No durable task at all: nothing can have recorded the transfer.
            return Ok(None);
        };
        let peer_status = peer_status_label(&agent_task_state(AgentTaskCondition {
            task: snapshot.status,
            run,
        }));
        let cannot_hold_this_handoff = snapshot.handoff.as_deref().is_none_or(|held| {
            held.handoff != record.handoff
                && held.source_assignment.generation <= record.source_generation
        });
        match snapshot.handoff.as_deref() {
            Some(held) if held.handoff == record.handoff => {
                Ok(Some(AgentA2aHandoffFinding::Recorded {
                    target_generation: held.target_generation,
                    peer_status: peer_status.to_string(),
                }))
            }
            _ if snapshot.status.is_terminal() && cannot_hold_this_handoff => {
                Ok(Some(AgentA2aHandoffFinding::Refused {
                    code: "task-terminal".to_string(),
                    message: AgentTaskError::Terminal {
                        status: snapshot.status,
                    }
                    .to_string(),
                    reason: None,
                }))
            }
            Some(held) if !held.is_settled() => Ok(Some(AgentA2aHandoffFinding::Conflict {
                code: "handoff-conflict".to_string(),
                message: format!(
                    "the task {} carries the unresolved transfer {}, which this handoff's \
                     identity does not own",
                    record.task, held.handoff
                ),
            })),
            // No transfer, or a previous hop that already settled: history,
            // not a conflict. On an open task the failed write may still
            // land, so the absence is not definitive; on an ended task this
            // is a cell from a later generation that may be hiding a
            // transfer this handoff recorded.
            _ => Ok(None),
        }
    }

    /// Answers a send whose `Ok` reply did not echo this handoff.
    ///
    /// Reaching here means the service durably committed the deduplicated
    /// handoff command: `record_handoff` refuses without mutating — so an
    /// unrecorded transfer surfaces as an error, never a task view — and the
    /// journal's deduplication answers only for an operation that committed.
    /// "No transfer was recorded" is therefore the one reading that is
    /// provably false, and the probe's conflict must not be borrowed for it.
    /// The task's durable state disambiguates instead: a cell naming this
    /// handoff is the recorded transfer, its public echo merely lagging; a
    /// cell naming a *different* transfer means this hop was recorded,
    /// settled, and replaced — the pending guard admits a successor only
    /// past a settled predecessor — which is still `Recorded`, never proof
    /// the target accepted, with the resolution reaching the source through
    /// the task's handoff-result exchange exactly as for an unsuperseded
    /// hop. Only a state that contradicts the commitment — no durable task,
    /// an empty cell — leaves the attempt retryable, because resuming the
    /// source beside a transfer whose record cannot be read yet is the
    /// ambiguity the specification forbids.
    async fn finding_for_committed_send(
        &self,
        record: &AgentHandoffRecord,
    ) -> Result<AgentA2aHandoffFinding, AgentDispatchError> {
        let view = self
            .service
            .authoritative_task_view(record.source_run.tenant().as_str(), record.task.as_str())
            .await;
        let (snapshot, run) = match view {
            Ok(Some(view)) => view,
            Ok(None) => {
                return Err(AgentDispatchError::Invocation {
                    code: "handoff-not-echoed",
                    message: format!(
                        "the accepted send's task {} has no durable state to answer from; \
                         the deduplicated send re-drives",
                        record.task
                    ),
                })
            }
            Err(error) => {
                return Err(AgentDispatchError::Invocation {
                    code: error.code(),
                    message: error.to_string(),
                })
            }
        };
        let peer_status = peer_status_label(&agent_task_state(AgentTaskCondition {
            task: snapshot.status,
            run,
        }));
        match snapshot.handoff.as_deref() {
            Some(held) if held.handoff == record.handoff => Ok(AgentA2aHandoffFinding::Recorded {
                target_generation: held.target_generation,
                peer_status: peer_status.to_string(),
            }),
            Some(_) => Ok(AgentA2aHandoffFinding::Recorded {
                target_generation: None,
                peer_status: peer_status.to_string(),
            }),
            None => Err(AgentDispatchError::Invocation {
                code: "handoff-not-echoed",
                message: format!(
                    "the answering task {} holds no handoff record though the send committed; \
                     the deduplicated send re-drives",
                    record.task
                ),
            }),
        }
    }
}

/// The stable kebab-case label of one peer task state, for the handoff
/// receipt's durable `peer_status`.
fn peer_status_label(state: &TaskState) -> &'static str {
    match state {
        TaskState::Unspecified => "unspecified",
        TaskState::Submitted => "submitted",
        TaskState::Working => "working",
        TaskState::Completed => "completed",
        TaskState::Failed => "failed",
        TaskState::Canceled => "canceled",
        TaskState::InputRequired => "input-required",
        TaskState::Rejected => "rejected",
        TaskState::AuthRequired => "auth-required",
    }
}

/// The handoff id the task's collaboration echo names, when it names one.
///
/// The echo is recorded when the transfer durably commits, so it answers the
/// ownership question even after the handoff operation aged out of the
/// task's bounded deduplication window.
fn handoff_echo_id(task: &Task) -> Option<&str> {
    task.metadata
        .as_ref()
        .and_then(|metadata| metadata.get(META_COLLABORATION))
        .and_then(|echo| echo.get("handoff"))
        .and_then(Value::as_str)
}

/// Maps one service outcome onto the executor's finding vocabulary.
///
/// Definitive answers — a version refusal, a non-committing handoff refusal,
/// an authorization or normalization failure — become findings; store and
/// read failures become retryable attempt errors under the effect's
/// idempotent attempt bound, which the derived deduplication key makes safe.
/// That includes a task error that committed nothing and may pass
/// ([`task_error_is_transient`]): an agent read that fails, or a full
/// history outbox (issue #307).
fn finding_for_error(
    error: RakkaAgentA2AError,
) -> Result<AgentA2aHandoffFinding, AgentDispatchError> {
    match error {
        RakkaAgentA2AError::Unsupported {
            operation: "agent-collaboration",
            reason,
        } => Ok(AgentA2aHandoffFinding::Refused {
            code: "collaboration-version-unsupported".to_string(),
            message: reason.to_string(),
            reason: None,
        }),
        RakkaAgentA2AError::Task(error) => {
            if task_error_is_ambiguous(&error) || task_error_is_transient(&error) {
                Err(AgentDispatchError::Invocation {
                    code: error.code(),
                    message: error.to_string(),
                })
            } else {
                Ok(AgentA2aHandoffFinding::Refused {
                    code: error.code().to_string(),
                    message: error.to_string(),
                    reason: None,
                })
            }
        }
        RakkaAgentA2AError::Refused {
            code,
            message,
            reason,
        } => Ok(AgentA2aHandoffFinding::Refused {
            code,
            message,
            reason,
        }),
        RakkaAgentA2AError::Entity(_)
        | RakkaAgentA2AError::Run(_)
        | RakkaAgentA2AError::Projection(_) => Err(AgentDispatchError::Invocation {
            code: error.code(),
            message: error.to_string(),
        }),
        definitive => Ok(AgentA2aHandoffFinding::Refused {
            code: definitive.code().to_string(),
            message: definitive.to_string(),
            reason: None,
        }),
    }
}

impl<Tasks, Agents, History, Runs, Teams, TeamHistory, Conversations, ConversationHistory>
    AgentA2aHandoffSendExecutor
    for A2AAgentHandoffSendExecutor<
        Tasks,
        Agents,
        History,
        Runs,
        Teams,
        TeamHistory,
        Conversations,
        ConversationHistory,
    >
where
    Tasks: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore + Clone,
    Runs: DurableStateStore<AgentRunState>,
    Teams: DurableStateStore<rakka_agent::AgentTeamState>,
    TeamHistory: rakka_agent::AgentTeamHistoryStore + Clone,
    Conversations: rakka_persistence::DurableStateStore<rakka_agent::AgentConversationState>,
    ConversationHistory: rakka_agent::AgentConversationHistoryStore + Clone,
{
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        handoff: &'a AgentHandoffRecord,
        _credential: Option<&'a rakka_agent_workflow::AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aHandoffFinding> {
        Box::pin(async move {
            let mut send = self.request_for(handoff);
            if let Some(chain) = self.egress_guardrails.as_ref() {
                let text = super::guardrails::A2aCollaborationText {
                    reason: Some(handoff.reason.clone()),
                    context: handoff.context.clone(),
                    reason_required: true,
                    ..super::guardrails::A2aCollaborationText::default()
                };
                match super::guardrails::evaluate_a2a_content(
                    chain,
                    rakka_agent::AgentGuardrailBoundary::A2aEgress,
                    rakka_agent::AgentGuardrailSubject::Run(scope),
                    &send.message.parts,
                    Some(&text),
                ) {
                    Ok(review) => {
                        super::guardrails::log_review(&review, "the outbound handoff message");
                        if let Some(text) = review.text {
                            // The cluster is built from the record, so a
                            // rewritten reason or context is carried by
                            // rebuilding the message from a rewritten record.
                            let mut rewritten = handoff.clone();
                            if let Some(reason) = text.reason {
                                rewritten.reason = reason;
                            }
                            rewritten.context = text.context;
                            send = self.request_for(&rewritten);
                        }
                        if let Some(parts) = review.parts {
                            send.message.parts = parts;
                        }
                    }
                    Err(refusal) => {
                        return Ok(AgentA2aHandoffFinding::Refused {
                            code: refusal.code,
                            message: refusal.message,
                            reason: refusal.reason,
                        });
                    }
                }
            }
            let task = match self
                .service
                .send_message(&ServiceParams::new(), &send)
                .await
            {
                Ok(task) => task,
                Err(error) if error_is_retryable(&error) => {
                    // The ambiguous case: the send may or may not have
                    // committed. The probe answers definitively only in the
                    // affirmative — a recorded transfer, or a foreign
                    // unresolved one — or for an ended task that cannot have
                    // recorded it, which refuses `task-terminal` since
                    // nothing lands on it any more (issue #299). On an open
                    // task an *absent* record is not proof of absence: the very write that failed ambiguously may
                    // still land after the probe reads, so declaring the
                    // transfer definitively unrecorded would resume the
                    // source beside a live transfer. The attempt stays
                    // retryable instead: the deduplicated re-send converges
                    // — echoing the late-landing write or recording fresh —
                    // and an exhausted budget parks the source indeterminate
                    // rather than resuming it.
                    return match self.probe(handoff).await {
                        Ok(Some(finding)) => Ok(finding),
                        Ok(None) => Err(AgentDispatchError::Invocation {
                            code: "handoff-unrecorded",
                            message: "the send failed and the task's durable state does not \
                                      record the transfer yet; absence at probe time cannot \
                                      prove the failed write will never land, so the \
                                      deduplicated send re-drives"
                                .to_string(),
                        }),
                        Err(probe_error) => Err(AgentDispatchError::Invocation {
                            code: probe_error.code(),
                            message: probe_error.to_string(),
                        }),
                    };
                }
                Err(RakkaAgentA2AError::Task(error)) => {
                    // A task error that is no store failure is a refusal, but
                    // since issue #277 it may also come after the transfer
                    // committed: a retried send runs the task's settle pass
                    // before it answers, and returns any error that pass
                    // meets (a history-sequence conflict, an agent read that
                    // fails) in place of `Duplicate`. Settling that as a
                    // refusal would resume the source beside the transfer it
                    // recorded. So the task's durable state is read first,
                    // and a transfer recorded under this handoff answers
                    // `Recorded`. An ended task that cannot have recorded it
                    // answers the probe's `task-terminal` refusal, whatever
                    // the pass met, so the source hears the task's own reason
                    // (issue #299). Anything else leaves the error's own
                    // reading standing: a refusal, or a retryable attempt for
                    // a fault that committed nothing (issue #307). A read
                    // that fails stays retryable, since a refusal settled
                    // then could resume the source beside a transfer the
                    // read could not see.
                    let refusal = finding_for_error(RakkaAgentA2AError::Task(error));
                    return match self.probe(handoff).await {
                        Ok(Some(recorded @ AgentA2aHandoffFinding::Recorded { .. })) => {
                            Ok(recorded)
                        }
                        Ok(Some(refused @ AgentA2aHandoffFinding::Refused { .. })) => Ok(refused),
                        Ok(_) => refusal,
                        Err(probe_error) => Err(AgentDispatchError::Invocation {
                            code: probe_error.code(),
                            message: probe_error.to_string(),
                        }),
                    };
                }
                Err(error) => return finding_for_error(error),
            };
            // The identity check behind the deduplication key: the answering
            // task must echo *this* handoff. A mismatched or missing echo is
            // never a definitive conflict here: the `Ok` answer proves the
            // deduplicated command committed, so the latest-only cell has
            // moved past this settled hop — a deduplicated replay answering
            // with the current view — or the public echo lags the commit.
            // The task's authoritative durable state answers, not the echo.
            match handoff_echo_id(&task) {
                Some(echoed) if echoed == handoff.handoff.as_str() => {}
                _ => return self.finding_for_committed_send(handoff).await,
            }
            let target_generation = task
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get(META_COLLABORATION))
                .and_then(|echo| echo.get("handoff-target-generation"))
                .and_then(Value::as_u64)
                .map(AgentAssignmentGeneration::new);
            Ok(AgentA2aHandoffFinding::Recorded {
                target_generation,
                peer_status: peer_status_label(&task.status.state).to_string(),
            })
        })
    }
}

/// Whether a task-entity error leaves the send's outcome unknown: a store
/// failure that may have struck around the durable commit, whichever layer
/// wrapped it — the entity facade surfaces a write failure through the
/// choreography host, not only as a bare persistence error. Shared with the
/// delegation executor, whose sends commit through the same entity facade
/// and must classify the same store failures as retryable.
pub(super) fn task_error_is_ambiguous(error: &AgentTaskError) -> bool {
    match error {
        AgentTaskError::Persistence(_) => true,
        AgentTaskError::Choreography(inner) => matches!(
            inner.as_ref(),
            rakka_agent::AgentChoreographyError::Persistence(_)
        ),
        _ => false,
    }
}

/// Whether a task-entity error is a fault that committed nothing on this
/// attempt and may pass: the assignee agent's durable state could not be
/// read, or the task owes its history sink more rows than it may hold.
///
/// It is not [`task_error_is_ambiguous`]: the fault itself writes nothing.
/// But the command it interrupted may have committed on an earlier attempt,
/// and a retried send returns the error its settle pass meets in place of
/// `Duplicate` (issue #277), so both callers read durable state first (the
/// child at the derived address, or the task's transfer cell) and let this
/// reading stand only when that read proves nothing. It is not a refusal
/// either: the command was never judged, and the task entity itself counts
/// both as faults rather than refusals. The derived deduplication key makes
/// a re-send safe, so the attempt stays retryable under the effect's bound
/// (issue #307). A full outbox normally surfaces as the failed flush's own
/// store error, which is ambiguous; this arm covers the backlog answer
/// itself. Shared with the delegation executor.
pub(super) fn task_error_is_transient(error: &AgentTaskError) -> bool {
    matches!(
        error,
        AgentTaskError::AgentRead { .. } | AgentTaskError::HistoryBacklog { .. }
    )
}

/// Whether a service error leaves the send's outcome unknown: a store or
/// read failure that may have struck after the durable commit.
fn error_is_retryable(error: &RakkaAgentA2AError) -> bool {
    match error {
        RakkaAgentA2AError::Task(error) => task_error_is_ambiguous(error),
        RakkaAgentA2AError::Entity(_)
        | RakkaAgentA2AError::Run(_)
        | RakkaAgentA2AError::Projection(_) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #307: a task error that commits nothing and may pass, an agent
    /// read that fails or a full history outbox, is a retryable attempt under
    /// its own code, never a refusal. A refusal of the command itself is
    /// still settled as one.
    #[test]
    fn transient_task_errors_are_retryable_attempts() {
        let agent = rakka_agent::AgentId::new("billing-agent").expect("the agent id is valid");
        for (error, code) in [
            (
                AgentTaskError::AgentRead {
                    agent,
                    message: "the agent store is unavailable".to_string(),
                },
                "task-agent-read-failed",
            ),
            (
                AgentTaskError::HistoryBacklog {
                    pending: 64,
                    maximum: 64,
                },
                "task-history-backlog",
            ),
        ] {
            let finding = finding_for_error(RakkaAgentA2AError::Task(error));
            assert!(
                matches!(&finding, Err(AgentDispatchError::Invocation { code: found, .. }) if *found == code),
                "{code} is a retryable attempt, got {finding:?}"
            );
        }
        let refused = finding_for_error(RakkaAgentA2AError::Task(AgentTaskError::Terminal {
            status: rakka_agent::AgentTaskStatus::Cancelled,
        }));
        assert!(
            matches!(&refused, Ok(AgentA2aHandoffFinding::Refused { code, .. }) if code == "task-terminal"),
            "a terminal task's refusal stands, got {refused:?}"
        );
    }
}
