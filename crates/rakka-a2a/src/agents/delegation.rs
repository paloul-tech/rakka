//! The in-process delegation-send executor.
//!
//! Implements [`rakka_agent::AgentA2aSendExecutor`] over the agents-surface
//! service core: a parent run's outbound A2A send enters the exact
//! normalization, authorization, catalog resolution, durable deduplicated
//! acceptance, and projection path an external A2A caller uses
//! (specification 14.4). There is no local entity shortcut — the executor is
//! to the delegation effect what [`super::client::A2AAgentClientTransport`]
//! is to the typed client.
//!
//! The send carries the persisted [`rakka_agent::AgentDelegationRecord`]
//! verbatim: its delegation id as the message id, its deduplication key as
//! the `io.rakka.command.deduplication_key`, its resolved target as the
//! `io.rakka.agent.*` selection, and its collaboration envelope under
//! [`super::collaboration::META_COLLABORATION`] with the v1 extension URI
//! declared. Because the receiving surface derives the child task id from
//! the deduplication key, every retry of one delegation converges on one
//! logical child — and a child that answers under a *different* delegation
//! identity is reported as the explicit conflict of specification 6.6, never
//! adopted.

use std::sync::Arc;

use a2a::{Message, Part, PartContent, Role, SendMessageRequest, Task, TaskState};
use a2a_server::ServiceParams;
use rakka_agent::{
    AgentA2aSendExecutor, AgentA2aSendFinding, AgentDelegationRecord, AgentDispatchError,
    AgentDispatchFuture, AgentEntityState, AgentRunEffect, AgentRunScope, AgentRunState,
    AgentTaskError, AgentTaskHistoryStore, AgentTaskId, AgentTaskState,
};
use rakka_agent_workflow::PrincipalRef;
use rakka_persistence::DurableStateStore;
use serde_json::{Map, Value};

use crate::mapping::{META_DEDUPLICATION_KEY, META_PRINCIPAL_REF};

use super::collaboration::{
    AgentCollaborationMetadata, AGENT_COLLABORATION_EXTENSION_URI, META_COLLABORATION,
};
use super::error::RakkaAgentA2AError;
use super::ingress::{META_AGENT_ID, META_TASK_DEFINITION};
use super::service::SharedRakkaAgentA2AService;

/// In-process [`AgentA2aSendExecutor`] over the agents-surface service core.
pub struct A2AAgentDelegationSendExecutor<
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
    A2AAgentDelegationSendExecutor<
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

    /// Sets the principal recorded as the delegating caller's identity.
    #[must_use]
    pub fn with_principal(mut self, principal: PrincipalRef) -> Self {
        self.principal = Some(principal);
        self
    }

    /// Installs the guardrail chain the `A2aEgress` boundary evaluates over
    /// every outbound delegation message, before the service sees it. A
    /// block is a determinate `Refused` finding under `guardrail-blocked`; a
    /// transform is what is sent.
    #[must_use]
    pub fn with_egress_guardrails(mut self, chain: Arc<rakka_agent::AgentGuardrailChain>) -> Self {
        self.egress_guardrails = Some(chain);
        self
    }

    fn request_for(&self, record: &AgentDelegationRecord) -> Result<SendMessageRequest, String> {
        // The parent-side interception only ever builds bounded inline
        // input; anything else means a record this executor cannot encode
        // as message parts, refused rather than half-sent.
        let Some(input) = record.input.inline_value() else {
            return Err("the delegation input is not inline content".to_string());
        };
        let mut message = Message::new(
            Role::User,
            vec![Part {
                content: PartContent::Data(input.clone()),
                filename: None,
                media_type: Some("application/json".to_string()),
                metadata: None,
            }],
        );
        message.message_id = record.a2a_message_id.clone();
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
            AgentCollaborationMetadata::from_record(record).to_value(),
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
        Ok(SendMessageRequest {
            message,
            configuration: None,
            metadata: Some(metadata.into_iter().collect()),
            tenant: Some(record.parent_run.tenant().as_str().to_string()),
        })
    }

    /// Answers the send from the child task the peer durably holds at
    /// `tenant`/`task`, when the send itself could not answer.
    ///
    /// The held task's durable delegation provenance, recorded at its
    /// creation, decides. A child naming this delegation is its own, and the
    /// send converges on it exactly as an answered send would have. A child
    /// naming another delegation is the conflict of specification 6.6. With
    /// no child, the answer is `absent`: the caller's own reading of the
    /// failure. A read that fails stays retryable with its own error, since
    /// a refusal settled then could strand a child the read could not see.
    ///
    /// The read goes to the durable snapshot directly, never `tasks/get`,
    /// whose deployment authorization gates external callers while this is
    /// the deployment's own recovery step: an authorizer that denies the
    /// principal-less read must not turn a recoverable send into a
    /// definitive refusal that strands the durably created child.
    async fn adopt_held_child(
        &self,
        tenant: &str,
        task: &str,
        delegation: &AgentDelegationRecord,
        absent: Result<AgentA2aSendFinding, AgentDispatchError>,
    ) -> Result<AgentA2aSendFinding, AgentDispatchError> {
        match self.service.authoritative_task_view(tenant, task).await {
            Ok(Some((snapshot, run))) => {
                let owned = snapshot
                    .delegation
                    .as_deref()
                    .is_some_and(|provenance| provenance.delegation == delegation.delegation);
                if !owned {
                    return Ok(AgentA2aSendFinding::Conflict {
                        code: "delegation-child-conflict".to_string(),
                        message: format!(
                            "the peer holds already-created task {}, which this delegation's \
                             identity does not own",
                            snapshot.scope.task()
                        ),
                    });
                }
                let child_task = snapshot.scope.task().clone();
                let peer_status = peer_status_label(&super::projection::agent_task_state(
                    super::projection::AgentTaskCondition {
                        task: snapshot.status,
                        run,
                    },
                ));
                Ok(AgentA2aSendFinding::Sent {
                    child_task,
                    child_run: None,
                    peer_status: peer_status.to_string(),
                })
            }
            Ok(None) => absent,
            Err(error) => Err(AgentDispatchError::Invocation {
                code: error.code(),
                message: error.to_string(),
            }),
        }
    }
}

/// The stable kebab-case label of one peer task state, for the delegation
/// cell's durable `peer_status`.
///
/// A direct match, deliberately not the peer type's own serialization: that
/// produces protobuf wire labels (`TASK_STATE_COMPLETED`), and a durable
/// record that carried them would pin an inconsistent format the crate's
/// label discipline could never clean up.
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

/// Whether the task's collaboration echo names this delegation.
///
/// The echo is recorded at the child's durable creation, so it answers the
/// ownership question even after the create operation aged out of the
/// child's bounded deduplication window.
fn echoes_delegation(task: &Task, delegation: &AgentDelegationRecord) -> bool {
    task.metadata
        .as_ref()
        .and_then(|metadata| metadata.get(META_COLLABORATION))
        .and_then(|echo| echo.get("delegation"))
        .and_then(Value::as_str)
        == Some(delegation.delegation.as_str())
}

/// Maps one service outcome onto the executor's finding vocabulary.
///
/// Definitive answers — a version refusal, an authorization or normalization
/// failure — become findings; store and read failures become retryable
/// attempt errors under the effect's idempotent attempt bound, which the
/// derived deduplication key makes safe. That includes a task error that
/// committed nothing and may pass (`task_error_is_transient`): an agent read
/// that fails, or a full history outbox (issue #307). `task-already-created` never reaches
/// this map from the send path: the executor disambiguates it against the
/// held task's durable delegation provenance first, because the child's
/// deduplication window is bounded and an aged-out replay of this
/// delegation's own send earns the same refusal a genuine conflict does. Any
/// other task error reaches it from the send path only after the executor
/// has read the child at the send's derived address and found none (issue
/// #277).
fn finding_for_error(error: RakkaAgentA2AError) -> Result<AgentA2aSendFinding, AgentDispatchError> {
    match error {
        RakkaAgentA2AError::Unsupported {
            operation: "agent-collaboration",
            reason,
        } => Ok(AgentA2aSendFinding::Refused {
            code: "collaboration-version-unsupported".to_string(),
            message: reason.to_string(),
            reason: None,
        }),
        // The same ambiguity rule as the handoff executor's: a store failure
        // may have struck *after* the child's durable creation committed —
        // the entity applies commit-before-settle, and the facade surfaces a
        // settle-pass write failure through the choreography host — so
        // settling it as a definitive refusal would strand a durably created
        // child while the parent records the delegation as refused. The
        // retryable error keeps the deduplicated send re-driving. The send
        // path reads the child's durable record before it falls back to
        // this classification, so a child that exists converges at once.
        // A transient fault that committed nothing, an agent read that
        // fails or a full history outbox, is retried for the same reason a
        // store failure is: the command was never judged, and a refusal
        // settled now would end the delegation over a fault that may pass
        // (issue #307).
        RakkaAgentA2AError::Task(error) => {
            if super::handoff::task_error_is_ambiguous(&error)
                || super::handoff::task_error_is_transient(&error)
            {
                Err(AgentDispatchError::Invocation {
                    code: error.code(),
                    message: error.to_string(),
                })
            } else {
                Ok(AgentA2aSendFinding::Refused {
                    code: error.code().to_string(),
                    message: error.to_string(),
                    reason: None,
                })
            }
        }
        // The entity's own stable refusal code survives onto the finding,
        // as it does on the handoff executor: the enclosing variant's
        // `code()` is the flat `refused`, which would erase which rule
        // refused — an ingress guardrail block, say, reaching an in-process
        // send as `guardrail-blocked`.
        RakkaAgentA2AError::Refused {
            code,
            message,
            reason,
        } => Ok(AgentA2aSendFinding::Refused {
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
        definitive => Ok(AgentA2aSendFinding::Refused {
            code: definitive.code().to_string(),
            message: definitive.to_string(),
            reason: None,
        }),
    }
}

impl<Tasks, Agents, History, Runs, Teams, TeamHistory, Conversations, ConversationHistory>
    AgentA2aSendExecutor
    for A2AAgentDelegationSendExecutor<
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
        delegation: &'a AgentDelegationRecord,
        _credential: Option<&'a rakka_agent_workflow::AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aSendFinding> {
        Box::pin(async move {
            let mut send = match self.request_for(delegation) {
                Ok(send) => send,
                Err(message) => {
                    return Ok(AgentA2aSendFinding::Refused {
                        code: "delegation-input-unsupported".to_string(),
                        message,
                        reason: None,
                    });
                }
            };
            if let Some(chain) = self.egress_guardrails.as_ref() {
                match super::guardrails::evaluate_a2a_content(
                    chain,
                    rakka_agent::AgentGuardrailBoundary::A2aEgress,
                    rakka_agent::AgentGuardrailSubject::Run(scope),
                    &send.message.parts,
                    None,
                ) {
                    Ok(review) => {
                        super::guardrails::log_review(&review, "the outbound delegation message");
                        if let Some(parts) = review.parts {
                            send.message.parts = parts;
                        }
                    }
                    Err(refusal) => {
                        return Ok(AgentA2aSendFinding::Refused {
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
                Err(RakkaAgentA2AError::Task(AgentTaskError::AlreadyCreated { scope })) => {
                    // The child's deduplication window is bounded, so this
                    // refusal has two honest readings: a genuine conflict, or
                    // a replay of this delegation's own send whose create
                    // operation aged out of the child's operation log. The
                    // held task's durable delegation provenance decides
                    // which: a child naming this delegation is its own,
                    // converged exactly as an in-window replay would have
                    // been, and only a child this identity does not own is
                    // reported as the conflict. The entity said the child
                    // exists, so a record that cannot be read yet is a
                    // contradiction, not proof: the attempt stays retryable
                    // rather than resuming the parent beside a child it may
                    // own.
                    let unreadable = AgentDispatchError::Invocation {
                        code: "delegation-child-unreadable",
                        message: format!(
                            "the peer reported task {} already created, but its durable \
                             state is not readable yet; the deduplicated send re-drives",
                            scope.task()
                        ),
                    };
                    return self
                        .adopt_held_child(
                            scope.tenant().as_str(),
                            scope.task().as_str(),
                            delegation,
                            Err(unreadable),
                        )
                        .await;
                }
                Err(RakkaAgentA2AError::Task(error)) => {
                    // Any other task error may have come after the child's
                    // create committed, in the settle pass that follows it:
                    // a store failure, or since issue #277 any error that
                    // pass meets, which a retried send now returns in place
                    // of `Duplicate` (a history-sequence conflict, an agent
                    // read that fails). Settling it from the error alone
                    // would record the delegation as failed beside a child
                    // it durably created, outright or after a bounded number
                    // of retries that fail the same way while the fault
                    // lasts: the parent's fan-in would count a child that
                    // exists as one that failed to. So the
                    // executor reads the child at the address the send
                    // derived first, as the handoff executor does. Only a
                    // recorded child is proof. With none, the error's own
                    // reading stands: a store failure stays retryable, since
                    // the write that failed may still land and the
                    // deduplicated re-send converges, a fault that committed
                    // nothing (an agent read that fails, a full history
                    // outbox) stays retryable too, and a refusal is settled
                    // as one.
                    let unproven = finding_for_error(RakkaAgentA2AError::Task(error));
                    return match self.service.normalized_send(&ServiceParams::new(), &send) {
                        Ok(normalized) => {
                            self.adopt_held_child(
                                normalized.tenant.as_str(),
                                normalized.task.as_str(),
                                delegation,
                                unproven,
                            )
                            .await
                        }
                        Err(_) => unproven,
                    };
                }
                Err(error) => return finding_for_error(error),
            };
            // The identity check behind the deduplication key: the answering
            // task must echo *this* delegation. A task that answers without
            // the echo, or under another delegation, is a child this
            // delegation does not own — the explicit conflict, never an
            // adoption.
            if !echoes_delegation(&task, delegation) {
                return Ok(AgentA2aSendFinding::Conflict {
                    code: "delegation-child-mismatch".to_string(),
                    message: format!(
                        "the answering task {} does not echo delegation {}",
                        task.id, delegation.delegation
                    ),
                });
            }
            let child_task =
                AgentTaskId::new(&task.id).map_err(|error| AgentDispatchError::Invocation {
                    code: "invalid-identity",
                    message: error.to_string(),
                })?;
            Ok(AgentA2aSendFinding::Sent {
                child_task,
                child_run: None,
                peer_status: peer_status_label(&task.status.state).to_string(),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store failure surfaced through the choreography host is the
    /// post-commit half of the entity's commit-before-settle ordering: the
    /// child's creation may already be durable when the settle pass's write
    /// fails. The send reads the child before it settles such an error, and
    /// adopts one it finds (issue #277). This classification decides the rest:
    /// with no child to read, the write that failed may still land, so it must
    /// stay a retryable attempt. A definitive refusal would record the
    /// delegation as refused beside a child that then appears, and nothing
    /// would send again to find it.
    #[test]
    fn a_choreography_persistence_failure_stays_retryable() {
        let error = RakkaAgentA2AError::Task(AgentTaskError::Choreography(Box::new(
            rakka_agent::AgentChoreographyError::Persistence(
                rakka_persistence::DurableError::store("memory", "write failed after the commit"),
            ),
        )));
        let finding = finding_for_error(error);
        assert!(
            matches!(finding, Err(AgentDispatchError::Invocation { .. })),
            "a post-commit store failure is ambiguous, got {finding:?}"
        );
    }
    /// Issue #307: a task error that commits nothing and may pass, an agent
    /// read that fails or a full history outbox, is a retryable attempt under
    /// its own code, never a refusal. A refusal of the command itself is
    /// still settled as one.
    #[test]
    fn transient_task_errors_are_retryable_attempts() {
        let agent = rakka_agent::AgentId::new("specialist").expect("the agent id is valid");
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
            matches!(&refused, Ok(AgentA2aSendFinding::Refused { code, .. }) if code == "task-terminal"),
            "a terminal task's refusal stands, got {refused:?}"
        );
    }
}
