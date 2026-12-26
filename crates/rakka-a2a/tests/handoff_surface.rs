//! Durable handoff across the A2A collaboration surface, end to end.
//!
//! Scenario 38 of specification 18, over real entities: a source run's model
//! turn requests a transfer through the declared handoff tool, the loop
//! persists the handoff record with its send effect, the in-process executor
//! carries it — with the versioned handoff cluster, naming the *same*
//! `message.task_id` — through [`RakkaAgentA2AService`] exactly as an
//! external A2A caller would, and the same task gains a new accepted
//! generation under the target agent while the source terminalizes
//! `HandedOff`. The wire-level half proves the ingress: a replayed handoff
//! send converges on the recorded transfer, a forged source claim fails
//! closed against durable task state, and a half-formed handoff cluster is
//! refused rather than half-understood (specification 8.9 and 14.4).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use a2a::{Message, Part, PartContent, Role, SendMessageRequest};
use serde_json::{json, Value};

use rakka_a2a::agents::{
    A2AAgentHandoffSendExecutor, A2AAgentTarget, A2AStaticAgentCatalog, RakkaAgentA2AError,
    RakkaAgentA2AService, AGENT_COLLABORATION_EXTENSION_URI, AGENT_COLLABORATION_SCHEMA_VERSION,
    META_AGENT_ID, META_COLLABORATION, META_TASK_DEFINITION,
};
use rakka_a2a::auth::{
    A2AAuthorizationDecision, A2AAuthorizationRequest, A2AAuthorizer, A2AOperation,
    AllowAllAuthorizer,
};
use rakka_a2a::mapping::{A2AHeaderTenantResolver, META_DEDUPLICATION_KEY};
use rakka_a2a::projection::InMemoryA2ATaskProjectionStore;
use rakka_agent::task::AgentTaskAssignment;
use rakka_agent::testkit::{
    run_entity, CrashPoint, CrashingStateStore, DeferredExchangeRouter, DeterministicModelAdapter,
    InProcessRunEntityTransport, InProcessTaskEntityTransport, ScriptedDispatcher,
};
use rakka_agent::InMemoryAgentTeamHistoryStore;
use rakka_agent::{
    handoff_id_for, run_id_for_assignment, AgentA2aHandoffFinding, AgentA2aHandoffSendExecutor,
    AgentAssignmentGeneration, AgentAssignmentStatus, AgentAuthorityEnvelope, AgentCapabilityId,
    AgentCoordinationCapabilityKind, AgentDefinition, AgentDefinitionId, AgentDelegationTarget,
    AgentDispatchError, AgentEffectPolicies, AgentEntityClass, AgentEntityCommand,
    AgentEntityStore, AgentExchangeRouter, AgentHandoffPolicy, AgentHandoffRecord, AgentId,
    AgentModelTurn, AgentOperationId, AgentOperationKind, AgentRevisionNumber,
    AgentRevisionProvenance, AgentRunDelegationConfig, AgentRunEffect, AgentRunEffectRequest,
    AgentRunScope, AgentRunState, AgentRunStatus, AgentSchemaId, AgentSchemaRef, AgentScope,
    AgentSettings, AgentTaskContent, AgentTaskDefinition, AgentTaskDefinitionId,
    AgentTaskEntityStore, AgentTaskError, AgentTaskHandoff, AgentTaskHandoffStatus,
    AgentTaskHistoryCursor, AgentTaskHistoryEntry, AgentTaskHistoryFuture, AgentTaskHistoryPage,
    AgentTaskHistoryStore, AgentTaskId, AgentTaskLimits, AgentTaskResultCheck, AgentTaskResultRule,
    AgentTaskRuleId, AgentTaskScope, AgentTaskState, AgentToolCallId, AgentToolCallRequest,
    AgentToolId, InMemoryAgentRunEffectSink, InMemoryAgentTaskHistoryStore,
    StaticAgentDelegationCatalog, TenantId, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentEffectId, AgentTimestampMillis};
use rakka_persistence::{DurableError, InMemoryDurableStateStore};

mod support;

type TaskStore = CrashingStateStore<AgentTaskState>;
type AgentStore = support::stores::ReadFailingAgents;
type RunStore = CrashingStateStore<AgentRunState>;
type Service = RakkaAgentA2AService<
    TaskStore,
    AgentStore,
    SwitchableHistory,
    RunStore,
    TeamStore,
    InMemoryAgentTeamHistoryStore,
    ConversationStore,
    rakka_agent::InMemoryAgentConversationHistoryStore,
>;
type TeamStore = InMemoryDurableStateStore<rakka_agent::AgentTeamState>;
type ConversationStore = InMemoryDurableStateStore<rakka_agent::AgentConversationState>;

/// A task history sink that can be taken down or made to refuse every
/// append as a sequence that already holds a different entry (issue #277's
/// review). While it is down every append fails with a store error, the way
/// a history-sink outage does (issue #299). Reads pass through.
#[derive(Clone, Default)]
struct SwitchableHistory {
    inner: InMemoryAgentTaskHistoryStore,
    down: Arc<AtomicBool>,
    conflicting: Arc<AtomicBool>,
}

impl AgentTaskHistoryStore for SwitchableHistory {
    fn backend_name(&self) -> &'static str {
        "switchable-history"
    }

    fn append<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        entry: &'a AgentTaskHistoryEntry,
    ) -> AgentTaskHistoryFuture<'a, ()> {
        if self.conflicting.load(Ordering::SeqCst) {
            let sequence = entry.sequence;
            return Box::pin(async move { Err(AgentTaskError::HistoryConflict { sequence }) });
        }
        if self.down.load(Ordering::SeqCst) {
            return Box::pin(async {
                Err(AgentTaskError::Persistence(DurableError::store(
                    "switchable-history",
                    "the history sink is down",
                )))
            });
        }
        self.inner.append(scope, entry)
    }

    fn read<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        cursor: AgentTaskHistoryCursor,
    ) -> AgentTaskHistoryFuture<'a, AgentTaskHistoryPage> {
        self.inner.read(scope, cursor)
    }
}

const TENANT: &str = "acme";
const SOURCE: &str = "support-agent";
const TARGET: &str = "billing-agent";
const TASK_DEFINITION: &str = "resolve-ticket";
const HANDOFF_SKILL: &str = "billing";
const HANDOFF_TOOL: &str = "transfer";
const TASK: &str = "ticket-1";

fn tenant() -> TenantId {
    TenantId::new(TENANT)
}

fn source() -> AgentId {
    AgentId::new(SOURCE).expect("agent id should be valid")
}

fn target() -> AgentId {
    AgentId::new(TARGET).expect("agent id should be valid")
}

fn schema(id: &str) -> AgentSchemaRef {
    AgentSchemaRef::new(
        AgentSchemaId::new(id).expect("schema id should be valid"),
        AgentRevisionNumber::INITIAL,
    )
}

fn definition() -> AgentTaskDefinition {
    let mut per_run = rakka_agent::AgentBudgetAllocation::unbounded();
    per_run.set(rakka_agent::AgentBudgetDimension::LoopIterations, Some(3));
    AgentTaskDefinition::new(
        AgentTaskDefinitionId::new(TASK_DEFINITION).expect("definition id should be valid"),
        "One typed support ticket.",
        schema("input"),
        schema("result"),
    )
    .expect("task definition should be valid")
    .with_limits(AgentTaskLimits::new().with_max_result_rejections(2))
    .with_result_rule(AgentTaskResultRule::new(
        AgentTaskRuleId::new("present").expect("rule id should be valid"),
        AgentTaskResultCheck::NonEmptyString {
            pointer: "/answer".to_string(),
        },
    ))
    .with_budgets(rakka_agent::AgentBudgetCeilings {
        max_loop_iterations: Some(12),
        ..rakka_agent::AgentBudgetCeilings::unbounded()
    })
    .with_run_allocation(per_run)
}

fn handoff_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Transferring the ticket to billing.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id should be valid"),
                AgentToolId::new(HANDOFF_TOOL).expect("tool id should be valid"),
                json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
            )
            .expect("the tool call is bounded"),
        )
}

fn proposing_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "resolved" }))
                .expect("the proposal is inline-bounded"),
        )
}

struct TestClock(Arc<AtomicU64>);

impl rakka_a2a::agents::A2AAgentClock for TestClock {
    fn now(&self) -> AgentTimestampMillis {
        AgentTimestampMillis::new(self.0.fetch_add(1, Ordering::SeqCst))
    }
}

struct Fixture {
    tasks: TaskStore,
    agents: AgentStore,
    runs: RunStore,
    history: SwitchableHistory,
    effects: InMemoryAgentRunEffectSink,
    router: AgentExchangeRouter,
    dispatcher: ScriptedDispatcher,
    handoff: AgentRunDelegationConfig,
    clock: Arc<AtomicU64>,
    service: Arc<Service>,
}

impl Fixture {
    fn new(adapter: DeterministicModelAdapter) -> Self {
        Self::with_authorizer(adapter, Arc::new(AllowAllAuthorizer))
    }

    fn with_authorizer(
        adapter: DeterministicModelAdapter,
        authorizer: Arc<dyn A2AAuthorizer>,
    ) -> Self {
        Self::build(adapter, authorizer, None, None)
    }

    /// A fixture whose service evaluates `ingress` at the `A2aIngress`
    /// boundary and whose handoff executor evaluates `egress` at `A2aEgress`.
    fn with_chains(
        adapter: DeterministicModelAdapter,
        ingress: Option<rakka_agent::AgentGuardrailChain>,
        egress: Option<rakka_agent::AgentGuardrailChain>,
    ) -> Self {
        Self::build(adapter, Arc::new(AllowAllAuthorizer), ingress, egress)
    }

    fn build(
        adapter: DeterministicModelAdapter,
        authorizer: Arc<dyn A2AAuthorizer>,
        ingress: Option<rakka_agent::AgentGuardrailChain>,
        egress: Option<rakka_agent::AgentGuardrailChain>,
    ) -> Self {
        let tasks = TaskStore::new();
        let agents = AgentStore::new();
        let runs = RunStore::new();
        let history = SwitchableHistory::default();
        let effects = InMemoryAgentRunEffectSink::new();
        let clock = Arc::new(AtomicU64::new(1));

        let deferred = DeferredExchangeRouter::new();
        let task_transport = InProcessTaskEntityTransport::new(
            tasks.clone(),
            agents.clone(),
            history.clone(),
            deferred.as_router(),
            clock.clone(),
        );
        let run_transport = InProcessRunEntityTransport::new(
            runs.clone(),
            effects.clone(),
            deferred.as_router(),
            clock.clone(),
        );
        let router = AgentExchangeRouter::new()
            .with_route(AgentEntityClass::Task, Arc::new(task_transport))
            .with_route(AgentEntityClass::Run, Arc::new(run_transport.clone()));
        deferred.install(router.clone());

        let catalog = A2AStaticAgentCatalog::new()
            .with_target(A2AAgentTarget::new(source(), definition()))
            .with_target(A2AAgentTarget::new(target(), definition()));
        let mut service = Service::new(
            tasks.clone(),
            agents.clone(),
            history.clone(),
            runs.clone(),
            TeamStore::default(),
            InMemoryAgentTeamHistoryStore::new(),
            ConversationStore::default(),
            rakka_agent::InMemoryAgentConversationHistoryStore::new(),
            router.clone(),
            Arc::new(catalog),
            Arc::new(InMemoryA2ATaskProjectionStore::local()),
            Arc::new(A2AHeaderTenantResolver),
            authorizer,
        )
        .with_clock(Arc::new(TestClock(clock.clone())))
        .with_default_tenant(TENANT);
        if let Some(chain) = ingress {
            service = service.with_ingress_guardrails(Arc::new(chain));
        }
        let service = Arc::new(service);

        // The outbound half: the model requests a transfer skill; the
        // application-owned catalog resolves the target — which must serve
        // the same task definition — and the executor carries the send back
        // through the same service core an external caller uses.
        let handoff = AgentRunDelegationConfig::new(
            AgentToolId::new("delegate").expect("tool id should be valid"),
            Arc::new(
                StaticAgentDelegationCatalog::new().with_target(
                    AgentCapabilityId::new(HANDOFF_SKILL).expect("capability id should be valid"),
                    AgentDelegationTarget::new(
                        target(),
                        AgentTaskDefinitionId::new(TASK_DEFINITION)
                            .expect("definition id should be valid"),
                    ),
                ),
            ),
            std::collections::BTreeSet::from([
                AgentCoordinationCapabilityKind::Delegation,
                AgentCoordinationCapabilityKind::Handoff,
            ]),
        )
        .expect("the delegation configuration declares the capability")
        .with_handoff(AgentHandoffPolicy::new(
            AgentToolId::new(HANDOFF_TOOL).expect("tool id should be valid"),
            AgentRevisionNumber::INITIAL,
        ))
        .expect("the handoff configuration declares the capability");
        run_transport.install_delegation(handoff.clone());

        let mut executor = A2AAgentHandoffSendExecutor::new(service.clone());
        if let Some(chain) = egress {
            executor = executor.with_egress_guardrails(Arc::new(chain));
        }
        let dispatcher =
            ScriptedDispatcher::with_adapter(adapter).with_a2a_handoff_executor(Arc::new(executor));

        Self {
            tasks,
            agents,
            runs,
            history,
            effects,
            router,
            dispatcher,
            handoff,
            clock,
            service,
        }
    }

    fn now(&self) -> AgentTimestampMillis {
        AgentTimestampMillis::new(self.clock.fetch_add(1, Ordering::SeqCst))
    }

    /// Makes every read of `agent`'s durable state fail, or pass again
    /// (issue #307).
    fn agent_reads_fail(&self, agent: &AgentId, on: bool) {
        self.agents.fail_reads_of(&tenant(), agent, on);
    }

    async fn instantiate(&self, agent: &AgentId) {
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope
            .task_definitions
            .insert(AgentTaskDefinitionId::new(TASK_DEFINITION).expect("definition id"));
        let definition = AgentDefinition::new(
            AgentDefinitionId::new("support-v1").expect("definition id should be valid"),
            "One collaborating agent.",
            envelope,
        )
        .expect("the agent definition should be valid");
        let scope = AgentScope::new(tenant(), agent.clone()).expect("agent scope");
        let mut store = AgentEntityStore::new(scope.clone(), self.agents.clone());
        store.recover().await.expect("the agent should recover");
        store
            .apply(AgentEntityCommand::Instantiate {
                operation_id: AgentOperationId::for_agent(
                    AgentOperationKind::DefinitionUpdate,
                    &scope,
                    "1",
                )
                .expect("operation id should be derivable"),
                definition: Box::new(definition),
                settings: Box::new(AgentSettings::default()),
                provenance: Box::new(AgentRevisionProvenance {
                    principal: rakka_agent_workflow::PrincipalRef {
                        principal_type: "user".to_string(),
                        principal_id: "operator-7".to_string(),
                        display_name: None,
                    },
                    accepted_at: AgentTimestampMillis::new(1),
                    causation_id: rakka_agent_workflow::AgentCausationId::new("cause-1"),
                    audit_ref: rakka_agent_workflow::AgentAuditEventId::new("audit-1"),
                }),
            })
            .await
            .expect("the agent should instantiate");
    }

    fn task_scope(&self) -> AgentTaskScope {
        AgentTaskScope::new(
            tenant(),
            AgentTaskId::new(TASK).expect("task id should be valid"),
        )
        .expect("task scope should be valid")
    }

    fn run_scope(&self, agent: &AgentId, generation: u64) -> AgentRunScope {
        let run = run_id_for_assignment(
            self.task_scope().task(),
            AgentAssignmentGeneration::new(generation),
        )
        .expect("the run id should be derivable");
        AgentRunScope::new(tenant(), agent.clone(), run).expect("run scope should be valid")
    }

    /// Creates the task, assigned to the source agent.
    async fn create_task(&self) {
        let scope = self.task_scope();
        let mut task = AgentTaskEntityStore::new(
            scope.clone(),
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        );
        let now = self.now();
        task.recover(now).await.expect("the task should recover");
        task.apply(
            rakka_agent::AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, TASK, "1"],
                )
                .expect("operation id should be derivable"),
                creation: Box::new(rakka_agent::AgentTaskCreation {
                    definition: definition(),
                    input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                        .expect("the input is inline-bounded"),
                    assignee: Some(source()),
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
                }),
            },
            &self.router,
            self.now(),
        )
        .await
        .expect("the task should create");
    }

    /// Drives the task and one agent's run for the given generation, fault
    /// tolerantly: the service's own courier may write to the same run
    /// between a driven entity's read and its write, and the loser of that
    /// race recovers from durable state on the next round — exactly as a
    /// sharded owner would.
    async fn pump(&self, agent: &AgentId, generation: u64) {
        for _round in 0..64 {
            let now = self.now();
            let mut task = AgentTaskEntityStore::new(
                self.task_scope(),
                self.tasks.clone(),
                self.agents.clone(),
                self.history.clone(),
            );
            if task.recover(now).await.is_ok() {
                let _ = task.settle_side_effects(&self.router, now).await;
            }

            let now = self.now();
            let mut run = run_entity(
                &self.run_scope(agent, generation),
                &self.runs,
                &self.effects,
            )
            .with_delegation(self.handoff.clone());
            if run.recover(now).await.is_err() {
                continue;
            }
            let progress = run.settle_side_effects(&self.router, now).await;
            let answered = self
                .dispatcher
                .drive(&mut run, &self.router, self.now())
                .await;

            let terminal = run
                .state()
                .ok()
                .and_then(rakka_agent::AgentRunState::status)
                .is_some_and(AgentRunStatus::is_terminal);
            let quiet = matches!(
                (&progress, &answered),
                (Ok(progress), Ok(0))
                    if progress.transitions == 0
                        && progress.effects_dispatched == 0
                        && progress.settled == 0
            );
            if terminal || quiet {
                return;
            }
        }
        panic!("the handoff surface did not converge");
    }
}

fn params() -> a2a_server::ServiceParams {
    a2a_server::ServiceParams::new()
}

/// A handoff send crafted at the wire level, the way a remote Rakka peer's
/// executor would emit it.
fn handoff_message(handoff: &str, source_generation: u64) -> Message {
    let mut message = Message::new(
        Role::User,
        vec![Part {
            content: PartContent::Data(json!({ "handoff": handoff })),
            filename: None,
            media_type: Some("application/json".to_string()),
            metadata: None,
        }],
    );
    message.message_id = handoff.to_string();
    message.task_id = Some(TASK.to_string());
    message.extensions = Some(vec![AGENT_COLLABORATION_EXTENSION_URI.to_string()]);
    message.metadata = Some(
        [
            (
                META_DEDUPLICATION_KEY.to_string(),
                Value::String(handoff.to_string()),
            ),
            (META_AGENT_ID.to_string(), Value::String(TARGET.to_string())),
            (
                META_TASK_DEFINITION.to_string(),
                Value::String(TASK_DEFINITION.to_string()),
            ),
            (
                META_COLLABORATION.to_string(),
                json!({
                    "schema": AGENT_COLLABORATION_SCHEMA_VERSION,
                    "handoff": handoff,
                    "source-agent": SOURCE,
                    "source-run": format!("{TASK}-gen-{source_generation}"),
                    "source-generation": source_generation,
                    "target-agent": TARGET,
                    "target-task-definition": TASK_DEFINITION,
                    "reason": "needs billing authority",
                    "policy-revision": 1,
                }),
            ),
        ]
        .into_iter()
        .collect(),
    );
    message
}

fn send_request(message: Message) -> SendMessageRequest {
    SendMessageRequest {
        message,
        configuration: None,
        metadata: None,
        tenant: Some(TENANT.to_string()),
    }
}

/// Scenario 38 end to end: the transfer preserves the `AgentTaskId`, the
/// fenced source terminalizes `HandedOff` only after the target's durable
/// acceptance, exactly one target run exists — and the target completes the
/// very same task.
#[tokio::test]
async fn a_handoff_transfers_the_same_task_across_the_a2a_surface() {
    let fixture = Fixture::new(
        DeterministicModelAdapter::new()
            .with_turn(handoff_turn())
            .with_turn(proposing_turn()),
    );
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;

    // Bootstrap the public projection before the transfer — the shape of
    // every A2A-created task, whose projection exists from creation. The
    // executor's post-send identity check must find the fresh handoff echo
    // on this *existing* projection: only the metadata half of the
    // projection sync keeps it truthful after bootstrap.
    fixture
        .service
        .get_task(&params(), Some(TENANT), TASK, None, None)
        .await
        .expect("the projection bootstraps");

    // The source's world: the model turn commits the transfer, the executor
    // carries it through the service, and the courier resolves the source.
    fixture.pump(&source(), 1).await;
    fixture.pump(&source(), 1).await;

    let mut run = run_entity(
        &fixture.run_scope(&source(), 1),
        &fixture.runs,
        &fixture.effects,
    );
    run.recover(fixture.now())
        .await
        .expect("the source recovers");
    let state = run.state().expect("state");
    assert_eq!(state.status(), Some(AgentRunStatus::HandedOff));
    drop(run);

    // The same task, one generation later, accepted under the target.
    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    let snapshot = task
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    assert_eq!(snapshot.scope.task().as_str(), TASK);
    let assignment = snapshot.assignment.as_ref().expect("the target owns it");
    assert_eq!(assignment.agent, target());
    assert_eq!(assignment.generation, AgentAssignmentGeneration::new(2));
    assert_eq!(assignment.status, AgentAssignmentStatus::Accepted);
    let provenance = snapshot.handoff.as_deref().expect("the provenance rides");
    assert_eq!(provenance.status, AgentTaskHandoffStatus::Accepted);
    drop(task);

    // The public task is never terminal mid-handoff, and its projection
    // echoes the transfer for the sender's identity check.
    let public = fixture
        .service
        .get_task(&params(), Some(TENANT), TASK, None, None)
        .await
        .expect("the public task reads");
    assert_eq!(public.id, TASK);
    let echoed = public
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get(META_COLLABORATION))
        .and_then(|echo| echo.get("handoff"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    assert_eq!(echoed, Some(provenance.handoff.as_str().to_string()));

    // The target completes the very same task.
    fixture.pump(&target(), 2).await;
    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    let snapshot = task
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    assert_eq!(snapshot.status, rakka_agent::AgentTaskStatus::Completed);
    assert!(snapshot.accepted_result.is_some());
}

/// The wire half: a replayed handoff send converges on the recorded
/// transfer, a forged source claim fails closed against durable state, and a
/// half-formed cluster is refused rather than half-understood.
#[tokio::test]
async fn wire_level_handoff_sends_converge_and_fail_closed() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    // Drive the source's acceptance — the handoff door requires the claimed
    // source to be the current *accepted* assignment — without dispatching
    // any of the run's own work: the task's settle passes deliver the
    // assignment and settle the run's durable acceptance.
    for _ in 0..4 {
        let now = fixture.now();
        let mut task = AgentTaskEntityStore::new(
            fixture.task_scope(),
            fixture.tasks.clone(),
            fixture.agents.clone(),
            fixture.history.clone(),
        );
        task.recover(now).await.expect("the task recovers");
        let _ = task
            .settle_side_effects(&fixture.router, fixture.now())
            .await;
    }

    let handoff = handoff_id_for(&fixture.run_scope(&source(), 1), 7, 0)
        .expect("the handoff id derives")
        .into_string();

    // A forged source claim — a generation the task never accepted — fails
    // closed against durable task state, whatever the metadata says.
    let forged = fixture
        .service
        .send_message(&params(), &send_request(handoff_message(&handoff, 7)))
        .await;
    assert!(
        matches!(
            &forged,
            Err(RakkaAgentA2AError::Task(error))
                if error.code() == "handoff-source-not-current"
        ),
        "a forged source fails closed, got {forged:?}"
    );

    // A cluster that does not deduplicate under its own handoff id is
    // refused before anything durable: the id doubles verbatim as the
    // deduplication key, and any other binding could alias one transfer
    // onto another's recorded operation.
    let mut mismatched = handoff_message(&handoff, 1);
    if let Some(metadata) = mismatched.metadata.as_mut() {
        metadata.insert(
            META_DEDUPLICATION_KEY.to_string(),
            Value::String("other-key".to_string()),
        );
    }
    let refused = fixture
        .service
        .send_message(&params(), &send_request(mismatched))
        .await;
    assert!(
        matches!(
            &refused,
            Err(RakkaAgentA2AError::Refused { code, .. }) if code == "handoff-identity-mismatch"
        ),
        "a foreign deduplication key fails closed, got {refused:?}"
    );

    // A cluster naming a target this surface does not serve is refused by
    // the same catalog gate the creation path passes — before the
    // state-mutating command could spend one of the task's bounded handoffs.
    let mut foreign = handoff_message("handoff-foreign", 1);
    if let Some(metadata) = foreign.metadata.as_mut() {
        if let Some(Value::Object(cluster)) = metadata.get_mut(META_COLLABORATION) {
            cluster.insert(
                "target-agent".to_string(),
                Value::String("internal-ops".to_string()),
            );
        }
    }
    let refused = fixture
        .service
        .send_message(&params(), &send_request(foreign))
        .await;
    assert!(
        matches!(&refused, Err(RakkaAgentA2AError::UnknownAgent { .. })),
        "an unserved target fails closed, got {refused:?}"
    );

    // A cluster whose context projection exceeds the sender-side structural
    // bounds is re-validated at the transition and refused: the wire's claim
    // never bloats the task's bounded materialized state.
    let mut oversized = handoff_message("handoff-oversized", 1);
    if let Some(metadata) = oversized.metadata.as_mut() {
        if let Some(Value::Object(cluster)) = metadata.get_mut(META_COLLABORATION) {
            cluster.insert(
                "context".to_string(),
                json!((0..100).map(|i| format!("ref-{i}")).collect::<Vec<_>>()),
            );
        }
    }
    let refused = fixture
        .service
        .send_message(&params(), &send_request(oversized))
        .await;
    assert!(
        matches!(
            &refused,
            Err(RakkaAgentA2AError::Task(error)) if error.code() == "handoff-context-invalid"
        ),
        "an oversized context projection fails closed, got {refused:?}"
    );

    // The genuine transfer records once; a replay converges on it.
    let first = fixture
        .service
        .send_message(&params(), &send_request(handoff_message(&handoff, 1)))
        .await
        .expect("the transfer records");
    assert_eq!(first.id, TASK);
    let replay = fixture
        .service
        .send_message(&params(), &send_request(handoff_message(&handoff, 1)))
        .await
        .expect("the replay converges");
    assert_eq!(replay.id, TASK);
    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    let snapshot = task
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    assert_eq!(snapshot.handoffs, 1, "one transfer, however often replayed");
    assert_eq!(
        snapshot.assignment_generation,
        AgentAssignmentGeneration::new(2)
    );

    // A cluster with a field this build does not serve fails closed — the
    // deny-unknown-fields posture that keeps half-understood collaboration
    // metadata from silently severing a transfer.
    let mut widened = handoff_message("handoff-widened", 1);
    if let Some(metadata) = widened.metadata.as_mut() {
        if let Some(Value::Object(cluster)) = metadata.get_mut(META_COLLABORATION) {
            cluster.insert("escrow-grant".to_string(), json!({ "tokens": 1_000_000 }));
        }
    }
    let refused = fixture
        .service
        .send_message(&params(), &send_request(widened))
        .await;
    assert!(
        matches!(&refused, Err(RakkaAgentA2AError::Unsupported { .. })),
        "an unserved cluster field fails closed, got {refused:?}"
    );

    // A handoff cluster without the task it transfers is refused: a handoff
    // continues a task, never creates one.
    let mut unaddressed = handoff_message("handoff-unaddressed", 1);
    unaddressed.task_id = None;
    let refused = fixture
        .service
        .send_message(&params(), &send_request(unaddressed))
        .await;
    assert!(
        matches!(&refused, Err(RakkaAgentA2AError::Unsupported { .. })),
        "a task-less handoff fails closed, got {refused:?}"
    );
}

/// The transfer is its own operation class at the authorization boundary: a
/// deployment authorizer that permits ordinary sends can still deny
/// `RecordHandoff`, and the check carries the cluster's claimed source and
/// target so the authorizer can bind the caller to the source run it claims
/// to speak for.
#[tokio::test]
async fn a_handoff_authorizes_as_its_own_operation_class() {
    struct DenyTransfers;

    #[async_trait::async_trait]
    impl A2AAuthorizer for DenyTransfers {
        async fn authorize(
            &self,
            request: &A2AAuthorizationRequest<'_>,
        ) -> A2AAuthorizationDecision {
            match request.operation {
                A2AOperation::RecordHandoff => {
                    let claim = request.handoff.expect("the transfer claim rides the check");
                    assert_eq!(claim.source_agent, SOURCE);
                    assert_eq!(claim.target_agent, TARGET);
                    assert_eq!(claim.source_generation, 1);
                    A2AAuthorizationDecision::Deny
                }
                _ => A2AAuthorizationDecision::Allow,
            }
        }
    }

    let fixture =
        Fixture::with_authorizer(DeterministicModelAdapter::new(), Arc::new(DenyTransfers));
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    for _ in 0..4 {
        let now = fixture.now();
        let mut task = AgentTaskEntityStore::new(
            fixture.task_scope(),
            fixture.tasks.clone(),
            fixture.agents.clone(),
            fixture.history.clone(),
        );
        task.recover(now).await.expect("the task recovers");
        let _ = task
            .settle_side_effects(&fixture.router, fixture.now())
            .await;
    }

    let handoff = handoff_id_for(&fixture.run_scope(&source(), 1), 7, 0)
        .expect("the handoff id derives")
        .into_string();
    let denied = fixture
        .service
        .send_message(&params(), &send_request(handoff_message(&handoff, 1)))
        .await;
    assert!(
        matches!(&denied, Err(RakkaAgentA2AError::Unauthorized)),
        "a denied transfer fails closed, got {denied:?}"
    );

    // Nothing durable happened: the task still carries no transfer and its
    // handoff budget is unspent.
    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    let snapshot = task
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    assert!(snapshot.handoff.is_none());
    assert_eq!(snapshot.handoffs, 0);
}

/// An ambiguous send failure with no recorded transfer is not a definitive
/// refusal: the write that failed may still land after the probe reads, so
/// the attempt stays retryable and the deduplicated re-send converges on the
/// recorded transfer — instead of resuming the source beside it.
#[tokio::test]
async fn an_ambiguous_send_stays_retryable_until_the_transfer_records() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    // Drive the source's acceptance, exactly as the wire test does.
    for _ in 0..4 {
        let now = fixture.now();
        let mut task = AgentTaskEntityStore::new(
            fixture.task_scope(),
            fixture.tasks.clone(),
            fixture.agents.clone(),
            fixture.history.clone(),
        );
        task.recover(now).await.expect("the task recovers");
        let _ = task
            .settle_side_effects(&fixture.router, fixture.now())
            .await;
    }

    let scope = fixture.run_scope(&source(), 1);
    let handoff = handoff_id_for(&scope, 7, 0).expect("the handoff id derives");
    let record = AgentHandoffRecord {
        handoff: handoff.clone(),
        goal: None,
        task: AgentTaskId::new(TASK).expect("the task id is valid"),
        source_run: scope.clone(),
        source_generation: AgentAssignmentGeneration::new(1),
        requested_skill: AgentCapabilityId::new(HANDOFF_SKILL).expect("the skill id is valid"),
        resolved: AgentDelegationTarget::new(
            target(),
            AgentTaskDefinitionId::new(TASK_DEFINITION).expect("the definition id is valid"),
        ),
        reason: "needs billing authority".to_string(),
        policy_revision: AgentRevisionNumber::INITIAL,
        definition_revision: AgentRevisionNumber::INITIAL,
        settings_revision: AgentRevisionNumber::INITIAL,
        context: Vec::new(),
        a2a_message_id: handoff.as_str().to_string(),
        deduplication_key: handoff.as_str().to_string(),
        turn: 7,
        slot: 0,
        effect: AgentEffectId::new("effect-1"),
        call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
        telemetry: Default::default(),
        created_at: AgentTimestampMillis::new(1),
    };
    // The intent is a throwaway for direct executor re-invocation: the
    // executor reads only the record, exactly as its contract states. The
    // request variant is loop-constructible only in production; the test
    // re-encodes the record through serde, the path a durable replay takes.
    let request: AgentRunEffectRequest =
        serde_json::from_value(json!({ "a2a-handoff": { "handoff": record } }))
            .expect("the request round-trips");
    let spec = AgentEffectPolicies::default().spec_for(&request).clone();
    let intent = AgentRunEffect::new(
        &scope,
        7,
        0,
        request,
        &spec,
        AgentRevisionNumber::INITIAL,
        AgentTimestampMillis::new(1),
    )
    .expect("the intent builds");
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    // Lose the RecordHandoff write before it commits: the send fails
    // ambiguously and the probe finds no recorded transfer — which cannot
    // prove the failed write will never land, so the attempt must stay
    // retryable rather than refusing definitively.
    fixture.tasks.reset_writes();
    fixture.tasks.crash_at(1, CrashPoint::BeforeWrite);
    let finding = executor.execute(&scope, &intent, &record, None).await;
    fixture.tasks.assert_crash_fired(1, CrashPoint::BeforeWrite);
    fixture.tasks.survive();
    assert!(
        matches!(
            &finding,
            Err(AgentDispatchError::Invocation { code, .. }) if *code == "handoff-unrecorded"
        ),
        "an unproven absence stays retryable, got {finding:?}"
    );
    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    let snapshot = task
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    assert!(snapshot.handoff.is_none(), "nothing was recorded");
    drop(task);

    // The retry re-drives the same deduplicated send and records the
    // transfer: the executor converges instead of stranding the source.
    let finding = executor
        .execute(&scope, &intent, &record, None)
        .await
        .expect("the re-driven send records the transfer");
    assert!(
        matches!(finding, AgentA2aHandoffFinding::Recorded { .. }),
        "the re-driven send converges, got {finding:?}"
    );
}

/// A deduplicated replay whose answer echoes a *later* transfer is not a
/// conflict: an `Ok` answer proves this handoff's command durably committed,
/// and the latest-only provenance cell admits a successor only past a
/// settled predecessor — so "no transfer was recorded" is provably false.
/// The executor answers `Recorded` from the task's durable state instead of
/// failing the source's cell, and the handoff-result exchange still carries
/// the hop's actual resolution to the source.
#[tokio::test]
async fn a_superseded_replay_still_answers_recorded() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    // Drive the source's acceptance, exactly as the wire test does.
    for _ in 0..4 {
        let now = fixture.now();
        let mut task = AgentTaskEntityStore::new(
            fixture.task_scope(),
            fixture.tasks.clone(),
            fixture.agents.clone(),
            fixture.history.clone(),
        );
        task.recover(now).await.expect("the task recovers");
        let _ = task
            .settle_side_effects(&fixture.router, fixture.now())
            .await;
    }

    // The first transfer, through the executor exactly as the source run's
    // effect would carry it.
    let scope = fixture.run_scope(&source(), 1);
    let handoff = handoff_id_for(&scope, 7, 0).expect("the handoff id derives");
    let record = AgentHandoffRecord {
        handoff: handoff.clone(),
        goal: None,
        task: AgentTaskId::new(TASK).expect("the task id is valid"),
        source_run: scope.clone(),
        source_generation: AgentAssignmentGeneration::new(1),
        requested_skill: AgentCapabilityId::new(HANDOFF_SKILL).expect("the skill id is valid"),
        resolved: AgentDelegationTarget::new(
            target(),
            AgentTaskDefinitionId::new(TASK_DEFINITION).expect("the definition id is valid"),
        ),
        reason: "needs billing authority".to_string(),
        policy_revision: AgentRevisionNumber::INITIAL,
        definition_revision: AgentRevisionNumber::INITIAL,
        settings_revision: AgentRevisionNumber::INITIAL,
        context: Vec::new(),
        a2a_message_id: handoff.as_str().to_string(),
        deduplication_key: handoff.as_str().to_string(),
        turn: 7,
        slot: 0,
        effect: AgentEffectId::new("effect-1"),
        call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
        telemetry: Default::default(),
        created_at: AgentTimestampMillis::new(1),
    };
    let request: AgentRunEffectRequest =
        serde_json::from_value(json!({ "a2a-handoff": { "handoff": record } }))
            .expect("the request round-trips");
    let spec = AgentEffectPolicies::default().spec_for(&request).clone();
    let intent = AgentRunEffect::new(
        &scope,
        7,
        0,
        request,
        &spec,
        AgentRevisionNumber::INITIAL,
        AgentTimestampMillis::new(1),
    )
    .expect("the intent builds");
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());
    let first = executor
        .execute(&scope, &intent, &record, None)
        .await
        .expect("the transfer records");
    assert!(
        matches!(first, AgentA2aHandoffFinding::Recorded { .. }),
        "the first send records, got {first:?}"
    );

    // The target's generation-2 assignment accepts through the settle
    // passes, settling the first hop — the precondition for a successor.
    for _ in 0..6 {
        let now = fixture.now();
        let mut task = AgentTaskEntityStore::new(
            fixture.task_scope(),
            fixture.tasks.clone(),
            fixture.agents.clone(),
            fixture.history.clone(),
        );
        task.recover(now).await.expect("the task recovers");
        let _ = task
            .settle_side_effects(&fixture.router, fixture.now())
            .await;
    }
    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    let snapshot = task
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    let held = snapshot.handoff.as_deref().expect("the first hop rides");
    assert_eq!(held.handoff, handoff);
    assert_eq!(held.status, AgentTaskHandoffStatus::Accepted);
    drop(task);

    // The new owner hands the same task back: the second transfer replaces
    // the latest-only cell while the first hop's result may still be owed.
    let second = handoff_id_for(&fixture.run_scope(&target(), 2), 3, 0)
        .expect("the handoff id derives")
        .into_string();
    let mut back = Message::new(
        Role::User,
        vec![Part {
            content: PartContent::Data(json!({ "handoff": second })),
            filename: None,
            media_type: Some("application/json".to_string()),
            metadata: None,
        }],
    );
    back.message_id = second.clone();
    back.task_id = Some(TASK.to_string());
    back.extensions = Some(vec![AGENT_COLLABORATION_EXTENSION_URI.to_string()]);
    back.metadata = Some(
        [
            (
                META_DEDUPLICATION_KEY.to_string(),
                Value::String(second.clone()),
            ),
            (META_AGENT_ID.to_string(), Value::String(SOURCE.to_string())),
            (
                META_TASK_DEFINITION.to_string(),
                Value::String(TASK_DEFINITION.to_string()),
            ),
            (
                META_COLLABORATION.to_string(),
                json!({
                    "schema": AGENT_COLLABORATION_SCHEMA_VERSION,
                    "handoff": second,
                    "source-agent": TARGET,
                    "source-run": format!("{TASK}-gen-2"),
                    "source-generation": 2,
                    "target-agent": SOURCE,
                    "target-task-definition": TASK_DEFINITION,
                    "reason": "sending the ticket back to support",
                    "policy-revision": 1,
                }),
            ),
        ]
        .into_iter()
        .collect(),
    );
    fixture
        .service
        .send_message(&params(), &send_request(back))
        .await
        .expect("the second transfer records");

    // The first hop's deduplicated replay answers with the current view,
    // which echoes the successor — yet the first hop was durably recorded
    // and settled. The executor must answer `Recorded` from the durable
    // cell, never a conflict that resumes the source with a false
    // "no transfer was recorded".
    let replay = executor
        .execute(&scope, &intent, &record, None)
        .await
        .expect("the replay answers");
    assert!(
        matches!(
            &replay,
            AgentA2aHandoffFinding::Recorded {
                target_generation: None,
                ..
            }
        ),
        "a superseded hop still answers recorded, got {replay:?}"
    );
}

/// Drives the source's turn, which commits the transfer and sends it through
/// the service, and answers the task's recorded handoff reason, when the
/// transfer recorded one.
async fn handed_off_reason(fixture: &Fixture) -> Option<String> {
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    fixture
        .service
        .get_task(&params(), Some(TENANT), TASK, None, None)
        .await
        .expect("the projection bootstraps");
    fixture.pump(&source(), 1).await;
    fixture.pump(&source(), 1).await;

    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    task.snapshot()
        .expect("the snapshot reads")
        .expect("the task exists")
        .handoff
        .as_deref()
        .map(|provenance| provenance.reason.clone())
}

fn both_turns() -> DeterministicModelAdapter {
    DeterministicModelAdapter::new()
        .with_turn(handoff_turn())
        .with_turn(proposing_turn())
}

fn chain(
    boundary: rakka_agent::AgentGuardrailBoundary,
    rule: Arc<dyn rakka_agent::AgentGuardrail>,
) -> rakka_agent::AgentGuardrailChain {
    support::chain_at(boundary, vec![rule])
}

/// The egress text arm: what the executor's stage rewrote is what the task
/// records.
#[tokio::test]
async fn an_egress_transform_of_the_handoff_reason_is_what_the_task_records() {
    let fixture = Fixture::with_chains(
        both_turns(),
        None,
        Some(chain(
            rakka_agent::AgentGuardrailBoundary::A2aEgress,
            Arc::new(support::RedactClusterText),
        )),
    );
    assert_eq!(
        handed_off_reason(&fixture).await.as_deref(),
        Some(support::REDACTED)
    );
}

/// The ingress text arm: what the service's stage rewrote is what the task
/// records, and the stage was shown the transfer's target.
#[tokio::test]
async fn an_ingress_transform_of_the_handoff_reason_is_what_the_task_records() {
    let recording = Arc::new(support::Recording::default());
    let fixture = Fixture::with_chains(
        both_turns(),
        Some(support::chain_at(
            rakka_agent::AgentGuardrailBoundary::A2aIngress,
            vec![recording.clone(), Arc::new(support::RedactClusterText)],
        )),
        None,
    );
    assert_eq!(
        handed_off_reason(&fixture).await.as_deref(),
        Some(support::REDACTED)
    );
    assert!(
        recording.subjects().contains(&"task-for-agent"),
        "the handoff leaf names the task and the agent it transfers to: {:?}",
        recording.subjects()
    );
    assert_eq!(
        recording
            .last_view()
            .pointer("/collaboration/reason")
            .and_then(Value::as_str),
        Some("needs billing authority"),
        "the first stage saw the reason the model gave"
    );
}

/// A handoff's reason is required at both boundaries: a stage that clears it
/// refuses the transfer, and no transfer is recorded under the original.
#[tokio::test]
async fn a_cleared_handoff_reason_refuses_the_transfer_at_either_boundary() {
    for boundary in [
        rakka_agent::AgentGuardrailBoundary::A2aEgress,
        rakka_agent::AgentGuardrailBoundary::A2aIngress,
    ] {
        let cleared = Some(chain(boundary, Arc::new(support::ClearClusterText)));
        let fixture = if boundary == rakka_agent::AgentGuardrailBoundary::A2aEgress {
            Fixture::with_chains(both_turns(), None, cleared)
        } else {
            Fixture::with_chains(both_turns(), cleared, None)
        };
        assert_eq!(
            handed_off_reason(&fixture).await,
            None,
            "no transfer was recorded at {boundary:?}"
        );

        let mut run = run_entity(
            &fixture.run_scope(&source(), 1),
            &fixture.runs,
            &fixture.effects,
        );
        run.recover(fixture.now())
            .await
            .expect("the source recovers");
        let state = run.state().expect("state");
        let cell = state
            .loop_state()
            .expect("the loop exists")
            .handoff()
            .expect("the cell survives");
        assert!(
            matches!(
                &cell.status,
                rakka_agent::AgentHandoffStatus::Failed { code, .. }
                    if code == "guardrail-transform-invalid"
            ),
            "at {boundary:?} the cell settles under the stage's own refusal, got {:?}",
            cell.status
        );
    }
}

/// The catalog's read-capability statement for the handoff target crosses the
/// wire as `read-capabilities` and validates into the handoff request
/// (issue #69); a handoff that delegates none puts no key on the wire, and an
/// invalid id fails the whole send.
#[test]
fn read_capabilities_cross_from_the_handoff_to_the_request() {
    use rakka_a2a::agents::AgentHandoffCollaborationMetadata;

    let record_delegating = |read: &[&str]| -> AgentHandoffRecord {
        let handoff = format!("handoff-{}", "a".repeat(64));
        serde_json::from_value(json!({
            "handoff": handoff,
            "goal": null,
            "task": "task-1",
            "source_run": "acme/support/run-1",
            "source_generation": 1,
            "requested_skill": "billing.refund",
            "resolved": {
                "agent": "billing",
                "endpoint": null,
                "task_definition": "refund",
                "capability_scopes": [],
                "credential_bindings": [],
                "result_schema": null,
                "compatibility": null,
                "read_capabilities": read
            },
            "reason": "needs billing authority",
            "policy_revision": 1,
            "definition_revision": 1,
            "settings_revision": 1,
            "context": [],
            "a2a_message_id": handoff,
            "deduplication_key": handoff,
            "turn": 7,
            "slot": 0,
            "effect": "effect-1",
            "call_id": "call-1",
            "created_at": 1
        }))
        .expect("the handoff record decodes")
    };

    let mut envelope =
        AgentHandoffCollaborationMetadata::from_record(&record_delegating(&["claims.read.a"]));
    let wire = envelope.to_value();
    assert_eq!(wire["read-capabilities"], json!(["claims.read.a"]));
    let received: AgentHandoffCollaborationMetadata =
        serde_json::from_value(wire).expect("the envelope decodes");
    assert_eq!(
        received
            .to_request()
            .expect("the envelope validates")
            .read_capabilities
            .iter()
            .map(|capability| capability.as_str())
            .collect::<Vec<_>>(),
        vec!["claims.read.a"]
    );

    let none = AgentHandoffCollaborationMetadata::from_record(&record_delegating(&[]));
    assert!(none.to_value().get("read-capabilities").is_none());

    envelope.read_capabilities.push(String::new());
    assert!(
        envelope.to_request().is_err(),
        "an invalid read capability fails the whole send"
    );
}

/// The review of issue #277: a first handoff send whose `RecordHandoff`
/// commits and whose settle pass then meets a history-sequence conflict. The
/// stale re-check used to answer it `Duplicate`; it now returns the conflict,
/// which is no store error. The executor reads the task before it settles a
/// refusal, so the send answers `Recorded` instead of resuming the source
/// beside the transfer it recorded.
#[tokio::test]
async fn a_handoff_whose_settle_pass_meets_a_history_conflict_answers_recorded() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    // Drive the source's acceptance, exactly as the wire test does.
    for _ in 0..4 {
        let now = fixture.now();
        let mut task = AgentTaskEntityStore::new(
            fixture.task_scope(),
            fixture.tasks.clone(),
            fixture.agents.clone(),
            fixture.history.clone(),
        );
        task.recover(now).await.expect("the task recovers");
        let _ = task
            .settle_side_effects(&fixture.router, fixture.now())
            .await;
    }

    // The first transfer, through the executor exactly as the source run's
    // effect would carry it.
    let scope = fixture.run_scope(&source(), 1);
    let handoff = handoff_id_for(&scope, 7, 0).expect("the handoff id derives");
    let record = AgentHandoffRecord {
        handoff: handoff.clone(),
        goal: None,
        task: AgentTaskId::new(TASK).expect("the task id is valid"),
        source_run: scope.clone(),
        source_generation: AgentAssignmentGeneration::new(1),
        requested_skill: AgentCapabilityId::new(HANDOFF_SKILL).expect("the skill id is valid"),
        resolved: AgentDelegationTarget::new(
            target(),
            AgentTaskDefinitionId::new(TASK_DEFINITION).expect("the definition id is valid"),
        ),
        reason: "needs billing authority".to_string(),
        policy_revision: AgentRevisionNumber::INITIAL,
        definition_revision: AgentRevisionNumber::INITIAL,
        settings_revision: AgentRevisionNumber::INITIAL,
        context: Vec::new(),
        a2a_message_id: handoff.as_str().to_string(),
        deduplication_key: handoff.as_str().to_string(),
        turn: 7,
        slot: 0,
        effect: AgentEffectId::new("effect-1"),
        call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
        telemetry: Default::default(),
        created_at: AgentTimestampMillis::new(1),
    };
    let request: AgentRunEffectRequest =
        serde_json::from_value(json!({ "a2a-handoff": { "handoff": record } }))
            .expect("the request round-trips");
    let spec = AgentEffectPolicies::default().spec_for(&request).clone();
    let intent = AgentRunEffect::new(
        &scope,
        7,
        0,
        request,
        &spec,
        AgentRevisionNumber::INITIAL,
        AgentTimestampMillis::new(1),
    )
    .expect("the intent builds");
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    fixture.history.conflicting.store(true, Ordering::SeqCst);
    let finding = executor
        .execute(&scope, &intent, &record, None)
        .await
        .expect("the send executes");
    assert!(
        matches!(finding, AgentA2aHandoffFinding::Recorded { .. }),
        "the send answers from the recorded transfer, got {finding:?}"
    );
    fixture.history.conflicting.store(false, Ordering::SeqCst);
    let mut task = AgentTaskEntityStore::new(
        fixture.task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    let snapshot = task
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    assert_eq!(
        snapshot.handoff.as_deref().map(|held| held.handoff.clone()),
        Some(handoff),
        "the transfer is recorded"
    );
}

/// A handoff record from `scope`, which serves `source_generation`, for this
/// fixture's task toward the target, at `turn`, slot 0.
fn handoff_record(scope: &AgentRunScope, turn: u64, source_generation: u64) -> AgentHandoffRecord {
    let handoff = handoff_id_for(scope, turn, 0).expect("the handoff id derives");
    AgentHandoffRecord {
        handoff: handoff.clone(),
        goal: None,
        task: AgentTaskId::new(TASK).expect("the task id is valid"),
        source_run: scope.clone(),
        source_generation: AgentAssignmentGeneration::new(source_generation),
        requested_skill: AgentCapabilityId::new(HANDOFF_SKILL).expect("the skill id is valid"),
        resolved: AgentDelegationTarget::new(
            target(),
            AgentTaskDefinitionId::new(TASK_DEFINITION).expect("the definition id is valid"),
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
        effect: AgentEffectId::new(format!("effect-{turn}")),
        call_id: AgentToolCallId::new(format!("call-{turn}")).expect("the call id is valid"),
        telemetry: Default::default(),
        created_at: AgentTimestampMillis::new(1),
    }
}

/// The send effect carrying `record`, for direct executor calls: the executor
/// reads only the record, and the request round-trips through serde, the path
/// a durable replay takes.
fn handoff_intent(scope: &AgentRunScope, record: &AgentHandoffRecord) -> AgentRunEffect {
    let request: AgentRunEffectRequest =
        serde_json::from_value(json!({ "a2a-handoff": { "handoff": record } }))
            .expect("the request round-trips");
    let spec = AgentEffectPolicies::default().spec_for(&request).clone();
    AgentRunEffect::new(
        scope,
        record.turn,
        0,
        request,
        &spec,
        AgentRevisionNumber::INITIAL,
        AgentTimestampMillis::new(1),
    )
    .expect("the intent builds")
}

impl Fixture {
    /// Recovers the task and runs its settle pass `rounds` times, as the
    /// tests above drive the source's acceptance.
    async fn settle_task(&self, rounds: usize) {
        for _ in 0..rounds {
            let now = self.now();
            let mut task = AgentTaskEntityStore::new(
                self.task_scope(),
                self.tasks.clone(),
                self.agents.clone(),
                self.history.clone(),
            );
            task.recover(now).await.expect("the task recovers");
            let _ = task.settle_side_effects(&self.router, self.now()).await;
        }
    }

    /// The handoff the task's durable cell names, when it names one.
    async fn held_handoff(&self) -> Option<String> {
        let mut task = AgentTaskEntityStore::new(
            self.task_scope(),
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        );
        task.recover(self.now()).await.expect("the task recovers");
        task.snapshot()
            .expect("the snapshot reads")
            .expect("the task exists")
            .handoff
            .as_deref()
            .map(|held| held.handoff.as_str().to_string())
    }
}

/// Issue #307: a handoff whose target's agent read fails commits nothing,
/// and the task error that says so is retried, not settled as a refusal.
/// Every attempt while the read fails is retryable and writes nothing to the
/// task; once the read passes, the re-send records the transfer.
#[tokio::test]
async fn a_handoff_whose_target_agent_read_fails_retries_and_records() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    fixture.settle_task(4).await;
    let scope = fixture.run_scope(&source(), 1);
    let record = handoff_record(&scope, 7, 1);
    let intent = handoff_intent(&scope, &record);
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    fixture.agent_reads_fail(&target(), true);
    fixture.tasks.reset_writes();
    for attempt in 1..=3 {
        let answer = executor.execute(&scope, &intent, &record, None).await;
        assert!(
            matches!(
                &answer,
                Err(AgentDispatchError::Invocation { code, .. }) if *code == "task-agent-read-failed"
            ),
            "attempt {attempt} stays retryable, got {answer:?}"
        );
    }
    assert_eq!(
        fixture.tasks.writes(),
        0,
        "a failed agent read records nothing"
    );
    assert_eq!(
        fixture.held_handoff().await,
        None,
        "no transfer is recorded"
    );

    fixture.agent_reads_fail(&target(), false);
    let finding = executor
        .execute(&scope, &intent, &record, None)
        .await
        .expect("the re-send executes");
    assert!(
        matches!(finding, AgentA2aHandoffFinding::Recorded { .. }),
        "the re-send records the transfer, got {finding:?}"
    );
    assert_eq!(
        fixture.held_handoff().await.as_deref(),
        Some(record.handoff.as_str())
    );
}

impl Fixture {
    /// Takes the task history sink down, or brings it back (issue #299).
    fn history_down(&self, down: bool) {
        self.history.down.store(down, Ordering::SeqCst);
    }

    /// The task's durable record.
    async fn task_record(&self) -> rakka_persistence::StateRecord<AgentTaskState> {
        rakka_persistence::DurableStateStore::load(&self.tasks, &self.task_scope().persistence_id())
            .await
            .expect("the task state loads")
            .expect("the task exists")
    }

    /// Ends the created task, as an operator's cancel does, while its
    /// history sink is down: the cancel commits with the sink up, and the
    /// source run's end is applied with it down, so the ended task still owes
    /// a row. Answers the assignment the task held before it ended. Leaves
    /// the sink down.
    async fn end_task_owing_a_row(&self) -> AgentTaskAssignment {
        let assignment = self
            .task_record()
            .await
            .state
            .task()
            .expect("the task is created")
            .assignment
            .clone()
            .expect("the task is assigned");
        let mut task = AgentTaskEntityStore::new(
            self.task_scope(),
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        );
        task.recover(self.now()).await.expect("the task recovers");
        task.apply(
            rakka_agent::AgentTaskEntityCommand::Cancel {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::Cancellation,
                    [TENANT, TASK, "operator"],
                )
                .expect("the operation id derives"),
                reason: "operator".to_string(),
            },
            &self.router,
            self.now(),
        )
        .await
        .expect("the cancel applies");
        drop(task);
        self.settle_task(2).await;
        self.history_down(true);
        self.pump(&source(), 1).await;
        let record = self.task_record().await;
        let task = record.state.task().expect("the task is created");
        assert!(
            task.status.is_terminal(),
            "the task ended, got {:?}",
            task.status
        );
        assert!(
            !record.state.pending_history().is_empty(),
            "the ended task owes a row"
        );
        assignment
    }

    /// Writes `cell` into the task's durable record as its handoff cell, the
    /// way an earlier transfer would have left it.
    async fn seed_handoff_cell(&self, cell: AgentTaskHandoff) {
        let record = self.task_record().await;
        let mut value = serde_json::to_value(&record.state).expect("the state encodes");
        value["task"]["handoff"] = serde_json::to_value(&cell).expect("the cell encodes");
        let state: AgentTaskState = serde_json::from_value(value).expect("the state decodes");
        rakka_persistence::DurableStateStore::compare_and_set(
            &self.tasks,
            &self.task_scope().persistence_id(),
            record.revision,
            state,
        )
        .await
        .expect("the seeded state writes");
    }
}

/// A transfer cell under `handoff`, made from `assignment` re-stamped at
/// `source_generation`, standing at `status`.
fn handoff_cell(
    handoff: &str,
    assignment: &AgentTaskAssignment,
    source_generation: u64,
    status: AgentTaskHandoffStatus,
) -> AgentTaskHandoff {
    let mut source_assignment = assignment.clone();
    source_assignment.generation = AgentAssignmentGeneration::new(source_generation);
    let settled = !matches!(status, AgentTaskHandoffStatus::Initiated);
    AgentTaskHandoff {
        handoff: serde_json::from_value(json!(handoff)).expect("the handoff id decodes"),
        source_assignment: Box::new(source_assignment),
        target: target(),
        target_generation: settled.then(|| AgentAssignmentGeneration::new(source_generation + 1)),
        reason: "an earlier transfer".to_string(),
        policy_revision: AgentRevisionNumber::INITIAL,
        context: Vec::new(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        status,
        result_settled: settled,
        recorded_at: AgentTimestampMillis::new(1),
        settled_at: settled.then(|| AgentTimestampMillis::new(2)),
    }
}

/// Issue #299: a handoff sent to a task that has ended, and that owes its
/// history sink a row while the sink is down, is refused `task-terminal` on
/// the first attempt. Nothing can record a transfer on an ended task, so the
/// refusal is certain; it used to be retried (`handoff-unrecorded`) until
/// the budget was spent and the source parked. The owed row is still
/// published once the sink is back.
#[tokio::test]
async fn a_handoff_to_an_ended_task_is_refused_while_its_history_sink_is_down() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    fixture.end_task_owing_a_row().await;
    assert!(
        fixture
            .task_record()
            .await
            .state
            .task()
            .expect("the task is created")
            .handoff
            .is_none(),
        "the task names no transfer"
    );
    let scope = fixture.run_scope(&source(), 1);
    let record = handoff_record(&scope, 7, 1);
    let intent = handoff_intent(&scope, &record);
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    let answer = executor.execute(&scope, &intent, &record, None).await;
    let Ok(AgentA2aHandoffFinding::Refused { code, message, .. }) = &answer else {
        panic!("the ended task refuses at once, got {answer:?}");
    };
    assert_eq!(code, "task-terminal");
    assert!(
        message.contains("accepts no further transition"),
        "the refusal carries the task's own wording: {message}"
    );

    fixture.history_down(false);
    fixture.settle_task(2).await;
    assert!(
        fixture
            .task_record()
            .await
            .state
            .pending_history()
            .is_empty(),
        "the owed row is published once the sink is back"
    );
}

/// Issue #299's second defect: an ended task whose settle pass meets a
/// history-sequence conflict refuses the send with its own reason,
/// `task-terminal`, not the pass's `task-history-conflict`.
#[tokio::test]
async fn a_handoff_to_an_ended_task_whose_pass_meets_a_history_conflict_is_refused_task_terminal() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    fixture.end_task_owing_a_row().await;
    fixture.history_down(false);
    fixture.history.conflicting.store(true, Ordering::SeqCst);
    let scope = fixture.run_scope(&source(), 1);
    let record = handoff_record(&scope, 7, 1);
    let intent = handoff_intent(&scope, &record);
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    let answer = executor.execute(&scope, &intent, &record, None).await;
    assert!(
        matches!(&answer, Ok(AgentA2aHandoffFinding::Refused { code, .. }) if code == "task-terminal"),
        "the ended task refuses with its own reason, got {answer:?}"
    );
}

/// The contrast: an open task under the same outage still records the
/// transfer. The terminal answer never fires on a task that can still take
/// one.
#[tokio::test]
async fn a_handoff_to_an_open_task_records_while_its_history_sink_is_down() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    fixture.settle_task(4).await;
    let scope = fixture.run_scope(&source(), 1);
    let record = handoff_record(&scope, 7, 1);
    let intent = handoff_intent(&scope, &record);
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    fixture.history_down(true);
    let answer = executor.execute(&scope, &intent, &record, None).await;
    assert!(
        matches!(&answer, Ok(AgentA2aHandoffFinding::Recorded { .. })),
        "the open task records the transfer, got {answer:?}"
    );
    fixture.history_down(false);
    assert_eq!(
        fixture.held_handoff().await.as_deref(),
        Some(record.handoff.as_str())
    );
}

/// The generation rule behind the terminal answer. The task keeps only its
/// latest transfer, so a later hop can hide an earlier one: an ended task
/// whose cell names another handoff made from a *later* generation than the
/// send's may be hiding a transfer the send recorded and the target
/// accepted, so it is not refused (while the pass fails, the attempt stays
/// retryable). One made from the *same* generation cannot: a hop that
/// replaces the send's from its own generation comes only after the send's
/// was refused and its source restored, so the ended task holds no pending
/// or accepted transfer under the send.
#[tokio::test]
async fn an_ended_task_refuses_only_a_handoff_it_cannot_have_recorded() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    let assignment = fixture.end_task_owing_a_row().await;
    let later = handoff_id_for(&fixture.run_scope(&target(), 2), 3, 0)
        .expect("the handoff id derives")
        .into_string();
    fixture
        .seed_handoff_cell(handoff_cell(
            &later,
            &assignment,
            2,
            AgentTaskHandoffStatus::Accepted,
        ))
        .await;
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    // An earlier hop, from generation 1: it may be the one the later hop
    // replaced.
    let earlier_scope = fixture.run_scope(&source(), 1);
    let earlier = handoff_record(&earlier_scope, 7, 1);
    let answer = executor
        .execute(
            &earlier_scope,
            &handoff_intent(&earlier_scope, &earlier),
            &earlier,
            None,
        )
        .await;
    assert!(
        matches!(
            &answer,
            Err(AgentDispatchError::Invocation { code, .. }) if *code == "handoff-unrecorded"
        ),
        "a hop the later one may have replaced is not refused, got {answer:?}"
    );

    // A hop from generation 2, the later hop's own: never recorded.
    let same_scope = fixture.run_scope(&target(), 2);
    let same = handoff_record(&same_scope, 9, 2);
    let answer = executor
        .execute(
            &same_scope,
            &handoff_intent(&same_scope, &same),
            &same,
            None,
        )
        .await;
    assert!(
        matches!(&answer, Ok(AgentA2aHandoffFinding::Refused { code, .. }) if code == "task-terminal"),
        "a hop from the later hop's own generation is refused, got {answer:?}"
    );
}

/// An ended task whose cell names this very handoff answers `Recorded`, never
/// `task-terminal`: the transfer happened (review focus 1).
#[tokio::test]
async fn an_ended_task_whose_cell_names_this_handoff_answers_recorded() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.instantiate(&target()).await;
    fixture.create_task().await;
    let assignment = fixture.end_task_owing_a_row().await;
    let scope = fixture.run_scope(&source(), 1);
    let record = handoff_record(&scope, 7, 1);
    fixture
        .seed_handoff_cell(handoff_cell(
            record.handoff.as_str(),
            &assignment,
            1,
            AgentTaskHandoffStatus::Accepted,
        ))
        .await;
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    let answer = executor
        .execute(&scope, &handoff_intent(&scope, &record), &record, None)
        .await;
    assert!(
        matches!(&answer, Ok(AgentA2aHandoffFinding::Recorded { .. })),
        "the recorded transfer answers recorded, got {answer:?}"
    );
}

/// An ended task holding an unresolved transfer under another handoff
/// refuses the send `task-terminal` when that transfer was made from the
/// send's own generation or an earlier one, and answers the conflict, as
/// before, when it was made from a later one (review focus 4).
#[tokio::test]
async fn an_ended_task_holding_an_unresolved_transfer_refuses_or_conflicts_by_generation() {
    for (held_generation, refused) in [(1, true), (2, false)] {
        let fixture = Fixture::new(DeterministicModelAdapter::new());
        fixture.instantiate(&source()).await;
        fixture.instantiate(&target()).await;
        fixture.create_task().await;
        let assignment = fixture.end_task_owing_a_row().await;
        let other = handoff_id_for(&fixture.run_scope(&source(), 1), 5, 0)
            .expect("the handoff id derives")
            .into_string();
        fixture
            .seed_handoff_cell(handoff_cell(
                &other,
                &assignment,
                held_generation,
                AgentTaskHandoffStatus::Initiated,
            ))
            .await;
        let scope = fixture.run_scope(&source(), 1);
        let record = handoff_record(&scope, 7, 1);
        let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

        let answer = executor
            .execute(&scope, &handoff_intent(&scope, &record), &record, None)
            .await;
        if refused {
            assert!(
                matches!(&answer, Ok(AgentA2aHandoffFinding::Refused { code, .. }) if code == "task-terminal"),
                "a transfer from generation {held_generation} cannot hide this send, got {answer:?}"
            );
        } else {
            assert!(
                matches!(&answer, Ok(AgentA2aHandoffFinding::Conflict { code, .. }) if code == "handoff-conflict"),
                "a transfer from a later generation stays a conflict, got {answer:?}"
            );
        }
    }
}

/// The review of issues #307/#299: a hop from the send's own generation can
/// replace a transfer the send *did* record, once the target refused it and
/// the task restored its source. Built over real paths: the first handoff is
/// recorded and refused (the target is not instantiated), the source makes a
/// second from the same generation, and the task then ends owing a row. A
/// re-send of the first handoff is refused `task-terminal`: the ended task
/// holds no pending or accepted transfer under it, which is what the
/// terminal answer promises.
#[tokio::test]
async fn an_ended_task_refuses_a_handoff_it_recorded_and_refused() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture.instantiate(&source()).await;
    fixture.create_task().await;
    fixture.settle_task(4).await;
    let scope = fixture.run_scope(&source(), 1);
    let executor = A2AAgentHandoffSendExecutor::new(fixture.service.clone());

    let first = handoff_record(&scope, 7, 1);
    let answer = executor
        .execute(&scope, &handoff_intent(&scope, &first), &first, None)
        .await;
    assert!(
        matches!(&answer, Ok(AgentA2aHandoffFinding::Recorded { .. })),
        "the first transfer records, got {answer:?}"
    );
    fixture.settle_task(4).await;
    let refused = fixture
        .task_record()
        .await
        .state
        .task()
        .expect("the task is created")
        .handoff
        .as_deref()
        .map(|held| (held.handoff.as_str().to_string(), held.status.clone()));
    assert!(
        matches!(&refused, Some((id, AgentTaskHandoffStatus::Refused { .. })) if id == first.handoff.as_str()),
        "the target refuses the first transfer, got {refused:?}"
    );

    let second = handoff_record(&scope, 8, 1);
    let answer = executor
        .execute(&scope, &handoff_intent(&scope, &second), &second, None)
        .await;
    assert!(
        matches!(&answer, Ok(AgentA2aHandoffFinding::Recorded { .. })),
        "the second transfer, from the same generation, records, got {answer:?}"
    );
    fixture.settle_task(4).await;
    fixture.end_task_owing_a_row().await;
    assert_eq!(
        fixture
            .task_record()
            .await
            .state
            .task()
            .expect("the task is created")
            .handoff
            .as_deref()
            .map(|held| held.handoff.as_str().to_string())
            .as_deref(),
        Some(second.handoff.as_str()),
        "the second transfer replaced the first in the cell"
    );

    let answer = executor
        .execute(&scope, &handoff_intent(&scope, &first), &first, None)
        .await;
    assert!(
        matches!(&answer, Ok(AgentA2aHandoffFinding::Refused { code, .. }) if code == "task-terminal"),
        "a recorded-and-refused transfer on an ended task is refused, got {answer:?}"
    );
}
