//! Durable delegation across the A2A collaboration surface, end to end.
//!
//! Scenarios 28 and 39 of specification 18, over real entities: a
//! coordinator run's model turn requests a skill through the declared
//! coordination tool, the loop persists the delegation record with its send
//! effect, the in-process executor carries it — with the versioned
//! collaboration metadata — through [`RakkaAgentA2AService`] exactly as an
//! external A2A caller would, and the specialist's child task and run are
//! durably created exactly once while the parent task's identity and
//! ownership stay untouched. The fail-closed version matrix and the
//! plain-client compatibility of specification 14.4 are proven over the same
//! wiring, and so is a deployment work gate's hold on delegated children
//! (issue #305).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use a2a::{Message, Part, PartContent, Role, SendMessageRequest};
use serde_json::{json, Value};

use rakka_a2a::agents::{
    A2AAgentDelegationSendExecutor, A2AAgentTarget, A2AStaticAgentCatalog, RakkaAgentA2AError,
    RakkaAgentA2AService, AGENT_COLLABORATION_EXTENSION_PREFIX, AGENT_COLLABORATION_EXTENSION_URI,
    AGENT_COLLABORATION_SCHEMA_VERSION, META_AGENT_ID, META_COLLABORATION, META_TASK_DEFINITION,
};
use rakka_a2a::auth::{
    A2AAuthorizationDecision, A2AAuthorizationRequest, A2AAuthorizer, A2AOperation,
    AllowAllAuthorizer,
};
use rakka_a2a::mapping::{A2AHeaderTenantResolver, META_DEDUPLICATION_KEY};
use rakka_a2a::projection::InMemoryA2ATaskProjectionStore;
use rakka_agent::testkit::{
    run_entity, CrashPoint, CrashingStateStore, DeferredExchangeRouter, DeterministicModelAdapter,
    InProcessRunEntityTransport, InProcessTaskEntityTransport, ScriptedDispatcher,
    ScriptedWorkAnswer, ScriptedWorkGate,
};
use rakka_agent::InMemoryAgentTeamHistoryStore;
use rakka_agent::{
    delegation_id_for, effect_id_for, run_id_for_assignment, AgentA2aSendExecutor,
    AgentA2aSendFinding, AgentAssignmentGeneration, AgentAssignmentRefusalReason,
    AgentAuthorityEnvelope, AgentBudgetCeilings, AgentCapabilityId,
    AgentCoordinationCapabilityKind, AgentDefinition, AgentDefinitionId, AgentDelegationCell,
    AgentDelegationRecord, AgentDelegationStatus, AgentDelegationTarget, AgentDispatchError,
    AgentEffectSpec, AgentEntityClass, AgentEntityCommand, AgentEntityStore, AgentExchangeRouter,
    AgentId, AgentLoopPhase, AgentModelTurn, AgentOperationId, AgentOperationKind,
    AgentRevisionNumber, AgentRevisionProvenance, AgentRunDelegationConfig, AgentRunEffect,
    AgentRunEffectRequest, AgentRunScope, AgentRunState, AgentRunStatus, AgentSchemaId,
    AgentSchemaRef, AgentScope, AgentSettings, AgentTaskContent, AgentTaskDefinition,
    AgentTaskDefinitionId, AgentTaskEntityStore, AgentTaskError, AgentTaskHistoryCursor,
    AgentTaskHistoryEntry, AgentTaskHistoryFuture, AgentTaskHistoryPage, AgentTaskHistoryStore,
    AgentTaskId, AgentTaskLimits, AgentTaskResultCheck, AgentTaskResultRule, AgentTaskRuleId,
    AgentTaskScope, AgentTaskSnapshot, AgentTaskState, AgentTaskStatus, AgentToolCallId,
    AgentToolCallRequest, AgentToolId, AgentWorkGate, AgentWorkOrigin, InMemoryAgentRunEffectSink,
    InMemoryAgentTaskHistoryStore, StaticAgentDelegationCatalog, TenantId,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentTelemetryContext, AgentTimestampMillis};
use rakka_persistence::{DurableError, DurableStateStore, InMemoryDurableStateStore};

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

/// A task history sink that can be taken down. While it is down every append
/// fails with a store error, the way a history-sink outage does (issue
/// #277); while it conflicts every append is refused as a sequence that
/// already holds a different entry. Reads pass through.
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
const COORDINATOR: &str = "coordinator";
const SPECIALIST: &str = "translator";
const COORDINATOR_DEFINITION: &str = "coordinate-goal";
const SPECIALIST_DEFINITION: &str = "translate-document";
const SKILL: &str = "translation";
const DELEGATION_TOOL: &str = "delegate";
const FAN_IN_TOOL: &str = "await-children";
const PARENT_TASK: &str = "goal-root";

fn tenant() -> TenantId {
    TenantId::new(TENANT)
}

fn schema(id: &str) -> AgentSchemaRef {
    AgentSchemaRef::new(
        AgentSchemaId::new(id).expect("schema id should be valid"),
        AgentRevisionNumber::INITIAL,
    )
}

fn definition(id: &str, pointer: &str) -> AgentTaskDefinition {
    AgentTaskDefinition::new(
        AgentTaskDefinitionId::new(id).expect("definition id should be valid"),
        "One typed unit of collaborative work.",
        schema("input"),
        schema("result"),
    )
    .expect("task definition should be valid")
    .with_limits(AgentTaskLimits::new().with_max_result_rejections(2))
    .with_result_rule(AgentTaskResultRule::new(
        AgentTaskRuleId::new("present").expect("rule id should be valid"),
        AgentTaskResultCheck::NonEmptyString {
            pointer: pointer.to_string(),
        },
    ))
    .with_budgets(rakka_agent::AgentBudgetCeilings {
        max_loop_iterations: Some(4),
        ..rakka_agent::AgentBudgetCeilings::unbounded()
    })
}

fn delegating_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Delegating the translation.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id should be valid"),
                AgentToolId::new(DELEGATION_TOOL).expect("tool id should be valid"),
                json!({ "skill": SKILL, "input": { "text": "hello" } }),
            )
            .expect("the tool call is bounded"),
        )
}

fn proposing_turn(pointer_key: &str, answer: &str) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ pointer_key: answer }))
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
    delegation: AgentRunDelegationConfig,
    clock: Arc<AtomicU64>,
    service: Arc<Service>,
    work_gate: Option<Arc<dyn AgentWorkGate>>,
}

impl Fixture {
    fn new(adapter: DeterministicModelAdapter) -> Self {
        Self::with_authorizer(adapter, Arc::new(AllowAllAuthorizer))
    }

    fn with_authorizer(
        adapter: DeterministicModelAdapter,
        authorizer: Arc<dyn rakka_a2a::auth::A2AAuthorizer>,
    ) -> Self {
        Self::build(adapter, authorizer, None)
    }

    /// A deployment that wires `gate` wherever a task is decided: the
    /// service's own stores, the in-process task transport, and this
    /// fixture's drivers (issue #305).
    fn with_work_gate(adapter: DeterministicModelAdapter, gate: Arc<dyn AgentWorkGate>) -> Self {
        Self::build(adapter, Arc::new(AllowAllAuthorizer), Some(gate))
    }

    fn build(
        adapter: DeterministicModelAdapter,
        authorizer: Arc<dyn rakka_a2a::auth::A2AAuthorizer>,
        work_gate: Option<Arc<dyn AgentWorkGate>>,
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
        if let Some(gate) = &work_gate {
            task_transport.install_work_gate(Arc::clone(gate));
        }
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

        // Both surfaces of the ingress catalog: the coordinator serves plain
        // creates, the specialist serves the delegated ones.
        let catalog = A2AStaticAgentCatalog::new()
            .with_target(A2AAgentTarget::new(
                coordinator(),
                definition(COORDINATOR_DEFINITION, "/answer"),
            ))
            .with_target(A2AAgentTarget::new(
                specialist(),
                definition(SPECIALIST_DEFINITION, "/translation"),
            ));
        let service = Service::new(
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
        let service = Arc::new(match &work_gate {
            Some(gate) => service.with_work_gate(Arc::clone(gate)),
            None => service,
        });

        // The outbound half: the model requests a skill; the application-owned
        // catalog resolves the specialist; the executor carries the send back
        // through the same service core an external caller uses.
        let delegation = AgentRunDelegationConfig::new(
            AgentToolId::new(DELEGATION_TOOL).expect("tool id should be valid"),
            Arc::new(
                StaticAgentDelegationCatalog::new().with_target(
                    AgentCapabilityId::new(SKILL).expect("capability id should be valid"),
                    AgentDelegationTarget::new(
                        specialist(),
                        AgentTaskDefinitionId::new(SPECIALIST_DEFINITION)
                            .expect("definition id should be valid"),
                    ),
                ),
            ),
            std::collections::BTreeSet::from([AgentCoordinationCapabilityKind::Delegation]),
        )
        .expect("the delegation configuration declares the capability")
        // The await verb: a coordinator that calls it waits on its children,
        // which is what lets a test see whether a child ever started.
        .with_fan_in_tool(AgentToolId::new(FAN_IN_TOOL).expect("tool id should be valid"))
        .expect("the fan-in tool id does not collide");
        run_transport.install_delegation(delegation.clone());

        let dispatcher = ScriptedDispatcher::with_adapter(adapter).with_a2a_send_executor(
            Arc::new(A2AAgentDelegationSendExecutor::new(service.clone())),
        );

        Self {
            tasks,
            agents,
            runs,
            history,
            effects,
            router,
            dispatcher,
            delegation,
            clock,
            service,
            work_gate,
        }
    }

    fn now(&self) -> AgentTimestampMillis {
        AgentTimestampMillis::new(self.clock.fetch_add(1, Ordering::SeqCst))
    }

    /// Takes the task history sink down, or brings it back.
    fn history_down(&self, down: bool) {
        self.history.down.store(down, Ordering::SeqCst);
    }

    /// Makes every read of `agent`'s durable state fail, or pass again
    /// (issue #307).
    fn agent_reads_fail(&self, agent: &AgentId, on: bool) {
        self.agents.fail_reads_of(&tenant(), agent, on);
    }

    /// Makes the task history sink refuse every append as a conflict, or
    /// stop refusing.
    fn history_conflicting(&self, conflicting: bool) {
        self.history
            .conflicting
            .store(conflicting, Ordering::SeqCst);
    }

    async fn instantiate(&self, agent: &AgentId, definition_id: &str, task_definition: &str) {
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope
            .task_definitions
            .insert(AgentTaskDefinitionId::new(task_definition).expect("definition id"));
        let definition = AgentDefinition::new(
            AgentDefinitionId::new(definition_id).expect("definition id should be valid"),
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

    /// Terminates `agent`, which must have been instantiated.
    async fn terminate(&self, agent: &AgentId) {
        let scope = AgentScope::new(tenant(), agent.clone()).expect("agent scope");
        let mut store = AgentEntityStore::new(scope.clone(), self.agents.clone());
        store.recover().await.expect("the agent should recover");
        let expected_lifecycle_revision = store
            .state()
            .expect("the state reads")
            .expect("the agent exists")
            .lifecycle_revision();
        store
            .apply(AgentEntityCommand::Terminate {
                operation_id: AgentOperationId::for_agent(
                    AgentOperationKind::LifecycleCommand,
                    &scope,
                    "terminate",
                )
                .expect("operation id should be derivable"),
                expected_lifecycle_revision,
                provenance: Box::new(AgentRevisionProvenance {
                    principal: rakka_agent_workflow::PrincipalRef {
                        principal_type: "user".to_string(),
                        principal_id: "operator-7".to_string(),
                        display_name: None,
                    },
                    accepted_at: AgentTimestampMillis::new(2),
                    causation_id: rakka_agent_workflow::AgentCausationId::new("cause-2"),
                    audit_ref: rakka_agent_workflow::AgentAuditEventId::new("audit-2"),
                }),
            })
            .await
            .expect("the agent should terminate");
    }

    fn task_scope(&self, task_id: &str) -> AgentTaskScope {
        AgentTaskScope::new(
            tenant(),
            AgentTaskId::new(task_id).expect("task id should be valid"),
        )
        .expect("task scope should be valid")
    }

    fn run_scope(&self, agent: &AgentId, task_id: &str) -> AgentRunScope {
        let run = run_id_for_assignment(
            self.task_scope(task_id).task(),
            AgentAssignmentGeneration::new(1),
        )
        .expect("the run id should be derivable");
        AgentRunScope::new(tenant(), agent.clone(), run).expect("run scope should be valid")
    }

    /// A task store as this deployment wires its drivers: with the work gate,
    /// when there is one.
    fn task_store(
        &self,
        task_id: &str,
    ) -> AgentTaskEntityStore<TaskStore, AgentStore, SwitchableHistory> {
        let store = AgentTaskEntityStore::new(
            self.task_scope(task_id),
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        );
        match &self.work_gate {
            Some(gate) => store.with_work_gate(Arc::clone(gate)),
            None => store,
        }
    }

    /// Runs one settle pass over a task, the way any driver of it would.
    async fn settle(&self, task_id: &str) {
        let now = self.now();
        let mut task = self.task_store(task_id);
        task.recover(now).await.expect("the task should recover");
        task.settle_side_effects(&self.router, now)
            .await
            .expect("the task should settle");
    }

    /// A task's snapshot, read from durable state.
    async fn snapshot(&self, task_id: &str) -> AgentTaskSnapshot {
        let mut task = self.task_store(task_id);
        task.recover(self.now())
            .await
            .expect("the task should recover");
        task.snapshot()
            .expect("the snapshot reads")
            .expect("the task exists")
    }

    /// The coordinator's first-generation run, read from durable state.
    async fn parent_run_state(&self) -> AgentRunState {
        let mut run = run_entity(
            &self.run_scope(&coordinator(), PARENT_TASK),
            &self.runs,
            &self.effects,
        );
        run.recover(self.now())
            .await
            .expect("the parent run should recover");
        run.state().expect("the parent run state reads").clone()
    }

    /// Drives one task and its first-generation run under `agent` until the
    /// run is terminal or nothing moves.
    async fn pump(&self, agent: &AgentId, task_id: &str) {
        for _round in 0..64 {
            let now = self.now();
            let mut task = self.task_store(task_id);
            task.recover(now).await.expect("the task should recover");
            task.settle_side_effects(&self.router, now)
                .await
                .expect("the task should settle");

            let now = self.now();
            let mut run = run_entity(&self.run_scope(agent, task_id), &self.runs, &self.effects)
                .with_delegation(self.delegation.clone());
            run.recover(now).await.expect("the run should recover");
            let progress = run
                .settle_side_effects(&self.router, now)
                .await
                .expect("the run should settle");
            let answered = self
                .dispatcher
                .drive(&mut run, &self.router, self.now())
                .await
                .expect("the dispatcher should drive");

            let terminal = run
                .state()
                .ok()
                .and_then(rakka_agent::AgentRunState::status)
                .is_some_and(AgentRunStatus::is_terminal);
            if terminal
                || (progress.transitions == 0
                    && progress.effects_dispatched == 0
                    && progress.settled == 0
                    && answered == 0)
            {
                return;
            }
        }
        panic!("the collaboration surface did not converge");
    }

    /// Creates the coordinator's root task directly through the task entity,
    /// the way an application front end would institute it.
    async fn create_parent(&self) {
        let mut task = self.task_store(PARENT_TASK);
        let now = self.now();
        task.recover(now).await.expect("the task should recover");
        task.apply(
            rakka_agent::AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, PARENT_TASK, "1"],
                )
                .expect("operation id should be derivable"),
                creation: Box::new(rakka_agent::AgentTaskCreation {
                    definition: definition(COORDINATOR_DEFINITION, "/answer"),
                    input: AgentTaskContent::inline(json!({ "goal": "translate everything" }))
                        .expect("the input is inline-bounded"),
                    assignee: Some(coordinator()),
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
        .expect("the parent task should create");
    }
}

fn coordinator() -> AgentId {
    AgentId::new(COORDINATOR).expect("agent id should be valid")
}

fn specialist() -> AgentId {
    AgentId::new(SPECIALIST).expect("agent id should be valid")
}

fn params() -> a2a_server::ServiceParams {
    a2a_server::ServiceParams::new()
}

/// A collaboration send crafted at the wire level, the way a remote Rakka
/// peer's executor would emit it.
fn collaboration_message(delegation: &str, dedup: &str) -> Message {
    let mut message = Message::new(
        Role::User,
        vec![Part {
            content: PartContent::Data(json!({ "text": "hello" })),
            filename: None,
            media_type: Some("application/json".to_string()),
            metadata: None,
        }],
    );
    message.message_id = format!("{delegation}-message");
    message.extensions = Some(vec![AGENT_COLLABORATION_EXTENSION_URI.to_string()]);
    message.metadata = Some(
        [
            (
                META_DEDUPLICATION_KEY.to_string(),
                Value::String(dedup.to_string()),
            ),
            (
                META_AGENT_ID.to_string(),
                Value::String(SPECIALIST.to_string()),
            ),
            (
                META_TASK_DEFINITION.to_string(),
                Value::String(SPECIALIST_DEFINITION.to_string()),
            ),
            (
                META_COLLABORATION.to_string(),
                json!({
                    "schema": AGENT_COLLABORATION_SCHEMA_VERSION,
                    "delegation": delegation,
                    "parent-task": PARENT_TASK,
                    "parent-run": format!("{TENANT}/{COORDINATOR}/{PARENT_TASK}-gen-1"),
                    "depth": 1,
                    "requested-skill": SKILL,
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

/// A wire-valid delegation id for hand-crafted sends.
fn wire_delegation_id(fixture: &Fixture, slot: usize) -> String {
    delegation_id_for(&fixture.run_scope(&coordinator(), PARENT_TASK), 9, slot)
        .expect("the delegation id derives")
        .into_string()
}

/// Scenario 39: delegation creates exactly one child task and run while the
/// parent task's identity and ownership remain unchanged — driven from the
/// coordinator's model turn all the way through the A2A surface to the
/// specialist's completed child.
#[tokio::test]
async fn a_delegation_creates_exactly_one_child_across_the_a2a_surface() {
    let fixture = Fixture::new(
        DeterministicModelAdapter::new()
            .with_turn(delegating_turn())
            .with_turn(proposing_turn("answer", "delegated and resolved"))
            .with_turn(proposing_turn("translation", "bonjour")),
    );
    fixture
        .instantiate(&coordinator(), "coordinator-v1", COORDINATOR_DEFINITION)
        .await;
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    fixture.create_parent().await;

    // The coordinator delegates, receives the send's confirmation as its
    // tool result, and completes its own task.
    fixture.pump(&coordinator(), PARENT_TASK).await;

    // The parent run holds exactly one settled cell naming the child.
    let parent_run_scope = fixture.run_scope(&coordinator(), PARENT_TASK);
    let mut parent_run = run_entity(&parent_run_scope, &fixture.runs, &fixture.effects);
    parent_run
        .recover(fixture.now())
        .await
        .expect("the parent run should recover");
    let state = parent_run.state().expect("the parent run state reads");
    assert_eq!(state.status(), Some(AgentRunStatus::Completed));
    let loop_state = state.loop_state().expect("the parent loop state exists");
    assert_eq!(loop_state.delegation_count(), 1);
    let cell = loop_state
        .delegations()
        .values()
        .next()
        .expect("the cell exists");
    let AgentDelegationStatus::ChildCreated { child_task, .. } = &cell.status else {
        panic!(
            "the delegation should settle child-created, not {:?}",
            cell.status
        );
    };
    let child_task = child_task.clone();
    let delegation_id = cell.record.delegation.clone();
    drop(parent_run);

    // The child exists once, under the specialist, carrying the delegation's
    // provenance; its run completes when pumped.
    fixture.pump(&specialist(), child_task.as_str()).await;
    let mut child = AgentTaskEntityStore::new(
        fixture.task_scope(child_task.as_str()),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    child
        .recover(fixture.now())
        .await
        .expect("the child task should recover");
    let snapshot = child
        .snapshot()
        .expect("the child snapshot reads")
        .expect("the child task exists");
    assert_eq!(snapshot.status, AgentTaskStatus::Completed);
    assert_eq!(snapshot.assignment_generation.get(), 1);
    let provenance = snapshot.delegation.as_deref().expect("provenance recorded");
    assert_eq!(provenance.delegation, delegation_id);
    assert_eq!(provenance.parent_task.as_str(), PARENT_TASK);
    assert_eq!(provenance.parent_run, parent_run_scope);
    assert_eq!(provenance.depth, 1);
    assert_eq!(provenance.requested_skill.as_str(), SKILL);
    assert_eq!(
        snapshot.parent.as_ref().map(AgentTaskId::as_str),
        Some(PARENT_TASK)
    );

    // The public projection echoes the delegation.
    let task = fixture
        .service
        .get_task(&params(), Some(TENANT), child_task.as_str(), None, None)
        .await
        .expect("the child task projects");
    let echo = task
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get(META_COLLABORATION))
        .expect("the projection echoes the collaboration");
    assert_eq!(
        echo.get("delegation").and_then(Value::as_str),
        Some(delegation_id.as_str())
    );

    // Scenario 39's ownership half: the parent task is untouched by the
    // delegation — same generation, its own accepted result, no provenance.
    let mut parent = AgentTaskEntityStore::new(
        fixture.task_scope(PARENT_TASK),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    parent
        .recover(fixture.now())
        .await
        .expect("the parent task should recover");
    let parent_snapshot = parent
        .snapshot()
        .expect("the parent snapshot reads")
        .expect("the parent task exists");
    assert_eq!(parent_snapshot.status, AgentTaskStatus::Completed);
    assert_eq!(parent_snapshot.assignment_generation.get(), 1);
    assert!(parent_snapshot.delegation.is_none());
    assert!(parent_snapshot.accepted_result.is_some());

    // The specialist's run belongs to the child's own scope.
    let child_run_scope = fixture.run_scope(&specialist(), child_task.as_str());
    let mut child_run = run_entity(&child_run_scope, &fixture.runs, &fixture.effects);
    child_run
        .recover(fixture.now())
        .await
        .expect("the child run should recover");
    assert_eq!(
        child_run
            .state()
            .expect("the child run state reads")
            .status(),
        Some(AgentRunStatus::Completed)
    );
}

/// Scenario 28, the A2A half: replaying a delegation send creates exactly
/// one logical child, and a conflicting sender is answered with the original
/// delegation's child — an explicit, detectable conflict, never a second
/// child.
#[tokio::test]
async fn replayed_delegation_sends_converge_on_one_child_or_an_explicit_conflict() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    let delegation = wire_delegation_id(&fixture, 0);
    let first = fixture
        .service
        .send_message(
            &params(),
            &send_request(collaboration_message(&delegation, &delegation)),
        )
        .await
        .expect("the first send creates the child");
    let replay = fixture
        .service
        .send_message(
            &params(),
            &send_request(collaboration_message(&delegation, &delegation)),
        )
        .await
        .expect("the replay returns the same child");
    assert_eq!(first.id, replay.id);

    // A different delegation under the SAME deduplication key reaches the
    // same durable operation and is answered with the original child — whose
    // echo names the original delegation, which is exactly what lets the
    // conflicting sender detect that this child is not its own.
    let conflicting = wire_delegation_id(&fixture, 1);
    let answered = fixture
        .service
        .send_message(
            &params(),
            &send_request(collaboration_message(&conflicting, &delegation)),
        )
        .await
        .expect("the conflicting send is answered from the journal");
    assert_eq!(answered.id, first.id);
    let echo = answered
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get(META_COLLABORATION))
        .and_then(|echo| echo.get("delegation"))
        .and_then(Value::as_str)
        .expect("the echo names the owning delegation");
    assert_eq!(echo, delegation);
    assert_ne!(echo, conflicting);

    // A distinct delegation under its own key is a distinct logical child.
    let sibling = wire_delegation_id(&fixture, 2);
    let second = fixture
        .service
        .send_message(
            &params(),
            &send_request(collaboration_message(&sibling, &sibling)),
        )
        .await
        .expect("the sibling delegation creates its own child");
    assert_ne!(second.id, first.id);
}

/// Scenario 28's aged-out edge: the child's deduplication window is bounded
/// ([`rakka_agent::AGENT_TASK_OPERATION_LOG_CAPACITY`] operations), so a
/// parent that recovers slowly can replay its send after the create
/// operation left the window and be answered `task-already-created` — about
/// its own child. The executor disambiguates against the child's
/// collaboration echo before declaring anything: the aged-out replay
/// converges on the original child exactly as an in-window replay would,
/// and only a child the delegation's identity does not own is the explicit
/// conflict of specification 6.6.
#[tokio::test]
async fn an_aged_out_replay_converges_on_its_own_child_instead_of_conflicting() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let original_key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    // The foreign record below shares the deduplication key but not the
    // delegation identity.
    let record_for = |slot: usize| delegation_record(&parent_run, slot, &original_key);
    let intent_for = |record: &AgentDelegationRecord| send_intent(&parent_run, record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    let record = record_for(0);
    let first = executor
        .execute(&parent_run, &intent_for(&record), &record, None)
        .await
        .expect("the first send executes");
    let AgentA2aSendFinding::Sent { child_task, .. } = first else {
        panic!("the first send creates the child, got {first:?}");
    };

    // Age the create operation out of the child's deduplication window: the
    // durable shape after `AGENT_TASK_OPERATION_LOG_CAPACITY` later
    // operations is exactly this state — the task record intact, the log
    // without the create — produced here directly so the test does not have
    // to manufacture sixty-four unrelated transitions. The child's decision
    // ledger goes too: a child created before the ledger existed, or whose
    // creation later decisions evicted from it, is the one that still meets
    // `task-already-created` on a replay, and that refusal is this test's
    // subject (the ledger's own answer is
    // `an_aged_out_replay_the_child_still_remembers_converges_without_the_probe`).
    let child_scope =
        AgentTaskScope::new(tenant(), child_task.clone()).expect("the child scope is valid");
    let persistence_id = child_scope.persistence_id();
    let held = fixture
        .tasks
        .load(&persistence_id)
        .await
        .expect("the child state loads")
        .expect("the child exists");
    let mut encoded = serde_json::to_value(&held.state).expect("the state encodes");
    let log = encoded
        .get_mut("applied_operations")
        .expect("the operation log field exists");
    assert!(
        !log.as_array().expect("an array").is_empty(),
        "the create operation is in the window before eviction"
    );
    *log = json!([]);
    forget_decision_ledger(&mut encoded);
    let evicted: AgentTaskState = serde_json::from_value(encoded).expect("the state decodes");
    fixture
        .tasks
        .compare_and_set(&persistence_id, held.revision, evicted)
        .await
        .expect("the evicted state stores");

    // The aged-out replay is told `task-already-created`; the echo proves the
    // child is this delegation's own, and the replay converges instead of
    // winding the parent down over a false conflict.
    let replay = executor
        .execute(&parent_run, &intent_for(&record), &record, None)
        .await
        .expect("the aged-out replay executes");
    match replay {
        AgentA2aSendFinding::Sent {
            child_task: replayed,
            ..
        } => assert_eq!(replayed, child_task),
        other => panic!("the aged-out replay converges on its own child, got {other:?}"),
    }

    // A different delegation under the same key meets the same refusal — and
    // the echo, naming the original delegation, makes it the genuine
    // conflict.
    let foreign = record_for(1);
    let answer = executor
        .execute(&parent_run, &intent_for(&foreign), &foreign, None)
        .await
        .expect("the foreign send executes");
    match answer {
        AgentA2aSendFinding::Conflict { code, .. } => {
            assert_eq!(code, "delegation-child-conflict");
        }
        other => {
            panic!("a child this delegation does not own is an explicit conflict, got {other:?}")
        }
    }
}

/// The record of the delegation in `slot` of the parent's turn 9, exactly as
/// the parent's interception persists it, keyed by the derived
/// `(turn, slot)` coordinate and sent under the deduplication key `key`.
fn delegation_record(parent_run: &AgentRunScope, slot: usize, key: &str) -> AgentDelegationRecord {
    let delegation = delegation_id_for(parent_run, 9, slot).expect("the delegation id derives");
    AgentDelegationRecord {
        environments: Default::default(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        a2a_message_id: delegation.as_str().to_string(),
        deduplication_key: key.to_string(),
        delegation,
        goal: None,
        parent_task: AgentTaskId::new(PARENT_TASK).expect("task id should be valid"),
        parent_run: parent_run.clone(),
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        requested_skill: AgentCapabilityId::new(SKILL).expect("capability id should be valid"),
        resolved: AgentDelegationTarget::new(
            specialist(),
            AgentTaskDefinitionId::new(SPECIALIST_DEFINITION)
                .expect("definition id should be valid"),
        ),
        turn: 9,
        slot,
        effect: effect_id_for(parent_run, 9, slot).expect("the effect id derives"),
        call_id: AgentToolCallId::new("call-1").expect("call id should be valid"),
        input: AgentTaskContent::inline(json!({ "text": "hello" }))
            .expect("the input is inline-bounded"),
        result_schema: None,
        budget: None,
        granted_descendants: None,
        deadline: None,
        definition_revision: AgentRevisionNumber::new(1),
        settings_revision: AgentRevisionNumber::new(1),
        telemetry: AgentTelemetryContext::default(),
        created_at: AgentTimestampMillis::new(1),
    }
}

/// The parent's `A2aSend` effect for `record`, under the idempotent
/// three-attempt policy.
fn send_intent(parent_run: &AgentRunScope, record: &AgentDelegationRecord) -> AgentRunEffect {
    let spec = AgentEffectSpec::idempotent(3).expect("the spec is valid");
    AgentRunEffect::new(
        parent_run,
        record.turn,
        record.slot,
        AgentRunEffectRequest::A2aSend {
            delegation: Box::new(record.clone()),
        },
        &spec,
        AgentRevisionNumber::new(1),
        AgentTimestampMillis::new(1),
    )
    .expect("the intent builds")
}

/// Drops a child task's decision ledger from its encoded state: the record
/// of a child created before the ledger existed, or whose creation later
/// decisions evicted from it.
fn forget_decision_ledger(encoded: &mut Value) {
    encoded
        .as_object_mut()
        .expect("the task state encodes as an object")
        .remove("decision_ledger");
}

/// Issue #96 ask 2: a child's creation is a decision, so it outlives the
/// operation window in the child's decision ledger. An aged-out replay of
/// this delegation's own send is answered `Duplicate` and converges on its
/// child without the `task-already-created` probe, exactly as an in-window
/// replay does; and a different delegation reusing the deduplication key is
/// answered the original child, whose echo names another delegation, so it
/// is the `delegation-child-mismatch` conflict an in-window send meets.
#[tokio::test]
async fn an_aged_out_replay_the_child_still_remembers_converges_without_the_probe() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let original_key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    let record_for = |slot: usize| delegation_record(&parent_run, slot, &original_key);
    let intent_for = |record: &AgentDelegationRecord| send_intent(&parent_run, record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    let record = record_for(0);
    let first = executor
        .execute(&parent_run, &intent_for(&record), &record, None)
        .await
        .expect("the first send executes");
    let AgentA2aSendFinding::Sent { child_task, .. } = first else {
        panic!("the first send creates the child, got {first:?}");
    };

    // Only the window ages out; the ledger keeps the creation.
    let child_scope =
        AgentTaskScope::new(tenant(), child_task.clone()).expect("the child scope is valid");
    let persistence_id = child_scope.persistence_id();
    let held = fixture
        .tasks
        .load(&persistence_id)
        .await
        .expect("the child state loads")
        .expect("the child exists");
    assert_eq!(
        held.state.decision_ledger().len(),
        1,
        "the child's creation is in its decision ledger"
    );
    let mut encoded = serde_json::to_value(&held.state).expect("the state encodes");
    *encoded
        .get_mut("applied_operations")
        .expect("the operation log field exists") = json!([]);
    let evicted: AgentTaskState = serde_json::from_value(encoded).expect("the state decodes");
    fixture
        .tasks
        .compare_and_set(&persistence_id, held.revision, evicted)
        .await
        .expect("the evicted state stores");

    let replay = executor
        .execute(&parent_run, &intent_for(&record), &record, None)
        .await
        .expect("the aged-out replay executes");
    match replay {
        AgentA2aSendFinding::Sent {
            child_task: replayed,
            ..
        } => assert_eq!(replayed, child_task),
        other => panic!("the aged-out replay converges on its own child, got {other:?}"),
    }

    let foreign = record_for(1);
    let answer = executor
        .execute(&parent_run, &intent_for(&foreign), &foreign, None)
        .await
        .expect("the foreign send executes");
    match answer {
        AgentA2aSendFinding::Conflict { code, .. } => {
            assert_eq!(code, "delegation-child-mismatch");
        }
        other => {
            panic!("a child this delegation does not own is an explicit conflict, got {other:?}")
        }
    }
}

/// The aged-out replay's disambiguation is the deployment's own recovery
/// step, so it reads the child's durable state directly — never the
/// authorized `tasks/get`, whose deployment authorization gates external
/// callers. An authorizer that denies principal-less reads (the normal
/// production posture) must not convert the replay into a definitive
/// refusal that strands the durably created child while the parent records
/// the delegation as refused.
#[tokio::test]
async fn an_aged_out_replay_converges_under_a_read_denying_authorizer() {
    struct DenyReads;

    #[async_trait::async_trait]
    impl A2AAuthorizer for DenyReads {
        async fn authorize(
            &self,
            request: &A2AAuthorizationRequest<'_>,
        ) -> A2AAuthorizationDecision {
            if request.operation == A2AOperation::GetTask && request.principal.is_none() {
                return A2AAuthorizationDecision::Deny;
            }
            A2AAuthorizationDecision::Allow
        }
    }

    let fixture = Fixture::with_authorizer(DeterministicModelAdapter::new(), Arc::new(DenyReads));
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let delegation = delegation_id_for(&parent_run, 9, 0).expect("the delegation id derives");
    let record = AgentDelegationRecord {
        environments: Default::default(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        a2a_message_id: delegation.as_str().to_string(),
        deduplication_key: delegation.as_str().to_string(),
        delegation,
        goal: None,
        parent_task: AgentTaskId::new(PARENT_TASK).expect("task id should be valid"),
        parent_run: parent_run.clone(),
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        requested_skill: AgentCapabilityId::new(SKILL).expect("capability id should be valid"),
        resolved: AgentDelegationTarget::new(
            specialist(),
            AgentTaskDefinitionId::new(SPECIALIST_DEFINITION)
                .expect("definition id should be valid"),
        ),
        turn: 9,
        slot: 0,
        effect: effect_id_for(&parent_run, 9, 0).expect("the effect id derives"),
        call_id: AgentToolCallId::new("call-1").expect("call id should be valid"),
        input: AgentTaskContent::inline(json!({ "text": "hello" }))
            .expect("the input is inline-bounded"),
        result_schema: None,
        budget: None,
        granted_descendants: None,
        deadline: None,
        definition_revision: AgentRevisionNumber::new(1),
        settings_revision: AgentRevisionNumber::new(1),
        telemetry: AgentTelemetryContext::default(),
        created_at: AgentTimestampMillis::new(1),
    };
    let spec = AgentEffectSpec::idempotent(3).expect("the spec is valid");
    let intent = AgentRunEffect::new(
        &parent_run,
        record.turn,
        record.slot,
        AgentRunEffectRequest::A2aSend {
            delegation: Box::new(record.clone()),
        },
        &spec,
        AgentRevisionNumber::new(1),
        AgentTimestampMillis::new(1),
    )
    .expect("the intent builds");
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    let first = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the first send executes");
    let AgentA2aSendFinding::Sent { child_task, .. } = first else {
        panic!("the first send creates the child, got {first:?}");
    };

    // Age the create operation out of the child's deduplication window and
    // its decision ledger, exactly as the sibling test does.
    let child_scope =
        AgentTaskScope::new(tenant(), child_task.clone()).expect("the child scope is valid");
    let persistence_id = child_scope.persistence_id();
    let held = fixture
        .tasks
        .load(&persistence_id)
        .await
        .expect("the child state loads")
        .expect("the child exists");
    let mut encoded = serde_json::to_value(&held.state).expect("the state encodes");
    let log = encoded
        .get_mut("applied_operations")
        .expect("the operation log field exists");
    *log = json!([]);
    forget_decision_ledger(&mut encoded);
    let evicted: AgentTaskState = serde_json::from_value(encoded).expect("the state decodes");
    fixture
        .tasks
        .compare_and_set(&persistence_id, held.revision, evicted)
        .await
        .expect("the evicted state stores");

    // The replay meets `task-already-created`; the probe answers from the
    // durable snapshot despite the denied read, and the parent keeps its
    // child instead of recording a refusal beside a running task.
    let replay = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the aged-out replay executes");
    match replay {
        AgentA2aSendFinding::Sent {
            child_task: replayed,
            ..
        } => assert_eq!(replayed, child_task),
        other => panic!("the replay converges under the deployment's own probe, got {other:?}"),
    }
}

/// The fail-closed version matrix of specification 14.4: every half-formed
/// engagement of the collaboration extension refuses the send whole.
#[tokio::test]
async fn half_formed_collaboration_engagements_fail_closed() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    let delegation = wire_delegation_id(&fixture, 3);

    // An unserved extension version.
    let mut unserved = collaboration_message(&delegation, &delegation);
    unserved.extensions = Some(vec![format!("{AGENT_COLLABORATION_EXTENSION_PREFIX}v999")]);
    // The v1 declaration without the metadata object.
    let mut undeclared = collaboration_message(&delegation, &delegation);
    if let Some(metadata) = undeclared.metadata.as_mut() {
        metadata.remove(META_COLLABORATION);
    }
    // The metadata object without the declaration.
    let mut untagged = collaboration_message(&delegation, &delegation);
    untagged.extensions = None;
    // A foreign schema number inside a served envelope.
    let mut foreign = collaboration_message(&delegation, &delegation);
    if let Some(metadata) = foreign.metadata.as_mut() {
        if let Some(Value::Object(envelope)) = metadata.get_mut(META_COLLABORATION) {
            envelope.insert("schema".to_string(), json!(999));
        }
    }
    // An envelope that does not parse under schema version 1.
    let mut malformed = collaboration_message(&delegation, &delegation);
    if let Some(metadata) = malformed.metadata.as_mut() {
        metadata.insert(META_COLLABORATION.to_string(), json!({ "schema": 1 }));
    }

    for (label, message) in [
        ("unserved version", unserved),
        ("declaration without metadata", undeclared),
        ("metadata without declaration", untagged),
        ("foreign schema", foreign),
        ("malformed envelope", malformed),
    ] {
        let error = fixture
            .service
            .send_message(&params(), &send_request(message))
            .await
            .expect_err(label);
        assert!(
            matches!(error, RakkaAgentA2AError::Unsupported { .. }),
            "{label} should fail closed as unsupported, not {error}"
        );
    }
}

/// A task's own collaboration *echo*, round-tripped onto a send, is refused
/// for what it is rather than classified into whichever cluster it happens
/// to trip.
///
/// `io.rakka.collaboration` is one public key carrying two directions — the
/// inbound command envelope and the outbound projection echo — and
/// `team_echo` and `handoff_echo` key their identity on the very cluster
/// names the inbound parser discriminates on. Both are shipped surface, so
/// the parser gates on the `schema` every command declares and no echo does.
/// Otherwise the refusal a relay got back depended on the task's
/// collaboration history: add a terminated conversation to a handed-off task
/// and the same bytes changed branches.
#[tokio::test]
async fn a_projection_echo_replayed_as_a_command_is_refused_for_what_it_is() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    // The echo object `sync_agent_status` assembles for a task that was
    // handed off, took a board claim, and governed a conversation that
    // ended — every cluster discriminator present at once, no `schema`.
    let echo = json!({
        "handoff": "handoff-1",
        "handoff-status": "accepted",
        "handoff-target": "specialist",
        "team": "support",
        "team-claim": "team-claim-1",
        "team-claim-status": "accepted",
        "conversation-id": "standup",
        "conversation-status": "ended",
        "conversation-reason": "rounds-complete",
        "conversation-rounds": 1,
        "conversation-turns": 2,
    });
    let mut replayed = collaboration_message("echo-replay", "echo-replay");
    if let Some(metadata) = replayed.metadata.as_mut() {
        metadata.insert(META_COLLABORATION.to_string(), echo);
    }

    let error = fixture
        .service
        .send_message(&params(), &send_request(replayed))
        .await
        .expect_err("an echo is not a command");
    match error {
        RakkaAgentA2AError::Unsupported { reason, .. } => assert!(
            reason.contains("declares no schema version"),
            "the refusal names the real defect, not a cluster it tripped: {reason}"
        ),
        other => panic!("an echo replay should fail closed as unsupported, not {other}"),
    }
}

/// Forged parent bindings fail closed at the creation door: a depth that
/// does not agree with the presented lineage, and a parent run in a foreign
/// tenant, are both refused before anything durable records them — the
/// enforcement slices ceiling against these fields, so they are validated
/// where they enter, never trusted because a peer asserted them.
#[tokio::test]
async fn forged_parent_bindings_fail_closed_at_ingress() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    // A claimed depth with no chain behind it.
    let deep = wire_delegation_id(&fixture, 4);
    let mut incoherent = collaboration_message(&deep, &deep);
    if let Some(metadata) = incoherent.metadata.as_mut() {
        if let Some(Value::Object(envelope)) = metadata.get_mut(META_COLLABORATION) {
            envelope.insert("depth".to_string(), json!(4_000_000));
        }
    }

    // A parent run claimed in a tenant the child is not created in.
    let foreign = wire_delegation_id(&fixture, 5);
    let mut cross_tenant = collaboration_message(&foreign, &foreign);
    if let Some(metadata) = cross_tenant.metadata.as_mut() {
        if let Some(Value::Object(envelope)) = metadata.get_mut(META_COLLABORATION) {
            envelope.insert(
                "parent-run".to_string(),
                json!(format!("evil/{COORDINATOR}/{PARENT_TASK}-gen-1")),
            );
        }
    }

    for (label, message) in [
        ("incoherent depth", incoherent),
        ("cross-tenant parent run", cross_tenant),
    ] {
        let error = fixture
            .service
            .send_message(&params(), &send_request(message))
            .await
            .expect_err(label);
        match &error {
            RakkaAgentA2AError::Task(inner) => assert_eq!(
                inner.code(),
                "task-delegation-provenance-invalid",
                "{label} should refuse at the provenance door"
            ),
            other => panic!("{label} should refuse as a task error, got {other}"),
        }
    }
}

/// The unknown-optional compatibility of specification 14.4: an ordinary A2A
/// client that never engages the extension is untouched, and its child
/// carries no delegation provenance.
#[tokio::test]
async fn a_plain_client_send_is_untouched_by_the_collaboration_surface() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    let mut message = Message::new(
        Role::User,
        vec![Part {
            content: PartContent::Data(json!({ "text": "hello" })),
            filename: None,
            media_type: Some("application/json".to_string()),
            metadata: None,
        }],
    );
    message.message_id = "plain-1".to_string();
    // An unrelated extension URI and unrelated metadata are ignored, exactly
    // as any unknown optional metadata is.
    message.extensions = Some(vec!["urn:example:unrelated:v1".to_string()]);
    message.metadata = Some(
        [
            (
                META_AGENT_ID.to_string(),
                Value::String(SPECIALIST.to_string()),
            ),
            ("com.example.custom".to_string(), json!({ "free": "form" })),
        ]
        .into_iter()
        .collect(),
    );

    let task = fixture
        .service
        .send_message(&params(), &send_request(message))
        .await
        .expect("the plain send creates an ordinary task");
    assert!(task
        .metadata
        .as_ref()
        .is_none_or(|metadata| !metadata.contains_key(META_COLLABORATION)));

    let mut child = AgentTaskEntityStore::new(
        fixture.task_scope(&task.id),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    child
        .recover(fixture.now())
        .await
        .expect("the task should recover");
    let snapshot = child
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    assert!(snapshot.delegation.is_none());
}

/// The envelope carries logical credential-binding references at most, and
/// exactly those references — never resolved material — reach the child's
/// durable provenance.
#[tokio::test]
async fn credential_binding_references_survive_as_references_only() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    let delegation = wire_delegation_id(&fixture, 4);
    let mut message = collaboration_message(&delegation, &delegation);
    if let Some(metadata) = message.metadata.as_mut() {
        if let Some(Value::Object(envelope)) = metadata.get_mut(META_COLLABORATION) {
            envelope.insert(
                "credential-bindings".to_string(),
                json!(["translation-api-binding"]),
            );
            envelope.insert("capability-scopes".to_string(), json!(["translate"]));
        }
    }
    let task = fixture
        .service
        .send_message(&params(), &send_request(message))
        .await
        .expect("the send creates the child");

    let mut child = AgentTaskEntityStore::new(
        fixture.task_scope(&task.id),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    );
    child
        .recover(fixture.now())
        .await
        .expect("the task should recover");
    let snapshot = child
        .snapshot()
        .expect("the snapshot reads")
        .expect("the task exists");
    let provenance = snapshot.delegation.as_deref().expect("provenance recorded");
    assert_eq!(
        provenance
            .credential_bindings
            .iter()
            .map(|binding| binding.as_str().to_string())
            .collect::<Vec<_>>(),
        vec!["translation-api-binding".to_string()]
    );
    assert_eq!(provenance.capability_scopes.len(), 1);
}

/// The ancestor-agent chain rides the v1 envelope, parallel to the lineage:
/// present, it validates into typed provenance; empty, it is omitted from
/// the wire entirely — which is what keeps a root-level send parseable by a
/// strict receiver that predates the field.
#[tokio::test]
async fn ancestors_ride_the_wire_and_omit_when_empty() {
    use rakka_a2a::agents::{AgentCollaborationBudget, AgentCollaborationMetadata};

    let chained = AgentCollaborationMetadata {
        schema: AGENT_COLLABORATION_SCHEMA_VERSION,
        delegation: format!("delegation-{}", "c".repeat(64)),
        parent_task: PARENT_TASK.to_string(),
        parent_run: format!("{TENANT}/{COORDINATOR}/{PARENT_TASK}-gen-1"),
        goal: None,
        lineage: vec![format!("delegation-{}", "d".repeat(64))],
        ancestors: vec!["root-coordinator".to_string()],
        depth: 2,
        requested_skill: SKILL.to_string(),
        capability_scopes: Vec::new(),
        credential_bindings: Vec::new(),
        budget: Some(AgentCollaborationBudget {
            max_descendants: Some(0),
            ..Default::default()
        }),
        deadline: None,
        result_schema: None,
        environments: vec!["workspace-1".to_string()],
        knowledge_spaces: vec!["space-1".to_string()],
        read_capabilities: Vec::new(),
    };
    let wire = chained.to_value();
    assert_eq!(wire["ancestors"], json!(["root-coordinator"]));
    // The slice-4.6 scope fields ride the same posture as the ancestors:
    // present, they validate into typed provenance…
    assert_eq!(wire["environments"], json!(["workspace-1"]));
    assert_eq!(wire["knowledge-spaces"], json!(["space-1"]));
    assert_eq!(wire["budget"]["max-descendants"], json!(0));
    let provenance = chained
        .to_provenance()
        .expect("the chained envelope validates");
    assert_eq!(provenance.ancestors.len(), 1);
    assert_eq!(provenance.ancestors[0].as_str(), "root-coordinator");
    assert_eq!(provenance.environments.len(), 1);
    assert_eq!(
        provenance
            .knowledge_spaces
            .iter()
            .map(|space| space.as_str().to_string())
            .collect::<Vec<_>>(),
        vec!["space-1".to_string()]
    );
    assert_eq!(
        provenance
            .budget
            .expect("the narrowed budget arrives as the child's cap")
            .max_descendants,
        Some(0)
    );

    let rootward = AgentCollaborationMetadata {
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        environments: Vec::new(),
        knowledge_spaces: Vec::new(),
        ..chained
    };
    let wire = rootward.to_value();
    assert!(
        wire.get("ancestors").is_none(),
        "an empty ancestry is omitted, so a v1-strict receiver still parses \
         a root-level send"
    );
    // …and absent, they are omitted from the wire entirely, so a scope-free
    // send stays parseable by a strict receiver that predates the fields —
    // while a send carrying a grant fails closed on such a receiver rather
    // than having the grant silently dropped.
    assert!(wire.get("environments").is_none());
    assert!(wire.get("knowledge-spaces").is_none());

    // The decode side of the same omission: wire JSON with no `ancestors`
    // key — a pre-4.4 sender — parses into an empty chain and validates
    // into provenance with an empty chain.
    let decoded: AgentCollaborationMetadata =
        serde_json::from_value(wire).expect("a wire envelope without the key decodes");
    assert!(decoded.ancestors.is_empty());
    let provenance = decoded
        .to_provenance()
        .expect("the rootward envelope validates");
    assert!(provenance.ancestors.is_empty());
}

/// An ancestry that disagrees with the presented lineage fails closed at the
/// creation door: the ceilings and the cycle check read these fields as
/// validated inputs, so a gap a peer could hide an ancestor in never becomes
/// durable provenance.
#[tokio::test]
async fn a_forged_ancestry_fails_closed_at_ingress() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;

    let delegation = wire_delegation_id(&fixture, 6);
    let lineage_entry = wire_delegation_id(&fixture, 7);
    let mut forged = collaboration_message(&delegation, &delegation);
    if let Some(metadata) = forged.metadata.as_mut() {
        if let Some(Value::Object(envelope)) = metadata.get_mut(META_COLLABORATION) {
            envelope.insert(
                "lineage".to_string(),
                json!([lineage_entry, wire_delegation_id(&fixture, 8)]),
            );
            envelope.insert("depth".to_string(), json!(3));
            // Two lineage entries, one claimed agent.
            envelope.insert("ancestors".to_string(), json!(["root-coordinator"]));
        }
    }
    let error = fixture
        .service
        .send_message(&params(), &send_request(forged))
        .await
        .expect_err("the forged ancestry refuses");
    match &error {
        RakkaAgentA2AError::Task(inner) => assert_eq!(
            inner.code(),
            "task-delegation-provenance-invalid",
            "the ancestry refuses at the provenance door"
        ),
        other => panic!("the forged ancestry should refuse as a task error, got {other}"),
    }
}

/// The bytes both collaboration envelopes had before read capabilities
/// existed, captured at `86cf087` and never to be edited: a record that
/// delegates no read capability must put today's envelope on the wire, so a
/// receiver that predates the field still parses it.
///
/// The records are decoded from JSON rather than built from struct literals,
/// so this pin needs no edit when a record gains a field.
#[test]
fn the_collaboration_envelopes_keep_their_bytes_without_read_capabilities() {
    use rakka_a2a::agents::{AgentCollaborationMetadata, AgentHandoffCollaborationMetadata};

    const DELEGATION_ENVELOPE_86CF087: &str = r#"{"schema":1,"delegation":"delegation-cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","parent-task":"goal-root","parent-run":"acme/support/run-1","goal":null,"lineage":[],"depth":1,"requested-skill":"billing.refund","capability-scopes":[],"credential-bindings":[],"budget":null,"deadline":null,"result-schema":null,"knowledge-spaces":["support-kb"]}"#;
    const HANDOFF_ENVELOPE_86CF087: &str = r#"{"schema":1,"handoff":"handoff-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source-agent":"support","source-run":"run-1","source-generation":1,"target-agent":"billing","target-task-definition":"refund","result-schema":null,"reason":"needs billing authority","policy-revision":1,"knowledge-spaces":["support-kb"]}"#;

    let delegation = format!("delegation-{}", "c".repeat(64));
    let record: AgentDelegationRecord = serde_json::from_value(json!({
        "delegation": delegation,
        "goal": null,
        "parent_task": "goal-root",
        "parent_run": "acme/support/run-1",
        "lineage": [],
        "depth": 1,
        "requested_skill": "billing.refund",
        "resolved": {
            "agent": "billing",
            "endpoint": null,
            "task_definition": "refund",
            "capability_scopes": [],
            "credential_bindings": [],
            "result_schema": null,
            "compatibility": null,
            "knowledge_spaces": ["support-kb"]
        },
        "a2a_message_id": delegation,
        "deduplication_key": delegation,
        "turn": 1,
        "slot": 0,
        "effect": "effect-1",
        "call_id": "call-1",
        "input": { "inline": { "text": "hello" } },
        "result_schema": null,
        "budget": null,
        "granted_descendants": 3,
        "deadline": null,
        "knowledge_spaces": ["support-kb"],
        "definition_revision": 1,
        "settings_revision": 1,
        "created_at": 1
    }))
    .expect("the earlier delegation record decodes");
    assert_eq!(
        serde_json::to_string(&AgentCollaborationMetadata::from_record(&record))
            .expect("the envelope encodes"),
        DELEGATION_ENVELOPE_86CF087
    );

    let handoff = format!("handoff-{}", "a".repeat(64));
    let record: rakka_agent::AgentHandoffRecord = serde_json::from_value(json!({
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
            "knowledge_spaces": ["support-kb"]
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
    .expect("the earlier handoff record decodes");
    assert_eq!(
        serde_json::to_string(&AgentHandoffCollaborationMetadata::from_record(&record))
            .expect("the envelope encodes"),
        HANDOFF_ENVELOPE_86CF087
    );
}

// ---------------------------------------------------------------------------
// Issue #69: read capabilities ride the collaboration envelope beside
// knowledge spaces, under the wire name `read-capabilities`.
// ---------------------------------------------------------------------------

/// A delegation record that delegates the given read capabilities, decoded
/// from JSON so the test names only what it is about.
fn record_delegating_reads(read: &[&str]) -> AgentDelegationRecord {
    let delegation = format!("delegation-{}", "c".repeat(64));
    serde_json::from_value(json!({
        "delegation": delegation,
        "goal": null,
        "parent_task": "goal-root",
        "parent_run": "acme/support/run-1",
        "lineage": [],
        "depth": 1,
        "requested_skill": "billing.refund",
        "resolved": {
            "agent": "billing",
            "endpoint": null,
            "task_definition": "refund",
            "capability_scopes": [],
            "credential_bindings": [],
            "result_schema": null,
            "compatibility": null,
            "read_capabilities": ["claims.read.a", "claims.read.b"]
        },
        "a2a_message_id": delegation,
        "deduplication_key": delegation,
        "turn": 1,
        "slot": 0,
        "effect": "effect-1",
        "call_id": "call-1",
        "input": { "inline": { "text": "hello" } },
        "result_schema": null,
        "budget": null,
        "granted_descendants": null,
        "deadline": null,
        "read_capabilities": read,
        "definition_revision": 1,
        "settings_revision": 1,
        "created_at": 1
    }))
    .expect("the delegation record decodes")
}

/// The record's set — the catalog's statement already narrowed by the
/// parent's grant, not the statement itself — crosses the wire and validates
/// into the child's provenance.
#[test]
fn read_capabilities_cross_from_the_record_to_the_provenance() {
    use rakka_a2a::agents::AgentCollaborationMetadata;

    let envelope =
        AgentCollaborationMetadata::from_record(&record_delegating_reads(&["claims.read.a"]));
    let wire = envelope.to_value();
    assert_eq!(wire["read-capabilities"], json!(["claims.read.a"]));

    let received: AgentCollaborationMetadata =
        serde_json::from_value(wire).expect("the envelope decodes");
    let provenance = received.to_provenance().expect("the envelope validates");
    assert_eq!(
        provenance
            .read_capabilities
            .iter()
            .map(|capability| capability.as_str())
            .collect::<Vec<_>>(),
        vec!["claims.read.a"]
    );

    // A record that delegates none puts no key on the wire.
    let none = AgentCollaborationMetadata::from_record(&record_delegating_reads(&[]));
    assert!(none.to_value().get("read-capabilities").is_none());
    assert!(none
        .to_provenance()
        .expect("the envelope validates")
        .read_capabilities
        .is_empty());
}

/// A read capability that cannot be a capability id fails the whole send at
/// the receiving surface, as an invalid knowledge space does: a grant is
/// never partly honored.
#[test]
fn an_invalid_read_capability_id_fails_the_send() {
    use rakka_a2a::agents::AgentCollaborationMetadata;

    let mut envelope =
        AgentCollaborationMetadata::from_record(&record_delegating_reads(&["claims.read.a"]));
    envelope
        .to_provenance()
        .expect("the valid envelope validates");
    envelope.read_capabilities.push(String::new());
    assert!(envelope.to_provenance().is_err());
}

/// A receiver on the binary before the field refuses a send that carries
/// read capabilities, because the envelope refuses unknown fields. The grant
/// is refused in transit, never silently dropped.
#[test]
fn an_envelope_carrying_read_capabilities_is_refused_by_the_earlier_shape() {
    use rakka_a2a::agents::{
        AgentCollaborationBudget, AgentCollaborationMetadata, AgentCollaborationSchemaRef,
    };

    /// `AgentCollaborationMetadata` as it stood at `86cf087`.
    #[derive(Debug, serde::Deserialize)]
    #[serde(rename_all = "kebab-case", deny_unknown_fields)]
    #[allow(dead_code)]
    struct AgentCollaborationMetadata86cf087 {
        schema: u32,
        delegation: String,
        parent_task: String,
        parent_run: String,
        #[serde(default)]
        goal: Option<String>,
        #[serde(default)]
        lineage: Vec<String>,
        #[serde(default)]
        ancestors: Vec<String>,
        depth: u32,
        requested_skill: String,
        #[serde(default)]
        capability_scopes: Vec<String>,
        #[serde(default)]
        credential_bindings: Vec<String>,
        #[serde(default)]
        budget: Option<AgentCollaborationBudget>,
        #[serde(default)]
        deadline: Option<u64>,
        #[serde(default)]
        result_schema: Option<AgentCollaborationSchemaRef>,
        #[serde(default)]
        environments: Vec<String>,
        #[serde(default)]
        knowledge_spaces: Vec<String>,
    }

    let without = AgentCollaborationMetadata::from_record(&record_delegating_reads(&[]));
    serde_json::from_value::<AgentCollaborationMetadata86cf087>(without.to_value())
        .expect("a send carrying no read capability is one the earlier shape reads");

    let with =
        AgentCollaborationMetadata::from_record(&record_delegating_reads(&["claims.read.a"]));
    let error = serde_json::from_value::<AgentCollaborationMetadata86cf087>(with.to_value())
        .expect_err("the earlier shape refuses a send carrying read capabilities");
    assert!(
        error.to_string().contains("read-capabilities"),
        "the refusal names the field it does not know: {error}"
    );
}

/// Issue #277: the child's create commits and its settle pass fails on the
/// task history sink. A retried send now runs the child's settle pass again
/// and fails the same way while the sink is down, so the executor answers
/// from durable state instead: within the effect's three attempts, with the
/// sink down throughout, the send answers `Sent` naming the child it created.
#[tokio::test]
async fn a_delegation_send_converges_while_the_task_history_sink_is_down() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    let record = delegation_record(&parent_run, 0, &key);
    let intent = send_intent(&parent_run, &record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    fixture.history_down(true);
    let mut failed = Vec::new();
    let mut finding = None;
    for _ in 0..3 {
        match executor.execute(&parent_run, &intent, &record, None).await {
            Ok(found) => {
                finding = Some(found);
                break;
            }
            Err(error) => failed.push(error),
        }
    }
    let Some(AgentA2aSendFinding::Sent { child_task, .. }) = finding else {
        panic!("the send converges within its attempts, got {finding:?} after {failed:?}");
    };

    let child_scope =
        AgentTaskScope::new(tenant(), child_task.clone()).expect("the child scope is valid");
    let held = fixture
        .tasks
        .load(&child_scope.persistence_id())
        .await
        .expect("the child state loads")
        .expect("the child exists");
    let provenance = held
        .state
        .task()
        .expect("the child is created")
        .delegation
        .as_deref()
        .expect("the child records its delegation")
        .delegation
        .clone();
    assert_eq!(provenance, record.delegation);
}

/// An ambiguous send that created nothing stays a retryable attempt with its
/// original error, and the re-send creates the child.
#[tokio::test]
async fn an_ambiguous_send_that_created_nothing_stays_retryable() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    let record = delegation_record(&parent_run, 0, &key);
    let intent = send_intent(&parent_run, &record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    // The owner is lost before the child's create reaches the store.
    fixture.tasks.crash_at(1, CrashPoint::BeforeWrite);
    let error = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect_err("the send's outcome is unknown");
    fixture.tasks.assert_crash_fired(1, CrashPoint::BeforeWrite);
    match error {
        AgentDispatchError::Invocation { code, .. } => assert_eq!(code, "store-error"),
        other => panic!("the attempt stays retryable, got {other:?}"),
    }

    fixture.tasks.survive();
    let finding = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the re-send executes");
    assert!(
        matches!(finding, AgentA2aSendFinding::Sent { .. }),
        "the re-send creates the child, got {finding:?}"
    );
}

/// Issue #307: a delegated child whose assignee's agent read fails commits
/// nothing, and the task error that says so is retried, not settled as a
/// refusal. Every attempt while the read fails is retryable and writes no
/// task; once the read passes, the re-send creates the child.
#[tokio::test]
async fn a_delegation_send_whose_child_agent_read_fails_retries_and_creates_the_child() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    let record = delegation_record(&parent_run, 0, &key);
    let intent = send_intent(&parent_run, &record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    fixture.agent_reads_fail(&specialist(), true);
    fixture.tasks.reset_writes();
    for attempt in 1..=3 {
        let answer = executor.execute(&parent_run, &intent, &record, None).await;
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
        "a failed agent read creates nothing"
    );

    fixture.agent_reads_fail(&specialist(), false);
    let finding = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the re-send executes");
    let AgentA2aSendFinding::Sent { child_task, .. } = finding else {
        panic!("the re-send creates the child, got {finding:?}");
    };
    let child_scope = AgentTaskScope::new(tenant(), child_task).expect("the child scope is valid");
    let held = fixture
        .tasks
        .load(&child_scope.persistence_id())
        .await
        .expect("the child state loads")
        .expect("the child exists");
    assert_eq!(
        held.state
            .task()
            .expect("the child is created")
            .delegation
            .as_deref()
            .map(|provenance| provenance.delegation.clone()),
        Some(record.delegation.clone())
    );
}

/// A delegation whose earlier attempt created the child, and whose re-send
/// then meets a failing agent read, converges on the child it created: the
/// executor reads the child at the send's derived address before it falls
/// back to the error's own reading (issue #307's review focus). The child is
/// created while its assignee is not instantiated yet, so it still awaits an
/// assignment, and the re-send's settle pass reads the assignee's admission
/// state, which fails.
#[tokio::test]
async fn a_delegation_whose_child_exists_converges_through_a_failing_agent_read() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    let record = delegation_record(&parent_run, 0, &key);
    let intent = send_intent(&parent_run, &record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    let first = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the first send executes");
    assert!(
        matches!(first, AgentA2aSendFinding::Sent { .. }),
        "the child is created awaiting its assignee, got {first:?}"
    );

    fixture.agent_reads_fail(&specialist(), true);
    let finding = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the re-send executes");
    let AgentA2aSendFinding::Sent { child_task, .. } = finding else {
        panic!("the re-send converges on the child it created, got {finding:?}");
    };
    let child_scope = AgentTaskScope::new(tenant(), child_task).expect("the child scope is valid");
    let held = fixture
        .tasks
        .load(&child_scope.persistence_id())
        .await
        .expect("the child state loads")
        .expect("the child exists");
    assert_eq!(
        held.state
            .task()
            .expect("the child is created")
            .delegation
            .as_deref()
            .map(|provenance| provenance.delegation.clone()),
        Some(record.delegation.clone())
    );
}

/// The review of issue #277: a first send whose child's create commits and
/// whose settle pass then meets a history-sequence conflict. The stale
/// re-check used to answer that send `Duplicate`; it now returns the
/// conflict, which is no store error. The executor reads the child before it
/// settles a refusal, so the send converges on the child it created instead
/// of refusing the delegation beside it.
#[tokio::test]
async fn a_delegation_send_whose_child_meets_a_history_conflict_converges() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    let record = delegation_record(&parent_run, 0, &key);
    let intent = send_intent(&parent_run, &record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    fixture.history_conflicting(true);
    let finding = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the send executes");
    let AgentA2aSendFinding::Sent { child_task, .. } = finding else {
        panic!("the send converges on its child, got {finding:?}");
    };
    let child_scope = AgentTaskScope::new(tenant(), child_task).expect("the child scope is valid");
    let held = fixture
        .tasks
        .load(&child_scope.persistence_id())
        .await
        .expect("the child state loads")
        .expect("the child exists");
    assert_eq!(
        held.state
            .task()
            .expect("the child is created")
            .delegation
            .as_deref()
            .map(|provenance| provenance.delegation.clone()),
        Some(record.delegation.clone())
    );
}

/// A definitive refusal with no child behind it is still a refusal: the
/// read the executor makes first finds nothing, so the refusal stands.
#[tokio::test]
async fn a_definitive_refusal_with_no_child_stays_refused() {
    let fixture = Fixture::new(DeterministicModelAdapter::new());
    // A terminated assignee's creation is refused before anything commits
    // (issue #231).
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    fixture.terminate(&specialist()).await;
    let parent_run = fixture.run_scope(&coordinator(), PARENT_TASK);
    let key = delegation_id_for(&parent_run, 9, 0)
        .expect("the delegation id derives")
        .into_string();
    let record = delegation_record(&parent_run, 0, &key);
    let intent = send_intent(&parent_run, &record);
    let executor = A2AAgentDelegationSendExecutor::new(fixture.service.clone());

    let finding = executor
        .execute(&parent_run, &intent, &record, None)
        .await
        .expect("the send executes");
    match finding {
        AgentA2aSendFinding::Refused { code, .. } => assert_eq!(code, "agent-terminated"),
        other => panic!("the refusal stands, got {other:?}"),
    }
}

/// The code the work-gate tests hold under.
const HOLD: &str = "monthly-allowance";

/// The coordinator delegates the translation and waits on the child in the
/// same turn, so it can finish only once that child has run and reported.
fn delegating_and_awaiting_turn() -> AgentModelTurn {
    delegating_turn().with_tool_call(
        AgentToolCallRequest::new(
            AgentToolCallId::new("await-1").expect("call id should be valid"),
            AgentToolId::new(FAN_IN_TOOL).expect("tool id should be valid"),
            json!({}),
        )
        .expect("the tool call is bounded"),
    )
}

/// A plain A2A send addressed to `agent`, with no collaboration extension.
fn plain_message(message_id: &str, agent: &str) -> Message {
    let mut message = Message::new(
        Role::User,
        vec![Part {
            content: PartContent::Data(json!({ "text": "hello" })),
            filename: None,
            media_type: Some("application/json".to_string()),
            metadata: None,
        }],
    );
    message.message_id = message_id.to_string();
    message.metadata = Some(
        [(META_AGENT_ID.to_string(), Value::String(agent.to_string()))]
            .into_iter()
            .collect(),
    );
    message
}

/// The parent run's one delegation cell.
fn only_cell(state: &AgentRunState) -> &AgentDelegationCell {
    let loop_state = state.loop_state().expect("the parent loop state exists");
    assert_eq!(loop_state.delegation_count(), 1);
    loop_state
        .delegations()
        .values()
        .next()
        .expect("the cell exists")
}

/// The child a settled cell names.
fn created_child(cell: &AgentDelegationCell) -> AgentTaskId {
    let AgentDelegationStatus::ChildCreated { child_task, .. } = &cell.status else {
        panic!(
            "the delegation should settle child-created, not {:?}",
            cell.status
        );
    };
    child_task.clone()
}

/// Asserts the gate was asked about `child` and every request about it was
/// delegated work for the specialist.
fn assert_asked_as_delegated_child(gate: &ScriptedWorkGate, child: &AgentTaskScope) {
    let requests: Vec<_> = gate
        .requests()
        .into_iter()
        .filter(|request| request.task == *child)
        .collect();
    assert!(!requests.is_empty(), "the gate was asked about the child");
    for request in &requests {
        assert_eq!(request.origin, AgentWorkOrigin::DelegatedChild);
        assert_eq!(request.agent, specialist());
    }
}

/// The host's proof 3 (issue #305): with root work held, a delegated child,
/// asked with origin `DelegatedChild` and answered "start", starts, and the
/// parent waiting on it finishes. The A2A delegation executor creates the
/// child through the service's own task store, so the service is what asks.
/// A fresh plain send to the coordinator is still held, while the child runs
/// and after the parent has finished.
#[tokio::test]
async fn a_delegated_child_starts_while_root_work_is_held() {
    let gate = ScriptedWorkGate::starting();
    let fixture = Fixture::with_work_gate(
        DeterministicModelAdapter::new()
            .with_turn(delegating_and_awaiting_turn())
            .with_turn(proposing_turn("translation", "bonjour"))
            .with_turn(proposing_turn("answer", "delegated and resolved")),
        gate.clone(),
    );
    fixture
        .instantiate(&coordinator(), "coordinator-v1", COORDINATOR_DEFINITION)
        .await;
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    fixture.create_parent().await;
    let first = gate.requests();
    assert_eq!(first[0].task, fixture.task_scope(PARENT_TASK));
    assert_eq!(first[0].origin, AgentWorkOrigin::Root);

    // Root work is held from here on; delegated children still start.
    gate.answer(ScriptedWorkAnswer::Hold(HOLD.to_string()));
    gate.answer_for(
        AgentWorkOrigin::DelegatedChild,
        ScriptedWorkAnswer::Start(AgentBudgetCeilings::unbounded()),
    );

    // The coordinator delegates and waits on its child.
    fixture.pump(&coordinator(), PARENT_TASK).await;
    let state = fixture.parent_run_state().await;
    let child_task = created_child(only_cell(&state));
    assert_eq!(
        state.loop_state().map(|loop_state| loop_state.phase()),
        Some(AgentLoopPhase::AwaitingChildren)
    );
    assert_asked_as_delegated_child(&gate, &fixture.task_scope(child_task.as_str()));

    // While the child is assigned and running, a fresh plain send to the
    // coordinator is still held (issue #314): a running child opens no door
    // for root work.
    let running = fixture.snapshot(child_task.as_str()).await;
    assert_eq!(
        running.assignment_generation.get(),
        1,
        "the child is assigned"
    );
    assert!(!running.status.is_terminal(), "the child is still running");
    let plain = fixture
        .service
        .send_message(
            &params(),
            &send_request(plain_message("plain-held-0", COORDINATOR)),
        )
        .await
        .expect("a held send still creates its task");
    let held = fixture.snapshot(&plain.id).await;
    assert_eq!(held.assignment_generation.get(), 0);
    assert_eq!(
        held.last_refusal.map(|refusal| refusal.reason),
        Some(AgentAssignmentRefusalReason::WorkHeld),
        "root work is held while the child runs"
    );

    // The child runs under the specialist; its settle pass carries its
    // report to the parent.
    fixture.pump(&specialist(), child_task.as_str()).await;
    fixture.settle(child_task.as_str()).await;
    let child = fixture.snapshot(child_task.as_str()).await;
    assert_eq!(child.status, AgentTaskStatus::Completed);
    assert_eq!(child.assignment_generation.get(), 1);
    assert!(child.last_refusal.is_none());

    // The parent resumes on its child's report and finishes.
    fixture.pump(&coordinator(), PARENT_TASK).await;
    let state = fixture.parent_run_state().await;
    assert_eq!(state.status(), Some(AgentRunStatus::Completed));
    assert_eq!(
        only_cell(&state)
            .result
            .as_ref()
            .map(|result| result.status),
        Some(AgentTaskStatus::Completed),
        "the parent finished on its child's report"
    );
    assert_eq!(
        fixture.snapshot(PARENT_TASK).await.status,
        AgentTaskStatus::Completed
    );

    // Root work is still held: a fresh plain send to the coordinator creates
    // its task, and holds it.
    let plain = fixture
        .service
        .send_message(
            &params(),
            &send_request(plain_message("plain-held-1", COORDINATOR)),
        )
        .await
        .expect("a held send still creates its task");
    let held = fixture.snapshot(&plain.id).await;
    assert_eq!(held.status, AgentTaskStatus::Created);
    assert_eq!(held.assignment_generation.get(), 0);
    let refusal = held.last_refusal.expect("the hold is on record");
    assert_eq!(refusal.agent, coordinator());
    assert_eq!(refusal.reason, AgentAssignmentRefusalReason::WorkHeld);
    assert_eq!(refusal.detail, HOLD);
    let plain_scope = fixture.task_scope(&plain.id);
    assert!(gate
        .requests()
        .iter()
        .any(|request| request.task == plain_scope
            && request.agent == coordinator()
            && request.origin == AgentWorkOrigin::Root));
}

/// Review Focus 3 of issue #305: a gate that holds a delegated child holds it
/// like root work, and the parent's delegation does not fail. The send still
/// creates the child, held `work-held` with nothing assigned, so the parent's
/// cell settles child-created and the parent keeps waiting on it: neither
/// failed nor ended.
#[tokio::test]
async fn a_held_delegated_child_leaves_its_parents_delegation_open() {
    let gate = ScriptedWorkGate::starting();
    let fixture = Fixture::with_work_gate(
        DeterministicModelAdapter::new().with_turn(delegating_and_awaiting_turn()),
        gate.clone(),
    );
    fixture
        .instantiate(&coordinator(), "coordinator-v1", COORDINATOR_DEFINITION)
        .await;
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    fixture.create_parent().await;
    gate.answer_for(
        AgentWorkOrigin::DelegatedChild,
        ScriptedWorkAnswer::Hold(HOLD.to_string()),
    );

    fixture.pump(&coordinator(), PARENT_TASK).await;
    let child_task = created_child(only_cell(&fixture.parent_run_state().await));

    // The child's own settle passes ask again, and it stays held.
    fixture.settle(child_task.as_str()).await;
    fixture.settle(child_task.as_str()).await;
    let child = fixture.snapshot(child_task.as_str()).await;
    assert_eq!(child.status, AgentTaskStatus::Created);
    assert!(child.assignment.is_none(), "nothing is assigned");
    assert_eq!(
        child.assignment_generation.get(),
        0,
        "no generation is spent"
    );
    let refusal = child.last_refusal.expect("the hold is on record");
    assert_eq!(refusal.agent, specialist());
    assert_eq!(refusal.reason, AgentAssignmentRefusalReason::WorkHeld);
    assert_eq!(refusal.detail, HOLD);
    assert_asked_as_delegated_child(&gate, &fixture.task_scope(child_task.as_str()));

    // The parent's delegation is open: settled on the child it created, not
    // failed, with no report yet, and the parent still waits on it.
    let state = fixture.parent_run_state().await;
    let cell = only_cell(&state);
    assert!(
        matches!(cell.status, AgentDelegationStatus::ChildCreated { .. }),
        "the delegation did not fail: {:?}",
        cell.status
    );
    assert!(cell.result.is_none(), "the held child reported nothing");
    assert_eq!(state.status(), Some(AgentRunStatus::Running));
    assert_eq!(
        state.loop_state().map(|loop_state| loop_state.phase()),
        Some(AgentLoopPhase::AwaitingChildren)
    );
    assert!(!fixture.snapshot(PARENT_TASK).await.status.is_terminal());
}

/// Issue #305's fault path across A2A: a gate that cannot answer while the
/// coordinator delegates fails nothing. The child's creation commits
/// undecided, with nothing assigned and nothing refused, so the parent's
/// cell settles child-created; a settle pass during the fault decides
/// nothing, the first one after the gate answers "start" assigns the child,
/// and the parent waiting on it finishes.
#[tokio::test]
async fn a_delegation_during_a_gate_fault_creates_its_child_and_starts_it_later() {
    let gate = ScriptedWorkGate::starting();
    let fixture = Fixture::with_work_gate(
        DeterministicModelAdapter::new()
            .with_turn(delegating_and_awaiting_turn())
            .with_turn(proposing_turn("translation", "bonjour"))
            .with_turn(proposing_turn("answer", "delegated and resolved")),
        gate.clone(),
    );
    fixture
        .instantiate(&coordinator(), "coordinator-v1", COORDINATOR_DEFINITION)
        .await;
    fixture
        .instantiate(&specialist(), "translator-v1", SPECIALIST_DEFINITION)
        .await;
    fixture.create_parent().await;
    gate.answer(ScriptedWorkAnswer::Fail(
        "the gate is unreachable".to_string(),
    ));

    fixture.pump(&coordinator(), PARENT_TASK).await;
    let state = fixture.parent_run_state().await;
    let child_task = created_child(only_cell(&state));
    assert_eq!(state.status(), Some(AgentRunStatus::Running));
    assert_eq!(
        state.loop_state().map(|loop_state| loop_state.phase()),
        Some(AgentLoopPhase::AwaitingChildren)
    );
    let child = fixture.snapshot(child_task.as_str()).await;
    assert_eq!(child.status, AgentTaskStatus::Created);
    assert!(child.assignment.is_none(), "the decision was skipped");
    assert_eq!(child.assignment_generation.get(), 0);
    assert!(child.last_refusal.is_none(), "a fault records no refusal");
    assert_asked_as_delegated_child(&gate, &fixture.task_scope(child_task.as_str()));

    // A settle pass while the gate still faults asks again and decides
    // nothing.
    let asked = gate.calls();
    fixture.settle(child_task.as_str()).await;
    assert!(gate.calls() > asked, "the settle pass asked the gate");
    let child = fixture.snapshot(child_task.as_str()).await;
    assert_eq!(child.assignment_generation.get(), 0);
    assert!(child.last_refusal.is_none());

    // The gate answers again, and the first settle pass decides the child.
    gate.answer(ScriptedWorkAnswer::Start(AgentBudgetCeilings::unbounded()));
    fixture.settle(child_task.as_str()).await;
    let child = fixture.snapshot(child_task.as_str()).await;
    assert_eq!(
        child.assignment_generation.get(),
        1,
        "the child is assigned"
    );
    assert!(child.assignment.is_some());

    // The child runs and reports, and the parent finishes.
    fixture.pump(&specialist(), child_task.as_str()).await;
    fixture.settle(child_task.as_str()).await;
    assert_eq!(
        fixture.snapshot(child_task.as_str()).await.status,
        AgentTaskStatus::Completed
    );
    fixture.pump(&coordinator(), PARENT_TASK).await;
    assert_eq!(
        fixture.parent_run_state().await.status(),
        Some(AgentRunStatus::Completed)
    );
    assert_eq!(
        fixture.snapshot(PARENT_TASK).await.status,
        AgentTaskStatus::Completed
    );
}
