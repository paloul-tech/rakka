//! Bounded task state, and history behind authorized cursors.
//!
//! Specification: section 9.6; scenario 55 of section 18. The materialized state
//! a task transitions on must stay inside its configured limits however long the
//! task runs, while the history and content it accumulates remain available only
//! through bounded cursors and immutable artifact references.
//!
//! The two halves are tested together, because they are one claim: the state
//! stays bounded *because* the history left it, and the history is not lost
//! *because* it is durable somewhere else.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{
    sweep_crash_points, CrashingStateStore, InProcessExchangeTransport,
    InProcessTaskEntityTransport, RunAcceptanceProbe, RunAcceptanceProbeState,
};
use rakka_agent::{
    drive_pending_exchanges, AgentAssignmentGeneration, AgentAuthorityEnvelope, AgentDefinition,
    AgentDefinitionId, AgentEntityAddress, AgentEntityClass, AgentEntityCommand, AgentEntityState,
    AgentEntityStore, AgentExchangeEnvelope, AgentExchangeHost, AgentExchangeKind,
    AgentExchangePayload, AgentExchangeRouter, AgentId, AgentOperationId, AgentOperationKind,
    AgentRevisionNumber, AgentRevisionProvenance, AgentRunScope, AgentSchemaId, AgentSchemaPolicy,
    AgentSchemaRef, AgentScope, AgentSettings, AgentTaskContent, AgentTaskCreation,
    AgentTaskDefinition, AgentTaskDefinitionId, AgentTaskDependencyDeclaration,
    AgentTaskDependencyOutcome, AgentTaskEntityCommand, AgentTaskEntityStore,
    AgentTaskHistoryCursor, AgentTaskHistoryEntry, AgentTaskHistoryKind, AgentTaskHistoryStore,
    AgentTaskId, AgentTaskLimits, AgentTaskResultCheck, AgentTaskResultProposal,
    AgentTaskResultRule, AgentTaskRuleId, AgentTaskScope, AgentTaskState, AgentTaskStatus,
    InMemoryAgentTaskHistoryStore, TenantId, AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH,
    AGENT_TASK_HISTORY_MAX_PAGE_SIZE, AGENT_TASK_INLINE_CONTENT_MAX_BYTES,
    AGENT_TASK_MATERIALIZED_MAX_BYTES, AGENT_TASK_MAX_DEPENDENCIES,
    AGENT_TASK_MAX_HISTORY_PER_TRANSITION, AGENT_TASK_PENDING_HISTORY_CAPACITY,
    AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE, AGENT_TASK_RULE_ONE_OF_MAX_VALUES,
    AGENT_TASK_RULE_POINTER_MAX_LENGTH, AGENT_TASK_RULE_VALUE_MAX_LENGTH,
    AGENT_TASK_STATE_GROWTH_RESERVE_BYTES,
};
use rakka_agent_workflow::{
    AgentAttributes, AgentAuditEventId, AgentCausationId, AgentCorrelationId, AgentTimestampMillis,
    ArtifactKind, ArtifactRef, PrincipalRef, RedactionStatus,
};
use rakka_persistence::{DurableStateStore, InMemoryDurableStateStore};

mod common;

type TaskStore = CrashingStateStore<AgentTaskState>;
type AgentStore = InMemoryDurableStateStore<AgentEntityState>;
type RunStore = InMemoryDurableStateStore<RunAcceptanceProbeState>;

const TENANT: &str = "acme";
const AGENT: &str = "support-agent";
const TASK: &str = "ticket-1";
const TASK_DEFINITION: &str = "resolve-ticket";

/// The task tolerates many rejections, so the run can churn against it long
/// enough for an unbounded state to show itself.
const MAX_REJECTIONS: u32 = 12;

fn tenant() -> TenantId {
    TenantId::new(TENANT)
}

fn agent_id() -> AgentId {
    AgentId::new(AGENT).expect("agent id should be valid")
}

fn task_scope() -> AgentTaskScope {
    AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(TASK).expect("task id should be valid"),
    )
    .expect("task scope should be valid")
}

fn run_scope() -> AgentRunScope {
    let run =
        rakka_agent::run_id_for_assignment(task_scope().task(), AgentAssignmentGeneration::new(1))
            .expect("the run id should be derivable");
    AgentRunScope::new(tenant(), agent_id(), run).expect("run scope should be valid")
}

fn schema(id: &str) -> AgentSchemaRef {
    AgentSchemaRef::new(
        AgentSchemaId::new(id).expect("schema id should be valid"),
        AgentRevisionNumber::INITIAL,
    )
}

fn task_definition() -> AgentTaskDefinition {
    AgentTaskDefinition::new(
        AgentTaskDefinitionId::new(TASK_DEFINITION).expect("task definition id should be valid"),
        "Resolve one customer support ticket.",
        schema("ticket-input"),
        schema("ticket-result"),
    )
    .expect("task definition should be valid")
    .with_limits(AgentTaskLimits::new().with_max_result_rejections(MAX_REJECTIONS))
    .with_result_rule(AgentTaskResultRule::new(
        AgentTaskRuleId::new("answer-present").expect("rule id should be valid"),
        AgentTaskResultCheck::NonEmptyString {
            pointer: "/answer".to_string(),
        },
    ))
}

fn provenance(at: u64) -> AgentRevisionProvenance {
    AgentRevisionProvenance {
        principal: PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "ingress".to_string(),
            display_name: None,
        },
        accepted_at: AgentTimestampMillis::new(at),
        causation_id: AgentCausationId::new(format!("cause-{at}")),
        audit_ref: AgentAuditEventId::new(format!("audit-{at}")),
    }
}

/// An immutable reference to application-owned content: a digest, a size, and a
/// location, and no bytes.
fn artifact(id: &str, bytes: u64) -> ArtifactRef {
    ArtifactRef {
        artifact_id: id.to_string(),
        kind: ArtifactKind::File,
        uri: format!("s3://tickets/{id}"),
        checksum: Some(format!("sha256:{id}")),
        content_type: Some("application/json".to_string()),
        byte_len: Some(bytes),
        retention_class: Some("standard".to_string()),
        encryption: None,
        redaction: RedactionStatus::Unredacted,
        created_at: AgentTimestampMillis::new(1),
        metadata: AgentAttributes::default(),
    }
}

struct Fixture {
    tasks: TaskStore,
    agents: AgentStore,
    runs: RunStore,
    history: InMemoryAgentTaskHistoryStore,
    task_router: AgentExchangeRouter,
    run_router: AgentExchangeRouter,
    clock: Arc<AtomicU64>,
}

impl Fixture {
    fn new() -> Self {
        let tasks = TaskStore::new();
        let agents = AgentStore::new();
        let runs = RunStore::new();
        let history = InMemoryAgentTaskHistoryStore::new();
        let clock = Arc::new(AtomicU64::new(1));

        let task_router = AgentExchangeRouter::new().with_route(
            AgentEntityClass::Run,
            Arc::new(InProcessExchangeTransport::new(
                RunAcceptanceProbe::accepting(),
                runs.clone(),
                clock.clone(),
            )),
        );
        let run_router = AgentExchangeRouter::new().with_route(
            AgentEntityClass::Task,
            Arc::new(InProcessTaskEntityTransport::new(
                tasks.clone(),
                agents.clone(),
                history.clone(),
                task_router.clone(),
                clock.clone(),
            )),
        );

        Self {
            tasks,
            agents,
            runs,
            history,
            task_router,
            run_router,
            clock,
        }
    }

    fn now(&self) -> AgentTimestampMillis {
        AgentTimestampMillis::new(self.clock.fetch_add(1, Ordering::SeqCst))
    }

    async fn instantiate_agent(&self) {
        let scope = AgentScope::new(tenant(), agent_id()).expect("agent scope should be valid");
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.task_definitions.insert(
            AgentTaskDefinitionId::new(TASK_DEFINITION)
                .expect("task definition id should be valid"),
        );
        let definition = AgentDefinition::new(
            AgentDefinitionId::new("support-v1").expect("definition id should be valid"),
            "Resolves customer support tickets end to end.",
            envelope,
        )
        .expect("the agent definition should be valid");

        let mut agent = AgentEntityStore::new(scope.clone(), self.agents.clone());
        agent.recover().await.expect("the agent should recover");
        agent
            .apply(AgentEntityCommand::Instantiate {
                operation_id: AgentOperationId::for_agent(
                    AgentOperationKind::DefinitionUpdate,
                    &scope,
                    "1",
                )
                .expect("operation id should be derivable"),
                definition: Box::new(definition),
                settings: Box::new(AgentSettings::default()),
                provenance: Box::new(provenance(1)),
            })
            .await
            .expect("the agent should instantiate");
    }

    async fn entity(
        &self,
    ) -> AgentTaskEntityStore<TaskStore, AgentStore, InMemoryAgentTaskHistoryStore> {
        let mut entity = AgentTaskEntityStore::new(
            task_scope(),
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        );
        entity
            .recover(self.now())
            .await
            .expect("the task entity should recover");
        entity
    }

    async fn create(&self, input: AgentTaskContent) -> Result<(), String> {
        self.create_shaped(input, Default::default(), None).await
    }

    async fn create_shaped(
        &self,
        input: AgentTaskContent,
        goal_mode: rakka_agent::AgentGoalMode,
        goal_spec: Option<Box<rakka_agent::AgentGoalSpecDraft>>,
    ) -> Result<(), String> {
        let goal = goal_mode
            .is_continuous()
            .then(|| rakka_agent::AgentGoalId::new(TASK).expect("the goal id is valid"));
        let creation = AgentTaskCreation {
            definition: task_definition(),
            input,
            assignee: Some(agent_id()),
            team: None,
            goal,
            goal_mode,
            goal_spec,
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        };

        let mut entity = self.entity().await;
        let now = self.now();
        entity
            .apply(
                AgentTaskEntityCommand::Create {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::TaskCreation,
                        [TENANT, TASK, "1"],
                    )
                    .expect("operation id should be derivable"),
                    creation: Box::new(creation),
                },
                &self.task_router,
                now,
            )
            .await
            .map(|_| ())
            .map_err(|error| error.code().to_string())
    }

    /// Churns the task: one rejected proposal, which is the transition that
    /// accumulates the most history.
    async fn propose_rejected(&self, proposal_id: &str) {
        let operation_id = AgentOperationId::new(
            AgentOperationKind::ResultProposal,
            [TENANT, TASK, proposal_id],
        )
        .expect("operation id should be derivable");

        let definition = task_definition();
        let proposal = AgentTaskResultProposal {
            proposal_id: operation_id.clone(),
            agent: agent_id(),
            run: run_scope().run().clone(),
            generation: AgentAssignmentGeneration::new(1),
            definition_id: definition.definition_id.clone(),
            definition_version: definition.version,
            result_schema: definition.result_schema.clone(),
            // The rule requires a non-empty answer, so this is always refused.
            content: AgentTaskContent::inline(serde_json::json!({ "answer": "" }))
                .expect("the result is inline-bounded"),
            evidence: vec![artifact(&format!("evidence-{proposal_id}"), 4096)],
            causation_id: AgentCausationId::new(format!("cause-{proposal_id}")),
            proposed_at: self.now(),
        };

        let now = self.now();
        let envelope = AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::ResultProposal,
            AgentEntityAddress::Run(run_scope()),
            AgentEntityAddress::Task(task_scope()),
            AgentExchangePayload::encode(AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE, &proposal)
                .expect("the proposal payload is bounded"),
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )
        .expect("the proposal envelope should be valid");

        let mut run = AgentExchangeHost::new(
            AgentEntityAddress::Run(run_scope()),
            RunAcceptanceProbe::accepting(),
            self.runs.clone(),
        );
        run.recover(self.now())
            .await
            .expect("the run should recover");
        run.initiate(now, move |_state| Ok(vec![envelope]))
            .await
            .expect("the run should persist its proposal before sending it");

        let now = self.now();
        drive_pending_exchanges(&mut run, &self.run_router, now)
            .await
            .expect("the courier should run");
    }

    async fn durable_state(&self) -> AgentTaskState {
        rakka_agent::load_agent_task_state(
            &self.tasks,
            &task_scope(),
            &AgentSchemaPolicy::default(),
        )
        .await
        .expect("the durable read should succeed")
        .expect("the task exists")
    }

    /// Reads the whole history through bounded cursor pages, the only way older
    /// history is reachable at all.
    async fn read_history(&self, page_size: usize) -> (Vec<AgentTaskHistoryEntry>, usize) {
        let mut entries = Vec::new();
        let mut pages = 0;
        let mut cursor = Some(AgentTaskHistoryCursor::start().with_limit(page_size));
        while let Some(position) = cursor {
            let page = AgentTaskHistoryStore::read(&self.history, &task_scope(), position)
                .await
                .expect("the history should read");
            assert!(
                page.entries.len() <= position.limit(),
                "a page never exceeds the cursor's clamped limit"
            );
            pages += 1;
            entries.extend(page.entries);
            cursor = page.next;
        }
        (entries, pages)
    }
}

#[tokio::test]
async fn materialized_state_stays_bounded_while_history_grows() {
    // Scenario 55.
    let fx = Fixture::new();
    fx.instantiate_agent().await;
    fx.create(
        AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
    )
    .await
    .expect("the task should be created");

    // Churn the task through many rejections. Every one of them is a decision the
    // task must persist — and none of them may stay in the record it transitions
    // on.
    for index in 0..MAX_REJECTIONS {
        fx.propose_rejected(&index.to_string()).await;
    }

    let state = fx.durable_state().await;
    let task = state.task().expect("the task exists");

    assert_eq!(task.status, AgentTaskStatus::Failed, "the budget is spent");
    assert_eq!(task.rejection_count, MAX_REJECTIONS);
    assert!(
        task.materialized_size_bytes() <= AGENT_TASK_MATERIALIZED_MAX_BYTES,
        "the materialized record is {} bytes, past its {AGENT_TASK_MATERIALIZED_MAX_BYTES} byte limit",
        task.materialized_size_bytes()
    );

    // The record keeps the *current* facts, not the sequence that produced them:
    // one rejection, not twelve.
    let rejection = task
        .last_rejection
        .as_ref()
        .expect("the most recent rejection stays materialized");
    assert_eq!(rejection.rejection_count, MAX_REJECTIONS);
    assert!(
        state.pending_history().is_empty(),
        "the entity flushed everything it owed its sink"
    );

    // Every rejection is nonetheless durable — in the history, reachable only
    // through the cursor.
    let (entries, pages) = fx.read_history(4).await;
    let rejections = entries
        .iter()
        .filter(|entry| entry.kind == AgentTaskHistoryKind::ResultRejected)
        .count();
    assert_eq!(
        rejections, MAX_REJECTIONS as usize,
        "every rejection decision is preserved in history"
    );
    assert!(pages > 1, "the history is paged, not returned in one lump");

    // The proposals themselves never entered the task's state: history records
    // the fingerprint of what was proposed, and the content stays where the
    // application put it.
    let proposed = entries
        .iter()
        .find(|entry| entry.kind == AgentTaskHistoryKind::ResultProposed)
        .expect("proposals are recorded");
    assert!(proposed.digest.is_some());

    // Sequences are monotonic and gapless, so a cursor can never skip a decision.
    for (index, entry) in entries.iter().enumerate() {
        assert_eq!(entry.sequence.get(), index as u64 + 1);
    }
}

#[tokio::test]
async fn the_widest_transition_never_loses_a_history_entry() {
    // A creation that declares the maximum number of dependencies records more
    // rows in one transition than a small outbox would hold. Not one of them may
    // be dropped: an owed history entry that disappears is audit history lost.
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    let dependencies: Vec<_> = (0..AGENT_TASK_MAX_DEPENDENCIES)
        .map(|index| {
            AgentTaskDependencyDeclaration::new(
                AgentTaskId::new(format!("upstream-{index}")).expect("task id should be valid"),
            )
        })
        .collect();

    let creation = AgentTaskCreation {
        definition: task_definition(),
        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
        assignee: Some(agent_id()),
        team: None,
        goal: None,
        goal_mode: Default::default(),
        goal_spec: None,
        parent: None,
        dependencies,
        escrow: None,
        wake: None,
        delegation: None,
        telemetry: Default::default(),
    };

    let mut entity = fx.entity().await;
    let now = fx.now();
    entity
        .apply(
            AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, TASK, "1"],
                )
                .expect("operation id should be derivable"),
                creation: Box::new(creation),
            },
            &fx.task_router,
            now,
        )
        .await
        .expect("the task should be created");

    let state = fx.durable_state().await;
    assert_eq!(
        state.task().expect("the task exists").dependencies.len(),
        AGENT_TASK_MAX_DEPENDENCIES
    );
    assert!(
        state.pending_history().is_empty(),
        "everything the transition owed reached the sink"
    );

    let (entries, _) = fx.read_history(AGENT_TASK_MAX_DEPENDENCIES).await;
    assert_eq!(
        entries.len(),
        AGENT_TASK_MAX_DEPENDENCIES + 1,
        "the task's own row plus one per dependency, none of them dropped"
    );
    assert_eq!(entries[0].kind, AgentTaskHistoryKind::Created);
    for (index, entry) in entries.iter().enumerate() {
        assert_eq!(entry.sequence.get(), index as u64 + 1, "no gaps");
    }
    // The outbox must be able to hold the widest transition the task can run, or
    // an entry would have nowhere to go. It is a compile-time invariant, not a
    // runtime hope.
    const {
        assert!(AGENT_TASK_MAX_HISTORY_PER_TRANSITION <= AGENT_TASK_PENDING_HISTORY_CAPACITY);
    }
}

#[tokio::test]
async fn a_history_cursor_cannot_ask_for_an_unbounded_page() {
    let fx = Fixture::new();
    fx.instantiate_agent().await;
    fx.create(
        AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
    )
    .await
    .expect("the task should be created");

    let cursor = AgentTaskHistoryCursor::start().with_limit(usize::MAX);
    assert_eq!(
        cursor.limit(),
        AGENT_TASK_HISTORY_MAX_PAGE_SIZE,
        "a page size is clamped, so no reader can ask a store for an unbounded page"
    );

    let page = AgentTaskHistoryStore::read(&fx.history, &task_scope(), cursor)
        .await
        .expect("the history should read");
    assert!(page.entries.len() <= AGENT_TASK_HISTORY_MAX_PAGE_SIZE);
}

#[tokio::test]
async fn another_tenants_cursor_reveals_nothing() {
    let fx = Fixture::new();
    fx.instantiate_agent().await;
    fx.create(
        AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
    )
    .await
    .expect("the task should be created");

    // The same task id under a different tenant is a different scope, and it has
    // no history — not a denied read that betrays the task's existence.
    let other = AgentTaskScope::new(
        TenantId::new("other-tenant"),
        AgentTaskId::new(TASK).expect("task id should be valid"),
    )
    .expect("task scope should be valid");

    let page = AgentTaskHistoryStore::read(&fx.history, &other, AgentTaskHistoryCursor::start())
        .await
        .expect("the history should read");
    assert!(page.entries.is_empty());
    assert!(!page.has_more());
    assert!(fx.history.is_empty(&other));
}

#[tokio::test]
async fn oversized_content_must_arrive_behind_an_artifact_reference() {
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    // Content that would not fit in the task's bounded state is refused at
    // admission, rather than discovered when the record has already grown.
    let oversized = serde_json::json!({
        "transcript": "x".repeat(AGENT_TASK_INLINE_CONTENT_MAX_BYTES + 1),
    });
    let error = AgentTaskContent::inline(oversized.clone())
        .expect_err("oversized inline content is refused");
    assert_eq!(error.code(), "task-content-too-large");

    // The same content behind an immutable artifact reference is accepted: the
    // task holds the reference, and the bytes stay in application-owned storage.
    fx.create(AgentTaskContent::artifact(artifact(
        "ticket-transcript",
        (AGENT_TASK_INLINE_CONTENT_MAX_BYTES + 1) as u64,
    )))
    .await
    .expect("artifact-backed input is accepted");

    let state = fx.durable_state().await;
    let task = state.task().expect("the task exists");
    assert!(task.input.artifact_ref().is_some());
    assert!(task.materialized_size_bytes() <= AGENT_TASK_MATERIALIZED_MAX_BYTES);
    assert_eq!(task.status, AgentTaskStatus::InProgress);
}

#[tokio::test]
async fn a_result_held_behind_an_artifact_cannot_satisfy_a_rule_that_must_inspect_it() {
    // A rule that needs an inspectable value fails closed against artifact-backed
    // content: the task must never claim a result satisfied a rule it could not
    // evaluate.
    let fx = Fixture::new();
    fx.instantiate_agent().await;
    fx.create(
        AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
    )
    .await
    .expect("the task should be created");

    let operation_id = AgentOperationId::new(
        AgentOperationKind::ResultProposal,
        [TENANT, TASK, "artifact"],
    )
    .expect("operation id should be derivable");
    let definition = task_definition();
    let proposal = AgentTaskResultProposal {
        proposal_id: operation_id.clone(),
        agent: agent_id(),
        run: run_scope().run().clone(),
        generation: AgentAssignmentGeneration::new(1),
        definition_id: definition.definition_id.clone(),
        definition_version: definition.version,
        result_schema: definition.result_schema.clone(),
        content: AgentTaskContent::artifact(artifact("ticket-result", 64)),
        evidence: Vec::new(),
        causation_id: AgentCausationId::new("cause-artifact"),
        proposed_at: fx.now(),
    };

    let now = fx.now();
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::ResultProposal,
        AgentEntityAddress::Run(run_scope()),
        AgentEntityAddress::Task(task_scope()),
        AgentExchangePayload::encode(AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE, &proposal)
            .expect("the proposal payload is bounded"),
        AgentCorrelationId::new(operation_id.as_str()),
        now,
    )
    .expect("the proposal envelope should be valid");

    let mut run = AgentExchangeHost::new(
        AgentEntityAddress::Run(run_scope()),
        RunAcceptanceProbe::accepting(),
        fx.runs.clone(),
    );
    run.recover(fx.now()).await.expect("the run should recover");
    run.initiate(now, move |_state| Ok(vec![envelope]))
        .await
        .expect("the run should persist its proposal");
    drive_pending_exchanges(&mut run, &fx.run_router, fx.now())
        .await
        .expect("the courier should run");

    let state = fx.durable_state().await;
    let task = state.task().expect("the task exists");
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert_eq!(task.rejection_count, 1);
    assert!(task.accepted_result.is_none());
}

#[tokio::test]
async fn an_agent_owned_task_id_reserves_room_for_its_derived_run_ids() {
    // Every assignment derives a run id as `{task}-gen-{generation}`, and the
    // derived id must be a valid identity for every generation the task can
    // reach. An id the widest suffix would push past the identity bound is
    // refused at creation, where the caller can still choose another — never
    // discovered at decision time, where the task would be created and
    // permanently unassignable.
    let fx = Fixture::new();

    async fn create_with_id(fx: &Fixture, id: &str) -> Result<(), String> {
        let scope = AgentTaskScope::new(
            tenant(),
            AgentTaskId::new(id).expect("the id is a valid identity on its own"),
        )
        .expect("the task scope should be valid");
        let mut entity = AgentTaskEntityStore::new(
            scope,
            fx.tasks.clone(),
            fx.agents.clone(),
            fx.history.clone(),
        );
        entity
            .recover(fx.now())
            .await
            .expect("the task entity should recover");
        entity
            .apply(
                AgentTaskEntityCommand::Create {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::TaskCreation,
                        [TENANT, id, "1"],
                    )
                    .expect("operation id should be derivable"),
                    creation: Box::new(AgentTaskCreation {
                        definition: task_definition(),
                        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                            .expect("the input is inline-bounded"),
                        assignee: Some(agent_id()),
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
                &fx.task_router,
                fx.now(),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.code().to_string())
    }

    let over_bound = "t".repeat(AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH + 1);
    assert_eq!(
        create_with_id(&fx, &over_bound).await,
        Err("task-id-too-long".to_string())
    );

    // At the bound the task is admitted, and even the widest possible
    // generation still derives a valid run id.
    let at_bound = "t".repeat(AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH);
    create_with_id(&fx, &at_bound)
        .await
        .expect("a task id at the bound is admitted");
    rakka_agent::run_id_for_assignment(
        &AgentTaskId::new(&at_bound).expect("the id is a valid identity"),
        AgentAssignmentGeneration::new(u64::MAX),
    )
    .expect("the widest derivable run id stays a valid identity");
}

#[test]
fn a_task_definition_bounds_its_rule_content() {
    // A rule travels inside the definition, and the definition is part of the
    // materialized record: an unbounded pointer or value set would let a
    // definition grow durable state without limit.
    let invalid = |definition: AgentTaskDefinition| {
        assert_eq!(
            definition.validate().map_err(|error| error.code()),
            Err("invalid-task-definition")
        );
    };

    invalid(task_definition().with_result_rule(AgentTaskResultRule::new(
        AgentTaskRuleId::new("wide-pointer").expect("rule id should be valid"),
        AgentTaskResultCheck::Required {
            pointer: format!("/{}", "p".repeat(AGENT_TASK_RULE_POINTER_MAX_LENGTH)),
        },
    )));

    invalid(
        task_definition().with_result_rule(AgentTaskResultRule::new(
            AgentTaskRuleId::new("wide-set").expect("rule id should be valid"),
            AgentTaskResultCheck::OneOf {
                pointer: "/status".to_string(),
                values: (0..=AGENT_TASK_RULE_ONE_OF_MAX_VALUES)
                    .map(|value| format!("value-{value}"))
                    .collect(),
            },
        )),
    );

    invalid(
        task_definition().with_result_rule(AgentTaskResultRule::new(
            AgentTaskRuleId::new("wide-value").expect("rule id should be valid"),
            AgentTaskResultCheck::OneOf {
                pointer: "/status".to_string(),
                values: [format!("v{}", "x".repeat(AGENT_TASK_RULE_VALUE_MAX_LENGTH))]
                    .into_iter()
                    .collect(),
            },
        )),
    );
}

/// Pads the definition with bounded one-of rules, roughly 250 bytes per value,
/// so a sweep over `values` walks the materialized record across the admission
/// bound in bounded steps.
fn padded_definition(values: usize) -> AgentTaskDefinition {
    let mut definition = task_definition();
    let mut added = 0;
    let mut rule = 0;
    while added < values {
        let take = (values - added).min(AGENT_TASK_RULE_ONE_OF_MAX_VALUES);
        let set: BTreeSet<String> = (0..take)
            .map(|value| format!("{rule:02}-{value:02}-{}", "x".repeat(240)))
            .collect();
        definition = definition.with_result_rule(AgentTaskResultRule::new(
            AgentTaskRuleId::new(format!("pad-{rule}")).expect("rule id should be valid"),
            AgentTaskResultCheck::OneOf {
                pointer: "/status".to_string(),
                values: set,
            },
        ));
        added += take;
        rule += 1;
    }
    definition
}

#[tokio::test]
async fn an_admitted_task_reserves_growth_headroom_for_its_own_lifecycle() {
    // The identity bound closes "admitted, then unassignable" for run ids; the
    // growth reserve closes it for the record itself. A creation whose record
    // sits inside the reserve window is refused at admission, where the caller
    // can still slim the definition — never admitted and then refused its own
    // assignment, rejection, or terminal reason for want of room.
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    let mut admitted = 0usize;
    let mut refused = 0usize;
    for step in 0..28usize {
        let id = format!("headroom-{step}");
        let scope = AgentTaskScope::new(
            tenant(),
            AgentTaskId::new(&id).expect("the task id should be valid"),
        )
        .expect("the task scope should be valid");
        let upstream =
            AgentTaskId::new(format!("upstream-{step}")).expect("the task id should be valid");

        let mut entity = AgentTaskEntityStore::new(
            scope.clone(),
            fx.tasks.clone(),
            fx.agents.clone(),
            fx.history.clone(),
        );
        entity
            .recover(fx.now())
            .await
            .expect("the task entity should recover");
        let created = entity
            .apply(
                AgentTaskEntityCommand::Create {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::TaskCreation,
                        [TENANT, &id, "1"],
                    )
                    .expect("operation id should be derivable"),
                    creation: Box::new(AgentTaskCreation {
                        definition: padded_definition(80 + step * 5),
                        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                            .expect("the input is inline-bounded"),
                        assignee: Some(agent_id()),
                        team: None,
                        goal: None,
                        goal_mode: Default::default(),
                        goal_spec: None,
                        parent: None,
                        // The dependency keeps the creation from deciding its
                        // own assignment, which is exactly the window where an
                        // unreserved record used to be admitted and later found
                        // too large to assign.
                        dependencies: vec![AgentTaskDependencyDeclaration::new(upstream.clone())],
                        escrow: None,
                        wake: None,
                        delegation: None,
                        telemetry: Default::default(),
                    }),
                },
                &fx.task_router,
                fx.now(),
            )
            .await;

        match created {
            Err(error) => {
                assert_eq!(error.code(), "task-state-too-large");
                refused += 1;
            }
            Ok(_) => {
                admitted += 1;
                let state = rakka_agent::load_agent_task_state(
                    &fx.tasks,
                    &scope,
                    &AgentSchemaPolicy::default(),
                )
                .await
                .expect("the durable read should succeed")
                .expect("the task exists");
                let size = state
                    .task()
                    .expect("the task is created")
                    .materialized_size_bytes();
                assert!(
                    size + AGENT_TASK_STATE_GROWTH_RESERVE_BYTES
                        <= AGENT_TASK_MATERIALIZED_MAX_BYTES,
                    "an admitted record leaves the whole growth reserve, got {size} bytes"
                );

                // The admitted task must survive its own lifecycle: resolving
                // the dependency decides the assignment in the same
                // transition, and that decision can never be refused for the
                // size of a record admission accepted.
                entity
                    .apply(
                        AgentTaskEntityCommand::RecordDependencyOutcome {
                            operation_id: AgentOperationId::new(
                                AgentOperationKind::Command,
                                [TENANT, &id, "resolve"],
                            )
                            .expect("operation id should be derivable"),
                            dependency: upstream,
                            outcome: AgentTaskDependencyOutcome::Completed,
                        },
                        &fx.task_router,
                        fx.now(),
                    )
                    .await
                    .expect("an admitted task is never too large to assign");
                let state = rakka_agent::load_agent_task_state(
                    &fx.tasks,
                    &scope,
                    &AgentSchemaPolicy::default(),
                )
                .await
                .expect("the durable read should succeed")
                .expect("the task exists");
                assert_eq!(
                    state.task().expect("the task is created").status,
                    AgentTaskStatus::InProgress
                );
            }
        }
    }

    assert!(admitted > 0, "the sweep starts below the admission bound");
    assert!(refused > 0, "the sweep crosses the admission bound");
}

// --- the growth reserve's worst case (issues #257 and #305) ------------------

/// The worst case's tenant, agents and task: every id at its longest.
struct WorstCaseIds {
    tenant: TenantId,
    source: AgentId,
    target: AgentId,
}

impl WorstCaseIds {
    fn new() -> Self {
        let longest = rakka_agent::AGENT_IDENTITY_MAX_LENGTH;
        Self {
            tenant: TenantId::new("t".repeat(longest)),
            source: AgentId::new("s".repeat(longest)).expect("the agent id is valid"),
            target: AgentId::new("r".repeat(longest)).expect("the agent id is valid"),
        }
    }

    /// A task scope whose id is the longest an agent-owned task may use,
    /// filled with `fill`: the worst case's task and a probe of the same
    /// width.
    fn task(&self, fill: char) -> AgentTaskScope {
        let id = fill.to_string().repeat(AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH);
        AgentTaskScope::new(
            self.tenant.clone(),
            AgentTaskId::new(id).expect("the task id is valid"),
        )
        .expect("the task scope is valid")
    }

    fn run(&self, task: &AgentTaskScope, agent: &AgentId, generation: u64) -> AgentRunScope {
        let run = rakka_agent::run_id_for_assignment(
            task.task(),
            AgentAssignmentGeneration::new(generation),
        )
        .expect("the run id derives");
        AgentRunScope::new(self.tenant.clone(), agent.clone(), run).expect("the run scope is valid")
    }
}

/// An agent's figure in every dimension a run's escrow can cap: the largest
/// each field holds, so every cap the deployment's figure sets is as wide as
/// a number gets.
fn widest_agent_ceilings() -> rakka_agent::AgentBudgetCeilings {
    rakka_agent::AgentBudgetCeilings {
        max_loop_iterations: Some(u32::MAX),
        max_model_calls: Some(u32::MAX),
        max_tool_calls: Some(u32::MAX),
        max_effects: Some(u32::MAX),
        max_effect_attempts: Some(u32::MAX),
        max_tokens: Some(u64::MAX),
        max_cost_micros: Some(u64::MAX),
        ..rakka_agent::AgentBudgetCeilings::unbounded()
    }
}

/// The deployment's figure: one below the agent's in every conserved
/// dimension, so each cap the run's escrow records is the deployment's.
fn deployment_ceilings() -> rakka_agent::AgentBudgetCeilings {
    rakka_agent::AgentBudgetCeilings {
        max_loop_iterations: Some(u32::MAX - 1),
        max_model_calls: Some(u32::MAX - 1),
        max_tool_calls: Some(u32::MAX - 1),
        max_effects: Some(u32::MAX - 1),
        max_effect_attempts: Some(u32::MAX - 1),
        max_tokens: Some(u64::MAX - 1),
        max_cost_micros: Some(u64::MAX - 1),
        ..rakka_agent::AgentBudgetCeilings::unbounded()
    }
}

/// The worst case's rule: its id and pointer are as long as a rule's may
/// be, and the proposal below fails it with the longest detail it can give.
fn widest_rule() -> AgentTaskResultRule {
    AgentTaskResultRule::new(
        AgentTaskRuleId::new("w".repeat(rakka_agent::AGENT_IDENTITY_MAX_LENGTH))
            .expect("the rule id is valid"),
        AgentTaskResultCheck::IntegerRange {
            pointer: widest_pointer(),
            minimum: Some(i64::MAX),
            maximum: None,
        },
    )
}

fn widest_pointer() -> String {
    format!("/{}", "p".repeat(AGENT_TASK_RULE_POINTER_MAX_LENGTH - 1))
}

/// The worst case's definition: the widest rule, no ceiling of its own (so
/// the ledger is unbounded, and every cap the run's escrow records binds),
/// and room for the full set of dependencies and a handoff.
fn worst_case_definition() -> AgentTaskDefinition {
    AgentTaskDefinition::new(
        AgentTaskDefinitionId::new(TASK_DEFINITION).expect("task definition id should be valid"),
        "Resolve one customer support ticket.",
        schema("ticket-input"),
        schema("ticket-result"),
    )
    .expect("task definition should be valid")
    .with_result_rule(widest_rule())
}

/// The worst case's creation: every dependency the task may declare, and an
/// input `padding` bytes wide.
fn worst_case_creation(ids: &WorstCaseIds, padding: usize) -> AgentTaskCreation {
    AgentTaskCreation {
        definition: worst_case_definition(),
        input: AgentTaskContent::inline(serde_json::json!({ "ticket": "x".repeat(padding) }))
            .expect("the input is inline-bounded"),
        assignee: Some(ids.source.clone()),
        team: None,
        goal: None,
        goal_mode: Default::default(),
        goal_spec: None,
        parent: None,
        dependencies: (0..AGENT_TASK_MAX_DEPENDENCIES)
            .map(|index| {
                AgentTaskDependencyDeclaration::new(
                    AgentTaskId::new(format!("upstream-{index:02}")).expect("the task id is valid"),
                )
            })
            .collect(),
        escrow: None,
        wake: None,
        delegation: None,
        telemetry: Default::default(),
    }
}

/// The worst-case world: the shared fixture's stores and routers, both
/// agents instantiated with the widest figures, and a deployment gate.
struct WorstCase {
    fx: Fixture,
    ids: WorstCaseIds,
    gate: Arc<rakka_agent::testkit::ScriptedWorkGate>,
    /// Both agents' own figures.
    agent_budgets: rakka_agent::AgentBudgetCeilings,
    /// How many dependencies [`Self::admit_and_assign`] declares.
    dependencies: usize,
    /// Delivers what the runs send their task, through a gated entity.
    task_transport:
        InProcessTaskEntityTransport<TaskStore, AgentStore, InMemoryAgentTaskHistoryStore>,
    /// The largest materialized record seen, and the step it was seen at.
    largest: (usize, &'static str),
}

impl WorstCase {
    async fn new() -> Self {
        Self::with_budgets(widest_agent_ceilings(), deployment_ceilings()).await
    }

    /// The world with both agents holding `agent_budgets`, and a gate that
    /// starts every piece of work under `deployment`.
    async fn with_budgets(
        agent_budgets: rakka_agent::AgentBudgetCeilings,
        deployment: rakka_agent::AgentBudgetCeilings,
    ) -> Self {
        let fx = Fixture::new();
        let ids = WorstCaseIds::new();
        let gate = rakka_agent::testkit::ScriptedWorkGate::new(
            rakka_agent::testkit::ScriptedWorkAnswer::Start(deployment),
        );
        let task_transport = InProcessTaskEntityTransport::new(
            fx.tasks.clone(),
            fx.agents.clone(),
            fx.history.clone(),
            fx.task_router.clone(),
            fx.clock.clone(),
        );
        task_transport.install_work_gate(gate.clone());
        let world = Self {
            fx,
            ids,
            gate,
            agent_budgets,
            dependencies: AGENT_TASK_MAX_DEPENDENCIES,
            task_transport,
            largest: (0, "nothing yet"),
        };
        world.instantiate(&world.ids.source.clone()).await;
        world.instantiate(&world.ids.target.clone()).await;
        world
    }

    async fn instantiate(&self, agent: &AgentId) {
        let scope = AgentScope::new(self.ids.tenant.clone(), agent.clone())
            .expect("agent scope should be valid");
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.task_definitions.insert(
            AgentTaskDefinitionId::new(TASK_DEFINITION)
                .expect("task definition id should be valid"),
        );
        envelope.budgets = self.agent_budgets;
        let definition = AgentDefinition::new(
            AgentDefinitionId::new("support-v1").expect("definition id should be valid"),
            "Resolves customer support tickets end to end.",
            envelope,
        )
        .expect("the agent definition should be valid");
        let mut entity = AgentEntityStore::new(scope.clone(), self.fx.agents.clone());
        entity.recover().await.expect("the agent should recover");
        entity
            .apply(AgentEntityCommand::Instantiate {
                operation_id: AgentOperationId::for_agent(
                    AgentOperationKind::DefinitionUpdate,
                    &scope,
                    "1",
                )
                .expect("operation id should be derivable"),
                definition: Box::new(definition),
                settings: Box::new(AgentSettings::default()),
                provenance: Box::new(provenance(1)),
            })
            .await
            .expect("the agent should instantiate");
    }

    /// A gated task entity over `scope`, recovered from durable state.
    async fn entity(
        &self,
        scope: &AgentTaskScope,
    ) -> AgentTaskEntityStore<TaskStore, AgentStore, InMemoryAgentTaskHistoryStore> {
        let mut entity = AgentTaskEntityStore::new(
            scope.clone(),
            self.fx.tasks.clone(),
            self.fx.agents.clone(),
            self.fx.history.clone(),
        )
        .with_work_gate(self.gate.clone());
        entity
            .recover(self.fx.now())
            .await
            .expect("the task entity should recover");
        entity
    }

    async fn apply(
        &self,
        scope: &AgentTaskScope,
        command: AgentTaskEntityCommand,
    ) -> Result<(), String> {
        let mut entity = self.entity(scope).await;
        entity
            .apply(command, &self.fx.task_router, self.fx.now())
            .await
            .map(|_| ())
            .map_err(|error| error.code().to_string())
    }

    /// Creates the task at `scope` with `padding` bytes of input. A refused
    /// creation commits nothing, so a narrower one may retry under the same
    /// operation id, whose width every dependency's record repeats.
    async fn create(&self, scope: &AgentTaskScope, padding: usize) -> Result<(), String> {
        self.create_with(scope, padding, AGENT_TASK_MAX_DEPENDENCIES)
            .await
    }

    /// [`Self::create`] with only the first `dependencies` of them.
    async fn create_with(
        &self,
        scope: &AgentTaskScope,
        padding: usize,
        dependencies: usize,
    ) -> Result<(), String> {
        let operation_id = AgentOperationId::new(
            AgentOperationKind::TaskCreation,
            [self.ids.tenant.as_str(), scope.task().as_str(), "1"],
        )
        .expect("operation id should be derivable");
        let mut creation = worst_case_creation(&self.ids, padding);
        creation.dependencies.truncate(dependencies);
        self.apply(
            scope,
            AgentTaskEntityCommand::Create {
                operation_id,
                creation: Box::new(creation),
            },
        )
        .await
    }

    /// Creates the task at `scope` with `padding` bytes of input, settles
    /// every dependency's registration as its upstream's receipt would, and
    /// resolves them all, so the last resolution assigns the source. `Err` is
    /// the creation's refusal; a task that admits is always assigned.
    async fn admit_and_assign(&self, scope: &AgentTaskScope, padding: usize) -> Result<(), String> {
        self.create_with(scope, padding, self.dependencies).await?;
        let id = scope.persistence_id();
        let record = self
            .fx
            .tasks
            .load(&id)
            .await
            .expect("the store loads")
            .expect("the record exists");
        let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
        for edge in encoded["task"]["dependencies"]
            .as_object_mut()
            .expect("the dependencies are a map")
            .values_mut()
        {
            edge["registration_settled"] = serde_json::Value::Bool(true);
        }
        let state = serde_json::from_value(encoded).expect("the rewritten state decodes");
        self.fx
            .tasks
            .compare_and_set(&id, record.revision, state)
            .await
            .expect("the registered state is written");
        for index in 0..self.dependencies {
            let upstream = format!("upstream-{index:02}");
            self.apply(
                scope,
                AgentTaskEntityCommand::RecordDependencyOutcome {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::Command,
                        [self.ids.tenant.as_str(), scope.task().as_str(), &upstream],
                    )
                    .expect("operation id should be derivable"),
                    dependency: AgentTaskId::new(&upstream).expect("the task id is valid"),
                    outcome: AgentTaskDependencyOutcome::Completed,
                },
            )
            .await
            .expect("the dependency resolves");
        }
        let task = self.stored(scope).await;
        assert_eq!(
            task.assignment.as_ref().map(|assignment| &assignment.agent),
            Some(&self.ids.source),
            "the source is assigned"
        );
        Ok(())
    }

    /// The widest input padding the task at `scope` admits with, and the
    /// record that leaves. A refused creation commits nothing.
    async fn admit_widest(&self, scope: &AgentTaskScope) -> usize {
        let line = AGENT_TASK_MATERIALIZED_MAX_BYTES - AGENT_TASK_STATE_GROWTH_RESERVE_BYTES;
        let probe = self.ids.task('q');
        self.create_with(&probe, 0, self.dependencies)
            .await
            .expect("the probe admits");
        let mut padding = line - self.stored(&probe).await.materialized_size_bytes();
        loop {
            match self.create_with(scope, padding, self.dependencies).await {
                Ok(()) => return padding,
                Err(code) => {
                    assert_eq!(code, "task-state-too-large");
                    padding -= 1;
                }
            }
        }
    }

    /// Records the source's handoff of the task at `scope` to the target,
    /// with a transfer as wide as a handoff record may be: knowledge spaces
    /// fill it to within one space of the record's ceiling.
    async fn hand_off_widely(&self, scope: &AgentTaskScope) -> Result<(), String> {
        let source_run = self.ids.run(scope, &self.ids.source, 1);
        let mut request = rakka_agent::AgentTaskHandoffRequest {
            handoff: rakka_agent::AgentHandoffId::new("handoff-1")
                .expect("the handoff id is valid"),
            source_agent: self.ids.source.clone(),
            source_run: source_run.run().clone(),
            source_generation: AgentAssignmentGeneration::new(1),
            target: self.ids.target.clone(),
            target_task_definition: worst_case_definition().definition_id,
            result_schema: None,
            reason: "needs billing authority".to_string(),
            policy_revision: AgentRevisionNumber::INITIAL,
            context: Vec::new(),
            knowledge_spaces: BTreeSet::new(),
            read_capabilities: BTreeSet::new(),
        };
        for index in 0.. {
            let space = rakka_agent::KnowledgeSpaceId::new(format!(
                "{index:04}{}",
                "s".repeat(rakka_agent::AGENT_IDENTITY_MAX_LENGTH - 4)
            ))
            .expect("the knowledge space id is valid");
            let mut wider = request.clone();
            wider.knowledge_spaces.insert(space);
            let bytes = serde_json::to_vec(&wider)
                .expect("the request encodes")
                .len();
            if bytes > rakka_agent::AGENT_HANDOFF_RECORD_MAX_BYTES {
                break;
            }
            request = wider;
        }
        self.apply(
            scope,
            AgentTaskEntityCommand::RecordHandoff {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::Command,
                    [self.ids.tenant.as_str(), scope.task().as_str(), "handoff"],
                )
                .expect("operation id should be derivable"),
                request: Box::new(request),
            },
        )
        .await
    }

    async fn stored(&self, scope: &AgentTaskScope) -> rakka_agent::AgentTask {
        rakka_agent::load_agent_task_state(&self.fx.tasks, scope, &AgentSchemaPolicy::default())
            .await
            .expect("the durable read should succeed")
            .expect("the task exists")
            .task()
            .expect("the task is created")
            .clone()
    }

    /// Measures the record after `step`, keeps the largest, and holds it to
    /// the materialized bound: a step that checks no bound must not take an
    /// admitted record past it either.
    async fn measure(&mut self, scope: &AgentTaskScope, step: &'static str) -> usize {
        let size = self.stored(scope).await.materialized_size_bytes();
        if size > self.largest.0 {
            self.largest = (size, step);
        }
        assert!(
            size <= AGENT_TASK_MATERIALIZED_MAX_BYTES,
            "{step} took the record to {size} bytes, past the {AGENT_TASK_MATERIALIZED_MAX_BYTES}-byte \
             bound; the largest seen is {} bytes, at {}",
            self.largest.0,
            self.largest.1
        );
        size
    }

    /// Fails the test on a step the task refused, naming the largest record
    /// seen before it against the materialized bound.
    fn refused(&self, step: &str, code: &str) -> ! {
        panic!(
            "{step} was refused {code}; the largest record seen is {} of \
             {AGENT_TASK_MATERIALIZED_MAX_BYTES} bytes, at {}",
            self.largest.0, self.largest.1
        )
    }

    /// Delivers one exchange a run sends its task, as the run's transport
    /// would, and answers the task's result.
    async fn deliver(&self, envelope: &AgentExchangeEnvelope) -> rakka_agent::AgentExchangeResult {
        use rakka_agent::AgentExchangeTransport as _;
        self.task_transport
            .deliver(envelope)
            .await
            .expect("the task answers")
            .result()
            .clone()
    }
}

#[tokio::test]
async fn the_growth_reserve_holds_the_worst_case_lifecycle() {
    // Issue #305's final review (I2): the reserve promises that a task the
    // entity admits is never refused its own lifecycle for want of room.
    // This drives the widest lifecycle the reserve is said to cover, on a
    // task admitted as close to the reserve line as admission allows: the
    // longest tenant, agent and task ids; every dependency the task may
    // declare, each registered and then resolved; a hold on record; a
    // deployment cap binding every conserved dimension, so every cap records
    // the deployment as its binder; a rejection; a handoff in flight, so two
    // capped escrow children are open; a stop at the target's cap; and a
    // cancellation under the longest reason.
    //
    // Measured on 2026-12-24, the lifecycle grows the record by 8,361 bytes
    // (the largest record is 31,913 of 32,768 under the 9 KiB reserve). Under
    // the earlier 6 KiB reserve the handoff was refused. The figure prints
    // with `--nocapture`, and every failure message carries the largest seen.
    let mut world = WorstCase::new().await;
    let line = AGENT_TASK_MATERIALIZED_MAX_BYTES - AGENT_TASK_STATE_GROWTH_RESERVE_BYTES;

    // Admission as close to the line as it allows. A probe of the same width
    // measures the record, and the input's padding fills the rest: each byte
    // of padding is one byte of record.
    let probe = world.ids.task('q');
    world.create(&probe, 0).await.expect("the probe admits");
    let probed = world.stored(&probe).await.materialized_size_bytes();
    assert!(probed < line, "the probe starts below the line: {probed}");
    let scope = world.ids.task('k');
    let mut padding = line - probed;
    loop {
        match world.create(&scope, padding).await {
            Ok(()) => break,
            Err(code) => {
                assert_eq!(code, "task-state-too-large");
                padding -= 1;
            }
        }
    }
    let admitted = world.measure(&scope, "admission").await;
    assert!(
        line - admitted <= 8,
        "admitted at {admitted} bytes, within 8 of the {line}-byte line"
    );

    // Every edge's registration settles: each upstream's receipt sets the
    // edge's marker, as a real upstream does. Written as that receipt would
    // leave it, so this fixture needs no upstream entities.
    let id = scope.persistence_id();
    let record = world
        .fx
        .tasks
        .load(&id)
        .await
        .expect("the store loads")
        .expect("the record exists");
    let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
    for edge in encoded["task"]["dependencies"]
        .as_object_mut()
        .expect("the dependencies are a map")
        .values_mut()
    {
        edge["registration_settled"] = serde_json::Value::Bool(true);
    }
    let state = serde_json::from_value(encoded).expect("the rewritten state decodes");
    world
        .fx
        .tasks
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the registered state is written");
    world.measure(&scope, "every registration settled").await;

    // Every dependency but the last resolves; the last one's resolution
    // decides the assignment, and the gate holds it under the longest code.
    for index in 0..AGENT_TASK_MAX_DEPENDENCIES {
        let held = index + 1 == AGENT_TASK_MAX_DEPENDENCIES;
        if held {
            world
                .gate
                .answer(rakka_agent::testkit::ScriptedWorkAnswer::Hold(
                    "h".repeat(rakka_agent::AGENT_WORK_HOLD_CODE_MAX_BYTES),
                ));
        }
        let upstream = format!("upstream-{index:02}");
        world
            .apply(
                &scope,
                AgentTaskEntityCommand::RecordDependencyOutcome {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::Command,
                        [world.ids.tenant.as_str(), scope.task().as_str(), &upstream],
                    )
                    .expect("operation id should be derivable"),
                    dependency: AgentTaskId::new(&upstream).expect("the task id is valid"),
                    outcome: AgentTaskDependencyOutcome::Completed,
                },
            )
            .await
            .unwrap_or_else(|code| world.refused("a dependency's resolution", &code));
    }
    let held = world.stored(&scope).await;
    assert_eq!(
        held.last_refusal
            .as_ref()
            .map(|refusal| refusal.reason.code()),
        Some("work-held")
    );
    world
        .measure(&scope, "every dependency resolved, held")
        .await;

    // The gate starts it under the deployment's cap: the source's run takes
    // the task, and the run's escrow records every cap as the deployment's.
    world
        .gate
        .answer(rakka_agent::testkit::ScriptedWorkAnswer::Start(
            deployment_ceilings(),
        ));
    world
        .entity(&scope)
        .await
        .settle_side_effects(&world.fx.task_router, world.fx.now())
        .await
        .unwrap_or_else(|error| world.refused("the source's assignment", error.code()));
    let assigned = world.stored(&scope).await;
    assert_eq!(assigned.status, AgentTaskStatus::InProgress);
    let source_run = world.ids.run(&scope, &world.ids.source, 1);
    world.measure(&scope, "the source's run assigned").await;

    // The source's proposal is rejected, with the longest detail the rule
    // gives and the longest causation id a rejection keeps.
    let proposal_id =
        rakka_agent::proposal_operation_id(&source_run, 1).expect("the proposal id derives");
    let definition = worst_case_definition();
    let key = widest_pointer()[1..].to_string();
    let proposal = AgentTaskResultProposal {
        proposal_id: proposal_id.clone(),
        agent: world.ids.source.clone(),
        run: source_run.run().clone(),
        generation: AgentAssignmentGeneration::new(1),
        definition_id: definition.definition_id.clone(),
        definition_version: definition.version,
        result_schema: definition.result_schema.clone(),
        content: AgentTaskContent::inline(serde_json::json!({ key: i64::MIN }))
            .expect("the result is inline-bounded"),
        evidence: Vec::new(),
        causation_id: AgentCausationId::new("c".repeat(rakka_agent::AGENT_IDENTITY_MAX_LENGTH)),
        proposed_at: world.fx.now(),
    };
    let envelope = AgentExchangeEnvelope::new(
        proposal_id.clone(),
        AgentExchangeKind::ResultProposal,
        AgentEntityAddress::Run(source_run.clone()),
        AgentEntityAddress::Task(scope.clone()),
        AgentExchangePayload::encode(AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE, &proposal)
            .expect("the proposal payload is bounded"),
        AgentCorrelationId::new(proposal_id.as_str()),
        world.fx.now(),
    )
    .expect("the proposal envelope should be valid");
    let result = world.deliver(&envelope).await;
    assert_eq!(
        result.status().rejection_code(),
        Some("integer-out-of-range"),
        "the rule refuses the proposal: {result:?}"
    );
    let rejected = world.stored(&scope).await;
    assert_eq!(rejected.rejection_count, 1, "the proposal was rejected");
    world.measure(&scope, "a rejection on record").await;

    // The source hands the task to the target. The source's escrow child
    // stays open beside the target's, and both record the deployment's caps.
    world
        .apply(
            &scope,
            AgentTaskEntityCommand::RecordHandoff {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::Command,
                    [world.ids.tenant.as_str(), scope.task().as_str(), "handoff"],
                )
                .expect("operation id should be derivable"),
                request: Box::new(rakka_agent::AgentTaskHandoffRequest {
                    handoff: rakka_agent::AgentHandoffId::new("handoff-1")
                        .expect("the handoff id is valid"),
                    source_agent: world.ids.source.clone(),
                    source_run: source_run.run().clone(),
                    source_generation: AgentAssignmentGeneration::new(1),
                    target: world.ids.target.clone(),
                    target_task_definition: definition.definition_id.clone(),
                    result_schema: None,
                    reason: "needs billing authority".to_string(),
                    policy_revision: AgentRevisionNumber::INITIAL,
                    context: Vec::new(),
                    knowledge_spaces: BTreeSet::new(),
                    read_capabilities: BTreeSet::new(),
                }),
            },
        )
        .await
        .unwrap_or_else(|code| world.refused("the handoff", &code));
    let handed = world.stored(&scope).await;
    assert_eq!(
        handed
            .handoff
            .as_deref()
            .and_then(|handoff| handoff.target_generation)
            .map(|generation| generation.get()),
        Some(2),
        "the target was offered the task"
    );
    assert_eq!(
        handed.escrow.outstanding().count(),
        2,
        "two children are open"
    );
    world.measure(&scope, "a handoff in flight").await;

    // The target's run stops at its cap while the ledger has more: the task
    // records the stop, and that the deployment's figure bound it.
    let target_run = world.ids.run(&scope, &world.ids.target, 2);
    let request = rakka_agent::AgentBudgetTopUpRequest {
        run: target_run.clone(),
        generation: AgentAssignmentGeneration::new(2),
        sequence: 1,
        exhaustion: rakka_agent::AgentBudgetExhaustion::new(
            rakka_agent::AgentBudgetDimension::LoopIterations,
            u64::from(u32::MAX - 1),
            u64::from(u32::MAX - 1),
        ),
    };
    let operation_id = AgentOperationId::new(
        AgentOperationKind::BudgetAllocation,
        [world.ids.tenant.as_str(), target_run.run().as_str(), "1"],
    )
    .expect("the operation id derives");
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::BudgetAllocation,
        AgentEntityAddress::Run(target_run.clone()),
        AgentEntityAddress::Task(scope.clone()),
        AgentExchangePayload::encode(rakka_agent::AGENT_BUDGET_TOP_UP_PAYLOAD_TYPE, &request)
            .expect("the request encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        world.fx.now(),
    )
    .expect("the envelope builds");
    let result = world.deliver(&envelope).await;
    assert!(
        result.is_accepted(),
        "the ledger answers the top-up: {result:?}"
    );
    let stopped = world.stored(&scope).await;
    assert_eq!(
        stopped.agent_cap_stop,
        Some(AgentAssignmentGeneration::new(2))
    );
    assert_eq!(
        stopped.cap_stop_bound_by,
        Some(rakka_agent::AgentRunCapBinder::Deployment)
    );
    world.measure(&scope, "a stop at the target's cap").await;

    // The task ends: a cancellation under the longest reason a task keeps.
    world
        .apply(
            &scope,
            AgentTaskEntityCommand::Cancel {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::Command,
                    [world.ids.tenant.as_str(), scope.task().as_str(), "cancel"],
                )
                .expect("operation id should be derivable"),
                reason: "c".repeat(rakka_agent::AGENT_TASK_DETAIL_MAX_LENGTH),
            },
        )
        .await
        .unwrap_or_else(|code| world.refused("the cancellation", &code));
    world.measure(&scope, "a cancellation requested").await;

    let (largest, step) = world.largest;
    eprintln!(
        "the worst case's largest record: {largest} of {AGENT_TASK_MATERIALIZED_MAX_BYTES} bytes, \
         at {step}; admitted at {admitted}, reserve {AGENT_TASK_STATE_GROWTH_RESERVE_BYTES}"
    );
}

/// [`Fixture::propose_rejected`], but surfacing delivery errors instead of
/// panicking — what a sweep needs, because an armed crash point kills the
/// task's owner mid-decision and the injected loss is the point.
impl Fixture {
    async fn try_propose_rejected(&self, proposal_id: &str) -> Result<(), String> {
        let operation_id = AgentOperationId::new(
            AgentOperationKind::ResultProposal,
            [TENANT, TASK, proposal_id],
        )
        .expect("operation id should be derivable");

        let definition = task_definition();
        let proposal = AgentTaskResultProposal {
            proposal_id: operation_id.clone(),
            agent: agent_id(),
            run: run_scope().run().clone(),
            generation: AgentAssignmentGeneration::new(1),
            definition_id: definition.definition_id.clone(),
            definition_version: definition.version,
            result_schema: definition.result_schema.clone(),
            content: AgentTaskContent::inline(serde_json::json!({ "answer": "" }))
                .expect("the result is inline-bounded"),
            evidence: vec![artifact(&format!("evidence-{proposal_id}"), 4096)],
            causation_id: AgentCausationId::new(format!("cause-{proposal_id}")),
            proposed_at: self.now(),
        };

        let now = self.now();
        let envelope = AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::ResultProposal,
            AgentEntityAddress::Run(run_scope()),
            AgentEntityAddress::Task(task_scope()),
            AgentExchangePayload::encode(AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE, &proposal)
                .expect("the proposal payload is bounded"),
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )
        .expect("the proposal envelope should be valid");

        let mut run = AgentExchangeHost::new(
            AgentEntityAddress::Run(run_scope()),
            RunAcceptanceProbe::accepting(),
            self.runs.clone(),
        );
        run.recover(self.now())
            .await
            .map_err(|error| error.to_string())?;
        run.initiate(now, move |_state| Ok(vec![envelope]))
            .await
            .map_err(|error| error.to_string())?;

        let now = self.now();
        drive_pending_exchanges(&mut run, &self.run_router, now)
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    }
}

/// One full drive of the churn, exactly as the ingress and the run would
/// redeliver it: the creation and every proposal carry the same operation ids
/// on every drive, so a re-drive is a redelivery, never new work.
async fn drive_churn(fx: &Fixture, rejections: u32) -> Result<(), String> {
    fx.create(
        AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
    )
    .await?;
    for index in 0..rejections {
        fx.try_propose_rejected(&index.to_string()).await?;
    }
    Ok(())
}

#[tokio::test]
async fn bounded_state_and_gapless_history_survive_any_owner_loss() {
    // Scenario 55 under the owner-kill sweep: kill the task's owner at every
    // durable write of a rejection churn, on both sides of the compare-and-set,
    // then redeliver the whole churn. Every crash converges on a materialized
    // record within its byte bound, exactly one durable decision per proposal,
    // and a gapless history sequence a cursor can never skip through. Three
    // rejections exercise every write class the twelve-rejection clean-path
    // test does; the task store is the only store this flow's crash windows
    // live in.
    const CHURN: u32 = 3;
    let reference = Fixture::new();
    reference.instantiate_agent().await;
    drive_churn(&reference, CHURN)
        .await
        .expect("the reference churn completes");
    let writes = reference.tasks.writes();
    assert!(
        writes >= 4,
        "the churn should make several durable writes, saw {writes}"
    );

    sweep_crash_points(writes, |nth, point| async move {
        let fx = Fixture::new();
        fx.instantiate_agent().await;

        fx.tasks.crash_at(nth, point);
        let _crashed = drive_churn(&fx, CHURN).await;

        // A new owner activates; everything is redelivered.
        fx.tasks.assert_crash_fired(nth, point);
        fx.tasks.survive();
        drive_churn(&fx, CHURN).await.unwrap_or_else(|error| {
            panic!("crash {point:?} at write {nth} did not converge: {error}")
        });

        let state = fx.durable_state().await;
        let task = state.task().expect("the task exists");
        assert_eq!(
            task.rejection_count, CHURN,
            "crash {point:?} at write {nth} double-counted a rejection"
        );
        assert!(
            task.materialized_size_bytes() <= AGENT_TASK_MATERIALIZED_MAX_BYTES,
            "crash {point:?} at write {nth} grew the materialized record past its bound"
        );
        assert!(
            state.pending_history().is_empty(),
            "crash {point:?} at write {nth} left owed history unflushed after convergence"
        );

        let (entries, _pages) = fx.read_history(4).await;
        let rejections = entries
            .iter()
            .filter(|entry| entry.kind == AgentTaskHistoryKind::ResultRejected)
            .count();
        assert_eq!(
            rejections, CHURN as usize,
            "crash {point:?} at write {nth} duplicated or dropped a rejection decision"
        );
        for (index, entry) in entries.iter().enumerate() {
            assert_eq!(
                entry.sequence.get(),
                index as u64 + 1,
                "crash {point:?} at write {nth} broke the history sequence"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn a_maximal_goal_bearing_continuous_task_stays_inside_its_bound() {
    // Slice 4.1's addition to scenario 55: the goal contract is a component
    // of the root task's bounded record, and its own serialized cap is what
    // keeps a maximal goal-bearing continuous configuration — definition,
    // wake policy, controller, escrow, and a spec filled to its collection
    // bounds — inside the materialized limit with the growth reserve intact.
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    let mut spec = common::goal_spec();
    spec.objective.summary = "s".repeat(rakka_agent::AGENT_GOAL_SUMMARY_MAX_LENGTH);
    for index in 0..rakka_agent::AGENT_GOAL_MAX_ALLOWED_REFS {
        spec.allowed_skills.insert(
            rakka_agent::AgentCapabilityId::new(format!("skill-{index:02}"))
                .expect("the id is valid"),
        );
        spec.allowed_tools.insert(
            rakka_agent::AgentToolId::new(format!("tool-{index:02}")).expect("the id is valid"),
        );
        spec.allowed_workflows.insert(
            rakka_agent::AgentWorkflowToolId::new(format!("flow-{index:02}"))
                .expect("the id is valid"),
        );
        spec.knowledge_spaces.insert(
            rakka_agent::KnowledgeSpaceId::new(format!("space-{index:02}"))
                .expect("the id is valid"),
        );
        spec.environments.insert(
            rakka_agent::AgentEnvironmentRef::new(format!("env-{index:02}"))
                .expect("the id is valid"),
        );
        // Required evidence has its own tighter cap: a spec demanding more
        // classes than one evaluation may present is statically
        // unsatisfiable and refused, so the maximal spec fills exactly the
        // satisfiable bound.
        if index < rakka_agent::AGENT_GOAL_EVALUATION_MAX_EVIDENCE {
            spec.required_evidence.insert(format!("class-{index:02}"));
        }
    }
    spec.delegation = Some(rakka_agent::AgentGoalDelegationBudget {
        max_depth: Some(4),
        max_fan_out: Some(8),
        max_descendants: Some(64),
        max_concurrent: Some(8),
    });
    // Slice 4.2's addition: a fully populated stagnation policy — both
    // thresholds and a per-trigger override — rides the same bounded spec.
    spec.stagnation =
        Some(rakka_agent::AgentPolicyRef::new("no-repeats").expect("the policy ref is valid"));
    spec.stagnation_policy = rakka_agent::AgentGoalStagnationPolicy {
        repeated_result_epochs: Some(3),
        no_progress_epochs: Some(5),
        default: rakka_agent::AgentGoalStagnationAction::Wait,
        overrides: [(
            rakka_agent::AgentStagnationTrigger::NoProgress,
            rakka_agent::AgentGoalStagnationAction::Escalate,
        )]
        .into_iter()
        .collect(),
    };

    fx.create_shaped(
        AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
        common::continuous_goal_mode(common::wake_policy()),
        Some(Box::new(common::goal_spec_draft(spec, true))),
    )
    .await
    .expect("the maximal goal-bearing creation admits");

    let entity = fx.entity().await;
    let state = entity.state().expect("the state is recovered");
    let task = state.task().expect("the task is created");
    assert!(task.goal_state.is_some(), "the goal record is held");
    assert!(
        task.materialized_size_bytes()
            <= AGENT_TASK_MATERIALIZED_MAX_BYTES
                - rakka_agent::AGENT_TASK_STATE_GROWTH_RESERVE_BYTES,
        "the admitted record must keep its growth reserve free: {} bytes",
        task.materialized_size_bytes()
    );
}

#[tokio::test]
async fn an_oversized_goal_spec_is_refused_at_creation() {
    // The spec's own bounds fail the whole creation closed: an over-long
    // summary trips its field bound, and a spec padded past the serialized
    // cap trips the size bound, both before anything is persisted.
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    let mut oversized = common::goal_spec();
    oversized.objective.summary = "s".repeat(rakka_agent::AGENT_GOAL_SUMMARY_MAX_LENGTH + 1);
    let error = fx
        .create_shaped(
            AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            Default::default(),
            Some(Box::new(common::goal_spec_draft(oversized, true))),
        )
        .await
        .expect_err("an over-long summary refuses the creation");
    assert_eq!(error, "goal-summary-too-long");

    let mut padded = common::goal_spec();
    padded.objective.summary = "s".repeat(rakka_agent::AGENT_GOAL_SUMMARY_MAX_LENGTH);
    for index in 0..rakka_agent::AGENT_GOAL_MAX_ALLOWED_REFS {
        padded.allowed_skills.insert(
            rakka_agent::AgentCapabilityId::new(format!("{index:02}-{}", "s".repeat(120)))
                .expect("the id is valid"),
        );
    }
    let error = fx
        .create_shaped(
            AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            Default::default(),
            Some(Box::new(common::goal_spec_draft(padded, true))),
        )
        .await
        .expect_err("a spec past its serialized cap refuses the creation");
    assert_eq!(error, "goal-spec-too-large");
}

/// A creation carrying the widest delegation provenance the structural
/// bounds admit — the full lineage chain, delegated scopes, bindings, a
/// budget, a deadline, and a result contract — still fits the task record
/// with its growth reserve, and every field survives to the snapshot.
#[tokio::test]
async fn the_widest_delegation_provenance_fits_the_task_record() {
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    let parent_run = rakka_agent::AgentRunScope::new(
        tenant(),
        agent_id(),
        rakka_agent::AgentRunId::new("parent-run-gen-1").expect("run id should be valid"),
    )
    .expect("run scope should be valid");
    let lineage: Vec<_> = (0..rakka_agent::AGENT_DELEGATION_MAX_LINEAGE)
        .map(|slot| {
            rakka_agent::delegation_id_for(&parent_run, 1, slot).expect("the delegation id derives")
        })
        .collect();
    // The ancestry is parallel to the lineage — one committing agent per
    // entry — so the widest provenance carries a full chain of realistic
    // agent identities besides the digests.
    let ancestors: Vec<_> = (0..rakka_agent::AGENT_DELEGATION_MAX_LINEAGE)
        .map(|index| {
            rakka_agent::AgentId::new(format!("specialist-coordinator-{index:02}"))
                .expect("agent id should be valid")
        })
        .collect();
    // The delegated scopes ride the provenance too, and a goal may declare up
    // to `AGENT_GOAL_MAX_ALLOWED_REFS` of each: the widest provenance a valid
    // configuration can produce carries both sets full, at the identity
    // bound's realistic width, so the record's growth reserve is proven for
    // the shape production can actually reach.
    let environments: std::collections::BTreeSet<_> = (0..rakka_agent::AGENT_GOAL_MAX_ALLOWED_REFS)
        .map(|index| {
            rakka_agent::AgentEnvironmentRef::new(format!(
                "shared-production-workspace-environment-{index:02}"
            ))
            .expect("environment ref should be valid")
        })
        .collect();
    let knowledge_spaces: std::collections::BTreeSet<_> = (0
        ..rakka_agent::AGENT_GOAL_MAX_ALLOWED_REFS)
        .map(|index| {
            rakka_agent::KnowledgeSpaceId::new(format!(
                "communal-knowledge-space-for-specialists-{index:02}"
            ))
            .expect("space id should be valid")
        })
        .collect();
    let provenance = rakka_agent::AgentTaskDelegationProvenance {
        environments,
        knowledge_spaces,
        read_capabilities: Default::default(),
        delegation: rakka_agent::delegation_id_for(&parent_run, 2, 0)
            .expect("the delegation id derives"),
        parent_task: AgentTaskId::new("goal-root").expect("task id should be valid"),
        parent_run,
        lineage,
        ancestors,
        // The chain above the delegation plus the delegation itself: depth
        // is always the lineage length plus one, which validation enforces.
        depth: rakka_agent::AGENT_DELEGATION_MAX_LINEAGE as u32 + 1,
        requested_skill: rakka_agent::AgentCapabilityId::new("translation")
            .expect("capability id should be valid"),
        capability_scopes: (0..8)
            .map(|index| {
                rakka_agent::AgentCapabilityId::new(format!("scope-{index}"))
                    .expect("capability id should be valid")
            })
            .collect(),
        credential_bindings: (0..8)
            .map(|index| {
                rakka_agent::AgentCredentialBindingRef::new(format!("binding-{index}"))
                    .expect("binding ref should be valid")
            })
            .collect(),
        result_schema: Some(schema("delegated-result")),
        budget: Some(rakka_agent::AgentGoalDelegationBudget {
            max_depth: Some(4),
            max_fan_out: Some(4),
            max_descendants: Some(64),
            max_concurrent: Some(8),
        }),
        deadline: Some(AgentTimestampMillis::new(9_999_999)),
    };
    provenance.validate().expect("the provenance is bounded");

    let creation = AgentTaskCreation {
        definition: task_definition(),
        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
        assignee: Some(agent_id()),
        team: None,
        goal: None,
        goal_mode: Default::default(),
        goal_spec: None,
        parent: Some(AgentTaskId::new("goal-root").expect("task id should be valid")),
        dependencies: Vec::new(),
        escrow: None,
        wake: None,
        delegation: Some(Box::new(provenance.clone())),
        telemetry: Default::default(),
    };

    let mut entity = fx.entity().await;
    let now = fx.now();
    entity
        .apply(
            AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, TASK, "1"],
                )
                .expect("operation id should be derivable"),
                creation: Box::new(creation),
            },
            &fx.task_router,
            now,
        )
        .await
        .expect("the widest delegated creation should fit the record");

    let state = fx.durable_state().await;
    let recorded = state
        .task()
        .expect("the task exists")
        .delegation
        .as_deref()
        .expect("the provenance is recorded")
        .clone();
    assert_eq!(recorded, provenance);

    // One ancestor past the structural bound refuses the whole creation.
    let mut too_deep = provenance;
    too_deep.lineage.push(
        rakka_agent::delegation_id_for(
            &rakka_agent::AgentRunScope::new(
                tenant(),
                agent_id(),
                rakka_agent::AgentRunId::new("parent-run-gen-2").expect("run id should be valid"),
            )
            .expect("run scope should be valid"),
            3,
            0,
        )
        .expect("the delegation id derives"),
    );
    assert_eq!(
        too_deep
            .validate()
            .expect_err("the lineage is too deep")
            .code(),
        "delegation-lineage-too-deep"
    );
}

/// A provenance that is lineage-valid but oversized — peer-supplied scope
/// collections past the serialized byte bound — refuses the whole creation:
/// the receiving surface holds network-supplied provenance to the same byte
/// discipline the parent-side record obeys, so a hostile peer cannot inflate
/// a child task's durable state.
#[tokio::test]
async fn an_oversized_delegation_provenance_refuses_the_creation() {
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    let parent_run = rakka_agent::AgentRunScope::new(
        tenant(),
        agent_id(),
        rakka_agent::AgentRunId::new("parent-run-gen-1").expect("run id should be valid"),
    )
    .expect("run scope should be valid");
    let provenance = rakka_agent::AgentTaskDelegationProvenance {
        environments: Default::default(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        delegation: rakka_agent::delegation_id_for(&parent_run, 2, 0)
            .expect("the delegation id derives"),
        parent_task: AgentTaskId::new("goal-root").expect("task id should be valid"),
        parent_run,
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        requested_skill: rakka_agent::AgentCapabilityId::new("translation")
            .expect("capability id should be valid"),
        capability_scopes: (0..256)
            .map(|index| {
                rakka_agent::AgentCapabilityId::new(format!("scope-{index:03}-{}", "x".repeat(32)))
                    .expect("capability id should be valid")
            })
            .collect(),
        credential_bindings: Vec::new(),
        result_schema: None,
        budget: None,
        deadline: None,
    };
    assert_eq!(
        provenance
            .validate()
            .expect_err("the provenance is oversized")
            .code(),
        "delegation-provenance-too-large"
    );

    let creation = AgentTaskCreation {
        definition: task_definition(),
        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
        assignee: Some(agent_id()),
        team: None,
        goal: None,
        goal_mode: Default::default(),
        goal_spec: None,
        parent: Some(AgentTaskId::new("goal-root").expect("task id should be valid")),
        dependencies: Vec::new(),
        escrow: None,
        wake: None,
        delegation: Some(Box::new(provenance)),
        telemetry: Default::default(),
    };
    let mut entity = fx.entity().await;
    let error = entity
        .apply(
            AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, TASK, "1"],
                )
                .expect("operation id should be derivable"),
                creation: Box::new(creation),
            },
            &fx.task_router,
            fx.now(),
        )
        .await
        .expect_err("the oversized provenance refuses the creation");
    assert_eq!(error.code(), "task-delegation-provenance-invalid");
}

/// A provenance whose parent run lives in a foreign tenant refuses the whole
/// creation: a delegated child lives in its parent's tenant, so a claim
/// otherwise is a forgery or a misrouting — never recorded for the
/// enforcement slices to trust.
#[tokio::test]
async fn a_cross_tenant_parent_run_refuses_the_creation() {
    let fx = Fixture::new();
    fx.instantiate_agent().await;

    let foreign_parent = rakka_agent::AgentRunScope::new(
        TenantId::new("evil"),
        agent_id(),
        rakka_agent::AgentRunId::new("parent-run-gen-1").expect("run id should be valid"),
    )
    .expect("run scope should be valid");
    let provenance = rakka_agent::AgentTaskDelegationProvenance {
        environments: Default::default(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        delegation: rakka_agent::delegation_id_for(&foreign_parent, 2, 0)
            .expect("the delegation id derives"),
        parent_task: AgentTaskId::new("goal-root").expect("task id should be valid"),
        parent_run: foreign_parent,
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        requested_skill: rakka_agent::AgentCapabilityId::new("translation")
            .expect("capability id should be valid"),
        capability_scopes: BTreeSet::new(),
        credential_bindings: Vec::new(),
        result_schema: None,
        budget: None,
        deadline: None,
    };
    provenance
        .validate()
        .expect("the provenance itself is structurally valid");

    let creation = AgentTaskCreation {
        definition: task_definition(),
        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the input is inline-bounded"),
        assignee: Some(agent_id()),
        team: None,
        goal: None,
        goal_mode: Default::default(),
        goal_spec: None,
        parent: Some(AgentTaskId::new("goal-root").expect("task id should be valid")),
        dependencies: Vec::new(),
        escrow: None,
        wake: None,
        delegation: Some(Box::new(provenance)),
        telemetry: Default::default(),
    };
    let mut entity = fx.entity().await;
    let error = entity
        .apply(
            AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, TASK, "1"],
                )
                .expect("operation id should be derivable"),
                creation: Box::new(creation),
            },
            &fx.task_router,
            fx.now(),
        )
        .await
        .expect_err("the cross-tenant parent run refuses the creation");
    assert_eq!(error.code(), "task-delegation-provenance-invalid");
}

// --- a gate fault on a handoff near the bound (issue #313) -------------------

/// The ids of tasks one test creates side by side: each is as wide as the
/// worst case's, so every record measures alike, byte for byte.
const SIDE_BY_SIDE: &str = "abcdefghijlmnoprstuvwxyz0123456789";

fn side_by_side(ids: &WorstCaseIds, index: usize) -> AgentTaskScope {
    ids.task(
        SIDE_BY_SIDE
            .chars()
            .nth(index)
            .expect("the test creates fewer tasks than it has ids"),
    )
}

/// The dependencies a handoff test's task declares: few enough that a task
/// with no input padding takes the widest transfer, and enough that padding
/// within the 8 KiB input can take one past the bound. Measured 2026-12-25:
/// with 24, the widest transfer adds about 7.5 KB to a 20.6 KB assigned
/// record.
const HANDOFF_TEST_DEPENDENCIES: usize = 24;

fn failing_target() -> rakka_agent::testkit::ScriptedWorkAnswer {
    rakka_agent::testkit::ScriptedWorkAnswer::Fail("unreachable".to_string())
}

#[tokio::test]
async fn a_gate_fault_refuses_a_handoff_whose_target_could_not_be_assigned() {
    // Issue #313. A gate fault skips the decision that offers a handoff's
    // target its assignment, and the transfer used to commit undecided. On a
    // task near the bound the transfer fit and the target's assignment did
    // not, so every later settle pass failed on it, and the task neither
    // flushed its history nor drove what it owed. Under a fault the handoff
    // is refused `task-state-too-large`, as the inline decision refused it
    // before #305, and the source keeps the task.
    let mut world = WorstCase::new().await;
    world.dependencies = HANDOFF_TEST_DEPENDENCIES;
    world.gate.answer_for(
        rakka_agent::AgentWorkOrigin::HandoffTarget,
        failing_target(),
    );

    // Two probes measure the record: one hands off under the fault, which
    // commits the transfer alone, and one with the target started, which
    // commits the transfer and the target's assignment. Each byte of input
    // padding is one byte of record.
    let alone = side_by_side(&world.ids, 0);
    world
        .admit_and_assign(&alone, 0)
        .await
        .expect("the probe admits");
    world
        .hand_off_widely(&alone)
        .await
        .expect("the probe's transfer commits under the fault");
    let transfer = world.stored(&alone).await.materialized_size_bytes();
    let assigned = side_by_side(&world.ids, 1);
    world
        .admit_and_assign(&assigned, 0)
        .await
        .expect("the probe admits");
    world.gate.answer_for(
        rakka_agent::AgentWorkOrigin::HandoffTarget,
        rakka_agent::testkit::ScriptedWorkAnswer::Start(deployment_ceilings()),
    );
    world
        .hand_off_widely(&assigned)
        .await
        .expect("the probe's transfer and target commit");
    let with_target = world.stored(&assigned).await.materialized_size_bytes();
    world.gate.answer_for(
        rakka_agent::AgentWorkOrigin::HandoffTarget,
        failing_target(),
    );
    let target = with_target - transfer;

    // The task: padded so the transfer fits with half the target's
    // assignment to spare, and the assignment does not.
    let padding = AGENT_TASK_MATERIALIZED_MAX_BYTES - transfer - target / 2;
    let scope = side_by_side(&world.ids, 2);
    world
        .admit_and_assign(&scope, padding)
        .await
        .expect("the task admits");
    let before = world.stored(&scope).await;

    let answer = world.hand_off_widely(&scope).await;
    assert_eq!(
        answer,
        Err("task-state-too-large".to_string()),
        "the handoff is refused, as the inline decision would have refused it"
    );
    assert_eq!(
        world.stored(&scope).await,
        before,
        "nothing committed: the source keeps the task"
    );
    world
        .entity(&scope)
        .await
        .settle_side_effects(&world.fx.task_router, world.fx.now())
        .await
        .expect("the task's settle pass carries on");
}

/// Every ceiling a deployment can set, at the widest figure each holds.
fn every_ceiling_at_its_widest() -> rakka_agent::AgentBudgetCeilings {
    rakka_agent::AgentBudgetCeilings {
        max_loop_iterations: Some(u32::MAX),
        max_model_calls: Some(u32::MAX),
        max_tool_calls: Some(u32::MAX),
        max_effects: Some(u32::MAX),
        max_effect_attempts: Some(u32::MAX),
        max_tokens: Some(u64::MAX),
        max_cost_micros: Some(u64::MAX),
        max_wall_clock_millis: Some(u64::MAX),
        max_active_millis: Some(u64::MAX),
        max_concurrent_effects: Some(u32::MAX),
    }
}

#[tokio::test]
async fn the_widest_handoff_a_gate_fault_lets_commit_still_assigns_its_target() {
    // Issue #313's room for the deployment's ceilings. Under a fault the
    // handoff is checked against the target's assignment as it would be with
    // no gate; a gate that later says start can widen that assignment. The
    // widest it gets: agents with no figures of their own, so the deployment
    // sets every cap and limit, each attributed to it, at the widest figure
    // each holds. The widest handoff a fault lets commit must still assign
    // its target once the gate starts it so.
    let mut world = WorstCase::with_budgets(
        rakka_agent::AgentBudgetCeilings::unbounded(),
        every_ceiling_at_its_widest(),
    )
    .await;
    world.dependencies = HANDOFF_TEST_DEPENDENCIES;
    world.gate.answer_for(
        rakka_agent::AgentWorkOrigin::HandoffTarget,
        failing_target(),
    );
    let widest_admitted = world.admit_widest(&side_by_side(&world.ids, 0)).await;

    // Search the padding: the widest task whose handoff the fault lets
    // commit. Each attempt is a fresh task of the same width.
    let mut next = 1;
    let mut attempt = |padding: usize| {
        let scope = side_by_side(&world.ids, next);
        next += 1;
        let world = &world;
        async move {
            world
                .admit_and_assign(&scope, padding)
                .await
                .expect("the task admits");
            (world.hand_off_widely(&scope).await, scope)
        }
    };
    let (refused, _) = attempt(widest_admitted).await;
    assert_eq!(
        refused,
        Err("task-state-too-large".to_string()),
        "the widest admitted task cannot take the transfer and its target"
    );
    let (mut commits, mut refuses) = (0, widest_admitted);
    let mut committed = None;
    while refuses - commits > 1 {
        let middle = commits + (refuses - commits) / 2;
        match attempt(middle).await {
            (Ok(()), scope) => {
                commits = middle;
                committed = Some(scope);
            }
            (Err(code), _) => {
                assert_eq!(code, "task-state-too-large");
                refuses = middle;
            }
        }
    }
    let scope = committed.expect("some handoff commits under the fault");
    eprintln!(
        "the widest handoff a fault lets commit leaves a {}-byte record",
        world.stored(&scope).await.materialized_size_bytes()
    );

    // The gate recovers and starts the target under the widest ceilings.
    world.gate.answer_for(
        rakka_agent::AgentWorkOrigin::HandoffTarget,
        rakka_agent::testkit::ScriptedWorkAnswer::Start(every_ceiling_at_its_widest()),
    );
    world
        .entity(&scope)
        .await
        .settle_side_effects(&world.fx.task_router, world.fx.now())
        .await
        .expect("the target's assignment fits");
    let task = world.stored(&scope).await;
    assert_eq!(
        task.handoff
            .as_deref()
            .and_then(|handoff| handoff.target_generation)
            .map(|generation| generation.get()),
        Some(2),
        "the target was offered the task"
    );
    eprintln!(
        "with the target assigned under the widest ceilings: {} bytes",
        task.materialized_size_bytes()
    );
}
