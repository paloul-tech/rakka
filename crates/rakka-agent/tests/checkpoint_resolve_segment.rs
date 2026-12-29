//! When a checkpoint's resolution leaves its trace: on the call whose
//! transition committed it, exactly once, whatever the settle pass after it
//! did.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{CrashPoint, DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    load_agent_run_state, AgentApprovalDecision, AgentCheckpoint, AgentCheckpointDecision,
    AgentEffectPolicies, AgentEffectResolution, AgentEffectSpec, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentReconciliationDecision, AgentRunEffect, AgentRunEffectOutcome,
    AgentRunEntityCommand, AgentRunEntityReply, AgentRunEntityStore, AgentRunError, AgentRunMemory,
    AgentRunScope, AgentRunState, AgentRunStatus, AgentSchemaPolicy, AgentSegmentOperation,
    AgentTaskContent, AgentTelemetrySegment, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    InMemoryAgentRunEffectSink, InMemoryAgentSegmentSink, InMemoryContextSnapshotStore,
    InMemorySessionMemoryStore, MemoryError, MemoryFuture, SessionMemoryCursor, SessionMemoryEntry,
    SessionMemoryPage, SessionMemoryStore, SessionPurgeOutcome, SessionRetentionPolicy,
    ATTR_AGENT_TELEMETRY_LINK_KIND, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
    LINK_KIND_PARKED_CHECKPOINT, LINK_KIND_RESUME_REQUEST,
};
use rakka_agent_workflow::{AgentTelemetryContext, AgentTimestampMillis, PrincipalRef};
use rakka_persistence::{
    DurableError, DurableStateStore, PersistenceId, Revision, StateRecord, StoreFuture,
};

mod common;

use common::*;

const INGRESS_PARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
const REQUEST_PARENT: &str = "00-1bf7651916cd43dd8448eb211c80319d-c7ad6b7169203332-01";

fn context(trace_parent: &str) -> AgentTelemetryContext {
    AgentTelemetryContext {
        trace_parent: Some(trace_parent.to_string()),
        ..AgentTelemetryContext::default()
    }
}

/// A fixture whose one tool is checkpoint-required, so the run parks on an
/// approval before anything dispatches.
fn checkpointed_fixture() -> Fixture {
    fixture_with_tool_spec(AgentEffectSpec::non_idempotent().with_checkpoint_required())
}

/// A fixture whose one tool is non-idempotent and ungated, so an attempt
/// reported ambiguous parks the run on a reconciliation checkpoint.
fn reconciliation_fixture() -> Fixture {
    fixture_with_tool_spec(AgentEffectSpec::non_idempotent())
}

/// A tool-calling turn and a proposing turn, over one tool of `spec`.
fn fixture_with_tool_spec(spec: AgentEffectSpec) -> Fixture {
    use std::sync::atomic::AtomicU64;

    let tool = AgentToolId::new("charge-card").expect("tool id");
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(tool.clone(), spec)
        .expect("the tool spec is valid");
    Fixture::with_sink(
        ScriptedDispatcher::new()
            .with_turn(
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                    .with_text("Charging the card.")
                    .with_tool_call(
                        AgentToolCallRequest::new(
                            AgentToolCallId::new("call-1").expect("call id"),
                            tool,
                            serde_json::json!({ "amount": 42 }),
                        )
                        .expect("the tool call is bounded"),
                    ),
            )
            .with_turn(
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                    .with_text("Done.")
                    .with_proposal(
                        AgentTaskContent::inline(serde_json::json!({ "answer": "charged" }))
                            .expect("the proposal is inline-bounded"),
                    ),
            ),
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
}

/// Parks a traced run on its approval checkpoint and answers the checkpoint
/// and the effect it gates.
async fn park(fx: &Fixture) -> (rakka_agent::AgentCheckpoint, AgentRunEffect) {
    fx.instantiate_agent().await;
    fx.create_task_traced(context(INGRESS_PARENT)).await;
    fx.pump().await.expect("the run parks on its checkpoint");
    parked(fx).await
}

/// The one open checkpoint of a parked run, and the effect it gates, read
/// from the durable record.
async fn parked(fx: &Fixture) -> (rakka_agent::AgentCheckpoint, AgentRunEffect) {
    let state = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists");
    let loop_state = state.loop_state().expect("the loop exists");
    let checkpoint = loop_state
        .open_checkpoints()
        .first()
        .expect("the approval checkpoint is open")
        .clone();
    let effect = loop_state
        .effects()
        .iter()
        .find(|effect| effect.effect_id == checkpoint.bound_effect.effect_id)
        .expect("the gated effect is on the loop")
        .clone();
    (checkpoint, effect)
}

fn approve(checkpoint: &rakka_agent::AgentCheckpoint, key: &str) -> AgentRunEntityCommand {
    decide(
        checkpoint,
        key,
        AgentApprovalDecision::Approve {
            credential_binding: None,
            expires_at: AgentTimestampMillis::new(1_000_000),
            allowed_use_count: 1,
        },
    )
}

fn deny(checkpoint: &rakka_agent::AgentCheckpoint, key: &str) -> AgentRunEntityCommand {
    decide(
        checkpoint,
        key,
        AgentApprovalDecision::Deny {
            reason: "not-authorized".to_string(),
        },
    )
}

fn decide(
    checkpoint: &rakka_agent::AgentCheckpoint,
    key: &str,
    decision: AgentApprovalDecision,
) -> AgentRunEntityCommand {
    AgentRunEntityCommand::ResolveCheckpoint {
        operation_id: AgentOperationId::for_agent(
            AgentOperationKind::CheckpointResolution,
            &agent_scope(),
            key,
        )
        .expect("the decision key derives"),
        checkpoint_id: checkpoint.checkpoint_id.clone(),
        resolver: PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "approver".to_string(),
            display_name: None,
        },
        decision: Box::new(AgentCheckpointDecision::Approval(decision)),
        telemetry: context(REQUEST_PARENT),
    }
}

fn closed(sink: &InMemoryAgentSegmentSink, wanted: &str) -> Vec<AgentTelemetrySegment> {
    sink.segments()
        .into_iter()
        .filter(|segment| match wanted {
            "resolve" => matches!(segment.operation, AgentSegmentOperation::CheckpointResolve),
            "resume" => matches!(segment.operation, AgentSegmentOperation::RunResume),
            other => panic!("unknown segment class {other}"),
        })
        .collect()
}

/// The resolution of one clean call: how many resolve and resume segments a
/// resolution closes when nothing goes wrong. The measure every other arm is
/// held to.
async fn clean_resolution() -> (usize, usize) {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = checkpointed_fixture().with_segments(sink.clone());
    let (checkpoint, _) = park(&fx).await;
    let resumes_before = closed(&sink, "resume").len();
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let reply = run
        .apply(approve(&checkpoint, "d1"), &fx.router, fx.now())
        .await
        .expect("the decision applies");
    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
    (
        closed(&sink, "resolve").len(),
        closed(&sink, "resume").len() - resumes_before,
    )
}

#[tokio::test]
async fn a_conflict_point_loses_the_armed_write_with_a_revision_conflict() {
    use rakka_persistence::{DurableError, DurableStateStore};

    let fx = checkpointed_fixture();
    park(&fx).await;
    let id = run_scope().persistence_id();
    let before = fx
        .runs
        .load(&id)
        .await
        .expect("loads")
        .expect("the run exists");
    fx.runs.crash_at(1, CrashPoint::ConflictBeforeWrite);
    let lost = fx
        .runs
        .compare_and_set(&id, before.revision, before.state)
        .await
        .expect_err("a second writer moved the record first");
    fx.runs
        .assert_crash_fired(1, CrashPoint::ConflictBeforeWrite);
    fx.runs.survive();
    assert!(
        matches!(lost, DurableError::RevisionConflict { .. }),
        "{lost:?}"
    );
    let after = fx
        .runs
        .load(&id)
        .await
        .expect("loads")
        .expect("the run exists");
    assert_ne!(
        after.revision, before.revision,
        "the second writer's write is what moved the record"
    );
}

#[tokio::test]
async fn a_resolution_whose_settle_pass_loses_a_write_still_leaves_its_trace_once() {
    let (clean_resolves, clean_resumes) = clean_resolution().await;
    assert_eq!(clean_resolves, 1, "the measure itself");

    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = checkpointed_fixture().with_segments(sink.clone());
    let (checkpoint, effect) = park(&fx).await;
    let resumes_before = closed(&sink, "resume").len();

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    // Write 1 is the resolving transition. Write 2 is the settle pass's
    // first compare-and-set, which a second writer beats.
    fx.runs.crash_at(2, CrashPoint::ConflictBeforeWrite);
    let first = run
        .apply(approve(&checkpoint, "d1"), &fx.router, fx.now())
        .await;
    fx.runs
        .assert_crash_fired(2, CrashPoint::ConflictBeforeWrite);
    fx.runs.survive();
    assert!(
        first.is_err(),
        "the settle pass lost its write, and the call says so: {first:?}"
    );

    // The resolution is durable, so its trace exists: once, under the
    // identity the park linked forward to, a child of the run's ingress, and
    // linking the parked span and the request.
    let resolved = closed(&sink, "resolve");
    assert_eq!(resolved.len(), 1, "{:?}", sink.operations());
    let identity =
        AgentCheckpoint::resolve_span_identity(&effect.telemetry, &checkpoint.checkpoint_id)
            .expect("the resolve identity derives");
    assert_eq!(
        resolved[0].span_id.as_deref(),
        Some(identity.span_id.as_str())
    );
    assert_eq!(
        resolved[0].telemetry.trace_parent.as_deref(),
        Some(INGRESS_PARENT),
        "the run's context was read before the write that dropped the cached record"
    );
    for kind in [LINK_KIND_PARKED_CHECKPOINT, LINK_KIND_RESUME_REQUEST] {
        assert!(
            resolved[0].telemetry.span_links.iter().any(|link| {
                link.attributes.get(ATTR_AGENT_TELEMETRY_LINK_KIND) == Some(&kind.to_string())
            }),
            "a `{kind}` link: {:?}",
            resolved[0].telemetry.span_links
        );
    }

    // The re-drive finds the operation applied, resolves nothing, and closes
    // no second resolve segment.
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let replay = run
        .apply(approve(&checkpoint, "d1"), &fx.router, fx.now())
        .await
        .expect("the replay answers");
    assert!(
        matches!(replay, AgentRunEntityReply::Duplicate { .. }),
        "{replay:?}"
    );
    assert_eq!(
        closed(&sink, "resolve").len(),
        clean_resolves,
        "a duplicate resolved nothing and closes nothing"
    );
    assert_eq!(
        closed(&sink, "resume").len() - resumes_before,
        clean_resumes,
        "across the errored call and its re-drive, the wait's end is recorded as often as a \
         clean call records it"
    );
}

/// Parks a traced run on a reconciliation checkpoint: the model call is
/// answered, and the tool attempt it asked for is reported ambiguous.
async fn park_indeterminate(fx: &Fixture) -> (AgentCheckpoint, AgentRunEffect) {
    fx.instantiate_agent().await;
    fx.create_task_traced(context(INGRESS_PARENT)).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");
    let tool = run
        .state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.request.tool_call().is_some())
        .expect("the tool effect exists")
        .clone();
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: tool
                .result_operation_id(&run_scope())
                .expect("the operation id derives"),
            effect_id: tool.effect_id.clone(),
            generation: tool.generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(AgentRunEffectOutcome::indeterminate(
                "connection-lost",
                "the worker died mid-invocation",
            )),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the ambiguity records");
    parked(fx).await
}

/// The operator's word that the ambiguous attempt completed: the decision
/// whose own transition ends the tool wait, so the settle pass after it
/// records the turn.
fn confirm_completed(checkpoint: &AgentCheckpoint, key: &str) -> AgentRunEntityCommand {
    AgentRunEntityCommand::ResolveCheckpoint {
        operation_id: AgentOperationId::for_agent(
            AgentOperationKind::CheckpointResolution,
            &agent_scope(),
            key,
        )
        .expect("the decision key derives"),
        checkpoint_id: checkpoint.checkpoint_id.clone(),
        resolver: PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "operator".to_string(),
            display_name: None,
        },
        decision: Box::new(AgentCheckpointDecision::Reconciliation(
            AgentReconciliationDecision::ConfirmedCompleted {
                resolution: Box::new(AgentEffectResolution::ConfirmedExecuted {
                    outcome: Box::new(AgentRunEffectOutcome::Tool {
                        call_id: AgentToolCallId::new("call-1").expect("call id"),
                        content: AgentTaskContent::inline(serde_json::json!({ "receipt": "r-9" }))
                            .expect("the content is inline-bounded"),
                    }),
                }),
            },
        )),
        telemetry: context(REQUEST_PARENT),
    }
}

/// A session store behind an outage switch: appends fail while `down` is
/// thrown, and reads and purges pass through. A settle pass that owes the
/// store an entry surfaces the outage as a memory error, which is a failure
/// `apply` re-answers against a re-read record.
#[derive(Clone, Default)]
struct OutageSessions {
    inner: InMemorySessionMemoryStore,
    down: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
}

impl SessionMemoryStore for OutageSessions {
    fn backend_name(&self) -> &'static str {
        "outage-sessions"
    }

    fn append<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        entry: &'a SessionMemoryEntry,
    ) -> MemoryFuture<'a, SessionMemoryEntry> {
        if self.down.load(Ordering::SeqCst) {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Box::pin(async {
                Err(MemoryError::Backend {
                    backend: "outage-sessions".to_string(),
                    message: "the session store is unreachable".to_string(),
                })
            });
        }
        self.inner.append(scope, entry)
    }

    fn read<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        cursor: SessionMemoryCursor,
    ) -> MemoryFuture<'a, SessionMemoryPage> {
        self.inner.read(scope, cursor)
    }

    fn purge_run<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        policy: &'a SessionRetentionPolicy,
        terminal_at: AgentTimestampMillis,
        now: AgentTimestampMillis,
    ) -> MemoryFuture<'a, SessionPurgeOutcome> {
        self.inner.purge_run(scope, policy, terminal_at, now)
    }
}

/// The fixture's run store behind a one-shot load outage: once `armed`, the
/// next load fails as a store outage would, and every other call passes
/// through to the same durable record.
#[derive(Clone)]
struct RereadOutage {
    inner: RunStore,
    armed: Arc<AtomicBool>,
    failed: Arc<AtomicUsize>,
}

impl DurableStateStore<AgentRunState> for RereadOutage {
    fn backend_name(&self) -> &'static str {
        "reread-outage"
    }

    fn load<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
    ) -> StoreFuture<'a, Option<StateRecord<AgentRunState>>> {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.failed.fetch_add(1, Ordering::SeqCst);
            return Box::pin(async {
                Err(DurableError::store(
                    "reread-outage",
                    "the run store is unreachable",
                ))
            });
        }
        self.inner.load(persistence_id)
    }

    fn compare_and_set<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
        state: AgentRunState,
    ) -> StoreFuture<'a, StateRecord<AgentRunState>> {
        self.inner
            .compare_and_set(persistence_id, expected_revision, state)
    }

    fn delete<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
    ) -> StoreFuture<'a, Revision> {
        self.inner.delete(persistence_id, expected_revision)
    }
}

/// A resolution whose settle pass fails in a way the call re-answers, and
/// whose re-read of the record then fails too, still leaves its trace on
/// that call: the transition committed before either fault, and the
/// segment's subject is the transition. The call answers the re-read's
/// error, and the re-drive, a duplicate, closes nothing more.
///
/// A lost compare-and-set is not the first fault here, because `apply`
/// answers a persistence failure as it stands and never re-reads for one.
/// A memory outage is re-answered, so the settle pass meets one: the
/// confirmed attempt ends the tool wait in the resolving transition, and the
/// turn it records owes the session store its entries.
#[tokio::test]
async fn a_resolution_whose_re_read_fails_after_its_settle_pass_still_leaves_its_trace_once() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let sessions = OutageSessions::default();
    let fx = reconciliation_fixture()
        .with_segments(sink.clone())
        .with_memory(AgentRunMemory::new(
            Arc::new(sessions.clone()),
            Arc::new(InMemoryContextSnapshotStore::new()),
        ));
    let (checkpoint, effect) = park_indeterminate(&fx).await;

    // The resolving entity reads its record through a store whose next load
    // fails, and the session store is down for the settle pass.
    let store = RereadOutage {
        inner: fx.runs.clone(),
        armed: Arc::new(AtomicBool::new(false)),
        failed: Arc::new(AtomicUsize::new(0)),
    };
    let mut run = AgentRunEntityStore::new(run_scope(), store.clone(), fx.effects.clone())
        .with_effect_policies(fx.policies.clone())
        .with_memory(fx.memory.clone().expect("the fixture wires memory"))
        .with_segments(sink.clone());
    run.recover(fx.now()).await.expect("the run recovers");
    let resumes_before = closed(&sink, "resume").len();
    sessions.down.store(true, Ordering::SeqCst);
    store.armed.store(true, Ordering::SeqCst);
    let first = run
        .apply(confirm_completed(&checkpoint, "d1"), &fx.router, fx.now())
        .await;
    assert!(
        sessions.refused.load(Ordering::SeqCst) > 0,
        "the settle pass after the resolution met the session outage"
    );
    assert_eq!(
        store.failed.load(Ordering::SeqCst),
        1,
        "the settle pass's error was re-answered, and the re-read failed"
    );
    assert!(
        matches!(first, Err(AgentRunError::Choreography(_))),
        "the call answers the re-read's error: {first:?}"
    );
    let state = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists");
    assert!(
        state
            .loop_state()
            .expect("the loop exists")
            .open_checkpoints()
            .is_empty(),
        "the resolution committed before either fault"
    );

    // The resolution is durable, so its trace exists: once, under the
    // identity the park linked forward to.
    let resolved = closed(&sink, "resolve");
    assert_eq!(resolved.len(), 1, "{:?}", sink.operations());
    let identity =
        AgentCheckpoint::resolve_span_identity(&effect.telemetry, &checkpoint.checkpoint_id)
            .expect("the resolve identity derives");
    assert_eq!(
        resolved[0].span_id.as_deref(),
        Some(identity.span_id.as_str())
    );

    // With both stores back, the re-drive finds the operation applied,
    // resolves nothing, and closes no second resolve segment.
    sessions.down.store(false, Ordering::SeqCst);
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let replay = run
        .apply(confirm_completed(&checkpoint, "d1"), &fx.router, fx.now())
        .await
        .expect("the replay answers");
    assert!(
        matches!(replay, AgentRunEntityReply::Duplicate { .. }),
        "{replay:?}"
    );
    assert_eq!(
        closed(&sink, "resolve").len(),
        1,
        "a duplicate resolved nothing and closes nothing: {:?}",
        sink.operations()
    );
    // A clean confirmation's settle pass parks the run on its next model
    // call before the run is asked what holds it, so it closes no resume
    // segment, and neither call here closes one either.
    assert_eq!(
        closed(&sink, "resume").len(),
        resumes_before,
        "{:?}",
        sink.operations()
    );
}

/// A resolution whose settle pass fails in a way the call re-answers, and
/// whose re-read works, leaves its trace once too. The record read again no
/// longer holds the checkpoint, because this command resolved it: what the
/// command found is what its first pass read (issue #297).
#[tokio::test]
async fn a_resolution_answered_again_after_it_committed_still_leaves_its_trace_once() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let sessions = OutageSessions::default();
    let fx = reconciliation_fixture()
        .with_segments(sink.clone())
        .with_memory(AgentRunMemory::new(
            Arc::new(sessions.clone()),
            Arc::new(InMemoryContextSnapshotStore::new()),
        ));
    let (checkpoint, effect) = park_indeterminate(&fx).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    sessions.down.store(true, Ordering::SeqCst);

    let failed = run
        .apply(confirm_completed(&checkpoint, "d1"), &fx.router, fx.now())
        .await;

    assert!(
        sessions.refused.load(Ordering::SeqCst) >= 2,
        "the settle pass met the outage, and so did the one after the re-read"
    );
    assert!(
        matches!(failed, Err(AgentRunError::Memory(_))),
        "the call answers the outage: {failed:?}"
    );
    let resolved = closed(&sink, "resolve");
    assert_eq!(resolved.len(), 1, "{:?}", sink.operations());
    let identity =
        AgentCheckpoint::resolve_span_identity(&effect.telemetry, &checkpoint.checkpoint_id)
            .expect("the resolve identity derives");
    assert_eq!(
        resolved[0].span_id.as_deref(),
        Some(identity.span_id.as_str())
    );

    sessions.down.store(false, Ordering::SeqCst);
    applies(&fx, confirm_completed(&checkpoint, "d1")).await;
    assert_eq!(
        closed(&sink, "resolve").len(),
        1,
        "the retry closes no more"
    );
}

#[tokio::test]
async fn a_replayed_resolution_closes_nothing() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = checkpointed_fixture().with_segments(sink.clone());
    let (checkpoint, _) = park(&fx).await;
    for expected in ["applied", "duplicate"] {
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("the run recovers");
        let reply = run
            .apply(approve(&checkpoint, "d1"), &fx.router, fx.now())
            .await
            .expect("the decision answers");
        match expected {
            "applied" => assert!(matches!(reply, AgentRunEntityReply::Applied { .. })),
            _ => assert!(matches!(reply, AgentRunEntityReply::Duplicate { .. })),
        }
        assert_eq!(
            closed(&sink, "resolve").len(),
            1,
            "after the {expected} call"
        );
    }
}

#[tokio::test]
async fn a_refused_resolution_closes_nothing() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = checkpointed_fixture().with_segments(sink.clone());
    let (checkpoint, _) = park(&fx).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    // A lost first write: the transition itself never committed.
    fx.runs.crash_at(1, CrashPoint::ConflictBeforeWrite);
    let refused = run
        .apply(approve(&checkpoint, "d1"), &fx.router, fx.now())
        .await;
    fx.runs
        .assert_crash_fired(1, CrashPoint::ConflictBeforeWrite);
    fx.runs.survive();
    assert!(refused.is_err(), "{refused:?}");
    assert!(
        closed(&sink, "resolve").is_empty(),
        "nothing committed, so nothing was resolved: {:?}",
        sink.operations()
    );
}

/// How many resolve and resume segments the sink holds, since `before`.
fn counts_since(sink: &InMemoryAgentSegmentSink, before: (usize, usize)) -> (usize, usize) {
    (
        closed(sink, "resolve").len() - before.0,
        closed(sink, "resume").len() - before.1,
    )
}

/// A denial fails the gated effect and ends the run in its own transition, so
/// the commit alone decides what a clean call closes. A denial whose settle
/// pass lost its first write closes all of it on that first call, and its
/// re-drive closes nothing more.
#[tokio::test]
async fn a_denial_that_ends_the_run_closes_on_its_first_call_what_a_clean_one_closes() {
    // The clean denial is the measure.
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = checkpointed_fixture().with_segments(sink.clone());
    let (checkpoint, _) = park(&fx).await;
    let before = counts_since(&sink, (0, 0));
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    fx.runs.reset_writes();
    let reply = run
        .apply(deny(&checkpoint, "d1"), &fx.router, fx.now())
        .await
        .expect("the denial applies");
    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
    assert!(
        fx.runs.writes() >= 2,
        "the settle pass writes after the transition"
    );
    let state = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists");
    assert!(
        state.status().is_some_and(AgentRunStatus::is_terminal),
        "a denial ends the run: {:?}",
        state.status()
    );
    let clean = counts_since(&sink, before);
    assert_eq!(
        clean,
        (1, 1),
        "a clean denial resolves the checkpoint once and ends the wait once: {:?}",
        sink.operations()
    );

    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = checkpointed_fixture().with_segments(sink.clone());
    let (checkpoint, _) = park(&fx).await;
    let before = counts_since(&sink, (0, 0));
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    // Write 1 is the denying transition. Write 2 is the settle pass's first
    // compare-and-set, which a second writer beats.
    fx.runs.crash_at(2, CrashPoint::ConflictBeforeWrite);
    let first = run
        .apply(deny(&checkpoint, "d1"), &fx.router, fx.now())
        .await;
    fx.runs
        .assert_crash_fired(2, CrashPoint::ConflictBeforeWrite);
    fx.runs.survive();
    assert!(
        first.is_err(),
        "the settle pass lost its write, and the call says so: {first:?}"
    );
    assert_eq!(
        counts_since(&sink, before),
        clean,
        "the first call closes everything a clean denial closes: {:?}",
        sink.operations()
    );
    assert!(run.state().is_err(), "the lost write dropped the record");
    assert_eq!(
        closed(&sink, "resume")[before.1]
            .telemetry
            .trace_parent
            .as_deref(),
        Some(INGRESS_PARENT),
        "the resume is still a child of the run's own trace, read before the command"
    );

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let replay = run
        .apply(deny(&checkpoint, "d1"), &fx.router, fx.now())
        .await
        .expect("the replay answers");
    assert!(
        matches!(replay, AgentRunEntityReply::Duplicate { .. }),
        "{replay:?}"
    );
    assert_eq!(
        counts_since(&sink, before),
        clean,
        "the re-drive closes nothing more: {:?}",
        sink.operations()
    );
}

/// An ordinary run — a model call, a tool call, and a model call that
/// proposes — closes the one `run-resume` segment it closed before a
/// resolution's segment was decided at its commit: wherever the record
/// survives the call, the resume rule is the one it always was. The same
/// run as `telemetry_segments.rs`'s full run.
#[tokio::test]
async fn an_ordinary_run_closes_the_resume_segments_it_always_closed() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn_for(
                    1,
                    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                        .with_text("Let me look that up.")
                        .with_tool_call(
                            AgentToolCallRequest::new(
                                AgentToolCallId::new("call-1").expect("call id"),
                                AgentToolId::new("lookup").expect("tool id"),
                                serde_json::json!({ "query": "ticket" }),
                            )
                            .expect("the tool call is bounded"),
                        ),
                )
                .with_turn_for(
                    2,
                    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                        .with_text("I have an answer.")
                        .with_proposal(
                            AgentTaskContent::inline(serde_json::json!({ "answer": "resolved" }))
                                .expect("the proposal is inline-bounded"),
                        ),
                ),
        )
        .with_tool_result(
            "lookup",
            AgentTaskContent::inline(serde_json::json!({ "found": true }))
                .expect("the tool result is inline-bounded"),
        ),
    )
    .with_segments(sink.clone());
    fx.instantiate_agent().await;
    fx.create_task_traced(context(INGRESS_PARENT)).await;
    fx.pump().await.expect("the run completes");
    let state = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists");
    assert_eq!(state.status(), Some(AgentRunStatus::Completed));
    // Three waits are discharged here (the first model call, the tool call,
    // the second model call), and the first two calls that discharge one
    // park the run on the next wait in their own settle pass. The count is
    // the one the run closed before this rule existed.
    assert_eq!(closed(&sink, "resume").len(), 1, "{:?}", sink.operations());
}

/// How many segments of `wanted` the sink holds, since `before` of them.
fn since(sink: &InMemoryAgentSegmentSink, wanted: &str, before: usize) -> usize {
    closed(sink, wanted).len() - before
}

/// A traced run whose one model call is out: `turn` is the model's answer.
async fn model_call_out(
    turn: AgentModelTurn,
) -> (
    Fixture,
    Arc<InMemoryAgentSegmentSink>,
    AgentRunEntityCommand,
) {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(turn)).with_segments(sink.clone());
    fx.instantiate_agent().await;
    fx.create_task_traced(context(INGRESS_PARENT)).await;
    let state = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists");
    let model = state
        .loop_state()
        .expect("the loop exists")
        .effects()
        .first()
        .expect("the model call is out")
        .clone();
    let answer = fx.dispatcher.answer(&model).await;
    let command = result_of(&model, answer);
    (fx, sink, command)
}

/// The durable result command that tells the run `outcome` for `effect`.
fn result_of(effect: &AgentRunEffect, outcome: AgentRunEffectOutcome) -> AgentRunEntityCommand {
    AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect
            .result_operation_id(&run_scope())
            .expect("the operation id derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: 1,
        fence: 1,
        outcome: Box::new(outcome),
    }
}

/// Applies `command` through a fresh facade, and requires an answer.
async fn applies(fx: &Fixture, command: AgentRunEntityCommand) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(command, &fx.router, fx.now())
        .await
        .expect("the command answers");
}

fn tool_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Let me look that up.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id"),
                AgentToolId::new("lookup").expect("tool id"),
                serde_json::json!({ "query": "ticket" }),
            )
            .expect("the tool call is bounded"),
        )
}

/// A model's result whose settle pass is stopped by a store outage part-way
/// through the loop closes no `run-resume` (issue #297). The clean pass takes
/// the run on to its tool call, its next wait, and closes none. The stopped
/// pass leaves the run between the two waits, under `Running`, with the
/// loop's next step still to take. That is where the pass stopped and not
/// where the command left the run, and it used to close a segment.
#[tokio::test]
async fn a_result_whose_settle_pass_an_outage_stops_part_way_closes_no_resume() {
    let (fx, sink, result) = model_call_out(tool_turn()).await;
    let before = closed(&sink, "resume").len();
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    // Write 1 is the model's result. Write 2 is the loop's first step.
    fx.runs.crash_at(2, CrashPoint::BeforeWrite);

    let stopped = run.apply(result.clone(), &fx.router, fx.now()).await;

    fx.runs.assert_crash_fired(2, CrashPoint::BeforeWrite);
    fx.runs.survive();
    assert!(stopped.is_err(), "{stopped:?}");
    assert_eq!(
        run.state()
            .expect("an outage leaves the record cached")
            .loop_state()
            .expect("the loop exists")
            .phase(),
        rakka_agent::AgentLoopPhase::EvaluatingModelOutput,
        "the pass stopped between two waits"
    );
    assert_eq!(since(&sink, "resume", before), 0, "{:?}", sink.operations());

    let retried = run
        .apply(result, &fx.router, fx.now())
        .await
        .expect("the retry answers");
    assert!(matches!(retried, AgentRunEntityReply::Duplicate { .. }));
    assert_eq!(
        since(&sink, "resume", before),
        0,
        "the retry takes the run to its next wait, as a clean pass does: {:?}",
        sink.operations()
    );
}

/// A model result whose pass fails closes no more `run-resume` segments than
/// one whose pass is clean, on that call or with its retry (issue #297), for
/// an answer that asks for a tool and for one whose proposal is accepted.
/// Every write of the pass is lost in turn: to an outage before it lands, to
/// one after, and to a second writer. The first answer takes the run to its
/// next wait, where a clean pass closes none. The second takes it to its end,
/// where a clean pass closes one. A refused proposal is the test below.
#[tokio::test]
async fn no_failed_settle_pass_closes_more_resumes_than_a_clean_one() {
    for (turn, clean) in [(tool_turn(), 0), (proposing_turn(), 1)] {
        let (fx, sink, result) = model_call_out(turn.clone()).await;
        let before = closed(&sink, "resume").len();
        fx.runs.reset_writes();
        applies(&fx, result).await;
        assert_eq!(since(&sink, "resume", before), clean, "the measure itself");
        let writes = fx.runs.writes();
        assert!(writes >= 3, "the pass writes after the result: {writes}");

        let mut closed_on_a_live_run = 0;
        for point in [
            CrashPoint::BeforeWrite,
            CrashPoint::AfterWrite,
            CrashPoint::ConflictBeforeWrite,
        ] {
            for nth in 1..=writes {
                let (fx, sink, result) = model_call_out(turn.clone()).await;
                let before = closed(&sink, "resume").len();
                let mut run = fx.run();
                run.recover(fx.now()).await.expect("the run recovers");
                fx.runs.crash_at(nth, point);
                let failed = run.apply(result.clone(), &fx.router, fx.now()).await;
                fx.runs.assert_crash_fired(nth, point);
                fx.runs.survive();
                let on_the_call = since(&sink, "resume", before);
                let live = run
                    .state()
                    .ok()
                    .and_then(AgentRunState::run)
                    .is_some_and(|run| !run.status.is_terminal());
                if failed.is_err() && live {
                    closed_on_a_live_run += on_the_call;
                }
                applies(&fx, result).await;
                assert!(
                    on_the_call <= clean && since(&sink, "resume", before) <= clean,
                    "write {nth} lost {point:?}: {on_the_call} on the call, {} with its retry, \
                     and a clean pass closes {clean}: {:?}",
                    since(&sink, "resume", before),
                    sink.operations()
                );
            }
        }
        // A pass that failed once the loop had no step left still closes the
        // segment, where a clean pass would: the run stands on its proposal,
        // live, and only its task's answer was not recorded.
        assert_eq!(
            closed_on_a_live_run > 0,
            clean > 0,
            "{closed_on_a_live_run} segments closed on a live run by a failed call, where a \
             clean one closes {clean}"
        );
    }
}

/// A run its failed pass left standing on its proposal closes `run-resume`,
/// whatever its task answers later: nothing holds the run there. It is so
/// where the task cannot be reached, and it is so here, where the task
/// refused the proposal and the write that takes the refusal is lost. The
/// clean pass takes the refusal too, goes on to the next model call, and
/// closes none.
#[tokio::test]
async fn a_pass_that_fails_on_the_runs_proposal_closes_a_resume() {
    let refused = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_proposal(
        AgentTaskContent::inline(serde_json::json!({ "answer": "" }))
            .expect("the proposal is inline-bounded"),
    );
    let (fx, sink, result) = model_call_out(refused.clone()).await;
    let before = closed(&sink, "resume").len();
    applies(&fx, result).await;
    assert_eq!(since(&sink, "resume", before), 0, "the clean pass");

    let (fx, sink, result) = model_call_out(refused).await;
    let before = closed(&sink, "resume").len();
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    fx.runs.crash_at(5, CrashPoint::BeforeWrite);
    let failed = run.apply(result.clone(), &fx.router, fx.now()).await;
    fx.runs.assert_crash_fired(5, CrashPoint::BeforeWrite);
    fx.runs.survive();
    assert!(failed.is_err(), "{failed:?}");
    assert!(
        run.state()
            .expect("an outage leaves the record cached")
            .loop_state()
            .expect("the loop exists")
            .proposal()
            .is_some(),
        "the run stands on its proposal"
    );
    assert_eq!(since(&sink, "resume", before), 1, "{:?}", sink.operations());

    applies(&fx, result).await;
    assert_eq!(
        since(&sink, "resume", before),
        1,
        "the retry takes the refusal and closes no more"
    );
}

/// A decision answered again against a re-read record leaves the trace it
/// leaves on a cache that saw the park (issue #297). The resident facade read
/// the run's record before the run existed, and everything up to the park
/// reached it through other facades. Its cache refuses the decision, it reads
/// the record again, and the decision applies. It used to close neither
/// segment, because what the decision resolves was read from the cache.
#[tokio::test]
async fn a_decision_answered_again_against_a_re_read_record_closes_what_a_clean_one_closes() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = checkpointed_fixture().with_segments(sink.clone());
    let mut resident = fx.run();
    resident
        .recover(fx.now())
        .await
        .expect("the resident facade recovers");
    let (checkpoint, effect) = park(&fx).await;
    let before = counts_since(&sink, (0, 0));

    let reply = resident
        .apply(deny(&checkpoint, "d1"), &fx.router, fx.now())
        .await
        .expect("the denial is answered again against the record and applies");

    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
    assert_eq!(
        counts_since(&sink, before),
        (1, 1),
        "a clean denial resolves the checkpoint once and ends the wait once: {:?}",
        sink.operations()
    );
    let resolved = closed(&sink, "resolve");
    let identity =
        AgentCheckpoint::resolve_span_identity(&effect.telemetry, &checkpoint.checkpoint_id)
            .expect("the resolve identity derives");
    assert_eq!(
        resolved[0].span_id.as_deref(),
        Some(identity.span_id.as_str()),
        "under the identity the park linked forward to"
    );
    assert_eq!(
        resolved[0].telemetry.trace_parent.as_deref(),
        Some(INGRESS_PARENT)
    );
    for kind in [LINK_KIND_PARKED_CHECKPOINT, LINK_KIND_RESUME_REQUEST] {
        assert!(
            resolved[0].telemetry.span_links.iter().any(|link| {
                link.attributes.get(ATTR_AGENT_TELEMETRY_LINK_KIND) == Some(&kind.to_string())
            }),
            "a `{kind}` link: {:?}",
            resolved[0].telemetry.span_links
        );
    }
}

/// A command that a re-read record answers, and that changed nothing, closes
/// no `run-resume` (issue #297). The resident facade cached the run on its
/// model call, and the run then finished through other facades. A second
/// delivery of its tool's result is refused by the cache, which never saw the
/// call, and answered as a duplicate by the record. The wait was the cache's
/// alone: the record it was answered from had ended before the command came.
#[tokio::test]
async fn a_replay_answered_from_a_re_read_record_closes_no_resume() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = reconciliation_fixture().with_segments(sink.clone());
    fx.instantiate_agent().await;
    fx.create_task_traced(context(INGRESS_PARENT)).await;
    let mut resident = fx.run();
    resident
        .recover(fx.now())
        .await
        .expect("the resident facade recovers");
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");
    let tool = run
        .state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.request.tool_call().is_some())
        .expect("the tool effect exists")
        .clone();
    let result = result_of(
        &tool,
        AgentRunEffectOutcome::Tool {
            call_id: AgentToolCallId::new("call-1").expect("call id"),
            content: AgentTaskContent::inline(serde_json::json!({ "receipt": "r-9" }))
                .expect("the content is inline-bounded"),
        },
    );
    applies(&fx, result.clone()).await;
    fx.pump().await.expect("the run completes");
    let before = closed(&sink, "resume").len();

    let replay = resident
        .apply(result, &fx.router, fx.now())
        .await
        .expect("the replay answers");

    assert!(
        matches!(replay, AgentRunEntityReply::Duplicate { .. }),
        "{replay:?}"
    );
    assert_eq!(since(&sink, "resume", before), 0, "{:?}", sink.operations());
}
