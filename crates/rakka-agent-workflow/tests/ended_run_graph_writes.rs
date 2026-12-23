//! A graph write never changes a run that has ended (issue #290).
//!
//! A graph run can end without its graph ending: `fail_run`, `complete` and
//! the runner's own `cancel` leave the graph as it is. A later graph write
//! that ended the graph used to set the run's status from the graph, so a
//! failed run could be recorded `Completed`. A run closed to graph writes
//! (`Completed`, `Failed`, `Cancelled` or `Compensating`) now refuses every
//! graph write that would change its record, and accepts one that changes
//! nothing without writing.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rakka_agent_workflow::{
    agent_run_persistence_id, AgentCausationId, AgentCommand, AgentCommandId, AgentCommandMetadata,
    AgentCompiledExecutionPlan, AgentCompiledNodeId, AgentCompiledNodeKind,
    AgentCompiledNodeTarget, AgentCompiledPlanEdge, AgentCompiledPlanFingerprint,
    AgentCompiledPlanId, AgentCompiledPlanNode, AgentCompiledPlanPort, AgentCompiledPortDirection,
    AgentCorrelationId, AgentDeduplicationKey, AgentDurabilityMetadata, AgentEffectId,
    AgentGraphEffectBridge, AgentGraphEffectFailureDisposition, AgentGraphEffectScheduleRequest,
    AgentGraphRunState, AgentGraphScheduler, AgentGraphTerminalStatus, AgentRunActor,
    AgentRunActorCommand, AgentRunCore, AgentRunEngineError, AgentRunId, AgentRunRuntimeError,
    AgentRunState, AgentRunStatus, AgentRunTransitionKind, AgentStatePayload, AgentStep,
    AgentStepId, AgentStepKind, AgentStepRunner, AgentTenantId, AgentTimestampMillis,
    AgentWorkflow, AgentWorkflowId, StateSchemaVersion, WorkflowDefinitionVersion,
    CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
};
use rakka_core::{ActorRef, ActorSystem, ReplyTo};
use rakka_persistence::{DurableStateStore, InMemoryDurableStateStore, StateRecord};
use rakka_workflow::{
    ManualWorkflowClock, OutboxMessageId, OutboxStatus, WorkflowState, WorkflowTimestamp,
};

type RunStore = InMemoryDurableStateStore<AgentRunState>;
type WorkflowStore = InMemoryDurableStateStore<WorkflowState>;
type TestCore = AgentRunCore<RunStore, WorkflowStore, ManualWorkflowClock>;

// ---------------------------------------------------------------------------
// The runner's rule (Task 1).
// ---------------------------------------------------------------------------

/// How a test ends a run whose graph is still running.
#[derive(Clone, Copy, Debug)]
enum Ending {
    FailRun,
    Complete,
    RunnerCancel,
}

impl Ending {
    const ALL: [Self; 3] = [Self::FailRun, Self::Complete, Self::RunnerCancel];

    const fn status(self) -> AgentRunStatus {
        match self {
            Self::FailRun => AgentRunStatus::Failed,
            Self::Complete => AgentRunStatus::Completed,
            Self::RunnerCancel => AgentRunStatus::Cancelled,
        }
    }

    async fn end(self, core: &mut TestCore) {
        match self {
            Self::FailRun => {
                core.fail_run("deadline".to_string(), ts(200))
                    .await
                    .expect("the run fails");
            }
            Self::Complete => {
                core.complete(ts(200)).await.expect("the run completes");
            }
            Self::RunnerCancel => {
                request_cancellation(core).await;
                core.parts_mut()
                    .runner
                    .cancel(ts(210))
                    .await
                    .expect("the runner cancels the run alone");
            }
        }
    }
}

/// Each way a run can end with its graph still running, followed by a write
/// that ends the graph, cancelled, failed or completed: refused, and nothing
/// moves. The completed graph is the issue's headline: a failed run recorded
/// `Completed`.
#[tokio::test]
async fn each_ending_write_on_an_ended_run_is_refused_by_the_runner() {
    for ending in Ending::ALL {
        let fixture = CoreFixture::new();
        let run_id = AgentRunId::new(format!("run-ending-{ending:?}"));
        let plan = effect_beside_terminal_plan();
        let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
        ending.end(&mut core).await;
        let before = stored(&fixture, &run_id).await;
        let graph = graph_of(core.parts_mut().runner);
        let scheduler = AgentGraphScheduler::new();
        let cancelled = scheduler
            .cancel_graph_run(&plan, graph.clone(), ts(300))
            .expect("the graph cancels")
            .state;
        let failed = scheduler
            .fail_node(&plan, graph.clone(), "terminal", "late", ts(300))
            .expect("the node fails")
            .state;
        let completed = scheduler
            .complete_node(&plan, graph, "terminal", ts(300))
            .expect("the terminal completes")
            .state;

        for ending_graph in [cancelled, failed, completed] {
            let runner = core.parts_mut().runner;
            let refused = runner
                .update_graph_state(ending_graph, ts(300))
                .await
                .expect_err("an ended run refuses a write that ends its graph");
            assert_engine_refused(&refused, ending.status());
            assert!(!runner.is_stale(), "{ending:?}: a refusal is not a loss");
            assert_eq!(stored(&fixture, &run_id).await, before, "{ending:?}");
        }
    }
}

/// A write of the graph the run already holds is accepted on an ended run,
/// and writes nothing: not the revision, not `completed_at`.
#[tokio::test]
async fn an_unchanged_write_on_an_ended_run_writes_nothing() {
    let plan = effect_beside_terminal_plan();

    let by_graph = CoreFixture::new();
    let graph_run = AgentRunId::new("run-unchanged-graph-ended");
    let mut graph_core = core_with_started(&by_graph, &graph_run, &plan, &["terminal"]).await;
    graph_core
        .complete_graph_node(&plan, node("terminal"), ts(200))
        .await
        .expect("the terminal completes the graph");

    let by_fail_run = CoreFixture::new();
    let failed_run = AgentRunId::new("run-unchanged-fail-run");
    let mut failed_core = core_with_started(&by_fail_run, &failed_run, &plan, &["terminal"]).await;
    Ending::FailRun.end(&mut failed_core).await;

    for (fixture, run_id, core, status) in [
        (
            &by_graph,
            &graph_run,
            &mut graph_core,
            AgentRunStatus::Completed,
        ),
        (
            &by_fail_run,
            &failed_run,
            &mut failed_core,
            AgentRunStatus::Failed,
        ),
    ] {
        let before = stored(fixture, run_id).await;
        let runner = core.parts_mut().runner;
        let graph = graph_of(runner);

        let transition = runner
            .update_graph_state(graph, ts(900))
            .await
            .expect("an unchanged write is accepted");

        assert_eq!(transition.kind, AgentRunTransitionKind::GraphUpdated);
        assert_eq!(transition.previous_status, Some(status));
        assert_eq!(transition.next_status, status);
        assert_eq!(transition.revision, before.revision);
        assert_eq!(transition.state, before.state);
        assert_eq!(stored(fixture, run_id).await, before, "{status:?}");
    }
}

/// A live run's unchanged write still writes, as it did: `Running` and
/// `Cancelling` alike, each keeping its status.
#[tokio::test]
async fn a_live_runs_unchanged_write_still_writes() {
    let plan = effect_beside_terminal_plan();
    for cancelling in [false, true] {
        let fixture = CoreFixture::new();
        let run_id = AgentRunId::new(format!("run-live-unchanged-{cancelling}"));
        let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
        if cancelling {
            request_cancellation(&mut core).await;
        }
        let before = stored(&fixture, &run_id).await;
        let runner = core.parts_mut().runner;
        let graph = graph_of(runner);

        runner
            .update_graph_state(graph, ts(900))
            .await
            .expect("a live run's write is accepted");

        let after = stored(&fixture, &run_id).await;
        assert_ne!(after.revision, before.revision, "a live write still writes");
        assert_eq!(after.state.updated_at, ts(900));
        assert_eq!(after.state.status, before.state.status);
    }
}

/// rakka.host's sequence (design §4.5): one dispatch pass applies two
/// sibling effects' failures in turn. The first fails the graph and ends
/// the run; the second gets the bridge's no-op on the ended graph, which the
/// owner persists. That persist is accepted and writes nothing.
#[tokio::test]
async fn the_bridges_no_op_after_the_graph_failed_in_the_same_pass_is_accepted() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-host-no-op");
    let plan = two_effect_plan();
    let mut core = core_with_started(&fixture, &run_id, &plan, &["effect-a", "effect-b"]).await;
    let first = scheduled(&mut core, &plan, &run_id, "effect-a").await;
    let second = scheduled(&mut core, &plan, &run_id, "effect-b").await;
    let bridge = AgentGraphEffectBridge::new();

    let parts = core.parts_mut();
    let graph = graph_of(parts.runner);
    let failed = bridge
        .accept_and_apply_effect_failed(
            &plan,
            graph,
            effect_failure(&bridge, &plan, &run_id, "cmd-effect-a-failed", &first),
            parts.inbox,
        )
        .await
        .expect("the first failure fails the graph");
    assert_eq!(
        failed.transition.state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    parts
        .runner
        .update_graph_state(failed.transition.state, ts(300))
        .await
        .expect("the failed graph ends the run");
    let after_first = stored(&fixture, &run_id).await;
    assert_eq!(after_first.state.status, AgentRunStatus::Failed);

    let graph = graph_of(parts.runner);
    let no_op = bridge
        .accept_and_apply_effect_failed(
            &plan,
            graph,
            effect_failure(&bridge, &plan, &run_id, "cmd-effect-b-failed", &second),
            parts.inbox,
        )
        .await
        .expect("the cancelled sibling's failure is a no-op");
    assert!(no_op.transition.changed_node_ids.is_empty());
    parts
        .runner
        .update_graph_state(no_op.transition.state, ts(310))
        .await
        .expect("the owner's persist of the no-op is accepted");

    let after = stored(&fixture, &run_id).await;
    assert_eq!(after, after_first, "the no-op wrote nothing");
    assert_eq!(after.state.status, AgentRunStatus::Failed);
    assert_eq!(after.state.completed_at, Some(ts(300)));
}

/// `Compensating` is entered only from `Failed`, and its graph cannot move
/// it: a changed graph, ending or not, is refused, and an unchanged one is
/// accepted without a write.
#[tokio::test]
async fn a_compensating_run_refuses_graph_writes_that_change_it() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-compensating");
    let plan = effect_beside_terminal_plan();
    let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
    compensate(&mut core).await;
    let before = stored(&fixture, &run_id).await;
    let runner = core.parts_mut().runner;
    let graph = graph_of(runner);
    let mut changed = graph.clone();
    changed.scheduler_revision += 1;
    let cancelled = AgentGraphScheduler::new()
        .cancel_graph_run(&plan, graph.clone(), ts(300))
        .expect("the graph cancels")
        .state;

    for refused_graph in [changed, cancelled] {
        let refused = runner
            .update_graph_state(refused_graph, ts(300))
            .await
            .expect_err("a compensating run refuses a changing graph write");
        assert_engine_refused(&refused, AgentRunStatus::Compensating);
        assert_eq!(stored(&fixture, &run_id).await, before);
    }
    let unchanged = runner
        .update_graph_state(graph, ts(300))
        .await
        .expect("an unchanged write is accepted");
    assert_eq!(unchanged.next_status, AgentRunStatus::Compensating);
    assert_eq!(stored(&fixture, &run_id).await, before);
}

/// A run with no graph that has ended has nothing a graph write could
/// leave unchanged: the write is refused.
#[tokio::test]
async fn an_ended_run_without_a_graph_refuses_a_graph_write() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-no-graph-ended");
    let plan = effect_beside_terminal_plan();
    let mut core = fixture.core(&run_id);
    core.recover().await.expect("the core recovers");
    core.start(accepted_run_state(&run_id, Some(AgentStepId::new("plan"))))
        .await
        .expect("the run starts");
    core.fail_run("deadline".to_string(), ts(150))
        .await
        .expect("the run fails");
    let before = stored(&fixture, &run_id).await;
    let graph = AgentGraphScheduler::new()
        .initialize_state(&plan, ts(100))
        .expect("the graph initializes");

    let refused = core
        .parts_mut()
        .runner
        .update_graph_state(graph, ts(200))
        .await
        .expect_err("an ended run without a graph refuses a graph write");

    assert_engine_refused(&refused, AgentRunStatus::Failed);
    assert_eq!(stored(&fixture, &run_id).await, before);
}

/// The public check answers what `update_graph_state` would: nothing on a
/// live run, the same refusal on a closed one.
#[tokio::test]
async fn check_graph_write_answers_as_update_graph_state_does() {
    let plan = effect_beside_terminal_plan();

    for cancelling in [false, true] {
        let fixture = CoreFixture::new();
        let run_id = AgentRunId::new(format!("run-check-live-{cancelling}"));
        let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
        if cancelling {
            request_cancellation(&mut core).await;
        }
        core.parts_mut()
            .runner
            .check_graph_write()
            .expect("a live run accepts graph writes");
    }

    for compensating in [false, true] {
        let fixture = CoreFixture::new();
        let run_id = AgentRunId::new(format!("run-check-closed-{compensating}"));
        let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
        if compensating {
            compensate(&mut core).await;
        } else {
            Ending::FailRun.end(&mut core).await;
        }
        let runner = core.parts_mut().runner;
        let mut changed = graph_of(runner);
        changed.scheduler_revision += 1;

        let checked = runner
            .check_graph_write()
            .expect_err("a closed run refuses graph writes");
        let written = runner
            .update_graph_state(changed, ts(300))
            .await
            .expect_err("a closed run refuses a changing graph write");

        assert_eq!(checked, written);
        let status = if compensating {
            AgentRunStatus::Compensating
        } else {
            AgentRunStatus::Failed
        };
        assert_engine_refused(&checked, status);
    }
}

// ---------------------------------------------------------------------------
// The graph runtime refuses before it writes (Task 2).
// ---------------------------------------------------------------------------

/// Each ending, then the terminal node's completion through the core: the
/// refusal, and the record as it ended.
#[tokio::test]
async fn a_late_terminal_completion_through_the_core_is_refused() {
    for ending in Ending::ALL {
        let fixture = CoreFixture::new();
        let run_id = AgentRunId::new(format!("run-core-late-{ending:?}"));
        let plan = effect_beside_terminal_plan();
        let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
        ending.end(&mut core).await;
        let before = stored(&fixture, &run_id).await;

        let refused = core
            .complete_graph_node(&plan, node("terminal"), ts(300))
            .await
            .expect_err("an ended run refuses the terminal's completion");

        assert_refused(&refused, ending.status());
        assert_eq!(stored(&fixture, &run_id).await, before, "{ending:?}");
    }
}

/// The issue's actor order: `FailRun`, then `CompleteGraphNode` on the
/// terminal node. Refused, and the run recovers `Failed` as `FailRun` left
/// it.
#[tokio::test]
async fn a_late_terminal_completion_through_the_actor_is_refused() {
    let system = ActorSystem::new("ended-run-actor");
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-actor-late");
    let plan = Arc::new(effect_beside_terminal_plan());
    let core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
    let actor: ActorRef<AgentRunActorCommand> = system
        .spawn("ended-run", AgentRunActor::from_core(core))
        .expect("the actor spawns");

    let failed = ask(&actor, |reply_to| AgentRunActorCommand::FailRun {
        error_code: "deadline".to_string(),
        now: ts(200),
        reply_to,
    })
    .await
    .expect("the run fails");
    let refused = ask(&actor, |reply_to| AgentRunActorCommand::CompleteGraphNode {
        plan: Arc::clone(&plan),
        node_id: node("terminal"),
        now: ts(300),
        reply_to,
    })
    .await
    .expect_err("an ended run refuses the terminal's completion");

    assert_refused(&refused, AgentRunStatus::Failed);
    let recovered = fixture
        .core(&run_id)
        .recover()
        .await
        .expect("the run recovers")
        .run_state
        .expect("the run is stored");
    assert_eq!(recovered.status, AgentRunStatus::Failed);
    assert_eq!(recovered.completed_at, failed.state.completed_at);
    system.terminate().await.expect("the system terminates");
}

/// A schedule on a run `fail_run` ended, its node still running, commits no
/// outbox entry: it is refused before the bridge is reached.
#[tokio::test]
async fn a_schedule_on_an_ended_run_commits_no_entry() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-schedule-ended");
    let plan = effect_beside_terminal_plan();
    let mut core = core_with_started(&fixture, &run_id, &plan, &["effect"]).await;
    Ending::FailRun.end(&mut core).await;

    let refused = core
        .schedule_graph_node_effect(&plan, effect_request(run_id.clone(), "effect", 300))
        .await
        .map(|_| ())
        .expect_err("an ended run refuses a schedule");

    assert_refused(&refused, AgentRunStatus::Failed);
    assert_eq!(due(&mut core).await, 0, "no entry was committed");
}

/// The terminal's completion on an ended run, with a sibling's effect out:
/// refused before the settle, so the sibling's entry is as it was.
#[tokio::test]
async fn a_terminal_completion_on_an_ended_run_settles_no_sibling() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-sibling-ended");
    let plan = effect_beside_terminal_plan();
    let mut core = core_with_started(&fixture, &run_id, &plan, &["effect", "terminal"]).await;
    let effect_id = scheduled(&mut core, &plan, &run_id, "effect").await;
    Ending::FailRun.end(&mut core).await;

    let refused = core
        .complete_graph_node(&plan, node("terminal"), ts(300))
        .await
        .expect_err("an ended run refuses the terminal's completion");

    assert_refused(&refused, AgentRunStatus::Failed);
    assert_eq!(entry_status(&mut core, &effect_id), OutboxStatus::Pending);
}

/// Every graph command, on a run closed to graph writes, is refused before
/// the scheduler looks at it: each names a node the plan does not have, and
/// still answers the closed-run refusal, not the scheduler's.
#[tokio::test]
async fn every_graph_command_on_a_closed_run_is_refused_before_the_scheduler() {
    let plan = effect_beside_terminal_plan();
    for compensating in [false, true] {
        let fixture = CoreFixture::new();
        let run_id = AgentRunId::new(format!("run-every-command-{compensating}"));
        let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
        let status = if compensating {
            compensate(&mut core).await;
            AgentRunStatus::Compensating
        } else {
            Ending::FailRun.end(&mut core).await;
            AgentRunStatus::Failed
        };
        let missing = || node("no-such-node");
        let at = ts(400);

        let mut refusals: Vec<(&str, AgentRunRuntimeError)> = vec![
            (
                "mark_graph_ready",
                core.mark_graph_ready(&plan, at)
                    .await
                    .map(|_| ())
                    .unwrap_err(),
            ),
            (
                "start_graph_node",
                core.start_graph_node(&plan, missing(), at)
                    .await
                    .map(|_| ())
                    .unwrap_err(),
            ),
            (
                "record_graph_node_inputs",
                core.record_graph_node_inputs(&plan, missing(), BTreeMap::new(), at)
                    .await
                    .map(|_| ())
                    .unwrap_err(),
            ),
            (
                "complete_graph_node",
                core.complete_graph_node(&plan, missing(), at)
                    .await
                    .map(|_| ())
                    .unwrap_err(),
            ),
            (
                "start_graph_iteration",
                core.start_graph_iteration(&plan, missing(), None, at)
                    .await
                    .map(|_| ())
                    .unwrap_err(),
            ),
            (
                "complete_graph_iterator",
                core.complete_graph_iterator(&plan, missing(), BTreeMap::new(), at)
                    .await
                    .map(|_| ())
                    .unwrap_err(),
            ),
            (
                "schedule_graph_node_effect",
                core.schedule_graph_node_effect(
                    &plan,
                    effect_request(run_id.clone(), "no-such-node", 400),
                )
                .await
                .map(|_| ())
                .unwrap_err(),
            ),
        ];
        let parts = core.parts_mut();
        refusals.push((
            "AgentGraphRuntime::complete_node",
            parts
                .graph_runtime
                .complete_node(parts.runner, &plan, "no-such-node", at)
                .await
                .map(|_| ())
                .unwrap_err(),
        ));

        for (command, refused) in &refusals {
            assert!(
                matches!(
                    refused,
                    AgentRunRuntimeError::RunEngine {
                        error: AgentRunEngineError::InvalidTransition {
                            transition: AgentRunTransitionKind::GraphUpdated,
                            from,
                            ..
                        }
                    } if *from == status
                ),
                "{command} on a {status:?} run: {refused:?}"
            );
        }
    }
}

/// After the core's own cancel, a late completion answers the closed-run
/// refusal: the check runs before the scheduler's "graph is already
/// terminal".
#[tokio::test]
async fn after_the_cores_cancel_a_completion_answers_invalid_transition() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-core-cancel-then-complete");
    let plan = effect_beside_terminal_plan();
    let mut core = core_with_started(&fixture, &run_id, &plan, &["terminal"]).await;
    request_cancellation(&mut core).await;
    core.cancel(ts(500))
        .await
        .expect("the core cancels the run");

    let refused = core
        .complete_graph_node(&plan, node("terminal"), ts(510))
        .await
        .expect_err("a cancelled run refuses a completion");

    assert_refused(&refused, AgentRunStatus::Cancelled);
}

// ---------------------------------------------------------------------------
// Recovery never writes a closed run (Task 3).
// ---------------------------------------------------------------------------

/// Leaves `run_id` as a refused schedule left it before issue #290: a run
/// `fail_run` ended (then compensating, if asked), its `effect` node still
/// running, and that node's effect committed to the outbox with no graph
/// write. Answers the stray effect's id.
async fn wedge(fixture: &CoreFixture, run_id: &AgentRunId, compensating: bool) -> AgentEffectId {
    let plan = effect_beside_terminal_plan();
    let mut core = core_with_started(fixture, run_id, &plan, &["effect"]).await;
    if compensating {
        compensate(&mut core).await;
    } else {
        Ending::FailRun.end(&mut core).await;
    }
    let parts = core.parts_mut();
    let graph = graph_of(parts.runner);
    AgentGraphEffectBridge::new()
        .schedule_node_effect(
            &plan,
            graph,
            effect_request(run_id.clone(), "effect", 160),
            parts.inbox,
        )
        .await
        .expect("the bridge commits the effect")
        .effect
        .effect_id
}

/// A run a stray entry used to wedge recovers, writes nothing, recovers
/// again, and keeps the stray entry due for an operator to see.
#[tokio::test]
async fn a_run_wedged_by_a_stray_entry_recovers() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-wedged-failed");
    wedge(&fixture, &run_id, false).await;
    let before = stored(&fixture, &run_id).await;

    let mut core = fixture.core(&run_id);
    let snapshot = core.recover().await.expect("the wedged run recovers");

    assert_eq!(
        snapshot.run_state.map(|state| state.status),
        Some(AgentRunStatus::Failed)
    );
    assert_eq!(
        stored(&fixture, &run_id).await,
        before,
        "recovery wrote nothing"
    );
    fixture
        .core(&run_id)
        .recover()
        .await
        .expect("it recovers again");
    assert_eq!(due(&mut core).await, 1, "the stray entry is still due");
}

/// An actor over a run a stray entry used to wedge starts, and answers.
#[tokio::test]
async fn an_actor_over_a_wedged_run_starts_and_answers() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-wedged-actor");
    wedge(&fixture, &run_id, false).await;
    let system = ActorSystem::new("ended-run-wedged-actor");
    let actor: ActorRef<AgentRunActorCommand> = system
        .spawn("wedged", AgentRunActor::from_core(fixture.core(&run_id)))
        .expect("the actor spawns");

    let snapshot = ask(&actor, |reply_to| AgentRunActorCommand::Snapshot {
        reply_to,
    })
    .await
    .expect("the snapshot reads");

    assert_eq!(
        snapshot.run_state.map(|state| state.status),
        Some(AgentRunStatus::Failed)
    );
    system.terminate().await.expect("the system terminates");
}

/// A compensating run with a stray entry recovers the same way.
#[tokio::test]
async fn a_compensating_run_with_a_stray_entry_recovers() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-wedged-compensating");
    wedge(&fixture, &run_id, true).await;
    let before = stored(&fixture, &run_id).await;

    let snapshot = fixture
        .core(&run_id)
        .recover()
        .await
        .expect("the compensating run recovers");

    assert_eq!(
        snapshot.run_state.map(|state| state.status),
        Some(AgentRunStatus::Compensating)
    );
    assert_eq!(
        stored(&fixture, &run_id).await,
        before,
        "recovery wrote nothing"
    );
}

// ---------------------------------------------------------------------------
// Fixtures.
// ---------------------------------------------------------------------------

fn node(id: &str) -> AgentCompiledNodeId {
    AgentCompiledNodeId::new(id)
}

fn ts(millis: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(millis)
}

/// Asserts the runner's refusal of a graph write on a run in `from`.
fn assert_engine_refused(error: &AgentRunEngineError, from: AgentRunStatus) {
    assert!(
        matches!(
            error,
            AgentRunEngineError::InvalidTransition {
                transition: AgentRunTransitionKind::GraphUpdated,
                from: refused_from,
                ..
            } if *refused_from == from
        ),
        "expected the graph-write refusal from {from:?}, got {error:?}"
    );
}

/// Asserts the core's or the actor's refusal of a graph write on a run in
/// `from`: the runner's, wrapped.
fn assert_refused(error: &AgentRunRuntimeError, from: AgentRunStatus) {
    match error {
        AgentRunRuntimeError::RunEngine { error } => assert_engine_refused(error, from),
        other => panic!("expected the graph-write refusal from {from:?}, got {other:?}"),
    }
}

/// How many outbox effects the core reads as due.
async fn due(core: &mut TestCore) -> usize {
    core.due_effects().await.expect("the outbox reads").len()
}

/// The status of `effect_id`'s outbox entry.
fn entry_status(core: &mut TestCore, effect_id: &AgentEffectId) -> OutboxStatus {
    core.parts_mut()
        .inbox
        .inner()
        .state()
        .expect("the inbox is recovered")
        .outbox_entry(&OutboxMessageId::new(effect_id.as_str()))
        .expect("the outbox entry exists")
        .status()
}

async fn ask<R: Send + 'static>(
    actor: &ActorRef<AgentRunActorCommand>,
    build: impl FnOnce(ReplyTo<R>) -> AgentRunActorCommand,
) -> R {
    actor
        .ask(build, Duration::from_secs(1))
        .await
        .expect("the actor replies")
}

/// The run's record as the store holds it.
async fn stored(fixture: &CoreFixture, run_id: &AgentRunId) -> StateRecord<AgentRunState> {
    fixture
        .run_store
        .load(&agent_run_persistence_id(run_id))
        .await
        .expect("the store loads")
        .expect("the run is stored")
}

/// The graph state the runner holds.
fn graph_of(runner: &AgentStepRunner<RunStore>) -> AgentGraphRunState {
    runner
        .state()
        .expect("the runner reads")
        .and_then(|state| state.graph_state.clone())
        .expect("the run has graph state")
}

async fn request_cancellation(core: &mut TestCore) {
    core.request_cancellation("operator-cancel".to_string(), None, ts(180))
        .await
        .expect("cancellation is requested");
}

/// Fails the run, then begins its compensation.
async fn compensate(core: &mut TestCore) {
    Ending::FailRun.end(core).await;
    core.begin_compensation(ts(220))
        .await
        .expect("compensation begins");
}

/// Schedules `node_id`'s effect through the core, and answers its id.
async fn scheduled(
    core: &mut TestCore,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    node_id: &str,
) -> AgentEffectId {
    core.schedule_graph_node_effect(plan, effect_request(run_id.clone(), node_id, 160))
        .await
        .expect("the effect schedules")
        .effect_outcome
        .effect
        .effect_id
}

fn tool_node(id: &str, output: &str) -> AgentCompiledPlanNode {
    AgentCompiledPlanNode::new(id, AgentCompiledNodeKind::ToolCall)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "input",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            output,
        ))
        .target(
            AgentCompiledNodeTarget::new("tool", "payments.charge")
                .address("tool://payments.charge")
                .attribute("target_class", "payments"),
        )
}

fn input_node() -> AgentCompiledPlanNode {
    AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "input"),
    )
}

fn plan_shell(id: &str) -> AgentCompiledExecutionPlan {
    AgentCompiledExecutionPlan::new(
        AgentCompiledPlanId::new(id),
        AgentWorkflowId::new("workflow-ended-run"),
        "ended-run",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new(format!("sha256:{id}")),
    )
    .entry_node("input")
}

/// `input` → `effect` (a tool call), and `input` → `terminal` directly: the
/// graph can end while `effect` still waits.
fn effect_beside_terminal_plan() -> AgentCompiledExecutionPlan {
    let terminal =
        AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal).input_port(
            AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Input, "input"),
        );
    plan_shell("plan-ended-run-effect-beside-terminal")
        .node(input_node())
        .node(tool_node("effect", "effect-result"))
        .node(terminal)
        .edge(AgentCompiledPlanEdge::new(
            "edge-input-effect",
            "input",
            "payload",
            "effect",
            "payload",
        ))
        .edge(AgentCompiledPlanEdge::new(
            "edge-input-terminal",
            "input",
            "payload",
            "terminal",
            "payload",
        ))
}

/// `input` → `effect-a` and `effect-b` (tool calls) → `terminal`, which
/// needs both.
fn two_effect_plan() -> AgentCompiledExecutionPlan {
    let terminal = AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal)
        .input_port(AgentCompiledPlanPort::new(
            "left",
            AgentCompiledPortDirection::Input,
            "effect-a-result",
        ))
        .input_port(AgentCompiledPlanPort::new(
            "right",
            AgentCompiledPortDirection::Input,
            "effect-b-result",
        ));
    plan_shell("plan-ended-run-two-effects")
        .node(input_node())
        .node(tool_node("effect-a", "effect-a-result"))
        .node(tool_node("effect-b", "effect-b-result"))
        .node(terminal)
        .edge(AgentCompiledPlanEdge::new(
            "edge-input-effect-a",
            "input",
            "payload",
            "effect-a",
            "payload",
        ))
        .edge(AgentCompiledPlanEdge::new(
            "edge-input-effect-b",
            "input",
            "payload",
            "effect-b",
            "payload",
        ))
        .edge(AgentCompiledPlanEdge::new(
            "edge-effect-a-terminal",
            "effect-a",
            "result",
            "terminal",
            "left",
        ))
        .edge(AgentCompiledPlanEdge::new(
            "edge-effect-b-terminal",
            "effect-b",
            "result",
            "terminal",
            "right",
        ))
}

fn effect_request(
    run_id: AgentRunId,
    node_id: &str,
    created_at_millis: u64,
) -> AgentGraphEffectScheduleRequest {
    AgentGraphEffectScheduleRequest::new(
        run_id,
        node_id,
        ts(created_at_millis),
        AgentCausationId::new("cause:ended-run"),
        AgentCorrelationId::new("correlation:ended-run"),
    )
    .timeout_ms(2_000)
    .expected_result_type("effect.result")
}

fn command_metadata(
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    command_id: &str,
    received_at_millis: u64,
) -> AgentCommandMetadata {
    let durability = AgentDurabilityMetadata::new(
        AgentDeduplicationKey::new(format!("dedupe-{command_id}")),
        AgentCausationId::new(format!("cause-{command_id}")),
        AgentCorrelationId::new("correlation:ended-run"),
    );
    AgentCommandMetadata::new(
        plan.workflow_id.clone(),
        run_id.clone(),
        AgentCommandId::new(command_id),
        durability,
        AgentTenantId::new("tenant-a"),
        ts(received_at_millis),
    )
    .expect("the command metadata validates")
}

/// A definitive (exhausted) failure of `effect_id`.
fn effect_failure(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    command_id: &str,
    effect_id: &AgentEffectId,
) -> AgentCommand {
    bridge
        .effect_failed_command(
            command_metadata(plan, run_id, command_id, 300),
            effect_id.clone(),
            "effect-outcome-unknown",
            AgentGraphEffectFailureDisposition::Exhausted,
        )
        .expect("the failure command builds")
}

/// The stores a core runs over, shared by every core a test builds.
struct CoreFixture {
    run_store: RunStore,
    workflow_store: WorkflowStore,
    clock: ManualWorkflowClock,
}

impl CoreFixture {
    fn new() -> Self {
        Self {
            run_store: RunStore::new(),
            workflow_store: WorkflowStore::new(),
            clock: ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100)),
        }
    }

    fn core(&self, run_id: &AgentRunId) -> TestCore {
        AgentRunCore::with_clock(
            workflow(),
            run_id.clone(),
            self.run_store.clone(),
            self.workflow_store.clone(),
            self.clock.clone(),
        )
    }
}

/// The workflow every plan shell belongs to, with one step for a run that
/// has no graph.
fn workflow() -> AgentWorkflow {
    AgentWorkflow {
        workflow_id: AgentWorkflowId::new("workflow-ended-run"),
        workflow_type: "ended-run".to_string(),
        definition_version: WorkflowDefinitionVersion::new("v1"),
        state_schema_version: StateSchemaVersion::new(1),
        display_name: None,
        status_labels: Vec::new(),
        command_types: Vec::new(),
        steps: vec![AgentStep {
            step_id: AgentStepId::new("plan"),
            kind: AgentStepKind::Planner,
            display_name: None,
            next_step_ids: Vec::new(),
            timeout_ms: Some(1_000),
            config_ref: None,
            observability_labels: BTreeMap::new(),
        }],
        payload_types: Vec::new(),
        retry_policy_ref: None,
        timeout_policy_ref: None,
        approval_policy_ref: None,
        observability_labels: BTreeMap::new(),
    }
}

/// An accepted run, on `first_step_id` when it has no graph.
fn accepted_run_state(run_id: &AgentRunId, first_step_id: Option<AgentStepId>) -> AgentRunState {
    let workflow = workflow();
    AgentRunState {
        run_id: run_id.clone(),
        workflow_id: workflow.workflow_id,
        tenant: Some(AgentTenantId::new("tenant-a")),
        definition_version: workflow.definition_version,
        state_schema_version: workflow.state_schema_version,
        graph_state: None,
        status: AgentRunStatus::Accepted,
        current_step_id: first_step_id,
        current_attempt: 0,
        inputs_ref: None,
        state_payload: AgentStatePayload::Empty,
        checkpoints: Vec::new(),
        pending_effects: Vec::new(),
        pending_human_checkpoint: None,
        cancellation: None,
        created_at: ts(100),
        updated_at: ts(100),
        completed_at: None,
    }
}

/// A recovered core over `plan`, its `input` completed and `nodes` started.
async fn core_with_started(
    fixture: &CoreFixture,
    run_id: &AgentRunId,
    plan: &AgentCompiledExecutionPlan,
    nodes: &[&str],
) -> TestCore {
    let mut core = fixture.core(run_id);
    core.recover().await.expect("the core recovers");
    core.start_graph(accepted_run_state(run_id, None), plan, ts(100))
        .await
        .expect("the graph starts");
    core.mark_graph_ready(plan, ts(110))
        .await
        .expect("input is ready");
    core.start_graph_node(plan, node("input"), ts(120))
        .await
        .expect("input starts");
    core.complete_graph_node(plan, node("input"), ts(130))
        .await
        .expect("input completes");
    core.mark_graph_ready(plan, ts(140))
        .await
        .expect("the next nodes are ready");
    for (offset, name) in (0u64..).zip(nodes) {
        core.start_graph_node(plan, node(name), ts(150 + offset))
            .await
            .expect("the node starts");
    }
    core
}
