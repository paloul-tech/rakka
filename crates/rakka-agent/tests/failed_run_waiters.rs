//! Everyone waiting on a task hears when its run fails (issue #254).
//!
//! A task whose run failed used to stay open, so whatever waited on it waited
//! too: a parent run's fan-in until its deadline, a dependent task, a team's
//! board entry, and a continuous goal's slot, for good. The task now ends
//! itself, and its owed reports reach each of them.
//!
//! Every test makes a real run fail on a real tool call, except the last,
//! which cancels the run. None injects a result or edits a stored record. Each
//! asserts the waiting state first, so the later assertion shows a change
//! rather than a world where nothing ever started. The pass that ends the task
//! also delivers its reports (issue #281), so each waiter hears of a failure in
//! that one pass.

mod common;

use std::sync::atomic::Ordering;

use common::team_board::{claim_command, entry, team_scope, world_over, MEMBER};
use common::{
    calling, committed_children, continuous_control_creation_command, continuous_goal_mode,
    create_delegated_child, delegation_config_with_fan_in, delegation_tool_id, epoch_scopes_for,
    fan_in_tool_id, goal_spec_draft, goal_spec_with_fan_out, goal_task_creation_command,
    proposing_turn, run_scope, scheduled_wake_binding, task_definition, task_scope, tenant,
    wake_policy, Fixture, SkillNamedExecutor, AGENT, SKILL, TASK, TENANT,
};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    load_agent_run_state, load_agent_task_state, run_id_for_assignment, wake_admission_command,
    AgentAssignmentGeneration, AgentGoalLifecycleStatus, AgentLoopPhase, AgentModelTurn,
    AgentOperationId, AgentOperationKind, AgentRunScope, AgentRunStatus, AgentSchemaPolicy,
    AgentTaskContent, AgentTaskCreation, AgentTaskDependencyDeclaration,
    AgentTaskDependencyOutcome, AgentTaskEntityCommand, AgentTaskId, AgentTaskOwnership,
    AgentTaskScope, AgentTaskState, AgentTaskStatus, AgentTaskTerminalReason,
    AgentTeamBoardEntryStatus, AgentToolCallId, AgentToolCallRequest, AgentWakeControllerState,
    AgentWakeDisposition, AgentWakeScanOutcome, ScheduleRevision,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use serde_json::json;

const TOOL: &str = "lookup";

/// One tool call, and the tool is down.
fn failing(dispatcher: ScriptedDispatcher) -> ScriptedDispatcher {
    dispatcher.with_tool_failure(TOOL, "tool-unavailable", "the tool is down")
}

fn run_of(task: &AgentTaskScope, agent: &str) -> AgentRunScope {
    let run = run_id_for_assignment(task.task(), AgentAssignmentGeneration::new(1))
        .expect("the run id derives");
    AgentRunScope::new(
        tenant(),
        rakka_agent::AgentId::new(agent).expect("the agent id is valid"),
        run,
    )
    .expect("the run scope is valid")
}

async fn task_state(fx: &Fixture, scope: &AgentTaskScope) -> AgentTaskState {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .expect("the task exists")
}

async fn run_status(fx: &Fixture, run: &AgentRunScope) -> Option<AgentRunStatus> {
    load_agent_run_state(&fx.runs, run, &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .and_then(|state| state.status())
}

/// Settles `run` once, and drives the model and tool calls it owes.
async fn drive_run(fx: &Fixture, run: &AgentRunScope) {
    let mut entity = fx.run_at(run);
    if entity.recover(fx.now()).await.is_err() {
        return;
    }
    entity
        .settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut entity, &fx.router, fx.now())
        .await
        .expect("the run's calls are driven");
}

/// Settles `run` without driving any call: its owed exchanges go out, and
/// nothing is asked of the model.
async fn settle_run_only(fx: &Fixture, run: &AgentRunScope) {
    let mut entity = fx.run_at(run);
    if entity.recover(fx.now()).await.is_ok() {
        entity
            .settle_side_effects(&fx.router, fx.now())
            .await
            .expect("the run settles");
    }
}

/// Drives `run` until it has ended, settling `task` along the way, and stops
/// before the settle pass that would let the task hear: the run's budget has
/// come home, and the task is still in progress.
async fn fail_the_run(fx: &Fixture, run: &AgentRunScope, task: &AgentTaskScope) {
    for _round in 0..16 {
        drive_run(fx, run).await;
        if run_status(fx, run).await.is_some_and(|s| s.is_terminal()) {
            break;
        }
        fx.settle_task_at(task).await.expect("the task settles");
    }
    assert_eq!(
        run_status(fx, run).await,
        Some(AgentRunStatus::Failed),
        "the run failed on its tool"
    );
    // The run's budget return reaches the task on the run's own settle pass.
    settle_run_only(fx, run).await;
}

// --- a delegating parent ---------------------------------------------------

/// The parent delegates once and waits on its fan-in, with a deadline far
/// ahead of the fixture clock.
const DEADLINE: u64 = 5_000;

fn delegating_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Delegating, and waiting for the answer.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("delegate-1").expect("call id"),
                delegation_tool_id(),
                json!({ "skill": SKILL, "input": { "text": "hello" } }),
            )
            .expect("the tool call is bounded"),
        )
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("await-1").expect("call id"),
                fan_in_tool_id(),
                json!({ "deadline": DEADLINE }),
            )
            .expect("the tool call is bounded"),
        )
}

#[tokio::test]
async fn a_delegating_run_hears_before_its_deadline() {
    // The queue is read in call order: the parent delegates, then its child
    // calls the tool that is down, then the parent writes up what it heard.
    let fx = Fixture::new(failing(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn(delegating_turn())
                .with_turn(calling(TOOL, json!({ "n": 1 })))
                .with_turn(proposing_turn()),
        )
        .with_a2a_send_executor(SkillNamedExecutor::new()),
    ))
    .with_delegation(delegation_config_with_fan_in());
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec_with_fan_out(None, None), true),
    ))
    .await
    .expect("the parent task creates");
    fx.pump().await.expect("the parent delegates and parks");

    let children = committed_children(&fx).await;
    assert_eq!(children.len(), 1);
    let (delegation, child_task) = children[0].clone();
    let child = AgentTaskScope::new(tenant(), child_task.clone()).expect("the scope is valid");
    let child_run = run_of(&child, AGENT);
    create_delegated_child(
        &fx,
        &delegation,
        &child_task,
        SKILL,
        task_definition(),
        Some(common::agent_id()),
    )
    .await;

    // The waiting state: the fan-in is open, and the deadline is far off.
    async fn fan_in_state(fx: &Fixture) -> (AgentLoopPhase, Option<String>) {
        let state = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
            .await
            .expect("the parent run loads")
            .expect("the parent run exists");
        let loop_state = state.loop_state().expect("the loop is running");
        let code = loop_state
            .fan_in()
            .and_then(|group| group.resolution.as_ref())
            .map(|resolution| resolution.code.clone());
        (loop_state.phase(), code)
    }
    assert_eq!(
        fan_in_state(&fx).await,
        (AgentLoopPhase::AwaitingChildren, None),
        "the parent waits on its child"
    );
    assert!(
        fx.now().as_millis() < DEADLINE,
        "now is before the deadline"
    );

    fail_the_run(&fx, &child_run, &child).await;
    assert_eq!(
        task_state(&fx, &child).await.status(),
        Some(AgentTaskStatus::InProgress),
        "the child's task has not heard yet"
    );
    assert_eq!(
        fan_in_state(&fx).await,
        (AgentLoopPhase::AwaitingChildren, None),
        "the parent still waits"
    );

    // One pass ends the child's task and delivers its report.
    fx.settle_task_at(&child).await.expect("the child settles");
    let heard = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the parent run loads")
        .expect("the parent run exists")
        .loop_state()
        .expect("the loop is running")
        .delegation(&delegation)
        .expect("the cell exists")
        .result
        .clone()
        .expect("the parent heard in the pass that ended the child");
    assert_eq!(heard.status, AgentTaskStatus::Failed);

    for _round in 0..4 {
        fx.pump().await.expect("the parent settles");
    }
    let child_state = task_state(&fx, &child).await;
    let child_task_record = child_state.task().expect("the child exists");
    assert_eq!(child_task_record.status, AgentTaskStatus::Failed);
    assert!(matches!(
        child_task_record.terminal_reason,
        Some(AgentTaskTerminalReason::RunFailed { .. })
    ));

    assert!(fx.now().as_millis() < DEADLINE, "now is still before it");
    let parent = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the parent run loads")
        .expect("the parent run exists");
    assert_eq!(parent.status(), Some(AgentRunStatus::Completed));
    let loop_state = parent.loop_state().expect("the loop state");
    let resolution = loop_state
        .fan_in()
        .expect("the group is retained")
        .resolution
        .clone()
        .expect("the group resolved");
    assert!(!resolution.satisfied, "the one child failed");
    assert_ne!(resolution.code, "timed-out", "the deadline had not fired");
    let report = loop_state
        .delegation(&delegation)
        .expect("the cell exists")
        .result
        .clone()
        .expect("the child's report arrived");
    assert_eq!(report.status, AgentTaskStatus::Failed);
    assert_eq!(report.terminal_reason.as_deref(), Some("run-failed"));
}

// --- a dependent -----------------------------------------------------------

#[tokio::test]
async fn a_dependent_is_cancelled() {
    let fx = Fixture::new(failing(
        ScriptedDispatcher::new().with_turn(calling(TOOL, json!({ "n": 1 }))),
    ));
    fx.instantiate_agent().await;
    fx.create_task().await;

    const DEPENDENT: &str = "waiting-ticket";
    let dependent = AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(DEPENDENT).expect("the task id is valid"),
    )
    .expect("the scope is valid");
    fx.apply_task_command_at(
        &dependent,
        AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, DEPENDENT, "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(AgentTaskCreation {
                definition: task_definition().with_ownership(AgentTaskOwnership::Human),
                input: AgentTaskContent::inline(json!({ "ticket": 2 }))
                    .expect("the input is inline-bounded"),
                assignee: None,
                team: None,
                goal: None,
                goal_mode: Default::default(),
                goal_spec: None,
                parent: None,
                dependencies: vec![AgentTaskDependencyDeclaration::new(
                    task_scope().task().clone(),
                )],
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            }),
        },
    )
    .await
    .expect("the dependent creates");
    for _round in 0..4 {
        fx.settle_task_at(&dependent)
            .await
            .expect("the dependent settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the upstream settles");
    }

    // The waiting state: the dependent is blocked, and its edge is open.
    let waiting = task_state(&fx, &dependent).await;
    let waiting = waiting.task().expect("the dependent exists");
    assert_eq!(waiting.status, AgentTaskStatus::Blocked);
    assert_eq!(
        waiting
            .dependencies
            .get(task_scope().task())
            .expect("the edge stands")
            .outcome,
        None
    );

    fail_the_run(&fx, &run_scope(), &task_scope()).await;
    assert_eq!(
        task_state(&fx, &dependent).await.status(),
        Some(AgentTaskStatus::Blocked),
        "the dependent has not heard yet"
    );

    // One pass ends the upstream and tells the dependent.
    fx.settle_task_at(&task_scope())
        .await
        .expect("the upstream settles");
    let upstream = task_state(&fx, &task_scope()).await;
    assert_eq!(upstream.status(), Some(AgentTaskStatus::Failed));
    let after = task_state(&fx, &dependent).await;
    let after = after.task().expect("the dependent exists");
    assert_eq!(after.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        after.terminal_reason,
        Some(AgentTaskTerminalReason::DependencyNotSatisfied {
            dependency: task_scope().task().clone(),
            outcome: AgentTaskDependencyOutcome::Failed,
        })
    );
}

// --- a team's board entry --------------------------------------------------

#[tokio::test]
async fn a_board_entry_closes() {
    let fx = world_over(
        Fixture::new(failing(
            ScriptedDispatcher::new().with_turn(calling(TOOL, json!({ "n": 1 }))),
        )),
        true,
    )
    .await;
    let member_run = run_of(&task_scope(), MEMBER);

    // The member claims the entry, and its run starts, without a model call:
    // the entry is claimed and active, and the task is in progress.
    fx.apply_team_command_at(&team_scope(), claim_command())
        .await
        .expect("the claim applies");
    for _round in 0..6 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        settle_run_only(&fx, &member_run).await;
        fx.settle_team_at(&team_scope())
            .await
            .expect("the team settles");
    }
    let waiting = entry(&fx).await.expect("the board holds the entry");
    assert_eq!(waiting.status, AgentTeamBoardEntryStatus::Active);
    assert!(waiting.claim.is_some(), "the entry is claimed");
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::InProgress);
    assert_eq!(
        run_status(&fx, &member_run).await,
        Some(AgentRunStatus::WaitingForEffect),
        "the member's run is alive, waiting for its first model call"
    );

    // The member's run fails on its tool, and the entry closes because of it.
    fail_the_run(&fx, &member_run, &task_scope()).await;
    let still = entry(&fx).await.expect("the board holds the entry");
    assert_eq!(still.status, AgentTeamBoardEntryStatus::Active);

    // One pass ends the task and closes its entry.
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert!(task.team_terminal_notice_settled);
    let closed = entry(&fx).await.expect("the board holds the entry");
    assert_eq!(closed.status, AgentTeamBoardEntryStatus::Done);
    assert!(closed.claim.is_none(), "the close cleared the claim");
    assert_eq!(closed.last_code.as_deref(), Some("run-failed"));
}

// --- a continuous goal -----------------------------------------------------

async fn controller_of(fx: &Fixture) -> AgentWakeControllerState {
    task_state(fx, &task_scope())
        .await
        .task()
        .expect("the root is created")
        .wake_controller
        .clone()
        .expect("the controller exists")
}

#[tokio::test]
async fn a_failed_epoch_frees_its_slot_and_backs_off() {
    let fx = Fixture::new(failing(
        ScriptedDispatcher::new().with_turn(calling(TOOL, json!({ "n": 1 }))),
    ));
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;

    // One occurrence runs; another arrives and waits behind it.
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(10, ScheduleRevision::INITIAL);
    for binding in [&first, &second] {
        fx.apply_task_command(wake_admission_command(binding.clone()).expect("derives"))
            .await
            .expect("the wake is delivered");
    }
    let waiting = controller_of(&fx).await;
    assert_eq!(waiting.active().len(), 1, "the slot is taken");
    assert_eq!(waiting.lifecycle().consecutive_failures(), 0);
    assert_eq!(waiting.pending().len(), 1, "the second wake waits");

    // Driven by hand: `pump_epoch` settles the epoch until it owes nothing, so
    // it would hide a report the ending pass left owed.
    let (epoch, epoch_run) = epoch_scopes_for(first.wake_id());
    fail_the_run(&fx, &epoch_run, &epoch).await;
    assert_eq!(
        task_state(&fx, &epoch).await.status(),
        Some(AgentTaskStatus::InProgress),
        "the epoch has not heard yet"
    );
    assert_eq!(
        controller_of(&fx).await.active().len(),
        1,
        "the slot is still taken"
    );

    // One pass ends the epoch and frees its slot.
    fx.settle_task_at(&epoch).await.expect("the epoch settles");
    assert_eq!(
        task_state(&fx, &epoch).await.status(),
        Some(AgentTaskStatus::Failed)
    );
    assert!(
        controller_of(&fx).await.active().is_empty(),
        "the slot is free"
    );

    // The root's own passes park the backoff re-wake.
    for _round in 0..4 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
    let after = controller_of(&fx).await;
    assert!(after.active().is_empty(), "the slot stays free");
    assert_eq!(after.lifecycle().consecutive_failures(), 1);
    assert_eq!(after.lifecycle().status(), AgentGoalLifecycleStatus::Active);
    let until = after
        .lifecycle()
        .backoff_until()
        .expect("the backoff is in force");
    assert_eq!(after.pending().len(), 1, "the backoff holds the next wake");
    assert!(
        after
            .lifecycle()
            .rewakes()
            .backoff
            .is_some_and(|s| s.parked),
        "the backoff re-wake is parked"
    );

    // Once the backoff is due, the parked re-wake admits the next epoch.
    fx.clock.store(until.as_millis() + 1, Ordering::SeqCst);
    let scan = fx.wake_scanner().scan_due().await.expect("the pass runs");
    assert_eq!(scan.outcomes.len(), 1);
    assert!(matches!(
        &scan.outcomes[0],
        AgentWakeScanOutcome::Dispositioned {
            disposition: AgentWakeDisposition::Retried { .. },
            ..
        }
    ));
    let retried = controller_of(&fx).await;
    assert_eq!(retried.active().len(), 1);
    assert_eq!(retried.active()[0].binding().wake_id(), second.wake_id());
}

#[tokio::test]
async fn an_epoch_whose_run_is_cancelled_frees_its_slot_only() {
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(proposing_turn()));
    fx.instantiate_agent().await;
    fx.apply_task_command(continuous_control_creation_command(continuous_goal_mode(
        wake_policy(),
    )))
    .await
    .expect("the control task creates");
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    fx.apply_task_command(wake_admission_command(first.clone()).expect("derives"))
        .await
        .expect("the wake is delivered");
    let (epoch, epoch_run) = epoch_scopes_for(first.wake_id());

    // The epoch's run exists and has asked for its first model call, and
    // somebody cancels the run, not the task.
    for _round in 0..4 {
        fx.settle_task_at(&epoch).await.expect("the epoch settles");
        settle_run_only(&fx, &epoch_run).await;
    }
    let mut run = fx.run_at(&epoch_run);
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(
        rakka_agent::AgentRunEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, TASK, "cancel-the-run"],
            )
            .expect("the operation id derives"),
            reason: "operator stopped the run".to_string(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the cancel applies");
    let waiting = controller_of(&fx).await;
    assert_eq!(waiting.active().len(), 1, "the slot is taken");
    assert_eq!(waiting.lifecycle().consecutive_failures(), 0);
    assert_eq!(
        task_state(&fx, &epoch).await.status(),
        Some(AgentTaskStatus::InProgress),
        "the epoch's task is open"
    );

    fx.pump_epoch(&epoch, &epoch_run)
        .await
        .expect("the epoch runs to its end");
    for _round in 0..4 {
        fx.settle_task_at(&epoch).await.expect("the epoch settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
    assert_eq!(
        run_status(&fx, &epoch_run).await,
        Some(AgentRunStatus::Cancelled)
    );
    assert_eq!(
        task_state(&fx, &epoch).await.status(),
        Some(AgentTaskStatus::Cancelled)
    );

    let after = controller_of(&fx).await;
    assert!(after.active().is_empty(), "the slot is free");
    assert_eq!(
        after.lifecycle().consecutive_failures(),
        0,
        "a cancelled epoch is no failure"
    );
    assert!(after.lifecycle().backoff_until().is_none());
    assert_eq!(after.lifecycle().status(), AgentGoalLifecycleStatus::Active);
}
