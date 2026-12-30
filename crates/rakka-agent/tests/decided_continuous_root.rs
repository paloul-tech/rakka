//! A decided continuous goal ends a root that has no run (issue #273).
//!
//! An agent-owned continuous root can have a run of its own, and when that run
//! fails the root stays open to go on admitting epochs (issue #254). A goal
//! decided on its criteria retires the wake gate, so no epoch can be admitted
//! again. Once nothing is out on the root's ledger, neither its own run nor an
//! epoch, nothing else would end it, so the decided goal does: the root ends
//! `Cancelled`, `goal-<code>`, and the goal keeps its own decision.

mod common;

use common::ended_run::*;
use common::*;
use rakka_agent::testkit::{CrashPoint, ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    load_agent_task_state, run_cancel_operation_id, wake_admission_command, AgentAssignmentStatus,
    AgentDependencyFailurePolicy, AgentGoalDecision, AgentGoalLifecycleStatus, AgentGoalStatus,
    AgentGoalTerminalReason, AgentModelTurn, AgentOperationId, AgentOperationKind, AgentRunScope,
    AgentSchemaPolicy, AgentTaskContent, AgentTaskCreation, AgentTaskDependencyDeclaration,
    AgentTaskDependencyOutcome, AgentTaskEntityCommand, AgentTaskEntityReply, AgentTaskHistoryKind,
    AgentTaskId, AgentTaskOwnership, AgentTaskScope, AgentTaskStatus, AgentTaskTerminalReason,
    AgentWakeDisposition, AgentWakeOutcome, ScheduleRevision, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use serde_json::json;

const TOOL: &str = "lookup";

fn proposing() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "resolved" })).expect("inline-bounded"),
        )
}

/// The root's own run calls a tool that is down, and fails. The turns after
/// that are the epochs': each proposes.
fn fixture() -> Fixture {
    Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })))
            .with_turn(proposing())
            .with_turn(proposing())
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
    )
}

/// An agent-owned continuous root with an activated goal contract and no
/// evaluator, so an operator's `RecordGoalDecision` can decide it. Its own run
/// is assigned and accepted at once.
async fn create_root(fx: &Fixture) {
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, TASK, "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(AgentTaskCreation {
                definition: unbounded_task_definition(),
                input: AgentTaskContent::inline(json!({ "ticket": 1 })).expect("inline-bounded"),
                assignee: Some(agent_id()),
                team: None,
                goal: Some(goal_id()),
                goal_mode: continuous_goal_mode(wake_policy()),
                goal_spec: Some(Box::new(goal_spec_draft(goal_spec(), true))),
                parent: None,
                dependencies: Vec::new(),
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            }),
        })
        .await
        .expect("the root creates");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
}

fn decision_command(
    fx_revision: rakka_agent::AgentRevisionNumber,
    reason: AgentGoalTerminalReason,
) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::RecordGoalDecision {
        operation_id: AgentOperationId::new(AgentOperationKind::Command, [TENANT, TASK, "decide"])
            .expect("the operation id derives"),
        decision: Box::new(AgentGoalDecision {
            reason,
            evaluation: Some(Box::new(goal_evaluation())),
            provenance: Some(Box::new(provenance(30))),
            expected_status_revision: fx_revision,
        }),
    }
}

/// Records `reason` as the goal's decision through the operator's command.
async fn decide(fx: &Fixture, reason: AgentGoalTerminalReason) {
    let revision = fx
        .task_snapshot()
        .await
        .goal_state
        .expect("the root holds a goal")
        .status_revision;
    let reply = fx
        .apply_task_command(decision_command(revision, reason))
        .await
        .expect("the decision applies");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
}

async fn settle_run(fx: &Fixture, scope: &AgentRunScope) {
    let mut run = fx.run_at(scope);
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
}

/// Drives the root's own run until it has failed and its budget is home. The
/// pump settles the root only while the run is live, so no settle pass of the
/// root comes after the run ended.
async fn fail_own_run(fx: &Fixture) {
    fx.pump().await.expect("the loop stops");
    for _round in 0..8 {
        if fx.task_snapshot().await.outstanding_escrow == 0 {
            break;
        }
        settle_run(fx, &run_scope()).await;
    }
    assert_eq!(
        run_status(fx, &run_scope()).await,
        Some(rakka_agent::AgentRunStatus::Failed),
        "the root's own run failed"
    );
}

async fn settle_root(fx: &Fixture, passes: usize) {
    for _pass in 0..passes {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
}

/// The root ended for its goal's decision.
#[track_caller]
fn assert_ended_for(
    task: &rakka_agent::AgentTaskSnapshot,
    reason: AgentGoalTerminalReason,
    goal: AgentGoalStatus,
) {
    assert_eq!(task.status, AgentTaskStatus::Cancelled, "the root ended");
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: format!("goal-{}", reason.code()),
        })
    );
    assert_eq!(task.goal_state.as_ref().map(|view| view.status), Some(goal));
}

/// The root is open, its goal decided, and nothing ends it yet.
#[track_caller]
fn assert_still_open(task: &rakka_agent::AgentTaskSnapshot) {
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);
}

/// The run-cancels the root has sent its run of generation 1: how many the
/// journal holds unanswered, and how many answered.
async fn run_cancels(fx: &Fixture) -> (usize, usize) {
    let operation = run_cancel_operation_id(&task_scope(), generation(1)).expect("the id derives");
    let encoded = serde_json::to_value(stored_state(fx).await).expect("the state encodes");
    let count = |list: &str| {
        encoded["journal"][list]
            .as_array()
            .expect("the journal holds the list")
            .iter()
            .filter(|entry| entry.to_string().contains(operation.as_str()))
            .count()
    };
    (count("pending"), count("settled"))
}

/// Delivers one wake admission and returns how the root dispositioned it.
async fn deliver_wake(
    fx: &Fixture,
    binding: &rakka_agent::AgentWakeBinding,
) -> AgentWakeDisposition {
    let reply = fx
        .apply_task_command(wake_admission_command(binding.clone()).expect("derives"))
        .await
        .expect("the wake is delivered");
    let outcome = match reply {
        AgentTaskEntityReply::Applied { outcome } | AgentTaskEntityReply::Duplicate { outcome } => {
            outcome
        }
        other => panic!("the wake was not recorded: {other:?}"),
    };
    match outcome.wake {
        Some(AgentWakeOutcome::Disposition(disposition)) => disposition,
        other => panic!("no disposition: {other:?}"),
    }
}

async fn history_count(fx: &Fixture, kind: AgentTaskHistoryKind) -> usize {
    task_history(fx)
        .await
        .iter()
        .filter(|entry| entry.kind == kind)
        .count()
}

// --- the root ends ---------------------------------------------------------

/// The run failed first, the goal is decided second: the decision command's
/// own settle pass ends the root, whichever way the criteria went.
#[tokio::test]
async fn a_decided_goal_ends_a_root_whose_own_run_failed() {
    for (reason, goal) in [
        (
            AgentGoalTerminalReason::CriteriaSatisfied,
            AgentGoalStatus::Satisfied,
        ),
        (
            AgentGoalTerminalReason::CriteriaNotMet,
            AgentGoalStatus::Unsatisfied,
        ),
    ] {
        let fx = fixture();
        create_root(&fx).await;
        fail_own_run(&fx).await;
        settle_root(&fx, 3).await;
        let root = fx.task_snapshot().await;
        assert_still_open(&root);
        assert_eq!(root.outstanding_escrow, 0, "nothing is out on the ledger");

        decide(&fx, reason.clone()).await;

        assert_ended_for(&fx.task_snapshot().await, reason.clone(), goal);
        assert_eq!(
            history_count(&fx, AgentTaskHistoryKind::Terminated).await,
            1
        );
        // The ended run is sent the cancel every accepted generation is owed,
        // and only answers it.
        assert_eq!(run_cancels(&fx).await, (0, 1), "sent once and answered");
        assert_eq!(
            run_status(&fx, &run_scope()).await,
            Some(rakka_agent::AgentRunStatus::Failed)
        );

        // Ended once: later passes find nothing to do and write nothing.
        let revision = task_revision(&fx).await;
        settle_root(&fx, 2).await;
        assert_eq!(task_revision(&fx).await, revision, "{reason:?}");
        assert_eq!(
            history_count(&fx, AgentTaskHistoryKind::Terminated).await,
            1
        );
    }
}

/// The human-owned twin. Such a root never has a run, and a person can still
/// complete it, so its decided goal does not end it.
#[tokio::test]
async fn a_decided_goal_leaves_a_human_owned_root_to_its_person() {
    for (reason, goal) in [
        (
            AgentGoalTerminalReason::CriteriaSatisfied,
            AgentGoalStatus::Satisfied,
        ),
        (
            AgentGoalTerminalReason::CriteriaNotMet,
            AgentGoalStatus::Unsatisfied,
        ),
    ] {
        let fx = fixture();
        fx.instantiate_agent().await;
        fx.apply_task_command(continuous_goal_control_creation_command(
            continuous_goal_mode(wake_policy()),
            goal_spec_draft(goal_spec(), true),
        ))
        .await
        .expect("the root creates");
        let before = fx.task_snapshot().await;
        assert_eq!(before.outstanding_escrow, 0, "nothing is out on the ledger");

        decide(&fx, reason).await;
        settle_root(&fx, 3).await;

        let root = fx.task_snapshot().await;
        assert_eq!(root.goal_state.as_ref().map(|view| view.status), Some(goal));
        assert_eq!(root.status, before.status, "the root waits for its person");
        assert!(root.cancellation.is_none(), "{:?}", root.cancellation);
        assert_eq!(
            history_count(&fx, AgentTaskHistoryKind::Terminated).await,
            0
        );

        fx.apply_task_command(a_persons_result())
            .await
            .expect("the person's result applies");
        let root = fx.task_snapshot().await;
        assert_eq!(root.status, AgentTaskStatus::Completed);
        assert_eq!(root.goal_state.as_ref().map(|view| view.status), Some(goal));
    }
}

/// The goal is decided while the root's own run is live: the root is left to
/// that run, and is neither ended nor sends the run a cancel. When the run
/// fails, the budget it returns is what ends the root, before any settle pass
/// of the root: a delivery makes local progress only, so the cancel the end
/// owes the run goes out on the root's next pass.
#[tokio::test]
async fn a_decided_root_is_left_to_its_live_run_and_ends_when_it_fails() {
    let fx = fixture();
    create_root(&fx).await;
    decide(&fx, AgentGoalTerminalReason::CriteriaSatisfied).await;

    settle_root(&fx, 3).await;
    let root = fx.task_snapshot().await;
    assert_still_open(&root);
    assert_eq!(root.outstanding_escrow, 1, "the live run holds its budget");
    assert_eq!(
        root.goal_state.as_ref().map(|view| view.status),
        Some(AgentGoalStatus::Satisfied)
    );
    assert_eq!(
        run_cancels(&fx).await,
        (0, 0),
        "a live run is not cancelled"
    );

    fail_own_run(&fx).await;

    assert_ended_for(
        &fx.task_snapshot().await,
        AgentGoalTerminalReason::CriteriaSatisfied,
        AgentGoalStatus::Satisfied,
    );
    assert_eq!(run_cancels(&fx).await, (1, 0), "owed, not sent yet");
    settle_root(&fx, 1).await;
    assert_eq!(run_cancels(&fx).await, (0, 1), "sent and answered");
}

/// An epoch running when the goal is decided runs to its end. A wake parked
/// behind it before the decision, and one delivered after, start nothing. Once
/// the epoch is home, the root ends.
#[tokio::test]
async fn a_running_epoch_holds_the_decided_root_open_until_its_result() {
    let fx = fixture();
    create_root(&fx).await;
    fail_own_run(&fx).await;
    settle_root(&fx, 2).await;

    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let parked = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    let dispositions = {
        let mut dispositions = Vec::new();
        for binding in [&first, &parked] {
            dispositions.push(deliver_wake(&fx, binding).await);
        }
        dispositions
    };
    assert!(
        matches!(
            dispositions[1],
            AgentWakeDisposition::Coalesced { replaced: None, .. }
        ),
        "the second wake waits behind the first: {:?}",
        dispositions[1]
    );
    assert_eq!(
        fx.task_snapshot().await.outstanding_escrow,
        1,
        "one epoch runs and the second wake waits behind it"
    );

    decide(&fx, AgentGoalTerminalReason::CriteriaSatisfied).await;
    let late = scheduled_wake_binding(125_000, ScheduleRevision::INITIAL);
    let barred = deliver_wake(&fx, &late).await;
    assert!(
        matches!(
            barred,
            AgentWakeDisposition::Barred {
                status: AgentGoalLifecycleStatus::Retired,
                ..
            }
        ),
        "the retired gate bars it: {barred:?}"
    );
    settle_root(&fx, 2).await;
    let root = fx.task_snapshot().await;
    assert_still_open(&root);
    assert_eq!(root.outstanding_escrow, 1, "only the first epoch is out");

    let (epoch, epoch_run) = epoch_scopes_for(first.wake_id());
    fx.pump_epoch(&epoch, &epoch_run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(
        status_at(&fx, &epoch).await,
        Some(AgentTaskStatus::Completed),
        "the epoch's result was recorded"
    );
    assert_ended_for(
        &fx.task_snapshot().await,
        AgentGoalTerminalReason::CriteriaSatisfied,
        AgentGoalStatus::Satisfied,
    );
    for binding in [&parked, &late] {
        let (never, _run) = epoch_scopes_for(binding.wake_id());
        assert_eq!(status_at(&fx, &never).await, None, "no epoch was started");
    }
    assert_eq!(fx.task_snapshot().await.outstanding_escrow, 0);
}

/// The owner is lost once the decision has committed and before anything
/// ends the root. That is the state an earlier build leaves such a root in.
/// The next settle pass ends it, once.
#[tokio::test]
async fn a_decided_root_its_lost_owner_did_not_end_is_ended_by_the_next_pass() {
    let fx = fixture();
    create_root(&fx).await;
    fail_own_run(&fx).await;
    settle_root(&fx, 2).await;

    let revision = fx
        .task_snapshot()
        .await
        .goal_state
        .expect("the root holds a goal")
        .status_revision;
    // `crash_at` counts writes from here.
    fx.tasks.crash_at(1, CrashPoint::AfterWrite);
    let lost = fx
        .apply_task_command(decision_command(
            revision,
            AgentGoalTerminalReason::CriteriaSatisfied,
        ))
        .await;
    assert!(lost.is_err(), "the owner is lost: {lost:?}");
    fx.tasks.assert_crash_fired(1, CrashPoint::AfterWrite);
    let root = fx.task_snapshot().await;
    assert_still_open(&root);
    assert_eq!(
        root.goal_state.as_ref().map(|view| view.status),
        Some(AgentGoalStatus::Satisfied),
        "the decision committed"
    );

    settle_root(&fx, 1).await;

    assert_ended_for(
        &fx.task_snapshot().await,
        AgentGoalTerminalReason::CriteriaSatisfied,
        AgentGoalStatus::Satisfied,
    );
    settle_root(&fx, 2).await;
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::Terminated).await,
        1
    );
}

// --- what hears the end ----------------------------------------------------

fn scope_of(task: &str) -> AgentTaskScope {
    AgentTaskScope::new(tenant(), AgentTaskId::new(task).expect("valid")).expect("valid")
}

/// Creates a human-owned task that depends on the root under `policy`.
async fn create_dependent(fx: &Fixture, task: &str, policy: AgentDependencyFailurePolicy) {
    let mut declaration = AgentTaskDependencyDeclaration::new(task_scope().task().clone());
    declaration.policy = policy;
    fx.apply_task_command_at(
        &scope_of(task),
        AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, task, "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(AgentTaskCreation {
                definition: task_definition().with_ownership(AgentTaskOwnership::Human),
                input: AgentTaskContent::inline(json!({ "ticket": 2 })).expect("inline-bounded"),
                assignee: None,
                team: None,
                goal: None,
                goal_mode: Default::default(),
                goal_spec: None,
                parent: None,
                dependencies: vec![declaration],
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            }),
        },
    )
    .await
    .expect("the dependent creates");
    assert_eq!(
        status_at(fx, &scope_of(task)).await,
        Some(AgentTaskStatus::Blocked)
    );
}

async fn status_at(fx: &Fixture, scope: &AgentTaskScope) -> Option<AgentTaskStatus> {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .and_then(|state| state.task().map(|task| task.status))
}

/// A task that depends on the root was blocked for good. It now hears the
/// root's end: under the default policy it is cancelled, and under
/// `ContinueWithEvidence` it goes on with the outcome as evidence.
#[tokio::test]
async fn a_dependent_of_the_decided_root_hears_its_end() {
    let fx = fixture();
    create_root(&fx).await;
    create_dependent(
        &fx,
        "follow-up",
        AgentDependencyFailurePolicy::CancelDependents,
    )
    .await;
    create_dependent(
        &fx,
        "follow-up-evidence",
        AgentDependencyFailurePolicy::ContinueWithEvidence,
    )
    .await;

    fail_own_run(&fx).await;
    decide(&fx, AgentGoalTerminalReason::CriteriaSatisfied).await;
    for _round in 0..4 {
        settle_root(&fx, 1).await;
        for task in ["follow-up", "follow-up-evidence"] {
            fx.settle_task_at(&scope_of(task))
                .await
                .expect("the dependent settles");
        }
    }

    assert_eq!(
        status_at(&fx, &scope_of("follow-up")).await,
        Some(AgentTaskStatus::Cancelled)
    );
    let evidence = load_agent_task_state(
        &fx.tasks,
        &scope_of("follow-up-evidence"),
        &AgentSchemaPolicy::default(),
    )
    .await
    .expect("the state loads")
    .expect("the dependent exists");
    let evidence = evidence.task().expect("the dependent exists");
    assert_eq!(evidence.status, AgentTaskStatus::WaitingForInput);
    assert!(
        evidence.cancellation.is_none(),
        "{:?}",
        evidence.cancellation
    );
    assert_eq!(
        evidence
            .dependencies
            .get(task_scope().task())
            .and_then(|edge| edge.outcome),
        Some(AgentTaskDependencyOutcome::Cancelled)
    );
}

/// A delivery can end the decided root too, and a delivery sends nothing. The
/// dependent hears the end on the root's next settle pass.
#[tokio::test]
async fn a_dependent_hears_an_end_that_landed_in_a_delivery() {
    let fx = fixture();
    create_root(&fx).await;
    create_dependent(
        &fx,
        "follow-up",
        AgentDependencyFailurePolicy::CancelDependents,
    )
    .await;
    decide(&fx, AgentGoalTerminalReason::CriteriaSatisfied).await;
    settle_root(&fx, 2).await;
    assert_still_open(&fx.task_snapshot().await);

    // The failed run's budget return ends the root, and no pass follows it.
    fail_own_run(&fx).await;
    assert_ended_for(
        &fx.task_snapshot().await,
        AgentGoalTerminalReason::CriteriaSatisfied,
        AgentGoalStatus::Satisfied,
    );
    assert_eq!(
        status_at(&fx, &scope_of("follow-up")).await,
        Some(AgentTaskStatus::Blocked),
        "a delivery sends nothing"
    );

    settle_root(&fx, 1).await;

    assert_eq!(
        status_at(&fx, &scope_of("follow-up")).await,
        Some(AgentTaskStatus::Cancelled)
    );
}

// --- what holds the root open ----------------------------------------------

/// The goal is decided while the root's assignment is still only offered.
/// The offer holds a share of the ledger, so the root waits: the offer is
/// delivered, its run works and fails, and only then does the root end.
#[tokio::test]
async fn a_decided_root_whose_offer_is_in_flight_waits_for_it() {
    let fx = fixture();
    fx.run_transport.inject(ExchangeFault::LoseEnvelope);
    create_root(&fx).await;
    let root = fx.task_snapshot().await;
    assert_eq!(root.status, AgentTaskStatus::Assigned);
    assert_eq!(
        root.assignment.as_ref().map(|assignment| assignment.status),
        Some(AgentAssignmentStatus::Offered)
    );

    // The decision command's own settle pass re-drives the offer, so lose it
    // once more: the offer stays in flight across the decision.
    fx.run_transport.inject(ExchangeFault::LoseEnvelope);
    decide(&fx, AgentGoalTerminalReason::CriteriaSatisfied).await;
    let root = fx.task_snapshot().await;
    assert_eq!(root.status, AgentTaskStatus::Assigned);
    assert!(root.cancellation.is_none(), "{:?}", root.cancellation);
    assert_eq!(
        root.assignment.as_ref().map(|assignment| assignment.status),
        Some(AgentAssignmentStatus::Offered)
    );
    assert_eq!(
        root.goal_state.as_ref().map(|view| view.status),
        Some(AgentGoalStatus::Satisfied)
    );
    assert_eq!(root.outstanding_escrow, 1, "the offer holds its share");
    assert_eq!(run_cancels(&fx).await, (0, 0));

    settle_root(&fx, 1).await;
    let root = fx.task_snapshot().await;
    assert_still_open(&root);
    assert_eq!(
        root.assignment.as_ref().map(|assignment| assignment.status),
        Some(AgentAssignmentStatus::Accepted),
        "the offer was delivered"
    );
    assert_eq!(run_cancels(&fx).await, (0, 0));

    fail_own_run(&fx).await;

    assert_ended_for(
        &fx.task_snapshot().await,
        AgentGoalTerminalReason::CriteriaSatisfied,
        AgentGoalStatus::Satisfied,
    );
}
