//! The pass that ends a task sends what the end owes (issue #281).
//!
//! A task's settle pass sends the exchanges it owes in one drive. A reply in
//! that drive, and the steps after it, can still end the task, and what that
//! end owes was then left to a later pass. Nobody owes an ended task another
//! pass, so its dependents could stay blocked. The pass now sends once more
//! when the task has ended: only what it has not tried yet.
//!
//! A task that a delivery ended is different. A delivery sends nothing, so
//! such a task needs one pass after it, which the host rule on
//! `AgentTaskProgress` asks for.
//!
//! Design: `docs/superpowers/specs/2026-12-21-ended-task-sends-what-it-owes-design.md`.

mod common;

use std::sync::Arc;

use common::ended_run::{run_status, stored_state, unpublished};
use common::failing_history::FailingSink;
use common::{
    calling, proposing_turn, run_scope, task_definition, task_scope, tenant, AgentStore, Fixture,
    TaskStore, TENANT,
};
use rakka_agent::testkit::{CrashPoint, ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    load_agent_task_state, AgentEntityAddress, AgentEntityClass, AgentExchangeDeliveryFuture,
    AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload, AgentExchangeReply,
    AgentExchangeResult, AgentExchangeState, AgentExchangeTransport, AgentOperationId,
    AgentOperationKind, AgentRunStatus, AgentSchemaPolicy, AgentTaskContent, AgentTaskCreation,
    AgentTaskDependencyDeclaration, AgentTaskDependencyOutcome, AgentTaskEntityCommand,
    AgentTaskEntityReply, AgentTaskEntityStore, AgentTaskError, AgentTaskHistoryCursor,
    AgentTaskHistoryKind, AgentTaskHistoryStore, AgentTaskId, AgentTaskOwnership,
    AgentTaskProgress, AgentTaskScope, AgentTaskState, AgentTaskStatus, AgentTaskTerminalReason,
    AGENT_EXCHANGE_PENDING_CAPACITY, AGENT_TASK_DECISION_PAYLOAD_TYPE,
};
use rakka_agent_workflow::AgentCorrelationId;
use rakka_persistence::DurableStateStore;
use serde_json::json;

const TOOL: &str = "lookup";
const WAITING: &str = "waiting";

fn scope(id: &str) -> AgentTaskScope {
    AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(id).expect("the task id is valid"),
    )
    .expect("the scope is valid")
}

/// The creation of a human-owned task that depends on each of `on`, under the
/// default policy: a dependency that fails or is cancelled cancels it.
fn human(id: &str, on: &[&AgentTaskScope]) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, id, "1"])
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
            dependencies: on
                .iter()
                .map(|upstream| AgentTaskDependencyDeclaration::new(upstream.task().clone()))
                .collect(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    }
}

fn cancel(id: &str) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Cancel {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Cancellation,
            [TENANT, id, "operator"],
        )
        .expect("the operation id derives"),
        reason: "no longer needed".to_string(),
    }
}

async fn create(fx: &Fixture, id: &str, on: &[&AgentTaskScope]) {
    fx.apply_task_command_at(&scope(id), human(id, on))
        .await
        .expect("the task creates");
}

async fn state_at(fx: &Fixture, at: &AgentTaskScope) -> AgentTaskState {
    load_agent_task_state(&fx.tasks, at, &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the task exists")
}

async fn status_at(fx: &Fixture, at: &AgentTaskScope) -> AgentTaskStatus {
    state_at(fx, at)
        .await
        .status()
        .expect("the task is created")
}

/// How many exchanges the stored record of `at` still owes.
async fn owed_at(fx: &Fixture, at: &AgentTaskScope) -> usize {
    state_at(fx, at)
        .await
        .exchange_journal()
        .outstanding()
        .len()
}

/// How many ends the published history of `at` holds.
async fn ends_in_the_history_of(fx: &Fixture, at: &AgentTaskScope) -> usize {
    let mut ends = 0;
    let mut cursor = Some(AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = fx
            .history
            .read(at, position)
            .await
            .expect("the history reads");
        ends += page
            .entries
            .iter()
            .filter(|entry| entry.kind == AgentTaskHistoryKind::Terminated)
            .count();
        cursor = page.next;
    }
    ends
}

async fn settle(fx: &Fixture, at: &AgentTaskScope) -> AgentTaskProgress {
    fx.settle_task_at(at).await.expect("the task settles")
}

/// A task entity at `at` that publishes to `sink`.
async fn over(
    fx: &Fixture,
    at: &AgentTaskScope,
    sink: &FailingSink,
) -> AgentTaskEntityStore<TaskStore, AgentStore, FailingSink> {
    let mut entity = AgentTaskEntityStore::new(
        at.clone(),
        fx.tasks.clone(),
        fx.agents.clone(),
        sink.clone(),
    );
    entity.recover(fx.now()).await.expect("the task recovers");
    entity
}

/// Settles the fixture's run once, and drives the calls it owes when `calls`.
async fn settle_the_run(fx: &Fixture, calls: bool) {
    let mut run = fx.run_at(&run_scope());
    if run.recover(fx.now()).await.is_err() {
        return;
    }
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    if calls {
        fx.dispatcher
            .drive(&mut run, &fx.router, fx.now())
            .await
            .expect("the run's calls are driven");
    }
}

/// The fixture's task, whose run has failed on its one tool call and brought
/// its budget home, and [`WAITING`], which depends on the task. The next pass
/// of the task asks the run how it ended, and ends the task for it.
async fn failed_run_world() -> Fixture {
    let fx = Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })))
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
    );
    fx.instantiate_agent().await;
    fx.create_task().await;
    create(&fx, WAITING, &[&task_scope()]).await;
    for _round in 0..16 {
        settle_the_run(&fx, true).await;
        if run_status(&fx, &run_scope())
            .await
            .is_some_and(|status| status.is_terminal())
        {
            break;
        }
        settle(&fx, &task_scope()).await;
    }
    assert_eq!(
        run_status(&fx, &run_scope()).await,
        Some(AgentRunStatus::Failed),
        "the run failed on its tool"
    );
    // The run's budget return reaches the task on the run's own settle pass.
    settle_the_run(&fx, false).await;
    assert_eq!(
        status_at(&fx, &task_scope()).await,
        AgentTaskStatus::InProgress,
        "the task has not heard yet"
    );
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::Blocked,
        "the dependent waits for the task"
    );
    fx
}

// --- the pass that ends a task tells whoever waits on it -------------------

/// The measured sequence of issue #281: the pass acts on the failed run's
/// answer after its drive, and ends the task there.
#[tokio::test]
async fn the_pass_that_ends_a_task_for_its_failed_run_tells_its_dependent() {
    let fx = failed_run_world().await;

    let progress = settle(&fx, &task_scope()).await;

    assert_eq!(
        status_at(&fx, &task_scope()).await,
        AgentTaskStatus::Failed,
        "the pass ended the task"
    );
    let waiting = state_at(&fx, &scope(WAITING)).await;
    let waiting = waiting.task().expect("the dependent is created");
    assert_eq!(waiting.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        waiting.terminal_reason,
        Some(AgentTaskTerminalReason::DependencyNotSatisfied {
            dependency: task_scope().task().clone(),
            outcome: AgentTaskDependencyOutcome::Failed,
        })
    );
    // The ask to the run, and the dependent's outcome.
    assert_eq!(
        (progress.settled, progress.failed, progress.outstanding),
        (2, 0, 0)
    );
}

/// A late dependency on a cancelled task: the answer to its registration ends
/// the declaring task inside its pass's own drive.
#[tokio::test]
async fn the_pass_whose_own_drive_ends_a_task_tells_its_dependent() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    let (up, mid, down) = (scope("up"), scope("mid"), scope("down"));
    create(&fx, "up", &[]).await;
    fx.apply_task_command_at(&up, cancel("up"))
        .await
        .expect("the cancel applies");
    create(&fx, "mid", &[]).await;
    create(&fx, "down", &[&mid]).await;
    assert_eq!(status_at(&fx, &down).await, AgentTaskStatus::Blocked);

    fx.apply_task_command_at(
        &mid,
        AgentTaskEntityCommand::DeclareDependency {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Command,
                [TENANT, "mid", "late"],
            )
            .expect("the operation id derives"),
            declaration: Box::new(AgentTaskDependencyDeclaration::new(up.task().clone())),
        },
    )
    .await
    .expect("the declaration applies");

    assert_eq!(status_at(&fx, &mid).await, AgentTaskStatus::Cancelled);
    assert_eq!(owed_at(&fx, &mid).await, 0, "the pass left nothing owed");
    assert_eq!(status_at(&fx, &down).await, AgentTaskStatus::Cancelled);
}

// --- when the send does not get through ------------------------------------

/// A lost delivery does not fail the pass. The end is on record and
/// published, the report counts the failure, and the next pass delivers.
#[tokio::test]
async fn a_lost_send_of_the_end_stays_owed_for_the_next_pass() {
    for (fault, after_the_loss) in [
        (ExchangeFault::LoseEnvelope, AgentTaskStatus::Blocked),
        (ExchangeFault::LoseReply, AgentTaskStatus::Cancelled),
    ] {
        let fx = failed_run_world().await;
        // The pass's first drive goes to the run, so the first delivery to a
        // task is the dependent's outcome.
        fx.task_transport.inject(fault);

        let progress = settle(&fx, &task_scope()).await;

        assert_eq!(
            (progress.failed, progress.outstanding, progress.unsettleable),
            (1, 1, 0),
            "{fault:?}: the loss is reported"
        );
        assert_eq!(
            status_at(&fx, &task_scope()).await,
            AgentTaskStatus::Failed,
            "{fault:?}"
        );
        assert_eq!(unpublished(&stored_state(&fx).await), [], "{fault:?}");
        assert_eq!(
            ends_in_the_history_of(&fx, &task_scope()).await,
            1,
            "{fault:?}"
        );
        assert_eq!(
            status_at(&fx, &scope(WAITING)).await,
            after_the_loss,
            "{fault:?}"
        );

        let progress = settle(&fx, &task_scope()).await;
        assert_eq!(progress.outstanding, 0, "{fault:?}: the next pass sends it");
        assert_eq!(
            status_at(&fx, &scope(WAITING)).await,
            AgentTaskStatus::Cancelled,
            "{fault:?}"
        );
    }
}

/// A pass over a task that had already ended tries each owed exchange once.
/// One that fails is not tried again until the next pass.
#[tokio::test]
async fn an_exchange_the_pass_already_tried_is_not_sent_again() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    let up = scope("up");
    create(&fx, "up", &[]).await;
    create(&fx, WAITING, &[&up]).await;
    // The cancel's pass fails at its first publish, before its drive, so the
    // ended task still owes its dependent's outcome.
    let sink = FailingSink::over(&fx, 1);
    let failed = over(&fx, &up, &sink)
        .await
        .apply(cancel("up"), &fx.router, fx.now())
        .await
        .expect_err("the pass fails");
    assert_eq!(failed, FailingSink::error());
    assert_eq!(status_at(&fx, &up).await, AgentTaskStatus::Cancelled);
    assert_eq!(owed_at(&fx, &up).await, 1);

    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    let progress = settle(&fx, &up).await;

    assert_eq!(
        (progress.settled, progress.failed, progress.outstanding),
        (0, 1, 1)
    );
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::Blocked,
        "a second try in the same pass would have reached it"
    );
}

/// The route to the tasks, which answers for the tasks the fillers name.
struct AcceptsFillers {
    inner: Arc<dyn AgentExchangeTransport>,
}

impl AgentExchangeTransport for AcceptsFillers {
    fn deliver<'a>(
        &'a self,
        envelope: &'a AgentExchangeEnvelope,
    ) -> AgentExchangeDeliveryFuture<'a> {
        Box::pin(async move {
            if !envelope.operation_id().as_str().contains(FILLER) {
                return self.inner.deliver(envelope).await;
            }
            Ok(AgentExchangeReply::applied(
                envelope,
                AgentExchangeResult::accepted(AgentExchangePayload::empty(
                    AGENT_TASK_DECISION_PAYLOAD_TYPE,
                )),
                envelope.created_at(),
            ))
        })
    }
}

const FILLER: &str = "filler";

/// Leaves room for `free` more exchanges on the journal of `at`: every other
/// place holds an outcome owed to a task the registry does not name.
async fn fill_the_journal(fx: &Fixture, at: &AgentTaskScope, free: usize) {
    let id = at.persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the record loads")
        .expect("the record exists");
    let mut state = record.state.clone();
    let places = AGENT_EXCHANGE_PENDING_CAPACITY - state.exchange_journal().outstanding_count();
    for index in 0..places - free {
        let name = format!("{FILLER}-{index}");
        let operation_id = AgentOperationId::new(
            AgentOperationKind::Command,
            [TENANT, at.task().as_str(), &name],
        )
        .expect("the operation id derives");
        let envelope = AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::DependencyOutcome,
            AgentEntityAddress::Task(at.clone()),
            AgentEntityAddress::Task(scope(&name)),
            AgentExchangePayload::empty(AGENT_TASK_DECISION_PAYLOAD_TYPE),
            AgentCorrelationId::new(operation_id.as_str()),
            fx.now(),
        )
        .expect("the envelope is bounded");
        state
            .exchange_journal_mut()
            .initiate(envelope, fx.now())
            .expect("the journal has room");
    }
    fx.tasks
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the rewritten record persists");
}

/// A task that had already ended can come to owe more in its pass too. Its end
/// had room on its journal for one of its two dependents' outcomes. The next
/// pass's drive frees the room, and the same pass sends the other outcome.
#[tokio::test]
async fn a_pass_over_an_ended_task_sends_what_its_end_had_no_room_for() {
    let mut fx = Fixture::new(ScriptedDispatcher::new());
    let up = scope("up");
    create(&fx, "up", &[]).await;
    for dependent in ["first", "second"] {
        create(&fx, dependent, &[&up]).await;
    }
    fx.router = fx.router.clone().with_route(
        AgentEntityClass::Task,
        Arc::new(AcceptsFillers {
            inner: Arc::new(fx.task_transport.clone()),
        }),
    );
    fill_the_journal(&fx, &up, 1).await;
    // The cancel's pass fails at its first publish, before its drive.
    let sink = FailingSink::over(&fx, 1);
    over(&fx, &up, &sink)
        .await
        .apply(cancel("up"), &fx.router, fx.now())
        .await
        .expect_err("the pass fails");
    assert_eq!(status_at(&fx, &up).await, AgentTaskStatus::Cancelled);
    assert_eq!(
        owed_at(&fx, &up).await,
        AGENT_EXCHANGE_PENDING_CAPACITY,
        "the end filled the journal, with one outcome of its two"
    );

    let progress = settle(&fx, &up).await;

    assert_eq!(
        (progress.settled, progress.failed, progress.outstanding),
        (AGENT_EXCHANGE_PENDING_CAPACITY + 1, 0, 0)
    );
    for dependent in ["first", "second"] {
        assert_eq!(
            status_at(&fx, &scope(dependent)).await,
            AgentTaskStatus::Cancelled,
            "{dependent} heard the end in that pass"
        );
    }
}

/// Why the host rule asks for one settle after a command that ends a task:
/// the command's reply does not say that a send was lost.
#[tokio::test]
async fn a_command_that_ends_a_task_does_not_say_what_it_left_owed() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    let up = scope("up");
    create(&fx, "up", &[]).await;
    create(&fx, WAITING, &[&up]).await;

    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    let reply = fx
        .apply_task_command_at(&up, cancel("up"))
        .await
        .expect("the cancel is answered");

    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    assert_eq!(status_at(&fx, &up).await, AgentTaskStatus::Cancelled);
    assert_eq!(owed_at(&fx, &up).await, 1, "the lost outcome is still owed");
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::Blocked
    );

    let progress = settle(&fx, &up).await;
    assert_eq!((progress.settled, progress.outstanding), (1, 0));
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::Cancelled
    );
}

/// The code a receiver that cannot read an outcome refuses it with. No retry
/// settles it until that receiver changes.
const UNDECODABLE: &str = "dependency-outcome-undecodable";

/// The route to the tasks, whose receivers cannot read a dependency's outcome.
struct CannotReadOutcomes {
    inner: Arc<dyn AgentExchangeTransport>,
}

impl AgentExchangeTransport for CannotReadOutcomes {
    fn deliver<'a>(
        &'a self,
        envelope: &'a AgentExchangeEnvelope,
    ) -> AgentExchangeDeliveryFuture<'a> {
        Box::pin(async move {
            if envelope.kind() != AgentExchangeKind::DependencyOutcome {
                return self.inner.deliver(envelope).await;
            }
            Ok(AgentExchangeReply::applied(
                envelope,
                AgentExchangeResult::rejected(
                    UNDECODABLE,
                    "the payload does not decode",
                    AgentExchangePayload::empty(AGENT_TASK_DECISION_PAYLOAD_TYPE),
                ),
                envelope.created_at(),
            ))
        })
    }
}

/// An answer no retry can settle is counted apart from a lost delivery, so a
/// host can tell the two.
#[tokio::test]
async fn an_answer_no_retry_settles_is_reported_by_the_pass_that_ends_the_task() {
    let mut fx = failed_run_world().await;
    fx.router = fx.router.clone().with_route(
        AgentEntityClass::Task,
        Arc::new(CannotReadOutcomes {
            inner: Arc::new(fx.task_transport.clone()),
        }),
    );

    let progress = settle(&fx, &task_scope()).await;

    assert_eq!(status_at(&fx, &task_scope()).await, AgentTaskStatus::Failed);
    assert_eq!(
        (progress.failed, progress.unsettleable, progress.outstanding),
        (1, 1, 1)
    );
}

/// The end is published before it is sent. While the history sink is down the
/// pass fails with the sink's error, and nobody hears. The next pass does
/// both.
#[tokio::test]
async fn a_pass_that_cannot_publish_the_end_does_not_send_it() {
    let fx = failed_run_world().await;
    let sink = FailingSink::over(&fx, 1);

    let failed: AgentTaskError = over(&fx, &task_scope(), &sink)
        .await
        .settle_side_effects(&fx.router, fx.now())
        .await
        .expect_err("the pass fails");

    assert_eq!(failed, FailingSink::error());
    // The task ended on record, so the append that failed is the end's.
    assert_eq!(status_at(&fx, &task_scope()).await, AgentTaskStatus::Failed);
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::Blocked
    );
    assert_eq!(owed_at(&fx, &task_scope()).await, 1, "the outcome is owed");

    sink.restore();
    let progress = over(&fx, &task_scope(), &sink)
        .await
        .settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the next pass settles");
    assert_eq!(progress.outstanding, 0);
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::Cancelled
    );
    assert_eq!(ends_in_the_history_of(&fx, &task_scope()).await, 1);
}

/// A write is lost at every point of the pass, and one more pass finishes the
/// work, each end published once. The store is shared by every task, so some
/// of those writes are the dependent's own. Losing one is a failed delivery
/// to the pass, which then succeeds with the outcome still owed.
#[tokio::test]
async fn a_write_lost_in_the_pass_leaves_the_rest_to_the_next() {
    let fx = failed_run_world().await;
    fx.tasks.reset_writes();
    settle(&fx, &task_scope()).await;
    let writes = fx.tasks.writes();

    for nth in 1..=writes {
        for point in [CrashPoint::BeforeWrite, CrashPoint::AfterWrite] {
            let context = format!("{point:?} at write {nth} of {writes}");
            let fx = failed_run_world().await;
            fx.tasks.crash_at(nth, point);
            let _lost = fx.settle_task_at(&task_scope()).await;
            fx.tasks.assert_crash_fired(nth, point);
            fx.tasks.survive();

            let progress = settle(&fx, &task_scope()).await;

            assert_eq!(
                status_at(&fx, &task_scope()).await,
                AgentTaskStatus::Failed,
                "{context}"
            );
            assert_eq!(progress.outstanding, 0, "{context}");
            assert_eq!(
                status_at(&fx, &scope(WAITING)).await,
                AgentTaskStatus::Cancelled,
                "{context}"
            );
            settle(&fx, &scope(WAITING)).await;
            for ended in [task_scope(), scope(WAITING)] {
                assert_eq!(
                    ends_in_the_history_of(&fx, &ended).await,
                    1,
                    "{context}: {} ends once",
                    ended.task()
                );
            }
        }
    }
}

// --- what does not change --------------------------------------------------

/// The ordinary success: the run's accepted result completes the task inside
/// a delivery, which sends nothing. The host rule's one pass after it does.
#[tokio::test]
async fn a_task_a_delivery_completed_tells_its_dependent_on_the_next_pass() {
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(proposing_turn()));
    fx.instantiate_agent().await;
    fx.create_task().await;
    create(&fx, WAITING, &[&task_scope()]).await;
    for _round in 0..12 {
        settle_the_run(&fx, true).await;
        if status_at(&fx, &task_scope()).await.is_terminal() {
            break;
        }
        settle(&fx, &task_scope()).await;
        assert!(
            !status_at(&fx, &task_scope()).await.is_terminal(),
            "a delivery completes the task, not its own pass"
        );
    }
    assert_eq!(
        status_at(&fx, &task_scope()).await,
        AgentTaskStatus::Completed
    );
    assert_eq!(owed_at(&fx, &task_scope()).await, 1);
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::Blocked,
        "a delivery sends nothing"
    );

    let progress = settle(&fx, &task_scope()).await;

    assert_eq!(progress.outstanding, 0);
    assert_eq!(
        status_at(&fx, &scope(WAITING)).await,
        AgentTaskStatus::WaitingForInput,
        "the dependent is ready for its person"
    );
}

/// A pass that comes to owe nothing new sends and writes nothing, on the task
/// its last pass ended and on an open one.
#[tokio::test]
async fn a_quiet_pass_sends_and_writes_nothing() {
    let fx = failed_run_world().await;
    settle(&fx, &task_scope()).await;
    create(&fx, "open", &[]).await;

    for quiet in [task_scope(), scope("open")] {
        fx.tasks.reset_writes();
        let delivered = fx.task_transport.acceptances();
        let progress = settle(&fx, &quiet).await;
        assert_eq!(progress, AgentTaskProgress::default(), "{}", quiet.task());
        assert_eq!(fx.tasks.writes(), 0, "{}", quiet.task());
        assert_eq!(
            fx.task_transport.acceptances(),
            delivered,
            "{}",
            quiet.task()
        );
    }
}
