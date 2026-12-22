//! A retry settles what an ended task still owes (issue #277).
//!
//! A task's settle pass can end the task and then fail before it has
//! published its history or sent the exchanges it owes. The caller retries
//! under the same operation id, as the `Rejected` doc asks, and the retry
//! answers `Duplicate`. Nothing else reaches an ended task, so the retry runs
//! the settle pass before it answers, and so does a command the ended task
//! refuses. A pass that fails returns its error, so the caller's retry loop
//! keeps going until the work is done.

mod common;

use common::ended_run::{stored_state, task_history, unpublished};
use common::failing_history::FailingSink;
use common::{task_definition, task_scope, tenant, AgentStore, Fixture, TaskStore, TASK, TENANT};
use rakka_agent::testkit::{
    CrashPoint, DeterministicModelAdapter, ExchangeFault, ScriptedDispatcher,
};
use rakka_agent::{
    load_agent_task_state, AgentExchangeState, AgentOperationId, AgentOperationKind,
    AgentSchemaPolicy, AgentTaskContent, AgentTaskCreation, AgentTaskDependencyDeclaration,
    AgentTaskDependencyOutcome, AgentTaskEntityCommand, AgentTaskEntityReply, AgentTaskEntityStore,
    AgentTaskError, AgentTaskHistoryCursor, AgentTaskHistoryEntry, AgentTaskHistoryKind,
    AgentTaskHistorySequence, AgentTaskHistoryStore, AgentTaskId, AgentTaskOwnership,
    AgentTaskScope, AgentTaskState, AgentTaskStatus,
};
use serde_json::json;

const UPSTREAM: &str = "human-upstream";

fn upstream_scope() -> AgentTaskScope {
    AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(UPSTREAM).expect("the task id is valid"),
    )
    .expect("the scope is valid")
}

fn fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new(),
    ))
}

async fn state_at(fx: &Fixture, scope: &AgentTaskScope) -> AgentTaskState {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the task exists")
}

fn status_at(state: &AgentTaskState) -> AgentTaskStatus {
    state.task().expect("the task exists").status
}

/// A creation under the operation key `key`.
fn creation_under(
    task: &str,
    key: &str,
    human: bool,
    dependencies: Vec<AgentTaskDependencyDeclaration>,
) -> AgentTaskEntityCommand {
    let definition = if human {
        task_definition().with_ownership(AgentTaskOwnership::Human)
    } else {
        task_definition()
    };
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, task, key])
            .expect("the operation id derives"),
        creation: Box::new(AgentTaskCreation {
            definition,
            input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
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
        }),
    }
}

fn creation(
    task: &str,
    human: bool,
    dependencies: Vec<AgentTaskDependencyDeclaration>,
) -> AgentTaskEntityCommand {
    creation_under(task, "1", human, dependencies)
}

/// The dependent's creation: human-owned, with a default-policy edge to the
/// upstream.
fn dependent_creation() -> AgentTaskEntityCommand {
    creation(
        TASK,
        true,
        vec![AgentTaskDependencyDeclaration::new(
            upstream_scope().task().clone(),
        )],
    )
}

/// A cancel of `task` under the operation key `key`.
fn cancel_command(task: &str, key: &str) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Cancel {
        operation_id: AgentOperationId::new(AgentOperationKind::Cancellation, [TENANT, task, key])
            .expect("the operation id derives"),
        reason: "no longer needed".to_string(),
    }
}

/// Creates the upstream and cancels it, as a person would.
async fn cancelled_upstream(fx: &Fixture) {
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(&upstream_scope(), cancel_command(UPSTREAM, "operator"))
        .await
        .expect("the cancellation applies");
}

/// Creates the dependent. Over a cancelled upstream, the creation's settle
/// pass ends the dependent in its drive; its last two writes are the
/// settlement that ends it and the publish after the drive.
async fn create_the_dependent(fx: &Fixture) -> Result<(), String> {
    fx.apply_task_command_at(&task_scope(), dependent_creation())
        .await
        .map(|_| ())
        .map_err(|error| format!("{error:?}"))
}

/// How many writes the dependent's creation makes when nothing fails. The
/// store counts every task's writes, so crash points come from this count,
/// never from literals.
async fn writes_of_the_creation() -> usize {
    let fx = fixture();
    cancelled_upstream(&fx).await;
    fx.tasks.reset_writes();
    create_the_dependent(&fx)
        .await
        .expect("the dependent creates");
    fx.tasks.writes()
}

/// The world issue #277 measured: a dependent created on a cancelled upstream,
/// its owner lost at the `nth` write of the creation.
async fn lose_the_dependents_owner(nth: usize, point: CrashPoint) -> Fixture {
    let fx = fixture();
    cancelled_upstream(&fx).await;
    fx.tasks.crash_at(nth, point);
    create_the_dependent(&fx)
        .await
        .expect_err("the owner is lost");
    fx.tasks.assert_crash_fired(nth, point);
    fx.tasks.survive();
    fx
}

/// The crash points around the creation pass's last publish: after the
/// settlement that ended the dependent, after the rows reached the history but
/// before they were marked so, and after both.
async fn crash_points() -> [(usize, CrashPoint); 3] {
    let last = writes_of_the_creation().await;
    [
        (last - 1, CrashPoint::AfterWrite),
        (last, CrashPoint::BeforeWrite),
        (last, CrashPoint::AfterWrite),
    ]
}

/// A task entity at `scope` that publishes to `sink`.
fn task_over(
    fx: &Fixture,
    scope: &AgentTaskScope,
    sink: &FailingSink,
) -> AgentTaskEntityStore<TaskStore, AgentStore, FailingSink> {
    AgentTaskEntityStore::new(
        scope.clone(),
        fx.tasks.clone(),
        fx.agents.clone(),
        sink.clone(),
    )
}

/// Applies `command` to a freshly recovered entity at `scope` that publishes
/// to `sink`.
async fn apply_over(
    fx: &Fixture,
    scope: &AgentTaskScope,
    sink: &FailingSink,
    command: AgentTaskEntityCommand,
) -> Result<AgentTaskEntityReply, AgentTaskError> {
    let mut task = task_over(fx, scope, sink);
    task.recover(fx.now()).await.expect("the task recovers");
    task.apply(command, &fx.router, fx.now()).await
}

/// Every row the history holds for `scope`, in order.
async fn history_of(fx: &Fixture, scope: &AgentTaskScope) -> Vec<AgentTaskHistoryEntry> {
    let mut entries = Vec::new();
    let mut cursor = Some(AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = fx
            .history
            .read(scope, position)
            .await
            .expect("the history reads");
        entries.extend(page.entries);
        cursor = page.next;
    }
    entries
}

fn count(history: &[AgentTaskHistoryEntry], kind: AgentTaskHistoryKind) -> usize {
    history.iter().filter(|entry| entry.kind == kind).count()
}

fn is_duplicate(reply: &AgentTaskEntityReply) -> bool {
    matches!(reply, AgentTaskEntityReply::Duplicate { .. })
}

/// Asserts the dependent's end is published exactly once and nothing is owed.
async fn assert_end_published_once(fx: &Fixture, context: &str) {
    assert_eq!(
        unpublished(&stored_state(fx).await),
        [],
        "{context}: nothing is owed"
    );
    let history = task_history(fx).await;
    for kind in [
        AgentTaskHistoryKind::CancellationRequested,
        AgentTaskHistoryKind::Terminated,
    ] {
        assert_eq!(count(&history, kind), 1, "{context}: {kind:?} once");
    }
}

/// The measured sequence of issue #277: the creation's owner is lost around
/// its pass's last publish, and the creation's retry answers `Duplicate` and
/// publishes what the lost owner left owed.
#[tokio::test]
async fn a_retry_publishes_what_a_lost_owner_left_owed() {
    for (nth, point) in crash_points().await {
        let fx = lose_the_dependents_owner(nth, point).await;
        let context = format!("{point:?} at write {nth}");
        assert_eq!(
            status_at(&stored_state(&fx).await),
            AgentTaskStatus::Cancelled,
            "{context}: the end is on record"
        );

        let reply = fx
            .apply_task_command_at(&task_scope(), dependent_creation())
            .await
            .expect("the retry answers");
        assert!(is_duplicate(&reply), "{context}: {reply:?}");
        assert_end_published_once(&fx, &context).await;
    }
}

/// A command the ended task refuses publishes what the task owes, then
/// refuses.
#[tokio::test]
async fn a_refusal_by_an_ended_task_publishes_what_it_owes() {
    for (nth, point) in crash_points().await {
        let fx = lose_the_dependents_owner(nth, point).await;
        let context = format!("{point:?} at write {nth}");

        let refused = fx
            .apply_task_command_at(&task_scope(), cancel_command(TASK, "operator"))
            .await
            .expect_err("the ended task refuses");
        assert_eq!(refused.code(), "task-terminal", "{context}");
        assert_end_published_once(&fx, &context).await;
    }
}

/// An ended task's pass fails before its drive, with the history sink down.
/// While the sink stays down, a retry and a refusal answer the sink's error. A
/// lost delivery does not fail the pass, so a retry then answers `Duplicate`
/// with the dependent's outcome still owed, and the next retry delivers it.
/// Every row and the outcome arrive once.
#[tokio::test]
async fn a_retry_delivers_what_an_ended_task_still_owes() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    create_the_dependent(&fx)
        .await
        .expect("the dependent creates");
    assert_eq!(
        status_at(&state_at(&fx, &task_scope()).await),
        AgentTaskStatus::Blocked,
        "the dependent waits for its upstream"
    );

    let sink = FailingSink::over(&fx, 1);
    let cancel = || cancel_command(UPSTREAM, "operator");
    let another_cancel = || cancel_command(UPSTREAM, "operator-2");

    // The cancel ends the upstream, and its pass fails at its first publish,
    // before its drive.
    let failed = apply_over(&fx, &upstream_scope(), &sink, cancel())
        .await
        .expect_err("the pass fails");
    assert_eq!(failed, FailingSink::error());
    let upstream = state_at(&fx, &upstream_scope()).await;
    assert_eq!(status_at(&upstream), AgentTaskStatus::Cancelled);
    assert_eq!(
        upstream.exchange_journal().outstanding().len(),
        1,
        "the dependent's outcome is owed"
    );
    assert!(!upstream.pending_history().is_empty(), "the rows are owed");
    assert_eq!(
        status_at(&state_at(&fx, &task_scope()).await),
        AgentTaskStatus::Blocked
    );

    // While the sink is down, the retry answers the sink's error.
    let retried = apply_over(&fx, &upstream_scope(), &sink, cancel())
        .await
        .expect_err("the retry's pass fails");
    assert_eq!(retried, FailingSink::error());

    // So does a command the ended upstream refuses.
    let refused = apply_over(&fx, &upstream_scope(), &sink, another_cancel())
        .await
        .expect_err("the refusal's pass fails");
    assert_eq!(refused, FailingSink::error(), "not task-terminal");

    // The sink is back, and the delivery is lost: the retry answers
    // `Duplicate`, its rows are published, and the outcome is still owed.
    sink.restore();
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    let reply = apply_over(&fx, &upstream_scope(), &sink, cancel())
        .await
        .expect("the retry answers");
    assert!(is_duplicate(&reply), "{reply:?}");
    let upstream = state_at(&fx, &upstream_scope()).await;
    assert!(upstream.pending_history().is_empty());
    assert_eq!(
        upstream.exchange_journal().outstanding().len(),
        1,
        "a lost delivery stays owed"
    );
    assert_eq!(
        status_at(&state_at(&fx, &task_scope()).await),
        AgentTaskStatus::Blocked
    );

    // The next retry delivers it.
    let reply = apply_over(&fx, &upstream_scope(), &sink, cancel())
        .await
        .expect("the retry answers");
    assert!(is_duplicate(&reply), "{reply:?}");
    let upstream = state_at(&fx, &upstream_scope()).await;
    assert!(upstream.pending_history().is_empty());
    assert!(upstream.exchange_journal().outstanding().is_empty());
    let dependent = state_at(&fx, &task_scope()).await;
    let edge = dependent
        .task()
        .expect("the dependent exists")
        .dependencies
        .values()
        .next()
        .expect("the dependent has its edge")
        .clone();
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Cancelled));
    assert_eq!(status_at(&dependent), AgentTaskStatus::Cancelled);

    // Each row once, on both tasks.
    let upstream_history = history_of(&fx, &upstream_scope()).await;
    assert_eq!(
        count(&upstream_history, AgentTaskHistoryKind::Terminated),
        1
    );
    assert!(
        upstream_history
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence),
        "no row is published twice"
    );
    // A cancelling outcome requests the dependent's cancellation rather than
    // recording `DependencyResolved`, so its row counts the deliveries.
    let dependent_history = task_history(&fx).await;
    assert_eq!(
        count(
            &dependent_history,
            AgentTaskHistoryKind::CancellationRequested
        ),
        1,
        "the outcome was delivered once"
    );
    assert_eq!(
        count(&dependent_history, AgentTaskHistoryKind::Terminated),
        1
    );

    // With nothing owed, the refusal answers for itself.
    let refused = fx
        .apply_task_command_at(&upstream_scope(), another_cancel())
        .await
        .expect_err("the ended upstream refuses");
    assert_eq!(refused.code(), "task-terminal");
}

/// A settled task writes nothing when a command is retried, or when an ended
/// one refuses a command.
#[tokio::test]
async fn a_settled_task_writes_nothing_on_a_retry_or_a_refusal() {
    let fx = fixture();
    cancelled_upstream(&fx).await;
    create_the_dependent(&fx)
        .await
        .expect("the dependent creates");
    fx.tasks.reset_writes();

    let reply = fx
        .apply_task_command_at(&task_scope(), dependent_creation())
        .await
        .expect("the retry answers");
    assert!(is_duplicate(&reply), "{reply:?}");
    assert_eq!(fx.tasks.writes(), 0, "the retry wrote nothing");

    let refused = fx
        .apply_task_command_at(&task_scope(), cancel_command(TASK, "operator"))
        .await
        .expect_err("the ended task refuses");
    assert_eq!(refused.code(), "task-terminal");
    assert_eq!(fx.tasks.writes(), 0, "the refusal wrote nothing");
}

/// An open task's refusal runs no pass, and neither does a `Describe`: the
/// rows a lost owner left stay owed. The retry of the task's own command
/// runs the pass and publishes them.
#[tokio::test]
async fn an_open_tasks_refusal_leaves_its_owed_work_and_its_retry_settles_it() {
    let fx = fixture();
    fx.tasks.crash_at(1, CrashPoint::AfterWrite);
    fx.apply_task_command_at(&task_scope(), creation(TASK, true, Vec::new()))
        .await
        .expect_err("the owner is lost");
    fx.tasks.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.tasks.survive();
    let owed = unpublished(&stored_state(&fx).await);
    assert!(!owed.is_empty(), "the creation's rows are owed");
    assert!(!status_at(&stored_state(&fx).await).is_terminal());

    let refused = fx
        .apply_task_command_at(&task_scope(), creation_under(TASK, "2", true, Vec::new()))
        .await
        .expect_err("the task exists");
    assert_eq!(refused.code(), "task-already-created");
    assert_eq!(
        unpublished(&stored_state(&fx).await),
        owed,
        "the refusal ran no pass"
    );

    let described = fx
        .apply_task_command_at(&task_scope(), AgentTaskEntityCommand::Describe)
        .await
        .expect("the task describes itself");
    assert!(
        matches!(described, AgentTaskEntityReply::Snapshot(Some(_))),
        "{described:?}"
    );
    assert_eq!(
        unpublished(&stored_state(&fx).await),
        owed,
        "a Describe runs no pass"
    );

    let reply = fx
        .apply_task_command_at(&task_scope(), creation(TASK, true, Vec::new()))
        .await
        .expect("the retry answers");
    assert!(is_duplicate(&reply), "{reply:?}");
    assert_eq!(
        unpublished(&stored_state(&fx).await),
        [],
        "the retry ran the pass"
    );
}

/// A committed command whose pass fails with an error outside the
/// infrastructure kinds is re-applied by the stale-refusal re-check. That
/// re-application used to answer `Duplicate` and swallow the fault on the
/// command's first send; it now runs the pass again and returns its error.
#[tokio::test]
async fn an_applied_command_whose_pass_meets_a_history_conflict_returns_the_error() {
    let fx = fixture();
    let conflict = AgentTaskError::HistoryConflict {
        sequence: AgentTaskHistorySequence::FIRST,
    };
    let sink = FailingSink::over(&fx, 1).refusing_with(conflict.clone());

    let failed = apply_over(&fx, &task_scope(), &sink, creation(TASK, true, Vec::new()))
        .await
        .expect_err("the pass meets the conflict");
    assert_eq!(failed, conflict);
    assert!(
        stored_state(&fx).await.task().is_some(),
        "the creation committed"
    );

    sink.restore();
    let reply = apply_over(&fx, &task_scope(), &sink, creation(TASK, true, Vec::new()))
        .await
        .expect("the retry answers");
    assert!(is_duplicate(&reply), "{reply:?}");
    assert_eq!(unpublished(&stored_state(&fx).await), []);
}
