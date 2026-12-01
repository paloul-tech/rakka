//! Durable workflow inbox integration tests.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use rakka_persistence::{DurableStateStore, InMemoryDurableStateStore, Revision};
use rakka_workflow::{
    DurableInbox, InboxAcceptance, InboxCommand, InboxStatus, ManualWorkflowClock,
    OutboxAcceptance, OutboxCommand, OutboxDispatchFuture, OutboxDispatchResult, OutboxDispatcher,
    OutboxEntry, OutboxMessageId, OutboxStatus, OutboxTarget, RetryJitter, RetryPolicy,
    WorkflowError, WorkflowId, WorkflowMessageId, WorkflowState, WorkflowStateCompactionPolicy,
    WorkflowTelemetryEvent, WorkflowTimestamp,
};

#[derive(Debug, Default)]
struct RecordingDispatcher {
    results: VecDeque<OutboxDispatchResult>,
    dispatched: Vec<OutboxMessageId>,
}

impl RecordingDispatcher {
    fn with_results(results: impl IntoIterator<Item = OutboxDispatchResult>) -> Self {
        Self {
            results: VecDeque::from_iter(results),
            dispatched: Vec::new(),
        }
    }

    fn dispatched(&self) -> &[OutboxMessageId] {
        &self.dispatched
    }
}

impl OutboxDispatcher for RecordingDispatcher {
    fn dispatch<'a>(&'a mut self, entry: &'a OutboxEntry) -> OutboxDispatchFuture<'a> {
        self.dispatched.push(entry.message_id().clone());
        let result = self
            .results
            .pop_front()
            .unwrap_or(OutboxDispatchResult::Success);
        Box::pin(async move { result })
    }
}

#[tokio::test]
async fn durable_inbox_accepts_command_and_recovers_after_restart() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let workflow_id = WorkflowId::new("workflow-a");
    let mut inbox = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());

    let recovered = inbox.recover().await.expect("workflow should recover");
    assert!(recovered.inbox().is_empty());
    assert_eq!(inbox.revision().unwrap(), Revision::INITIAL);

    let accepted = inbox
        .accept(
            InboxCommand::new("message-1", "rakka.test.Command", b"payload".to_vec())
                .deduplication_key("dedup-1"),
        )
        .await
        .expect("command should be accepted");

    assert!(accepted.is_accepted());
    assert_eq!(accepted.revision(), Revision::new(1));
    assert_eq!(
        accepted.entry().accepted_at(),
        WorkflowTimestamp::from_millis(100)
    );

    let mut restarted = DurableInbox::with_clock(workflow_id, store, clock);
    let recovered = restarted
        .recover()
        .await
        .expect("workflow should recover accepted inbox entry");
    let entry = recovered
        .inbox_entry(&WorkflowMessageId::new("message-1"))
        .expect("accepted entry should be durable");
    assert_eq!(entry.payload(), b"payload");
    assert_eq!(entry.status(), InboxStatus::Pending);
}

#[tokio::test]
async fn duplicate_deduplication_key_does_not_create_duplicate_inbox_work() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(200));
    let workflow_id = WorkflowId::new("workflow-dedup");
    let mut inbox = DurableInbox::with_clock(workflow_id, store, clock);
    inbox.recover().await.unwrap();

    let first = inbox
        .accept(
            InboxCommand::new("message-1", "Command", b"first".to_vec())
                .deduplication_key("same-key"),
        )
        .await
        .expect("first command should be accepted");
    let duplicate = inbox
        .accept(
            InboxCommand::new("message-2", "Command", b"second".to_vec())
                .deduplication_key("same-key"),
        )
        .await
        .expect("duplicate should be detected");

    assert!(matches!(first, InboxAcceptance::Accepted { .. }));
    assert!(matches!(duplicate, InboxAcceptance::Duplicate { .. }));
    assert_eq!(
        duplicate.entry().message_id(),
        &WorkflowMessageId::new("message-1")
    );
    assert_eq!(duplicate.revision(), Revision::new(1));
    assert_eq!(inbox.state().unwrap().inbox().len(), 1);
}

#[tokio::test]
async fn inbox_status_transition_is_persisted_before_next_command() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(300));
    let workflow_id = WorkflowId::new("workflow-transition");
    let mut inbox = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    inbox.recover().await.unwrap();

    inbox
        .accept(InboxCommand::new("message-1", "Command", b"first".to_vec()))
        .await
        .unwrap();
    clock.advance_millis(10);
    let transitioned = inbox
        .transition_inbox(
            &WorkflowMessageId::new("message-1"),
            InboxStatus::Processing,
        )
        .await
        .expect("transition should persist");

    assert_eq!(transitioned.status(), InboxStatus::Processing);
    assert_eq!(inbox.revision().unwrap(), Revision::new(2));
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .expect("workflow state should be persisted");
    assert_eq!(persisted.revision, Revision::new(2));
    assert_eq!(
        persisted
            .state
            .inbox_entry(&WorkflowMessageId::new("message-1"))
            .unwrap()
            .status(),
        InboxStatus::Processing
    );

    inbox
        .accept(InboxCommand::new(
            "message-2",
            "Command",
            b"second".to_vec(),
        ))
        .await
        .unwrap();
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .expect("workflow state should remain persisted");
    assert_eq!(persisted.revision, Revision::new(3));
    assert_eq!(
        persisted
            .state
            .inbox_entry(&WorkflowMessageId::new("message-1"))
            .unwrap()
            .status(),
        InboxStatus::Processing
    );
    assert_eq!(
        persisted
            .state
            .inbox_entry(&WorkflowMessageId::new("message-2"))
            .unwrap()
            .status(),
        InboxStatus::Pending
    );
}

#[tokio::test]
async fn revision_conflict_surfaces_as_workflow_failure() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(400));
    let workflow_id = WorkflowId::new("workflow-conflict");
    let mut first = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    let mut stale = DurableInbox::with_clock(workflow_id.clone(), store, clock);
    first.recover().await.unwrap();
    stale.recover().await.unwrap();

    first
        .accept(InboxCommand::new("message-1", "Command", b"first".to_vec()))
        .await
        .expect("first writer should persist");
    let error = stale
        .accept(InboxCommand::new(
            "message-2",
            "Command",
            b"second".to_vec(),
        ))
        .await
        .expect_err("stale writer should hit revision conflict");

    assert!(matches!(
        error,
        WorkflowError::RevisionConflict {
            workflow_id: id,
            expected,
            actual,
        } if id == workflow_id && expected == Revision::INITIAL && actual == Revision::new(1)
    ));
}

#[tokio::test]
async fn revision_conflict_marks_inbox_stale_until_recover() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(400));
    let workflow_id = WorkflowId::new("workflow-stale");
    let mut first = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    let mut stale = DurableInbox::with_clock(workflow_id.clone(), store, clock);
    first.recover().await.unwrap();
    stale.recover().await.unwrap();
    assert!(!stale.is_stale());

    first
        .accept(InboxCommand::new("message-1", "Command", b"first".to_vec()))
        .await
        .expect("first writer should persist");
    let error = stale
        .accept(InboxCommand::new(
            "message-2",
            "Command",
            b"second".to_vec(),
        ))
        .await
        .expect_err("stale writer should hit revision conflict");
    assert!(matches!(error, WorkflowError::RevisionConflict { .. }));
    assert!(stale.is_stale());
    assert!(!first.is_stale());

    stale.recover().await.unwrap();
    assert!(!stale.is_stale());
    let accepted = stale
        .accept(InboxCommand::new(
            "message-2",
            "Command",
            b"second".to_vec(),
        ))
        .await
        .expect("recovered writer should persist");
    assert!(matches!(
        accepted,
        InboxAcceptance::Accepted { revision, .. } if revision == Revision::new(2)
    ));
}

/// `outbox_entries` lists every entry in message-id order, finished or not,
/// which is what a caller needs to find every entry of a workflow it may
/// still cancel (issue #228).
#[tokio::test]
async fn outbox_entries_lists_every_entry_in_message_id_order() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(500));
    let mut workflow =
        DurableInbox::with_clock(WorkflowId::new("workflow-outbox-entries"), store, clock);
    workflow.recover().await.unwrap();
    for message_id in ["m-b", "m-a"] {
        workflow
            .schedule_outbox(OutboxCommand::new(
                message_id,
                OutboxTarget::application("email"),
                "rakka.test.SendEmail",
                b"send".to_vec(),
            ))
            .await
            .expect("outbox command should be scheduled");
    }
    let finished = OutboxMessageId::new("m-a");
    workflow
        .mark_outbox_dispatching(&finished)
        .await
        .expect("the attempt starts");
    workflow
        .record_outbox_success(&finished)
        .await
        .expect("the attempt succeeds");

    let listed: Vec<(OutboxMessageId, OutboxStatus)> = workflow
        .state()
        .expect("the workflow is recovered")
        .outbox_entries()
        .map(|entry| (entry.message_id().clone(), entry.status()))
        .collect();

    assert_eq!(
        listed,
        vec![
            (OutboxMessageId::new("m-a"), OutboxStatus::Dispatched),
            (OutboxMessageId::new("m-b"), OutboxStatus::Pending),
        ]
    );
}

#[tokio::test]
async fn durable_outbox_recovers_due_entry_and_dispatches_success() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(500));
    let workflow_id = WorkflowId::new("workflow-outbox-success");
    let mut workflow = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    workflow.recover().await.unwrap();

    let scheduled = workflow
        .schedule_outbox(OutboxCommand::new(
            "out-1",
            OutboxTarget::application("email"),
            "rakka.test.SendEmail",
            b"send".to_vec(),
        ))
        .await
        .expect("outbox command should be scheduled");

    assert!(scheduled.is_scheduled());
    assert_eq!(scheduled.entry().status(), OutboxStatus::Pending);

    let mut restarted = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock);
    restarted
        .recover()
        .await
        .expect("workflow should recover pending outbox");
    let due = restarted.due_outbox().unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].target(), &OutboxTarget::application("email"));

    let mut dispatcher = RecordingDispatcher::with_results([OutboxDispatchResult::Success]);
    let events = restarted
        .dispatch_due_outbox(&mut dispatcher)
        .await
        .expect("due outbox should dispatch");

    assert_eq!(dispatcher.dispatched(), &[OutboxMessageId::new("out-1")]);
    assert_eq!(
        events,
        vec![WorkflowTelemetryEvent::OutboxDispatchSucceeded {
            message_id: OutboxMessageId::new("out-1"),
            at: WorkflowTimestamp::from_millis(500),
        }]
    );
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .expect("workflow state should be persisted");
    let entry = persisted
        .state
        .outbox_entry(&OutboxMessageId::new("out-1"))
        .unwrap();
    assert_eq!(entry.status(), OutboxStatus::Dispatched);
    assert!(restarted.due_outbox().unwrap().is_empty());
}

#[tokio::test]
async fn outbox_command_scheduled_at_controls_due_discovery() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(500));
    let workflow_id = WorkflowId::new("workflow-outbox-scheduled-at");
    let mut workflow = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    workflow.recover().await.unwrap();

    let scheduled = workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-scheduled-at",
                OutboxTarget::application("email"),
                "rakka.test.SendEmail",
                b"send".to_vec(),
            )
            .scheduled_at(WorkflowTimestamp::from_millis(750)),
        )
        .await
        .expect("future outbox command should be scheduled");

    assert!(scheduled.is_scheduled());
    assert_eq!(
        scheduled.entry().scheduled_at(),
        WorkflowTimestamp::from_millis(750)
    );
    assert!(workflow.due_outbox().unwrap().is_empty());

    let mut restarted = DurableInbox::with_clock(workflow_id, store, clock.clone());
    restarted
        .recover()
        .await
        .expect("workflow should recover future outbox");
    assert!(restarted.due_outbox().unwrap().is_empty());

    clock.set(WorkflowTimestamp::from_millis(750));
    let due = restarted.due_outbox().unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(
        due[0].message_id(),
        &OutboxMessageId::new("out-scheduled-at")
    );
}

#[tokio::test]
async fn outbox_failure_schedules_retry_and_respects_due_time() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(600));
    let workflow_id = WorkflowId::new("workflow-outbox-retry");
    let retry_policy = RetryPolicy::new(3, 100, 1_000)
        .multiplier(2)
        .jitter(RetryJitter::FixedMillis(5));
    let mut workflow = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    workflow.recover().await.unwrap();
    workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-retry",
                OutboxTarget::entity("Counter", "one"),
                "Increment",
                b"1".to_vec(),
            )
            .retry_policy(retry_policy),
        )
        .await
        .unwrap();

    let mut dispatcher =
        RecordingDispatcher::with_results([OutboxDispatchResult::failure("first failure")]);
    let events = workflow.dispatch_due_outbox(&mut dispatcher).await.unwrap();

    assert_eq!(
        events,
        vec![WorkflowTelemetryEvent::OutboxDispatchRetried {
            message_id: OutboxMessageId::new("out-retry"),
            attempt: 1,
            next_retry_at: WorkflowTimestamp::from_millis(705),
            message: "first failure".to_string(),
        }]
    );
    assert!(workflow.due_outbox().unwrap().is_empty());
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .unwrap();
    let entry = persisted
        .state
        .outbox_entry(&OutboxMessageId::new("out-retry"))
        .unwrap();
    assert_eq!(entry.status(), OutboxStatus::Failed);
    assert_eq!(entry.attempts().attempts(), 1);
    assert_eq!(
        entry.attempts().next_retry_at(),
        Some(WorkflowTimestamp::from_millis(705))
    );
    assert_eq!(entry.attempts().last_error(), Some("first failure"));

    clock.advance_millis(105);
    let due = workflow.due_outbox().unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].message_id(), &OutboxMessageId::new("out-retry"));

    let mut dispatcher = RecordingDispatcher::with_results([OutboxDispatchResult::Success]);
    let events = workflow.dispatch_due_outbox(&mut dispatcher).await.unwrap();
    assert_eq!(
        events,
        vec![WorkflowTelemetryEvent::OutboxDispatchSucceeded {
            message_id: OutboxMessageId::new("out-retry"),
            at: WorkflowTimestamp::from_millis(705),
        }]
    );
}

#[tokio::test]
async fn outbox_timeout_emits_retry_telemetry() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(700));
    let workflow_id = WorkflowId::new("workflow-outbox-timeout");
    let mut workflow = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock);
    workflow.recover().await.unwrap();
    workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-timeout",
                OutboxTarget::actor("/system/worker"),
                "Work",
                b"payload".to_vec(),
            )
            .retry_policy(RetryPolicy::new(2, 50, 500)),
        )
        .await
        .unwrap();

    let mut dispatcher =
        RecordingDispatcher::with_results([OutboxDispatchResult::timeout("dispatch timeout")]);
    let events = workflow.dispatch_due_outbox(&mut dispatcher).await.unwrap();

    assert_eq!(
        events,
        vec![WorkflowTelemetryEvent::OutboxDispatchTimedOut {
            message_id: OutboxMessageId::new("out-timeout"),
            attempt: 1,
            next_retry_at: Some(WorkflowTimestamp::from_millis(750)),
            message: "dispatch timeout".to_string(),
        }]
    );
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        persisted
            .state
            .outbox_entry(&OutboxMessageId::new("out-timeout"))
            .unwrap()
            .status(),
        OutboxStatus::Failed
    );
}

#[tokio::test]
async fn exhausted_retry_becomes_observable_durable_state() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(800));
    let workflow_id = WorkflowId::new("workflow-outbox-exhausted");
    let mut workflow = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    workflow.recover().await.unwrap();
    workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-exhausted",
                OutboxTarget::application("payments"),
                "Charge",
                b"payload".to_vec(),
            )
            .retry_policy(RetryPolicy::new(1, 10, 10)),
        )
        .await
        .unwrap();

    let mut dispatcher =
        RecordingDispatcher::with_results([OutboxDispatchResult::failure("card declined")]);
    let events = workflow.dispatch_due_outbox(&mut dispatcher).await.unwrap();

    assert_eq!(
        events,
        vec![WorkflowTelemetryEvent::OutboxDispatchExhausted {
            message_id: OutboxMessageId::new("out-exhausted"),
            attempts: 1,
            message: "card declined".to_string(),
        }]
    );
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .expect("workflow state should be persisted");
    let entry = persisted
        .state
        .outbox_entry(&OutboxMessageId::new("out-exhausted"))
        .unwrap();
    assert_eq!(entry.status(), OutboxStatus::Exhausted);
    assert_eq!(entry.attempts().attempts(), 1);
    assert_eq!(entry.attempts().max_attempts_value(), Some(1));
    assert_eq!(entry.attempts().next_retry_at(), None);
    assert_eq!(entry.attempts().last_error(), Some("card declined"));

    clock.advance_millis(1_000);
    assert!(workflow.due_outbox().unwrap().is_empty());
}

#[tokio::test]
async fn duplicate_outbound_deduplication_key_does_not_create_duplicate_work() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let workflow_id = WorkflowId::new("workflow-outbox-dedup");
    let mut workflow = DurableInbox::with_clock(workflow_id, store, clock);
    workflow.recover().await.unwrap();

    let first = workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-original",
                OutboxTarget::application("audit"),
                "Audit",
                b"first".to_vec(),
            )
            .deduplication_key("effect-key"),
        )
        .await
        .unwrap();
    let duplicate = workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-duplicate",
                OutboxTarget::application("audit"),
                "Audit",
                b"second".to_vec(),
            )
            .deduplication_key("effect-key"),
        )
        .await
        .unwrap();

    assert!(matches!(first, OutboxAcceptance::Scheduled { .. }));
    assert!(matches!(duplicate, OutboxAcceptance::Duplicate { .. }));
    assert_eq!(
        duplicate.entry().message_id(),
        &OutboxMessageId::new("out-original")
    );
    assert_eq!(duplicate.revision(), Revision::new(1));
    assert_eq!(workflow.state().unwrap().outbox().len(), 1);
}

#[tokio::test]
async fn workflow_state_compaction_preserves_deduplication_until_window_expires() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(1_000));
    let workflow_id = WorkflowId::new("workflow-compact-dedup");
    let mut workflow = DurableInbox::with_clock(workflow_id, store, clock.clone());
    workflow.recover().await.unwrap();

    workflow
        .accept(
            InboxCommand::new("message-dedup", "Command", b"payload".to_vec())
                .deduplication_key("command-key"),
        )
        .await
        .unwrap();
    workflow
        .transition_inbox(
            &WorkflowMessageId::new("message-dedup"),
            InboxStatus::Completed,
        )
        .await
        .unwrap();
    workflow
        .schedule_outbox(
            OutboxCommand::new(
                "outbox-dedup",
                OutboxTarget::application("audit"),
                "Audit",
                b"payload".to_vec(),
            )
            .deduplication_key("outbox-key"),
        )
        .await
        .unwrap();
    workflow
        .dispatch_due_outbox(&mut RecordingDispatcher::with_results([
            OutboxDispatchResult::Success,
        ]))
        .await
        .unwrap();

    let policy = WorkflowStateCompactionPolicy::new()
        .completed_inbox_entry_retention_ms(100)
        .completed_outbox_entry_retention_ms(100)
        .deduplication_key_retention_ms(10_000);
    let mut state = workflow.state().unwrap().clone();
    let report = state.compact(policy, WorkflowTimestamp::from_millis(1_500));

    assert!(report.is_empty());
    assert!(state
        .inbox_entry_by_deduplication_key(&rakka_workflow::DeduplicationKey::new("command-key"))
        .is_some());
    assert!(state
        .outbox_entry_by_deduplication_key(&rakka_workflow::DeduplicationKey::new("outbox-key"))
        .is_some());

    let report = state.compact(policy, WorkflowTimestamp::from_millis(12_000));

    assert_eq!(report.removed_inbox_entries(), 1);
    assert_eq!(report.removed_inbox_deduplication_keys(), 1);
    assert_eq!(report.removed_outbox_entries(), 1);
    assert_eq!(report.removed_outbox_deduplication_keys(), 1);
    assert!(state.inbox().is_empty());
    assert!(state.outbox().is_empty());
}

#[tokio::test]
async fn workflow_state_compaction_preserves_retryable_and_in_flight_work() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(2_000));
    let workflow_id = WorkflowId::new("workflow-compact-active");
    let mut workflow = DurableInbox::with_clock(workflow_id, store, clock);
    workflow.recover().await.unwrap();

    workflow
        .accept(InboxCommand::new(
            "message-processing",
            "Command",
            b"payload".to_vec(),
        ))
        .await
        .unwrap();
    workflow
        .transition_inbox(
            &WorkflowMessageId::new("message-processing"),
            InboxStatus::Processing,
        )
        .await
        .unwrap();
    workflow
        .schedule_outbox(
            OutboxCommand::new(
                "outbox-retry",
                OutboxTarget::application("payments"),
                "Charge",
                b"payload".to_vec(),
            )
            .retry_policy(RetryPolicy::new(3, 100, 1_000)),
        )
        .await
        .unwrap();
    workflow
        .dispatch_due_outbox(&mut RecordingDispatcher::with_results([
            OutboxDispatchResult::failure("temporary"),
        ]))
        .await
        .unwrap();

    let mut state = workflow.state().unwrap().clone();
    let report = state.compact(
        WorkflowStateCompactionPolicy::new()
            .completed_inbox_entry_retention_ms(0)
            .completed_outbox_entry_retention_ms(0)
            .deduplication_key_retention_ms(0),
        WorkflowTimestamp::from_millis(10_000),
    );

    assert!(report.is_empty());
    assert_eq!(state.inbox().len(), 1);
    assert_eq!(
        state
            .inbox_entry(&WorkflowMessageId::new("message-processing"))
            .unwrap()
            .status(),
        InboxStatus::Processing,
    );
    assert_eq!(state.outbox().len(), 1);
    assert_eq!(
        state
            .outbox_entry(&OutboxMessageId::new("outbox-retry"))
            .unwrap()
            .status(),
        OutboxStatus::Failed,
    );
}

struct InspectingDispatcher {
    store: InMemoryDurableStateStore<WorkflowState>,
    workflow_id: WorkflowId,
    observed_status: Arc<Mutex<Option<OutboxStatus>>>,
}

impl OutboxDispatcher for InspectingDispatcher {
    fn dispatch<'a>(&'a mut self, entry: &'a OutboxEntry) -> OutboxDispatchFuture<'a> {
        let store = self.store.clone();
        let persistence_id = self.workflow_id.persistence_id();
        let message_id = entry.message_id().clone();
        let observed_status = self.observed_status.clone();
        Box::pin(async move {
            let persisted = store
                .load(&persistence_id)
                .await
                .unwrap()
                .expect("workflow state should be persisted before dispatch");
            let status = persisted
                .state
                .outbox_entry(&message_id)
                .expect("dispatching outbox entry should be persisted")
                .status();
            *observed_status.lock().unwrap() = Some(status);
            OutboxDispatchResult::Success
        })
    }
}

#[tokio::test]
async fn outbox_dispatching_status_is_persisted_before_external_effect() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(1_000));
    let workflow_id = WorkflowId::new("workflow-outbox-ordering");
    let observed_status = Arc::new(Mutex::new(None));
    let mut workflow = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock);
    workflow.recover().await.unwrap();
    workflow
        .schedule_outbox(OutboxCommand::new(
            "out-ordering",
            OutboxTarget::application("side-effect"),
            "Effect",
            b"payload".to_vec(),
        ))
        .await
        .unwrap();

    let mut dispatcher = InspectingDispatcher {
        store: store.clone(),
        workflow_id: workflow_id.clone(),
        observed_status: observed_status.clone(),
    };
    workflow.dispatch_due_outbox(&mut dispatcher).await.unwrap();

    assert_eq!(
        *observed_status.lock().unwrap(),
        Some(OutboxStatus::Dispatching)
    );
    workflow
        .accept(InboxCommand::new(
            "message-after-effect",
            "Next",
            b"next".to_vec(),
        ))
        .await
        .expect("next command should be accepted after outbox persistence");
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        persisted
            .state
            .outbox_entry(&OutboxMessageId::new("out-ordering"))
            .unwrap()
            .status(),
        OutboxStatus::Dispatched
    );
    assert_eq!(
        persisted
            .state
            .inbox_entry(&WorkflowMessageId::new("message-after-effect"))
            .unwrap()
            .status(),
        InboxStatus::Pending
    );
}

#[tokio::test]
async fn a_definitive_failure_exhausts_an_entry_with_budget_left() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let workflow_id = WorkflowId::new("workflow-outbox-definitive");
    let mut workflow = DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
    workflow.recover().await.unwrap();
    workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-definitive",
                OutboxTarget::application("payments"),
                "Charge",
                b"payload".to_vec(),
            )
            .retry_policy(RetryPolicy::new(3, 10, 10)),
        )
        .await
        .unwrap();

    let event = workflow
        .record_outbox_exhausted(&OutboxMessageId::new("out-definitive"), "egress denied")
        .await
        .expect("the definitive failure is recorded");

    assert_eq!(
        event,
        WorkflowTelemetryEvent::OutboxDispatchExhausted {
            message_id: OutboxMessageId::new("out-definitive"),
            attempts: 1,
            message: "egress denied".to_string(),
        }
    );
    let persisted = store
        .load(&workflow_id.persistence_id())
        .await
        .unwrap()
        .expect("workflow state should be persisted");
    let entry = persisted
        .state
        .outbox_entry(&OutboxMessageId::new("out-definitive"))
        .unwrap();
    assert_eq!(entry.status(), OutboxStatus::Exhausted);
    assert_eq!(entry.attempts().attempts(), 1);
    assert_eq!(
        entry.attempts().max_attempts_value(),
        Some(3),
        "two attempts of budget were left, and spent"
    );
    assert_eq!(entry.attempts().next_retry_at(), None);
    assert_eq!(entry.attempts().last_error(), Some("egress denied"));
    clock.advance_millis(1_000);
    assert!(
        workflow.due_outbox().unwrap().is_empty(),
        "an exhausted entry is never due again"
    );
}

#[tokio::test]
async fn a_definitive_failure_for_an_unknown_message_is_refused() {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let mut workflow =
        DurableInbox::with_clock(WorkflowId::new("workflow-outbox-missing"), store, clock);
    workflow.recover().await.unwrap();

    let error = workflow
        .record_outbox_exhausted(&OutboxMessageId::new("missing"), "egress denied")
        .await
        .expect_err("no such entry");

    assert!(
        matches!(error, WorkflowError::OutboxEntryNotFound { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_definitive_failure_exhausts_a_dispatching_or_dispatched_entry() {
    // A dispatcher that learns only after a call began (`Dispatching`) or
    // after it recorded the call sent (`Dispatched`) that the outcome is
    // unknown records the entry exhausted before it reports the doubt, and a
    // host relies on both prior statuses being admitted. Pinned so that a
    // later status guard on this mutator keeps admitting them.
    for (label, record_sent_first) in [("dispatching", false), ("dispatched", true)] {
        let store = InMemoryDurableStateStore::<WorkflowState>::new();
        let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
        let workflow_id = WorkflowId::new(format!("workflow-outbox-definitive-{label}"));
        let mut workflow =
            DurableInbox::with_clock(workflow_id.clone(), store.clone(), clock.clone());
        workflow.recover().await.unwrap();
        let message_id = OutboxMessageId::new("out-definitive");
        workflow
            .schedule_outbox(
                OutboxCommand::new(
                    "out-definitive",
                    OutboxTarget::application("payments"),
                    "Charge",
                    b"payload".to_vec(),
                )
                .retry_policy(RetryPolicy::new(3, 10, 10)),
            )
            .await
            .unwrap();
        workflow.mark_outbox_dispatching(&message_id).await.unwrap();
        if record_sent_first {
            workflow.record_outbox_success(&message_id).await.unwrap();
        }
        let prior = store
            .load(&workflow_id.persistence_id())
            .await
            .unwrap()
            .expect("workflow state should be persisted")
            .state
            .outbox_entry(&message_id)
            .unwrap()
            .status();
        assert_eq!(
            prior,
            if record_sent_first {
                OutboxStatus::Dispatched
            } else {
                OutboxStatus::Dispatching
            },
            "{label}: the prior status the test means to exhaust over"
        );

        let event = workflow
            .record_outbox_exhausted(&message_id, "outcome unknown")
            .await
            .unwrap_or_else(|error| panic!("{label}: the definitive failure is recorded: {error}"));

        assert!(
            matches!(
                event,
                WorkflowTelemetryEvent::OutboxDispatchExhausted { ref message, .. }
                    if message == "outcome unknown"
            ),
            "{label}: {event:?}"
        );
        let persisted = store
            .load(&workflow_id.persistence_id())
            .await
            .unwrap()
            .expect("workflow state should be persisted");
        let entry = persisted.state.outbox_entry(&message_id).unwrap();
        assert_eq!(entry.status(), OutboxStatus::Exhausted, "{label}");
        assert_eq!(entry.attempts().next_retry_at(), None, "{label}");
        assert_eq!(
            entry.attempts().last_error(),
            Some("outcome unknown"),
            "{label}"
        );
        clock.advance_millis(1_000);
        assert!(
            workflow.due_outbox().unwrap().is_empty(),
            "{label}: an exhausted entry is never due again"
        );
    }
}

// ---------------------------------------------------------------------------
// Cancelling an entry whose attempt is in flight (issue #209). A `Dispatching`
// entry's attempt started and has not been recorded; cancelling it must keep
// that it started, so the attempt is counted with a line in the same write.
// ---------------------------------------------------------------------------

type InMemoryInbox = DurableInbox<InMemoryDurableStateStore<WorkflowState>, ManualWorkflowClock>;

/// A fresh workflow with one outbox entry, `out-in-flight`, scheduled under a
/// retry policy of `attempts`.
async fn one_entry(
    label: &str,
    attempts: u32,
) -> (
    InMemoryInbox,
    InMemoryDurableStateStore<WorkflowState>,
    ManualWorkflowClock,
    OutboxMessageId,
) {
    let store = InMemoryDurableStateStore::<WorkflowState>::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let mut workflow = DurableInbox::with_clock(
        WorkflowId::new(format!("workflow-in-flight-{label}")),
        store.clone(),
        clock.clone(),
    );
    workflow.recover().await.unwrap();
    workflow
        .schedule_outbox(
            OutboxCommand::new(
                "out-in-flight",
                OutboxTarget::application("payments"),
                "Charge",
                b"payload".to_vec(),
            )
            .retry_policy(RetryPolicy::new(attempts, 10, 10)),
        )
        .await
        .unwrap();
    (
        workflow,
        store,
        clock,
        OutboxMessageId::new("out-in-flight"),
    )
}

/// The entry's status, attempt count and last failure line, as `workflow`
/// holds them.
fn entry_of(workflow: &InMemoryInbox, id: &OutboxMessageId) -> (OutboxStatus, u32, Option<String>) {
    let state = workflow.state().unwrap();
    let entry = state.outbox_entry(id).expect("the entry exists");
    (
        entry.status(),
        entry.attempts().attempts(),
        entry.attempts().last_error().map(str::to_string),
    )
}

#[tokio::test]
async fn a_dispatching_entry_cancelled_in_flight_counts_the_attempt_with_its_line() {
    let (mut workflow, store, clock, id) = one_entry("counted", 3).await;
    workflow.mark_outbox_dispatching(&id).await.unwrap();

    let event = workflow
        .record_outbox_cancelled_in_flight(&id, "line")
        .await
        .expect("the write applies");

    assert!(
        matches!(
            &event,
            Some(WorkflowTelemetryEvent::OutboxDispatchCancelled { message_id, message, .. })
                if message_id == &id && message == "line"
        ),
        "{event:?}"
    );
    assert_eq!(
        entry_of(&workflow, &id),
        (OutboxStatus::Cancelled, 1, Some("line".to_string()))
    );
    let mut recovered =
        DurableInbox::with_clock(WorkflowId::new("workflow-in-flight-counted"), store, clock);
    recovered.recover().await.unwrap();
    assert_eq!(
        entry_of(&recovered, &id),
        (OutboxStatus::Cancelled, 1, Some("line".to_string())),
        "the count and the line are durable"
    );
}

#[tokio::test]
async fn cancelling_in_flight_leaves_any_other_entry_alone() {
    for label in ["pending", "failed", "dispatched"] {
        let (mut workflow, _store, _clock, id) = one_entry(label, 3).await;
        match label {
            "failed" => {
                workflow.mark_outbox_dispatching(&id).await.unwrap();
                workflow
                    .record_outbox_failure(&id, "upstream-unavailable: later", false)
                    .await
                    .unwrap();
            }
            "dispatched" => {
                workflow.mark_outbox_dispatching(&id).await.unwrap();
                workflow.record_outbox_success(&id).await.unwrap();
            }
            _ => {}
        }
        let before = entry_of(&workflow, &id);

        let event = workflow
            .record_outbox_cancelled_in_flight(&id, "line")
            .await
            .unwrap_or_else(|error| panic!("{label}: the write answers: {error}"));

        assert_eq!(event, None, "{label}: nothing is written");
        assert_eq!(entry_of(&workflow, &id), before, "{label}: unchanged");
    }
    let (mut workflow, _store, _clock, _id) = one_entry("missing", 3).await;
    let error = workflow
        .record_outbox_cancelled_in_flight(&OutboxMessageId::new("missing"), "line")
        .await
        .expect_err("no such entry");
    assert!(
        matches!(error, WorkflowError::OutboxEntryNotFound { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn an_entry_cancelled_in_flight_at_its_budget_ends_cancelled() {
    let (mut workflow, _store, _clock, id) = one_entry("budget", 1).await;
    workflow.mark_outbox_dispatching(&id).await.unwrap();

    workflow
        .record_outbox_cancelled_in_flight(&id, "line")
        .await
        .expect("the write applies");

    assert_eq!(
        entry_of(&workflow, &id),
        (OutboxStatus::Cancelled, 1, Some("line".to_string())),
        "cancelled, not exhausted, though the count reaches the budget"
    );
}
