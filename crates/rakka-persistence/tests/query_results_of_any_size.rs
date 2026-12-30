//! The persistence query helpers return a source for a result of any size
//! (issue #286). Each helper used to send its whole result into a 1024-slot
//! channel before returning the source, so a result over 1024 items never
//! returned.

use std::future::Future;
use std::time::Duration;

use rakka_persistence::{
    current_durable_state_by_id, current_durable_state_ids, current_events_by_persistence_id,
    current_events_by_tag, current_persistence_ids, events_by_persistence_id, events_by_tag,
    persistence_ids, DurableStateStore, EventJournal, EventRecord, InMemoryDurableStateStore,
    InMemoryEventJournal, PersistenceId, Revision, SequenceNr, TaggedEvent,
};
use rakka_stream::{StreamError, StreamSource};

/// The old buffer capacity, one past it, and several times it.
const SIZES: [usize; 3] = [1024, 1025, 5000];

/// How long a helper or a read may take before the test calls it hung.
const HANG: Duration = Duration::from_secs(10);

async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(HANG, future)
        .await
        .expect("the helper or the read did not finish in time")
}

async fn drain_all<T>(source: StreamSource<T>) -> Vec<T> {
    within(async move {
        let mut items = Vec::new();
        while let Some(item) = source.next().await.expect("query stream should read") {
            items.push(item);
        }
        items
    })
    .await
}

fn id(index: usize) -> PersistenceId {
    PersistenceId::of("query", format!("{index:05}")).expect("id should be valid")
}

/// A journal holding `n` events `0..n` for one id, each tagged `big`.
async fn journal_with_one_long_history(n: usize) -> (InMemoryEventJournal<u64>, PersistenceId) {
    let journal = InMemoryEventJournal::<u64>::new();
    let persistence_id = id(0);
    let events = (0..n as u64)
        .map(|event| TaggedEvent::with_tags(event, ["big"]))
        .collect();
    journal
        .append(&persistence_id, SequenceNr::INITIAL, events)
        .await
        .expect("append should succeed");
    (journal, persistence_id)
}

fn assert_whole_history(records: &[EventRecord<u64>], n: usize) {
    let sequence_nrs: Vec<u64> = records
        .iter()
        .map(|record| record.metadata.sequence_nr.get())
        .collect();
    assert_eq!(sequence_nrs, (1..=n as u64).collect::<Vec<_>>());
    let events: Vec<u64> = records.iter().map(|record| record.event).collect();
    assert_eq!(events, (0..n as u64).collect::<Vec<_>>());
}

#[tokio::test]
async fn events_for_one_id_return_past_the_buffer() {
    for n in SIZES {
        let (journal, id) = journal_with_one_long_history(n).await;

        let current = within(current_events_by_persistence_id(
            journal.clone(),
            &id,
            SequenceNr::FIRST,
            SequenceNr::MAX,
        ))
        .await
        .expect("query should build a stream");
        assert_eq!(current.capacity(), n, "{n} events");
        assert_whole_history(&drain_all(current).await, n);

        let alias = within(events_by_persistence_id(
            journal,
            &id,
            SequenceNr::FIRST,
            SequenceNr::MAX,
        ))
        .await
        .expect("query should build a stream");
        assert_eq!(alias.capacity(), n, "{n} events");
        assert_whole_history(&drain_all(alias).await, n);
    }
}

#[tokio::test]
async fn events_by_tag_return_past_the_buffer() {
    for n in SIZES {
        let (journal, _id) = journal_with_one_long_history(n).await;

        let current = within(current_events_by_tag(journal.clone(), "big"))
            .await
            .expect("query should build a stream");
        assert_eq!(current.capacity(), n, "{n} events");
        assert_whole_history(&drain_all(current).await, n);

        let alias = within(events_by_tag(journal, "big"))
            .await
            .expect("query should build a stream");
        assert_eq!(alias.capacity(), n, "{n} events");
        assert_whole_history(&drain_all(alias).await, n);
    }
}

#[tokio::test]
async fn persistence_ids_return_past_the_buffer() {
    for n in SIZES {
        let journal = InMemoryEventJournal::<u64>::new();
        let ids: Vec<PersistenceId> = (0..n).map(id).collect();
        for (index, id) in ids.iter().enumerate() {
            journal
                .append(
                    id,
                    SequenceNr::INITIAL,
                    vec![TaggedEvent::new(index as u64)],
                )
                .await
                .expect("append should succeed");
        }

        let current = within(current_persistence_ids::<u64, _>(journal.clone()))
            .await
            .expect("query should build a stream");
        assert_eq!(current.capacity(), n, "{n} ids");
        assert_eq!(drain_all(current).await, ids);

        let alias = within(persistence_ids::<u64, _>(journal))
            .await
            .expect("query should build a stream");
        assert_eq!(alias.capacity(), n, "{n} ids");
        assert_eq!(drain_all(alias).await, ids);
    }
}

#[tokio::test]
async fn durable_state_ids_return_past_the_buffer() {
    for n in SIZES {
        let store = InMemoryDurableStateStore::<u64>::new();
        let ids: Vec<PersistenceId> = (0..n).map(id).collect();
        for (index, id) in ids.iter().enumerate() {
            store
                .compare_and_set(id, Revision::INITIAL, index as u64)
                .await
                .expect("write should succeed");
        }

        let current = within(current_durable_state_ids::<u64, _>(store))
            .await
            .expect("query should build a stream");
        assert_eq!(current.capacity(), n, "{n} ids");
        assert_eq!(drain_all(current).await, ids);
    }
}

/// A reader that wants no more of a result cancels its source: what was not
/// read is dropped, and every later read says so.
#[tokio::test]
async fn a_source_still_being_read_is_cancelled() {
    let (journal, persistence_id) = journal_with_one_long_history(3).await;
    let source = within(current_events_by_persistence_id(
        journal,
        &persistence_id,
        SequenceNr::FIRST,
        SequenceNr::MAX,
    ))
    .await
    .expect("query should build a stream");
    let first = within(source.next()).await.expect("query stream reads");
    assert_eq!(first.map(|record| record.event), Some(0));

    assert_eq!(source.cancel("enough"), 2, "the unread items are dropped");

    for _ in 0..2 {
        assert_eq!(
            within(source.next()).await.err(),
            Some(StreamError::Cancelled {
                reason: Some("enough".to_string()),
            })
        );
    }
}

#[tokio::test]
async fn empty_and_single_results_complete() {
    let (journal, _id) = journal_with_one_long_history(3).await;
    let untagged = within(current_events_by_tag(journal, "unused"))
        .await
        .expect("query should build a stream");
    assert_eq!(untagged.capacity(), 1);
    assert!(drain_all(untagged).await.is_empty());

    let store = InMemoryDurableStateStore::<u64>::new();
    let missing = within(current_durable_state_by_id(store.clone(), &id(0)))
        .await
        .expect("query should build a stream");
    assert_eq!(missing.capacity(), 1);
    assert_eq!(missing.status().pressure(), 0.0, "nothing to read");
    assert!(drain_all(missing).await.is_empty());

    store
        .compare_and_set(&id(1), Revision::INITIAL, 7)
        .await
        .expect("write should succeed");
    let present = within(current_durable_state_by_id(store, &id(1)))
        .await
        .expect("query should build a stream");
    assert_eq!(present.capacity(), 1);
    assert_eq!(present.status().pressure(), 1.0, "as large as its result");
    let records = drain_all(present).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].state, 7);
}
