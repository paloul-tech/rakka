//! Persistence query helpers backed by `rakka-stream`.
//!
//! Every helper reads its whole current result from the store before it
//! returns, then hands it over as a `rakka-stream` source sized to that result,
//! so a very large result is held in memory. The `events_by_persistence_id`,
//! `events_by_tag` and `persistence_ids` names are aliases of the current-only
//! helpers, not live queries: they never see an event written after they
//! return.
//!
//! The source of a result that is not empty starts full, because it is exactly
//! as large as its result: its `status().pressure()` begins at 1.0 and falls as
//! items are read. That is not back-pressure; nothing is waiting to write. An
//! empty result's source is already complete, at a pressure of 0.0.

use rakka_stream::{bounded_channel, StreamError, StreamSource};

use crate::error::{DurableError, DurableResult};
use crate::store::{
    DurableState, DurableStateStore, EventJournal, EventRecord, PersistenceEvent, PersistenceId,
    SequenceNr, StateRecord, StoreFuture,
};

/// The bounded buffer capacity persistence query streams used to have.
///
/// The helpers no longer use it: a helper reads its whole result before it
/// returns, and its source's `capacity()` is that result's size (at least 1).
/// A result over this capacity used to hang the helper (issue #286). The
/// constant is kept so existing references compile.
pub const DEFAULT_PERSISTENCE_QUERY_BUFFER_CAPACITY: usize = 1024;

/// Streams current events for one persistence id.
///
/// Reads the whole result into memory before it returns.
pub async fn current_events_by_persistence_id<E, Journal>(
    journal: Journal,
    persistence_id: &PersistenceId,
    from: SequenceNr,
    to: SequenceNr,
) -> DurableResult<StreamSource<EventRecord<E>>>
where
    E: PersistenceEvent,
    Journal: EventJournal<E>,
{
    let records = journal.replay(persistence_id, from, to).await?;
    stream_items(records)
}

/// Alias for [`current_events_by_persistence_id`].
///
/// Not a live query: it reads the whole current result into memory before it
/// returns, and never sees an event written later.
pub async fn events_by_persistence_id<E, Journal>(
    journal: Journal,
    persistence_id: &PersistenceId,
    from: SequenceNr,
    to: SequenceNr,
) -> DurableResult<StreamSource<EventRecord<E>>>
where
    E: PersistenceEvent,
    Journal: EventJournal<E>,
{
    current_events_by_persistence_id(journal, persistence_id, from, to).await
}

/// Streams current events carrying a tag.
///
/// Reads the whole result into memory before it returns.
pub async fn current_events_by_tag<E, Journal>(
    journal: Journal,
    tag: &str,
) -> DurableResult<StreamSource<EventRecord<E>>>
where
    E: PersistenceEvent,
    Journal: EventJournal<E>,
{
    let records = journal.events_by_tag(tag).await?;
    stream_items(records)
}

/// Alias for [`current_events_by_tag`].
///
/// Not a live query: it reads the whole current result into memory before it
/// returns, and never sees an event written later.
pub async fn events_by_tag<E, Journal>(
    journal: Journal,
    tag: &str,
) -> DurableResult<StreamSource<EventRecord<E>>>
where
    E: PersistenceEvent,
    Journal: EventJournal<E>,
{
    current_events_by_tag(journal, tag).await
}

/// Streams current event-sourced persistence ids.
///
/// Reads the whole result into memory before it returns.
pub async fn current_persistence_ids<E, Journal>(
    journal: Journal,
) -> DurableResult<StreamSource<PersistenceId>>
where
    E: PersistenceEvent,
    Journal: EventJournal<E>,
{
    let ids = journal.persistence_ids().await?;
    stream_items(ids)
}

/// Alias for [`current_persistence_ids`].
///
/// Not a live query: it reads the whole current result into memory before it
/// returns, and never sees an id first written later.
pub async fn persistence_ids<E, Journal>(
    journal: Journal,
) -> DurableResult<StreamSource<PersistenceId>>
where
    E: PersistenceEvent,
    Journal: EventJournal<E>,
{
    current_persistence_ids(journal).await
}

/// Streams current durable-state persistence ids.
///
/// Reads the whole result into memory before it returns.
pub async fn current_durable_state_ids<S, Store>(
    store: Store,
) -> DurableResult<StreamSource<PersistenceId>>
where
    S: DurableState,
    Store: DurableStateStore<S>,
{
    let ids = store.persistence_ids().await?;
    stream_items(ids)
}

/// Streams the current durable-state record for one persistence id when present.
pub async fn current_durable_state_by_id<S, Store>(
    store: Store,
    persistence_id: &PersistenceId,
) -> DurableResult<StreamSource<StateRecord<S>>>
where
    S: DurableState,
    Store: DurableStateStore<S>,
{
    let records = store
        .load(persistence_id)
        .await?
        .map_or_else(Vec::new, |record| vec![record]);
    stream_items(records)
}

/// Future returned by query store callbacks.
pub type QueryFuture<'a, T> = StoreFuture<'a, T>;

/// Hands a whole result over as a draining source, which completes when its
/// last item is read, or at once when there is none.
///
/// The channel holds every item, so filling it never waits for a reader that
/// cannot exist until this returns. An empty result gets capacity 1, since a
/// channel of capacity 0 is refused.
fn stream_items<T>(items: Vec<T>) -> DurableResult<StreamSource<T>>
where
    T: Send + 'static,
{
    let (sink, source) = bounded_channel(items.len().max(1)).map_err(query_stream_error)?;
    for item in items {
        sink.try_send(item)
            .map_err(|error| query_stream_error(error.into_parts().0))?;
    }
    sink.drain().map_err(query_stream_error)?;
    Ok(source)
}

fn query_stream_error(error: StreamError) -> DurableError {
    DurableError::store("query-stream", error.to_string())
}
