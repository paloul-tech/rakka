# Persistence query helpers return for a result of any size (issue #286)

Status: approved by the owner on 2026-12-23. A small change; this is the short
design.

## Why

Every helper in `crates/rakka-persistence/src/query.rs` reads its whole result
into a `Vec`, then `stream_items` sends it into a bounded channel of
`DEFAULT_PERSISTENCE_QUERY_BUFFER_CAPACITY` (1024) before returning the source.
`StreamSink::send` waits for room when the channel is full, and nothing can read
yet, so a result over 1024 items never returns. The caller's task hangs with no
error, holding the whole result. The helpers are public through the `rakka`
facade, and `docs/rakka-akka-parity-migration-notes.md` recommends them. No
production code in either repository calls them.

## Goals

- Every helper returns a source for a result of any size.
- A test holds that above the old buffer capacity: 1024, 1025 and 5000 items,
  through every helper that can return more than one item.

## Non-goals

- Live queries. The `events_by_*` and `persistence_ids` names stay aliases of the
  current-only helpers (the 2026-09-19 audit's item 3).
- Reading less than the whole result. The store traits return a `Vec` today, and
  the helpers keep reading it whole.

## Anti-goals

- No change to the store traits or any backend.
- No background task. A query the caller abandons must not leave anything
  running.

## Approaches

- **A. Size the channel to the result (picked).** The result is already in
  memory, so a channel that holds all of it costs no more than today. The helper
  returns at once.
- **B. A feeder task** that sends into a 1024 channel while the caller reads.
  `StreamSource` can be cloned and has no drop hook, so the task could not tell
  that the caller dropped the source. An abandoned query would keep its task and
  its result for good.
- **C. Page from the store.** Memory would stay bounded, but every backend needs
  new paged methods on `EventJournal` and `DurableStateStore`, and a store error
  after the first item needs a way into the stream. Far larger than the defect.

## Design

- `stream_items` opens a channel whose capacity is the result's length, or 1 for
  an empty result (a zero capacity is refused). It puts every item in without
  waiting, then starts the drain, as today, so the source yields every item and
  then completes.
- `DEFAULT_PERSISTENCE_QUERY_BUFFER_CAPACITY` stays public, so no caller breaks.
  Its doc says the helpers no longer use it, and that a source's `capacity()` is
  its result's size.
- The facade is unchanged.

## Docs

- `CHANGELOG.md`: a fix entry.
- `docs/rakka-akka-parity-migration-notes.md`: the helpers read the whole result
  before returning, and the aliases are not live queries.

## Left to the builder

- Whether the test module drives every helper through one shared loop or one test
  per helper.
