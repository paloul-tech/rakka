# Persistence query helpers of any size: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every helper in `rakka-persistence`'s `query.rs` returns a source for a result of any size (issue #286).

**Architecture:** `stream_items` opens a `rakka-stream` bounded channel sized to the result it already holds, at least 1, fills it without waiting and starts the drain. No store trait, backend or facade changes.

**Tech Stack:** Rust 1.88, tokio, `rakka-stream`.

**Spec:** `docs/superpowers/specs/2026-12-23-query-helpers-any-size-design.md`

## Global Constraints

- No change to `EventJournal`, `DurableStateStore`, any backend, or the `rakka` facade.
- No background task.
- `DEFAULT_PERSISTENCE_QUERY_BUFFER_CAPACITY` stays public with its value (1024).
- Test sizes: 1024, 1025 and 5000.
- Workspace lints: `clippy -D warnings`, every public item documented.

## Review Focus

1. A result of exactly one item: capacity 1, one item, then completion. Pinned in Task 1's empty-and-single test.
2. An empty result: capacity 1 (a zero capacity is refused by `bounded_channel`), and the source completes at once. Pinned in Task 1.
3. A regression must fail the test, not hang it. Every helper call in the tests runs under a 10-second `tokio::time::timeout`.
4. Order: items come out in the order the store returned them (sequence numbers ascending for one id; ids in the store's order). Pinned by exact `Vec` equality.
5. Cancelling the returned source (as `register_persistence_query_cancel_task` does at shutdown) still drops the buffered items. Unchanged channel behaviour, not re-tested.

---

### Task 1: Size the query channel to the result

**Files:**
- Modify: `crates/rakka-persistence/src/query.rs` (`stream_items`, `send_all`, the constant's doc)
- Create: `crates/rakka-persistence/tests/query_results_of_any_size.rs`
- Modify: `CHANGELOG.md` (Unreleased, `### Fixed`; create the section after `### Changed` if absent)
- Modify: `docs/rakka-akka-parity-migration-notes.md:186-189`

**Interfaces:**
- Consumes: `rakka_stream::bounded_channel`, `StreamSink::try_send`, `StreamSink::drain`, `StreamSource::capacity`.
- Produces: no new public item. The public helper signatures are unchanged.

- [ ] **Step 1: Write the failing tests** in `crates/rakka-persistence/tests/query_results_of_any_size.rs`

Shared pieces: `const SIZES: [usize; 3] = [1024, 1025, 5000];`, an event type `u64` (a `PersistenceEvent` by blanket impl), a `within<F: Future>(f) -> F::Output` that wraps `tokio::time::timeout(Duration::from_secs(10), f)` and panics with "query helper did not return" on elapse, and a `drain_all<T>(StreamSource<T>) -> Vec<T>` that reads until `Ok(None)`, also under the timeout.

Tests (`#[tokio::test]` each), looping over `SIZES` with a fresh store per size:

- `events_for_one_id_return_past_the_buffer`: append `n` events `0..n` to one id in one batch, each tagged `"big"`. For both `current_events_by_persistence_id(journal.clone(), &id, SequenceNr::FIRST, SequenceNr::MAX)` and `events_by_persistence_id(...)`: `source.capacity() == n`; the drained records' `metadata.sequence_nr.get()` equal `(1..=n as u64).collect::<Vec<_>>()`; the events equal `(0..n as u64).collect::<Vec<_>>()`.
- `events_by_tag_return_past_the_buffer`: the same journal shape. For both `current_events_by_tag(journal.clone(), "big")` and `events_by_tag(...)`: the same three assertions.
- `persistence_ids_return_past_the_buffer`: `n` ids `PersistenceId::of("query", &format!("{i:05}"))`, one event each. For both `current_persistence_ids::<u64, _>` and `persistence_ids::<u64, _>`: capacity `n`; the drained ids equal the `n` ids in ascending order.
- `durable_state_ids_return_past_the_buffer`: `InMemoryDurableStateStore<u64>`, `n` ids as above, each `compare_and_set(&id, Revision::INITIAL, i)`. `current_durable_state_ids::<u64, _>`: capacity `n`; ids ascending.
- `empty_and_single_results_complete`: `current_events_by_tag` on an unused tag and `current_durable_state_by_id` on a missing id each give capacity 1 and drain to `vec![]`. `current_durable_state_by_id` on a present id gives capacity 1 and one record.

- [ ] **Step 2: Run the tests and watch them fail**

Run: `cargo test -p rakka-persistence --test query_results_of_any_size`
Expected: the four `*_past_the_buffer` tests panic with "query helper did not return" (at 1025). `empty_and_single_results_complete` fails on capacity (1024 instead of 1).

- [ ] **Step 3: Fix `stream_items` in `crates/rakka-persistence/src/query.rs`**

`async fn stream_items<T: Send + 'static>(items: Vec<T>) -> DurableResult<StreamSource<T>>`: capacity `items.len().max(1)`; each item goes in with `try_send`, which cannot be refused for room; map any error with the existing `DurableError::store("query-stream", …)`; then `drain()`. Fold `send_all` into it, and drop the `capacity` parameter and the constant from every call site. The function needs no `.await`, so make it a plain `fn` if clippy's `unused_async` fires. Rewrite the doc of `DEFAULT_PERSISTENCE_QUERY_BUFFER_CAPACITY`: the helpers no longer use it; it is kept so existing references compile; a helper's source is sized to its result, which the helper reads whole before returning. Add a module-doc sentence: every helper reads its whole result before it returns, and the `events_by_*` / `persistence_ids` names are aliases of the current-only helpers, not live queries.

- [ ] **Step 4: Run the tests**

Run: `cargo test -p rakka-persistence --test query_results_of_any_size --test typed_persistence`
Expected: all pass, including the existing `persistence_query_helpers_return_bounded_streams`.

- [ ] **Step 5: Docs**

- `CHANGELOG.md`, under Unreleased `### Fixed`: `rakka-persistence` (issue #286): the query helpers returned nothing for a result over 1024 items and hung their caller; each now returns a source sized to its result. The result is still read whole before the helper returns. `DEFAULT_PERSISTENCE_QUERY_BUFFER_CAPACITY` is no longer used and is kept for compatibility. Design in `docs/superpowers/specs/2026-12-23-query-helpers-any-size-design.md`.
- `docs/rakka-akka-parity-migration-notes.md` after line 189: the helpers read the whole current result before returning a source, so a very large result is held in memory; the `events_by_persistence_id`, `events_by_tag` and `persistence_ids` names are current-only aliases, not Akka's live queries.

- [ ] **Step 6: Lint and commit**

Run: `cargo fmt --all -- --check && cargo clippy -p rakka-persistence --all-targets --all-features -- -D warnings`
Expected: no output from fmt, clippy clean.

```bash
git add crates/rakka-persistence/src/query.rs crates/rakka-persistence/tests/query_results_of_any_size.rs CHANGELOG.md docs/rakka-akka-parity-migration-notes.md
git commit -m "Query helpers return for a result of any size (issue #286)"
```

### Task 2: Validate

- [ ] **Step 1:** `cargo clean` is not needed mid-branch. Run `scripts/validate.sh > "$SCRATCH/validate-286.log" 2>&1; echo $?` (never piped into `tail`).
Expected: exit 0. If the one-shot workspace test is killed under load, re-run the failing crate's tests alone and record it.
