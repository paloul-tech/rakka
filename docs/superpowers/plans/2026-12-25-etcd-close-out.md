# etcd discovery close-out (#309, #311) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `refresh` that answers Ok means its member read found this node's key under the session's lease with the session's value, writing the key back if not (#309). #311's three proofs are shown live through a test relay, with the docs saying why there is no keepalive setting.

**Architecture:**
- The check rides on the range read `refresh` already makes: the read also reports this node's own key, and `refresh` puts the key back under the session's lease when it is missing, on another lease or holds another value. A new counter, `re_registrations()`, makes every re-write visible.
- #311 adds no product code. A test-only TCP relay sits between the session and the etcd container, and can freeze established connections, freeze all of them, or slow them.

**Tech Stack:** Rust 1.88 (MSRV), etcd-client 0.21.1, tokio (`net`, `io-util` are already in the workspace features), docker etcd images `quay.io/coreos/etcd:v3.5.17` and `registry.k8s.io/etcd:3.6.8-0`.

**Spec:** `docs/superpowers/specs/2026-12-25-etcd-close-out-design.md`

## Global Constraints

- Owner picked approach A for #311. No keepalive or connect-timeout setting on `EtcdDiscoveryConfig`.
- No new dependency, dev-dependencies included.
- A refresh where the key is right makes no extra etcd call.
- Live tests are gated on `RAKKA_ETCD_TEST_DOCKER=1`. Run them on both images: the default and `RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0`.
- Workspace lints: `missing_docs`, clippy `-D warnings`, `unsafe_code` forbid. Never add `-D warnings` to the doc build.
- Never format a `ConnectOptions` or a password, since its Debug prints the password.
- Error text for a failed repair: `member re-register failed: {error}`. This is the same prefix the lapsed-lease path uses.
- Do not push and do not open a PR without the owner's word. Do not touch the rakka.host repository.

## Review Focus

1. **A peer on the same prefix during a repair.** The cached members must keep the peer and hold this node exactly once. Test: Task 1, `a_repair_keeps_peers_and_lists_this_node_once`.
2. **A repair whose put is refused.** `refresh` returns `member re-register failed: …`, the cache keeps its last snapshot, and a later refresh repairs once the put is allowed. Test: Task 1, `a_refused_repair_is_an_error_and_the_next_refresh_repairs`.
3. **A lapsed lease, re-registered by `renew_lease`.** The same refresh's read then sees the key on the new lease, so it counts one re-registration, not two. Test: Task 1, `a_lapsed_lease_counts_one_re_registration`.
4. **A login session whose reconnect goes through a frozen relay.** It signs in on the new connection and every refresh stays Ok. Test: Task 2, `a_frozen_connection_is_replaced_with_a_login_too`.
5. **A single endpoint whose relay answers nothing at all.** The refresh fails within the documented worst case, `(1+2n)T + 0.5 s` = 3.5 s for n = 1 and T = 1 s, instead of hanging, and a refresh succeeds once the relay passes again. Test: Task 2, `a_relay_that_answers_nothing_fails_the_refresh_in_bounded_time`.

---

### Task 1: The member-key check (#309)

**Files:**
- Modify: `crates/rakka-discovery-etcd/src/lib.rs`:
  - `EtcdDiscoverySession` (struct near line 485, accessors near 495-515, `refresh` 518-527, `renew_lease` 564-589, Debug 591-600);
  - `connect` (603-658);
  - `range_members` (970-980);
  - the unit tests module.
- Create: `crates/rakka-discovery-etcd/tests/member_key_repaired.rs`

**Interfaces:**
- Produces: `EtcdDiscoverySession::re_registrations(&self) -> u64`. Rustdoc: how many times this session has written its member key again since `connect`, after its lease lapsed or after a refresh found the key missing, on another lease, or holding another value.
- Produces: a private pure function `fn key_is_ours(found: Option<(i64, &[u8])>, lease_id: i64, value: &[u8]) -> bool`. True only for `Some((lease, bytes))` with `lease == lease_id && bytes == value`.
- Produces (private, the builder picks the shape): `range_members` returns the members plus this node's own key as read (`None` when absent, else its lease and value). `connect` ignores the own-key part.

- [ ] **Step 1: Write the failing unit test** in `lib.rs`'s `mod tests`:

```rust
#[test]
fn only_this_sessions_lease_and_value_count_as_registered() {
    let value = b"{\"me\":1}".as_slice();
    assert!(key_is_ours(Some((7, value)), 7, value));
    assert!(!key_is_ours(None, 7, value));
    assert!(!key_is_ours(Some((8, value)), 7, value));
    assert!(!key_is_ours(Some((7, b"{\"me\":2}".as_slice())), 7, value));
}
```

- [ ] **Step 2: Run it**

Run: `cargo test -p rakka-discovery-etcd --lib only_this_sessions_lease_and_value_count_as_registered`
Expected: FAIL to compile, `cannot find function key_is_ours`.

- [ ] **Step 3: Write the failing live tests** in `tests/member_key_repaired.rs` (`mod common;`, each test starts with `if !docker_gate() { return; }` and its own `EtcdContainer::start(&[])`, no auth unless stated, lease TTL 10 s unless stated).

Helpers in the file:
- `async fn own_kv(observer: &mut Client, prefix: &str, node: &ClusterNode) -> Option<(i64, Vec<u8>, i64)>`: the key's lease, value and `mod_revision`, read straight from etcd.
- `async fn session_lease(...)`: the lease id read from the key right after `connect`.

The tests:
1. `a_deleted_member_key_is_put_back_by_the_next_refresh`:
   - root deletes the key;
   - `session.refresh()` is Ok;
   - `own_kv` shows the key under the session's original lease, with `serde_json::to_vec(&local)` as its value;
   - `session.re_registrations() == 1`;
   - `view.cached_members()` contains `local`.
2. `a_member_key_moved_to_another_lease_is_put_back`:
   - root grants a lease of its own (TTL 30) and puts the key with the same value under it, standing in for a late put;
   - `refresh` Ok; the key is under the session's lease; `re_registrations() == 1`;
   - root revokes its own lease, and the key is still present.
3. `a_member_key_holding_another_value_is_restored`: root puts the key with `serde_json::to_vec(&node_with_other_address)` under the session's own lease, read from the key, so only the value differs. After `refresh`, the value is the session's again and `re_registrations() == 1`.
4. `healthy_refreshes_write_nothing`: five refreshes, 200 ms apart. The key's `mod_revision` is unchanged and `re_registrations() == 0`.
5. `a_lapsed_lease_counts_one_re_registration`: root revokes the session's lease, then `refresh` Ok, `re_registrations() == 1`, and the key is under a new lease.
6. `a_repair_keeps_peers_and_lists_this_node_once`:
   - two sessions, `rakka-0` and `rakka-1`, on one prefix;
   - root deletes `rakka-0`'s key;
   - `rakka-0`'s `refresh` is Ok;
   - its view's `cached_members()` has exactly two entries, `rakka-0` once and `rakka-1` once, compared as sets of node ids.
7. `a_refused_repair_is_an_error_and_the_next_refresh_repairs`:
   - auth on, with the prefix login from `add_prefix_login`;
   - root makes the role read-only (`Permission::read(prefix).with_prefix()`) and deletes the key;
   - `refresh` is Err, its text contains `member re-register failed` and `permission denied`;
   - `cached_members()` still lists `local` (the last snapshot);
   - root grants read-write again; `refresh` Ok; the key is back; `re_registrations() == 1`.

- [ ] **Step 4: Run them**

Run: `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --all-features --test member_key_repaired`
Expected: compile error on `re_registrations`.

Then, with only the accessor stubbed to return 0:
- Expected FAIL: tests 1, 2, 3, 5, 6 and 7. Tests 1, 2, 3, 6 and 7 fail on the key not being back, or on the count; test 5 fails on the count.
- Expected PASS: test 4. Record that it passed before the check existed: it guards against extra writes, not against the defect.

- [ ] **Step 5: Implement.**
- Add the `re_registrations: u64` field. Add the accessor with the rustdoc above, and add it to Debug after `reconnects`.
- `renew_lease`'s lapsed path adds one after a successful put.
- `refresh`:
  1. `renew_lease`, then the range.
  2. If `!key_is_ours(...)`, call `register(&mut self.etcd, &self.key, &self.value, self.lease_id)`. On error, map it to `member re-register failed: {error}` and return without touching the cache. On success, add one to `re_registrations`.
  3. Build the cached list with exactly one entry decoded from this node's key position, the session's own node (`decode_member(&self.value)`), and every other entry as read, in etcd's key order.
- `refresh`'s rustdoc gains: "Answers `Ok(())` only when the member read it just made found this node's key under this session's lease with this session's value, or after it wrote the key back. A failed write is an error."

- [ ] **Step 6: Run the unit and live tests on both images**

Run:
- `cargo test -p rakka-discovery-etcd --lib`
- `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --all-features --test member_key_repaired`
- the same with `RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0`

Expected: all PASS.

- [ ] **Step 7: Falsify each comparison.** Do each of these alone, then restore it:
  - make `key_is_ours` ignore the lease: test 2 fails;
  - make it ignore the value: test 3 fails;
  - make it treat absent as ours: tests 1, 6 and 7 fail.

  Record the three results in the ledger.

- [ ] **Step 8: Run the whole crate suite live** (both images) and clippy:

Run:
- `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --all-features`
- `cargo clippy -p rakka-discovery-etcd --all-targets --all-features -- -D warnings`

Expected: all PASS, no warnings. The existing tests that count re-registrations implicitly, such as `a_refused_re_register_is_retried_until_the_member_key_is_back`, must still pass unchanged.

- [ ] **Step 9: Commit** `lib.rs` and `tests/member_key_repaired.rs`:

```
etcd discovery: a refresh puts back a member key that is missing, on another lease or holds another value (issue #309)
```

### Task 2: The relay and the dead-connection proofs (#311)

**Files:**
- Create: `crates/rakka-discovery-etcd/tests/common/relay.rs`, declared `pub mod relay;` in `tests/common/mod.rs`.
- Create: `crates/rakka-discovery-etcd/tests/dead_connection.rs`
- Temporary, never committed: `crates/rakka-discovery-etcd/tests/zz_probe_keepalive.rs`

**Interfaces:**
- Consumes: `EtcdDiscoverySession::re_registrations()` (Task 1), `reconnects()`, `endpoint()` (from #320).
- Produces (test support): `pub struct Relay` with:
  - `pub async fn start(upstream: std::net::SocketAddr) -> Relay`, listening on `127.0.0.1:0`;
  - `pub fn endpoint(&self) -> String`, which is `http://127.0.0.1:{port}`;
  - `pub fn pass(&self)`;
  - `pub fn freeze_existing(&self)`: connections accepted before this call stop forwarding in both directions and stay open; later ones forward;
  - `pub fn freeze_all(&self)`: every connection, existing and new, is accepted and held open, but never forwarded;
  - `pub fn delay(&self, by: Duration)`: each chunk is forwarded after `by`;
  - `pub fn accepted(&self) -> usize`;
  - `pub fn upstream_closed(&self) -> usize`: connections whose upstream side returned EOF or an error.

  Dropping it aborts every task, closing the held sockets. The upstream address is the etcd container's `127.0.0.1:{port}`. Add `pub fn address(&self) -> SocketAddr` to `EtcdContainer` if needed.

- [ ] **Step 1: Write the relay's own test**, not docker-gated, in `dead_connection.rs`:

  `the_relay_freezes_old_connections_and_passes_new_ones`
  - Start a local tokio echo server and a `Relay` in front of it.
  - Connection A echoes `b"one"`.
  - After `freeze_existing()`:
    - A's next write gets no echo within 300 ms, and A is not closed (the read times out rather than returning 0);
    - a new connection B echoes `b"two"`.
  - After `freeze_all()`, a new connection C gets no echo within 300 ms.
  - `accepted() == 3`.

- [ ] **Step 2: Run it**

Run: `cargo test -p rakka-discovery-etcd --all-features --test dead_connection the_relay`
Expected: compile error, `Relay` not found.

- [ ] **Step 3: Implement `Relay`** with tokio `TcpListener`/`TcpStream` and one task per direction per connection.
  - Give each connection an accept sequence number. `freeze_existing` records the current number as a watermark, and a connection numbered below it parks: it holds both halves and stops reading and writing.
  - Every pump checks the mode after each read, before it writes.

- [ ] **Step 4: Run it**, same command. Expected: PASS.

- [ ] **Step 5: Measure the keepalive fact (the gate).** In `tests/zz_probe_keepalive.rs`, docker-gated, against a relay in front of a fresh container:
  - Client K connects through its own relay with `ConnectOptions::new().with_keep_alive(Duration::from_secs(1), Duration::from_secs(1)).with_keep_alive_while_idle(true)`, makes one `get`, then idles 20 s.
  - Client N does the same through another relay with no keepalive.
  - Print each relay's `upstream_closed()`.

  Run on both images:

  ```
  RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --all-features --test zz_probe_keepalive -- --nocapture
  RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 cargo test -p rakka-discovery-etcd --all-features --test zz_probe_keepalive -- --nocapture
  ```

  Expected: K's relay counts ≥ 1 upstream close, and N's counts 0, on both images.
  - Record the printed lines and the time to the close in the ledger.
  - **If K's connection is not closed by etcd on either image, STOP and ask the owner.** The A/B choice rested on that fact.
  - Delete the file. It is never committed.

- [ ] **Step 6: Write the failing proof tests** in `dead_connection.rs`. Each is docker-gated and runs against its own container.
  - Common settings: lease TTL 5 s, call timeout 1 s, prefix from `unique_prefix`.
  - An observer task reads the member key straight from the container, not through the relay, every 200 ms. It records whether the key was ever absent and every lease id it saw.
  - Refreshes are called directly, every 1 s.

  The tests:
  1. `a_frozen_connection_is_replaced_and_the_key_never_lapses` (#311 proof 1, no login):
     - endpoints `[relay]`; three refreshes, then `freeze_existing()`, then ten more;
     - every refresh is Ok;
     - the observer never saw the key absent and saw one lease id;
     - `reconnects() >= 1`, `relay.accepted() >= 2`, `re_registrations() == 0`.
  2. `a_frozen_connection_is_replaced_with_a_login_too`: the same with `enable_auth` and `add_prefix_login`; the observer signs in as root.
  3. `a_first_endpoint_dead_for_good_is_left` (#311 proof 2):
     - endpoints `[relay, container.endpoint()]`; connect, two refreshes, `freeze_all()`, ten refreshes;
     - every refresh is Ok;
     - `endpoint()` equals the container's endpoint;
     - the observer never saw the key absent.
  4. `a_node_connects_while_its_first_endpoint_is_dead`: `freeze_all()` before `connect`. Connect succeeds, `endpoint()` is the container's, and five refreshes are Ok.
  5. `a_slow_etcd_within_the_call_timeout_keeps_its_connection` (#311 proof 3):
     - `delay(Duration::from_millis(150))` from the start, call timeout 2 s;
     - ten refreshes are Ok;
     - `reconnects() == 0` and `relay.accepted() == 1`.
  6. `a_relay_that_answers_nothing_fails_the_refresh_in_bounded_time`:
     - endpoints `[relay]`, lease TTL 30 s; after one Ok refresh, `freeze_all()`;
     - the next refresh is Err within 5 s of wall time: 3.5 s worst case plus slack;
     - `pass()`, and a refresh is Ok within the following 5 s.
     - Assert only the time bound and recovery. The error text is not specified.

- [ ] **Step 7: Run them on both images**

Run:
- `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --all-features --test dead_connection`
- the same with the 3.6 image

Expected: all PASS. #320 already built the behaviour, so these prove it rather than fail first. Their RED comes from step 8.

- [ ] **Step 8: Falsify the proofs.** Do each of these alone, then restore it:
  - make `member_cannot_answer` return false for our own timeout (`IoError(TimedOut)`): tests 1-4 and 6 fail;
  - change `call_timeout` in test 5 to 100 ms: test 5 fails on `reconnects() == 0`.

  Record both in the ledger.

- [ ] **Step 9: Run the crate suite live** (both images), clippy and fmt:

Run:
- `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --all-features`
- `cargo clippy -p rakka-discovery-etcd --all-targets --all-features -- -D warnings`
- `cargo fmt --all -- --check`

Expected: all PASS.

- [ ] **Step 10: Commit** `tests/common/relay.rs`, `tests/common/mod.rs` and `tests/dead_connection.rs`:

```
etcd discovery: a test relay proves a dead connection is replaced within one call (issue #311)
```

### Task 3: Docs, changelog, validation

**Files:**
- Modify: `crates/rakka-discovery-etcd/src/lib.rs`, crate doc: a sentence under `# Several endpoints` or a new `# Membership` heading stating the refresh promise.
- Modify: `docs/rakka-cluster-coordination-strategy.md`, section "Login, TLS and signing in again" (line 81 on):
  - after **A call cut short.** (line 173), add **The member key.**: goal 1, the counter, the late-put order, and that deleting a running node's key no longer keeps it out (stop it or call `leave()`);
  - add **No keepalive setting.**: etcd's server expects pings only while a call runs and no more often than every 5 s (`GRPCKeepAliveMinTime`), plus the fact measured in Task 2 step 5, with both image versions and the time to the close; and that the call timeout replaces a dead connection;
  - in **What each case does.**, add two bullets: "A member key deleted, moved or overwritten" (`member_key_repaired.rs`) and "A connection that stops passing bytes" (`dead_connection.rs`), with the measured figures.
- Modify: `CHANGELOG.md` under `## Unreleased`:
  - `### Fixed`: one #309 entry, marked **Behaviour change**: a deleted, moved or overwritten member key is written back by the next `refresh`; deleting a running node's key no longer keeps it out; `re_registrations()` counts it;
  - `### Added`: `EtcdDiscoverySession::re_registrations`;
  - a #311 line under `### Validation`: the dead-connection proofs, no keepalive setting, and why.
- Modify: `docs/rakka-api-boundary-inventory.md`: add `re_registrations` to the existing etcd session line, beside `reconnects`.
- Modify: `docs/superpowers/specs/2026-12-25-etcd-close-out-design.md`: an "As built" note with the measured keepalive fact and any ruling.

**Interfaces:** Consumes the facts Task 2 step 5 measured, and the test names from Tasks 1 and 2.

- [ ] **Step 1: Write the docs and changelog** as listed. Every figure must be one a test or the probe printed.
- [ ] **Step 2: Build the docs and run the hygiene test**

Run:
- `cargo doc -p rakka-discovery-etcd --all-features --no-deps 2>&1 | grep -c warning`
- `cargo test -p rakka --test repository_hygiene`

Expected: `0` and PASS.

- [ ] **Step 3: Run full validation**, capturing the exit code by redirect, never a pipe:

Run: `scripts/validate.sh > "$WS/validate.log" 2>&1; echo "exit $?"`
Expected: `exit 0`. Record the test count from the log.

- [ ] **Step 4: Commit** `CHANGELOG.md`, the two docs, the inventory, the design note and `lib.rs`:

```
Docs: etcd discovery's member-key check, the dead-connection proofs, and why no keepalive (issues #309, #311)
```
