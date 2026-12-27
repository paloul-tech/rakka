# A Member Marked Down Comes Back Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A cluster member marked `Down` that discovery reports again goes back to `Joining` with a `MemberRejoined` event, unless the caller keeps `Down` final (issue #310).

**Architecture:** The change sits in `ClusterMembership::record_discovery`'s peer branch (`crates/rakka-cluster/src/membership.rs`). Promotion to `Up` stays with the existing promotion steps. The facade maps the new event, `MembershipConfig` grows one flag that `ClusterSettings` carries, and `ClusterNodeRuntime`'s cluster-state mirror stops feeding `Down` members to discovery.

**Tech Stack:** Rust 1.88 workspace; `rakka-cluster`, `rakka-sharding`; tests are `cargo test` integration tests.

**Spec:** `docs/superpowers/specs/2026-12-26-down-member-rejoins-design.md`

## Global Constraints

- Owner's picks: the host's option 1, approach A. **Any** later discovery report of a `Down` peer brings it back. There is no time comparison against the down (the spec's Non-goals say why).
- New names, exactly:
  - `MembershipEvent::MemberRejoined { node_id: NodeId }`
  - `ClusterEvent::MemberRejoined { member: MemberRecord }`
  - `MembershipConfig::with_down_is_final(self, down_is_final: bool) -> Self` (`const fn`, `#[must_use]`)
  - `MembershipConfig::down_is_final(&self) -> bool` (`const fn`)
  - `ClusterSettings::with_down_is_final(self, down_is_final: bool) -> Self`
- The default is `down_is_final == false` in `MembershipConfig::new` and in `Default`.
- `Removed` stays final. A heartbeat or `mark_up` for a `Down` member is still refused. The local node's record is only updated (descriptor and last-seen), as today.
- Workspace lints: every public item has a doc comment, and `cargo clippy --workspace --all-targets --all-features -- -D warnings` is clean. Keep `cargo doc` free of new warnings, checked locally. Never add `-D warnings` to the doc build.
- No new dependencies, and no new error codes.
- Run tests per crate (`cargo test -p <crate>`). Run `scripts/validate.sh > file 2>&1; echo $?`, never piped.
- Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **Callers stamp time from different clocks.** The facade's `ClusterManager` uses a counter, while `poll_discovery` and `tick` take the caller's time. A `join` after a runtime downed the member at a large time must still bring it back. Test: Task 1, `manager_join_takes_back_a_member_downed_by_the_runtime`.
2. **A rejoined member that goes silent again** must go `Unreachable` on the normal schedule, which needs `last_seen_millis` reset by the rejoin. Test: Task 1, `a_rejoined_member_that_goes_silent_is_marked_unreachable_again`.
3. **Several `Down` members in one snapshot** each rejoin, with one event each, in node-id order. Test: Task 1, `several_down_members_rejoin_in_one_snapshot`.
4. **A rejoin before there are enough contact points** leaves the member waiting in `Joining`. Test: Task 1, `runtime_rejoin_waits_for_enough_contact_points`.
5. **The async mirror** (`apply_cluster_state_async`) must not flap either. Test: Task 3, `mirroring_a_down_member_twice_changes_nothing_async`.

---

### Task 1: A `Down` peer that discovery reports again rejoins

**Files:**
- Modify: `crates/rakka-cluster/src/membership.rs`: the `MembershipEvent` enum and `node_id()` (about lines 145-197), and `record_discovery`'s existing-record branch (about lines 451-466).
- Modify: `crates/rakka-cluster/src/facade.rs`: `ClusterEvent` (about line 793), `ClusterEvent::member()` (about line 840) and `cluster_event_for` (about line 878).
- Test: `crates/rakka-cluster/tests/membership.rs`, `crates/rakka-cluster/tests/cluster_facade.rs`
- Create: `crates/rakka-sharding/tests/down_member_rejoins.rs`
- Modify: `docs/rakka-v1-reliability-boundaries.md` (the "External-arbiter membership contract" section), `docs/rakka-compatibility.md` (under "## Cluster Protocol"), and `CHANGELOG.md` (Unreleased `### Changed`, at the top).

**Interfaces:**
- Produces: `MembershipEvent::MemberRejoined { node_id }` and `ClusterEvent::MemberRejoined { member }`. A rejoin sets the record to `Joining`, sets `last_seen_millis` to the snapshot's `observed_at_millis`, does `self.revision += 1` and stamps `record.revision` with it. The event goes in the returned `Vec` at the node's position in the snapshot (snapshots are sorted by `NodeId`).

- [ ] **Step 1: Write the failing membership tests** in `crates/rakka-cluster/tests/membership.rs`, using its `node(...)` and `config(1)` helpers (failure timeout 50 ms, down after 100 ms). Fixture for each: local `a = node("rakka-0","uid-a",2552)` and peer `b = node("rakka-1","uid-b",2552)`. Run `record_discovery(DiscoverySnapshot::new("static", 1, [b]))`, then `mark_up` both at 1. Down by silence means `tick(51)`, then `tick(151)`.
  - `a_down_member_reported_again_rejoins_as_joining`: after the down, `record_discovery(snapshot at 200 with [b])` returns `vec![MembershipEvent::MemberRejoined { node_id: b_id }]`. The member's state is `Joining`, `last_seen_millis() == 200`, and `revision()` equals `membership.revision()`. Then `mark_up(&b_id, 200)` returns `Some(MemberUp { node_id: b_id })`.
  - `an_explicitly_downed_member_rejoins_at_the_next_report`: `mark_down(&b_id, 10)`, then a report at 11 gives `[MemberRejoined { b_id }]`, with state `Joining`.
  - `several_down_members_rejoin_in_one_snapshot`: add `c = node("rakka-2","uid-c",2552)`, up at 1; down both by silence. A snapshot at 200 built from `[c, b]` returns `[MemberRejoined { b_id }, MemberRejoined { c_id }]`, in that order.
  - `a_rejoined_member_that_goes_silent_is_marked_unreachable_again`: rejoin at 200, then `mark_up(&b_id, 200)`. `tick(249)` returns no events, and `tick(250)` returns `[MemberUnreachable { b_id }]`.
  - `a_removed_member_reported_again_stays_removed`: `mark_leaving(&b_id, 2)` and `remove(&b_id, 3)`. A report at 4 returns no events, and the state is `Removed`.
  - `a_down_member_heartbeat_is_still_refused`: after the down, `heartbeat(&b_id, 200)` is `Err(ClusterError::InvalidTransition { from: MembershipState::Down, to: MembershipState::Up, .. })`.
  - `the_hosts_setting_never_downs_and_takes_a_member_back`: config `MembershipConfig::new(1, Duration::from_millis(50), Duration::MAX)`. `tick(51)` gives `[MemberUnreachable]`, and `tick(10_000_000)` gives no events, with the state still `Unreachable`. A report at 10_000_001 gives `[MemberReachable { b_id }]`, with state `Up`. This pins today's behaviour, so it passes before and after the change.

- [ ] **Step 2: Write the failing facade tests** in `crates/rakka-cluster/tests/cluster_facade.rs`, using its `node(...)` helper.
  - `runtime_takes_back_a_member_downed_for_silence`: settings `ClusterSettings::new(a).with_min_contact_points(2).with_failure_timeout(10 ms).with_down_after_unreachable(10 ms)`, with `StaticDiscovery::new([a, b])`. Run `poll_discovery(&d, 1)`, `tick(11)`, `tick(21)` (b is `Down`), then `poll_discovery(&d, 22)`. Its `events()` match `[ClusterEvent::MemberRejoined { member }, ClusterEvent::MemberUp { .. }]`, both naming b, and b's state is `Up`.
  - `runtime_rejoin_waits_for_enough_contact_points`: min 3, with a, b and c, `poll(1)`, then `tick(11)` and `tick(21)` (b and c are `Down`). `poll` at 22 with a discovery listing `[a, b]` gives `[MemberRejoined]` for b only, and b stays `Joining`. `poll` at 23 listing `[a, b, c]` gives `MemberRejoined` for c, then `MemberUp` for b and c, and both end `Up`.
  - `manager_join_takes_back_a_member_downed_by_the_runtime`: the same settings as the first test. Run `poll_discovery(&d, 1_000)`, `tick(1_010)` and `tick(1_020)`, then `runtime.cluster().manager().join(b)`. It is `Ok`, its events match `[MemberRejoined, MemberUp]`, and b is `Up`. Today this returns `InvalidTransition`.

- [ ] **Step 3: Write the failing shard-agreement proof**, `crates/rakka-sharding/tests/down_member_rejoins.rs`, test `three_nodes_agree_on_every_shard_after_a_down_node_returns`.
  - Three `ClusterShardingRuntime::new(ClusterMembership::new(local, MembershipConfig::new(1, 50 ms, 100 ms)))`, one per node (a, b, c). Each registers `ShardRegion::<Ping>::new(EntityType::new("Cart"), ShardingConfig::new(12).unwrap(), |_m: RoutedEntityMessage<Ping>| Ok(()))`, where `struct Ping;` is test-local.
  - At t = 1, all three apply discovery `[a, b, c]`.
  - For t = 11, 21, ..., 201: a and b apply discovery `[a, b]` at t and then `tick(t)`, while c only runs `tick(t)`. Assert that a and b now see c as `Down`, and that c sees a and b as `Down`.
  - At t = 300, all three apply discovery `[a, b, c]`. a's update's `membership_events()` contains `MemberRejoined { c_id }` and `MemberUp { c_id }`.
  - Then `coordinator(&EntityType::new("Cart")).unwrap().snapshot().assignments()` is equal on all three runtimes, has 12 entries, and 4 of them have owner `c_id`.

- [ ] **Step 4: Run the tests to see them fail.**
  - Run: `cargo test -p rakka-cluster --test membership --test cluster_facade` and `cargo test -p rakka-sharding --test down_member_rejoins`.
  - Expected: a compile error for `MemberRejoined` (no such variant). With the variant stubbed in, the rejoin tests fail on the state assertions (`Down`), and `the_hosts_setting...`, `a_removed...` and `a_down_member_heartbeat...` pass.

- [ ] **Step 5: Implement.**
  - Add `MemberRejoined { node_id: NodeId }` to `MembershipEvent` (doc: "A node marked down was reported by discovery again and is back to joining."), and add it to `node_id()`'s arm list.
  - In `record_discovery`'s existing-record branch, a record in `Down` gets the rejoin from the Interfaces block. `Removed` keeps today's path. Keep updating `record.node` for every state.
  - Add `ClusterEvent::MemberRejoined { member: MemberRecord }` with the same doc, and add it to `member()` and to `cluster_event_for`.

- [ ] **Step 6: Run the tests to see them pass.**
  - Run: the commands from Step 4, then `cargo test -p rakka-cluster` and `cargo test -p rakka-sharding`.
  - Expected: all pass.

- [ ] **Step 7: Docs.**
  - `docs/rakka-v1-reliability-boundaries.md`, external-arbiter contract: add a bullet. A member marked `Down` that the arbiter reports again is taken back, as `Joining`, with `MemberRejoined`, and is then promoted as any joining member is. `Removed` stays final.
  - `docs/rakka-compatibility.md`: add a `### Membership after Down` subsection at the end of "## Cluster Protocol" stating the behaviour change. Note that the two new variants break a `match` without a wildcard arm on `MembershipEvent` or `ClusterEvent`.
  - `CHANGELOG.md`, Unreleased `### Changed`: add at the top a `- **Behaviour change, \`rakka-cluster\`** (issue #310): **a member marked Down comes back when discovery reports it again.**` entry. Say what used to happen, what happens now, the new event variants, and that `down_after_unreachable = Duration::MAX` keeps working.
  - Run: `cargo test -p rakka-testkit --test repository_hygiene`, then check that `grep -n "^## \|^### " CHANGELOG.md | head -6` still shows a single Added, Changed and Fixed under Unreleased.
  - Expected: the hygiene test passes, and the headings are unchanged.

- [ ] **Step 8: Commit.**

```bash
git add crates/rakka-cluster crates/rakka-sharding/tests/down_member_rejoins.rs docs/rakka-v1-reliability-boundaries.md docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Cluster: a member marked Down comes back when discovery reports it again (issue #310)"
```

### Task 2: A caller can keep `Down` final

**Files:**
- Modify: `crates/rakka-cluster/src/membership.rs`: `MembershipConfig` (about lines 47-92) and `record_discovery`.
- Modify: `crates/rakka-cluster/src/facade.rs`: `ClusterSettings::with_min_contact_points`, `with_failure_timeout` and `with_down_after_unreachable` (about lines 329-361), plus the new `with_down_is_final`.
- Test: `crates/rakka-cluster/tests/membership.rs`, `crates/rakka-cluster/tests/cluster_facade.rs`
- Modify: the Task 1 entries in `CHANGELOG.md` and `docs/rakka-compatibility.md`, and the reliability bullet.

**Interfaces:**
- Consumes: Task 1's rejoin branch.
- Produces: `MembershipConfig::with_down_is_final` and `down_is_final`, and `ClusterSettings::with_down_is_final`, as named in Global Constraints.

- [ ] **Step 1: Write the failing tests.**
  - `membership.rs`, `membership_config_defaults_to_taking_down_members_back`: `!MembershipConfig::default().down_is_final()`, `!config(1).down_is_final()`, and `config(1).with_down_is_final(true).down_is_final()`.
  - `membership.rs`, `down_is_final_keeps_a_reported_member_down`: config `config(1).with_down_is_final(true)`, with b down by silence (Task 1's fixture). A report at 200 of b at a new address, `node("rakka-1","uid-b",2553)`, returns no events. The state stays `Down`, and `member(&b_id).node().address().port() == 2553`.
  - `cluster_facade.rs`, `settings_builders_keep_down_is_final`:
    - `ClusterSettings::new(a).with_down_is_final(true).with_min_contact_points(2).with_failure_timeout(10 ms).with_down_after_unreachable(20 ms)`: `membership_config()` has `down_is_final() == true`, min 2, failure 10 ms and down 20 ms.
    - `ClusterSettings::new(a).with_failure_timeout(10 ms).with_down_is_final(true)`: `down_is_final() == true`.

- [ ] **Step 2: Run to see them fail.**
  - Run: `cargo test -p rakka-cluster --test membership --test cluster_facade`
  - Expected: a compile error, because `with_down_is_final` and `down_is_final` are not defined.

- [ ] **Step 3: Implement.**
  - Add a field `down_is_final: bool` (default `false` in `new`), the two `MembershipConfig` methods, and `ClusterSettings::with_down_is_final`.
  - The three existing `ClusterSettings` builders carry the flag over: `MembershipConfig::new(...).with_down_is_final(self.membership_config.down_is_final())`.
  - In `record_discovery`, the Task 1 rejoin runs only when `!self.config.down_is_final()`. Otherwise it follows today's path: update the descriptor, keep the state, return no event.
  - Doc `down_is_final` as: "Whether a member marked down stays down when discovery reports it again. Default `false`: it is taken back as joining."

- [ ] **Step 4: Run to see them pass.**
  - Run: `cargo test -p rakka-cluster`
  - Expected: all pass.

- [ ] **Step 5: Docs.** Add the opt-out (`MembershipConfig::with_down_is_final(true)`, `ClusterSettings::with_down_is_final(true)`) to the Task 1 CHANGELOG entry, the compatibility subsection and the reliability bullet. Then run `cargo test -p rakka-testkit --test repository_hygiene`. Expected: it passes.

- [ ] **Step 6: Commit.**

```bash
git add crates/rakka-cluster CHANGELOG.md docs/rakka-compatibility.md docs/rakka-v1-reliability-boundaries.md
git commit -m "Cluster: MembershipConfig::with_down_is_final keeps a Down member down (issue #310)"
```

### Task 3: The cluster-state mirror stops feeding `Down` members to discovery

**Files:**
- Modify: `crates/rakka-sharding/src/node_runtime.rs`: the discovery-snapshot filter in `apply_cluster_state` (about line 637) and in `apply_cluster_state_async` (about line 673).
- Test: `crates/rakka-sharding/tests/network_runtime.rs`, using its `build_runtime`, `unused_port` and `node` helpers, beside `networked_runtime_can_mirror_cluster_facade_state`.
- Modify: the Task 1 CHANGELOG entry.

**Interfaces:**
- Consumes: Task 1's rejoin. With it in place and before this task, a second mirror pass over a `Down` member takes the member back, promotes it, and downs it again.

- [ ] **Step 1: Write the tests.**
  - The shared setup copies `networked_runtime_can_mirror_cluster_facade_state`: a node runtime, a facade with `min_contact_points(2)` over `StaticDiscovery::new([local, remote])`, `poll_discovery(&d, 1)` and one mirror pass. Then `manager().down(remote.id())` and one mirror pass, after which remote is `Down` in the node runtime.
  - `mirroring_a_down_member_twice_changes_nothing`: a second `apply_cluster_state(&state)` returns updates where every `update.sharding().membership_events()` is empty, and remote is still `Down`.
  - `mirroring_a_down_member_twice_changes_nothing_async`: the same, through `apply_cluster_state_async`.
  - `the_mirror_takes_back_a_member_the_facade_takes_back`: after the down is mirrored, run `cluster_runtime.poll_discovery(&d, 2)`, so the facade has remote `Up` again. Then one `apply_cluster_state` pass, and remote is `Up` in the node runtime. This holds the change from overreaching, so it passes before and after.

- [ ] **Step 2: Run to see the first two fail.**
  - Run: `cargo test -p rakka-sharding --test network_runtime mirror`
  - Expected: the two `..._twice_changes_nothing` tests fail, with membership events `MemberRejoined`, `MemberUp` and `MemberDown` on the second pass. The third test passes.

- [ ] **Step 3: Implement.** In both functions, leave members in `Down` out of the discovery snapshot, as `Removed` already is. Keep the later `mark_down` loop as it is. Update the doc comment of `apply_cluster_state` to say that `Down` members are left out of the snapshot and downed directly.

- [ ] **Step 4: Run to see them pass.**
  - Run: `cargo test -p rakka-sharding`
  - Expected: all pass, including `networked_runtime_can_mirror_cluster_facade_state`.

- [ ] **Step 5: Docs and full validation.**
  - Add one sentence to the Task 1 CHANGELOG entry: `ClusterNodeRuntime::apply_cluster_state` and its async form leave `Down` members out of their discovery snapshot, so a mirrored `Down` member does not flap.
  - Run: `scripts/validate.sh > /private/tmp/claude-501/s/671592990982/scratchpad/validate-310.log 2>&1; echo "exit $?"`
  - Expected: `exit 0`.

- [ ] **Step 6: Commit.**

```bash
git add crates/rakka-sharding CHANGELOG.md
git commit -m "Sharding: the cluster-state mirror leaves Down members out of its discovery snapshot (issue #310)"
```
