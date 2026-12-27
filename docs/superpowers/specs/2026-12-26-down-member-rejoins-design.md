# A member marked Down comes back when discovery reports it again (#310)

Short design. Issue: #310, a brief from rakka.host, filed 2026-12-24. Owner's
picks, 2026-12-26: the host's option 1 (a Down member that discovery reports
again rejoins, with an event; a config setting keeps Down final), and approach A
below (any later report brings it back). Main at `a59c0df3`.

## Why

`ClusterMembership::tick` marks a silent member `Unreachable`, then `Down`: 40
seconds after it was last seen, with `MembershipConfig::default()`. Nothing
brings that `NodeId` back. `record_discovery` updates the descriptor and keeps
the state, with no event; `mark_up` and `heartbeat` refuse a `Down` member. A
node that comes back under its id, for example after its etcd lease lapsed and
`renew_lease` registered it again, is never counted again by the nodes that
marked it Down. A node that restarted counts everyone. The two sides then
disagree on the members, and so on who owns which shard, until the others
restart.

That breaks the external-arbiter contract in `docs/rakka-v1-reliability-boundaries.md`:
"Membership is whatever the external arbiter reports". The host works around it
by setting `down_after_unreachable` to `Duration::MAX`, so a member stays
`Unreachable`, which discovery already takes back. The cost is that a node gone
for good stays in the table until a restart.

Taking a Down member back is no riskier than taking back an Unreachable one. Shard
ownership already treats the two alike: `ShardCoordinator::reconcile` gives shards
only to `routable_members()`, the `Up` members, so a member loses its shards when
it goes `Unreachable`, before it is `Down`.

## Goals

1. **A `Down` member that a discovery snapshot reports again goes back to
   `Joining`.** `record_discovery` sets its state to `Joining` and `last_seen_millis`
   to the snapshot's time, bumps the table's revision, stamps the record with it,
   and returns a new event, `MembershipEvent::MemberRejoined { node_id }`. The
   cluster facade maps it to a new `ClusterEvent::MemberRejoined { member }`.
2. **Promotion is unchanged.** Whatever promotes a joining member today brings a
   rejoined one `Up`, with the usual `MemberUp`, and still subject to
   `has_min_contact_points`. That covers `ClusterShardingRuntime::apply_discovery`
   and `poll_discovery`, `ClusterRuntime::poll_discovery`, `ClusterManager::join`
   and `join_seed_nodes`, and the host's own loop. `ClusterManager::apply_discovery`
   never promotes, so it leaves the member `Joining`, as it does a new one. Since
   `join` runs a discovery first, an explicit join of a Down node now works.
3. **A caller can keep `Down` final.** `MembershipConfig::with_down_is_final(bool)`
   (a `const fn`, default `false`) and the getter `down_is_final()`; also
   `ClusterSettings::with_down_is_final(bool)`. With it set, `record_discovery`
   behaves as it does today: it updates the descriptor, keeps the state and
   returns no event.
4. **The cluster-state mirror does not flap.** `ClusterNodeRuntime::apply_cluster_state`
   and `apply_cluster_state_async` list every non-`Removed` member in their
   discovery snapshot, then mark the `Down` ones down again. Under goal 1, every
   pass would take a Down member back, promote it, and down it again. Both now
   leave `Down` members out of the snapshot, as they do `Removed`, and still mark
   them down. When the facade takes a member back, the next pass lists it and the
   runtime takes it back too.
5. **The host's setting keeps working.** With `down_after_unreachable` at
   `Duration::MAX`, `tick` adds the two timeouts with saturation and never downs
   a member, and a returning `Unreachable` member is taken back as today. A test
   holds this.

## Non-goals

- **`Removed` stays final.** It ends a graceful leave, and a leaving node may stay
  registered while it drains; taking it back would undo the leave. Nothing in
  the workspace calls `ClusterMembership::remove`.
- **Heartbeats from a `Down` member are still refused** (`InvalidTransition`), and
  `mark_up` from `Down` still is. Discovery is the way back.
- **No absence detection.** A member that someone downs on purpose while it stays
  registered is taken back at the next report (approach A). To make a down stick,
  deregister the node, or set `down_is_final`.
- **No check that a report is newer than the down.** The design first had one:
  a snapshot observed before an explicit down would not undo it. Dropped while
  planning, because the times it would compare come from different clocks. The
  facade's `ClusterManager` stamps its changes with a counter, `poll_discovery`
  and `tick` take the caller's time, and the cluster-state mirror passes
  revision numbers. A runtime that downed a member at time 1,000 would then
  refuse a `ClusterManager::join` stamped 3. Under approach A the check would
  buy little: a node still registered comes back at the next poll anyway.
- **The local node is unchanged.** `record_discovery` only updates the local
  node's descriptor, whatever its state.
- No change to `tick`'s timing, to the downing strategies, or to
  `rakka-discovery-etcd`.

## Approaches

- **A. Any later report brings a Down member back (picked).** It follows the
  external-arbiter contract: the registration decides membership. It is the
  smaller change, and an explicit join of a Down node starts working. Cost: an
  explicit down of a node that stays registered is undone at the next poll.
- **B. Only a report after a silence brings it back.** The member must have gone
  unseen for at least the failure timeout, the silence that makes a member
  `Unreachable`. A down for silence always qualifies, and a down of a live,
  registered node sticks. Costs: one more timestamp per record; an explicit join
  of a recently downed node still fails; and the mirror, which passes revision
  numbers as observation times, would need its own way to bring a member back.
- **The host's option 2, `Down` stays final and is said out loud** (docs, an
  error from `record_discovery`, the etcd session refusing to register again).
  Not chosen: the host prefers option 1, and option 2 keeps the split views a
  restart has to heal.

## Compatibility

- **Behaviour change, `rakka-cluster`:** a member marked `Down` is taken back when
  discovery reports it again. A caller that relied on `Down` being final sets
  `with_down_is_final(true)`.
- **New enum variants:** `MembershipEvent` and `ClusterEvent` are exhaustive
  public enums, so a `match` without a wildcard arm stops compiling. Inside the
  workspace only the facade's event mapping matches them exhaustively; rakka.host
  matches neither.
- **`ClusterSettings` builders keep the new setting.** `with_min_contact_points`,
  `with_failure_timeout` and `with_down_after_unreachable` rebuild the config from
  `MembershipConfig::new` and its three getters; as written they would drop
  `down_is_final`. They must carry it over.
- **Host follow-up:** the control case in rakka.host's
  `a_peer_back_after_a_minute_owns_its_shards_again` asserts the old fault. It
  will fail once the host takes this release, and is the host's to update.

## Proofs

The brief asks for two:

1. **A member silent past both timeouts, then reported under the same id, is
   counted again.** In `rakka-cluster`: back to `Joining` with `MemberRejoined`,
   then `Up` after promotion; through `ClusterRuntime::poll_discovery`, the
   `MemberRejoined` and `MemberUp` cluster events.
2. **Shard ownership agrees on every node afterwards.** In `rakka-sharding`: three
   nodes, each with its own membership and coordinator. One goes silent past both
   timeouts on the other two, then is reported again. All three views give the
   same owner for every shard, and the returning node owns its share.

And around them:

- An explicit `mark_down`, then a later report: taken back (approach A).
- `ClusterManager::join` of a member downed by a runtime `tick` at a large time:
  taken back (the clocks differ).
- `with_down_is_final(true)`: stays `Down`, no event; the descriptor is updated.
- `Duration::MAX` for `down_after_unreachable`: never `Down`; a returning member
  is taken back from `Unreachable` with `MemberReachable`.
- `Removed`: stays `Removed` when reported.
- A heartbeat from a `Down` member is still refused.
- `ClusterManager::join` of a `Down` node: `MemberRejoined`, then `MemberUp`.
- `ClusterSettings`: `with_down_is_final(true)` followed by `with_failure_timeout`
  keeps the setting.
- The mirror: a `Down` member in the facade's state produces no events on a
  second pass; once the facade takes it back, the next pass takes it back too.

## Docs

- `docs/rakka-v1-reliability-boundaries.md`, external-arbiter contract: a member
  marked `Down` that the arbiter reports again is taken back as `Joining`, unless
  `down_is_final` is set.
- `docs/rakka-compatibility.md`: the behaviour change and the new variants.
- `CHANGELOG.md`, Unreleased `### Changed`: a "Behaviour change, `rakka-cluster`"
  entry.

## Left to the builder

Test file placement and names, the exact wording of the docs, and how the
three-node shard proof builds its views.
