# Rakka Cluster Coordination Strategy: External Arbiter (etcd / Kubernetes)

Status: Proposed (pending review)
Date: 2026-06-28

## Scope

This is a framework-level direction for how Rakka should handle cluster
membership consistency, failure detection, and shard hand-off — the areas where
Rakka differs from Akka Cluster. It refines the post-v1 roadmap item
*"Durable shard coordinator backend or consensus integration"*
(`rakka-v1-known-limitations-roadmap.md`) and follows from the Akka comparison in
`examples/clustered-agent-workflow-http-grpc/doc/akka-comparison.md` and the
`rakka-akka-core-gap-report.md`.

It is broader than any one example. The decisions here apply to Rakka's
clustering/sharding layers (`rakka-cluster`, `rakka-sharding`) and to how
applications are expected to deploy them.

## Operating assumption

For Rakka's target deployments, **a strongly-consistent external coordinator
(etcd) and Kubernetes are effectively always present.** This assumption is the
basis of the strategy below. Where it does not hold (no external arbiter; membership
sourced from internal gossip), the guarantees in this document do not apply and
the gaps revert to those described in the Akka comparison.

## Summary (the decision)

Rakka should **not** re-implement Akka's self-contained consensus stack — gossip
membership, Distributed Data (ddata), phi-accrual failure detection, and a
Split-Brain Resolver. Akka builds those because it assumes **no** external
coordinator. Rakka can assume one, so it should **lean on etcd/Kubernetes as the
external consistency substrate** and add only the one thing the external arbiter
cannot provide.

Net:

- **Split-brain resolver — build nothing.** Adopt the external arbiter as a
  first-class, documented membership contract. With membership defined by a live
  etcd lease, two partitions cannot form two clusters, so an internal SBR is
  redundant and would conflict with etcd.
- **Peer-reachability failure detection — build one thing: self-fencing.** This
  is the only real gap etcd does not close. A node that cannot communicate with
  its peers over `rakka-remote` should fence *itself* (drop its etcd lease / fail
  readiness), converting a reachability fault into a *consistent* membership
  change.
- **Graceful hand-off — build nothing required; rely on durability.** Rakka's
  durable run + inbox/outbox + revision compare-and-set already make a transient
  double-writer safe, which is the failure mode Akka's stop-the-world hand-off
  exists to prevent. Bounded rebalancing is optional polish.

This is one real engineering item (self-fencing), one documentation/packaging
item (the external-arbiter contract), and a deliberate decision **not** to build
the rest.

## Implementation status

All four agreed actions have landed (branch `rakka-vs-akka-sharding-review`):

- **Bounded rebalance** — `DeterministicModuloShardAllocationStrategy::with_max_simultaneous_rebalance`
  in `rakka-sharding` (deterministic, converges; default unbounded).
- **Self-fencing** — `SelfFenceDetector` / `SelfFenceConfig` / `SelfHealth` in
  `rakka-cluster` (hysteretic policy core). Actuator is
  `rakka_discovery_etcd::EtcdDiscoverySession::leave`.
- **External-arbiter contract + CAS single-writer guarantee** — documented in
  `rakka-v1-reliability-boundaries.md`.
- **External-arbiter provider** — new `rakka-discovery-etcd` adapter crate
  (cache-backed `DiscoveryProvider` + leased registration), wired into the `rakka`
  facade behind the opt-in `discovery-etcd` feature. Kubernetes reuses the existing
  `rakka-k8s` DNS discovery and downward-API identity helpers.

The self-fence glue is demonstrated end-to-end in
`examples/clustered-agent-workflow-http-grpc`: the ingress records cross-node
remote-ask outcomes into a `PeerReachability` window, the etcd discovery loop
feeds it to `SelfFenceDetector`, and on a fence the node calls
`EtcdDiscoverySession::leave` (revoking its etcd lease) and shuts down. Verified
by partitioning a peer at the `rakka-remote` layer while it keeps its etcd lease:
the unreachable-from node self-fenced and left the arbiter's membership.

### Login, TLS and signing in again

A shared etcd gives each environment a login whose role reaches only its own
prefix. `rakka-discovery-etcd` takes that login and, behind a feature, TLS:

- `EtcdDiscoveryConfig::with_login(username, password)` signs in with a
  username and password.
- `EtcdDiscoveryConfig::with_tls(EtcdTls)` connects over TLS, to `https://`
  endpoints. `EtcdTls::new(ca_pem)` trusts a CA certificate;
  `with_client_identity(cert_pem, key_pem)` adds a client certificate and key,
  and `with_domain_name` sets the name checked against the server certificate.
  It needs the crate's `tls` feature, which is `discovery-etcd-tls` on the
  `rakka` facade.
- `Debug` shows the username but never the password or the client key, and no
  getter returns either. The crate never prints etcd-client's
  `ConnectOptions`, whose own `Debug` shows the password. etcd-client's client
  keeps the username and password for as long as the session lives, so that
  it can sign in again; nothing prints them.

The crate uses etcd-client 0.21. etcd-client 0.19 sent no token on lease
calls, so under a login `leave` failed with "etcdserver: user name is empty".

**Signing in again.** Every etcd call the crate makes goes through one rule.
That covers `connect`'s grant, put and range; `refresh`'s keepalive, grant,
put and range; and `leave`'s revoke. When etcd refuses the token, a session
with a login signs in again and retries that call once. A failed sign-in, or
a second failure, is returned by `connect`, `refresh` or `leave`, and the next
`refresh` tries again. A session with no login retries nothing. The refusals
are the ones etcd's own Go client signs in again for:

- code Unauthenticated, whatever the message;
- "etcdserver: invalid auth token", whatever the code;
- code InvalidArgument with "etcdserver: revision of auth store is old" or
  "etcdserver: user name is empty".

`EtcdDiscoverySession::sign_ins()` counts the sign-ins since `connect`.

**What each case does.** The live tests in `crates/rakka-discovery-etcd/tests`
found these answers on etcd 3.5.17 and 3.6.8, except where a point says it
is not held by a test. Each starts its own etcd with
docker; the commands are in each file's header.

- **etcd restarts.** etcd keeps simple tokens (its default) in memory only, so
  a restart loses them. The next call is refused "invalid auth token", and
  the session signs in and carries on with no new `connect`
  (`a_node_signs_in_again_after_etcd_restarts`). The first call after a
  restart can also fail with a transport error ("broken pipe") on the old
  connection, before etcd sees it; the call after it reconnects.
- **`leave` right after a restart** can hit that transport error once. Called
  again, it signs in, revokes, and the member key goes at once
  (`leave_after_a_restart_signs_in_and_removes_the_member_at_once`). A
  shutdown that calls `leave` only once can miss, and then the key stays until
  the lease runs out; retry `leave` for a few seconds.
- **Token TTL, with calls every 3 seconds.** A simple token's TTL
  (`--auth-token-ttl`, default 300 seconds) starts again on each use. A node
  calling every second kept a 2-second token for six calls, and signed in once
  after a longer pause
  (`a_simple_token_lives_while_used_and_is_replaced_after_a_pause`). From
  that, but not tested at that pace: a node calling every 3 seconds should
  keep its token unless the TTL is shorter than that.
- **Users and roles added.** With simple tokens, nothing happens: no refusal,
  no sign-in, and the node stays in membership. etcd checks a simple token
  against the auth store as it is now
  (`a_node_stays_in_membership_while_users_and_roles_are_added`). A JWT
  carries the auth revision it was signed at, so each user or role added
  makes etcd refuse it ("revision of auth store is old"). The node signs in
  once per change and stays
  (`a_jwt_node_signs_in_again_when_users_and_roles_are_added`).
- **A member of a three-member etcd stops.** etcd-client does not move from
  one member to another. It spreads calls over every endpoint it was given,
  and keeps a stopped member in that set. The test gives the node two
  members' endpoints and stops one
  (`a_node_keeps_its_token_when_its_etcd_member_stops`):
  - While the member is down, refreshes once a second fail at random. In the
    test's runs, 5 to 9 of 15 failed on each image. The node stays in
    membership, because some refresh gets through within each lease TTL.
  - No call needs a sign-in while the member is down. etcd agrees simple
    tokens through raft, so the token is good on every member.
  - A new client's first call nearly always goes to the stopped member, so a
    node that starts during the outage cannot `connect`. In the test's runs,
    10 of 10 attempts failed. List only members that are up, or retry
    `connect` until the member is back. A measurement outside the test found
    the same without a login (19 of 20 failed).
  - When the member comes back, it has lost its simple tokens (it keeps them
    in memory). The node signs in once, and a new `connect` works at once.
- **JWT tokens** (`--auth-token=jwt,...`). A JWT expires at its own TTL,
  whether or not it is used. The node signs in again at the expiry and stays
  in membership (`a_jwt_token_is_replaced_when_it_expires`). A JWT is signed,
  not stored, so it survives an etcd restart with no sign-in
  (`a_jwt_token_survives_an_etcd_restart`). It is refused after users or
  roles are added, as above.
- **A client certificate as the user.** With `--client-cert-auth`, etcd takes
  the client certificate's common name as the user of a request that carries
  no token. Add that user with no password, give it a role, and connect with
  `with_tls(EtcdTls::new(ca).with_client_identity(cert, key))` and no login.
  There is no token, so nothing to sign in again for: the node carried on
  across an etcd restart with `sign_ins() == 0`, and its role kept it inside
  its prefix (`a_client_certificate_name_is_the_login`). Not held by a test:
  etcd's flag docs say `--trusted-ca-file` turns on client-certificate
  checking by itself, and 3.5.17 refused a client without one ("certificate
  required") while the tests were being built. A server with a client CA
  likely needs every node to present a certificate, password login or not.
- **TLS settings and an endpoint's scheme that disagree.** Both kinds of
  mismatch fail `connect` within 15 seconds: TLS settings with an `http://`
  endpoint, and an `https://` endpoint with no TLS settings
  (`tls_settings_and_endpoint_schemes_that_disagree_fail_connect_in_time`).
- **A password changed while the node runs.** etcd drops the user's tokens
  when its password changes, so the next call is refused. The sign-in with
  the old password then fails ("authentication failed"), and each `refresh`
  reports it. Neither password appears in the error. The node stays a member
  all the while: etcd renews its lease on each keepalive, whatever the token.
  Only reading its peers fails, so its view of them stays as it was
  (`a_changed_password_is_reported_without_showing_it`, past a lease TTL, on
  both images). `run` drops `refresh`'s errors, so nothing there shows it.
  The session never re-reads its settings: give the node a new `connect` with
  the new password, or take it out of service.
- **A re-register that fails.** When the lease has lapsed, `refresh` grants
  a new one and puts the member key under it. If that put fails, `refresh`
  returns the error, and the session stays on its old lease until a put
  succeeds. The next `refresh` that can write puts the key back
  (`a_refused_re_register_is_retried_until_the_member_key_is_back`). Before
  this, the session moved to the new lease first, so a failed put left it
  renewing a lease with no key while `refresh` returned `Ok`.
- **etcd emptied on the same address** (its data gone, auth off). The
  session neither hangs nor panics, and `refresh` registers the node again
  (`an_emptied_etcd_on_the_same_address_takes_the_node_back`).

**The role a shared etcd needs.** Read and write on the node's prefix, as a
prefix range (`Permission::read_write(prefix).with_prefix()`). That was all
proof 1 needed to register, renew, read its peers and leave
(`a_prefix_limited_login_registers_renews_reads_peers_and_leaves`). It needed
nothing beyond that: no root, and no permission on another range. The same
login cannot read or write another prefix
(`a_prefix_limited_login_cannot_reach_another_prefix`).

## Background: the three deltas from Akka

Akka Cluster Sharding provides, and Rakka does not:

1. **A graceful shard hand-off protocol** — the coordinator buffers messages for a
   moving shard, the old owner stops its entities and acks, then the new owner
   activates. Combined with `down-removal-margin`, this guarantees the old owner
   has stopped before the new one starts.
2. **Peer-to-peer failure detection** — phi-accrual detectors measure whether
   *peers* can reach a node, independent of any external system.
3. **A Split-Brain Resolver** — after a stability window, deterministically downs
   one side of a partition (keep-majority, static-quorum, keep-oldest, down-all,
   lease-majority) so two halves never run two coordinators / two writers.

The full analysis is in the example's `akka-comparison.md`. The rest of this
document is the recommended Rakka response to each, under the operating
assumption.

## Decision 1 — Split-brain: adopt the external arbiter, build no SBR

**Decision.** Make "membership is defined by a consistent external arbiter" a
first-class, supported Rakka contract. Do not implement an internal split-brain
resolver.

**Rationale.** When a node is a member iff it holds a live etcd lease, a network
partition cannot produce two independent membership views: both halves consult the
same etcd, and the half that loses etcd loses its leases and self-removes. The
failure modes degrade safely:

- Minority partition loses etcd → its nodes' leases lapse → removed (correct).
- etcd globally unreachable → no lease renewals → no new ownership decisions
  (fail-stop / frozen, not split-brain). Existing durable state is untouched.

An internal keep-majority/static-quorum/lease-majority resolver would be redundant
with etcd and could make conflicting downing decisions against it.

**Actions.**

- Promote the example's etcd discovery into a supported `rakka-cluster`
  `DiscoveryProvider` (etcd, and a Kubernetes-API variant), rather than
  example-only code.
- Document the contract explicitly: *membership MUST come from a consistent
  external arbiter; internal SBR is intentionally omitted; without such an
  arbiter, partition safety is not guaranteed.*

## Decision 2 — Peer reachability: add self-fencing (the one real addition)

**Problem.** etcd liveness ("can the node reach etcd and renew its lease") is not
the same as peer reachability ("can peers reach this node over `rakka-remote`").
A node can be etcd-healthy yet partitioned from peers (NetworkPolicy, partial
partition, saturation). etcd keeps routing work to it; the remote asks time out
(`entity-no-route: remote ask timed out`). This is the gap the external arbiter
does **not** close.

**Decision.** Add a lightweight self-health signal derived from `rakka-remote`
transport state (connect/idle timeouts, sustained ask failures). On sustained
peer-communication failure — with hysteresis to avoid flapping — the node fences
**itself**: it releases its etcd lease and/or fails its Kubernetes readiness
probe, so the external arbiter removes it from membership. This keeps a single
arbiter while closing the reachability gap, and is far lighter than Akka's
bidirectional phi-accrual detector.

**Hard design rule (invariant).** Peer-reachability signals must **never**
directly edit the local up-set used to compute shard ownership. Ownership must
remain a pure function of the externally-arbitrated membership; otherwise
independent nodes disagree on owners and routing breaks (the exact failure
observed when per-node coordinators race a shared store). Peer-reachability may
only:

1. trigger self-fence (drop the etcd lease / fail readiness), or
2. make ingress fail fast / retry instead of hanging.

**Actions.**

- Surface a transport-health signal in `rakka-remote` / `rakka-cluster`.
- Provide a self-fence hook (release external-arbiter registration; integrate with
  coordinated shutdown and the K8s readiness/drain path).
- Make remote-ask routing fail fast with a clear error on owner unreachability.

## Decision 3 — Graceful hand-off: rely on durability, bound rebalancing

**Decision.** Treat the durable layer — revision compare-and-set plus idempotent
inbox/outbox — as **the** single-writer guarantee, not cluster topology. Do not
make an Akka-style stop-the-world hand-off a correctness requirement. Optionally
add bounded rebalancing for operational smoothness.

**Rationale.** Akka needs hand-off because its entities are in-memory; a
double-writer corrupts state. Rakka is durable-first: during a shard move, if both
the old and new owner briefly drive the same entity, the loser's compare-and-set
fails and idempotent effects dedupe. The outcome is wasted/retried work, not
corruption. This is consistent with `rakka-v1-reliability-boundaries.md`
(at-most-once delivery; stronger guarantees built from durable state) and with the
durable coordinator rationale (`rakka-akka-parity-phase-4-durable-coordinator-rationale.md`).

**Actions.**

- Document that single-writer correctness rests on revision-CAS + idempotency,
  and ensure every durable/outbox write stays CAS-guarded and idempotent.
- Keep the cooperative drain for planned scale-in (preStop drain + `leave_local` +
  lease revoke); it already provides a graceful hand-off for the common
  Kubernetes case.
- Optionally bound the deterministic rebalance (cap simultaneous shard moves) to
  avoid thundering recovery at large scale. A true quiesce-before-activate barrier
  is a nice-to-have, not required.

## What Rakka will and will not build

**Will build / formalize**

- A supported external-arbiter discovery/membership provider (etcd + Kubernetes).
- A peer-reachability-driven self-fencing mechanism with hysteresis.
- Documentation of the external-arbiter contract and the CAS-based single-writer
  guarantee.
- Optionally, bounded rebalancing.

**Will not build (under the operating assumption)**

- An internal split-brain resolver (keep-majority / static-quorum / etc.).
- A gossip membership / Distributed Data replication layer.
- A phi-accrual bidirectional failure detector.
- A mandatory stop-the-world shard hand-off barrier.

## Relationship to the durable shard coordinator

This strategy does not retire the durable shard coordinator
(`rakka-akka-parity-phase-4-durable-coordinator-rationale.md`); that remains the
right mechanism for control-plane ownership state with revision fencing. The
constraint to keep in mind is that Rakka's current fenced coordinator **couples
coordination with hosting** (`register_region` requires holding the coordinator
lease), so it suits a single-coordinator topology, not symmetric every-node
hosting. If a single authoritative coordinator is ever required — for example to
use `LeastShardAllocationStrategy` or remembered-entities safely — it should be
implemented as a **leader-elected singleton coordinator decoupled from region
hosting**, using the same external substrate (an etcd / Kubernetes Lease for the
election) rather than an in-process election. That is a separate, larger
`rakka-sharding` change and is out of scope for this strategy.

## Roadmap impact

This refines the post-v1 roadmap item *"Durable shard coordinator backend or
consensus integration"* (`rakka-v1-known-limitations-roadmap.md`): the
recommended direction is **integration with an external arbiter (etcd /
Kubernetes), not an in-process consensus backend**, plus the self-fencing addition
and the documented external-arbiter contract.

## References

- `examples/clustered-agent-workflow-http-grpc/doc/akka-comparison.md` — detailed
  Akka↔Rakka analysis this strategy follows from.
- `docs/rakka-akka-core-gap-report.md` — framework-level Akka gap review.
- `docs/rakka-akka-parity-phase-4-durable-coordinator-rationale.md` — why the
  durable coordinator exists.
- `docs/rakka-v1-reliability-boundaries.md` — delivery and single-writer
  boundaries.
- `docs/rakka-v1-known-limitations-roadmap.md` — the roadmap item this refines.
- Akka: cluster sharding, cluster-sharding-concepts, split-brain-resolver,
  coordination (linked from the example's `akka-comparison.md`).
