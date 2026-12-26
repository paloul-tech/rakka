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
- `EtcdDiscoveryConfig::with_call_timeout(duration)` bounds each etcd call,
  and each connect to a member with its sign-in. Default 2 seconds
  (`DEFAULT_CALL_TIMEOUT`, etcdctl's dial timeout); `connect` refuses zero.
  Every call runs under a tokio timer, so the runtime needs its time driver
  (`enable_time`, or `enable_all`).
- `connect` refuses a TLS setting that holds no PEM block before it talks to
  etcd, naming the setting (the CA certificate, the client certificate or the
  client key) and never its bytes. A transport error from etcd-client shows
  its causes, not only "transport error".
- `Debug` shows the username but never the password or the client key, and no
  getter returns either. The crate never prints etcd-client's
  `ConnectOptions`, whose own `Debug` shows the password. etcd-client's client
  keeps the username and password for as long as the session lives, so that
  it can sign in again; nothing prints them.

The crate uses etcd-client 0.21. etcd-client 0.19 sent no token on lease
calls, so under a login `leave` failed with "etcdserver: user name is empty".

Two warnings:

- A password sent to an `http://` endpoint crosses the network in clear,
  and so does the token etcd gives back. Use `with_tls` with `with_login`
  anywhere the network is not trusted.
- etcd-client's `tls` feature turns on rustls's `ring` provider. The facade's
  `agent-mcp` and `agent-rig` features bring in reqwest, which turns on
  rustls's `aws-lc-rs` provider. Built with both, rustls cannot pick a
  process-wide provider by itself, so code that builds a rustls
  `ClientConfig` without naming one panics, unless the application installs
  one first (`rustls::crypto::CryptoProvider::install_default`). etcd's own
  connections use the installed provider, or else `ring`, and are not
  affected.

**One member at a time.** A session talks to one etcd member at a time,
starting with the first listed endpoint that answers. etcd-client on its own
spreads calls over every endpoint it is given and keeps a stopped member in
that set. A stopped member refuses connections at once, so it is ready
before a live member finishes its handshake, and a new client's first call
nearly always went to it. Every etcd call the crate makes goes through one
rule. That covers `connect`'s grant, put and range; `refresh`'s keepalive,
grant, put and range; and `leave`'s revoke. A call whose member cannot answer
reconnects to the next listed endpoint and runs again there. With a login, a
reconnect signs in on the new connection. A member cannot answer when:

- it refuses or breaks the connection: code Unavailable, or code Unknown with
  a transport error such as a broken pipe;
- etcd answers code Unavailable ("etcdserver: no leader", "request timed
  out", "leader changed");
- the call gets code DeadlineExceeded or Cancelled;
- the call runs past the call timeout.

A call goes round the listed endpoints at most twice, one try at each per
round, the member it was on last, with a 500 ms pause between rounds.
`connect` first checks that every listed endpoint parses, as etcd-client
did, and fails naming the one that does not; then it goes round them the
same way. With a single endpoint, a reconnect builds a new connection to it.
Any other answer goes back to the caller. Most are etcd's own, which another
member would give too. A few come from one member's state and do not move
either: code Internal from an HTTP/2 reset, code ResourceExhausted ("too
many requests"), and a keepalive stream that ends with no answer. Each costs
that call; if the member is gone, the next call meets a refused connection
and moves. Once moved, a session stays on its new member until that one
cannot answer: the session does not spread load.
`EtcdDiscoverySession::endpoint()` names the member it talks to now, and
`reconnects()` counts its reconnects since `connect`.

**How long a call can take.** With `n` endpoints and call timeout `T`, one
call takes at most `(1 + 2n) × T + 0.5 s` without a login. With a login each
reconnect is a sign-in and then the call again, so at most
`(1 + 4n) × T + 0.5 s`, and one more `T` if it also signs in again on a
refused token. With three endpoints and the default 2 seconds, that is 14.5
and 26.5 seconds. `leave` is one call, and `refresh` two to four. Two rules
follow:

- Set the call timeout to at most about half of any bound you put around
  `refresh`. A call that waits on a hung member then gives up, moves, signs
  in and runs the refresh's other calls inside the bound.
- With `run`, keep the poll interval plus the call timeout under the lease
  TTL. A hung member is left that long after the last renewal.

**A call cut short.** A caller can bound a call by dropping it, as with
`tokio::time::timeout` around `refresh`. The session notices: a call that
started on a member and never finished makes the next call reconnect to the
next endpoint before it starts, rather than wait on that member. A call
dropped after it had already moved is not held against the member it moved
to. The rule suspects a member on one dropped call, so a call dropped for
another reason (a stalled caller, or one slow answer) also moves the session,
and the member it moves to has not been checked: if that one is the member
that is hung, the next `refresh` waits on it too, and the one after moves
again. With a login every such move is a sign-in, and when etcd as a whole is
slow enough that refreshes run past their bound, every node moves at once to
the same next member and signs in there. Following the first rule above
keeps such moves rare: the session gives up on a hung member by itself,
inside the bound.

**The member key.** A `refresh` that answers `Ok(())` means the member read
it just made found this node's key under the session's lease, with the
session's value. When the read finds the key missing, under another lease or
holding another value, `refresh` writes it back under the session's lease
before it answers. A failed write is an error, and the cached snapshot stays
as it was. The check rides on the read `refresh` already makes, so a refresh
where the key is right writes nothing. The key goes missing when something
deletes it. It moves when a put from a `refresh` its caller cut short lands
late: that put carries a lease the session never adopted, which nobody
renews. If the late put lands after a refresh has read the key, the next
refresh puts it back. The other lease was granted when the dropped refresh
ran, not when its put landed, so the key stays present only if that next
refresh comes before the other lease runs out. A put held up longer than the
lease TTL less the poll interval leaves the key missing until the next
refresh puts it back: in the final review's measurement, with a 6-second
lease, a refresh every 4 seconds and the put held 5 seconds, the key was
missing for about 2.5 seconds. `EtcdDiscoverySession::re_registrations()`
counts every re-write since `connect`: after a lapsed lease, and after this
check. Deleting a running node's key no longer keeps it out of membership:
it is back within one refresh. To take a node out, stop it, or call `leave`
and stop refreshing: a `refresh` after `leave` registers the node again.

**No keepalive setting.** A session sets no HTTP/2 keepalive. The call
timeout already replaces a dead connection: a call on it gives up after the
call timeout and runs again on a fresh connection, on the next member when
there are several. A keepalive would only notice a dead connection between
calls, and etcd's server does not allow that by default: its
`GRPCKeepAliveMinTime` (default 5 seconds) expects pings only while a call is
running. Measured through a relay with etcd-client 0.21.1 and
`with_keep_alive_while_idle`, on etcd 3.5.17 and 3.6.8: a client pinging an
idle connection every second had it ended after about 4 seconds, and one
pinging every 6 seconds, past the 5-second minimum, after about 24 seconds.
Its next call needed a new connection. On 3.5 etcd closed the connection; on
3.6 the client closed it after etcd told it to go away. A client with no
keepalive kept its one connection over the same 20 and 45 seconds.

**Signing in again.** When etcd refuses the token, a session with a login
signs in again on the same connection and retries that call, once per call.
A failed sign-in, or a second failure, is returned by `connect`, `refresh` or
`leave`, and the next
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
  the session signs in and carries on with no new `connect`. The first call
  after a restart can instead meet the old connection broken ("broken pipe")
  before etcd sees it, and then it reconnects, which signs in on the new
  connection. Either way the first `refresh` after the restart succeeds
  (`a_node_signs_in_again_after_etcd_restarts`).
- **`leave` right after a restart** succeeds on its first call: it signs in
  or reconnects, revokes, and the member key goes at once
  (`leave_after_a_restart_signs_in_and_removes_the_member_at_once`). A lease
  etcd no longer has counts as left, since its member key went with it, so
  a revoke whose answer was lost and that runs again does not report a
  failure. `run` calls `leave` once at shutdown.
- **etcd down for a moment.** `refresh` reports the keepalive that failed
  ("lease keepalive failed") and grants no new lease: only a keepalive that
  says the lease is gone does. When etcd is back, the node's member key is
  still on the lease it had (`a_failed_keepalive_keeps_the_lease_it_had`).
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
- **A member of a three-member etcd stops** (`etcd_three_members.rs`). Each
  test finds the leader first and picks members by role, and runs twice:
  with a login on a cluster with auth on, and with no login on a cluster
  with auth off, where etcd-client connects lazily and the first call is
  what finds a member down.
  - The node is given the leader's and a second member's endpoints, and the
    leader stops with `docker stop`, which lets etcd hand leadership over. No
    refresh fails: the next call moves to the second member and runs there.
    On 3.6, the sign-in there can be refused once with "leader changed"
    during the handover; the call's second round gets through. No token is
    refused: each move signs in afresh on the new member. Nodes that start
    during the outage connect to the second member. When the stopped member
    is back, the session stays on the second member; when that one stops, it
    moves back (`a_node_moves_to_another_member_when_its_member_stops`). A
    leader killed outright, with no handover, was not measured; it is nearer
    the hung leader below.
  - **A member that hangs** (it takes connections and answers nothing,
    tested with `docker pause` on a member that is not the leader) is left
    when a call to it runs past the call timeout. With a 1-second timeout,
    `refresh` moved to the next member and succeeded in about a second, and a
    node starting meanwhile connected in about a second
    (`a_hung_member_is_left_after_the_call_timeout`).
  - **A call cut short.** With a 5-second call timeout and a caller
    bounding `refresh` at 1 second, the call to the hung member is dropped;
    the next `refresh` starts on the next member and succeeds within 3
    seconds (`a_call_cut_short_moves_the_next_call_to_the_next_member`).
  - **A leader that hangs.** Until the others elect a new leader, etcd holds
    requests on every member: in a measurement, a request sent to another
    member just after the leader hung waited more than 3 seconds, and one
    sent 3.1 seconds after succeeded. No client gets such requests through,
    so a `refresh` can fail once. In the test, with a 1-second call timeout,
    refreshes once a second, each bounded at 3 seconds, lost at most one, and
    the node stayed in membership (`a_hung_leader_costs_at_most_one_refresh`).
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
- **A re-register that fails.** When the lease has lapsed (the keepalive
  says "lease not found"), `refresh` grants a new one and puts the member key
  under it. If that put fails, `refresh`
  returns the error, and the session stays on its old lease until a put
  succeeds. The next `refresh` that can write puts the key back
  (`a_refused_re_register_is_retried_until_the_member_key_is_back`). Before
  this, the session moved to the new lease first, so a failed put left it
  renewing a lease with no key while `refresh` returned `Ok`.
- **A member key deleted, moved or overwritten** (`member_key_repaired.rs`).
  A key deleted while its lease lives, moved by root to a lease of root's
  own (standing in for a late put), or overwritten with another value under
  the session's lease, is back under the session's lease with its value
  after the next `refresh`, and `re_registrations()` reads 1. Revoking the
  other lease afterwards leaves the key in place. Five refreshes where the
  key is right leave its `mod_revision` unchanged. A lapsed lease counts one
  re-write, not two. With a peer on the prefix, the cached members list the
  peer, and this node once, as the session holds it. A repair the role cannot
  write (the role made read-only) is an error naming "member re-register
  failed" and "permission denied"; the cached members keep the last
  snapshot, and the next `refresh` that can write puts the key back.
- **A connection that stops passing bytes** (`dead_connection.rs`). A test
  relay between the session and etcd stops passing bytes on the connections
  it holds without closing them, which is how a connection whose far end died
  looks; new connections still get through. With a 5-second lease, a
  1-second call timeout and a refresh each second, no refresh failed, with
  or without a login: the session reconnected, and an observer reading etcd
  directly every 200 ms never saw the member key missing or on another
  lease. With two endpoints whose first stops answering for good, the
  session moved to the second, and a node connecting meanwhile connected to
  the second. With 150 ms added to every chunk and a 2-second call timeout,
  ten refreshes kept the one connection. With a single endpoint answering
  nothing, `refresh` failed in at most 5 seconds (the worst case for one
  endpoint and a 1-second call timeout is 3.5), and the first refresh once it
  answered again succeeded.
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
