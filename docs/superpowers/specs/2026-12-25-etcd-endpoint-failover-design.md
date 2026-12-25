# etcd discovery: one member at a time, and the #306 follow-ups (issues #318, #319)

Owner picked approach B on 2026-12-25 ("dive in with B"), skipping further questions.

## Why

A node is given several etcd endpoints so it keeps working while a member is down. etcd-client 0.21
balances calls over every endpoint and keeps a stopped member in the set. A stopped member refuses
connections at once, so it is "ready" before a live member finishes its handshake, and a new client's
first call goes to it. As measured in #317's tests, a node that starts during an outage cannot connect
(10 of 10 failed), and a running node loses about half its refreshes. The host retries `connect`, but
each retry is a new client and loses the same race. The host bounds each `refresh` to about a third of
the lease (about 3 s), and the crate sets no timeout, so a member that hangs would hold every call
until the host gives up, and the crate would never learn to leave it.

## Approaches

- A. Spread over the members that answer: probe, build a balanced client from those, rebuild on a
  connection failure. Load spread; still reasons about etcd-client's balancer.
- **B. One member at a time (picked).** The client talks to one member; a connection failure or
  timeout moves it to the next and retries the call. No call goes to a member already found down.
- C. Documentation only (the state after #317).

## Design (B)

- The session holds one etcd-client `Client` built for a single endpoint, the index of that endpoint,
  and a cursor: the endpoint a reconnect tries next.
- `connect` tries the endpoints in the order given. With a login, etcd-client signs in while it
  connects, which proves the member answers. Without one, the first call does.
- Every etcd call runs under a call timeout. `EtcdDiscoveryConfig::with_call_timeout`; the default is
  2 seconds, etcdctl's dial timeout (5 s, etcdctl's command timeout, until the final review). A call that
  times out fails like a refused connection.
- A call that fails as **unreachable** reconnects and runs again. Unreachable means:
  - code Unavailable, which covers a refused connection and etcd's "no leader", "request timed out"
    and "leader changed";
  - code Unknown with "transport error", such as a broken pipe on the old connection after a restart;
  - code DeadlineExceeded or Cancelled;
  - the call timeout.
- Each reconnect moves the cursor before it awaits, so a reconnect that is cut short still moves on.
- A call goes round the endpoints at most twice, one reconnect to each per round, the current one
  last, with a 500 ms pause before the second round. `connect` goes round them the same way. With
  one endpoint, a reconnect rebuilds the connection to that endpoint. A reconnect with a login signs
  in on the new connection.
- Why two rounds (measured while building, three-member etcd):
  - On 3.6 only, when the leader stops (etcd hands leadership over on SIGTERM), a sign-in on the next
    member can wait about a second and then be refused with "etcdserver: leader changed"
    (Unavailable). With one round, the call then reached the stopped member and failed, about one
    refresh per stopped leader, so a rolling etcd restart would cost a refresh per member. A refresh
    300 ms later succeeded.
  - A paused (hung) leader: requests sent to the other members before they elect another hang
    beyond 3 s, until etcd's own timeout; a request sent at +3.1 s succeeded. No client gets those
    requests through, so a refresh can fail once while etcd elects a leader. The tests allow that
    one, and only for a hung leader.
- The #306 rule stays: a refused token signs in again on the same connection, once per call.
- **Cut short by the caller.** A flag is set while a call runs and cleared when it ends. A call that
  finds it set (the last call was dropped partway, as by the host's time budget) reconnects first.
  A false alarm moves the session to the next member, unchecked. A successful reconnect inside a
  call clears the flag, so a call dropped after it moved is not held against its new member.
- `leave` counts "requested lease not found" as success: with the lease gone, so is the member key.
  A revoke that was applied but whose answer was lost is then not reported as a failure.
- New public API: `EtcdDiscoverySession::reconnects()` and `endpoint()`;
  `EtcdDiscoveryConfig::with_call_timeout`, `call_timeout()`, `DEFAULT_CALL_TIMEOUT`.
- Retried calls are safe to repeat: grant (an extra lease expires), put (same key, value and lease),
  range, keepalive, and revoke (above).

## #319, as decided while building

1. `renew_lease` grants a new lease only when the keepalive says the lease is gone ("lease not
   found"); other errors are returned. The second keepalive nobody read is dropped.
2. "connect failed" errors walk the error's `source()` chain. `connect` checks that each TLS PEM holds
   a PEM block before etcd-client sees it. A transport error at connect is a configuration error, so it
   does not count as unreachable.
3. `run` keeps one `leave`. B reconnects inside the call, so a stale connection after a restart no
   longer fails it. The docs drop the advice to retry `leave`.
4. The MSRV job also checks `-p rakka-discovery-etcd --all-targets --all-features`.
5. The test gaps, 6. the port-retry message, 7. the two doc warnings, and 8. CONTRIBUTING, AGENTS and
   the facade rustdoc, as the issue lists them.

## Final review fixes

- `DEFAULT_CALL_TIMEOUT` lowered from 5 s to 2 s: with the default 10 s lease and a caller bound of a
  third of it, 5 s never let the session leave a hung member by itself.
- A successful reconnect inside a call clears the cut-short flag.
- `connect` checks that every listed endpoint parses, as etcd-client did, before it starts.
- The lapsed-lease rule matches etcd-client's error kind, not its message.
- Every three-member test also runs with no login on a cluster with auth off (the host's mode).
- The docs give how long a call can take, the two timing rules, and what a false alarm costs.
