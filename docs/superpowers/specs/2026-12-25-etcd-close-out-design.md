# etcd discovery close-out: a refresh that says Ok means the key is there (#309), and a dead connection is proven replaced (#311)

Short design. Issues: #309 and #311, both briefs from rakka.host, filed 2026-12-24.
Builds on #317 (login, TLS, signing in again) and #320 (one member at a time,
the call timeout). Main at `71fa3fa4`.

## Why

Both briefs ask for things the last two PRs did most of, without closing either:

- **#309.** Ask 1 is done. Since #317, `renew_lease` adopts a new lease only once
  the member key is on it, and `a_refused_re_register_is_retried_until_the_member_key_is_back`
  (`tests/etcd_login.rs`) holds it. Ask 2 is not. If the key disappears, or moves
  to another lease, while the session's own lease lives, every keepalive still
  succeeds and `refresh` answers `Ok(())`. Peers cannot see the node. The host
  works around it by looking for its own id after each refresh and calling
  `leave()`. Two ways it happens: someone deletes the key, or a put from a
  refresh the caller cut short lands late and moves the key to a lease nobody
  renews. That lease then lapses, and the key goes with it.
- **#311.** #320's call timeout meets asks 2 to 4. A call on a dead connection
  gives up after the call timeout and runs again on a fresh connection (with
  several endpoints, on the next member). No test drives the brief's exact
  failure: a connection that stops passing bytes without closing, while new
  connections still get through. Ask 1, a keepalive, is not built (see
  Approaches).

Closing both lets the host drop its re-register workaround (rakka.host#156)
and tells it which proofs hold.

## Goals

1. **A `refresh` that answers `Ok(())` means that the member read it just made
   found this node's key, under the session's lease, with the session's value.**
   If the read does not find that, `refresh` writes the key again under the
   session's lease before it answers. A failed write is an error.
2. **The repair is visible.** A new counter, `EtcdDiscoverySession::re_registrations()`,
   counts every time the session writes its key again after `connect`: after a
   lapsed lease (the existing grant-and-put path) and after this check. Debug
   prints it, beside `sign_ins` and `reconnects`.
3. **A healthy refresh costs nothing extra.** The range read already returns
   each key's lease and value, so the check adds no call when the key is right.
4. **#311's three proofs pass live**, through a test relay, on etcd 3.5.17 and 3.6.8:
   1. A relay stops passing bytes on the session's connection without closing
      it. New connections still go through. Every refresh still succeeds, and
      the member key never lapses.
   2. The same with two endpoints, where the first stops answering for good,
      both for a node already connected and for one that connects during it.
   3. An etcd that is slow, but within the call timeout, keeps its one
      connection: no reconnect.
5. **The docs say what holds and why there is no keepalive setting.**

## Non-goals

- Keepalive or connect-timeout settings on `EtcdDiscoveryConfig` (owner picked A).
- Revoking the orphan lease a late put leaves behind. It holds no key once the
  repair has run, and it lapses by itself.
- Detecting two live processes with the same node id. They would overwrite each
  other's key on every refresh. That is a misconfiguration the check does not
  make worse: today, the last writer silently wins.
- A watch on the member key. Repair waits for the next refresh.

## Anti-goals

- An extra etcd call on a refresh where the key is right.
- A refresh that answers Ok while the read just made shows the key missing.

## Approaches

For #311 (the owner picked A on 2026-12-25):

- **A. Prove and close (picked).** Prove the brief's proofs with the call timeout
  through a test relay, and explain in the docs why there is no keepalive setting.
- **B. A, plus keepalive settings, off by default**, with a warning. Rejected:
  etcd's server expects pings only while a call is running, and no more often
  than every 5 seconds. Its 3.5 configuration says so for `GRPCKeepAliveMinTime`
  (default 5 s): "Server expects client pings only when there is any active
  streams (PermitWithoutStream is set false)". Our calls are short, so the
  connection is idle nearly all the time. A keepalive while idle, which is what
  the brief asks for, would at etcd's defaults get the connection closed by the
  server. So the setting would do harm.
- **C. A keepalive on by default.** Rejected for the same reason.

For #309 there is one sensible way. The brief's ask 2 is to check the members
`refresh` has just read and write the key again if it is missing. Comparing the
lease and value as well catches the late put before its lease lapses. Returning
an error and leaving the repair to the caller is the brief's other allowed
answer. It would keep the host's workaround alive, and every caller would need
one.

## Design

**The check.** `range_members` already reads every key under the prefix. It
also reports this node's own key: absent, or present with its lease and value.
After `renew_lease` succeeds, `refresh` compares the key with what the session
would write: `kv.lease() == self.lease_id` and `kv.value() == self.value`.

- **Equal:** as today.
- **Otherwise:** `register(&mut self.etcd, &self.key, &self.value, self.lease_id)`.
  - On success, `re_registrations` goes up by one, and the cached members are the
    read list with this node's entry replaced by, or added as, the session's own
    node, decoded from `self.value`. There is no second read.
  - On failure, `refresh` returns `member re-register failed: …` and leaves the
    cache as it was, as a failed range read does today.

**Order against a late put.** A late put can land after the read. The next
refresh then finds the key under the other lease and puts it back. That lease is
fresh (it was just granted), so the key stays present the whole time.

**What an operator sees.** Deleting a running node's key no longer keeps the node
out: it is back within one refresh. This was never a supported way to remove a
node. Revoking its lease already brings it back through the lapsed-lease path.
To remove a node, stop it or call `leave()`.

**The relay** (test-only, in `tests/common`, tokio `net` + `io-util`, no new
dependency) listens on `127.0.0.1:0` and forwards each connection to the etcd
container. It has four modes, switchable while running:

- `Pass`;
- `FreezeExisting`: connections accepted so far stop forwarding in both
  directions, without closing; later connections forward;
- `FreezeAll`: accept, never forward, never close;
- `Delay(d)`: forward each chunk after `d`.

It counts accepted connections and connections the upstream closed.

**Tests** (gated on `RAKKA_ETCD_TEST_DOCKER=1`, as the other live tests):

- **#309** (`tests/member_key_repaired.rs`):
  - the key deleted while the lease lives is put back by the next refresh,
    under the session's lease, `re_registrations() == 1`, and `cached_members`
    lists the node;
  - the key moved to another lease (root puts it under a lease of its own,
    standing in for the late put) is put back under the session's lease, and
    stays after root revokes that other lease;
  - the key overwritten with another value is restored;
  - healthy refreshes write nothing: over several refreshes the key's
    `mod_revision` does not change and `re_registrations()` stays 0;
  - a lapsed lease counts one re-registration.
- **#311** (`tests/dead_connection.rs`), lease TTL short enough to run fast, call
  timeout 1 s:
  - **proof 1.** An observer reads the key straight from etcd, not through the
    relay, every 200 ms through the freeze, and it is always present under the
    same lease. Every refresh is Ok, `reconnects() >= 1`, and the relay accepted
    a second connection. Run without a login (the host's mode) and once with
    one (the reconnect signs in through the relay);
  - **proof 2.** Two endpoints, the first a relay switched to `FreezeAll`: after
    connect, and before connect. `endpoint()` is the second, and the key never
    lapses;
  - **proof 3.** `Delay` well under the call timeout: every refresh is Ok,
    `reconnects() == 0`, and the relay accepted exactly one connection.

**Measured during the build, not assumed.** Before the docs say so, a throwaway
probe measures, on both etcd images, whether a client with
`with_keep_alive(1 s, 1 s)` and `with_keep_alive_while_idle(true)` has its idle
connection closed by etcd (the relay counts the upstream close), against the same
client with no keepalive, whose connection stays open. If etcd does not close it,
the A/B choice rested on a wrong fact: stop and ask the owner.

**Docs.**
- `refresh`'s rustdoc and the crate doc state goal 1.
- `docs/rakka-cluster-coordination-strategy.md` gains:
  - the member-key check;
  - "A connection that goes dead", with what the tests measured;
  - why there is no keepalive setting, with the measured fact and the etcd
    versions.
- `CHANGELOG.md` Unreleased:
  - a Fixed entry for #309, marked **Behaviour change**: a deleted or moved
    member key is written back, and an operator cannot keep a running node out
    by deleting its key;
  - a line for #311.
- The PR closes #309 and #311. After the merge, rakka.host#156 is updated: the
  re-register check can go once the host pins past this. That update is posted
  on the owner's word.

## Left to the builder

- Names of the private helpers and of the relay's type.
- How `range_members` returns the own-key state.
- The test lease TTL and poll timings, within the goals above.

## As built (2026-12-25)

- **Correction to "Order against a late put"** (final review, Important 2).
  - The orphan lease was granted when the dropped refresh ran, not when its
    put lands. So the key stays present only if the next refresh comes before
    that lease runs out.
  - The reviewer measured a put held 5 s, with a 6 s lease and a refresh every
    4 s, on 3.5.17. The key was missing for about 2.5 s, then put back.
  - The docs say so. The repair itself holds.
- **Correction to "What an operator sees"** (final review, re-graded from
  Minor). `leave()` alone does not take a running node out: a `refresh` after
  it registers the node again. The docs say "call `leave` and stop
  refreshing".

- **The keepalive fact, measured.** Throwaway probe, not committed:
  etcd-client 0.21.1 through the test relay, one `get`, then idle, beside a
  client with no keepalive on its own relay. Results:
  - With `with_keep_alive(1 s, 1 s)` and `with_keep_alive_while_idle(true)`,
    the idle connection was ended after 4.04 s on both etcd 3.5.17 and 3.6.8.
  - At a 6 s interval, past etcd's 5 s `GRPCKeepAliveMinTime`, it was ended
    after 24.2 s (3.5.17) and 24.3 s (3.6.8).
  - On 3.5 etcd closed the TCP connection. On 3.6 the client closed it first,
    after etcd's go-away, and etcd's close followed.
  - Each time the pinging client's next call needed a new connection. The
    client with no keepalive kept its one connection (20 s and 45 s), and its
    next call reused it.
  - The probe went past the plan in two ways: a 6 s interval, and counting
    closes made by the client. Counting only closes made by etcd would have
    read 3.6 as "not closed".
- **`range_members`** reports the peers (every key but this node's, in key
  order), where this node's key sorts among them, and this node's key as
  read. `refresh` lists the session's own node at that place. `connect` lists
  the node as its read found it.
- **The peers test** overwrites the key's value rather than deleting it, so the
  read still holds the stale key. A list that kept that entry beside the
  session's own node would name this node twice. With a delete, "listed once"
  held trivially.
- **Every test was falsified:**
  - each part of the key comparison (lease, value, absent);
  - keeping the stale own entry among the peers;
  - not counting our own timeout as "cannot answer";
  - a 100 ms call timeout under the slow relay.

  Each made its tests fail.
