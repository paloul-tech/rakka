# etcd discovery: login, TLS, and signing in again (issue #306)

Short design. Approved by the owner on 2026-12-24.

## Intent

rakka.host runs each environment as its own Rakka cluster, registered in etcd
under its own prefix. It wants many environments to share one etcd, each with a
login that can reach only its own prefix. Today `rakka_discovery_etcd::connect`
takes no login and no TLS (`Client::connect(&config.endpoints, None)`).

A login alone isn't enough. etcd stops accepting a token in several ordinary
situations. Once that happens, today's session fails every `refresh` for good,
and the node drops out of membership when its lease ends. The host
deliberately doesn't restart a node for losing etcd.

## Goals

- A username and password on `EtcdDiscoveryConfig`, and, behind a feature, TLS
  settings: a CA certificate, an optional client certificate and key, and an
  optional server name.
- A session that signs in again when etcd refuses its token. It retries the
  refused call once in the same `refresh` or `leave`, and reports a second
  failure as today.
- The password and the client key never appear in `Debug` output or in an
  error.
- Live tests against an etcd with authentication on, using a role limited to
  one prefix. They cover the host's five proofs and answer each case the host
  asked about.

## Non-goals

- Rotating the password while a session runs: a changed password needs a new
  `connect`.
- Running the live tests in CI. They stay gated, like the existing etcd test.
- Logging or metrics for sign-ins. `run` keeps tolerating refresh errors as
  today.
- Choosing a crypto provider other than ring.

## Approaches

1. **Stay on etcd-client 0.19 and handle re-authentication in the session
   (chosen).** The session classifies each etcd error. When the error means
   etcd won't accept the token, it calls `Client::refresh_token()` and retries
   the call once.
2. **Move to etcd-client 0.21 and use its built-in refresh**
   (`ConnectOptions::with_auto_token_refresh`). Rejected: it signs in again
   only on `Unauthenticated`, and misses "revision of auth store is old".
   etcd returns that error to every existing token whenever any user or role
   changes, which happens each time the host creates an environment.
3. **Move to 0.21 and add our own handling for the other errors.** Rejected:
   0.21's only gain is a choice of `aws-lc` for TLS, and the host uses ring.
   The host's own crate pins etcd-client 0.19, so moving would leave it
   linking two copies.

**As built: etcd-client moved to 0.21 after all.** The first live run under a
prefix-limited login found that 0.19 attaches no token to any Lease call: its
interceptor skips the `etcdserverpb.Lease` service. Grant and keepalive need no
permission, but revoking a lease with a key attached does, so etcd refused
`leave` with "user name is empty". 0.21.1 sends the token on Lease calls. That
makes approach 3's premise false, so the build follows approach 3. The session
still does its own sign-in handling; `with_auto_token_refresh` stays off. The
host links two etcd-client copies until it moves its own pin from 0.19.

0.19 already reads the first keepalive reply and fails `lease not found` for a
lapsed lease (`rpc/lease.rs`, `keep_alive`). So today's grant-and-re-register
path does notice a lapsed lease, and this change doesn't need 0.21 for that.

## The design, as decided

### Configuration

- `EtcdDiscoveryConfig::with_login(username, password)`.
  - `login_username() -> Option<&str>` returns the username.
  - No getter returns the password.
- With the crate feature `tls` (→ `etcd-client/tls`, which is ring):
  - `EtcdDiscoveryConfig::with_tls(EtcdTls)` sets the TLS settings.
  - `EtcdTls::new(ca_certificate_pem)` sets the CA certificate, with
    `with_client_identity(certificate_pem, key_pem)` and
    `with_domain_name(name)`.
  - Endpoints must be `https://`. That is etcd-client's rule.
- A hand-written `Debug` for `EtcdDiscoveryConfig` and `EtcdTls`.
  - It shows the username.
  - It shows that a password and a client key are set, never their value.
  - `Clone` stays: the host keeps the configuration in its own struct.
- The facade crate gains `discovery-etcd-tls = ["discovery-etcd",
  "rakka-discovery-etcd?/tls"]`. The host reaches this crate as
  `rakka::discovery_etcd`.
- etcd-client's own `ConnectOptions` derives `Debug` and prints the password.
  It is built inside `connect`, and never stored or printed.

### Signing in again

- Following etcd's own Go client (`shouldRefreshToken` in `clientv3`), a call
  signs in again on these errors:
  - `Unauthenticated` "etcdserver: invalid auth token" (it also accepts
    `Unauthenticated` with any message);
  - "etcdserver: revision of auth store is old";
  - "etcdserver: user name is empty".

  It matches on the status code, and on the message where etcd's code alone is
  ambiguous (`InvalidArgument`).
- This applies only when a login is configured. A session with no login never
  signs in again.
- Every etcd call the session makes signs in once and retries once:
  - in `refresh`: the keepalive, the lease grant, the member put, and the range;
  - in `leave`: the revoke.

  If the sign-in fails, or the retry fails, that error is returned. The retry
  goes through the same classification as before: a keepalive retried after a
  sign-in can still answer `lease not found`, which leads to the grant path.
- `connect` signs in through etcd-client's own connect. A wrong password fails
  `connect` with an error that doesn't contain it. etcd's message is
  "authentication failed, invalid user ID or password".

### Live tests

- Gated by `RAKKA_ETCD_TEST_DOCKER=1`.
  - The tests start their own etcd containers with `docker`.
  - The image comes from `RAKKA_ETCD_TEST_IMAGE`, default
    `quay.io/coreos/etcd:v3.5.17`. Run them once with
    `registry.k8s.io/etcd:3.6.8-0` too.
  - Each test uses its own containers and ports, and removes them at the end.
  - A test sets up authentication through etcd-client as root: users, a role
    with read and write on one prefix, and auth enabled.
- The host's proofs:
  1. A node with a prefix-limited login registers, renews, reads its peers and
     leaves.
  2. It can't read or write another prefix, and `connect` with another prefix
     fails.
  3. Its token stops being accepted, and it stays in membership. The same
     holds while users and roles are added.
  4. etcd restarts, and the node signs in and registers again without a
     restart of its own.
  5. A wrong password fails `connect`, and neither the error nor the
     configuration's `Debug` shows it.
- The host's other cases. The expected answers are below; the tests confirm
  them:
  - **Simple-token time to live.** etcd started with a short
    `--auth-token-ttl`.
    - *Expected:* a simple token's time restarts on each use. A node calling
      more often than the TTL never sees it expire. A node that pauses past it
      signs in again.
  - **Users and roles added.**
    - *Expected:* every existing token is refused "revision of auth store is
      old" on its next checked request, and the node signs in again.
  - **etcd restarts.**
    - *Expected:* simple tokens live only in a member's memory, so they are
      lost. The token is refused as invalid, and the node signs in again.
  - **JWT tokens** (`--auth-token=jwt,...`).
    - *Expected:* a JWT survives a restart. It expires at its own TTL whether
      or not it is used, and the node then signs in again.
  - **Three-member etcd, client moves to another member.**
    - *Expected:* simple tokens are assigned through raft, so every member
      knows them. The node keeps working after the member it used stops.
  - **Client certificate as the user** (`--client-cert-auth`, a client
    certificate whose common name is a user, no password).
    - *Expected:* there is no token, so nothing to renew. This needs the `tls`
      feature.
- What the role needs: grant, keepalive and revoke a lease, write the member
  key, and range the prefix. The tests show which of these need permissions
  beyond read and write on the prefix. The docs record the answer.

### Docs

- `docs/rakka-cluster-coordination-strategy.md`, or wherever the etcd
  provider is documented, gains:
  - the login and TLS settings, and the `tls` and `discovery-etcd-tls`
    features;
  - the sign-in rule;
  - each case's answer, as the tests found it;
  - the role a shared etcd needs.
- `CHANGELOG.md` gets an Added entry.
- The test file's header gives the commands, including both images.

## Left to the builder

- How the tests generate certificates and keys: a dev-dependency such as
  `rcgen`, or another way that needs no tools outside cargo and docker.
- How a test waits for etcd to come up and for a lease to lapse. Poll a
  condition; don't sleep a fixed time where a condition exists.
- The exact names of private helpers, and how the test harness is split into
  files.
- How `EtcdTls` keeps its PEM bytes, as long as `Debug` never prints the key.
