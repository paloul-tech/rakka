# etcd discovery login, TLS and signing in again: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `rakka-discovery-etcd` connects with a username and password, and,
behind a feature, over TLS. Its session signs in again when etcd refuses its
token, so a node stays in membership.

**Architecture:** `EtcdDiscoveryConfig` gains a login and TLS settings, with a
hand-written `Debug` that hides the secrets. `connect` passes them to
etcd-client 0.19's `ConnectOptions`. A private helper wraps every etcd call the
crate makes. On one of the three refusals etcd's own Go client signs in again
for, it calls `Client::refresh_token()` and runs the call once more. Live tests
start their own etcd containers with `docker`.

**Tech Stack:** Rust 1.88 MSRV, etcd-client 0.19 (no default features; `tls`
is ring), tokio, docker. Dev-dependency `rcgen` for certificates and JWT keys.

**Spec:** `docs/superpowers/specs/2026-12-24-etcd-login-tls-design.md`

## Global Constraints

- etcd-client stays at the workspace's `0.19`, `default-features = false`. The
  crate's new feature `tls = ["etcd-client/tls"]` is its only TLS switch. Add
  no `aws-lc` or `openssl` feature.
- The facade crate gains `discovery-etcd-tls = ["discovery-etcd",
  "rakka-discovery-etcd?/tls"]`.
- The password and the client key never appear in `Debug` output (`{:?}` and
  `{:#?}`), in an error, or in a panic message the crate writes.
  - `Debug` prints the literal `<redacted>` in their place.
  - No public getter returns either.
  - etcd-client's `ConnectOptions` (which derives `Debug` with the password) is
    built inside `connect` and never stored or printed.
- The sign-in refusals, by gRPC code number and exact message:
  - code `16` (`Unauthenticated`), any message;
  - any code with message `etcdserver: invalid auth token`;
  - code `3` (`InvalidArgument`) with message
    `etcdserver: revision of auth store is old`;
  - code `3` with message `etcdserver: user name is empty`.

  Nothing else signs in again. That includes `etcdserver: authentication
  failed, invalid user ID or password` and `etcdserver: permission denied`.
- Signing in again happens only when a login is configured.
- Each call signs in at most once and is retried at most once. A failed sign-in
  or a failed retry is returned.
- Live tests are gated by `RAKKA_ETCD_TEST_DOCKER=1`.
  - Without it, each test prints `skipping: set RAKKA_ETCD_TEST_DOCKER=1 to run
    this test` and returns, as `tests/etcd_discovery.rs` does.
  - The image comes from `RAKKA_ETCD_TEST_IMAGE`, default
    `quay.io/coreos/etcd:v3.5.17`.
  - Every live test also passes with `registry.k8s.io/etcd:3.6.8-0`.
- The existing gated test (`RAKKA_ETCD_TEST_ENDPOINTS`) keeps working unchanged.
- Every container a test starts is removed when the test ends, panics
  included: use a `Drop` guard running `docker rm -f`. A test picks its own host
  ports, so a `docker restart` keeps the address.
- Workspace lints: `missing_docs`, and clippy with `-D warnings`. Every new
  public item has a doc comment.
- Run tests per crate (`cargo test -p rakka-discovery-etcd ...`), never the
  one-shot workspace test.
- The MSRV check passes: `rustup run 1.88.0 cargo check -p rakka-discovery-etcd
  --all-targets --all-features`. `rcgen` and its dependencies must build on
  1.88.
- Never add `-D warnings` to the doc build. Never publish anything.

## Review Focus

1. **An administrator changes the node's password while it runs.** `refresh`
   returns an error, signs in once per call (no loop), never panics, and
   neither the old nor the new password appears in the error. Test in Task 3.
2. **`leave` right after etcd stopped accepting the token** (after a restart).
   The revoke signs in again, and the member key is gone at once, not when the
   lease runs out. Test in Task 3.
3. **etcd replaced by an empty member on the same address.** Auth is off and
   the old lease is gone. The session neither panics nor hangs, and a later
   `refresh` registers the node again. Test in Task 3.
4. **TLS settings with an `http://` endpoint, or an `https://` endpoint without
   TLS settings.** `connect` returns an error within 15 seconds and doesn't
   hang. Test in Task 5.
5. **A configuration printed through the facade re-export, with `{:?}` and
   `{:#?}`.** No secret appears in either form. Test in Task 1.

---

### Task 1: Login and TLS settings, with a `Debug` that hides them

**Files:**
- Modify: `crates/rakka-discovery-etcd/src/lib.rs` (config, `connect`, unit tests)
- Modify: `crates/rakka-discovery-etcd/Cargo.toml` (`[features] tls`)
- Modify: `crates/rakka/Cargo.toml` (`discovery-etcd-tls`)
- Test: `crates/rakka-discovery-etcd/src/lib.rs` `#[cfg(test)] mod tests`, and
  one facade test file `crates/rakka/tests/discovery_etcd_debug.rs`, gated
  `#![cfg(feature = "discovery-etcd")]`

**Interfaces:**
- Produces:
  - `EtcdDiscoveryConfig::with_login(self, username: impl Into<String>,
    password: impl Into<String>) -> Self`, `#[must_use]`.
  - `EtcdDiscoveryConfig::login_username(&self) -> Option<&str>`.
  - `#[cfg(feature = "tls")] pub struct EtcdTls` (`Clone`, hand-written
    `Debug`):
    - `EtcdTls::new(ca_certificate_pem: impl Into<Vec<u8>>) -> Self`;
    - `with_client_identity(self, certificate_pem: impl Into<Vec<u8>>,
      key_pem: impl Into<Vec<u8>>) -> Self`;
    - `with_domain_name(self, name: impl Into<String>) -> Self`.
  - `#[cfg(feature = "tls")] EtcdDiscoveryConfig::with_tls(self, tls: EtcdTls)
    -> Self`.
  - `connect` builds `ConnectOptions` with `with_user` when a login is set, and
    `with_tls` when TLS is set (tonic `TlsOptions`, `Certificate::from_pem`,
    `Identity::from_pem`, `domain_name`). With neither, it passes `None` as
    today.

- [ ] **Step 1: Write the failing unit tests** in `lib.rs`:

```rust
#[test]
fn debug_never_shows_the_password() {
    let config = EtcdDiscoveryConfig::new(["http://127.0.0.1:2379"])
        .with_login("env-a", "s3cret-pass");
    for printed in [format!("{config:?}"), format!("{config:#?}")] {
        assert!(printed.contains("env-a"), "{printed}");
        assert!(printed.contains("<redacted>"), "{printed}");
        assert!(!printed.contains("s3cret-pass"), "{printed}");
    }
}

#[test]
fn the_username_is_readable_and_a_clone_keeps_the_login() {
    let config = EtcdDiscoveryConfig::new(["http://127.0.0.1:2379"]);
    assert_eq!(config.login_username(), None);
    let config = config.with_login("env-a", "s3cret-pass");
    assert_eq!(config.clone().login_username(), Some("env-a"));
}

#[cfg(feature = "tls")]
#[test]
fn debug_never_shows_the_client_key() {
    let tls = EtcdTls::new(b"CA-PEM".to_vec())
        .with_client_identity(b"CERT-PEM".to_vec(), b"KEY-MATERIAL-XYZ".to_vec())
        .with_domain_name("etcd.local");
    let config = EtcdDiscoveryConfig::new(["https://127.0.0.1:2379"]).with_tls(tls.clone());
    for printed in [format!("{tls:?}"), format!("{config:#?}")] {
        assert!(printed.contains("<redacted>"), "{printed}");
        assert!(!printed.contains("KEY-MATERIAL-XYZ"), "{printed}");
    }
}
```

  Facade test, `crates/rakka/tests/discovery_etcd_debug.rs` (Review Focus 5):
  the same password assertion as `debug_never_shows_the_password`, through
  `rakka::discovery_etcd::EtcdDiscoveryConfig`.

- [ ] **Step 2: Run them and watch them fail**

  Run `cargo test -p rakka-discovery-etcd --all-features --lib`.
  Expected: they fail to compile, because `with_login` and `EtcdTls` don't
  exist yet.

- [ ] **Step 3: Implement the configuration and `connect`'s options**
  - Replace `#[derive(Debug)]` on `EtcdDiscoveryConfig` with a hand-written
    `Debug`. It shows every existing field, the username, `password:
    "<redacted>"`, and the TLS settings through `EtcdTls`'s own `Debug`.
  - `EtcdTls`'s `Debug` shows the CA and certificate as their byte length, the
    key as `<redacted>`, and the domain name.
  - Keep `Clone`.
  - Update the crate rustdoc's "Shape" section with one paragraph on the login
    and TLS.

- [ ] **Step 4: Run the tests and the feature checks**

```sh
cargo test -p rakka-discovery-etcd --all-features --lib
cargo test -p rakka-discovery-etcd --lib
cargo test -p rakka --features discovery-etcd --test discovery_etcd_debug
cargo check -p rakka --features discovery-etcd-tls
cargo clippy -p rakka-discovery-etcd --all-targets --all-features -- -D warnings
```

  Expected: all pass, and clippy is clean.

- [ ] **Step 5: Commit**: "etcd discovery takes a login and TLS settings, and
  hides both from Debug (issue #306)".

### Task 2: A docker harness, and the login proofs

**Files:**
- Create: `crates/rakka-discovery-etcd/tests/common/mod.rs`
- Create: `crates/rakka-discovery-etcd/tests/etcd_login.rs`
- Modify: `crates/rakka-discovery-etcd/Cargo.toml` (dev-dependencies, if the
  harness needs any beyond tokio and etcd-client)

**Interfaces:**
- Consumes: Task 1's `with_login`.
- Produces, in `tests/common/mod.rs` (later tasks extend it):
  - `pub fn docker_gate() -> bool`: true when `RAKKA_ETCD_TEST_DOCKER=1`.
    Otherwise it prints the skip line.
  - `pub fn image() -> String`: `RAKKA_ETCD_TEST_IMAGE`, or the 3.5.17 default.
  - `pub struct EtcdContainer`, which runs `docker rm -f` when dropped.
    - `pub fn start(extra_args: &[String]) -> EtcdContainer` picks a free host
      port, runs the image's `/usr/local/bin/etcd` with the client URL on that
      port, and blocks until etcd answers.
    - `pub fn endpoint(&self) -> String` returns `http://127.0.0.1:<port>`.
    - `pub fn restart(&self)`: `docker restart`, then wait until etcd serves.
    - `pub fn replace_with_empty(&mut self)`: remove the container, then start
      a fresh one on the same port.
  - `pub async fn enable_auth(container: &EtcdContainer) -> String` adds root
    with a generated password, grants it `root`, enables auth, and returns the
    root password.
  - `pub async fn add_prefix_login(container: &EtcdContainer, root_password:
    &str, user: &str, password: &str, prefix: &str)` adds the user and a role
    with `Permission::read_write(prefix).with_prefix()`, and grants the role.
  - `pub async fn root_client(container: &EtcdContainer, root_password: &str)
    -> etcd_client::Client`.
  - `pub async fn member_present(root: &mut etcd_client::Client, prefix: &str,
    node: &ClusterNode) -> bool`: an observer reads the member key.
  - `pub fn node(logical: &str) -> ClusterNode` and `pub fn unique_prefix(tag:
    &str) -> String`.

- [ ] **Step 1: Write the live tests** in `tests/etcd_login.rs`. Each starts
  with `if !common::docker_gate() { return; }`.
  - `a_prefix_limited_login_registers_renews_reads_peers_and_leaves` (proof 1):
    - auth on, login `env-a` limited to prefix P, lease TTL 5;
    - two nodes connect with that login and P;
    - `refresh` succeeds on both, and each sees the other;
    - the first `leave`s, and the observer finds its key gone at once;
    - the second `leave`s.
  - `a_prefix_limited_login_cannot_reach_another_prefix` (proof 2):
    - `connect` with `env-a` and prefix Q (not granted) returns `Err`;
    - a raw `etcd_client::Client` signed in as `env-a` gets an error whose
      text contains `permission denied` for both a prefix `get` on Q and a
      `put` under Q.
  - `a_wrong_password_fails_connect_without_showing_it` (proof 5):
    - `connect` with `env-a` and the password `wrong-pass-123` returns `Err`;
    - `format!("{error}")` and `format!("{error:?}")` don't contain
      `wrong-pass-123`;
    - nor does `format!("{config:?}")`.
- [ ] **Step 2: Run them**:
  `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test
  etcd_login -- --nocapture`. Expected: they pass. Task 1 already makes them
  pass; this task's code is the harness.
  - If proof 1 fails on a lease call (grant, keepalive, revoke) under a role
    with read and write on the prefix alone, that is the finding the docs
    need. Report it in the report file with the exact error, and keep the test
    asserting what the role does need.
- [ ] **Step 3: Falsify once.** Drop the `with_user` call from `connect`, then
  run the gated file. Expected: proof 1 fails on its first `connect`. Restore
  the call.
- [ ] **Step 4: Run without the gate** (`cargo test -p rakka-discovery-etcd
  --test etcd_login`). Expected: three passes, each printing the skip line.
- [ ] **Step 5: Run once with the 3.6 image**
  (`RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0`). Expected: pass. If the
  image's binary path or flags differ, the harness handles both.
- [ ] **Step 6: Commit**: "Live etcd tests: a prefix-limited login registers,
  stays inside its prefix, and a wrong password is never shown (issue #306)".

### Task 3: Sign in again when etcd refuses the token

**Files:**
- Modify: `crates/rakka-discovery-etcd/src/lib.rs`
- Create: `crates/rakka-discovery-etcd/tests/etcd_sign_in_again.rs`
- Modify: `crates/rakka-discovery-etcd/tests/common/mod.rs` (JWT keys, and a
  start with mounted files)
- Modify: `crates/rakka-discovery-etcd/Cargo.toml` (dev-dependency `rcgen =
  "0.14"`)

**Interfaces:**
- Consumes: Task 2's harness.
- Produces:
  - `fn refusal_needs_sign_in(code: i32, message: &str) -> bool`, private. It
    applies the rule in Global Constraints. Obtain `code` with
    `i32::from(status.code())`, which needs no direct tonic dependency.
  - `fn needs_sign_in(error: &etcd_client::Error) -> bool`, private: an
    `Error::GRpcStatus(status)` checked through `refusal_needs_sign_in`;
    anything else is false.
  - One private helper that every etcd call in `connect`, `refresh`
    (keepalive, grant, put, range) and `leave` (revoke) goes through.
    - It runs the call.
    - On `needs_sign_in` with a login configured, it calls
      `client.refresh_token()`, adds one to the session's count, and runs the
      call once more.
    - A failed sign-in returns that error.
    - The keepalive's `lease not found` keeps leading to grant and put, as
      today.
  - `pub fn sign_ins(&self) -> u64` on `EtcdDiscoverySession`: how many times
    this session has signed in again since `connect`. The tests use it to
    confirm the spec's expected answers.

- [ ] **Step 1: Write the failing unit test**:

```rust
#[test]
fn signs_in_again_only_for_the_refusals_etcd_names() {
    assert!(refusal_needs_sign_in(16, "etcdserver: invalid auth token"));
    assert!(refusal_needs_sign_in(16, "anything"));
    assert!(refusal_needs_sign_in(2, "etcdserver: invalid auth token"));
    assert!(refusal_needs_sign_in(3, "etcdserver: revision of auth store is old"));
    assert!(refusal_needs_sign_in(3, "etcdserver: user name is empty"));
    assert!(!refusal_needs_sign_in(3, "etcdserver: authentication failed, invalid user ID or password"));
    assert!(!refusal_needs_sign_in(7, "etcdserver: permission denied"));
    assert!(!refusal_needs_sign_in(14, "transport error"));
}
```

- [ ] **Step 2: Write the failing live tests** in
  `tests/etcd_sign_in_again.rs`. Every node uses a prefix-limited login,
  lease TTL 10, and calls `refresh` once a second unless a test says
  otherwise.
  - `a_node_stays_in_membership_while_users_and_roles_are_added` (proof 3):
    - three times over: root adds a user, a role and a grant;
    - after each, `refresh` returns `Ok`, the member is present, and
      `sign_ins()` has risen by exactly 1.
  - `a_node_signs_in_again_after_etcd_restarts` (proof 4):
    - `restart()`;
    - poll `refresh` until `Ok`, at most 30 seconds;
    - the member is present and `sign_ins() >= 1`, with no new `connect`.
  - `leave_after_a_restart_signs_in_and_removes_the_member_at_once` (Review
    Focus 2):
    - `restart()`, then `leave()` returns `Ok`;
    - the observer finds the key gone within 1 second.
  - `a_simple_token_lives_while_used_and_is_replaced_after_a_pause`:
    - etcd runs with `--auth-token-ttl=2`;
    - `refresh` every second for 6 seconds: all `Ok`, and `sign_ins() == 0`;
    - wait 5 seconds, then `refresh` returns `Ok` and `sign_ins() == 1`;
    - the member is present after each step.
  - `a_jwt_token_is_replaced_when_it_expires`:
    - etcd runs with `--auth-token=jwt,pub-key=<mounted>,priv-key=<mounted>,
      sign-method=ES256,ttl=3s`, with keys from `rcgen`;
    - `refresh` every second for 8 seconds: all `Ok`, `sign_ins() >= 1`, and
      the member is present throughout.
  - `a_jwt_token_survives_an_etcd_restart`:
    - the same flags with `ttl=300s`, so expiry can't race the restart;
    - `restart()`, then poll `refresh` until `Ok` (at most 30 seconds);
    - `sign_ins() == 0` and the member is present.
  - `a_changed_password_is_reported_without_showing_it` (Review Focus 1):
    - root changes `env-a`'s password from `first-pass-111` to
      `second-pass-222`;
    - the next two `refresh` calls return `Err`;
    - neither error, with `{}` or `{:?}`, contains either password.
  - `an_emptied_etcd_on_the_same_address_takes_the_node_back` (Review Focus 3):
    - `replace_with_empty()`;
    - poll `refresh` until `Ok`, at most 30 seconds, then the member is present.
      The observer is a client with no login, because auth is off.
- [ ] **Step 3: Run them and watch the right ones fail**
  `cargo test -p rakka-discovery-etcd --lib` fails to compile:
  `refusal_needs_sign_in` doesn't exist yet. For the live tests, add a
  `sign_ins()` that returns 0 first, so the file compiles, then run
  `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test
  etcd_sign_in_again`.
  - Expected to fail: users and roles added, restart, leave after restart,
    simple token after a pause, and JWT expiry. Changed password fails only on
    its message assertions, if at all.
  - Expected to pass: emptied etcd, and JWT surviving a restart.
  - Record which failed, with each failure's message, in the report.
- [ ] **Step 4: Implement** the two classifiers, the helper, the counter, and
  route every call through the helper.
- [ ] **Step 5: Run everything**, gated and ungated, and on the 3.6 image.
  Expected: all pass.
  - If a test's expected answer turns out false (a count, or JWT surviving a
    restart), don't bend the code to the spec. Change the assertion to what
    etcd does, and report it as a finding: the docs carry the real answer.
- [ ] **Step 6: Commit**: "The etcd session signs in again when etcd refuses
  its token, and retries the call once (issue #306)".

### Task 4: A three-member etcd

**Files:**
- Modify: `crates/rakka-discovery-etcd/tests/common/mod.rs` (`EtcdCluster`)
- Create: `crates/rakka-discovery-etcd/tests/etcd_three_members.rs`

**Interfaces:**
- Consumes: Task 3's `sign_ins()`, and Task 2's harness.
- Produces:
  - `pub struct EtcdCluster`: three containers on their own docker network,
    each with its own host client port. Dropping it removes the containers and
    the network.
  - `pub fn endpoints(&self) -> Vec<String>`.
  - `pub fn stop_member(&self, index: usize)`.

- [ ] **Step 1: Write the live test**
  `a_node_keeps_its_token_when_its_etcd_member_stops`:
  - auth on, prefix-limited login;
  - the node connects with members 0 and 1 only;
  - stop member 0;
  - poll `refresh` until `Ok`, at most 30 seconds;
  - the member is present (the observer reads through member 2), and
    `sign_ins() == 0`: tokens are assigned through raft, so member 1 knows it.
- [ ] **Step 2: Run it** on both images. Expected: pass.
  - If `sign_ins()` isn't 0, keep the test asserting what etcd does, and report
    it as a finding.
- [ ] **Step 3: Commit**: "Live etcd test: a node keeps its token when its
  member stops (issue #306)".

### Task 5: TLS, and a client certificate as the login

**Files:**
- Modify: `crates/rakka-discovery-etcd/tests/common/mod.rs` (certificates; TLS
  start; TLS root client)
- Create: `crates/rakka-discovery-etcd/tests/etcd_tls.rs` with
  `#![cfg(feature = "tls")]`

**Interfaces:**
- Consumes: Task 1's `EtcdTls`, Task 3's `sign_ins()`, and the harness.
- Produces, in the harness:
  - `pub struct TestCertificates { ca_pem, server_cert_pem, server_key_pem }`
    plus `pub fn client_identity(&self, common_name: &str) -> (Vec<u8>,
    Vec<u8>)`, all from `rcgen`. The server certificate is for `127.0.0.1` and
    `localhost`.
  - `EtcdContainer::start_tls(certs: &TestCertificates, client_cert_auth:
    bool)`.
  - The root client connects over TLS when the container is TLS.

- [ ] **Step 1: Write the live tests**:
  - `a_login_works_over_tls`:
    - TLS server, auth on, login `env-a`;
    - `with_tls(EtcdTls::new(ca))` with an `https://` endpoint;
    - the node registers, `refresh` returns `Ok`, it sees itself, and it
      `leave`s.
  - `a_client_certificate_name_is_the_login`:
    - the server runs with `--client-cert-auth`;
    - user `env-c` is added with no password
      (`UserAddOptions::new().with_no_pass()`) and limited to prefix P;
    - the node connects with no login, using
      `with_tls(EtcdTls::new(ca).with_client_identity(cert, key))` for common
      name `env-c`;
    - it registers, and `refresh` returns `Ok`;
    - `connect` with the same identity and prefix Q returns `Err`;
    - `restart()`, poll `refresh` until `Ok` (at most 30 seconds), and
      `sign_ins() == 0`.
  - `tls_settings_and_endpoint_schemes_that_disagree_fail_connect_in_time`
    (Review Focus 4). Both cases run under `tokio::time::timeout(15s)`, which
    must not elapse:
    - TLS settings with an `http://` endpoint: `connect` returns `Err`;
    - an `https://` endpoint with no TLS settings: `connect` returns `Err`.
- [ ] **Step 2: Run them**: `RAKKA_ETCD_TEST_DOCKER=1 cargo test -p
  rakka-discovery-etcd --features tls --test etcd_tls -- --nocapture`, on both
  images. Expected: pass.
  - A case that behaves differently (for example, `connect` succeeding with a
    mismatched scheme) is a finding. Report it; don't assert around it
    silently.
- [ ] **Step 3: Commit**: "Live etcd tests over TLS, and a client certificate
  as the login (issue #306)".

### Task 6: Docs, both images, validation

**Files:**
- Modify: `docs/rakka-cluster-coordination-strategy.md` (a new subsection after
  the external-arbiter provider bullet)
- Modify: `crates/rakka-discovery-etcd/src/lib.rs` (crate rustdoc)
- Modify: `docs/rakka-api-boundary-inventory.md` (the `rakka-discovery-etcd`
  row)
- Modify: `CHANGELOG.md` (`### Added` under Unreleased)
- Modify: `CLAUDE.md` (the gated-tests block: the new command, on both images)
- Modify: the header of each new test file (the commands)

**Interfaces:**
- Consumes: every earlier task's report, for the found answers.

- [ ] **Step 1: Write the docs.** The subsection "Login, TLS and signing in
  again" says:
  - the settings, and the `tls` and `discovery-etcd-tls` features;
  - the sign-in rule: the three refusals, one sign-in and one retry per call,
    and only with a login;
  - for each of the host's cases (restart, simple-token TTL, users and roles
    added, JWT, a member stopping, client certificate), the answer the tests
    found. Write it as fact only where a test holds it;
  - the role a shared etcd needs: what proof 1 needed, beyond read and write on
    the prefix;
  - that a changed password needs a new `connect`.
- [ ] **Step 2: Run every live test on both images**, and the ungated suite:

```sh
for image in quay.io/coreos/etcd:v3.5.17 registry.k8s.io/etcd:3.6.8-0; do
  RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=$image \
    cargo test -p rakka-discovery-etcd --all-features -- --nocapture
done
cargo test -p rakka-discovery-etcd
rustup run 1.88.0 cargo check -p rakka-discovery-etcd --all-targets --all-features
```

  Expected: all pass, and no container is left over (`docker ps -a --filter
  ancestor=<image>` shows none the tests started).
- [ ] **Step 3: Validate**: `scripts/validate.sh > <log> 2>&1; echo $?`
  (redirect; don't pipe). Expected: exit 0.
- [ ] **Step 4: Commit**: "Docs: etcd login, TLS, and what each case does
  (issue #306)".
