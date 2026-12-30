# Rakka V1 Release Packaging

This document defines the repeatable local and CI checks for a reviewable Rakka v1 release candidate. It does not publish crates or images; it keeps the repository ready for that decision.

## No Publishing Without Explicit Approval

Do not publish any Rakka crate, package, release artifact, container image, or generated bundle to a public or private registry from this repository unless the user gives explicit approval for that specific publishing action in the same conversation turn.

Validation commands such as `cargo package`, `cargo package --list`, and `scripts/package-check.sh` are allowed only as local packaging checks. They must not be replaced with `cargo publish`, registry upload commands, GitHub release publishing, image pushes, or any other public upload path without explicit user approval.

`scripts/package-check.sh` must always run `cargo package` in offline mode. If the local Cargo cache is missing dependencies or index metadata, the package check should fail locally rather than accessing crates.io.

This policy applies even when release-candidate docs, CI, or package metadata are being prepared. Release readiness is not permission to publish.

## Required Local Validation

Run these from the workspace root:

```sh
scripts/validate.sh
scripts/package-check.sh
```

`scripts/validate.sh` runs format, clippy, the full workspace test suite, minimal feature checks for stream and process crates, rustdoc, and the safe Kubernetes scenario dry run.

`scripts/package-check.sh` runs offline `cargo package --list` checks for publishable crates, verifies that `rakka-core` can be fully packaged without `--no-verify`, and confirms every example crate is excluded from publishing.

Crates with unpublished internal Rakka dependencies are package-list checked offline rather than fully packaged. Cargo full package generation for those crates requires resolving versioned internal dependencies from a registry, which is intentionally not allowed by this script.

## Required CI Jobs

Required CI jobs are safe for normal pull requests and pushes:

- `Required Validation`: calls `scripts/validate.sh` on stable Rust.
- `MSRV Check`: runs `cargo check --workspace --all-targets` on Rust `1.88.0`, from a cold build cache so a dependency that no longer builds there fails the job.
- `Offline Package Check`: calls `scripts/package-check.sh`.
- `Kubernetes Scenario Dry Run`: runs the Kubernetes scenario in dry-run mode without cluster access.

## Optional CI Jobs

Optional jobs are gated by `workflow_dispatch` inputs because they need external services or a mutable cluster:

- `PostgreSQL Integration`: runs the suites of `rakka-persistence-postgres`, `rakka-sharding-postgres`, `rakka-agent-postgres` and `rakka-agent-knowledge-graph-postgres`, and the PostgreSQL suites of `rakka-a2a` and `rakka-agent-workflow`, with `RAKKA_POSTGRES_TEST_DSN`. It also runs on every pull request and push.
- `Local Kubernetes Cluster`: runs the gated local-cluster contract test with `RAKKA_K8S_RUN_LOCAL_CLUSTER=1` and image variables supplied by the repository or operator.

## Publishable Crates

The publishable crate set is:

- `rakka`
- `rakka-core`
- `rakka-persistence`
- `rakka-persistence-postgres`
- `rakka-remote`
- `rakka-cluster`
- `rakka-sharding`
- `rakka-sharding-postgres`
- `rakka-workflow`
- `rakka-stream`
- `rakka-process`
- `rakka-http`
- `rakka-grpc`
- `rakka-k8s`
- `rakka-testkit`

Every other crate under `crates/` sets `publish = false` until it joins this list. `crates/rakka-testkit/tests/repository_hygiene.rs` checks that, and that this list and the one in `scripts/package-check.sh` name the same crates.

`rakka` is in the set, but some of its optional features name crates outside it, such as `agent-workflow`, `a2a` and `discovery-etcd`. A registry refuses a crate whose dependencies it does not hold, optional ones included, so `rakka` itself cannot be published until those crates are, or until those features leave it.

Examples are workspace packages for review and testing, but they must remain `publish = false`.

Internal crate dependencies use both `path` and `version`. The version is the newest release in `CHANGELOG.md`: every crate carries it, and every internal requirement that names a version names it, which `crates/rakka-testkit/tests/repository_hygiene.rs` checks. A path-only dev-dependency, such as `rakka-agent`'s on `rakka-agent-mcp`, names none. The local package script uses offline `--list` checks for crates that depend on other unpublished Rakka crates, then verifies `rakka-core` fully because it has no internal unpublished dependency.

## Cutting a Version

A version is cut in one pull request and tagged after it merges. Before 1.0, each cut takes the next minor version, `0.Y.0`.

1. On a branch, set every `crates/*/Cargo.toml` package version, and every internal `path` dependency's `version`, to the new version, and commit the updated `Cargo.lock` with them: CI fetches with `--locked`. The examples keep their own versions. Leave `DEFAULT_COMPILED_PLAN_RUNTIME_VERSION` and container image tags alone: they are contracts of their own, not the crate version.
2. In `CHANGELOG.md`, move everything under `## Unreleased` into a new `## 0.Y.0 (<date>)` section directly below it, and leave `## Unreleased` empty.
3. Run `scripts/validate.sh` and `scripts/package-check.sh`. Both must pass; the repository-hygiene suite fails on a crate or requirement left at the old version.
4. After the pull request merges, tag the merge commit: `git tag -a v0.Y.0 <merge commit> -m "Rakka 0.Y.0"`. Push the tag only on the owner's word.
5. Check every pull request that was open across the cut. One that adds a changelog entry merges it into the new release's section without a conflict, because the lines around it did not change; move such an entry under `## Unreleased`.

A tag publishes nothing to a registry; publishing stays under "No Publishing Without Explicit Approval" above.

## Release Profile Guidance

The workspace keeps normal Cargo debug and release profiles for now. Application images should build their own release binaries with:

```sh
cargo build --release --locked -p <application-package>
```

Operators should keep separate image tags for N and N+1 rolling updates, and should not reuse mutable tags for compatibility validation.

## Image Build Notes

Rakka does not ship a production application image in this repository. A Rakka node image used with `examples/kubernetes/rakka-node.yaml` must provide an application binary that exposes:

- internal Rakka TCP remoting on port `2552`
- public HTTP on port `8080`
- public gRPC on port `50051`
- readiness and liveness routes
- drain route
- Prometheus metrics route
- OpenTelemetry bridge route
- operational snapshot route
- remote-sharding scenario route used by the local-cluster example

Production-like images should run as a non-root user, bind only the required ports, inherit no unnecessary environment, and set process actor executable allowlists explicitly.

## Release Candidate Checklist

Before tagging a v1 release candidate:

1. Run `scripts/validate.sh`.
2. Run `scripts/package-check.sh`.
3. Run or explicitly defer PostgreSQL validation.
4. Run or explicitly defer local Kubernetes validation.
5. Review `CHANGELOG.md`.
6. Review README and docs links.
7. Confirm `rust-toolchain.toml` and workspace `rust-version` agree.

Actual `cargo publish` and image registry publishing remain out of scope for this slice.
