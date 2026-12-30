//! Repository hygiene checks for v1 release-candidate packaging.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

const PUBLISHABLE_CRATES: &[&str] = &[
    "rakka",
    "rakka-core",
    "rakka-persistence",
    "rakka-persistence-postgres",
    "rakka-remote",
    "rakka-cluster",
    "rakka-sharding",
    "rakka-sharding-postgres",
    "rakka-workflow",
    "rakka-stream",
    "rakka-process",
    "rakka-http",
    "rakka-grpc",
    "rakka-k8s",
    "rakka-testkit",
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("testkit manifest should live under crates/rakka-testkit")
        .to_path_buf()
}

fn read(relative: &str) -> String {
    fs::read_to_string(repo_root().join(relative))
        .unwrap_or_else(|error| panic!("failed to read {relative}: {error}"))
}

/// The newest released version in `CHANGELOG.md`: the `## X.Y.Z (date)`
/// heading right under `## Unreleased`.
fn changelog_version() -> String {
    let changelog = read("CHANGELOG.md");
    let mut headings = changelog.lines().filter(|line| line.starts_with("## "));
    assert_eq!(
        headings.next(),
        Some("## Unreleased"),
        "CHANGELOG.md opens with `## Unreleased`"
    );
    let released = headings
        .next()
        .expect("CHANGELOG.md has a heading under `## Unreleased`");
    released
        .strip_prefix("## ")
        .and_then(|rest| rest.split_once(" ("))
        .map(|(version, _)| version)
        .filter(|version| {
            let parts: Vec<&str> = version.split('.').collect();
            parts.len() == 3
                && parts
                    .iter()
                    .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_digit()))
        })
        .unwrap_or_else(|| {
            panic!("the heading under `## Unreleased` is no released version: {released}")
        })
        .to_string()
}

fn section_between<'a>(contents: &'a str, start: &str, end: &str) -> &'a str {
    let start_index = contents
        .find(start)
        .unwrap_or_else(|| panic!("missing section start {start:?}"));
    let remaining = &contents[start_index..];
    let end_index = remaining
        .find(end)
        .unwrap_or_else(|| panic!("missing section end {end:?}"));
    &remaining[..end_index]
}

#[test]
fn ci_uses_repository_validation_entrypoints() {
    let ci = read(".github/workflows/ci.yml");

    for expected in [
        "scripts/validate.sh",
        "scripts/package-check.sh",
        "dtolnay/rust-toolchain@",
        "RAKKA_POSTGRES_TEST_DSN",
        "RAKKA_K8S_RUN_LOCAL_CLUSTER",
        "workflow_dispatch",
    ] {
        assert!(ci.contains(expected), "CI missing {expected}");
    }
}

#[test]
fn msrv_references_stay_in_sync_with_workspace_manifest() {
    let manifest = read("Cargo.toml");
    let msrv = manifest
        .lines()
        .find_map(|line| {
            line.strip_prefix("rust-version = \"")
                .and_then(|rest| rest.strip_suffix('"'))
        })
        .expect("workspace manifest should declare rust-version");

    // Historical plan documents are point-in-time records and intentionally
    // excluded; everything here describes the current toolchain requirement.
    for (file, reference) in [
        (
            ".github/workflows/ci.yml",
            format!("dtolnay/rust-toolchain@{msrv}.0"),
        ),
        ("AGENTS.md", format!("MSRV is Rust `{msrv}`")),
        ("CLAUDE.md", format!("MSRV is Rust {msrv}")),
        (
            "docs/rakka-v1-release-packaging.md",
            format!("on Rust `{msrv}.0`"),
        ),
    ] {
        assert!(
            read(file).contains(&reference),
            "{file} should reference the workspace MSRV as {reference:?}"
        );
    }
}

#[test]
fn local_scripts_are_documented_and_executable() {
    for script in ["scripts/validate.sh", "scripts/package-check.sh"] {
        let path = repo_root().join(script);
        let contents = read(script);

        assert!(path.exists(), "missing {script}");
        assert!(
            contents.starts_with("#!/usr/bin/env sh"),
            "{script} missing shebang"
        );
        assert!(
            contents.contains("set -eu"),
            "{script} missing fail-fast shell mode"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let mode = fs::metadata(&path)
                .unwrap_or_else(|error| panic!("failed to stat {script}: {error}"))
                .permissions()
                .mode();
            assert_ne!(mode & 0o111, 0, "{script} should be executable");
        }
    }

    let readme = read("README.md");
    assert!(readme.contains("scripts/validate.sh"));
    assert!(readme.contains("scripts/package-check.sh"));

    let package_script = read("scripts/package-check.sh");
    assert!(
        !package_script.contains("cargo publish"),
        "package validation script must never publish crates"
    );
    assert!(
        package_script.contains("must never publish crates"),
        "package validation script should state the no-publish policy"
    );
    assert!(
        package_script.contains("--offline"),
        "package validation script must run cargo package offline"
    );
    assert!(
        package_script.contains("FULL_PACKAGE_CRATES"),
        "package validation script should make full-package crates explicit"
    );

    let release_docs = read("docs/rakka-v1-release-packaging.md");
    assert!(
        release_docs.contains("must always run `cargo package` in offline mode"),
        "release docs should state the offline package-check policy"
    );
    assert!(
        release_docs.contains("package-list checked offline"),
        "release docs should explain unpublished internal dependency handling"
    );
}

/// The publishable set is written in three places, and a crate outside it
/// carries a guard, so none is published by accident (issue #298).
#[test]
fn the_publishable_set_is_the_same_everywhere() {
    let expected: BTreeSet<String> = PUBLISHABLE_CRATES.iter().map(ToString::to_string).collect();

    let doc = read("docs/rakka-v1-release-packaging.md");
    let documented: BTreeSet<String> = section_between(
        &doc,
        "The publishable crate set is:",
        "Every other crate under `crates/`",
    )
    .lines()
    .filter_map(|line| line.strip_prefix("- `")?.strip_suffix('`'))
    .map(str::to_string)
    .collect();
    assert_eq!(documented, expected, "docs/rakka-v1-release-packaging.md");

    let script = read("scripts/package-check.sh");
    let checked: BTreeSet<String> = section_between(&script, "PUBLISHABLE_CRATES=\"", "\"\n\n")
        .lines()
        .filter(|line| line.starts_with("rakka"))
        .map(str::to_string)
        .collect();
    assert_eq!(checked, expected, "scripts/package-check.sh");

    // Cargo publishes a crate unless its manifest says otherwise.
    for entry in fs::read_dir(repo_root().join("crates")).expect("crates/ is readable") {
        let name = entry
            .expect("a directory entry is readable")
            .file_name()
            .into_string()
            .expect("a crate directory is UTF-8");
        let manifest = format!("crates/{name}/Cargo.toml");
        if !repo_root().join(&manifest).is_file() {
            continue;
        }
        let guarded = read(&manifest)
            .lines()
            .any(|line| line == "publish = false");
        assert_ne!(
            guarded,
            expected.contains(&name),
            "{manifest}: a crate is in the publishable set or sets publish = false, never both"
        );
    }
}

#[test]
fn publishable_crates_have_release_metadata_and_versioned_internal_deps() {
    for crate_name in PUBLISHABLE_CRATES {
        let manifest_path = format!("crates/{crate_name}/Cargo.toml");
        let manifest = read(&manifest_path);

        assert!(
            manifest.contains("description.workspace = true"),
            "{manifest_path} should inherit workspace description"
        );
        assert!(
            manifest.contains("license.workspace = true"),
            "{manifest_path} should inherit the workspace license"
        );
        assert!(
            repo_root()
                .join(format!("crates/{crate_name}/LICENSE"))
                .is_file(),
            "crates/{crate_name}/LICENSE should resolve to the root license so the packaged crate carries it"
        );

        let required = format!("version = \"{}\"", changelog_version());
        for line in manifest
            .lines()
            .filter(|line| line.contains("path = \"../rakka-"))
        {
            assert!(
                line.contains(&required),
                "{manifest_path} has an internal path dependency without the current version: {line}"
            );
        }
    }
}

#[test]
fn facade_prelude_is_curated() {
    let facade = read("crates/rakka/src/lib.rs");
    let prelude = section_between(&facade, "pub mod prelude", "/// Actor runtime primitives.");

    for expected in [
        "pub use rakka_core::{",
        "pub use rakka_persistence::{",
        "pub use rakka_sharding::facade::{",
        "ClusterSharding",
        "EntityTypeKey",
        "ShardedEntityRef",
        "pub use rakka_sharding::{",
        "EntityId",
        "EntityRef",
        "EntityType",
        "ShardingConfig",
        "ShardCoordinatorLease",
        "ShardCoordinatorStore",
        "pub use rakka_stream::{",
        "AckProtocol",
        "ActorSinkMessage",
        "ActorSourceMessage",
        "Flow",
        "RunnableStream",
        "Sink",
        "Source",
        "StreamRunError",
        "StreamSink",
        "StreamSource",
    ] {
        assert!(prelude.contains(expected), "prelude missing {expected}");
    }

    for internal in [
        "ShardCoordinator,",
        "ShardRegion",
        "LocalEntityRoute",
        "RemoteEntityRoute",
        "ClusterNodeRuntime",
        "RemoteEnvelope",
        "TcpRemoteTransport",
        "KubernetesDrainReport",
    ] {
        assert!(
            !prelude.contains(internal),
            "prelude should not expose foundation/adapter internals: {internal}"
        );
    }

    // The agent domain stays out of the prelude; the A2A adapter's service
    // types are its one feature-gated exception, and the inventory names them.
    for agent_crate in [
        "rakka_agent::",
        "rakka_agent_workflow::",
        "rakka_a2a::agents",
    ] {
        assert!(
            !prelude.contains(agent_crate),
            "prelude should not expose the agent domain: {agent_crate}"
        );
    }
    let api_inventory = read("docs/rakka-api-boundary-inventory.md");
    for a2a in [
        "RakkaA2AHandlerError",
        "RakkaA2ABuildError",
        "RakkaA2ARequestHandler",
        "RakkaA2AService",
        "RakkaA2AServiceBuilder",
        "RakkaA2ASettings",
    ] {
        assert!(
            prelude.contains(a2a),
            "the prelude no longer re-exports {a2a}; update docs/rakka-api-boundary-inventory.md"
        );
        assert!(
            api_inventory.contains(a2a),
            "docs/rakka-api-boundary-inventory.md does not list the prelude's {a2a}"
        );
    }
    assert!(api_inventory.contains("Facade"));
    assert!(api_inventory.contains("Foundation"));
    assert!(api_inventory.contains("Adapter"));
    assert!(api_inventory.contains("Test/support"));

    let migration = read("docs/rakka-akka-parity-migration-notes.md");
    assert!(migration.contains("Phase 0"));
    assert!(migration.contains("rakka::prelude"));
}

#[test]
fn examples_are_workspace_only_packages() {
    let examples_dir = repo_root().join("examples");
    let entries = fs::read_dir(&examples_dir)
        .unwrap_or_else(|error| panic!("failed to read examples dir: {error}"));

    let mut example_manifests = Vec::new();
    for entry in entries {
        let entry = entry.unwrap_or_else(|error| panic!("failed to read examples entry: {error}"));
        let path = entry.path().join("Cargo.toml");
        if path.exists() {
            example_manifests.push(path);
        }
    }

    assert!(
        !example_manifests.is_empty(),
        "expected at least one example manifest"
    );

    for manifest_path in example_manifests {
        let contents = fs::read_to_string(&manifest_path)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", manifest_path.display()));
        assert!(
            contents.contains("publish = false"),
            "{} should be excluded from publishing",
            manifest_path.display()
        );
    }
}

#[test]
fn release_docs_and_ignore_rules_are_present() {
    for required in [
        "CHANGELOG.md",
        "docs/rakka-v1-release-packaging.md",
        "docs/rakka-v1-release-candidate-review.md",
        "docs/rakka-v1-reliability-boundaries.md",
        "docs/rakka-v1-rolling-update-upgrade.md",
        "docs/rakka-v1-known-limitations-roadmap.md",
        "rust-toolchain.toml",
    ] {
        assert!(repo_root().join(required).exists(), "missing {required}");
    }

    let root_manifest = read("Cargo.toml");
    assert!(root_manifest.contains("rust-version = "));
    assert!(root_manifest.contains("license = \"MIT\""));
    assert!(root_manifest.contains("repository = \"https://github.com/paloul-tech/rakka\""));
    assert!(read("LICENSE").starts_with("MIT License"));
    assert!(root_manifest.contains("description = "));

    let release_docs = read("docs/rakka-v1-release-packaging.md");
    assert!(release_docs.contains("No Publishing Without Explicit Approval"));
    assert!(release_docs.contains("Release readiness is not permission to publish"));

    let readme = read("README.md");
    assert!(readme.contains("v1 release-candidate foundation"));
    assert!(readme.contains("docs/rakka-v1-release-candidate-review.md"));
    assert!(readme.contains("docs/rakka-v1-reliability-boundaries.md"));
    assert!(readme.contains("docs/rakka-v1-rolling-update-upgrade.md"));
    assert!(readme.contains("docs/rakka-v1-known-limitations-roadmap.md"));

    let gitignore = read(".gitignore");
    for ignored in ["/target/", ".idea/", "/.env", "/dist/", "*.crate"] {
        assert!(gitignore.contains(ignored), ".gitignore missing {ignored}");
    }
}

#[test]
fn implementation_plans_are_separated_from_product_docs() {
    for plan in [
        "rakka-akka-parity-implementation-plan.md",
        "rakka-phase-3-continuation-plan.md",
        "rakka-phase-4-continuation-plan.md",
        "rakka-phase-5-continuation-plan.md",
        "rakka-v1-implementation-plan.md",
        "rakka-v1-hardening-plan.md",
    ] {
        assert!(
            !repo_root().join("docs").join(plan).exists(),
            "{plan} should live under docs/plans, not docs/"
        );
        assert!(
            repo_root().join("docs/plans").join(plan).exists(),
            "{plan} should exist under docs/plans"
        );
    }

    let plan_index = read("docs/plans/README.md");
    assert!(plan_index.contains("historical and active implementation plans"));
    assert!(plan_index.contains("product docs in `docs/`"));

    let review = read("docs/rakka-v1-release-candidate-review.md");
    assert!(review.contains("Historical and active implementation plans live under `docs/plans/`"));
}

/// Every `crates/*` directory, which must also be the workspace's crate member
/// set.
fn workspace_crates() -> Vec<String> {
    let mut crates: Vec<String> = fs::read_dir(repo_root().join("crates"))
        .expect("crates/ is readable")
        .map(|entry| entry.expect("a directory entry is readable"))
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    crates.sort();
    let mut members: Vec<String> = read("Cargo.toml")
        .lines()
        .filter_map(|line| {
            // The last member of a TOML array may omit its trailing comma.
            let member = line.trim().trim_end_matches(',');
            member
                .strip_prefix("\"crates/")
                .and_then(|rest| rest.strip_suffix('"'))
                .map(str::to_string)
        })
        .collect();
    members.sort();
    assert_eq!(
        crates, members,
        "every crates/ directory must be a workspace member, and vice versa"
    );
    crates
}

#[test]
fn crate_inventories_name_every_workspace_crate() {
    let crates = workspace_crates();
    assert!(
        crates.len() > 1,
        "the crate scan found nothing, so nothing is checked"
    );
    for (document, start, end) in [
        (
            "docs/rakka-api-boundary-inventory.md",
            "## Crate Inventory",
            "## Prelude Inventory",
        ),
        (
            "docs/rakka-v1-api-review.md",
            "## Crate Map",
            "## Feature Boundaries",
        ),
    ] {
        let contents = read(document);
        let table = section_between(&contents, start, end);
        for name in &crates {
            assert!(
                table.contains(&format!("| `{name}` |")),
                "{document} has no crate row for `{name}`"
            );
        }
        for row in table.lines().filter(|line| line.starts_with("| `")) {
            let name = row
                .split('`')
                .nth(1)
                .expect("a crate row names its crate in backticks");
            assert!(
                crates.iter().any(|known| known == name),
                "{document} lists `{name}`, which is not a crate in crates/"
            );
        }
    }
}

/// Every relative link in a Markdown file, as `(link, resolved path)`.
fn relative_links(relative: &str) -> Vec<(String, PathBuf)> {
    let contents = read(relative);
    let directory = repo_root()
        .join(relative)
        .parent()
        .expect("a document has a parent directory")
        .to_path_buf();
    let mut links = Vec::new();
    for chunk in contents.split("](").skip(1) {
        let Some((target, _)) = chunk.split_once(')') else {
            continue;
        };
        let target = target.split_whitespace().next().unwrap_or("");
        let (path, _anchor) = target.split_once('#').unwrap_or((target, ""));
        if path.is_empty() || path.contains("://") || path.starts_with("mailto:") {
            continue;
        }
        links.push((target.to_string(), directory.join(path)));
    }
    links
}

#[test]
fn documentation_relative_links_resolve() {
    let mut documents = vec![
        "README.md".to_string(),
        "CONTRIBUTING.md".to_string(),
        "examples/README.md".to_string(),
    ];
    let mut docs: Vec<String> = fs::read_dir(repo_root().join("docs"))
        .expect("docs/ is readable")
        .map(|entry| entry.expect("a directory entry is readable").path())
        .filter(|path| path.extension().and_then(|extension| extension.to_str()) == Some("md"))
        .map(|path| format!("docs/{}", path.file_name().unwrap().to_string_lossy()))
        .collect();
    docs.sort();
    documents.extend(docs);

    let mut broken = Vec::new();
    let mut checked = 0;
    for document in &documents {
        for (link, resolved) in relative_links(document) {
            checked += 1;
            if !resolved.exists() {
                broken.push(format!("{document} -> {link}"));
            }
        }
    }
    assert!(
        checked > 0,
        "no relative link was found, so nothing was checked"
    );
    assert!(
        broken.is_empty(),
        "relative links that resolve to nothing:\n{}",
        broken.join("\n")
    );
}

#[test]
fn readme_links_the_agent_documentation_set() {
    let readme = read("README.md");
    for document in [
        "docs/rakka-agents.md",
        "docs/rakka-agent-recovery-scenarios.md",
        "docs/rakka-agent-fault-injection-matrix.md",
        "docs/rakka-agent-security-validation-matrix.md",
        "docs/rakka-agent-telemetry-validation-matrix.md",
        "docs/rakka-agent-observability-catalogue.md",
        "docs/rakka-agent-memory-writes-upgrade.md",
        "docs/plans/rakka-agent/",
    ] {
        assert!(
            readme.contains(document),
            "README should point at {document}"
        );
        if let Some(file) = document.strip_suffix(".md") {
            assert!(
                repo_root().join(format!("{file}.md")).is_file(),
                "{document} does not exist"
            );
        }
    }
}

#[test]
fn examples_index_names_every_example_package() {
    let index = read("examples/README.md");
    let mut checked = 0;
    for entry in fs::read_dir(repo_root().join("examples")).expect("examples/ is readable") {
        let directory = entry.expect("a directory entry is readable").path();
        if !directory.join("Cargo.toml").is_file() {
            continue;
        }
        let name = directory.file_name().unwrap().to_string_lossy();
        checked += 1;
        assert!(
            index.contains(&format!("| [`rakka-example-{name}`](")),
            "examples/README.md has no index row for rakka-example-{name}"
        );
    }
    assert!(
        checked > 0,
        "the example scan found nothing, so nothing is checked"
    );
}

/// Every decision in specification 21.3 carries a disposition, so none
/// reads as open after the code answered it (issue #72).
#[test]
fn every_decision_in_the_register_carries_a_disposition() {
    let spec = read("docs/plans/rakka-agent/spec.md");
    let section = section_between(
        &spec,
        "### 21.3 Decisions",
        "## 22. Initial Acceptance Statement",
    );
    let mut decisions: Vec<(u32, String)> = Vec::new();
    for line in section.lines() {
        let number = line
            .split_once(". **")
            .and_then(|(number, _)| number.parse::<u32>().ok());
        match number {
            Some(number) => decisions.push((number, line.to_string())),
            None => {
                if let Some((_, text)) = decisions.last_mut() {
                    text.push('\n');
                    text.push_str(line);
                }
            }
        }
    }
    let numbers: Vec<u32> = decisions.iter().map(|(number, _)| *number).collect();
    assert!(!numbers.is_empty(), "21.3 lists no decisions");
    assert_eq!(
        numbers,
        (1..=numbers.len() as u32).collect::<Vec<_>>(),
        "21.3 numbers its decisions consecutively from 1"
    );
    let open: Vec<u32> = decisions
        .iter()
        .filter(|(_, text)| !text.contains("*Disposition (M"))
        .map(|(number, _)| *number)
        .collect();
    assert!(open.is_empty(), "decisions without a disposition: {open:?}");
}

/// Every crate carries the changelog's newest version, and every internal
/// dependency requires it, so a version cut cannot leave one behind
/// (issue #72).
#[test]
fn every_crate_carries_the_changelog_version() {
    let version = changelog_version();
    let package = format!("version = \"{version}\"");
    let mut checked = 0;
    for entry in fs::read_dir(repo_root().join("crates")).expect("crates/ is readable") {
        let manifest = entry
            .expect("a directory entry is readable")
            .path()
            .join("Cargo.toml");
        if !manifest.is_file() {
            continue;
        }
        let contents = fs::read_to_string(&manifest).expect("the manifest is readable");
        let declared = contents
            .lines()
            .skip_while(|line| *line != "[package]")
            .find(|line| line.starts_with("version = "))
            .unwrap_or_else(|| panic!("{} declares no package version", manifest.display()));
        assert_eq!(declared, package, "{}", manifest.display());
        // A requirement that names a version names this one. A path-only
        // dev-dependency (`rakka-agent`'s on `rakka-agent-mcp`, which depends
        // back on it) names none, so a cut cannot leave it behind.
        for line in contents
            .lines()
            .filter(|line| line.contains("path = \"../rakka") && line.contains("version = "))
        {
            assert!(
                line.contains(&package),
                "{} requires another version of an internal crate: {line}",
                manifest.display()
            );
        }
        checked += 1;
    }
    assert!(checked > 0, "no crate manifest was checked");
}
