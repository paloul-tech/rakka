# A fan-in result table always fits: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A resolved fan-in group's result table always fits the 8,192-byte inline bound, so the awaiting call always gets a result (issue #269).

**Architecture:** `fan_in_result_table` (`crates/rakka-agent/src/fan_in.rs`) holds each outside value in a row to a stored (JSON-escaped) size, shows a result digest only when it is well formed, and marks a row it changed with `"truncated": true`. `try_resolve_fan_in` (`crates/rakka-agent/src/run.rs`) falls back to an outcome-only table instead of dropping the result. `record_workflow_result` (`run.rs`) refuses a malformed digest before recording anything.

**Tech Stack:** Rust 1.88, `serde_json`, the `rakka-agent` crate's unit and integration tests.

**Spec:** `docs/superpowers/specs/2026-12-20-fan-in-table-bound-design.md`

## Global Constraints

- No new durable field, enum variant or schema version.
- `workflow-tool` is at most **128** bytes and `terminal-reason` at most **64** bytes, both measured as JSON escapes them, cut between characters with `crate::run::bounded_escaped(value, max)`. The reason cap applies to delegation rows too.
- A digest is **well formed** when its value is lowercase hexadecimal (`0-9`, `a-f`) of exactly **32** characters for `AgentDigestAlgorithm::Fnv1a128` and **64** for `AgentDigestAlgorithm::Sha256`. In the table, any other digest shows as `null`.
- A row that had a value cut, or a digest left out, carries `"truncated": true`. Every other row has no `truncated` key and is byte for byte what it is today.
- The new refusal is `AgentRunError::WorkflowResultRefused { code: "workflow-result-digest-invalid", .. }`. It records nothing, it is not memoized (the existing `WorkflowResultRefused` path), and its message never echoes the digest's value.
- The terminal reason is still never refused over its wording.
- Strict lints: `cargo clippy --workspace --all-targets --all-features -- -D warnings`, `cargo fmt --all -- --check`, and a doc comment on every public item. Never add `-D warnings` to the doc build.
- Each commit ends with a `Co-Authored-By:` trailer for the model that wrote it.

## Review Focus

1. **Multi-byte characters at the cut point** (a tool id of `é`, a reason of `€`): the cut lands between characters, never panics, and stays within the cap. Test in Task 1.
2. **A digest stored by an older build that this build would refuse** (already on a workflow cell): the run still loads, and the table shows `null` with `"truncated": true`. Test in Task 1 (the cells are built directly).
3. **A malformed digest re-sent after a good result was recorded:** the recorded result never changes, whatever the reply. Inside the journal window the reply comes from the operation log, because the operation id is derived from the invocation, not the content. Test in Task 2.
4. **An upper-case digest of the right length** (a tool that prints hex in capitals): refused with the new code. Then the corrected resend applies. Test in Task 2.
5. **An empty digest value, or a digest whose length matches the other algorithm** (an `Fnv1a128` digest of 64 characters): not well formed. Test in Task 1.

Out of scope, by the spec: the delegation-result door. Its digest is the child task's accepted-result digest, which Rakka computes.

---

### Task 1: The result table always fits

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`: `impl AgentContentDigest` (~line 663), and the `digest_tests` module (~line 18009).
- Modify: `crates/rakka-agent/src/fan_in.rs:611-695`: `FAN_IN_TABLE_REASON_MAX_BYTES` and `fan_in_result_table`, and its test module (from line 701).
- Modify: `crates/rakka-agent/src/run.rs:3236-3277`: `try_resolve_fan_in`.

**Interfaces:**
- Produces: `impl AgentContentDigest { pub(crate) fn is_well_formed(&self) -> bool }` (task.rs). Task 2 uses it.
- Produces: `const FAN_IN_TABLE_TOOL_MAX_BYTES: usize = 128;` (fan_in.rs, private). `FAN_IN_TABLE_REASON_MAX_BYTES` stays `64` and is now an escaped size.
- Produces: `pub(crate) fn fan_in_outcome_table(cell: &AgentFanInCell) -> Value` (fan_in.rs). It returns `{"policy", "resolution", "truncated": true}`, with no `children` key.
- `pub fn fan_in_result_table(...) -> Value` keeps its signature.

- [ ] **Step 1: Write the failing tests**

In task.rs's `digest_tests` module:

```rust
#[test]
fn a_digest_is_well_formed_only_in_its_algorithms_hex_form() {
    let of = |algorithm, value: &str| AgentContentDigest { algorithm, value: value.to_string() };
    assert!(AgentContentDigest::sha256_of_bytes(b"x").is_well_formed());
    assert!(AgentContentDigest::of_bytes(b"x").is_well_formed());
    for malformed in [
        of(AgentDigestAlgorithm::Sha256, &"F".repeat(64)),
        of(AgentDigestAlgorithm::Sha256, &"f".repeat(63)),
        of(AgentDigestAlgorithm::Sha256, &"f".repeat(65)),
        of(AgentDigestAlgorithm::Sha256, &format!("{}g", "f".repeat(63))),
        of(AgentDigestAlgorithm::Sha256, ""),
        of(AgentDigestAlgorithm::Fnv1a128, &"f".repeat(64)),
        of(AgentDigestAlgorithm::Fnv1a128, &"é".repeat(16)),
    ] {
        assert!(!malformed.is_well_formed(), "{malformed}");
    }
}
```

In fan_in.rs's test module, add the fixture `fn workflow_group(policy: AgentFanInPolicy, status: AgentWorkflowTerminalStatus, tool: &str, reason: &str, digest: &AgentContentDigest) -> Group`. It builds `AGENT_RUN_MAX_FAN_IN_MEMBERS` members with the existing `workflow_cell(slot)`. Each member gets `record.workflow_tool = AgentWorkflowToolId::new(tool)` and `settle_started(false, ..)`, then `record_child_result` with the given status, `terminal_reason: Some(reason)` and `result_digest: Some(digest)`. The fixture then closes the group, sets `await_call`, and sets `resolution` from `evaluate`. Also add a helper `fn encoded_len(table: &Value) -> usize`. A first draft of this fixture is in `/private/tmp/claude-501/s/787038854570/scratchpad/fan-in-repro.diff`, if it is still there. Then add these tests:

```rust
#[test]
fn the_widest_table_fits_its_result() {
    let sha = AgentContentDigest::sha256_of_bytes(b"result");
    let widest = workflow_group(AgentFanInPolicy::Quorum { n: 16 },
        AgentWorkflowTerminalStatus::Cancelled, &"\"".repeat(256), &"\"".repeat(512), &sha);
    let table = fan_in_result_table(&widest.cell, &widest.delegations, &widest.workflow_invocations);
    // 7,928 bytes; within 19 of the worst any labels can make.
    assert!(encoded_len(&table) >= 7_900, "the test builds the worst shape");
    AgentTaskContent::inline(table).expect("the widest table fits");
    for (tool, reason) in [("\\".repeat(256), "\u{1}".repeat(512)), ("é".repeat(128), "€".repeat(170))] {
        let group = workflow_group(AgentFanInPolicy::All, AgentWorkflowTerminalStatus::Failed, &tool, &reason, &sha);
        let table = fan_in_result_table(&group.cell, &group.delegations, &group.workflow_invocations);
        AgentTaskContent::inline(table).expect("the table fits");
    }
}

#[test]
fn a_reported_digest_of_any_length_is_left_out_of_its_row() {
    let digest = AgentContentDigest { value: "f".repeat(64 * 1024), ..AgentContentDigest::sha256_of_bytes(b"result") };
    let group = workflow_group(AgentFanInPolicy::All, AgentWorkflowTerminalStatus::Completed, "refund-flow", "done", &digest);
    let table = fan_in_result_table(&group.cell, &group.delegations, &group.workflow_invocations);
    for row in table["children"].as_array().expect("rows") {
        assert_eq!(row["result-digest"], Value::Null);
        assert_eq!(row["truncated"], true);
    }
    AgentTaskContent::inline(table).expect("the table fits");
}
```

Add `fn a_cut_value_marks_its_row()`. It builds `workflow_group` with each case below and asserts on row 0:

| tool | reason | `workflow-tool` | `terminal-reason` | `truncated` key |
|---|---|---|---|---|
| `"a"*128` | `"r"*64` | `"a"*128` | `"r"*64` | absent |
| `"a"*129` | `"r"*64` | `"a"*128` | `"r"*64` | `true` |
| `"a"*128` | `"r"*65` | `"a"*128` | `"r"*64` | `true` |
| `"é"*100` | `"€"*30` | `"é"*64` | `"€"*21` | `true` |

It also asserts that a delegation row whose `terminal_reason` is `"\""*40` shows `"\""*32` and `"truncated": true`. Build that row with `make_group(AgentFanInPolicy::All, 1)` and set the cell's `result.terminal_reason` after `with_result`.

Add `fn an_ordinary_table_is_unchanged()`. Build `make_group(AgentFanInPolicy::All, 1)` with one `Completed` delegation, plus one workflow member: `workflow_cell(1)`, `"refund-flow"`, `Completed`, reason `Some("done")` and digest `sha256_of_bytes(b"result")`. Resolve it, then `assert_eq!` the table to a whole `serde_json::json!` literal: policy `"all"`, resolution `{"satisfied": true, "code": "all-settled"}`, and two rows in member order (the delegation id sorts first) with the exact keys the builder writes today and no `truncated` key.

Add `fn the_outcome_table_fits_for_every_policy_and_code()`. For each of `All`, `Any` and `Quorum { n: 16 }`, and for each of the five `resolution_code` constants plus no resolution, it checks four things about `fan_in_outcome_table(&cell)`:
- `AgentTaskContent::inline` accepts it;
- `["truncated"] == true`;
- `.get("children").is_none()`;
- it is under 128 encoded bytes.

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `cargo test -p rakka-agent --lib -- fan_in::tests:: task::digest_tests::a_digest_is_well_formed`
Expected: compile errors for `is_well_formed` and `fan_in_outcome_table`. With those two stubbed, `the_widest_table_fits_its_result` fails on "inline content is 14723 bytes" or more, and the digest test fails at its first `Value::Null` assertion.

- [ ] **Step 3: Implement**

- In `task.rs`, write `is_well_formed`, with a doc comment that says it is the one rule the table and `RecordWorkflowResult` share.
- In `fan_in.rs`, make three changes:
  - Replace the closure `bounded_reason` with a cut through `crate::run::bounded_escaped`. Each row tracks whether its tool, its reason or its digest changed. Insert `"truncated": true` only when one did.
  - Add `fan_in_outcome_table`.
  - Rewrite the doc of `FAN_IN_TABLE_REASON_MAX_BYTES` and of `fan_in_result_table` so they are true: the bound comes from the caps, the digest rule and `AGENT_RUN_MAX_FAN_IN_MEMBERS`, and the widest table is 7,947 bytes at the longest labels. Remove the claim that "the growth-reserve test measures exactly this shape".
- In `run.rs` `try_resolve_fan_in`, use `AgentTaskContent::inline(table).or_else(|_| AgentTaskContent::inline(fan_in_outcome_table(cell)))` and record on `Ok`. Delete the `debug_assert!(false, ..)`. Replace its comment with one that states the fallback, and that the final `Err` cannot occur because the outcome table is built from fixed vocabulary (see the test).

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `cargo test -p rakka-agent --lib -- fan_in:: task::digest_tests::a_digest_is_well_formed run::tests::`
Expected: all pass, including the existing `run::tests` growth-reserve test that records a fan-in table.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/src/fan_in.rs crates/rakka-agent/src/run.rs
git commit -m "A fan-in result table always fits its result (issue #269)"
```

---

### Task 2: A malformed workflow digest is refused, and the docs

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`: `record_workflow_result` (~line 9150), and the doc of the `RecordWorkflowResult` command's `result_digest` field (~line 12366).
- Test: `crates/rakka-agent/tests/workflow_tool.rs`.
- Modify: `docs/rakka-compatibility.md`, by adding an issue #269 entry after the issue #266 entry, and `CHANGELOG.md` (`## Unreleased`, `### Fixed`).

**Interfaces:**
- Consumes: `AgentContentDigest::is_well_formed(&self) -> bool` from Task 1.

- [ ] **Step 1: Write the failing test**

In `workflow_tool.rs`, split the existing helper `deliver_result` into `deliver_result_with_digest(fixture, invocation, child_run, status, digest: Option<AgentContentDigest>)`. Keep `deliver_result` as a call to it with today's digest. Then add:

```rust
/// A digest that is not its algorithm's hex form is refused, nothing is
/// recorded, and the corrected resend applies (issue #269).
#[tokio::test]
async fn a_malformed_digest_is_refused_and_a_corrected_resend_applies() {
    // set up as a_forged_result_is_refused_with_the_exact_codes does
    for digest in [
        AgentContentDigest { algorithm: AgentDigestAlgorithm::Sha256, value: "F".repeat(64) },
        AgentContentDigest { algorithm: AgentDigestAlgorithm::Sha256, value: "f".repeat(64 * 1024) },
    ] {
        let error = deliver_result_with_digest(&fixture, &invocation, child_workflow_run_id(&invocation),
            AgentWorkflowTerminalStatus::Completed, Some(digest)).await.expect_err("refused");
        assert_eq!(error.code(), "workflow-result-digest-invalid");
        assert!(error.to_string().len() < 512, "the message never echoes the value");
        assert!(committed_cell(&fixture).await.result.is_none(), "nothing was recorded");
    }
    let applied = deliver_result(&fixture, &invocation, child_workflow_run_id(&invocation),
        AgentWorkflowTerminalStatus::Completed).await.expect("the corrected resend applies");
    assert!(matches!(applied, rakka_agent::AgentRunEntityReply::Applied { .. }));
    // A malformed resend after the result landed never changes it.
    let _ = deliver_result_with_digest(&fixture, &invocation, child_workflow_run_id(&invocation),
        AgentWorkflowTerminalStatus::Failed,
        Some(AgentContentDigest { algorithm: AgentDigestAlgorithm::Sha256, value: "F".repeat(64) })).await;
    let recorded = committed_cell(&fixture).await.result.expect("the first result stands");
    assert_eq!(recorded.status, AgentWorkflowTerminalStatus::Completed);
    assert_eq!(recorded.result_digest, Some(AgentContentDigest::sha256_of_bytes(b"result")));
}
```

`committed_cell` reads the invocation's cell the way `a_re_driven_result_settles_without_a_second_transition` does (lines 658-707). Add it as a helper if no such helper exists.

- [ ] **Step 2: Run the test and confirm it fails**

Run: `cargo test -p rakka-agent --test workflow_tool -- a_malformed_digest`
Expected: FAIL at `expect_err("refused")`. Today the malformed result applies.

- [ ] **Step 3: Implement**

In `record_workflow_result`, after the `workflow-result-not-owned` check and before `if !cell.child_settled()`, refuse when `result_digest.as_ref().is_some_and(|digest| !digest.is_well_formed())`. Return `AgentRunError::WorkflowResultRefused { code: "workflow-result-digest-invalid", message }`. The message names the algorithm and the value's length, never the value. Then update the `result_digest` field docs on the command, in both the variant and `AgentRunEntityCommand::record_workflow_result`, to say what is refused.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `cargo test -p rakka-agent --test workflow_tool`
Expected: all pass.

- [ ] **Step 5: Write the docs**

Write the `docs/rakka-compatibility.md` entry. It follows the shape of the #266 entry (a bold one-line lead, then bullets) and says:
- Issue #269 ("a fan-in result table can pass its inline bound"): the await call always gets a result.
- It adds no durable field, enum variant or schema version.
- The table's caps and the `truncated` key, which is absent on a row that was not changed.
- A digest that is not well formed shows as `null` in the table, which covers digests an older build stored.
- The new code `workflow-result-digest-invalid`: what it refuses, that nothing is recorded, and that a corrected resend applies.
- The outcome-only fallback.
- Mixed builds: an older build still accepts a malformed digest and still builds the uncapped table.

Write one `CHANGELOG.md` bullet under `### Fixed`, in the shape of its neighbours, that names issue #269 and points to the compatibility entry.

- [ ] **Step 6: Check the whole crate**

Run: `cargo test -p rakka-agent --test product_doc_currency && cargo test -p rakka-agent --features otel --test compatibility_currency && cargo test -p rakka-agent`
Expected: all pass.

- [ ] **Step 7: Commit**

```bash
git add crates/rakka-agent/src/run.rs crates/rakka-agent/tests/workflow_tool.rs docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Refuse a malformed workflow result digest (issue #269)"
```
