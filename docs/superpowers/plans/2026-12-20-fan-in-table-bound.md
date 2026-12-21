# A fan-in result table always fits: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A resolved fan-in group's result table always fits the 8,192-byte inline bound, so the awaiting call always gets a result (issue #269).

**Architecture:** `fan_in_result_table` (`crates/rakka-agent/src/fan_in.rs`) holds each outside value in a row to a stored (JSON-escaped) size, shows a result digest only when it is well formed, and marks a row it changed with `"truncated": true`. A new helper, `fan_in_result_content`, falls back to an outcome-only table, and `try_resolve_fan_in` (`crates/rakka-agent/src/run.rs`) uses it instead of dropping the result. `record_workflow_result` (`run.rs`) refuses a malformed digest before recording anything.

**Tech Stack:** Rust 1.88, `serde_json`, the `rakka-agent` crate's unit and integration tests.

**Spec:** `docs/superpowers/specs/2026-12-20-fan-in-table-bound-design.md`

## Global Constraints

- No new durable field, enum variant or schema version.
- `workflow-tool` is at most **128** bytes and `terminal-reason` at most **64** bytes, both measured as JSON escapes them, cut between characters with `crate::run::bounded_escaped(value, max)` (`pub(crate)`, run.rs:2783). The reason cap applies to delegation rows too.
- A digest is **well formed** when its value is lowercase hexadecimal (`0-9`, `a-f`) of exactly **32** characters for `AgentDigestAlgorithm::Fnv1a128` and **64** for `AgentDigestAlgorithm::Sha256`. In the table, any other digest shows as `null`, on both kinds of row.
- A row that had a value cut, or a digest left out, carries `"truncated": true`. Every other row has no `truncated` key and is byte for byte what it is today.
- The new refusal is `AgentRunError::WorkflowResultRefused { code: "workflow-result-digest-invalid", .. }`. It records nothing, it is not memoized (the existing `WorkflowResultRefused` path), and its message never echoes the digest's value.
- The terminal reason is still never refused over its wording.
- Strict lints: `cargo clippy --workspace --all-targets --all-features -- -D warnings`, `cargo fmt --all -- --check`, and a doc comment on every public item. Never add `-D warnings` to the doc build.
- Each commit ends with a `Co-Authored-By:` trailer for the model that wrote it.

## Review Focus

1. **Multi-byte characters at the cut point** (a tool id of `é`, a reason of `€`): the cut lands between characters, never panics, and stays within the cap. Test in Task 1.
2. **A digest stored by an older build that this build would refuse** (already on a workflow cell): the run still loads, and the table shows `null` with `"truncated": true`. Test in Task 1 (the cells are built directly).
3. **A malformed digest re-sent after a good result was recorded:** the recorded result never changes. Inside the journal window the reply comes from the operation log. Past it, the settled cell accepts the resend without recording anything (run.rs:9173). Test in Task 2, on both paths.
4. **An upper-case digest of the right length** (a tool that prints hex in capitals): refused with the new code. Then the corrected resend applies. Test in Task 2.
5. **An empty digest value, or a digest whose length matches the other algorithm** (an `Fnv1a128` digest of 64 characters): not well formed. Test in Task 1.

Out of scope, by the spec: the delegation-result door. Its digest is the child task's accepted-result digest, which Rakka computes.

---

### Task 1: The result table always fits

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`: `impl AgentContentDigest` (~line 663), and the `digest_tests` module (~line 18009).
- Modify: `crates/rakka-agent/src/fan_in.rs:611-695`: `FAN_IN_TABLE_REASON_MAX_BYTES` and `fan_in_result_table`, and the test module (from line 701).
- Modify: `crates/rakka-agent/src/run.rs:3236-3277`: `try_resolve_fan_in`. Also the comment on the fixture `fn workflow_tool` (~line 17883), which says the name is kept unescaped so the table "must stay inline-bounded". After this task the table holds itself to its bound, so reword the comment.

**Interfaces:**
- Produces: `impl AgentContentDigest { pub(crate) fn is_well_formed(&self) -> bool }` (task.rs). Task 2 uses it.
- Produces: `const FAN_IN_TABLE_TOOL_MAX_BYTES: usize = 128;` (fan_in.rs, private). `FAN_IN_TABLE_REASON_MAX_BYTES` stays `64` and is now an escaped size.
- Produces: `fn fan_in_outcome_table(cell: &AgentFanInCell) -> Value` (fan_in.rs, private). It returns `{"policy", "resolution", "truncated": true}`, built exactly as the full table builds those two keys, with no `children` key.
- Produces: `pub(crate) fn fan_in_result_content(cell: &AgentFanInCell, table: Value) -> Option<AgentTaskContent>` (fan_in.rs). It returns `AgentTaskContent::inline(table)`, or, if that is refused, `AgentTaskContent::inline(fan_in_outcome_table(cell))`. Its doc says the `None` case cannot occur, because the outcome table is built from fixed vocabulary.
- `pub fn fan_in_result_table(...) -> Value` keeps its signature.

- [ ] **Step 1: Write the tests**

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

In fan_in.rs's test module, add these imports: `crate::task::AgentTaskContent`, `crate::workflow_tool::AgentWorkflowChildResult` and `crate::definition::AgentWorkflowToolId`. Then add this fixture and helper:

```rust
/// Sixteen workflow members, each holding a result. A member that is not
/// `started` is a result that arrived before its start receipt (first writer
/// wins), so its row reads `unresolved` beside a status.
fn workflow_group(policy: AgentFanInPolicy, started: bool, status: AgentWorkflowTerminalStatus,
                  tool: &str, reason: &str, digest: &AgentContentDigest) -> Group {
    let mut group = Group {
        cell: AgentFanInCell::open(policy, AgentFanInMemberId::from(workflow_cell(0).0), 1,
                                   AgentTimestampMillis::new(1)),
        delegations: BTreeMap::new(),
        workflow_invocations: BTreeMap::new(),
    };
    for slot in 0..AGENT_RUN_MAX_FAN_IN_MEMBERS {
        let (invocation, mut cell) = workflow_cell(slot);
        cell.record.workflow_tool = AgentWorkflowToolId::new(tool).expect("the tool id is valid");
        if started {
            cell.settle_started(false, AgentTimestampMillis::new(2));
        }
        cell.record_child_result(AgentWorkflowChildResult {
            status, terminal_reason: Some(reason.to_string()), result_ref: None,
            result_digest: Some(digest.clone()), descendants_created: 0,
            recorded_at: AgentTimestampMillis::new(3),
        });
        group.cell.members.insert(AgentFanInMemberId::from(invocation.clone()));
        group.workflow_invocations.insert(invocation, cell);
    }
    group.cell.closed = true;
    group.cell.await_call = Some(crate::model::AgentToolCallId::new("await-1").expect("call id"));
    group.cell.resolution = evaluate(&group);
    group
}

fn encoded_len(table: &Value) -> usize {
    serde_json::to_vec(table).expect("the table encodes").len()
}
```

Then add these tests:

```rust
#[test]
fn the_widest_table_fits_its_result() {
    let sha = AgentContentDigest::sha256_of_bytes(b"result");
    let mut widest = workflow_group(AgentFanInPolicy::Quorum { n: 16 }, false,
        AgentWorkflowTerminalStatus::Cancelled, &"\"".repeat(256), &"\"".repeat(512), &sha);
    widest.cell.resolution = Some(AgentFanInResolution {
        satisfied: false, satisfied_by: Vec::new(),
        code: resolution_code::QUORUM_SATISFIED.to_string(), resolved_at: AgentTimestampMillis::new(9),
    });
    let table = fan_in_result_table(&widest.cell, &widest.delegations, &widest.workflow_invocations);
    assert_eq!(encoded_len(&table), 7_947, "every label and value at its longest");
    AgentTaskContent::inline(table).expect("the widest table fits");
    for (tool, reason) in [("\\".repeat(256), "\u{1}".repeat(512)), ("é".repeat(128), "€".repeat(170))] {
        let group = workflow_group(AgentFanInPolicy::All, true, AgentWorkflowTerminalStatus::Failed,
                                   &tool, &reason, &sha);
        let table = fan_in_result_table(&group.cell, &group.delegations, &group.workflow_invocations);
        AgentTaskContent::inline(table).expect("the table fits");
    }
}

#[test]
fn a_reported_digest_of_any_length_is_left_out_of_its_row() {
    let digest = AgentContentDigest { value: "f".repeat(64 * 1024), ..AgentContentDigest::sha256_of_bytes(b"result") };
    let group = workflow_group(AgentFanInPolicy::All, true, AgentWorkflowTerminalStatus::Completed,
                               "refund-flow", "done", &digest);
    let table = fan_in_result_table(&group.cell, &group.delegations, &group.workflow_invocations);
    for row in table["children"].as_array().expect("rows") {
        assert_eq!(row["result-digest"], Value::Null);
        assert_eq!(row["truncated"], true);
    }
    AgentTaskContent::inline(table).expect("the table fits");
}
```

Add `fn a_cut_value_marks_its_row()`. For each case below, it builds `workflow_group(AgentFanInPolicy::All, true, AgentWorkflowTerminalStatus::Completed, tool, reason, &AgentContentDigest::sha256_of_bytes(b"result"))` and asserts on row 0:

| tool | reason | `workflow-tool` | `terminal-reason` | `truncated` key |
|---|---|---|---|---|
| `"a"*128` | `"r"*64` | `"a"*128` | `"r"*64` | absent |
| `"a"*129` | `"r"*64` | `"a"*128` | `"r"*64` | `true` |
| `"a"*128` | `"r"*65` | `"a"*128` | `"r"*64` | `true` |
| `"é"*100` | `"€"*30` | `"é"*64` | `"€"*21` | `true` |

It also covers the delegation arm. It builds `make_group(AgentFanInPolicy::All, 2)`, and runs `child_created` and then `with_result(.., AgentTaskStatus::Completed)` on both members. It then edits each cell's `result`:
- the first member gets `terminal_reason: Some("\"".repeat(40))`, and its row must show `"\"".repeat(32)` and `"truncated": true`;
- the second gets `result_digest: Some(AgentContentDigest { algorithm: AgentDigestAlgorithm::Sha256, value: "F".repeat(64) })`, and its row must show `"result-digest": null` and `"truncated": true`.

Add `fn an_ordinary_table_is_unchanged()`. Build `make_group(AgentFanInPolicy::All, 1)` with one `Completed` delegation, plus one workflow member: `workflow_cell(1)`, started, tool `"refund-flow"`, `Completed`, reason `Some("done")` and digest `sha256_of_bytes(b"result")`. Resolve it with `evaluate`. Then `assert_eq!` the table to a whole `serde_json::json!` literal:
- policy `"all"`;
- resolution `{"satisfied": true, "code": "all-settled"}`;
- two rows in member order (the delegation id sorts first), with the exact keys the builder writes today and no `truncated` key.

Add `fn the_outcome_table_fits_for_every_policy_and_code()`. For each of `All`, `Any` and `Quorum { n: 16 }`, and for each of the five `resolution_code` constants plus no resolution, it checks four things about `fan_in_outcome_table(&cell)`:
- `AgentTaskContent::inline` accepts it;
- `["truncated"] == true`;
- `.get("children").is_none()`;
- it is under 128 encoded bytes.

Add `fn a_table_too_large_falls_back_to_its_outcome()`:
- Build a resolved `make_group(AgentFanInPolicy::All, 1)` with one `Completed` delegation, and let `full = fan_in_result_table(..)`.
- `fan_in_result_content(&group.cell, full.clone())` gives content whose inline value equals `full`.
- `fan_in_result_content(&group.cell, json!({"children": "x".repeat(9_000)}))` gives content whose inline value has the same `policy` and `resolution` as `full`. Its `resolution` is not `null`, it has `"truncated": true`, and it has no `children`.

- [ ] **Step 2: Run the tests, and see which fail**

First run `an_ordinary_table_is_unchanged` alone, before writing any implementation: `cargo test -p rakka-agent --lib -- fan_in::tests::an_ordinary_table_is_unchanged`. Stub `is_well_formed`, `fan_in_outcome_table` and `fan_in_result_content` with `todo!()` first, if the module needs them to compile. It must **pass** on today's builder, because it pins today's output. If it fails, fix the literal, not the builder.

Then run: `cargo test -p rakka-agent --lib -- fan_in::tests:: task::digest_tests::a_digest_is_well_formed`
Expected:
- `the_widest_table_fits_its_result` fails at the `7_947` assertion, with a table of about 14,800 bytes;
- the digest test fails at its first `Value::Null` assertion;
- `a_cut_value_marks_its_row` fails on the 129-byte tool;
- the stubbed functions' tests panic at `todo!()`.

- [ ] **Step 3: Implement**

- In `task.rs`, write `is_well_formed`, with a doc comment that says it is the one rule the table and `RecordWorkflowResult` share.
- In `fan_in.rs`, make four changes:
  - Replace the closure `bounded_reason` with cuts through `crate::run::bounded_escaped`. Each row tracks whether its tool, its reason or its digest changed. Insert `"truncated": true` only when one did.
  - Add `fan_in_outcome_table` and `fan_in_result_content`.
  - Rewrite the doc of `FAN_IN_TABLE_REASON_MAX_BYTES` and of `fan_in_result_table` so they are true: the bound comes from the caps, the digest rule and `AGENT_RUN_MAX_FAN_IN_MEMBERS`, and the widest table is 7,947 bytes (the widest test). Remove the claim that "the growth-reserve test measures exactly this shape".
- In `run.rs` `try_resolve_fan_in`, build the table as today. Then call `crate::fan_in::fan_in_result_content(run.loop_state.fan_in().expect(..), table)`, re-reading the group after `resolve_fan_in` so the fallback carries the resolution. Record the result on `Some`. Delete the `debug_assert!(false, ..)`, and replace its comment with one that states the fallback.
- Reword the fixture comment at run.rs ~17883 (see Files).

- [ ] **Step 4: Run the tests, lints and format check**

Run: `cargo test -p rakka-agent --lib -- fan_in:: task::digest_tests:: run::tests:: && cargo fmt --all -- --check && cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`
Expected: all pass, including the existing `run::tests` growth-reserve test that records a fan-in table.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/src/fan_in.rs crates/rakka-agent/src/run.rs
git commit -m "A fan-in result table always fits its result (issue #269)"
```

---

### Task 2: A malformed workflow digest is refused, and the docs

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`:
  - `record_workflow_result` (~line 9177);
  - the `RecordWorkflowResult` variant's doc, whose "Refusal codes:" list is at ~line 12462;
  - its `result_digest` field doc (~line 12506);
  - the doc of `AgentRunEntityCommand::record_workflow_result` (~line 12645).
- Test: `crates/rakka-agent/tests/workflow_tool.rs`.
- Modify: `docs/rakka-compatibility.md`, by adding an issue #269 entry after the issue #266 entry, and `CHANGELOG.md` (`## Unreleased`, `### Fixed`).

**Interfaces:**
- Consumes: `AgentContentDigest::is_well_formed(&self) -> bool` from Task 1.

- [ ] **Step 1: Write the tests**

In `workflow_tool.rs`, import `AgentContentDigest`, `AgentDigestAlgorithm`, `AgentOperationId` and `AgentOperationKind`, from wherever the file's other `rakka_agent` / `rakka_agent_workflow` imports come. Split the helper `deliver_result` (line 375) into `deliver_command(fixture, command: AgentRunEntityCommand)`, which recovers and applies, and `fn result_command(invocation, child_run, status, digest: Option<AgentContentDigest>) -> AgentRunEntityCommand`. Keep `deliver_result` as those two together, with today's digest. Add `committed_cell(fixture)`, which reads the invocation's cell the way `a_re_driven_result_settles_without_a_second_transition` does (lines 658-707). Then add:

```rust
/// A digest that is not its algorithm's hex form is refused while the child
/// has no result, nothing is recorded, and the corrected resend applies. A
/// resend after the result landed never changes it, whether it is answered
/// from the operation log or reaches the settled cell (issue #269).
#[tokio::test]
async fn a_malformed_digest_is_refused_and_a_corrected_resend_applies() {
    // set up as a_forged_result_is_refused_with_the_exact_codes does
    let malformed = || AgentContentDigest { algorithm: AgentDigestAlgorithm::Sha256, value: "F".repeat(64) };
    let child = child_workflow_run_id(&invocation);
    for digest in [malformed(), AgentContentDigest { value: "f".repeat(64 * 1024), ..malformed() }] {
        let error = deliver_command(&fixture, result_command(&invocation, child.clone(),
            AgentWorkflowTerminalStatus::Completed, Some(digest))).await.expect_err("refused");
        assert_eq!(error.code(), "workflow-result-digest-invalid");
        assert!(error.to_string().len() < 512, "the message never echoes the value");
        assert!(committed_cell(&fixture).await.result.is_none(), "nothing was recorded");
    }
    let applied = deliver_result(&fixture, &invocation, child.clone(),
        AgentWorkflowTerminalStatus::Completed).await.expect("the corrected resend applies");
    assert!(matches!(applied, rakka_agent::AgentRunEntityReply::Applied { .. }));

    // The same resend, answered from the operation log.
    let _ = deliver_command(&fixture, result_command(&invocation, child.clone(),
        AgentWorkflowTerminalStatus::Failed, Some(malformed()))).await;
    // And past the journal window: another operation id reaches the settled cell.
    let mut past_window = result_command(&invocation, child.clone(),
        AgentWorkflowTerminalStatus::Failed, Some(malformed()));
    if let AgentRunEntityCommand::RecordWorkflowResult { operation_id, .. } = &mut past_window {
        *operation_id = AgentOperationId::new(AgentOperationKind::WorkflowResult, [TENANT, "past-the-window"])
            .expect("the operation id derives");
    }
    deliver_command(&fixture, past_window).await.expect("a settled cell accepts the resend idempotently");

    let recorded = committed_cell(&fixture).await.result.expect("the first result stands");
    assert_eq!(recorded.status, AgentWorkflowTerminalStatus::Completed);
    assert_eq!(recorded.result_digest, Some(AgentContentDigest::sha256_of_bytes(b"result")));
}
```

- [ ] **Step 2: Run the test and confirm it fails**

Run: `cargo test -p rakka-agent --test workflow_tool -- a_malformed_digest`
Expected: FAIL at the first `expect_err("refused")`, because today the malformed result applies. Everything from the corrected resend onwards already holds today. It pins what must not change.

- [ ] **Step 3: Implement**

In `record_workflow_result`, make the check the **first statement inside `if !cell.child_settled()`** (~line 9225). That is after the four identity refusals and before anything is recorded. Refuse when `result_digest.as_ref().is_some_and(|digest| !digest.is_well_formed())` with `AgentRunError::WorkflowResultRefused { code: "workflow-result-digest-invalid", message }`. The message names the algorithm and the value's length, never the value. A settled cell keeps accepting a resend idempotently, as the function's doc promises (~line 9173).

Then update three docs:
- add the code to the variant's "Refusal codes:" list;
- say what is refused in the `result_digest` field doc;
- say what is refused in the doc of `AgentRunEntityCommand::record_workflow_result`.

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
  - What a refusal leaves: the invocation has no result. Its fan-in group stays unresolved, and a winding-down parent stays nonterminal (the relay paragraph of the command's doc, run.rs ~12470), until a result arrives with a well-formed digest or with none.
  - A resend after a result landed is still accepted and changes nothing.
- The outcome-only fallback.
- Mixed builds: an older build still accepts a malformed digest and still builds the uncapped table.

Write one `CHANGELOG.md` bullet under `### Fixed`, in the shape of its neighbours, that names issue #269 and points to the compatibility entry.

- [ ] **Step 6: Check the whole crate**

Run: `cargo test -p rakka-agent --test product_doc_currency && cargo test -p rakka-agent --features otel --test compatibility_currency && cargo test -p rakka-agent && cargo fmt --all -- --check && cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`
Expected: all pass.

- [ ] **Step 7: Commit**

```bash
git add crates/rakka-agent/src/run.rs crates/rakka-agent/tests/workflow_tool.rs docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Refuse a malformed workflow result digest (issue #269)"
```

The controller runs `scripts/validate.sh` on the finished branch.
