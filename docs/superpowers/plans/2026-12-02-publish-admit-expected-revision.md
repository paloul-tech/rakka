# Expected Revision and Provenance on `PublishDefinition` and `Admit` — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `PublishDefinition` and `Admit` can name the revision they expect and are refused on a mismatch. `Admit` can carry provenance, which the entity records. This closes issue #71 item 6.

**Architecture:** Every change is to the agent entity in `crates/rakka-agent/src/agent.rs`:
- two optional, serde-defaulted fields on two command variants;
- a new admission revision and an admission provenance on the durable state, surfaced on the outcome and the snapshot;
- two refusals checked inside the existing transitions.

There is no new type, no schema bump, and no change outside `rakka-agent` beyond callers gaining the fields.

**Tech Stack:** Rust 1.88 MSRV, serde / serde_json, tokio tests, `InMemoryDurableStateStore`.

**Spec:** `docs/superpowers/specs/2026-12-02-publish-admit-expected-revision-design.md` (approved 2026-12-02). Read it first; this plan argues from it.

## Global Constraints

- **Field names, exactly:**
  - `PublishDefinition.expected_revision: Option<AgentRevisionNumber>`;
  - `Admit.expected_admission_revision: Option<AgentRevisionNumber>`;
  - `Admit.provenance: Option<Box<AgentRevisionProvenance>>`.
  - All three carry `#[serde(default, skip_serializing_if = "Option::is_none")]`.
- **State fields:**
  - `AgentEntityState.admission_revision: AgentRevisionNumber`, `#[serde(default = "initial_revision")]`;
  - `AgentEntityState.admission_provenance: Option<Box<AgentRevisionProvenance>>`, `#[serde(default)]`;
  - `AgentEntityOutcome.admission_revision` and `AgentEntitySnapshot.admission_revision`, both `#[serde(default = "initial_revision")]`.
  - `initial_revision` is a private `fn() -> AgentRevisionNumber` returning `AgentRevisionNumber::INITIAL`, because the type has no `Default`.
- **Codes:**
  - `AgentEntityError::StaleDefinitionRevision { expected, current }` is the new code **`stale-definition-revision`**;
  - `AgentEntityError::StaleAdmissionStateRevision { expected, current }` reuses **`stale-admission-revision`**.
- `CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION` stays 1. `rakka-a2a`'s management extension is untouched.
- Every public item has a doc comment. `cargo clippy ... -D warnings` must pass under both Homebrew's toolchain and rustup's 1.100.0:
  `T=$(rustup run 1.100.0 rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy --workspace --all-targets --all-features -- -D warnings`.
- Run `cargo clean` between tasks (disk pressure; owner's standing rule), never while a cargo command of a subagent or reviewer may be live.
- Never pipe `scripts/validate.sh` into `tail`. Use `scripts/validate.sh > <scratchpad>/validate.log 2>&1; echo "VALIDATE_EXIT=$?"`.

## Review Focus

1. **A re-drive of an applied `PublishDefinition` whose expectation has since gone stale** must answer `Duplicate` with its original outcome, never `stale-definition-revision`. Pinned in Task 1.
2. **A terminated agent sent a publish with a stale expectation** answers `agent-terminated`, because the terminal check precedes the transition. Pinned in Task 1.
3. **Any refused `Admit` leaves the admission revision and provenance as they were.** That covers a stale decision, a failed `verify`, and a stale expectation. Pinned in Task 2.
4. **An `Admit` whose expectation matches but whose decision names a stale definition revision** answers the decision's refusal (the existing message), not the expectation's. Pinned in Task 2.
5. **A `Retract` refused for an over-long reason** does not advance the admission revision. Pinned in Task 2.

---

### Task 1: The definition fence on `PublishDefinition`

**Files:**
- Modify: `crates/rakka-agent/src/agent.rs`:
  - the `PublishDefinition` variant (~:504);
  - the `apply_unboxed` match arm (~:839);
  - `publish_definition` (~:938);
  - `AgentEntityError`, with its `code` and `Display` (~:1445-1560).
- Create: `crates/rakka-agent/tests/publish_admit_fences.rs`.
- Modify, adding `expected_revision: None` at each construction site:
  - `crates/rakka-agent/tests/agent_entity.rs:511,536,571`;
  - `autonomy_admission.rs:251,323`;
  - `communal_read_grant.rs:204`;
  - `conversation_protocol.rs:1294`;
  - `conversation_turns.rs:244`;
  - `wait_invalidation.rs:728`.
- Modify: `examples/durable-agent-acceptance/src/flow.rs:842`, adding `expected_revision: Some(AgentRevisionNumber::INITIAL)`. The auditor is still on its first definition there.

**Interfaces:**
- Produces, used by Task 2:
  - `interactive_decision(definition_revision: u64, settings_revision: u64, created_at: u64) -> AutonomyAdmissionDecision`, defined in Step 1;
  - the test file's helpers `scope()`, `provenance(at: u64)`, `definition(description: &str) -> AgentDefinition`, `op(discriminator: &str) -> AgentOperationId` (kind `Command`) and `instantiated(store: &Store) -> AgentEntityStore<Store>`;
  - `load(store: &Store) -> AgentEntityState`, which wraps `load_agent_entity_state(store, &scope(), &AgentSchemaPolicy::default())`;
  - `type Store = InMemoryDurableStateStore<AgentEntityState>`;
  - the consts `PUBLISH_DEFINITION_BEFORE` and `ADMIT_BEFORE`.
- Model the helpers on `tests/agent_entity.rs:31-89`. `instantiated` applies `Instantiate` with `AgentSettings::default()` and `provenance(1)`.

- [ ] **Step 1: Capture the pre-change bytes, before any code changes.**
  - In the new file, add the helpers and a temporary test, `capture_pre_change_bytes`. It prints `serde_json::to_string` of two commands at today's shape:
    - `PublishDefinition { operation_id: op("publish-golden"), definition: Box::new(definition("golden")), provenance: Box::new(provenance(2)) }`;
    - `Admit { operation_id: op("admit-golden"), decision: Box::new(interactive_decision(1, 1, 3)) }`.
  - `interactive_decision(definition_revision, settings_revision, created_at)` builds `AutonomyAdmissionDecision::new([AgentOperationClass::Interactive].into(), ...)` with:
    - `definition("golden").envelope`;
    - `AgentAdmissionEvaluator::Service("admission-policy".into())`;
    - an empty `verified` set;
    - `AgentTimestampMillis::new(created_at)`.
  - Run `cargo test -p rakka-agent --test publish_admit_fences capture_pre_change_bytes -- --nocapture`.
  - Paste the two strings as `const PUBLISH_DEFINITION_BEFORE: &str = r#"..."#;` and `const ADMIT_BEFORE: &str = r#"..."#;`, then delete the temporary test.
  - Commit the file alone, with the message "Capture the agent commands' bytes before issue #71 item 6". That commit is the evidence the literals predate the change.

- [ ] **Step 2: Write the failing tests:**
  - `a_publish_expecting_the_current_definition_revision_applies`. After `instantiated`, publish with `Some(INITIAL)` answers `Applied` with `outcome.definition_revision == AgentRevisionNumber::new(2)`.
  - `a_publish_expecting_a_stale_definition_revision_is_refused_and_writes_nothing`:
    1. Publish A with `Some(INITIAL)` applies.
    2. Publish B under `op("publish-b")` with `Some(INITIAL)` is `Err`:
       - `code() == "stale-definition-revision"`;
       - `to_string()` contains `"expected definition revision 1 but revision 2 is current"`;
       - `load(&store).definition().revision() == 2`;
       - `load(&store).applied_operations().outcome(&op("publish-b")).is_none()`.
    3. B again under the same op with `Some(new(2))` applies, at revision 3.
  - `a_publish_without_an_expectation_applies_unchecked`. Two publishes with `None` both apply, ending at definition revision 3.
  - `a_replayed_publish_answers_its_original_outcome_after_its_expectation_went_stale` (Review Focus 1):
    1. Publish A (`Some(1)`) applies at revision 2.
    2. Publish B (`Some(2)`) applies at revision 3.
    3. Re-applying A's exact command returns `Ok(AgentEntityReply::Duplicate { outcome })` with `outcome.definition_revision == 2`.
  - `a_terminated_agent_refuses_a_stale_publish_as_terminated` (Review Focus 2). After `Terminate { expected_lifecycle_revision: INITIAL, .. }`, a publish with `Some(new(9))` errs with code `agent-terminated`.
  - `a_publish_without_an_expectation_keeps_its_pre_change_bytes`:
    - the step 1 command with `expected_revision: None` serializes to exactly `PUBLISH_DEFINITION_BEFORE`;
    - `serde_json::from_str::<AgentEntityCommand>(PUBLISH_DEFINITION_BEFORE)` equals that command;
    - with `Some(new(4))`, it round-trips and its JSON contains `"expected_revision":4`.

- [ ] **Step 3: Run them and see them fail.** Run `cargo test -p rakka-agent --test publish_admit_fences`. Expected: a compile error, because `PublishDefinition` has no field `expected_revision`.

- [ ] **Step 4: Implement.**
  - Add the field, with a doc comment: "Definition revision the caller believes is current. A mismatch is rejected rather than published over a revision the caller never saw. `None` publishes unchecked, as before issue #71 item 6."
  - Thread it through `apply_unboxed` into `publish_definition(operation_id, definition, provenance, expected_revision)`.
  - Inside the `mutate` closure, before `succeed`, compare against `state.definition.revision()`.
  - Add `StaleDefinitionRevision { expected, current }`, with documented fields, code `stale-definition-revision`, and Display `"the definition publication expected definition revision {expected} but revision {current} is current"`.
  - Update the nine construction sites and the example.

- [ ] **Step 5: Run the tests and see them pass.**
  - Run `cargo test -p rakka-agent --test publish_admit_fences`: expect PASS.
  - Run the touched files: `cargo test -p rakka-agent --test agent_entity --test autonomy_admission --test communal_read_grant --test conversation_protocol --test conversation_turns --test wait_invalidation`.
  - Run `cargo build -p rakka-example-durable-agent-acceptance`. Both must PASS or build.
  - Run `cargo fmt --all -- --check`, and clippy under both toolchains (Global Constraints).

- [ ] **Step 6: Commit.** Message: "Fence PublishDefinition on an expected definition revision (issue #71 item 6)".

---

### Task 2: The admission revision, `Admit`'s fence and its provenance

**Files:**
- Modify: `crates/rakka-agent/src/agent.rs`:
  - `AgentEntityState`, `new`, the accessors, `outcome()` and `snapshot()` (~:264-445);
  - `AgentEntityOutcome` (~:231) and `AgentEntitySnapshot` (~:457);
  - the `Admit` variant (~:533) and its match arm;
  - `admit` (~:963) and `retract` (~:1002);
  - `AgentEntityError`.
- Modify:
  - `crates/rakka-agent/tests/autonomy_admission.rs:128,528`, adding `expected_admission_revision: None, provenance: None`;
  - `tests/agent_entity.rs:697`, adding `admission_revision: AgentRevisionNumber::INITIAL`;
  - `examples/durable-agent-acceptance/src/flow.rs:808`, adding `expected_admission_revision: Some(AgentRevisionNumber::INITIAL), provenance: Some(Box::new(provenance(3)))`.
- Test: `crates/rakka-agent/tests/publish_admit_fences.rs`.

**Interfaces:**
- Consumes: Task 1's helpers and `ADMIT_BEFORE`.
- Produces:
  - `AgentEntityState::admission_revision(&self) -> AgentRevisionNumber`, a `const fn`;
  - `AgentEntityState::admission_provenance(&self) -> Option<&AgentRevisionProvenance>`, via `as_deref`, like `admission_retraction`;
  - `pub admission_revision: AgentRevisionNumber` on `AgentEntityOutcome` and on `AgentEntitySnapshot`.

- [ ] **Step 1: Write the failing tests.** They use Task 1's `interactive_decision`.
  - `an_admit_expecting_the_current_admission_revision_applies_and_advances_it`:
    - before the admit, `load(&store).admission_revision() == INITIAL` and `Describe`'s snapshot reports `INITIAL`;
    - `Admit` with `Some(INITIAL)` and `Some(provenance(5))` answers `Applied` with `outcome.admission_revision == new(2)`;
    - afterwards the state and `Describe` both report 2.
  - `an_admit_sent_before_a_retract_is_refused_after_it`:
    1. `Retract` (reason `"rotation"`, `provenance(4)`) answers `outcome.admission_revision == 2`.
    2. `Admit` under `op("admit-a")` with `Some(INITIAL)` errs:
       - `code() == "stale-admission-revision"`;
       - `to_string()` contains `"expected admission revision 1 but revision 2 is current"`;
       - the state has `admission().is_none()`, its retraction reason is `"rotation"`, and `admission_revision() == 2`.
    3. The same op with `expected_admission_revision: None` applies (today's behaviour), and `admission().is_some()`.
  - `the_admission_expectation_is_checked_before_the_decision_revisions`:
    - publish with `None`, so the definition is at revision 2;
    - `Admit` with `Some(new(5))` and `interactive_decision(1, 1, 3)` errs, with `to_string()` containing `"expected admission revision 5"`.
  - `a_matching_expectation_still_answers_a_stale_decision` (Review Focus 4):
    - same setup, with `Some(INITIAL)`;
    - `to_string()` contains `"evaluated definition revision 1"`.
  - `a_refused_admit_changes_neither_the_admission_revision_nor_its_provenance` (Review Focus 3):
    1. Admit under `provenance(5)` applies (revision 2).
    2. Two refused admits: a stale expectation, and a stale decision after a `None` publish.
    3. Each leaves `admission_revision() == 2` and `admission_provenance() == Some(&provenance(5))`.
  - `an_admit_records_its_provenance_and_a_retract_clears_it`:
    1. Admit with `provenance(7)` and decision `created_at` 6:
       - `admission_provenance() == Some(&provenance(7))`;
       - `updated_at() == AgentTimestampMillis::new(7)`.
    2. `Retract` makes `admission_provenance()` `None`.
    3. Admit with `provenance: None` and decision `created_at` 9:
       - `admission_provenance()` is `None`;
       - `updated_at() == new(9)`.
  - `a_retract_advances_the_admission_revision_on_an_agent_never_admitted`. Right after `instantiated`, `Retract`'s outcome has `admission_revision == new(2)`.
  - `a_retract_refused_for_its_reason_does_not_advance_the_admission_revision` (Review Focus 5). A reason of `AGENT_ADMISSION_DETAIL_MAX_LENGTH + 1` bytes errs, and `admission_revision()` stays `INITIAL`.
  - `a_replayed_admit_answers_its_original_outcome_after_a_later_retract`:
    1. Admit A (`Some(1)`) applies, with outcome revision 2.
    2. `Retract` brings it to 3.
    3. Re-applying A answers `Duplicate { outcome }` with `outcome.admission_revision == 2`, and the state stays unadmitted.
  - `an_admit_without_its_new_fields_keeps_its_pre_change_bytes`:
    - Task 1's admit command with both fields `None` serializes to exactly `ADMIT_BEFORE`;
    - `from_str(ADMIT_BEFORE)` equals it;
    - with `Some(new(3))` and `Some(Box::new(provenance(8)))` it round-trips, and its JSON contains `"expected_admission_revision":3`.
  - `records_written_before_the_admission_revision_decode_to_its_defaults`. A recursive test helper `strip(value: &mut serde_json::Value, key: &str)` removes the key from every object.
    - **The state:** after an admit with provenance, take `serde_json::to_value(load(&store))` and strip `admission_revision` and `admission_provenance`. It decodes as an `AgentEntityState` with:
      - `admission_revision() == INITIAL`;
      - `admission_provenance().is_none()`;
      - `applied_operations().outcome(&admit_op).unwrap().admission_revision == INITIAL`.
    - **The snapshot and the reply:** the same strip on an `AgentEntitySnapshot` and on an `AgentEntityReply::Applied` decodes `admission_revision == INITIAL`.

- [ ] **Step 2: Run them and see them fail.** Run `cargo test -p rakka-agent --test publish_admit_fences`. Expected: a compile error (no `admission_revision`, no field `expected_admission_revision`).

- [ ] **Step 3: Implement.** Per spec §4:
  - **The fields and accessors,** with docs: the admission revision "advances on every accepted `Admit` and `Retract`"; the provenance is "who accepted the admission in force, when the `Admit` carried it". `new()` sets `INITIAL` and `None`. `outcome()` and `snapshot()` fill `admission_revision`.
  - **`admit(operation_id, decision, expected_admission_revision, provenance)`:**
    - `accepted_at` is `provenance.as_ref().map_or(decision.created_at(), |p| p.accepted_at)`.
    - The checks, in order: the expectation against `state.admission_revision`, which on a mismatch refuses with `StaleAdmissionStateRevision { expected, current }`; the existing two decision checks; `verify`.
    - On acceptance: set `admission`, set `admission_provenance = provenance`, clear `admission_retraction`, and set `admission_revision = admission_revision.next()`.
  - **`retract`** also sets `admission_provenance = None` and advances `admission_revision`.
  - **The new variant**'s Display: `"the admission expected admission revision {expected} but revision {current} is current"`.
  - **The variant field docs:**
    - for the revision: "Admission revision the caller believes is current … `None` admits unchecked";
    - for the provenance: "Who accepted the admission, when, and under which audit reference; recorded with it. `None` records none."
  - **The construction sites** listed above.

- [ ] **Step 4: Run the tests and see them pass.**
  - Run `cargo test -p rakka-agent --test publish_admit_fences --test agent_entity --test autonomy_admission`: expect PASS.
  - Run `cargo test -p rakka-example-durable-agent-acceptance --test acceptance`: expect PASS. Its stdout is unchanged, so no README edit is needed. Confirm by diffing the run's output against its README's expected block.
  - Run fmt, and clippy under both toolchains.

- [ ] **Step 5: Commit.** Message: "Fence Admit on an admission revision and record its provenance (issue #71 item 6)".

---

### Task 3: Docs, falsification, and validation

**Files:**
- Modify:
  - `crates/rakka-agent/src/agent.rs:89-98`, the rustdoc of `AGENT_ENTITY_OPERATION_LOG_CAPACITY`;
  - `docs/rakka-agents.md`, "The shape of an agent" (~:58);
  - `docs/rakka-compatibility.md`;
  - `CHANGELOG.md`, Unreleased;
  - the spec's §8 "As built".

- [ ] **Step 1: Reword the capacity rustdoc.** A replay older than the window is still safe only where the command fences. It should name which commands fence:
  - settings updates and lifecycle commands always;
  - `PublishDefinition` and `Admit` when the caller supplies an expectation;
  - `Instantiate` by refusing a second instantiation;
  - `Retract` not at all, though a late one only fails closed.

- [ ] **Step 2: Docs, per spec §6.**
  - **`rakka-agents.md`:** one paragraph after the Agent bullet. It says which revision each writing command can fence on, that the admission revision advances on every accepted `Admit` and `Retract` and shows in `Describe` and replies, that the two new fences are opt-in, and that `Retract` fences on nothing.
  - **The compatibility entry, "Issue #71 item 6",** placed beside the other issue entries:
    - the additive serde-defaulted fields, with no schema version change;
    - the new code and the shared one;
    - **"Mixed builds and rollback":** an older owner ignores the fields and applies unchecked. An older build's rewrite drops the admission revision and provenance, and the counter restarts at `INITIAL`, so a held value can recur. The publish fence is unaffected.
    - **source-breaking:** the two variants, `AgentEntityOutcome`, `AgentEntitySnapshot`, and `AgentEntityError` (none `#[non_exhaustive]`).
  - **CHANGELOG:** an Added bullet with the same content in brief, plus the source-breaking line.

- [ ] **Step 3: Falsify.** Apply each mutation alone, run `cargo test -p rakka-agent --test publish_admit_fences`, and record which tests fail. Revert after each.
  - **The checks:**
    - M1: drop the publish expectation check.
    - M2: drop the admit expectation check.
    - M9: move the admit expectation check after the decision checks.
  - **The advances:**
    - M3: `Admit` does not advance the admission revision.
    - M4: `Retract` does not advance it.
  - **The provenance:**
    - M5: `Admit` does not record its provenance.
    - M6: `Retract` does not clear it.
    - M7: an `Admit` without provenance keeps the earlier one.
    - M8: `updated_at` ignores the provenance.
  - **The surfaces:**
    - M10: `outcome()` reports `INITIAL`.
    - M11: `snapshot()` reports `INITIAL`.
  - **The serde attributes:**
    - M12: drop `skip_serializing_if` on the publish field.
    - M13: drop `default` on the admit fields.
    - M14: drop the state's `serde(default…)` on `admission_revision`.
  - Each must fail at least one test. Strengthen any test a mutation survives. Record the table in spec §8.

- [ ] **Step 4: Validate.**
  - Run `scripts/validate.sh > <scratchpad>/validate.log 2>&1; echo "VALIDATE_EXIT=$?"`. It must print `VALIDATE_EXIT=0`. Read the log's tail for warnings.
  - If the workspace test step is killed under load, re-run the failing crate's tests alone, and record that.
  - Run clippy under 1.100.0 once more.

- [ ] **Step 5: As built.** Write spec §8 with:
  - the commits;
  - the falsification table;
  - the validate exit code and test count;
  - every place the code differs from the spec.

- [ ] **Step 6: Commit.** Message: "Document the PublishDefinition and Admit fences (issue #71 item 6)".
