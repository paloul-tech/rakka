# Expected revision and provenance on `PublishDefinition` and `Admit` (issue #71 item 6)

**Status:** on 2026-12-02 the owner chose to close #71 item 6 as the host worded it, with optional fields (option B). A builder check (Fable, extra-high effort) found nothing left to ask, and corrected two claims, now fixed in §1 and §4. The owner approved the design on 2026-12-02. Plan: `docs/superpowers/plans/2026-12-02-publish-admit-expected-revision.md`. **Branch:** `publish-admit-expected-revision`, off `main` at `bb15ecaf`.

## 1. Intent

Issue #71's last open item asks for "expected revision and provenance on `PublishDefinition` and `Admit` — an optimistic-concurrency guard". rakka.host (the host) asked for it. The agent entity's other writing commands already carry a fence: `UpdateSettings` names the settings revision it expects, and `Suspend`, `Resume` and `Terminate` name the lifecycle revision. Three carry none. This item fences the first two; `Retract` stays as it is (§2):

- **`PublishDefinition`** records provenance but names no definition revision. A publish delivered after a newer one still applies. For example, an ask that timed out may arrive after the next assign's publish. The agent then runs the older definition, while the host's catalog names the newer release.
- **`Admit`** is refused when the decision's own definition or settings revision is stale (`stale-admission-revision`). Nothing fences an admission against another admission, though. `Retract` moves no revision, so an `Admit` sent before a `Retract` and applied after it re-admits an agent someone just retracted. That fails open on a safety gate.
- **`Admit` records less than `Retract`.** The decision carries its evaluator and `created_at`, but no principal, causation id or audit reference of the command that accepted it. `Retract` records all four (`AgentAdmissionRetraction.provenance`).

**Why now:** this closes #71. The issue's stated motive does not hold: a tightened admission after an upgrade no longer stops replicas warming. The host's A3 split already drops a failing release, and no command guard touches that. The owner chose to deliver the item as worded anyway. The two ordering hazards above are what the guard actually buys.

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - `PublishDefinition` can name the definition revision it expects, and a mismatch is refused.
  - `Admit` can name the admission revision it expects, and a mismatch is refused. That needs a new admission revision on the entity, which every accepted `Admit` and `Retract` advances.
  - `Admit` can carry provenance, and the entity records it with the admission.
  - A caller can read the admission revision, from `Describe` and from every reply's outcome, so it has something to fence on.
- **Non-goals.**
  - **Making the guards mandatory** (option A, not chosen). An absent field keeps today's behaviour.
  - **A fence on `Retract`.** The host did not ask for one, and a stale `Retract` only fails closed. *(My call.)*
  - **The A2A agent-management extension.** Its v1 serves neither command, and its `Describe` description and outcome keep their shapes. *(My call.)*
  - **Changing the host.** The host migrates in its own sessions. The migration notes go on #71 after merge, as for items 1, 2, 4 and 5. One belongs in them: the host maps any code outside its two lists to a terminal rejection (`agent_port.rs:1602-1616`), so until it adds `stale-definition-revision` to `CONFLICT_CODES`, a fenced publish that loses is rejected there, not reported as a conflict.
  - **Fixing the host's admission revisions.** The host stamps `Admit`'s decision revisions from a fresh `Describe` just before it sends, so the existing stale-decision check rarely fires for it. That is the host's to change, and the migration note says so.
- **Anti-goals.**
  - **No change for a caller that leaves the fields out.** A command without them applies exactly as today, and encodes to the same JSON bytes.
  - **No schema version bump.** The new durable values are serde-defaulted, following the precedents of `admission_retraction` and issue #96's ledger.
  - **No new refusal on any path a caller already uses.** Every new refusal needs a caller to supply a new field.

## 3. Approaches

- **A. Required fields**, like `UpdateSettings` and the lifecycle commands. Every caller must state what it expects. In a rolling upgrade, a command from a replica on the older build would fail to decode on an upgraded owner until the rollout finished. Not chosen.
- **B. Optional fields; absent keeps today's behaviour.** Chosen by the owner. Rolling upgrades and older JSON senders keep working, and the host fills the fields, so the guard is in force where it matters. The cost is that the guard is opt-in: a caller that omits it gets no protection, and an `Admit` without provenance records none.
- **Ruled out:**
  - **Fencing `Admit` on the lifecycle revision.** `Retract` would then have to move it, which would invalidate every caller's pending `Suspend` or `Resume`.
  - **Optional now and required in a later release.** That's two releases for an item the host rates low.

Either way the change is source-breaking for Rust callers: a struct variant that gains a field breaks every literal that builds it.

## 4. Design

### The commands

```rust
PublishDefinition {
    operation_id: AgentOperationId,
    definition: Box<AgentDefinition>,
    provenance: Box<AgentRevisionProvenance>,
    /// Definition revision the caller believes is current. `None` applies unchecked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_revision: Option<AgentRevisionNumber>,
},
Admit {
    operation_id: AgentOperationId,
    decision: Box<AutonomyAdmissionDecision>,
    /// Admission revision the caller believes is current. `None` applies unchecked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_admission_revision: Option<AgentRevisionNumber>,
    /// Who accepted the admission, when, and under which audit reference.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provenance: Option<Box<AgentRevisionProvenance>>,
},
```

- **Names** *(my call)*:
  - `PublishDefinition`'s field is `expected_revision`, as on `UpdateSettings`, where it names the revision of the record the command replaces.
  - `Admit`'s is `expected_admission_revision`, so it is not confused with the decision's own definition and settings revisions.
- **The JSON bytes don't change** for a command that leaves the fields out, because `skip_serializing_if` omits them. A JSON command without them decodes to `None`. `AgentEntityCommand` denies no unknown field, so an older owner ignores them.

### The admission revision

- **The durable fields.** `AgentEntityState` gains two serde-defaulted fields. `AgentRevisionNumber` has no `Default`, so each revision field defaults through a function returning `INITIAL`:
  - `admission_revision: AgentRevisionNumber`, defaulting to `AgentRevisionNumber::INITIAL`;
  - `admission_provenance: Option<Box<AgentRevisionProvenance>>`, defaulting to `None`.
- **Accessors:** `admission_revision()` and `admission_provenance()`.
- **Instantiation** starts the revision at `INITIAL`, with no provenance.
- **Every accepted `Admit` and `Retract` advances it by one.** A `Retract` advances it even on an agent that was never admitted. Nothing else moves it: not `PublishDefinition`, `UpdateSettings` or a lifecycle command.
- **`AgentEntityOutcome` gains `admission_revision`,** serde-defaulted to `INITIAL`, so `Applied` and `Duplicate` replies carry it.
- **`AgentEntitySnapshot` gains `admission_revision`,** serde-defaulted to `INITIAL`, so `Describe` answers it.
- **Why `INITIAL` is the right default for older data:** an entry recorded before this build reports `INITIAL`. That is the same value the record's state decodes to under this build, so a replayed outcome agrees with the state the caller can read.

### The checks

- **`PublishDefinition`.**
  - Inside the transition, after the existing terminated check and before `succeed`: when `expected_revision` is `Some(expected)` and the current definition revision differs, it refuses with the new `AgentEntityError::StaleDefinitionRevision { expected, current }`, code **`stale-definition-revision`**.
  - `definition.validate()` still runs first, outside the transition, as today.
- **`Admit`.** When `expected_admission_revision` is `Some(expected)` and the current admission revision differs, it refuses with the new `AgentEntityError::StaleAdmissionStateRevision { expected, current }`.
  - **The code is the existing `stale-admission-revision`** *(my call)*. Both refusals mean "re-read the agent and decide again", and the host already maps that code to a conflict (its `CONFLICT_CODES`). Only the message tells the two apart.
  - **This check runs first,** before the decision's definition and settings checks and before `verify` *(my call)*. When the agent moved on, the caller's whole view is stale.
- **Both commands keep the order every command has.** The operation log is consulted before any check, so a re-drive of an applied operation answers `Duplicate`, even when its expectation has gone stale since. A refused transition writes nothing, so a corrected retry under the same operation id is still accepted.
- **Neither variant is `#[non_exhaustive]`,** to match the enum's other variants.

### What `Admit` and `Retract` record

- **`Admit`** sets `admission_provenance` to the command's provenance, or to `None` when it carries none. It never keeps an earlier admission's provenance, because that would describe a different decision. As today, it clears `admission_retraction`. It advances `admission_revision`.
- **`Admit`'s `updated_at`** is `provenance.accepted_at` when provenance is present, as for every command that carries provenance. Otherwise it is the decision's `created_at`, as today *(my call)*.
- **`Retract`** clears `admission_provenance`, records its `admission_retraction` as today, and advances `admission_revision`.

### Mixed builds and rollback

- **An older owner ignores both new command fields.** It applies the command unchecked and records no provenance. During a rolling upgrade, a fence is in force only on an owner running this build.
- **An older build that rewrites a record drops both new state fields.** This build then reads `admission_revision` as `INITIAL` and no provenance, and the counter restarts from there. So a value a caller held before the rollback can recur: right after the reset if it held `INITIAL`, or once enough further admissions and retractions are accepted. Across a rollback, the admission fence can therefore pass a stale `Admit`, including one sent before a `Retract`. The compatibility entry says so. The `PublishDefinition` fence is unaffected, because every build's record carries the definition revision.
- **Nothing becomes undecodable for an older build.** It ignores the new fields in records and replies alike.

## 5. Proof

New integration tests in `crates/rakka-agent/tests/` (a new file, for example `publish_admit_fences.rs`):

1. **`PublishDefinition`:**
   - expecting the current revision applies it and advances the definition revision;
   - expecting a stale one is refused `stale-definition-revision`, the store is unchanged, and the same operation id with a corrected expectation then applies;
   - `None` applies as today.
2. **The delayed publish.** Two publishes expecting the same revision: the first applies and the second is refused.
3. **`Admit` expecting the current admission revision** applies it. The outcome, the state and `Describe` all report the advanced revision.
4. **`Admit` after `Retract`.** Read the revision, `Retract`, then `Admit` expecting the pre-retract value. It is refused `stale-admission-revision`. The agent stays unadmitted and the retraction record is kept. The same `Admit` with `None` applies, which is today's behaviour.
5. **Check order.** An `Admit` whose expectation and decision revisions are both stale answers the expectation's refusal (a message match).
6. **Provenance:**
   - an `Admit` with provenance records it, and `updated_at` is its `accepted_at`;
   - `Retract` clears it;
   - a later `Admit` without provenance records none.
7. **`Retract` advances the revision** on an agent that was never admitted.
8. **`Duplicate` wins.** Re-driving an applied `Admit` after a later `Retract` answers `Duplicate` with the original outcome.
9. **Wire and storage:**
   - a command with `None` fields encodes without them, byte-identical to a fixture captured from `bb15ecaf` before the variants change (the repository has none today);
   - a JSON command without them decodes to `None`;
   - an `AgentEntityState`, an operation-log outcome and a snapshot without the new fields decode to `INITIAL` and `None`.
10. **Falsification.** Removing each check, each advance and each clear fails at least one test. Record the counts in §8.

Existing callers (`rakka-agent` tests and `examples/durable-agent-acceptance`) gain the fields. The example passes its expectations, to show the guarded use. `scripts/validate.sh` must pass.

## 6. Docs

- **`docs/rakka-agents.md`, "The shape of an agent":** a short paragraph on which revision each of the agent's writing commands can fence on, including the new admission revision. It says the two new fences are opt-in and that `Retract` fences on nothing.
- **The rustdoc on `AGENT_ENTITY_OPERATION_LOG_CAPACITY`** (`agent.rs:89-98`) says "every transition is additionally fenced". That was already untrue for `PublishDefinition`, `Admit` and `Retract`, and stays untrue when their fences are optional. Reword it to name which commands fence, and that two do so only when the caller asks.
- **`docs/rakka-compatibility.md`:** an entry for issue #71 item 6:
  - the additive, serde-defaulted fields, with no schema version change;
  - the new code `stale-definition-revision`, and the shared one;
  - "Mixed builds and rollback", as in §4;
  - source-breaking: the two variants, `AgentEntityOutcome`, `AgentEntitySnapshot`, and `AgentEntityError` (not `#[non_exhaustive]`).
- **`CHANGELOG.md`:** under Added (the guards, the admission revision, `Admit`'s provenance), with the source-breaking note.

## 7. Left to the builder

- **Placement and wording** of the doc paragraph and the error messages.
- **Whether `admission_provenance` is serialized when `None`.** Follow `admission_retraction` (`#[serde(default)]` only) unless a test needs otherwise.
- **Any other public list of the entity's stable codes** (the API boundary inventory, spec appendices), to be checked and updated with the new code.
- **Updating the example's README** if its expected output changes.

## 8. As built

Built natively on 2026-12-02 (owner: "go with native"), from `main` at `bb15ecaf`.

**Commits:**
- `24072599`: the design.
- `d61717db`: the plan.
- `91b19c02`: the two commands' bytes, captured at the unchanged code before any variant changed (`PUBLISH_DEFINITION_BEFORE`, `ADMIT_BEFORE`).
- `a6d586dc`: the `PublishDefinition` fence (Task 1).
- `f658e692`: the admission revision, the `Admit` fence and its provenance (Task 2).
- `ac292686`: the docs, the operation-log rustdoc, and a strengthened test (Task 3).

**Where the code differs from §4–§7:**
- **The bytes fixture** was captured in this tree at `bb15ecaf`'s code, by printing the commands before the variants changed, and committed alone (`91b19c02`). It was not taken from a worktree of the old commit. The code at that point was `bb15ecaf`'s, so the bytes are the same.
- **The refusal-leaves-nothing test** (Review Focus 3) refuses three admissions, not two. It adds a decision the definition fails, because the plan's Review Focus line names that case.
- **The serde `default` on the three `Option` command fields is redundant.** `serde_derive` already decodes a missing `Option` field as `None`, so mutation M13 survives as an equivalent mutant. The attribute is kept, because it states the intent and still holds if a `deserialize_with` is ever added.
- **The doc paragraph** went inside the Agent bullet of `docs/rakka-agents.md` as a continuation paragraph, so the bullet list stays one list.

**Falsification** (`crates/rakka-agent/tests/publish_admit_fences.rs`, 17 tests). Each mutation was applied alone to `agent.rs`, and the file was restored after each:

| Mutation | Tests failed |
|---|---|
| M1: drop the publish expectation check | 1 |
| M2: drop the admit expectation check | 3 |
| M3: `Admit` does not advance the admission revision | 4 |
| M4: `Retract` does not advance it | 3 |
| M5: `Admit` does not record its provenance | 2 |
| M6: `Retract` does not clear it | 1 |
| M7: an `Admit` without provenance keeps the earlier one | 0 at first; 1 after the provenance test admits without provenance straight over one with it |
| M8: `updated_at` ignores the provenance | 1 |
| M9: the admit expectation checked after the decision checks | 1 |
| M10: `outcome()` reports `INITIAL` | 5 |
| M11: `snapshot()` reports `INITIAL` | 1 |
| M12: the publish field is always serialized | 1 |
| M13: the admit fields lose serde `default` | 0: equivalent mutant (see above) |
| M14: the state's `admission_revision` loses its serde default | 1 |
| M15: the admit fields are always serialized (added) | 1 |

**Validation:** `scripts/validate.sh` at `ac292686` exited 0 (`VALIDATE_EXIT=0`), with 6,402 tests passing across 554 test binaries and no failure. Clippy under rustup's 1.100.0 runs on `rakka-agent` and the example after every task. Homebrew's 1.99.1 runs inside `validate.sh`.

**Rulings made while building** (from the ledger):
- **No separate worktree.** The branch was built in the main checkout, as for earlier native items.
- **Clippy per task covered the touched packages only.** The workspace clippy runs inside `validate.sh`.
- **Task 1's clippy failed only on two Task 2 helpers** not yet used. Task 2's clippy was clean under both toolchains.
- **The third refusal** in the Review Focus 3 test (above).
- **The redundant `default` is kept**, and M15 was added (above).
