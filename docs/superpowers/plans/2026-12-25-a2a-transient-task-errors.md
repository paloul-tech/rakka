# A2A sends: transient task errors retry, an ended task refuses — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The in-process A2A delegation and handoff senders retry `task-agent-read-failed` and `task-history-backlog` instead of refusing for good (#307), and a handoff to an ended task that provably never recorded it is refused `task-terminal` at once (#299).

**Architecture:** One shared `pub(super)` predicate beside `task_error_is_ambiguous` in `crates/rakka-a2a/src/agents/handoff.rs`, which both `finding_for_error` functions consult. A terminal arm in `A2AAgentHandoffSendExecutor::probe`, read from durable facts only (task status, the handoff cell, generations), which both of the handoff sender's failure branches already consult. No change to `rakka-agent`, the wire surface, or the run side.

**Tech Stack:** Rust 1.88, tokio, `rakka-a2a` (feature `agents`), `rakka-agent` testkit.

**Spec:** `docs/superpowers/specs/2026-12-25-a2a-transient-task-errors-design.md` (approved 2026-12-25).

## Global Constraints

- No new public API. The predicate is `pub(super)`; test helpers live under `crates/rakka-a2a/tests/`.
- Error codes are a compatibility surface and do not change: `task-agent-read-failed`, `task-history-backlog`, `task-terminal`, `task-history-conflict`, `handoff-unrecorded`.
- The terminal refusal is `AgentA2aHandoffFinding::Refused { code: "task-terminal", message: AgentTaskError::Terminal { status }.to_string(), reason: None }`.
- Retries use the send's existing attempt budget (`AGENT_A2A_SEND_DEFAULT_MAX_ATTEMPTS` = 3). No run-side change.
- `error_is_retryable` (the ambiguous branch's gate) is unchanged.
- Workspace lints: `unsafe_code` forbid, `missing_docs`, clippy `-D warnings`. Never add `-D warnings` to the doc build.
- Tests run per crate: `cargo test -p rakka-a2a --features agents --test <file>`.
- `scripts/validate.sh`'s exit code is captured by redirecting to a file, never through a pipe.

## Review Focus

1. **An ended task whose cell names this very handoff** answers `Recorded`, never `task-terminal`: the `Recorded` arm runs before the terminal arm. Test in Task 2.
2. **A handoff to an ended task whose history outbox is full** answers `task-terminal`, not a retry forever: Task 1 makes the backlog retryable, and Task 2's terminal arm must still win on an ended task. Test in Task 2.
3. **A delegation whose earlier attempt created the child, and whose re-send then meets a failing agent read**, converges on that child (`Sent`) instead of retrying, through the existing read of the child at the derived address. Test in Task 1.
4. **An ended task holding an unresolved transfer from another handoff** answers `task-terminal` when that transfer was made from an earlier or equal generation, and `Conflict` (today's answer) when it was made from a later one: the terminal arm runs before the conflict arm. Test in Task 2.
5. **A transient error commits nothing:** after every failing attempt there is still no child task, and no handoff cell. Asserted in Task 1's tests.

---

### Task 1: Transient task errors retry in both senders (#307 and the backlog)

**Files:**
- Modify: `crates/rakka-a2a/src/agents/handoff.rs` (add `task_error_is_transient` beside `task_error_is_ambiguous` at ~584; `finding_for_error` at ~369; the rustdoc of both)
- Modify: `crates/rakka-a2a/src/agents/delegation.rs` (`finding_for_error` at ~312 and the task-error branch's comment at ~434, which names "an agent read that fails" among the refusals)
- Create: `crates/rakka-a2a/tests/support/stores.rs`
- Modify: `crates/rakka-a2a/tests/support/mod.rs` (add `pub mod stores;`)
- Test: `crates/rakka-a2a/tests/collaboration_surface.rs`, `crates/rakka-a2a/tests/handoff_surface.rs`

**Interfaces:**
- Produces, in `handoff.rs`: `pub(super) fn task_error_is_transient(error: &AgentTaskError) -> bool`. True for `AgentTaskError::AgentRead { .. }` and `AgentTaskError::HistoryBacklog { .. }`, false for everything else. Its rustdoc says it is separate from `task_error_is_ambiguous` because nothing committed on this attempt, though the fault may pass and the derived deduplication key makes a re-send safe.
- Produces, in `tests/support/stores.rs`: `ReadFailingAgents`, a `Clone` wrapper around `InMemoryDurableStateStore<AgentEntityState>` implementing `DurableStateStore<AgentEntityState>`. Method `fail_reads_of(&self, tenant: &TenantId, agent: &AgentId, on: bool)`: while on, `load` of that agent's persistence id (`AgentScope::new(tenant, agent).persistence_id()`) fails with `DurableError::store("read-failing-agents", "the agent store is unavailable")`. Every other call passes through. Task 2 does not use it.
- Produces, in `handoff_surface.rs`: the history store gains a `down: Arc<AtomicBool>` switch with `collaboration_surface.rs`'s `SwitchableHistory` semantics: while down, `append` fails with `AgentTaskError::Persistence(DurableError::store(..))`. Rename it to `SwitchableHistory` if that reads better. Task 2 uses the switch.
- Produces, in `handoff_surface.rs`, optionally: `fn handoff_record(scope: &AgentRunScope, turn: u64, source_generation: u64) -> AgentHandoffRecord` and `fn handoff_intent(scope, record) -> AgentRunEffect`, lifting the record and intent blocks the existing tests repeat. Task 2 uses them if they exist.

- [ ] **Step 1: Add `ReadFailingAgents` and switch both fixtures' `AgentStore` alias to it**

Add `mod support;` to `collaboration_surface.rs`, plus a fixture method `agent_reads_fail(&self, agent: &AgentId, on: bool)` on each fixture. Add the history `down` switch to `handoff_surface.rs` (`history_down(&self, down: bool)`, as `collaboration_surface.rs` has it).

Run: `cargo test -p rakka-a2a --features agents --test collaboration_surface --test handoff_surface`
Expected: PASS. The wrapper is inert while off.

- [ ] **Step 2: Write the failing delegation test** in `collaboration_surface.rs`

`a_delegation_send_whose_child_agent_read_fails_retries_and_creates_the_child`: the specialist is instantiated, with the record and intent built as in `an_ambiguous_send_that_created_nothing_stays_retryable`. With `agent_reads_fail(&specialist(), true)`:
- each of 3 `execute` calls returns `Err(AgentDispatchError::Invocation { code, .. })` with `code == "task-agent-read-failed"`, never `Ok(AgentA2aSendFinding::Refused { .. })`;
- after them, no task exists at the send's derived child address (Review Focus 5).

Then `agent_reads_fail(&specialist(), false)`, and the next `execute` returns `Ok(AgentA2aSendFinding::Sent { child_task, .. })`. The child's durable record names `record.delegation` as its provenance (as `a_delegation_send_converges_while_the_task_history_sink_is_down` checks).

- [ ] **Step 3: Write the failing handoff test** in `handoff_surface.rs`

`a_handoff_whose_target_agent_read_fails_retries_and_records`: the world of `an_ambiguous_send_stays_retryable_until_the_transfer_records` (source and target instantiated, task created, source accepted). With `agent_reads_fail(&target(), true)`:
- each of 3 `execute` calls returns `Err(AgentDispatchError::Invocation { code, .. })` with `code == "task-agent-read-failed"`;
- the task's snapshot then has `handoff.is_none()` (Review Focus 5).

Off again, the next `execute` returns `Ok(AgentA2aHandoffFinding::Recorded { .. })`.

- [ ] **Step 4: Write the failing backlog test** in `handoff_surface.rs`

`a_handoff_to_a_task_whose_history_outbox_is_full_retries_until_the_sink_drains`: the same world, with `history_down(true)`. Fill the task's history outbox to at least 30 pending rows: refused below 35 rows of headroom out of `AGENT_TASK_PENDING_HISTORY_CAPACITY` = 64, since `AGENT_TASK_MAX_HISTORY_PER_TRANSITION` = 35.
- Drive real transitions if a cheap one repeats.
- Otherwise round-trip the durable `AgentTaskState` through `serde_json`: append copies of a real history entry with consecutive sequences starting at `next-history-sequence`, advance `next-history-sequence` past them, and `compare_and_set` at the loaded revision.

Assert:
- `execute` returns `Err(AgentDispatchError::Invocation { code, .. })` with `code == "task-history-backlog"`;
- the task's snapshot has `handoff.is_none()`.

Then `history_down(false)`: the next `execute` returns `Ok(AgentA2aHandoffFinding::Recorded { .. })`.

- [ ] **Step 5: Write the Review Focus 3 test** in `collaboration_surface.rs`

`a_delegation_whose_child_exists_converges_through_a_failing_agent_read`:
1. Attempt 1 commits the child's create and loses the answer: `fixture.tasks.crash_at(1, CrashPoint::AfterWrite)`, `execute` is `Err`, and `assert_crash_fired`.
2. `survive()`, then `agent_reads_fail(&specialist(), true)`.
3. Attempt 2 returns `Ok(AgentA2aSendFinding::Sent { .. })` naming the child that attempt 1 created.

If attempt 2 never reaches an agent read (a `Duplicate` that runs no read), the test still holds the convergence. Note in the ledger which path ran.

- [ ] **Step 6: Run the four tests to verify they fail**

Run: `cargo test -p rakka-a2a --features agents --test collaboration_surface --test handoff_surface -- agent_read_fails history_outbox_is_full child_exists_converges`
Expected:
- The two read-failure tests and the backlog test FAIL on their first attempt. The answer is `Ok(Refused { code: "task-agent-read-failed" | "task-history-backlog", .. })` where the test wants the retryable `Err`.
- The Review Focus 3 test may already PASS, since the existing read of the child converges. Record which.

- [ ] **Step 7: Implement `task_error_is_transient`, and use it in both `finding_for_error` functions**

An error either predicate accepts maps to `Err(AgentDispatchError::Invocation { code: error.code(), message: error.to_string() })`. Rewrite the two `finding_for_error` rustdocs and the delegation task-error branch's comment to say:
- an agent read that fails, or a full history outbox, is retried;
- it is not settled as a refusal.

- [ ] **Step 8: Run the tests to verify they pass**

Run: `cargo test -p rakka-a2a --features agents --test collaboration_surface --test handoff_surface`
Expected: PASS, every test in both files.

- [ ] **Step 9: Falsify each arm**

Drop the `AgentRead` arm and run the suite, then drop the `HistoryBacklog` arm and run again. Each removal must fail its named test(s), and nothing else. Restore, then run clippy:

`cargo clippy -p rakka-a2a --all-targets --features agents -- -D warnings`

Expected: clean.

- [ ] **Step 10: Commit**

```bash
git add crates/rakka-a2a/src/agents/handoff.rs crates/rakka-a2a/src/agents/delegation.rs crates/rakka-a2a/tests/support crates/rakka-a2a/tests/collaboration_surface.rs crates/rakka-a2a/tests/handoff_surface.rs
git commit -m "A2A sends: a failed agent read or a full history outbox is retried, not refused (issue #307)"
```

---

### Task 2: A handoff to an ended task that never recorded it is refused `task-terminal` (#299)

**Files:**
- Modify: `crates/rakka-a2a/src/agents/handoff.rs` (`probe` at ~226 and its rustdoc; the task-error branch in `execute` at ~522)
- Test: `crates/rakka-a2a/tests/handoff_surface.rs`

**Interfaces:**
- Consumes: Task 1's `history_down` switch, and its `handoff_record` / `handoff_intent` helpers if they exist.
- Produces: `probe` may now return `Ok(Some(AgentA2aHandoffFinding::Refused { code: "task-terminal", .. }))`. No other function returns new values.

- [ ] **Step 1: Write the failing outage test**

`a_handoff_to_an_ended_task_is_refused_while_its_history_sink_is_down`. Bring the task to a terminal status (`Cancelled`) while it still owes at least one history row:
- send `AgentTaskEntityCommand::Cancel` with the sink down, as `crates/rakka-agent/tests/retry_settles_owed_work.rs` builds an ended task that owes rows;
- end any live run the cancel waits on;
- the cancel's own error after its commit is expected.

With `history_down(true)`, `execute` of a fresh handoff from generation 1 returns `Ok(AgentA2aHandoffFinding::Refused { code, message, .. })` on the first attempt, with:
- `code == "task-terminal"`;
- `message` containing `"accepts no further transition"`.

Then `history_down(false)`, recover the task and run `settle_side_effects`. Assert `pending_history().is_empty()` on its durable state: the owed rows are published.

- [ ] **Step 2: Write the failing history-conflict test**

`a_handoff_to_an_ended_task_whose_pass_meets_a_history_conflict_is_refused_task_terminal`: the same ended task (the sink may be up). With the sink conflicting, `execute` returns `Ok(Refused { code, .. })` with `code == "task-terminal"`, not `"task-history-conflict"`.

- [ ] **Step 3: Write the open-task contrast test**

`a_handoff_to_an_open_task_records_while_its_history_sink_is_down`: the open, accepted task with `history_down(true)`. `execute` returns `Ok(Recorded { .. })`, and the snapshot's cell names the handoff. This should already pass; it pins that the terminal arm never fires on an open task.

- [ ] **Step 4: Write the generation-boundary test**

`an_ended_task_refuses_only_a_handoff_it_cannot_have_recorded`. Build the world of `a_superseded_replay_still_answers_recorded`: H1 from source generation 1 is recorded and accepted, then H2, from the target's generation 2, is recorded over the wire. End the task, then turn `history_down(true)`.
- Re-sending **H1** (source generation 1, earlier than H2's 2) is not refused. It returns `Err(AgentDispatchError::Invocation { code, .. })` with `code == "handoff-unrecorded"`, because H1 was in fact recorded.
- A new handoff **H3**, with `source_generation` 2 (equal to H2's) and a different turn, returns `Ok(Refused { code, .. })` with `code == "task-terminal"`.

- [ ] **Step 5: Write the Review Focus tests**

- `an_ended_task_whose_cell_names_this_handoff_answers_recorded` (Review Focus 1): H1 recorded, the task then ended, and the sink down. Re-sending H1 returns `Ok(Recorded { .. })`. If the fixture can't end a task that holds an accepted transfer, set the status by a `serde_json` round-trip of the durable record.
- `a_handoff_to_an_ended_task_whose_history_outbox_is_full_is_refused_task_terminal` (Review Focus 2): an ended task with a full outbox, filled as in Task 1 Step 4. `execute` returns `Ok(Refused { code: "task-terminal", .. })`.
- `an_ended_task_holding_an_unresolved_transfer_refuses_or_conflicts_by_generation` (Review Focus 4): an ended task whose cell holds an unresolved (`Initiated`) transfer under another handoff id, set by round-trip.
  - With that transfer's `source_assignment.generation` 1, a send from generation 1 returns `Ok(Refused { code: "task-terminal", .. })`.
  - With it at generation 2, the same send returns `Ok(Conflict { code: "handoff-conflict", .. })`.

- [ ] **Step 6: Run them to verify the new ones fail**

Run: `cargo test -p rakka-a2a --features agents --test handoff_surface -- ended_task`
Expected:
- The outage test fails with `Err(Invocation { code: "handoff-unrecorded" })`.
- The conflict test fails with `Ok(Refused { code: "task-history-conflict" })`.
- H3 in the boundary test fails as the outage test does.
- Review Focus 2 fails.
- Review Focus 4 fails in its generation-1 half.
- The open-task test, the H1 half and Review Focus 1 already pass.

- [ ] **Step 7: Implement the terminal arm in `probe`**

Arm order:
1. The cell names this handoff: `Recorded` (unchanged).
2. **New:** `snapshot.status.is_terminal()` and this handoff can't have been recorded: the terminal `Refused` from Global Constraints. "Can't have been recorded" means:
   - the task holds no cell; or
   - the cell names another handoff, and `held.source_assignment.generation <= record.source_generation`.
3. Another unresolved transfer: `Conflict` (unchanged).
4. `Ok(None)` (unchanged).

Extend the rustdoc of `probe` with the reason: recording this handoff writes a cell from this record's generation, and any later hop that replaces it is made from a later one.

- [ ] **Step 8: Accept the probe's refusal in the task-error branch**

In `execute`'s `Err(RakkaAgentA2AError::Task(error))` arm, match the probe's answer:
- `Ok(Some(recorded @ Recorded { .. }))` → `Ok(recorded)`;
- `Ok(Some(refused @ Refused { .. }))` → `Ok(refused)`;
- any other `Ok(_)` → the error's own reading;
- `Err` → retryable, as now.

Update that arm's comment. The ambiguous branch already returns any `Ok(Some(finding))`.

- [ ] **Step 9: Run the tests to verify they pass**

Run: `cargo test -p rakka-a2a --features agents --test handoff_surface --test collaboration_surface`
Expected: PASS.

- [ ] **Step 10: Falsify each guard**

Make each change below, run the suite, and restore it before the next. Each must fail the named test(s):
- drop the terminal arm: the outage, conflict, H3 and Review Focus 2/4 tests;
- drop the generation condition: H1 in the boundary test;
- use `<` for `<=`: H3;
- move the terminal arm after the conflict arm: Review Focus 4;
- move it before the `Recorded` arm: Review Focus 1;
- drop Step 8's `Refused` acceptance: the conflict test and Review Focus 2.

Then run `cargo clippy -p rakka-a2a --all-targets --features agents -- -D warnings`.
Expected: clean.

- [ ] **Step 11: Commit**

```bash
git add crates/rakka-a2a/src/agents/handoff.rs crates/rakka-a2a/tests/handoff_surface.rs
git commit -m "A2A handoff: an ended task that never recorded the handoff refuses it task-terminal (issue #299)"
```

---

### Task 3: Docs and validation

**Files:**
- Modify: `CHANGELOG.md` (Unreleased: Fixed)
- Modify: `docs/rakka-compatibility.md` (the "Rakka's in-process sends do both" list under #277's entry, ~1986)

**Interfaces:** consumes Tasks 1 and 2 as built.

- [ ] **Step 1: CHANGELOG**

Under Unreleased → Fixed, add one `rakka-a2a` entry per issue.

- **#307:** `A2AAgentDelegationSendExecutor` and `A2AAgentHandoffSendExecutor` retry `task-agent-read-failed` and `task-history-backlog` under the send's attempt budget, where they used to settle them as a `Refused` finding.
  - Mark it **Behaviour change**: a lasting agent-store outage, or a full history outbox that outlasts the budget, now ends as a spent send. A delegation's parent run winds down, and a handoff's source run parks behind its reconciliation checkpoint. Before, it ended as a refusal the run carried on from.
- **#299:** a handoff to an ended task that cannot have recorded it is refused `task-terminal` on the first attempt, even while the task's history sink is down or its pass meets a history conflict. It used to be retried (`handoff-unrecorded`) until the source parked, or refused under `task-history-conflict`.
  - Name the generation rule in one sentence.

- [ ] **Step 2: Compatibility doc**

In the list under "Rakka's in-process sends do both", add:
- `task-agent-read-failed` and `task-history-backlog` keep the attempt retryable in both senders;
- a handoff whose probe reads an ended task that cannot have recorded it answers `task-terminal`.

Keep the list's voice and form.

- [ ] **Step 3: Doc build and hygiene**

Run: `cargo doc -p rakka-a2a --features agents --no-deps` and `cargo test -p rakka-testkit --test repository_hygiene`
Expected: 0 warnings, and hygiene PASS.

- [ ] **Step 4: Full validation**

Run: `scripts/validate.sh > <workspace>/validate.log 2>&1; echo "exit $?" > <workspace>/validate.exit`
Expected: `exit 0`, 0 failed.

- [ ] **Step 5: Commit**

```bash
git add CHANGELOG.md docs/rakka-compatibility.md
git commit -m "Docs: A2A sends retry transient task errors, and an ended task refuses a handoff (issues #307, #299)"
```
