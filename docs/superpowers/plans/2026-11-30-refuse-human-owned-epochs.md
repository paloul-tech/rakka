# A Continuous Goal's Epochs Must Be Agent-Owned: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Refuse a continuous goal whose epoch definition is human-owned at creation. An existing goal of that kind starts no further epoch by any door (issue #238, option A).

**Architecture:** All changes are in `crates/rakka-agent/src/task.rs`.

- **The predicate.** A pure function, `epoch_spec_runnable`, says whether a task's continuous epoch spec exists and its definition is agent-owned.
- **Creation.** `create_task` refuses a continuous creation whose epoch definition is not agent-owned, beside the existing `ContinuousWithoutGoal` check.
- **Admission.** `admit_wake` refuses before the controller changes anything.
- **The five other admitting doors** never promote while the spec is not runnable:
  - the epoch-result exchange and `CompleteWakeOccurrence` release with `release_ended` (issue #181's no-promotion release);
  - the resume and activation commands skip their promotion.

After that, the docs.

**Tech Stack:** Rust (MSRV 1.88), the crate `rakka-agent`, tokio tests.

**Spec:** `docs/superpowers/specs/2026-11-30-refuse-human-owned-epochs-design.md`. The branch is `refuse-human-owned-epochs`, off `main` at `ef00e6e6`.

## Global Constraints

- **The new variant:** `AgentTaskError::EpochNotAgentOwned { definition: AgentTaskDefinitionId }`. Its `code()` is `"task-epoch-not-agent-owned"`.
  - Its `Display` names the definition and says an epoch is a child task and run, which only an agent-owned definition has.
  - Like every refusal, it is re-answered once against a re-materialized record (`task_refusal_may_be_stale`), which costs nothing here.
- **The predicate:** `fn epoch_spec_runnable(task: &AgentTask) -> bool`.
  - True when `task.goal_mode.continuous()` has `Some(epoch)` whose `definition.is_agent_owned()`.
  - False for a missing spec as well. A missing spec's admission keeps answering `EpochUndefined` exactly as today, so `owe_epoch_creation` stays as it is.
- **Refusing never fails an epoch result's acceptance.** The epoch-result transition always commits its settlement and release.
- **Nothing a refusal answers writes anything.** A refused creation or `AdmitWake` commits nothing.
- **Unchanged rules:**
  - An epoch already running is untouched.
  - A parked occurrence stays parked.
  - The root is not cancelled by this change.
  - A human-owned *root* stays valid.
- **No durable shape changes.**
- **Build rules:**
  - Every public item has a doc comment, and clippy runs with `-D warnings`.
  - Use `--all-features` on every cargo command.
  - Box a large future instead of raising stack sizes (issue #162).
  - Never add `-D warnings` to the doc build.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **Under `Parallel`,** a release with several parked occurrences admits none of them. Test: `under_parallel_a_release_admits_none_of_the_parked` (Task 1).
2. **A re-sent `AdmitWake` for such a goal** is refused again with the same code and still records nothing. A refused command is not in the operation log. Test: inside `an_existing_human_owned_epoch_goal_refuses_a_wake` (Task 1).
3. **A goal with no epoch spec** keeps today's behaviour: it is created, and its admission answers `task-epoch-undefined`. Test: `a_goal_without_an_epoch_spec_is_unchanged` (Task 1).
4. **#236's idle-root step still ends such a goal** when its named agent is terminated, as design §4.3 says. Test: `a_dead_goal_still_ends_when_its_named_agent_is_terminated` (Task 1).
5. **A door the design does not name** that admits or promotes (a window refill, a backoff re-wake retry) answers the same way. Check: Task 1, Step 4's grep. Every hit is guarded or ledgered with a ruling.

---

### Task 1: Refuse and fail closed

**Files:**
- Modify `crates/rakka-agent/src/task.rs`:
  - the `AgentTaskError` variant, its code and `Display`;
  - `epoch_spec_runnable`, beside `owe_epoch_creation` (about :8158);
  - the check in `create_task` (about :5322);
  - the doors: `admit_wake` (about :8380), `apply_epoch_result`'s release (about :7960), `complete_wake_occurrence` (about :8470), `resume_continuous_goal` (about :8650), `activate_goal` (about :9290), `resume_goal` (about :9520);
  - inline tests for the predicate.
- Create `crates/rakka-agent/tests/epoch_ownership.rs`.

**Interfaces:**
- Produces:
  - `AgentTaskError::EpochNotAgentOwned { definition: AgentTaskDefinitionId }`, code `task-epoch-not-agent-owned`;
  - `fn epoch_spec_runnable(task: &AgentTask) -> bool` (private).
- Test helpers already there:
  - `tests/common/mod.rs`: `continuous_control_creation_command`, `continuous_goal_mode_with_epoch`, `continuous_goal_control_creation_command`, `goal_spec_draft`, `goal_spec`, `wake_policy`, `scheduled_wake_binding`, `epoch_scopes_for`, `Fixture::pump_epoch`, `terminate_agent`, `settle_task_at`.
  - `tests/ended_goal_epoch_result.rs` (`a_goal_with_an_epoch_running`, `epoch_result_for`, `deliver`, `goal`): the issue #181 pattern to copy for a running epoch and its result.
  - `tests/cancel_closes_the_wake_gate.rs:380-395` (`restore_the_gate`): the stored-record rewrite.
  - `cancel_closes_the_wake_gate.rs:770` (`create_a_delegated_control_task`): a delegated continuous creation.
  - `tests/epoch_admission_ledger.rs:305`: a `ResumeGoal` setup.
- **The "existing goal".** Create it with an agent-owned epoch definition, then rewrite the stored record's epoch definition ownership to human. That is the record an earlier build could write.

- [ ] **Step 1: Write the inline predicate tests** in a new `#[cfg(test)] mod epoch_runnable_tests` beside the predicate:
  - `a_human_owned_epoch_is_not_runnable`;
  - `an_agent_owned_epoch_is_runnable`;
  - `a_missing_epoch_spec_is_not_runnable`;
  - `a_finite_task_is_not_runnable`.

  Each builds an `AgentTask` the way `lifecycle_agent_tests` does and asserts `epoch_spec_runnable`.

- [ ] **Step 2: Write the integration tests** in `tests/epoch_ownership.rs`. The module doc states the rule and cites #238.
  - **Creation:**
    - `create_refuses_a_human_owned_epoch_definition`. A control root with `continuous_goal_mode_with_epoch(wake_policy(), Some(AgentEpochSpec { definition: task_definition().with_ownership(AgentTaskOwnership::Human), assignee: agent_id(), observation_scope: None }))` is refused with code `task-epoch-not-agent-owned`, and no task is stored.
    - `a_delegated_continuous_child_with_a_human_owned_epoch_is_refused`. The same mode on a creation carrying delegation provenance is refused with the same code, and nothing is stored.
    - `a_human_owned_root_with_an_agent_owned_epoch_is_created`. The `continuous_control_creation_command` helper with its agent-owned epoch applies.
  - **An existing goal's doors:**
    - `an_existing_human_owned_epoch_goal_refuses_a_wake`. `AdmitWake` is refused `task-epoch-not-agent-owned`, the controller counters stay `admitted == 0` and `coalesced == 0`, and no epoch task exists. The same command sent again is refused with the same code.
    - `its_running_epochs_result_is_accepted_and_promotes_nothing`.
      1. Admit wake 1, so epoch 1 runs, then wake 2, which coalesces and pends.
      2. Rewrite the record, then deliver epoch 1's `Completed` result.
      3. Assert:
         - the result is accepted;
         - `admitted == 1` and `released == 1`;
         - one pending occurrence remains;
         - no epoch task exists for wake 2.
    - `under_parallel_a_release_admits_none_of_the_parked` (Review Focus 1). Use a `Parallel` policy with `max_concurrent_epochs: 2`, which is the minimum, built with the policy's own constructor (wake.rs, about :962). Run two epochs and park two occurrences, rewrite the record, and deliver one result. Nothing is admitted, and both occurrences stay parked.
    - `complete_wake_occurrence_applies_and_admits_nothing`. Release wake 1 by hand with wake 2 pending. The command applies, and nothing is admitted.
    - `resume_continuous_goal_applies_and_admits_nothing`. Suspend with an occurrence held, then rewrite, then resume. The resume applies, the gate is `Active`, and nothing is admitted.
    - `activate_goal_applies_and_admits_nothing`. Take a `Proposed` goal (`goal_spec_draft(goal_spec(), false)`) with an occurrence held, rewrite, then `ActivateGoal`. It applies, and nothing is admitted.
    - `resume_goal_applies_and_admits_nothing`. Copy the `ResumeGoal` setup from `epoch_admission_ledger.rs:305`, then rewrite and resume. It applies, and nothing is admitted.
  - **The Review Focus tests:**
    - `a_goal_without_an_epoch_spec_is_unchanged` (Review Focus 3). Create with `continuous_goal_mode_with_epoch(wake_policy(), None)`; it applies. An `AdmitWake` is refused `task-epoch-undefined`.
    - `a_dead_goal_still_ends_when_its_named_agent_is_terminated` (Review Focus 4). Take an existing goal with no epoch running, terminate `agent_id()`, and settle. The root ends `(Cancelled, CancellationRequested { reason: "agent-terminated" })`.

- [ ] **Step 3: Run the tests and see them fail**
  - Run:
    - `cargo test -p rakka-agent --all-features --lib epoch_runnable_tests`
    - `cargo test -p rakka-agent --all-features --test epoch_ownership`
  - Expected:
    - The inline tests do not compile, because `epoch_spec_runnable` is missing.
    - In the integration suite, the creation-refusal tests, the `AdmitWake` test and every promotion test fail: the goal is created, or an epoch is admitted.
    - These pass already and are guards: `a_human_owned_root_with_an_agent_owned_epoch_is_created`, `a_goal_without_an_epoch_spec_is_unchanged` and `a_dead_goal_still_ends_when_its_named_agent_is_terminated`.
    - Record the outcome of each test.

- [ ] **Step 4: Implement**
  1. **The variant** and its `code()`, its `Display`, and its place in any exhaustive match over the variants.
  2. **`epoch_spec_runnable`.**
  3. **The `create_task` check.** It refuses when `creation.goal_mode.continuous()` has an epoch whose definition is not agent-owned.
  4. **`admit_wake`.** It refuses with the variant when the task is continuous, has an epoch spec, and `!epoch_spec_runnable(task)`. The refusal comes before any controller call. A missing spec is left to `EpochUndefined`, as today.
  5. **`apply_epoch_result`.** Release with `release_ended` instead of `release_within`, and skip `promote_admittable_within`, when `!epoch_spec_runnable(task)`. Follow how the `ended` branch handles a `NotActive` wake. The settlement, the escrow return and the lifecycle observation stay as they are.
  6. **`complete_wake_occurrence`.** Do the same with its release.
  7. **`resume_continuous_goal`, `activate_goal`, `resume_goal`.** Skip the `promote_admittable_within` call, so `promoted = None`, when `!epoch_spec_runnable(task)`.
  8. **The grep.** Run `grep -n "\.admit(\|admit_within(\|promote_admittable\|release_within(" crates/rakka-agent/src/task.rs`. Every hit outside the doors above is guarded the same way, or answers in the ledger why it cannot admit (Review Focus 5).
  9. **Doc comments.** Each touched function's doc says what holds now. `AgentEpochSpec`'s doc in `goal.rs` says the definition must be agent-owned.

- [ ] **Step 5: Run the tests and see them pass**
  - Run:
    - the two commands from Step 3;
    - `cargo test -p rakka-agent --all-features --test epoch_admission --test epoch_admission_ledger --test epoch_lifecycle --test ended_goal_epoch_result --test goal_lifecycle --test goal_contract --test wake_scanner --test cancel_closes_the_wake_gate --test agent_terminate`.
  - Expected: all pass.

- [ ] **Step 6: Run the whole crate, the stack guard, clippy and fmt**
  - Run:
    - `cargo test -p rakka-agent --all-features > <scratch> 2>&1; echo "exit=$?"`
    - `cargo test -p rakka-example-coordination-capability-acceptance --all-features --test stack_margin`
    - `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`
    - `cargo fmt --all -- --check`
  - Expected: exit 0, and every result ok.

- [ ] **Step 7: Falsify.** Make each break, run `epoch_ownership`, record which tests fail, then restore the file and `touch` it.
  - F1, drop the `create_task` check: the two creation-refusal tests fail.
  - F2, drop the `admit_wake` guard: the `AdmitWake` test fails.
  - F3, drop the guard on the epoch-result release: the result test and the `Parallel` test fail.
  - F4, drop the `CompleteWakeOccurrence` guard: its test fails.
  - F5, drop each resume or activation guard in turn: its own test fails.
  - F6, answer the result with an error instead of releasing without promotion: the result test fails, because the result is refused.

- [ ] **Step 8: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/src/goal.rs crates/rakka-agent/tests/epoch_ownership.rs
git commit -m "Refuse a human-owned epoch definition, and let an existing one admit nothing (issue #238)" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 2: Docs

**Files:**
- `docs/rakka-compatibility.md`: a new #238 entry after the #236 entry.
- `CHANGELOG.md` `## Unreleased`: one `### Changed` bullet, one `### Added` bullet for the variant, and one `### Validation` bullet.
- `docs/rakka-agents.md`: in the continuous-goal paragraphs, add that the epoch definition must be agent-owned.
- `docs/plans/rakka-agent/spec.md` §8.2: say an epoch definition MUST be agent-owned.
- The design's §7 "As built".

**Interfaces:**
- Consumes: Task 1's behaviour, its test names, and its ledger lines (RED/GREEN, falsification, grep result).

- [ ] **Step 1: Write the compatibility entry,** shaped like the #236 entry. It covers:
  - What changes: the code, both creation doors, the six admitting doors and how each answers;
  - What a deployment sees: an existing goal admits nothing, its running epochs settle, a parked occurrence stays parked, the root stays open until a `Cancel` or the #236 terminate path;
  - What a host meets: no host or Studio change, and Host's fixture is agent-owned;
  - Mixed builds;
  - Not covered.
- [ ] **Step 2: Update the CHANGELOG, the guide, spec §8.2, and the design's As built.** As built records the rulings, the proof rows with their tests, the falsification results and the grep result.
- [ ] **Step 3: Run the doc-parsing checks**
  - Run:
    - `cargo test -p rakka-agent --all-features --test compatibility_currency --test product_doc_currency --test recovery_scenario_roster`
    - `cargo test -p rakka-agent-knowledge-graph --all-features --test compatibility_currency`
    - `cargo test -p rakka-testkit --all-features --test repository_hygiene`
    - `cargo doc -p rakka-agent --no-deps --all-features`
    - `cargo fmt --all -- --check`
  - Expected: every result ok, and no new doc warnings.
- [ ] **Step 4: Commit**

```bash
git add CHANGELOG.md docs/
git commit -m "Document that a continuous goal's epochs must be agent-owned (issue #238)" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```
