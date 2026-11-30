# A continuous goal's epochs must be agent-owned (issue #238)

**Status:** the owner chose option A of #238 on 2026-11-30, and also chose that an existing goal's next epoch is refused, failing closed. The short design below awaits approval. **Branch:** `refuse-human-owned-epochs`, off `main` at `ef00e6e6`.

## 1. Intent

An epoch spec's definition can be human-owned, and nothing refuses it. Such an epoch names an agent through `assignee` that is never assigned the work, because a person submits its result. When that agent is terminated (#231, #236), two things go wrong:

- the open epoch is not cancelled, so the goal waits on a person;
- once the person finishes, the root's next idle settle cancels the whole goal `agent-terminated`, because of an agent that did none of the work.

The epoch contract describes "the typed work each admitted occurrence executes as a finite child task and run" (`AgentEpochSpec`, `goal.rs`). Only an agent-owned definition has a run. So the human-owned epoch is a meaningless state, and this change removes it instead of giving it a meaning.

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - No new continuous goal can have a human-owned epoch definition, through either creation door: the `Create` command, or a delegated child's `Creation` exchange.
  - An existing goal with one starts no further epoch, by any door. It fails closed, as a goal with no epoch spec does today (`EpochUndefined`).
- **Non-goals.**
  - An epoch already running is not touched. A person still finishes it, and its result settles as it does today.
  - A goal that can no longer start epochs is not ended automatically. An operator ends it with `Cancel`, as for a goal with no epoch spec.
- **Anti-goals.**
  - **Refusing must never fail an epoch result's acceptance.** A refused result would leave the epoch's escrow unreturned and the root wedged.
  - **No durable shape changes.**
  - **No other refusal changes.** A human-owned *root* control task stays valid: only the epoch definition must be agent-owned.

## 3. Approaches

- **A. Refuse at creation, and fail closed for existing goals.** Chosen by the owner (#238).
- **B. Ignore a human-owned epoch's assignee,** so a terminate never ends such a goal. Not chosen.
- **C. Cancel an open human-owned epoch when its named assignee is terminated.** Not chosen.

## 4. Design

### 4.1 Creation refuses

`create_task` already refuses a continuous goal mode with no goal (`task-continuous-without-goal`). Beside that check, it refuses a continuous goal mode whose epoch spec's definition is not agent-owned, with a new `AgentTaskError::EpochNotAgentOwned`, code `task-epoch-not-agent-owned`. Because both creation doors call `create_task`, both refuse, and a refused creation commits nothing.

- **Variant.** `AgentTaskError` is `#[non_exhaustive]`, so the new variant is source-compatible.
- **Message.** It names the epoch definition's id and says why: an epoch is a child task and run, which only an agent-owned definition has.
- **No epoch spec at all** stays valid at creation, as today. Admission still fails closed on it with `EpochUndefined`.

### 4.2 An existing goal starts no further epoch

Here "admits" means: an occurrence enters the active list, and its epoch's `Creation` is owed. A root whose epoch spec is human-owned admits no occurrence through any of the six doors that can admit one today:

1. **`admit_wake`** (`AdmitWake`). Refused with `task-epoch-not-agent-owned` before the controller changes anything, so it records nothing. That is how a refused admission answers today: `EpochUndefined` refuses the whole transition.
2. **`apply_epoch_result`** (the epoch-result exchange). The result is accepted and settled as today. Its occurrence is released **without a promotion**, through the controller's existing `release_ended`, the path an ended goal takes (#181). The result's acceptance never fails on this.
3. **`complete_wake_occurrence`** (`CompleteWakeOccurrence`). It releases without promoting, in the same way. The command still applies, so an operator's hand release keeps working.
4. **`resume_continuous_goal`**, 5. **`activate_goal`** and 6. **`resume_goal`**. Their own transition still applies (the gate resumes, the goal activates), and the promotion step admits nothing.

**An occurrence already parked stays parked,** as one does behind an ended goal's last epoch. An epoch already running runs to its end. Every other door that can admit an occurrence must answer the same way, and the plan finds any by grepping for the controller's admitting calls (`admit`, `admit_within`, `promote_admittable*`, `release_within`).

The predicate is one pure function, for example `epoch_spec_runnable(task) -> bool`. It says whether the continuous goal's epoch spec exists and its definition is agent-owned. Every door asks it. The `EpochUndefined` behaviour of `owe_epoch_creation` is unchanged.

### 4.3 What changes for a deployment

- A new continuous goal with a human-owned epoch definition is refused at creation, `task-epoch-not-agent-owned`. So is a delegated continuous child.
- An existing such goal:
  - refuses `AdmitWake` with the same code;
  - promotes nothing on any release, resume or activation;
  - still accepts its running epochs' results.
- Its root stays open, as a goal with no epoch spec does, until a `Cancel` ends it, or, when its named agent is terminated, #236's idle-root step does.
- Neither rakka.host nor Studio is affected. Host's continuous-goal fixture uses an agent-owned epoch definition, and neither drives continuous goals yet.
- No durable shape changes.
- **Mixed builds.** An older replica still creates and admits such goals, and a newer one refuses them.

## 5. Calls I made

- **The code is `task-epoch-not-agent-owned`.** It is one variant, used at creation and at admission alike.
- **The promotion doors release without promoting, rather than erroring** (§2's anti-goal). This reuses #181's `release_ended`.
- **A dead goal is left open** for an operator's `Cancel`, as with `EpochUndefined`, not cancelled automatically.
- **A human-owned root is still valid.** Only the epoch definition is checked.

## 6. Proof (to be pinned by the plan)

| Claim | Test |
|---|---|
| `Create` refuses a continuous goal whose epoch definition is human-owned, and commits nothing | `create_refuses_a_human_owned_epoch_definition` |
| A delegated continuous child's `Create` is refused the same way (§7.6) | `a_delegated_continuous_child_with_a_human_owned_epoch_is_refused` |
| A human-owned root with an agent-owned epoch is still created | `a_human_owned_root_with_an_agent_owned_epoch_is_created` |
| An existing such goal refuses `AdmitWake` and records nothing | `an_existing_human_owned_epoch_goal_refuses_a_wake` |
| Its running epoch's result is accepted and promotes nothing, so a parked occurrence stays parked | `its_running_epochs_result_is_accepted_and_promotes_nothing` |
| `CompleteWakeOccurrence`, `ResumeContinuousGoal`, goal activation and goal resume apply and admit nothing | one test per door |
| A goal with no epoch spec is unchanged (`EpochUndefined`) | existing tests |

An "existing" goal is one whose stored record is rewritten in the test, the way the suite already builds an older build's record.

## 7. As built

Built natively from `docs/superpowers/plans/2026-11-30-refuse-human-owned-epochs.md`, on branch `refuse-human-owned-epochs`: Task 1 is the code, Task 2 the docs.

### 7.1 What was built

- **The variant.** `AgentTaskError::EpochNotAgentOwned { definition }`, code `task-epoch-not-agent-owned`. Its message names the definition.
- **Creation.** The check sits in `create_task` directly after `ContinuousWithoutGoal`.
- **The predicate** is `human_owned_epoch(task) -> Option<&AgentTaskDefinition>`. It names the epoch definition only when the spec exists and is not agent-owned (§7.2).
- **The doors:**
  - `admit_wake` refuses before the controller is touched.
  - `apply_epoch_result` and `complete_wake_occurrence` release with `release_ended` when the predicate names a definition.
  - `resume_continuous_goal`, `activate_goal` and `resume_goal` skip their promotion.
- **The grep.** Every admitting call in `task.rs` is one of `admit_within`, `release_within` and `promote_admittable_within`, and each is guarded. In `wake.rs`, only those three public calls reach `admit_binding`.
- **`AgentEpochSpec`'s doc** (`goal.rs`) states the rule.

### 7.2 Corrections to this design

**A missing epoch spec keeps today's answer at every door.** §4.2 named the predicate `epoch_spec_runnable`, false for a missing spec as well as for a human-owned one. Guarding the promotion doors with it would have changed a missing spec's promotion from an `EpochUndefined` refusal to a silent no-promotion. That contradicts this design's own "the `EpochUndefined` behaviour of `owe_epoch_creation` is unchanged". The existing `task::epoch_result_tests::a_refused_epoch_result_persists_no_partial_mutation` caught it, because it uses a missing spec to inject a mid-sequence failure. The predicate became `human_owned_epoch`, which names only an existing non-agent-owned spec, so a missing spec behaves exactly as before.

### 7.3 Rulings

- **Where the tests live.**
  - The predicate's unit tests sit in the existing `lifecycle_agent_tests` module, which already builds continuous roots.
  - The `ResumeGoal` door's test sits in `epoch_admission_ledger.rs`, next to the budget-park setup it needs.
  - The stored-record rewrite is shared, as `common::make_epoch_definition_human_owned`.
- **The promotion tests use a control root with an unbounded ledger,** as the #198 suite does. With the default ledger, a goal cannot pay for a second epoch while the first holds its budget. So the hand-release test passed before the fix for the wrong reason, and the `Parallel` test admitted only one epoch.

### 7.4 Proof

Every row of §6 holds:
- `crates/rakka-agent/tests/epoch_ownership.rs` has 13 tests after the review fixes (§7.6);
- `resume_goal_applies_and_admits_nothing_for_a_human_owned_epoch` is in `epoch_admission_ledger.rs`;
- the inline tests are `a_human_owned_epoch_is_named`, `an_agent_owned_epoch_is_not_named`, `a_missing_epoch_spec_is_left_to_epoch_undefined` and `a_finite_task_is_not_named`.

**RED.** The inline tests did not compile, because the predicate was missing. Eight of the 11 integration tests failed: the goal was created, or an epoch was admitted. Three passed as guards: the agent-owned epoch's root is created, the no-spec goal is unchanged, and the dead goal still ends on a terminate. The `ResumeGoal` door test failed too, with `(3, 2, 1, 0)` against `(2, 2, 0, 1)`.

**GREEN.** The whole `rakka-agent` crate passes: 153 binaries, 2,158 tests. So do the stack-margin guard, clippy with `-D warnings`, and fmt.

### 7.5 Falsification

| Break | Tests that failed |
|---|---|
| F1: drop the `create_task` check | `create_refuses_a_human_owned_epoch_definition`, `a_delegated_continuous_child_with_a_human_owned_epoch_is_refused` |
| F2: drop the `admit_wake` guard | `an_existing_human_owned_epoch_goal_refuses_a_wake` |
| F3: let the epoch result promote | `its_running_epochs_result_is_accepted_and_promotes_nothing`, `under_parallel_a_release_admits_none_of_the_parked` |
| F4: let `CompleteWakeOccurrence` promote | `complete_wake_occurrence_applies_and_admits_nothing` |
| F5a/b/c: let each resume or activation promote | its own test |
| F6: refuse the result with an error instead of releasing it | the result test and the `Parallel` test |

### 7.6 Final review fixes

The whole-branch review (most capable model, range `ef00e6e6..c409d735`) found no critical issue, one important behaviour issue and several smaller ones. They were fixed in one pass, and each test that pins a fix failed first, or is marked below as a pin.

- **`AdmitWake` now refuses only a delivery that would admit,** for parity with `EpochUndefined`. §4.2's door 1 refused every delivery before the controller was touched. So a delivery the goal would not admit anyway was refused too, and the wake scanner kept its entry pending and re-sent it for good, holding back the goal's later entries and spending the scanner's shared batches. That covered a delivery barred by a retired or expired gate, one fenced by an obsolete schedule revision, and a duplicate. A goal with no epoch spec refuses only an admitting delivery.
  - Ruling: `admit_wake` skips its pre-admission promotion for such a goal, as the other doors do, and refuses with `EpochNotAgentOwned` only when the fresh disposition is an admission. The refused transition still records nothing. The owner chose to "refuse their next epoch, failing closed", and §2 promised parity with a goal that has no epoch spec. Refusing before the controller was touched was my placement.
  - Cost if wrong: a non-admitting delivery to such a goal is recorded. A coalesce behind its running epoch leaves a parked occurrence that is never promoted.
  - Tests:
    - `a_wake_the_goal_would_not_admit_is_recorded_not_refused`: a retired goal's delivery is `Barred` and its entry marked terminal. It was refused before the fix.
    - `an_admitting_wake_to_such_a_goal_is_rejected_and_stays_pending`: a pin. The scanner re-sends a refused admitting delivery on its next pass, as for `EpochUndefined`.
  - The compatibility entry, the guide and the CHANGELOG now say that the scanner keeps such a delivery pending. A host stops scheduling such a goal, cancels its timer entries and `Cancel`s it.
- **Two split doc comments.** `human_owned_epoch` had been inserted between `owe_epoch_creation`'s doc and its function, and `make_epoch_definition_human_owned` between `terminate_agent_in`'s. Each now sits above the doc block it split.
- **The `Parallel` test now proves its name.** It uses `with_bounded_catch_up(2)` so two occurrences park, asserts `(Active, 2, 0, 2, 2)`, frees both places with two results, and asserts `(Active, 2, 2, 0, 2)`.
- **"Records nothing" is pinned.** The `AdmitWake` test asserts that the stored record's revision is unchanged across both refusals.
- **The creation doors were misnamed.** §2, §4.1 and the §6 row named a delegated child's `Creation` exchange. In fact a continuous child can be created only by a `Create` carrying delegation provenance, which is what the test drives. The `Creation` exchange carries finite epochs, and the A2A service builds only finite tasks. Both doors reach `create_task`.
- **Doc wording.** These are fixed:
  - a CHANGELOG sentence whose "such a goal" pointed at the no-spec goal;
  - the guide's missing "once no epoch runs";
  - `release_ended`'s doc, which said it served only an ended goal.
