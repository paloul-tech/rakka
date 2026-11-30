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
| A delegated continuous child's `Creation` exchange is refused the same way | `a_delegated_continuous_child_with_a_human_owned_epoch_is_refused` |
| A human-owned root with an agent-owned epoch is still created | `a_human_owned_root_with_an_agent_owned_epoch_is_created` |
| An existing such goal refuses `AdmitWake` and records nothing | `an_existing_human_owned_epoch_goal_refuses_a_wake` |
| Its running epoch's result is accepted and promotes nothing, so a parked occurrence stays parked | `its_running_epochs_result_is_accepted_and_promotes_nothing` |
| `CompleteWakeOccurrence`, `ResumeContinuousGoal`, goal activation and goal resume apply and admit nothing | one test per door |
| A goal with no epoch spec is unchanged (`EpochUndefined`) | existing tests |

An "existing" goal is one whose stored record is rewritten in the test, the way the suite already builds an older build's record.
