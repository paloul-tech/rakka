# A graph write never changes an ended run (issue #290)

**Status:** approved by the owner on 2026-12-22. The owner picked approach A and answered the builder check's two questions (§8) the same day. **Branch:** `ended-run-graph-writes`, off `main` at `bafa40b2`.

## 1. Intent

A graph run's record holds two things: the run's status (`AgentRunState.status`) and the compiled graph's state (`AgentRunState.graph_state`). The run can end without its graph ending:
- `fail_run` sets `Failed`;
- `complete` sets `Completed`;
- the runner's own `cancel`, reached through `parts_mut`, sets `Cancelled`.

None of the three touches the graph. rakka.host relies on that for `fail_run`.

Today `AgentStepRunner::update_graph_state` (`runner.rs:984`) refuses a write on an ended run only when the new graph state is non-terminal. A terminal graph state skips the check and sets the run's status and `completed_at` from the graph. The probe recorded in issue #290 showed `Failed` → `Completed`, `Completed` → `Cancelled`, `Completed` → `Failed` and `Cancelled` → `Completed`, each recovered from the store. So a failed run can be recorded as a success. The run record is the correctness source (CLAUDE.md: "durable run + inbox/outbox state is"), so this is a false outcome in durable state, not a reporting slip.

`Compensating` has the same hole. It is entered only from `Failed` (`runner.rs:956-981`), yet a non-terminal graph write moves it to `Running`, and a terminal one ends it with the graph's status, `Completed` included.

A second defect turned up in the same code while preparing this design. It was reproduced on `bafa40b2` with a throwaway probe (`zz_probe_290_recovery_wedge.rs`, not committed):
- `AgentRunCore::schedule_graph_node_effect` on a run that `fail_run` ended, with the node still `Running`, commits the effect to the outbox and is then refused by the runner. The entry stays due: `due_effects` returned 1.
- From then on, every `AgentRunCore::recover` of that run fails `invalid-transition`. Recovery's relink pass (`reconcile_recovered_graph_effects`, `run_core.rs:319`) finds the unlisted entry, links it into the still-running graph, and writes a non-terminal graph state, which the runner refuses on an ended run.
- An `AgentRunActor` over that run fails in `started` (`runtime.rs:868-873`), and every ask to it goes unanswered (`ask reply channel was dropped`). A sharded run would fail every activation the same way.

`complete_graph_node` and `start_graph_iteration` have the same shape: they settle the cancelled nodes' outbox entries before the runner sees the write. On an ended run, once the runner refuses terminal writes, they would settle entries for a write that never lands.

**Term used below.** A run is **closed to graph writes** when its status is `Completed`, `Failed`, `Cancelled` or `Compensating` (owner, §8.2). Every other status is live: `Accepted`, `Running`, the three `WaitingFor*` statuses, and `Cancelling`.

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - A closed run refuses every graph write that would change its record, terminal or not. Its `status`, `completed_at`, graph state and revision stay as they were.
  - A write whose graph state equals the stored one is accepted on a closed run and writes nothing (owner, §8.1). This is the bridge's no-op for a late or duplicate callback, which rakka.host persists.
  - The refusal is the one a non-terminal graph write already gets on an ended run: `AgentRunEngineError::InvalidTransition`, transition `GraphUpdated`, code `invalid-transition`. Through the core and the actor it arrives wrapped in `AgentRunRuntimeError::RunEngine`, as it does today.
  - The graph runtime's methods, which the core's graph methods and the actor's graph commands use, refuse a closed run **before** they write anything: no outbox entry committed, no entry settled.
  - Recovery never writes a closed run's record, so what a closed run's outbox holds cannot stop it from recovering. That includes runs already in that state on disk.
- **Non-goals.**
  - `fail_run`, `complete` and the runner's `cancel` still leave the graph as it is. The issue's option 3 was dropped because rakka.host reads a park still `Waiting` on a `Failed` run to tell an expired park from a cancelled one (`rakka-host-workflow/src/reconciliation.rs:535-548`).
  - No repair of a record already overwritten. Its earlier status is not recorded anywhere (`fail_run` keeps no code), so there is nothing to restore it from.
  - Outbox entries a run had in flight when `fail_run` or `complete` ended it still stay due, as today. rakka.host fences them with `NODE_RUN_TERMINAL`. Only a `Cancel` settles a run's outbox (issue #228). This design adds no settle.
  - `AgentGraphEffectBridge` is given a graph state, not the run, so it cannot see the run's status. Its public methods (`schedule_node_effect`, `accept_and_apply_*`, `settle_cancelled_nodes`, `open_node_human_checkpoint`) are not changed. An owner composing a write through `parts_mut` gets the runner's answer at its `update_graph_state`. It also gets a public check it can run first (§4.3).
  - What a non-terminal graph write does to the other live statuses (`Accepted`, `WaitingFor*`) is unchanged.
  - A cancellation requested during compensation (`Compensating` → `Cancelling` through `request_cancellation`) makes the run live again, like any `Cancelling` run, so its graph can end it. That takes `fail_run`, `begin_compensation`, `request_cancellation` and a graph ending before `Cancel`, and nothing in rakka or rakka.host combines compensation with a graph run.
- **Anti-goals.**
  - No change for a live run's graph writes, an unchanged write included. The existing suites stay green unchanged, apart from tests that pin today's overwrite.
  - No new error code, error variant, durable field, status or schema version.
  - The core's `cancel` keeps working as it does (#227, #228). After it, a late completion is still refused.
  - A `Cancelling` run whose graph ends still ends with the graph's status, as documented at `runner.rs:1020-1021`.

## 3. Approaches

- **A. Refuse every graph write on an ended run.** Chosen by the owner. The record stays exactly as it ended. What rakka.host reads off a run is unchanged. The owner's answers in §8 refine it: a write that changes nothing is accepted, and `Compensating` counts as ended.
- **B. Record a terminal graph state on an ended run but keep the run's status and `completed_at`.** Rejected. The record would disagree with itself (graph `Completed`, run `Failed`). A late graph failure or completion would also cancel nodes that were still parked, which changes what rakka.host reads after a crash.
- **C. Make `fail_run` and `complete` end the graph too** (the issue's option 3). Dropped before the choice: it breaks rakka.host's reading of an expired park.

Within A, where the up-front refusal lives:
- **A1, in each graph runtime method that writes through the runner** (`runtime.rs`). Chosen. The core's graph methods all delegate there, so do the actor's, and so does an owner that uses `AgentGraphRuntime` directly.
- **A2, in the core's methods only.** Rejected: `AgentGraphRuntime::schedule_node_effect` is public and commits the outbox entry before the runner checks.
- **A3, in the runner only.** Rejected: the outbox writes happen before the runner is reached. That is the side-effect half of this defect.

## 4. Design

### 4.1 The runner

- **`update_graph_state` on a closed run:**
  - If the given graph state equals the stored one (`AgentGraphRunState` is `PartialEq`), the write is accepted and **nothing is written**. The answer is a `GraphUpdated` transition whose previous and next status are the stored status, with the stored revision and state.
  - Any other graph state is refused, terminal or not. One reason text covers every case, worded so it no longer says "non-terminal".
  - The given state's schema check still runs first, as today.
- **A live run is unchanged.** Its non-terminal branch still keeps `Cancelling` and sets `Running` for every other live status. Its terminal branch still sets the run's status from the graph. A write that changes nothing still writes, as today.
- **`cancel_with_graph_state`** is unchanged. It already requires `Cancelling`.

### 4.2 The graph runtime and the core

- Each `AgentGraphRuntime` method that persists a graph transition checks the run before the scheduler runs. The order is:
  1. the plan check (`validate_graph_plan_matches_runner`);
  2. the graph read (`current_graph_state`);
  3. the closed-run check;
  4. the scheduler.

  The graph read writes nothing, so the check still comes before any write. A run with no record or no graph keeps answering `missing-graph-state`, as today. That is my call from the builder check: no code changes beyond the one named below.
- The methods are:
  - `mark_ready_nodes`, `start_node`, `record_node_inputs`, `complete_node`, `schedule_node_effect`;
  - the crate-private `complete_node_settling`, `start_iteration_settling` and `complete_iterator_with_outputs`.
- `start_graph_run` is not a write on an existing run, and keeps its own rules.
- **These are commands, so the check refuses even a command whose result would change nothing.** It runs before the scheduler, so it cannot know the result. Today `mark_graph_ready` after `fail_run` is already refused, so this matches. The unchanged-write acceptance in §4.1 is for owners persisting a bridge outcome.
- **A refusal-order change.** A graph command on a closed run now answers `invalid-transition` before the scheduler looks at the graph, where today a scheduler error can come first. For example, after the core's `cancel`, `complete_graph_node` answers the scheduler's "graph is already terminal" today and will answer `invalid-transition`. The compatibility entry names this.
- `AgentRunCore`'s graph methods need no change of their own: they delegate to the runtime. The actor's graph commands go through the core.

### 4.3 A public check for composed writes

- `AgentStepRunner` gets a public method:
  - It returns `Ok(())` for a live run, and the §4.1 refusal for a closed run.
  - Section 4.2 uses it.
  - An owner composing a write through `parts_mut` can call it before touching the outbox.
- `AgentRunParts`'s contract (`run_core.rs:63-69`) and `parts_mut`'s documentation gain two rules:
  - A composed write that changes the outbox and then persists through `update_graph_state` checks the run first, or it may leave an outbox change behind a refused write.
  - On a closed run, persisting a bridge outcome that changed nothing is accepted and writes nothing.

### 4.4 Recovery

- `reconcile_recovered_graph_effects` returns before reading the outbox when the run is closed. A closed run accepts no changing graph write, so a relink there has no use, and today it is the write that wedges recovery.
- A run already wedged on disk recovers after the upgrade. Its stray entry stays due, like any entry `fail_run` left (§2 non-goals).
- A live run's relink, including a `Cancelling` run's, is unchanged.

### 4.5 rakka.host (read only, not changed)

- **Its write paths:**
  - graph writes go through `parts_mut().runner.update_graph_state` (`driver/substrate.rs:834-845`);
  - effect scheduling goes through the core (`substrate.rs:1287`);
  - core recovery goes through the core's `recover` (`substrate.rs:736`, `entity/mod.rs:863`).
- **Its cancel** is the core's own `cancel` since its A23 work (`driver/mod.rs:525-535`). The issue #228 compatibility entry still describes the host's older `cancel_graph` route; do not repeat that claim.
- **It makes graph writes on a run that ended earlier in the same pass.** Its driver checks for a terminal status before each round (`driver/mod.rs:499-502`), but not between the results it applies within a round. No `fail_run` is needed. The builder check found this, and I confirmed it by reading:
  - It applies every result of one dispatch pass in a loop, with no terminal re-check between them (`driver/effects.rs:134-149`).
  - It persists every bridge outcome it gets, including the bridge's no-op (`driver/substrate.rs:1455-1489`; `apply_decision` at `:1431-1452`).
  - The sequence: two sibling effects are due in one pass. A definitive failure for the first fails the graph, cancels the sibling and ends the run `Failed`. The sibling's result then gets the bridge's no-op (`effect_bridge.rs:2286-2291`), which carries the terminal graph unchanged, and the host persists it.
  - Today that write is accepted, bumps the revision and moves `completed_at`. Under §4.1 it is accepted and writes nothing.
  - `record_park` and `heal_lost_outcomes` loop the same way.
- **What changes for it:**
  - A write that would change an ended run is refused instead of overwriting its status. The host meets this only if a `fail_run` lands between its terminal check and a write. It already meets the same refusal there today for a non-terminal write.
  - Its no-op persists on an ended run no longer bump the revision or move `completed_at`.
  - Its core recovery can no longer be wedged by an entry stranded on an ended run.
  - Its reading of parks on a `Failed` run is unchanged.
  - It never calls `begin_compensation`, so the `Compensating` rule does not reach it.

## 5. Proof

- **Each order from the issue's probe is refused, and the record is unchanged** (status, `completed_at`, graph state, revision). The orders are `fail_run`, `complete` and the runner's `cancel`, each followed by a write that ends the graph. Each is covered three ways:
  - through the core (`complete_graph_node` on the terminal node);
  - through the actor (`FailRun`, then `CompleteGraphNode`);
  - through `update_graph_state` directly, with a cancelled graph and a failed graph (`cancel_graph_run`, `fail_node`).
- **An unchanged write is accepted and writes nothing:**
  - On a run its own graph ended, and on a run `fail_run` ended: `update_graph_state` with the stored graph state answers `Ok`, with the stored status and revision, and the store's revision does not move.
  - The host-shaped sequence: two sibling effects. A definitive failure is applied through the bridge and persisted, then the sibling's `EffectFailed` no-op is persisted. The second persist is accepted and writes nothing, and the run stays `Failed` with its first `completed_at`.
  - A live run's unchanged write still writes.
- **Nothing is written before the refusal:**
  - `schedule_graph_node_effect` after `fail_run` commits no outbox entry;
  - `complete_graph_node` on the terminal node of an ended run, with a sibling's effect in flight, leaves the sibling's entry as it was;
  - `start_graph_iteration` at its bound on an ended run settles nothing.
- **Recovery.** Seed the wedged state: `fail_run`, then a composed write through `parts_mut` that commits an effect for the still-running node, with no graph write. Then:
  - a fresh core's `recover` succeeds and leaves the revision unchanged;
  - an actor over the same stores starts and answers `Snapshot`.
- **`Compensating`.** After `fail_run` and `begin_compensation`:
  - a non-terminal and a terminal graph write are each refused, and the run stays `Compensating`;
  - an unchanged write is accepted and writes nothing;
  - `mark_graph_ready` through the core is refused;
  - recovery with a stray entry succeeds.
- **Still holds:**
  - the non-terminal refusal on an ended run;
  - the core's `cancel` followed by a refused completion, which now answers `invalid-transition`;
  - a `Cancelling` run's terminal node completing the run `Completed`;
  - every live-run graph test.
- **Falsify each guard:**
  - Remove `update_graph_state`'s new refusal: the direct-runner order tests fail. The core and actor order tests still pass, because the runtime refuses first.
  - Remove the unchanged-write acceptance: the unchanged-write tests and the host-shaped test fail.
  - Remove the runtime's up-front check: the nothing-written tests fail, while the status tests still pass on the runner's refusal.
  - Remove the recovery early return: the recovery tests fail.
  - Drop `Compensating` from the closed set: the `Compensating` tests fail.

## 6. Docs

- **`docs/rakka-compatibility.md`:** a new issue #290 entry, in the shape of the recent kernel entries (issues #233 and #228). Its sections:
  - **What was wrong.**
  - **What changes.** Include:
    - the closed set;
    - the unchanged-write acceptance;
    - the refusal-order change from §4.2;
    - the public check;
    - the recovery change.
  - **What a host meets** (§4.5).
  - **Mixed builds and rollback.** Nothing durable changes shape. An older build still overwrites, so a rolled-back replica reopens the defect.
  - **Not covered** (§2 non-goals).
- **Rustdoc:**
  - `update_graph_state`'s rustdoc states the rule;
  - the `AgentRunParts` and `parts_mut` docs gain the composed-write rules (§4.3).
- **`CHANGELOG.md`:**
  - one line under "Fixed" for the overwrite and the recovery wedge;
  - one under "Changed" for `Compensating`, the unchanged-write rule and the public check.

## 7. Left to the builder

- The public check's name.
- The refusal's reason text.
- Test fixtures (a plan with a sibling effect beside a reachable terminal node) and the test file layout.
- The doc wording.

## 8. Owner decisions (2026-12-22)

- **Approach A:** refuse every graph write on an ended run.
- **§8.1, a graph write that changes nothing on an ended run:** accept it and write nothing (option (a)). The rejected option (b) refused it too, which would have needed rakka.host to stop persisting the bridge's no-op before taking this build.
- **§8.2, `Compensating`:** treat it as ended for graph writes (option (ii)). It refuses graph writes, follows the same unchanged-write rule, and recovery leaves it alone. The rejected option (i) kept `Compensating` through non-terminal writes but let a terminal graph write end the run, `Completed` included. If graph-driven compensation is ever wanted, the rule can be loosened then.
