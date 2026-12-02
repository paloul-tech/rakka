# Wake Wait Segments Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A continuous goal's root task records its wait between epochs as a
`wait` span, closes a linked `wait-resolve` when the wait ends, and emits
`wake-admit` for every committed wake delivery (issue #225).

**Architecture:** The task entity gains a segment sink on every driver. The
`AdmitWake` arm closes `wake-admit` after its commit. A wait marker
(`Some(admitted count)` while the root is waiting) is compared before and
after every committed task transition; a change closes `wait` and/or
`wait-resolve`. The park's span identity is derived at both ends from the
task's context, the task scope key and the count, so nothing is stored.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent` (task entity, testkit,
observability, OTel mapping), `rakka-a2a` (A2A service task stores).

**Spec:** `docs/superpowers/specs/2026-12-01-wake-wait-segments-design.md`

## Global Constraints

- No durable field on the task, the controller, the timer entry or the binding. Segments are observability only (17.1): nothing durable reads them.
- A duplicate reply (`AgentTaskEntityReply::Duplicate`), a replay or a refusal closes no segment. A committed `AgentWakeDisposition::Duplicate` closes a `wake-admit` (disposition `duplicate`).
- Every new span attribute key goes into `AGENT_SPAN_ATTRIBUTE_KEYS` **and** both lists (span and log) of `transform/allowlist` in `docs/plans/rakka-agent/kubernetes-agent-otel-collector-topology.yaml`.
- Wait kind value: `wake`. Span names: `rakka.agent.wake.wait`, `rakka.agent.wake.wait.resolve`; `rakka.agent.wake.admit` already exists. The `children` kind keeps `rakka.agent.run.wait` and `rakka.agent.run.wait.resolve`.
- Wait-resolution values: `admitted`, `ended`.
- Park identity material, in this order: `["wait", "wake", <AgentTaskScope::key()>, <admitted as decimal>]`, through `agent_durable_span_identity(&task.telemetry, …)`.
- All three segments are children of `AgentTask::telemetry`; causes are links (`parked-wait`, `resume-request`). Identity: `AgentSegmentIdentity::of_task(scope)` with `goal` set from the task.
- `AdmitWake`'s new field: `#[serde(default)] telemetry: AgentTelemetryContext`, never persisted, sanitized where it is read.
- Workspace lints: every public item has a doc comment; `clippy -D warnings` must pass.
- Run `cargo clean` between tasks (disk pressure), never while a subagent's cargo run may be live.
- Per-crate test runs, not the one-shot workspace run; capture `scripts/validate.sh`'s exit code from a file, not through `tail`.

## Review Focus

1. **A `Parallel` overlap policy root with two epochs running.** The first release leaves one running: no `wait`. The second release parks. Test in Task 3.
2. **An epoch creation refused by its target** (for example an unknown or terminated epoch agent). If the refusal's settlement frees the slot, it is a park through `drive_pending_exchanges`; if not, nothing. Task 3 finds out which, tests it, and records the answer in the spec's section 10.
3. **Two roots created inside one request share a trace context.** Their parks at the same count must get different span ids. Unit test in Task 3.
4. **A suspended idle root resumed with nothing parked.** Nothing closes; the original wait stays open and the next admission resolves it under the original count. Test in Task 3.
5. **A crash between the commit and the segment close, then a re-drive.** The re-driven call answers from the journal and closes nothing a second time. Test in Task 3 (the "settle pass fails" row), using `conflict_from` or the fixture's crash points.

---

### Task 1: Wake wait vocabulary and span mapping

**Files:**
- Modify: `crates/rakka-agent/src/observability.rs` (beside `AGENT_WAIT_KIND_CHILDREN` and the `SEGMENT_ATTR_*` constants near line 2363)
- Modify: `crates/rakka-agent/src/otel.rs` (`AgentGenAiOperation`, its `span_name`/`span_kind`, `genai_operation`, the `ATTR_RAKKA_AGENT_*` aliases, `AGENT_SPAN_ATTRIBUTE_KEYS`, the in-module name table near line 1409)
- Modify: `crates/rakka-agent/src/lib.rs` (re-exports)
- Modify: `docs/plans/rakka-agent/kubernetes-agent-otel-collector-topology.yaml` (both allowlist lists)
- Test: `crates/rakka-agent/tests/otel_span_mapping.rs`

**Interfaces:**
- Produces:
  - `pub const AGENT_WAIT_KIND_WAKE: &str = "wake";`
  - `pub const SEGMENT_ATTR_WAKE_TRIGGER: &str = "rakka.agent.wake.trigger";`
  - `pub const SEGMENT_ATTR_WAKE_DISPOSITION: &str = "rakka.agent.wake.disposition";`
  - `pub const SEGMENT_ATTR_WAIT_RESOLUTION: &str = "rakka.agent.wait.resolution";`
  - `pub const AGENT_WAIT_RESOLUTION_ADMITTED: &str = "admitted";` and `pub const AGENT_WAIT_RESOLUTION_ENDED: &str = "ended";`
  - `ATTR_RAKKA_AGENT_WAKE_TRIGGER`, `ATTR_RAKKA_AGENT_WAKE_DISPOSITION`, `ATTR_RAKKA_AGENT_WAIT_RESOLUTION` in `otel.rs`, aliasing the three keys.
  - `AgentGenAiOperation::WakeWait` (`rakka.agent.wake.wait`, `INTERNAL`) and `AgentGenAiOperation::WakeWaitResolve` (`rakka.agent.wake.wait.resolve`, `INTERNAL`).

- [ ] **Step 1: Write the failing test** in `otel_span_mapping.rs`, beside `the_child_wait_classes_map_to_the_run_wait_spans`:

```rust
#[test]
fn the_wake_wait_classes_map_to_the_wake_wait_spans() {
    for (operation, label, name) in [
        (AgentSegmentOperation::Wait { kind: AGENT_WAIT_KIND_WAKE }, "wait", "rakka.agent.wake.wait"),
        (AgentSegmentOperation::WaitResolve { kind: AGENT_WAIT_KIND_WAKE }, "wait-resolve", "rakka.agent.wake.wait.resolve"),
        (AgentSegmentOperation::WakeAdmit, "wake-admit", "rakka.agent.wake.admit"),
    ] {
        assert_eq!(operation.as_label(), label);
        let mapped = genai_operation(&operation);
        assert_eq!(mapped.span_name(), name, "{label}");
        assert_eq!(mapped.span_kind(), AgentOtelSpanKind::Internal, "{label}");
    }
    for key in [ATTR_RAKKA_AGENT_WAKE_TRIGGER, ATTR_RAKKA_AGENT_WAKE_DISPOSITION, ATTR_RAKKA_AGENT_WAIT_RESOLUTION] {
        assert!(AGENT_SPAN_ATTRIBUTE_KEYS.contains(&key), "{key} is allowlisted");
    }
}
```

The existing child-kind test must still pass unchanged.

- [ ] **Step 2: Run it to verify it fails**

Run: `cargo test -p rakka-agent --all-features --test otel_span_mapping the_wake_wait_classes`
Expected: compile error (`AGENT_WAIT_KIND_WAKE` not found).

- [ ] **Step 3: Implement** the constants and mapping above. `genai_operation` matches `Wait { kind }` / `WaitResolve { kind }` on `kind == AGENT_WAIT_KIND_WAKE` to pick the wake variants; every other kind keeps `RunWait`/`RunWaitResolve`. Update the `Wait` variant's doc comment ("the only one written today"). Add the three keys to both YAML allowlist lists.

- [ ] **Step 4: Run the mapping and allowlist tests**

Run: `cargo test -p rakka-agent --all-features --test otel_span_mapping --test collector_allowlist`
Expected: PASS.

- [ ] **Step 5: Commit** — `git commit -m "Add the wake wait vocabulary and its span names (issue #225)"`

---

### Task 2: The task entity's segment sink, `AdmitWake`'s trace context, and `wake-admit`

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`
  - `AgentTaskEntityStore` (line ~12338): the field, `with_segments`, a private close helper
  - `apply_once` (line ~12514): the `wake-admit` close beside `record_command_metrics`
  - `AgentTaskEntityCommand::AdmitWake` (line ~14741) and `impl AgentTaskEntityCommand` (line ~14877)
  - `AgentTaskEntity` (line ~15038), `AgentTaskEntityShardingSettings` (line ~15171) and the entity factory (line ~15390)
- Modify: `crates/rakka-agent/src/wake_scanner.rs` (`wake_admission_command`'s literal)
- Modify: `crates/rakka-agent/src/testkit.rs`: `InProcessTaskEntityTransport` (line ~998) and `InProcessWakeDelivery` (line ~1465) gain `with_segments`
- Modify: `crates/rakka-agent/tests/common/mod.rs`: every `AgentTaskEntityStore::new` in `Fixture` wires `self.segments` when set, and the transport and wake delivery the fixture builds get it too
- Modify: every test and example that builds `AdmitWake` as a literal or matches its fields without `..`
- Create: `crates/rakka-agent/tests/wake_admit_segment.rs`

**Interfaces:**
- Consumes (Task 1): `SEGMENT_ATTR_WAKE_TRIGGER`, `SEGMENT_ATTR_WAKE_DISPOSITION`.
- Produces:
  - `AgentTaskEntityStore::with_segments(self, Arc<dyn AgentSegmentSink>) -> Self`, the same on `AgentTaskEntity` and `AgentTaskEntityShardingSettings`.
  - `AgentTaskEntityCommand::AdmitWake { operation_id, binding, #[serde(default)] telemetry: AgentTelemetryContext }`.
  - `AgentTaskEntityCommand::with_telemetry(self, AgentTelemetryContext) -> Self`: sets the field on `AdmitWake` only, sanitized; every other command is returned unchanged.
  - `pub(crate) fn trigger_telemetry(&self) -> Option<&AgentTelemetryContext>` on the command: the sanitized `AdmitWake` context (sanitize here too), `None` for every other command.
  - A private store method, `fn close_task_segment(&self, segment: AgentTelemetrySegment, links: Vec<AgentSpanLink>)`. It no-ops without a sink. It sets the identity to `of_task(&self.scope)` with `goal` from the cached task. It uses the task's `telemetry` as the context, with `agent_linked_telemetry_context` when links are non-empty. Task 3 uses it.
  - `InProcessTaskEntityTransport::with_segments` and `InProcessWakeDelivery::with_segments`, both `(self, Arc<dyn AgentSegmentSink>) -> Self`.

- [ ] **Step 1: Write the failing tests** in `wake_admit_segment.rs`. Use a `Fixture` with an `InMemoryAgentSegmentSink` and a root created with a trace context. Add a `common` helper, `fn with_creation_telemetry(command: AgentTaskEntityCommand, telemetry: AgentTelemetryContext) -> AgentTaskEntityCommand`, that sets `creation.telemetry` on a `Create`. Filter segments by `operation.as_label() == "wake-admit"`.
  - `a_scanned_admission_closes_one_wake_admit`: schedule an occurrence, run the scanner. One `wake-admit` with attributes `rakka.agent.wake.trigger = durable-timer` and `rakka.agent.wake.disposition = admitted`, `identity.task == Some(TASK)`, `identity.goal == Some(GOAL)`, the root's trace id, and no `resume-request` link.
  - `a_delivery_carrying_a_context_links_it`: `wake_admission_command(b)?.with_telemetry(context(HOST_PARENT))` applied directly. The `resume-request` link's span id is `span_of(HOST_PARENT)`.
  - `a_delivery_while_an_epoch_runs_closes_a_coalesced_wake_admit`: a second occurrence while the first epoch is active. Disposition `coalesced`.
  - `a_replayed_admission_closes_nothing`: apply the same command twice; the second reply is `Duplicate`, and the count stays 1.
  - `a_refused_admission_closes_nothing`: a binding for another goal (`WakeGoalMismatch`), and a mismatched operation id. No segment.
  - `a_scheduled_occurrence_below_the_watermark_closes_a_duplicate_wake_admit`: deliver due 10, then due 5, as separate commands. The second is `Applied` with disposition `duplicate`, and exactly one `wake-admit` has `duplicate`.
  - `admit_wake_without_a_trace_context_decodes_to_an_empty_one`: a JSON literal of `{"admit-wake":{"operation_id":…,"binding":…}}` built from a real binding's serialization with no `telemetry` key decodes to `AgentTelemetryContext::default()`. An unknown extra key is ignored.
  - `a_trace_context_is_set_only_on_admit_wake`: `with_telemetry` on a `CompleteWakeOccurrence` returns it unchanged.
  - `an_unwired_task_closes_nothing`: the same admission without a sink is applied, with no error.

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --all-features --test wake_admit_segment`
Expected: compile errors (`with_telemetry`/`telemetry` field missing).

- [ ] **Step 3: Implement the sink on every driver.** Mirror the run entity's `with_segments` docs and placement. In the sharding factory, pass the sink the way `rewake_parker` is passed.

- [ ] **Step 4: Implement the field, `with_telemetry` and `trigger_telemetry`.** Update `wake_admission_command`'s literal and every other literal and pattern the compiler reports, adding `..` to field patterns that do not read the context.

- [ ] **Step 5: Close `wake-admit` in `apply_once`.**
  - Start an `AgentSegmentTimer` at entry when the command is `AdmitWake`.
  - Capture `trigger_telemetry().cloned()` before the command moves.
  - After the reply, when it is `Applied` with `outcome.wake == Some(AgentWakeOutcome::Disposition(d))`, close the segment before `settle_side_effects`:
    - `WakeAdmit`, outcome `ok`;
    - trigger attribute from the binding's trigger label, which `wake_trigger` already captures;
    - disposition attribute `d.as_label()`;
    - a `resume-request` link when the trigger context is valid (`require_agent_trace_context`).

  Box anything new that makes the future larger (issue #162's stack-margin rule). Check with the crate's existing stack-depth tests.

- [ ] **Step 6: Run the new tests and the task suites they touch**

Run: `cargo test -p rakka-agent --all-features --test wake_admit_segment --test wake_scanner --test epoch_admission --test wake_coalescing --test wake_fencing`
Expected: PASS.

- [ ] **Step 7: Check the whole crate compiles with every target**

Run: `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`
Expected: no warnings.

- [ ] **Step 8: Commit** — `git commit -m "Wire a segment sink into the task entity and emit wake-admit (issue #225)"`

---

### Task 3: The wake wait's park and resolution, on every driver

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`
  - the wait predicate and marker (beside `continuous_epoch_agent`, line ~6615)
  - the identity function
  - the comparison at every commit (5.2)
  - the two close methods
- Modify: `crates/rakka-a2a/src/agents/service.rs` (`task_store`, line ~246: pass `self.segments` when set)
- Create: `crates/rakka-agent/tests/wake_wait_segments.rs`
- Test: a new test in `crates/rakka-a2a/tests/` (an idle continuous root cancelled over A2A)

**Interfaces:**
- Consumes:
  - from Task 1: `AGENT_WAIT_KIND_WAKE`, `SEGMENT_ATTR_WAIT_RESOLUTION`, `AGENT_WAIT_RESOLUTION_*`;
  - from Task 2: `close_task_segment`, `trigger_telemetry`;
  - existing: `SEGMENT_ATTR_WAIT_KIND`, `LINK_KIND_PARKED_WAIT`, `LINK_KIND_RESUME_REQUEST`, `agent_span_link`, `agent_durable_span_identity`, `human_owned_epoch`.
- Produces:
  - `fn wake_wait_marker(task: &AgentTask) -> Option<u64>`. It is `Some(admitted)` exactly when design 5.1 holds; `admitted` is `counters().admitted`, or 0 with no controller.
  - `pub(crate) fn wake_wait_span_identity(scope: &AgentTaskScope, context: &AgentTelemetryContext, admitted: u64) -> Option<AgentTraceContext>`, using the Global Constraints material.

- [ ] **Step 1: Write the unit test** (inline `#[cfg(test)]` in `task.rs`):
  - `wake_wait_span_identity` is stable for the same inputs;
  - it differs for another task scope under the same context (Review Focus 3);
  - it differs for `admitted + 1`;
  - it is `None` for an empty context.

- [ ] **Step 2: Write the failing integration tests** in `wake_wait_segments.rs`. Use a traced root (Task 2's `with_creation_telemetry`), a sink, and segments filtered by label and `rakka.agent.wait.kind == wake`. One test per row of the design's section 6 that concerns `wait`/`wait-resolve`:
  - `creating_a_continuous_root_parks_one_wait`: the span id equals `wake_wait_span_identity(scope, ctx, 0)`, computed through the same derivation in the test with `agent_durable_span_identity` and the Global Constraints material.
  - `a_scanned_admission_resolves_the_wait_and_links_the_park`: resolution `admitted`, `parked-wait` equal to the park's exported id, no `resume-request`.
  - `an_admission_carrying_a_context_links_the_request`: both links.
  - `an_epoch_result_with_nothing_parked_parks_under_the_next_count`: count 1.
  - `a_release_that_promotes_closes_nothing`
  - `a_delivery_while_an_epoch_runs_closes_no_wait`
  - `a_controller_retry_that_promotes_resolves_the_wait`
  - `resuming_a_suspended_goal_resolves_with_the_park_only`
  - `activating_a_proposed_goal_resolves_with_the_park_only`
  - `retiring_expiring_or_cancelling_an_idle_root_resolves_it_ended`: three cases.
  - `suspending_an_idle_root_closes_nothing`
  - `resuming_with_nothing_parked_keeps_the_wait_open` (Review Focus 4): the next admission's `parked-wait` is still the count-0 identity.
  - `a_park_survives_passivation`: each step through a fresh facade.
  - `a_root_with_no_trace_context_parks_and_resolves_without_a_park_link`
  - `a_root_with_no_runnable_epoch_spec_parks_nothing`: no epoch spec, and `make_epoch_definition_human_owned`.
  - `a_parallel_root_parks_only_when_no_epoch_runs` (Review Focus 1)
  - `a_resolution_whose_settle_pass_fails_closes_once` (Review Focus 5): the admission commits, the settle pass's first write loses (`conflict_from` or a crash point), the call errors, and the re-driven call closes no second `wait-resolve` or `wake-admit`.
  - Review Focus 2's refused-creation case, named for what the search finds.

- [ ] **Step 3: Run them to verify they fail**

Run: `cargo test -p rakka-agent --all-features --test wake_wait_segments`
Expected: FAIL (no wait segments closed).

- [ ] **Step 4: Implement the marker, the identity and the two closes.**
  - **Park:** `wait`, zero-width at `now` (`AgentSegmentTimer::start(now)`), `span_id` from the identity when derivable, kind attribute, `ok`.
  - **Resolution:** `wait-resolve`, timed from the call's start, kind and resolution attributes. The resolution is `admitted` when the after-state has an active epoch, `ended` otherwise. It links `parked-wait` (the identity for `before`) and `resume-request` (the trigger, valid contexts only).

  Re-run the commit-point search (`.initiate(`, `self.transition(`, `host.accept`, `drive_pending_exchanges`) and compare the marker around every commit that can change it. A shared wrapper is allowed. The trigger is the command's `trigger_telemetry()` in `transition`, and `None` everywhere else. Record each skipped commit point with its reason for Task 4's as-built section.

- [ ] **Step 5: Wire the A2A service's task stores** and write the A2A test:
  - seed a traced continuous root through the service's own stores;
  - cancel it over the A2A surface;
  - assert one `wait-resolve` with resolution `ended` in the sink given to `A2AAgentService::with_segments`.

  Then remove `.with_segments` from `task_store` and see the test fail.

- [ ] **Step 6: Run the touched suites**

Run: `cargo test -p rakka-agent --all-features --lib wake_wait && cargo test -p rakka-agent --all-features --test wake_wait_segments --test wake_admit_segment --test epoch_lifecycle --test goal_lifecycle --test cancel_closes_the_wake_gate && cargo test -p rakka-a2a --all-features`
Expected: PASS.

- [ ] **Step 7: Commit** — `git commit -m "Park and resolve a continuous goal's wake wait as linked spans (issue #225)"`

---

### Task 4: Measure, falsify, document

**Files:**
- Modify: `docs/rakka-agent-observability-catalogue.md`
  - the class table rows for `wait`/`wait-resolve`/`wake-admit` (around line 216-238);
  - the paragraph naming the wait span names (around line 262);
  - "Which classes have a production call site today" (around line 271);
  - the identity and link tables under "Span links and durable span identities";
  - a task-entity sink note with the design's 5.8
- Modify: `docs/rakka-agent-telemetry-validation-matrix.md`:
  - 17.4's "14 of 27" becomes 15;
  - 17.11's "a timer wait closes no park segment";
  - the "Owed" bullets for 13 unemitted classes (now 12), `of_task`, and "A timer wait closes no park segment"
- Modify: `CHANGELOG.md`, `docs/rakka-compatibility.md`
- Modify: `docs/superpowers/specs/2026-12-01-wake-wait-segments-design.md` (append section 10, "As built")

- [ ] **Step 1: Measure.** Add a temporary hook in `InMemoryAgentSegmentSink::record` that appends `<test thread name> <class label> <wait kind>` to the file named by an env var. Run `cargo test -p rakka-agent --all-features --no-fail-fast` with the hook on `main`'s tree (`git stash` or a worktree at `68b435ba`) and on the branch. Tally per test and per class. Expected:
  - every class's per-test lines are identical for tests that existed before;
  - the new `wait`/`wait-resolve` (kind `wake`) and `wake-admit` lines come from the new test files, plus any earlier test whose fixture wired a sink and drives a continuous root.

  Remove the hook.

- [ ] **Step 2: Falsify.** Break each guard, run its proof, confirm it fails, then restore and check with `git diff --stat`:
  - identity from `admitted + 1`;
  - drop the scope key from the material;
  - skip the comparison in `accept`, then in `transition`, then in each settle-pass commit that can end a wait;
  - drop the "waiting before" check from the resolution;
  - close `wait` when the marker is unchanged;
  - make `wake_wait_marker` ignore the runnable-epoch-spec condition;
  - close `wake-admit` on a `Duplicate` reply;
  - `#[serde(deny_unknown_fields)]` on the command enum.

  Record each break and its failing tests in section 10.

- [ ] **Step 3: Write the docs.**
  - The catalogue and the matrix take the changes listed above.
  - **CHANGELOG:**
    - an Added entry with the measured figures from Step 1;
    - the optional field;
    - the source break on `AdmitWake`'s fields;
    - the A2A task stores carrying the service's sink.
  - **Compatibility doc:** the field, recorded as #223's fields were.
  - **Spec section 10:**
    - the measurements;
    - the commit-point list with each skip's reason;
    - Review Focus 2's answer;
    - the falsification table;
    - any rulings made while building.

- [ ] **Step 4: Validate**

Run: `scripts/validate.sh > "$SCRATCH/validate.log" 2>&1; echo $? > "$SCRATCH/validate.exit"`, where `$SCRATCH` is the session's scratchpad directory. Then read the exit file and the tail of the log, and run `scripts/package-check.sh` the same way.
Expected: both exit 0.

- [ ] **Step 5: Commit** — `git commit -m "Document the wake wait segments (issue #225)"`
