# A Cap Stop Shown Where a Person Reads (issue #264) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A run stopped at its agent's per-run budget cap shows on the task's snapshot and on its goal-view node, so a reader can tell it from a goal that ran out of its own budget.

**Architecture:** The task record already holds the mark (`AgentTask::agent_cap_stop`, the generation whose run the cap stopped). Two read projections copy it unchanged:
- `AgentTaskSnapshot`, built in `AgentTaskState::snapshot`;
- the goal view's `AgentGoalTaskNode`, built from the task record in the goal-view assembly.

Nothing stored changes. Docs record the new fields and fix two over-broad sentences from #257 part 4.

**Tech Stack:** Rust 1.88 workspace, serde, tokio tests; crate `crates/rakka-agent`.

**Spec:** `docs/superpowers/specs/2026-12-13-agent-cap-stop-visible-design.md`

## Global Constraints

- **The field.** Both surfaces carry `pub agent_cap_stop: Option<AgentAssignmentGeneration>`, with `#[serde(default, skip_serializing_if = "Option::is_none")]`.
- **Its value** is copied from `AgentTask::agent_cap_stop` unchanged, with no other source.
- **No stored change.**
  - No new durable field and no schema-version change.
  - `AgentTaskTerminalReason`, `AgentTaskHistoryKind` and every record's shape are unchanged.
- **Encoding.** A snapshot or node with no cap stop encodes exactly as before. One serialized before this change decodes to `None`.
- **Lints.** Every public item has a doc comment. Clippy runs with rustup stable first on PATH: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`. Never add `-D warnings` to the doc build in any script.
- **Public repo.** No host, customer or personal names in code, tests, docs or commits.
- **Commits** end with a blank line, then `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **The operational snapshot.** `AgentTaskOperationalSnapshot::derive` copies the snapshot and strips the accepted result. It must keep the mark. Task 1, test 1 asserts it.
2. **A task that has ended** after its cap stop still shows the mark, since termination does not clear it. Task 1, test 1 asserts it after the task ends.
3. **A goal parked on its own empty ledger,** where the run had also spent its cap, shows no mark on either surface (the owner ruled out a park hint). Task 1, test 2.
4. **A reader holding JSON serialized before this change** (the snapshot is persisted by projections) decodes it to `None`. Task 1, test 3.
5. **A task with no cap stop** encodes its snapshot and node without the key. Task 1, test 2.

---

### Task 1: Copy the cap-stop mark onto the snapshot and the goal-view task node

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (the `AgentTaskSnapshot` struct at about `:4976`; `AgentTaskState::snapshot` at about `:4804`)
- Modify: `crates/rakka-agent/src/query.rs` (the `AgentGoalTaskNode` struct at about `:1536`; its one construction at about `:2780`, which reads the task record as `task`)
- Test: `crates/rakka-agent/tests/agent_budgets_bind_runs.rs`. Add the new tests after `when_the_cap_and_the_task_ledger_are_both_empty_the_goal_parks`, and reuse the file's helpers.

**Interfaces:**
- Consumes: `AgentTask::agent_cap_stop: Option<AgentAssignmentGeneration>` (already on main).
- Produces:
  - `AgentTaskSnapshot::agent_cap_stop: Option<AgentAssignmentGeneration>`;
  - `AgentGoalTaskNode::agent_cap_stop: Option<AgentAssignmentGeneration>`.

- [ ] **Step 1: Write the failing tests**

Add the imports the tests need: `assemble_agent_goal_view`, `AgentGoalTaskNode`, `AgentTaskOperationalSnapshot` and `AgentTaskSnapshot` from `rakka_agent`. `AgentTimestampMillis` is already imported from `rakka_agent_workflow`, and `tenant` and `task_scope` come from `common`. Then add one helper and three tests:

```rust
/// The task's snapshot and its root node in the goal view, as a reader gets them.
async fn read_surfaces(fx: &Fixture) -> (AgentTaskSnapshot, AgentGoalTaskNode) {
    let state = stored_state(fx).await;
    let snapshot = state.snapshot().expect("the task is created");
    let goal = snapshot.goal.clone().expect("the task holds a goal");
    let view = assemble_agent_goal_view(
        &fx.tasks,
        &fx.runs,
        &tenant(),
        &goal,
        &AgentSchemaPolicy::default(),
        None,
        AgentTimestampMillis::new(999_000),
    )
    .await
    .expect("the view assembles")
    .expect("the goal has a view");
    let node = view
        .tasks
        .into_iter()
        .find(|node| node.is_root)
        .expect("the root task is in the view");
    (snapshot, node)
}

#[tokio::test]
async fn a_cap_stop_shows_on_the_task_snapshot_and_its_goal_view_node() {
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(&fx, tool_calls(2), definition(tool_calls(20)), tool_call_allocation(20)).await;
    assert_eq!(end_the_run_on_its_budget(&fx, 1).await, AgentBudgetDimension::ToolCalls);
    let stopped = Some(AgentAssignmentGeneration::new(1));

    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.agent_cap_stop, stopped);
    assert_eq!(node.agent_cap_stop, stopped);
    // Review Focus 1: the operational answer keeps it.
    let record = fx
        .tasks
        .load(&task_scope().persistence_id())
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    let operational = AgentTaskOperationalSnapshot::derive(
        &record.state,
        record.revision,
        AgentTimestampMillis::new(999_000),
    );
    assert_eq!(operational.task.expect("the task is created").agent_cap_stop, stopped);

    // Review Focus 2: the ended task still shows it.
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;
    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.agent_cap_stop, stopped);
    assert_eq!(node.agent_cap_stop, stopped);
}

#[tokio::test]
async fn a_goal_parked_on_its_own_ledger_shows_no_cap_stop() {
    // The setup of when_the_cap_and_the_task_ledger_are_both_empty_the_goal_parks.
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(&fx, tool_calls(2), definition(tool_calls(20)), tool_call_allocation(2)).await;
    // A run that has not met its cap: no mark on either surface.
    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.agent_cap_stop, None);
    assert_eq!(node.agent_cap_stop, None);

    assert_eq!(end_the_run_on_its_budget(&fx, 1).await, AgentBudgetDimension::ToolCalls);
    assert!(goal_of(&task(&fx).await).wait().is_some(), "the goal parks");

    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.agent_cap_stop, None);
    assert_eq!(node.agent_cap_stop, None);
    // Review Focus 5: no key on the wire.
    let snapshot_json = serde_json::to_value(&snapshot).expect("the snapshot serializes");
    let node_json = serde_json::to_value(&node).expect("the node serializes");
    assert!(snapshot_json.get("agent_cap_stop").is_none());
    assert!(node_json.get("agent_cap_stop").is_none());
}

#[tokio::test]
async fn a_snapshot_or_node_serialized_before_the_field_decodes_without_a_cap_stop() {
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(&fx, tool_calls(2), definition(tool_calls(20)), tool_call_allocation(20)).await;
    assert_eq!(end_the_run_on_its_budget(&fx, 1).await, AgentBudgetDimension::ToolCalls);

    let (snapshot, node) = read_surfaces(&fx).await;
    let mut snapshot_json = serde_json::to_value(&snapshot).expect("the snapshot serializes");
    let mut node_json = serde_json::to_value(&node).expect("the node serializes");
    assert_eq!(snapshot_json["agent_cap_stop"], serde_json::json!(1));
    assert_eq!(node_json["agent_cap_stop"], serde_json::json!(1));
    snapshot_json.as_object_mut().expect("an object").remove("agent_cap_stop");
    node_json.as_object_mut().expect("an object").remove("agent_cap_stop");

    let older: AgentTaskSnapshot = serde_json::from_value(snapshot_json).expect("it decodes");
    let older_node: AgentGoalTaskNode = serde_json::from_value(node_json).expect("it decodes");
    assert_eq!(older.agent_cap_stop, None);
    assert_eq!(older_node.agent_cap_stop, None);
    let mut expected = snapshot.clone();
    expected.agent_cap_stop = None;
    assert_eq!(older, expected, "nothing else changes");
    let mut expected_node = node.clone();
    expected_node.agent_cap_stop = None;
    assert_eq!(older_node, expected_node, "nothing else changes");
}
```

The doc comment above each test says what it holds, as the file's other tests do.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p rakka-agent --test agent_budgets_bind_runs cap_stop`
Expected: a compile error, because there is no field `agent_cap_stop` on `AgentTaskSnapshot` or `AgentGoalTaskNode`.

- [ ] **Step 3: Add `AgentTaskSnapshot::agent_cap_stop` and fill it in `AgentTaskState::snapshot`**

- Place the field after `terminal_reason`.
- Use the attribute from Global Constraints.
- Its doc comment must say:
  - it holds the generation whose run its assigned agent's per-run budget cap stopped, while the task's ledger still had more (issue #257, `AgentTask::agent_cap_stop`);
  - giving runs more means widening the agent, not topping the goal up;
  - the run that `terminal_reason` names carries the dimension and the limit;
  - snapshots persisted before this field load without one.
- Fill it with `task.agent_cap_stop`.

- [ ] **Step 4: Add `AgentGoalTaskNode::agent_cap_stop` and fill it where the node is built**

Use the same placement after `terminal_reason`, the same attribute and the same meaning in its doc comment. That comment says "nodes assembled before the field existed load without one", as the node's `handoff` comment does. Fill it with `task.agent_cap_stop`.

- [ ] **Step 5: Run the tests to verify they pass**

Run: `cargo test -p rakka-agent --test agent_budgets_bind_runs`
Expected: all pass (25 tests: the file's 22 and the 3 new ones).

- [ ] **Step 6: Falsify each copy**

1. Replace the snapshot's `task.agent_cap_stop` with `None`, then run the file. `a_cap_stop_shows_on_the_task_snapshot_and_its_goal_view_node` and `a_snapshot_or_node_serialized_before_the_field_decodes_without_a_cap_stop` must fail.
2. Restore it, and do the same to the node's copy. The same two tests must fail.
3. Restore it, and confirm with `git diff` that only the intended changes remain.

- [ ] **Step 7: Run the wider checks**

Run:
- `cargo test -p rakka-agent --test goal_view --test task_entity --test goal_contract --test cancellation_propagation --test task_results`
- `cargo test -p rakka-a2a`
- `cargo test -p rakka-agent --lib`
- `cargo fmt --all -- --check`
- the clippy command from Global Constraints

Expected: every test passes, and fmt and clippy exit 0.

- [ ] **Step 8: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/src/query.rs crates/rakka-agent/tests/agent_budgets_bind_runs.rs
git commit -F - <<'EOF'
Show a run stopped at its agent's cap on the task's snapshot and goal-view node (issue #264)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
EOF
```

### Task 2: Document the fields and correct the part 4 caveat

**Files:**
- Modify: `docs/rakka-agents.md`
  - the cap-stop bullet in item 6, at about `:596-604`;
  - the Goals bullet "No top-up widens the agent", at about `:1058-1066`.
- Modify: `docs/rakka-compatibility.md`
  - the part 4 entry's sentences at about `:1895` and `:1899`;
  - a new entry after the part 4 entry, before "Run the default compatibility matrix".
- Modify: `CHANGELOG.md`: an entry under `## Unreleased` / `### Added`.

**Interfaces:**
- Consumes: the two field names from Task 1.

- [ ] **Step 1: `docs/rakka-agents.md`**

- **The cap-stop bullet.** Add that a reader sees the stop as `agent_cap_stop` on the task's snapshot (`AgentTaskSnapshot`) and on its goal-view node (`AgentGoalTaskNode`) (issue #264). The run that the generation names carries the dimension and the limit in its terminal reason.
- **The Goals bullet.** Add that the same field tells a cap stop from a goal that ran out of its own budget. When it is set, widen the agent.

- [ ] **Step 2: `docs/rakka-compatibility.md`, the caveat**

Two sentences at about `:1895` and `:1899` are too broad:
- "A task created under a definition narrowed to its agent records no cap";
- "it touches only tasks wider than their agents, or epoch tasks".

Make both true. The cap is worked out from whichever agent the run is assigned to, so a handoff target or a team-board claimant narrower than the agent the definition was narrowed to still records a cap, and its task's ledger is stamped version 3.

- [ ] **Step 3: `docs/rakka-compatibility.md`, the new entry**

Add an entry headed "Issue #264 ("a run stopped at its agent's cap shows on its task only as budget-exhausted")", in the style of the entries around it. It must state:
- **What it is.** It is additive on the wire. The field is absent when unset, and a body without it decodes to `None`.
- **Source-breaking.** `AgentTaskSnapshot` is not `#[non_exhaustive]`, so a struct literal of it must add the field. `AgentGoalTaskNode` is `#[non_exhaustive]`, so the field is additive there.
- **What is not added.** No durable field, status, schema version, error code, terminal-reason variant or history kind is added, and no record changes shape.
- **Mixed builds.** A cap stop is recorded only on a task whose escrow ledger is version 3, and a build older than #263 refuses that task. So no build can serve a read that hides a cap stop.

- [ ] **Step 4: `CHANGELOG.md`**

Under `## Unreleased` / `### Added`, add an entry that names:
- both fields (`AgentTaskSnapshot::agent_cap_stop` and `AgentGoalTaskNode::agent_cap_stop`);
- what they show and why: a reader can tell a run stopped at its agent's cap from a goal out of its own budget;
- the `AgentTaskSnapshot` struct-literal break.

- [ ] **Step 5: Run the doc checks**

Run: `cargo test -p rakka-agent --test product_doc_currency` and `cargo test -p rakka-agent --features otel --test compatibility_currency`
Expected: both pass.

- [ ] **Step 6: Commit**

```bash
git add docs/rakka-agents.md docs/rakka-compatibility.md CHANGELOG.md
git commit -F - <<'EOF'
Document the cap-stop fields and correct where part 4 says a cap binds (issue #264)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
EOF
```
