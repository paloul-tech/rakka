# A Dependent Past the Registry Ceiling Waits Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A dependent whose registration is refused `task-dependents-exhausted` keeps the exchange outstanding and waits `Blocked`, so a re-drive after its upstream ends gets the upstream's true outcome (issue #295).

**Architecture:** One classifier arm in `crates/rakka-agent/src/task.rs` moves the code from the definitive list to the outstanding one. The choreography host already declines to memoize a refusal its participant classifies unsettleable, so the upstream stops recording it and a re-drive after it ends reaches the terminal-answer path. The rest is corrected texts, tests and docs.

**Tech Stack:** Rust 1.88 MSRV (CI on stable 1.100.1), tokio tests, the `rakka-agent` test `Fixture`.

**Spec:** `docs/superpowers/specs/2026-12-23-dependents-ceiling-waits-design.md`

## Global Constraints

- Only `dependency-registration-forged` stays a definitive refusal of a `DependencyRegistration`. `task-dependents-exhausted` joins `task-not-created`, `task-state-too-large` and `task-dependency-limit-exceeded` as outstanding.
- No change to the choreography host, no new error code, metric, history kind or stored field. Nothing stored changes shape.
- `AGENT_TASK_MAX_DEPENDENTS` stays 32, and its refusal code stays `task-dependents-exhausted`.
- Re-drive relies on the host rule "Keep settling a task until it has ended and owes nothing" (`docs/rakka-agents.md:695`); Rakka adds no sweep. The docs say so.
- The rolling-upgrade window is documented, not fixed: an upstream on an older build memoizes the refusal, and a newer dependent answered there stays `Blocked` even after the upstream ends.
- No repair of dependents an earlier build already cancelled or failed this way.
- Every public item keeps a doc comment; `clippy -D warnings` and `cargo fmt --check` stay clean.

## Review Focus

1. **Re-drives while the upstream is still open** must write nothing at the upstream (no memoized refusal, no 33rd registry entry) and leave the dependent `Blocked`, however often a host settles it. Pinned in Task 1's first test by settling four rounds and asserting the upstream's journal and registry.
2. **A `ContinueWithEvidence` edge past the ceiling** must wait too, and once the upstream completes it must proceed with the true outcome as evidence, never a failure the upstream did not have. Pinned in Task 1 by `a_continue_with_evidence_dependent_past_the_ceiling_waits_for_the_true_outcome`.
3. **An upstream that ends without completing** must give the waiting dependent its true outcome (`Cancelled`), and the default policy must cancel the dependent only then. Pinned in Task 1 by `the_thirty_third_dependent_gets_the_upstreams_cancellation_after_it_ends`.
4. **A forged registration** must still resolve definitively. Pinned by the existing `forged_and_conflicting_dependency_exchanges_fail_closed`, which must stay green unchanged.
5. **The stuck-dependency signal's inputs**: the waiting dependent's edge has `outcome == None` and `registration_settled == false`, which is what `query.rs:2553-2556` counts. Pinned in Task 1's first test.

---

### Task 1: The ceiling refusal stays outstanding

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (doc at `:253-265`; settled-refusal comment at `:12392-12401`; classifier arm at `:12836-12890`)
- Modify: `crates/rakka-agent/src/choreography.rs:699-702` (the "Forged sender or dependents ceiling" line)
- Test: `crates/rakka-agent/tests/dependency_registry.rs`

**Interfaces:**
- Consumes: the file's helpers `fixture`, `creation`, `scope_for`, `upstream_scope`, `registration_envelope`, `deliver_to_task`, `state_at`; `common::ended_run::{task_history, unpublished}` (`task_history(&fx)` reads `task_scope()`'s published rows; `unpublished(&state)` the kinds not yet published); `rakka_agent::{dependency_registration_operation_id, human_result_operation_id, AgentExchangeKind, AgentTaskHistoryKind, AgentDependencyFailurePolicy, AgentHumanResultSubmission}`.
- Produces: nothing public.

- [ ] **Step 1: Write the failing tests**

  Fill the upstream's registry with envelope dependents as `a_registration_refused_at_the_ceiling_resolves_the_dependents_edge` does today (`dependency_registry.rs:579-597`). Add three helpers to the file: `refused_rows(fx) -> usize`, the `DependentRegistrationRefused` rows at `task_scope()` across `task_history(&fx)` and `unpublished(&state_at(fx, &task_scope()))`; `complete_upstream(fx)` (a `SubmitHumanResult` on `upstream_scope()`, built as `human_owned_tasks.rs:108-127` builds one, principal `"human:alice"`) and `settle_all(fx, scopes, rounds)` (settles each scope in turn, errors ignored).

  - Rename and rewrite `a_registration_refused_at_the_ceiling_resolves_the_dependents_edge` to `a_registration_refused_at_the_ceiling_stays_outstanding`, and its doc to say the dependent waits because an upstream that ends answers before its ceiling. 32 envelope dependents; the real dependent at `task_scope()` declares the default edge; four settle rounds. Then:

    ```rust
    assert!(!edge.registration_settled, "the ceiling is a bound the exchange waits out");
    assert!(edge.outcome.is_none(), "the edge is not resolved failed");
    assert_eq!(dependent_task.status, AgentTaskStatus::Blocked);
    assert!(dependent_task.cancellation.is_none());
    assert_eq!(refused_rows(&fx).await, 0, "no refusal is recorded");
    assert_eq!(progress.outstanding, 1, "the registration is still owed");
    let operation = dependency_registration_operation_id(&tenant(), upstream_scope().task(), task_scope().task())
        .expect("the operation id derives");
    let upstream = state_at(&fx, &upstream_scope()).await;
    assert!(upstream
        .exchange_journal()
        .applied_result(&operation, AgentExchangeKind::DependencyRegistration)
        .expect("the journal reads")
        .is_none(), "the upstream memoizes nothing");
    assert_eq!(upstream.task().expect("the upstream exists").dependents.len(), AGENT_TASK_MAX_DEPENDENTS);
    ```

  - New `the_thirty_third_dependent_gets_the_upstreams_completion_after_it_ends`: 31 envelope dependents; a real 32nd at `scope_for("dependent-31")` (`creation("dependent-31", true, [default edge])`) settled until registered; the real 33rd at `task_scope()` settled four rounds. Before completion:

    ```rust
    assert_eq!(thirty_second.status, AgentTaskStatus::Blocked);
    assert!(thirty_second_edge.registration_settled && thirty_second_edge.outcome.is_none());
    assert_eq!(thirty_third.status, AgentTaskStatus::Blocked);
    assert!(!thirty_third_edge.registration_settled && thirty_third_edge.outcome.is_none());
    ```

    Then `complete_upstream`, and `settle_all(&fx, &[upstream_scope(), scope_for("dependent-31"), task_scope()], 8)`. After, for both dependents:

    ```rust
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Completed));
    assert!(edge.registration_settled);
    assert_eq!(task.status, AgentTaskStatus::WaitingForInput);
    ```

    and the upstream still holds exactly `AGENT_TASK_MAX_DEPENDENTS` dependents (the 33rd was answered by the terminal path, not registered).

  - New `the_thirty_third_dependent_gets_the_upstreams_cancellation_after_it_ends`. This is the spec's "an upstream that fails" test: a human-owned upstream has no command that fails it, so it is cancelled, and the point is the same (the outcome that is not `Completed` arrives only after the upstream ends, and is the true one). 32 envelope dependents; the real 33rd at `task_scope()`, settled four rounds; assert `Blocked` and `cancellation.is_none()`. Cancel the upstream (`AgentTaskEntityCommand::Cancel`, operation `[TENANT, UPSTREAM, "operator"]`), then `settle_all(&fx, &[upstream_scope(), task_scope()], 8)`:

    ```rust
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Cancelled));
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::DependencyNotSatisfied {
            dependency: upstream_scope().task().clone(),
            outcome: AgentTaskDependencyOutcome::Cancelled,
        })
    );
    ```

  - New `a_continue_with_evidence_dependent_past_the_ceiling_waits_for_the_true_outcome`: as the completion test but with no 32nd and the 33rd's edge `.with_policy(AgentDependencyFailurePolicy::ContinueWithEvidence)`. Before completion: `Blocked`, edge unresolved. After `complete_upstream` and settling: edge `Some(Completed)`, status `WaitingForInput`, and `refused_rows(&fx).await == 0`.

- [ ] **Step 2: Run and watch them fail**

  Run: `cargo test -p rakka-agent --test dependency_registry`
  Expected: the four tests fail. The 33rd is `Cancelled` with a `Failed` edge (or, with `ContinueWithEvidence`, `WaitingForInput` with a `Failed` edge) before the upstream ends; the outstanding count is 0. Every other test in the file passes.

- [ ] **Step 3: Implement**

  In the classifier arm, match only `"dependency-registration-forged"` as `Ok(())`. Rewrite the arm's comment: the ceiling stays outstanding for the reason `task-state-too-large` does (an ended upstream answers before the bound), the dependent waits `Blocked`, a host's settle rule re-drives it, and the stuck-dependency signal flags a long wait. Correct `AGENT_TASK_MAX_DEPENDENTS`'s doc (the refusal is outstanding; the dependent waits for the upstream to end and then gets its outcome; an upstream that never ends leaves it `Blocked`), the settled-refusal comment (only a forged registration reaches that path), and the choreography line (a forged sender settles definitively; the dependents ceiling stays outstanding until the upstream ends).

- [ ] **Step 4: Run**

  Run: `cargo test -p rakka-agent --test dependency_registry --test human_owned_tasks`
  Expected: all pass, including `forged_and_conflicting_dependency_exchanges_fail_closed` and `the_dependents_ceiling_refuses_the_thirty_third_registration`, unchanged.

- [ ] **Step 5: Commit**

  `git commit -m "A dependent past the registry ceiling waits for its upstream (issue #295)"`

### Task 2: Docs and validation

**Files:**
- Modify: `CHANGELOG.md` (Unreleased `### Fixed`)
- Modify: `docs/rakka-compatibility.md` (beside the `task-state-too-large` note at `:114`, and the rule at `:115`)

**Interfaces:**
- Consumes: Task 1's behaviour.
- Produces: nothing.

- [ ] **Step 1: CHANGELOG.** A **Behaviour change, `rakka-agent`** (issue #295) entry: a 33rd dependent was cancelled (or carried a failure) at once though its upstream could still complete; it now waits `Blocked` and gets the upstream's true outcome on the first settle after the upstream ends; a host's settle rule drives that; an upstream that never ends leaves it `Blocked`, flagged by the stuck-dependency signal; dependents already cancelled this way stay so; the rolling-upgrade window; nothing stored changes. Design path.

- [ ] **Step 2: Compatibility doc.** In the `:114` paragraph, after the `task-state-too-large` sentence, the same note for `task-dependents-exhausted`: now outstanding, readers see `Blocked` where they saw a cancelled dependent, and the rolling-upgrade window. In the `:115` rule, name the ceiling with the registration's other outstanding refusals.

- [ ] **Step 3: Commit** `git commit -m "Docs: a dependent past the registry ceiling waits (issue #295)"`

- [ ] **Step 4: Validate.** `scripts/validate.sh > "$W/validate.log" 2>&1; echo $? > "$W/validate.exit"` in the background, on stable 1.100.1 (`T=$(rustup run 1.100.1 rustc --print sysroot); env PATH="$T/bin:$PATH"`).
  Expected: exit 0; the only warnings are the existing manifest and unused-dependency ones; `cargo doc` adds none.
