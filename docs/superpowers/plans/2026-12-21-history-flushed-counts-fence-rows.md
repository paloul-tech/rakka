# History count of a team's and a conversation's settle pass: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan. The owner chose to build it in the session, with one review of the finished branch and no separate plan review.

**Goal:** `history_flushed` counts every row a team board's or a conversation's settle pass published, the headroom fence's included.

**Architecture:** The private `PublishedRows` count moves from `task.rs` to `choreography.rs`. The fence and the publish of both entities return it.

**Spec:** `docs/superpowers/specs/2026-12-21-history-flushed-counts-fence-rows-design.md`

## Global Constraints

- No durable change, and no public type changes shape.
- `clippy -D warnings` across all targets.
- Commits end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`.

## Review Focus

1. **A fence that publishes and then a pass that records a row of its own** (a passed expiry). Both are counted. The team test covers it with an expired team.
2. **A pass with room in its outbox.** It reports what it did before.

### Task 1: Count the fence's rows

**Files:**
- Modify `choreography.rs`, `task.rs`, `team.rs` and `conversation.rs` in `crates/rakka-agent/src`.
- Test `crates/rakka-agent/tests/team_board.rs` and `conversation_recovery.rs`.
- Docs: `docs/rakka-compatibility.md` (an entry after #281's), `CHANGELOG.md`.

- [ ] **Step 1: Write the tests.**
  - `team_board.rs`, `a_settle_pass_counts_the_rows_its_fence_published`: a sink that is down until it is healed. Append messages until 29 rows are owed. Heal it, move the clock past the team's expiry, and settle once. `history_flushed` equals the rows the history gained (30), `expiry_observed` is true, and nothing is owed.
  - `conversation_recovery.rs`, the same name: submit turns through `HealableHistory`, on a conversation of 16 rounds, until 29 or more rows are owed. Heal it, move the clock past the conversation's deadline, and settle once. `history_flushed` equals the rows the history gained, one more than were owed, `expiry_observed` is true, and nothing is owed.
- [ ] **Step 2: Run them.** Expected: FAIL, the team reporting 1 and the conversation 0.
- [ ] **Step 3: Implement.** Move `PublishedRows`, `pub(crate)`. `require_history_headroom` and `flush_history` return it in both entities. `settle_side_effects` starts its count from the fence's rows. `apply` and `accept`, which report no progress, discard it with `let _ =`.
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Falsify.** Leave the fence's rows out of each sum in turn: exactly that entity's test fails. Drop a count without `let _ =`: clippy fails.
- [ ] **Step 6: Docs.** A compatibility entry (before, now, unchanged) and a CHANGELOG line.
- [ ] **Step 7: Run the suites** of `rakka-agent` and `rakka-a2a`, clippy, fmt, the doc build with `-D warnings` locally, and the doc-check tests. Commit.

### After the task

- [ ] Commit the #281 text leftovers separately.
- [ ] `scripts/validate.sh`, then a review of the whole branch with Fable 5.2 at Extra High effort.
