# A team board's and a conversation's settle pass count every row they publish (issue #278)

A short design: a small change. Approved by the owner on 2026-12-21.

## Why

`AgentTeamProgress::history_flushed` and `AgentConversationProgress::history_flushed`
leave out the rows a settle pass publishes at its headroom fence. The pass
starts with `require_history_headroom`, which publishes everything owed when the
outbox has less room than one transition may record: 29 or more rows, of a
capacity of 32. The fence returns `()`, and the pass's own publish then finds
nothing owed and reports 0.

Measured on 2026-12-21, with a history sink that fails until rows back up and then
recovers: a team board published 29 rows and reported 0, and a conversation
published 30 and reported 0. No row is lost or written twice. A host's metric or
log reads low.

The task entity had the same fault, and issue #272 fixed it. The run entity has
no such fence, and its counts are complete.

## Goal

A settle pass of a team board or a conversation reports every row it published.

## Non-goals

- The publishes of a command and of a delivery. They report no progress.
- When a pass publishes, and what it does on a backlog it cannot drain.

## Anti-goals

- No durable change, and no change to the shape of a public type.

## Approaches

1. **Return a `#[must_use]` count, shared by the three entities (picked).** The
   private `PublishedRows` that #272 added to `task.rs` moves to
   `choreography.rs`, which all three already import from. (It is not a module of
   its own: `crate_shape.rs` holds every file of this crate to be a public
   module.) The fences and the publishes of the team board and the
   conversation return it, and each settle pass adds the fence's rows in. A
   caller that drops a count gets a compiler warning, which validation denies.
2. **Return a plain number.** A slightly smaller change. A dropped count stays
   silent, which is how this fault arose.

## Tests

One for each entity: a pass that starts with 29 or more rows owed reports as many
rows as the history gained, and leaves none owed.

## Also on this branch

Three text leftovers of issue #281, in a commit of their own: the #231
compatibility line on when a removal is finished points at the #281 rule, and two
comments in `task.rs` that say "a later pass" allow for the same pass's second
round.
