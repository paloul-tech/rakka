# A team's record fits its bound (issue #296)

Date: 2026-12-26. Owner: "dive in, and go with A". Branch `team-record-bound`
off main `854a6cfa`. No plan document, as with #318/#319 and #313-#316.

## The problem

`AGENT_TEAM_MATERIALIZED_MAX_BYTES` (256 KiB) covers the whole persisted
record, and its docs say the worst case the hard caps admit fits under it. It
does not. The test behind that claim adds up figures it picked itself, and
charges 8 KiB for the whole exchange journal.

Measured on main at the widest legal ids (256 bytes, all `"` or `\`, which JSON
escapes to two bytes each) and operation ids of 1 KiB:

| Part | Entries | Widest entry | Together |
|---|---|---|---|
| Board, members and messages | 32, 16, 16 | 3,441, 605, 7,256 | 235,888 |
| Operation log | 64 | 5,105 | 326,720 |
| Owed history | 32 | 3,821 | 122,272 |
| Journal, owed claims | 64 | 10,720 | 686,080 |
| Journal, settled | 64 | 1,789 | 114,496 |
| Journal, applied | 64 | 2,406 | 153,984 |

About 1.65 MB with 8 KiB for the rest, and before capability scopes, which had
no limit. An owed claim is wide because an exchange payload is stored as a JSON
array of byte values, about 3.6 bytes for each byte.

Past the bound, board commands are refused `team-state-too-large`, and so is a
task's eager close. That refusal does not settle, so the task re-sends its
notice for as long as the record stays over. Nothing a caller may still do
shrinks the record enough: with those ids, 32 posts and then 64 never-posted
tasks ending left all 32 closes refused after 15 leaves, a courier pass and a
post.

## Approaches

- **A. Raise the bound to 2 MiB (the owner's pick).** It keeps covering the
  whole record, and becomes true. The cost is a larger published limit. An
  ordinary record keeps its size. In a trial with only the bound raised, no
  probe run refused anything; the largest record was 1,102,039 bytes.
- **B. Keep 256 KiB and measure only the board, members and messages,** as a
  task and a run measure their own record. The stored row still reaches
  1.65 MB, and the limit stops saying so.
- **C. Only stop refusing closes,** and document which ids fit. Board commands
  stay refused at long ids.

## The design

**The bound is 2 MiB, and a test builds the record that proves it.** The test
fills every collection of a real `AgentTeamState` to its cap with the widest
legal entry and measures the whole record. It has no per-entry figures to drift.
A second test drives real commands and notices at the same ids and checks that
no entry they write is wider than the one the first test used.

**Three parts had no limit, so no sum could be honest. Each gets one:**

- **Operation ids:** `AGENT_TEAM_OPERATION_ID_MAX_BYTES`, 1 KiB, as a
  conversation has. A longer one is refused `team-operation-id-too-large`. The
  check runs after the operation log is read, so a command an older build
  recorded under a longer id still answers `Duplicate`. An id the A2A surface
  derives is at most 828 bytes.
- **Capability scopes:** `AGENT_TEAM_MEMBER_SCOPES_MAX_BYTES`, 16 KiB a member,
  measured as stored. More is refused `team-member-scopes-too-large` at creation
  and at a join. An A2A join can carry any number today.
- **Details:** a history detail and a board entry's last code are cut to 512
  bytes *as stored*, not raw, with `crate::run::bounded_escaped`. Rakka's own
  codes are unchanged; a principal or a disband reason full of quotes or control
  characters is cut sooner.

**A close is never refused for its size.** It records what already happened, as
a run records a call's result past its own bound (issue #266). A refusal here
could only strand the entry. The record cannot grow without limit this way: a
board holds 32 entries, and each closes once, adding at most its code.

**The growth reserve is 32 KiB, up from 4 KiB, and has a stated job.** A command
checks the record before its operation-log entry, its history entry and the claim
it owes are written. The reserve holds those three at their widest, and a test
measures them.

**A message body is not cut or re-measured.** Its limit stays 1,024 raw bytes,
and the test charges it at six stored bytes each.

## Compatibility

- No durable field, enum variant or schema version changes.
- New refusals: an operation id over 1 KiB, and a member over 16 KiB of scopes.
- `AgentTeamError` is `#[non_exhaustive]`, so its two new variants are additive.
- **Rolling upgrade:** a replica of an earlier build that owns a record over
  252 KiB refuses its commands, and over 256 KiB its closes, as it does today. A re-sent notice
  lands once a replica of this build owns the team. That is also how a team
  already stuck recovers: nothing has to be migrated.

## Not covered

The payload encoding. Storing bytes as an array of numbers makes every
journal wider than it needs to be, but changing it is a durable and wire
format change for every entity.

## As built

- The widest record the test builds is 1,903,435 bytes, scopes included, against
  a command's limit of 2,064,384. A command writes at most 31,080 bytes after its
  check, against the 32,768 reserve.
- The settled figure above was first 1,474 and then 1,711, both copied by hand
  from the task's message format and both too small. The test now asks the task's
  own answering function, so it counts what a task sends.
- Two parts of the journal have no cap of the team's: the text of a task's refusal
  and the code of a failed delivery, stored as they arrive. A cap there belongs in
  the journal every entity shares, so it is left out. About 160 KB is spare.
