# A fan-in result table always fits (issue #269)

Short design, 2026-12-20. Follow-up to #266.

## The problem

When a run's fan-in group resolves and a call is awaiting it,
`try_resolve_fan_in` (`run.rs`) records the group's result table
(`fan_in_result_table`, `fan_in.rs`) as that call's tool result. The result must
fit `AGENT_TASK_INLINE_CONTENT_MAX_BYTES` (8,192 bytes of its JSON encoding).
When it doesn't, the error is dropped: the group resolves, the turn goes on, and
the await call never gets a result. A debug build panics on a
`debug_assert!(false)` instead.

The table has no limit of its own. A row repeats three values that come from
outside the run, and none of them is held to its stored size:

| Value | Comes from | Held to today |
|---|---|---|
| `workflow-tool` | the deployment's workflow tool id | 256 raw bytes; quotes and backslashes allowed |
| `terminal-reason` | the child's report; for a workflow, the host's `RecordWorkflowResult` | 64 raw bytes in the table, so up to 384 once escaped |
| `result-digest` | for a workflow, the host's `RecordWorkflowResult` | nothing at all |

Reproduced in two unit tests, both failing today:

- sixteen workflow children, tool ids of 256 quotes, reasons of quotes: a
  14,723-byte table;
- one 64 KiB digest: a 1,052,307-byte table. The digest is also stored on the
  workflow cell, so it grows the run's record without limit.

Delegation rows are not at risk: the delegation id is a hash, the digest is one
Rakka computed, and the reason is a task terminal-reason code. They get the same
cap on their reason for uniformity.

## The owner's choices (2026-12-20)

1. **Cap each value** so that sixteen rows always fit, and mark a value that was
   cut. Not "build, then shrink when too big".
2. **Refuse a malformed digest** at `RecordWorkflowResult`, recording nothing.
   Not "accept it and cut it in the table".

## The design

**Each row's outside values are held to a stored size.** Both are measured as
JSON escapes them and cut between characters, with `crate::run::bounded_escaped`:

- `workflow-tool`: at most 128 bytes;
- `terminal-reason`: at most 64 bytes, on both kinds of row. Today it is cut to
  64 raw bytes, which is the same for the ASCII codes Rakka writes.

**A digest is shown only when it is well formed:** the lowercase hexadecimal form
its algorithm produces, 32 characters for `Fnv1a128` and 64 for `Sha256`.
Otherwise `result-digest` is `null`. This covers digests an older build already
stored.

**A row that had a value cut or left out carries `"truncated": true`.** Every
other row is byte for byte what it is today.

At these caps the widest table, sixteen workflow rows with every label and value
at its longest, is 7,947 bytes. A test builds it and asserts that it fits, and
another test asserts that an ordinary table is unchanged.

**`RecordWorkflowResult` refuses a malformed digest** with
`AgentRunError::WorkflowResultRefused { code: "workflow-result-digest-invalid" }`,
before anything is recorded. "Malformed" means the same as above. The refusal is
the existing variant with a new code, so no enum changes. It is not memoized, so
a corrected resend applies. The terminal reason is still never refused over its
wording.

**A table that still doesn't fit is never dropped.** If `AgentTaskContent::inline`
refuses it anyway, the await call gets the table without its `children`, with
`"truncated": true`, so the model always learns the group's outcome. The
`debug_assert!(false)` goes. After the caps this path can't be reached, and a
test calls it directly to show the fallback fits.

## Compatibility

- No new durable field, enum variant or schema version.
- The table is a tool result. Its new `truncated` key appears only on a row that
  was cut, so a reader of today's tables sees no change on ordinary rows.
- A host that sends a malformed digest now gets a refusal it can fix and resend.
  An older build in a mixed fleet still accepts one.
- Docs: a compatibility entry, a CHANGELOG line, and the comments in `fan_in.rs`
  that claim the table is bounded by construction become true.

## Approaches considered

- **Shrink only when too big** (not chosen): build as today and cut only on
  overflow. The worst case would be decided at run time and harder to prove.
- **Accept any digest** (not chosen): the run's record could still grow without
  limit through this one field.

## Left to the builder

Names, the exact test shapes, and where the digest check lives (one function
both the table and the refusal use).
