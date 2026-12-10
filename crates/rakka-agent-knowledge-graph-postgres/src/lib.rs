#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! PostgreSQL binding for the communal knowledge-graph store SPI.
//!
//! This crate is the second, structurally different
//! [`KnowledgeGraphStore`] implementation of implementation-plan slice 2.4:
//! relational tables instead of ordered in-process maps, proven by running the
//! [`rakka_agent_knowledge_graph::conformance`] suite unchanged (scenario 20).
//! It never changes claim identity, provenance, trust, idempotency, or
//! authorization semantics — it only persists them
//! ([specification 13.6](../../../docs/plans/rakka-agent/spec.md)).
//!
//! # Design
//!
//! - **The `record` BYTEA is authoritative.** Claims and transitions are
//!   stored as their canonical `serde_json` encodings and rebuilt through the
//!   domain crate's `restore` doors, so schema-window gating, statement-digest
//!   re-derivation, and trust-coherence checks run fail-closed on every load.
//!   The columns beside it (`subject`, `predicate`, `object_node`, `trust`,
//!   `transition_count`, `tombstoned`) are denormalized only for traversal
//!   predicates and the compare-and-set fence; a row whose columns drift from
//!   its own record is refused, never silently preferred.
//! - **Every write is one data-modifying-CTE statement** — one implicit
//!   transaction on the shared pipelined client, never `BEGIN`/`COMMIT` — so
//!   a claim mutation, its transition row, and its operation-ledger row commit
//!   or fail together. The ledger stores each operation's original result;
//!   a replay answers those bytes, never a re-derivation (scenario 16), and a
//!   decided promotion gate is not re-evaluated on replay.
//! - **Erasure rewrites the ledger in the same statement.** A tombstone
//!   replaces the claim row with a content-free stub and sets the ledger rows
//!   of the claim's append and of every earlier transition to an `erased`
//!   kind with an empty payload; a delete removes the claim row and its
//!   transition rows and erases the same ledger rows, plus a tombstone's. An
//!   erased row keeps its operation id, which is what stops a replayed append
//!   from restoring the claim: the statement finds the row before it would
//!   insert anything. Erased and deleted ledger rows are kept for good.
//! - **A claim whose stored history is damaged is refused its erasure, unless
//!   the store opted in.** The ledger rows to erase are named by the claim
//!   and by its transition rows, so a claim whose rows are not the
//!   transitions its record counts cannot be erased whole by them: the
//!   stored result of a transition with no row holds the claim, and nothing
//!   names it, and a row that is not the claim's own names another claim's
//!   operation. A tombstone or a delete of such a claim answers
//!   `claim-history-damaged` and writes nothing. A store built
//!   [`with_damaged_history_erasure`](PostgresKnowledgeGraphStore::with_damaged_history_erasure)
//!   erases it, and finds the claim's stored results by reading every
//!   transition row of the tenant and space in the ledger.
//! - **A stub row's `transition_count` column holds a fence value**
//!   ([`TOMBSTONE_FENCE_TRANSITION_COUNT`]), not the count, so a transition
//!   statement from a binary that predates tombstones cannot match a stub and
//!   write the statement back over it.
//! - **Queries are keyset scans with the shared admission rule.**
//!   [`rakka_agent_knowledge_graph::store::ClaimFilter`] deliberately exposes
//!   no field accessors, so its predicate cannot be pushed into SQL; the store
//!   scans one scope in ascending claim-id order (`COLLATE "C"`, exactly the
//!   reference implementation's string order) and applies `admits` in Rust.
//!   Nothing is lost — the cursor resumes by claim-id position, not offset —
//!   and the cost is linear in one scope's corpus, the same exactness-first
//!   trade the pgvector retriever documents.
//! - **Keyword search is an index on the claim row, and the record still
//!   decides.** Four columns hold a claim's search words and the three fields
//!   a search restricts on; the statement that inserts the claim writes them.
//!   A search restricts and ranks in SQL through a GIN index over the words,
//!   with no bound on how many claims it considers, and every row it returns
//!   is then decoded, checked with the shared admission rule and scored with
//!   the shared scorer against its own record. A row the record does not
//!   admit is drift, refused like any other. A tombstone clears the words in
//!   its one statement, a delete removes the row, and a trigger on the table
//!   clears the words of any tombstoned row, so a withdrawn statement's words
//!   never outlive it whichever binary withdraws it (see [`MIGRATION_SQL`]).
//! - **Meaning-based search is opt-in, and needs pgvector.** A store built
//!   [`with_semantic_search`](PostgresKnowledgeGraphStore::with_semantic_search)
//!   keeps a claim's embedding in four more columns on its row, added by a
//!   migration of their own ([`SEMANTIC_MIGRATION_SQL`]). A search filters
//!   on the word index's columns and ranks by cosine distance in one exact
//!   scan of one tenant and space; the record still decides, a tombstone
//!   trigger clears the embedding of any tombstoned row, and an embedding
//!   write changes no tombstoned row. A store that does not opt in never
//!   names the `vector` extension, so the base schema needs none.
//! - **Traversal is the reference breadth-first expansion over bounded
//!   per-node queries.** A recursive CTE cannot express the global spent-edge
//!   set, the deterministic frontier-order/claim-id-order edge sequence, or
//!   truncation at the exact edge the budget cuts; round trips are bounded by
//!   the crate caps (at most 256 frontier nodes across at most 4 levels).
//!
//! Scope isolation is structural: every statement carries the scope's
//! `(tenant, space)` key columns, so a wrong-scope read answers exactly the
//! empty shape an empty space answers and a wrong-scope write fails with the
//! same `claim-not-found` an absent claim produces (scenario 18).
//!
//! The crate does not open its own connection: the deploying application
//! supplies a [`tokio_postgres::Client`] — created with its own TLS and
//! credential choices — and this crate runs bounded SQL against it. Schema is
//! applied by [`PostgresKnowledgeGraphStore::migrate`], idempotently, under
//! the crate's own advisory lock.
//!
//! # Rolling this build out
//!
//! Run `migrate` from this build **first**: its reads select the `tombstoned`
//! column. The migration is safe under binaries from before tombstones — the
//! new column has a default their statements never name, and the ledger's
//! check only widens. Then upgrade every binary that reads the graph, and only
//! then call `tombstone`, `delete` or the retention sweep. A binary that was
//! missed fails closed: a stub answers it `schema-version-ahead`, and a replay
//! of an erased operation answers it `claim-operation-conflict`.
//!
//! # The search index
//!
//! `migrate` adds the search index: four nullable columns and a trigger as
//! catalog-only changes, then two indexes built `CONCURRENTLY`, each in a
//! statement of its own, so that no reader or writer is blocked. The first
//! run holds an `ACCESS EXCLUSIVE` lock on the claim table for the catalog
//! changes alone: no row is scanned or rewritten under it. The index builds
//! take time in proportion to the claim table. Run this `migrate` to its end
//! before starting or restarting a node on a build from before the index:
//! such a node's own `migrate` can deadlock with a build in progress (see
//! [`PostgresKnowledgeGraphStore::migrate`]).
//!
//! A claim appended by this build is searchable as soon as it is stored. A
//! claim that predates the migration, or that a node on an earlier build
//! appends afterwards, has no index: search does not find it and reports
//! `unindexed` for its space. [`PostgresKnowledgeGraphStore::index_claims`]
//! indexes such claims a bounded page at a time. No loop in Rakka calls it; a
//! deployment calls it for each space until it answers no cursor, and again
//! whenever a search reports `unindexed`.
//!
//! Rolling back needs no schema change. An earlier build ignores the four
//! columns, and the trigger keeps clearing a tombstoned row's words under it.
//!
//! Erasure reaches the index. A tombstone clears the claim's search words in
//! its one statement, a delete removes the row, and the trigger enforces the
//! rule for any statement that forgets: a tombstoned row holds no search
//! words. The index therefore joins the claim row, the transition rows and
//! the replay ledger as what a tombstone and a delete clear (issue #68).
//!
//! The store's `search` is what
//! [`rakka_agent_knowledge_graph::KnowledgeGraphCommunalRetriever`] ranks
//! with, which is how an indexed claim reaches a model context. The full
//! roll order is in `docs/rakka-compatibility.md`.
//!
//! Gated tests run only when `RAKKA_POSTGRES_TEST_DSN` is set, like the other
//! PostgreSQL adapter crates:
//!
//! ```sh
//! RAKKA_POSTGRES_TEST_DSN=postgres://postgres:postgres@localhost:5432/postgres \
//!     cargo test -p rakka-agent-knowledge-graph-postgres
//! ```

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rakka_agent::{MemoryClassification, MemoryEmbeddingRef};
use rakka_agent_knowledge_graph::claim::{
    Claim, ClaimId, ClaimNodeId, ClaimOperationId, ClaimRecord,
};
use rakka_agent_knowledge_graph::error::{ClaimError, ClaimFuture, ClaimResult};
use rakka_agent_knowledge_graph::promotion::{validate_promotion, ClaimPromotionPolicy};
use rakka_agent_knowledge_graph::scope::KnowledgeSpaceScope;
use rakka_agent_knowledge_graph::store::{
    ClaimCursor, ClaimFilter, ClaimPage, ClaimTransitionCursor, ClaimTransitionPage,
    ClaimTraversal, ClaimTraversalDirection, ClaimTraversalReport, KnowledgeGraphCapabilities,
    KnowledgeGraphCapability, KnowledgeGraphStore,
};
use rakka_agent_knowledge_graph::tombstone::{ClaimDeleteRequest, ClaimTombstoneRequest};
use rakka_agent_knowledge_graph::transition::{
    ClaimTransitionOutcome, ClaimTrustTransition, ClaimTrustTransitionRecord,
    ClaimTrustTransitionRequest,
};
use rakka_agent_knowledge_graph::ClaimTrustStatus;
use rakka_agent_knowledge_graph::CLAIM_TOMBSTONE_MARKER;
use rakka_agent_knowledge_graph::{
    ClaimEmbedding, ClaimEmbeddingPage, ClaimSearch, ClaimSearchReport, ClaimSemanticSearch,
};
use rakka_agent_workflow::AgentTimestampMillis;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row};

mod erasure;
mod search;
mod semantic;

pub use search::{
    ClaimSearchIndexPage, CLAIM_SEARCH_INDEX_PAGE_MAX_ROWS, CLAIM_SEARCH_INDEX_WRITE_SQL,
    CLAIM_SEARCH_SQL,
};
pub use semantic::{
    CLAIM_EMBEDDING_WRITE_SQL, CLAIM_SEMANTIC_SEARCH_SQL, EMBEDDING_CHECK_NAME,
    EMBEDDING_TRIGGER_NAME, SEMANTIC_MIGRATION_SQL, SEMANTIC_MIGRATION_VALIDATE_SQL,
};

/// Stable backend name, reported for diagnostics and error detail.
pub const BACKEND_NAME: &str = "postgres";

/// The claim table.
pub const CLAIM_TABLE_NAME: &str = "rakka_agent_knowledge_claim";

/// The append-only trust-transition table.
pub const TRANSITION_TABLE_NAME: &str = "rakka_agent_knowledge_claim_transition";

/// The operation-ledger table.
pub const OPERATION_TABLE_NAME: &str = "rakka_agent_knowledge_claim_op";

/// Advisory-lock id serializing concurrent migrations of this crate's schema.
///
/// A bare `CREATE TABLE IF NOT EXISTS` can race two migrators against
/// PostgreSQL's system catalogs; taking a session advisory lock first makes
/// the migration safe to run concurrently. The id is this crate's own —
/// distinct from every other Rakka PostgreSQL adapter's lock — because a
/// shared id would needlessly serialize unrelated subsystems' migrations in a
/// shared database (the lesson `rakka-agent-postgres` records).
pub const MIGRATION_LOCK_ID: i64 = 982_451_927;

/// How long [`PostgresKnowledgeGraphStore::migrate`] waits for another
/// migrator's lock before it gives up, unless the store was given its own
/// wait with [`PostgresKnowledgeGraphStore::with_migration_lock_wait`]: five
/// minutes.
///
/// A waiter cannot tell a lock that a cancelled migration left behind from
/// one a first migration still holds while it builds its indexes. Five
/// minutes covers the second on a claim table of moderate size; a deployment
/// with a larger one sets a longer wait on the nodes that start during it.
pub const DEFAULT_MIGRATION_LOCK_WAIT: Duration = Duration::from_secs(300);

/// Largest number of compare-and-set attempts one [`transition`] call makes
/// before failing with `claim-backend-failed`.
///
/// Each lost race re-reads the claim and re-runs legality against the state
/// that beat it, so a bounded retry converges under contention exactly as the
/// in-memory store's lock does; exhaustion is an explicit refusal, never a
/// silently wrong answer.
///
/// [`transition`]: KnowledgeGraphStore::transition
pub const TRANSITION_CAS_MAX_ATTEMPTS: usize = 8;

/// The value a tombstoned stub's row holds in its `transition_count` column.
///
/// Not the claim's transition count — that stays in the authoritative record —
/// but a reserved value above every count a claim can reach
/// (`CLAIM_MAX_TRUST_TRANSITIONS` is 32), so **no reader can hold it as an
/// expectation**. It exists for binaries from before tombstones: their
/// transition statement fences only on the transition count they read, and a
/// tombstone does not change that count. Had the stub row kept it, a
/// transition such a binary had in flight when the tombstone committed would
/// still match the row and write the full statement back over the stub. With
/// the fence value in the column, that update matches nothing.
///
/// This is the one stated exception to "the denormalized columns agree with
/// the record", and the drift check knows it: a stub row holding any other
/// value is refused as drift.
pub const TOMBSTONE_FENCE_TRANSITION_COUNT: i32 = i32::MAX;

/// Rows one query-scan batch reads before admission filtering.
const QUERY_SCAN_BATCH_ROWS: i64 = 256;

/// Name of the GIN index over a claim row's search words: what answers
/// "which claims share a word with this query". A compatibility surface: the
/// migration finds, validates and rebuilds the index by this name.
pub const SEARCH_TOKENS_INDEX_NAME: &str = "rakka_agent_knowledge_claim_search_tokens";

/// Name of the partial index over live claim rows that have no search words
/// yet: what answers "does this space hold claims the search index does not
/// cover", and the cursor of the indexing pass. A compatibility surface.
pub const UNINDEXED_INDEX_NAME: &str = "rakka_agent_knowledge_claim_unindexed";

/// Name of the row trigger, and of the function it runs, that clears a
/// tombstoned claim row's search words. A compatibility surface.
pub const SEARCH_TRIGGER_NAME: &str = "rakka_agent_knowledge_claim_clear_search";

/// Idempotent schema for the communal knowledge-graph tables.
///
/// `claim_id` collates as `"C"` so SQL ordering and range comparisons are
/// byte order — exactly the reference implementation's Rust string order —
/// whatever the database's default collation. `subject`, `predicate`,
/// `object_node`, and `trust` are denormalized from the record purely so the
/// bounded traversal can filter ahead of its per-node `LIMIT`;
/// `transition_count` is the compare-and-set fence. The `record` column is
/// the authoritative claim, re-validated fail-closed on every load. The
/// operation ledger is scope-wide — not claim-scoped — which is what makes an
/// operation id reused across kinds detectable (`claim-operation-conflict`).
/// Its `result` stays `NOT NULL` through erasure: an erased row and a delete's
/// own row hold empty bytes, never `NULL`, so a binary from before tombstones
/// that reads one decodes a value rather than panicking on a null.
///
/// Fresh tables are created in the current shape. Existing ones are upgraded
/// in place by the trailing block, which adds the `tombstoned` column and
/// widens the ledger's `kind` check — each only when it is not already there.
///
/// What the upgrade costs, stated exactly, because it runs while earlier
/// binaries are serving:
///
/// - The whole of this text is one statement batch and so one transaction.
///   The first time it runs against an earlier schema it takes an `ACCESS
///   EXCLUSIVE` lock on the claim table (for the column) and on the ledger
///   table (for the check), and holds both until the batch commits. Nothing in
///   the batch scans or rewrites a table — a column with a constant default is
///   a catalog change, and the wider check is added `NOT VALID` — so the locks
///   are held for catalog work only.
/// - The scan that validates the wider check is **not** here. It is
///   [`MIGRATION_VALIDATE_SQL`], which [`PostgresKnowledgeGraphStore::migrate`]
///   runs as a statement of its own, under a lock a writer does not conflict
///   with.
/// - A repeat run alters nothing and takes no lock a writer waits for.
///   `CREATE INDEX IF NOT EXISTS` locks its table before it looks for the
///   index, so the batch looks first (issue #252).
/// - The batch sets no `lock_timeout`. A session holding a conflicting lock on
///   either table (a long `pg_dump`, say) makes the upgrade wait, and
///   statements arriving behind it wait too. A deployment that would rather
///   fail fast sets `lock_timeout` on the session it migrates from.
///
/// Both changes are safe under a binary from before tombstones that is still
/// appending: its insert does not name the new column, and both kinds it
/// writes are in the wider check.
///
/// # The search index
///
/// A claim row also carries a keyword-search index (issue #69): four nullable
/// columns, a trigger and two indexes.
///
/// - `search_tokens` holds the claim's search words
///   ([`claim_search_tokens`](rakka_agent_knowledge_graph::claim_search_tokens)),
///   compared bytewise. `NULL` means the row is not indexed; an indexed claim
///   with no words holds an empty array.
/// - `search_classification`, `search_confidence_bps` and
///   `search_read_capabilities` copy three fields of the record that never
///   change after the append, so a search can restrict before it ranks.
///
/// **A tombstoned row holds no search words, and the database enforces it.**
/// The row trigger [`SEARCH_TRIGGER_NAME`] sets `search_tokens` to `NULL` on
/// any inserted or updated row whose `tombstoned` is true. Its `WHEN` clause
/// lets it fire only for a tombstoned row that still holds words, so an
/// ordinary write pays nothing for it. The rule therefore holds for a binary
/// from before the index, whose tombstone statement does not name the column,
/// and for any statement written later that forgets to.
///
/// What this part of the upgrade costs while earlier binaries serve:
///
/// - In this batch, the four columns are added by one `ALTER TABLE` and the
///   trigger is created, each only when absent. Nullable columns with no
///   default and a trigger are catalog changes: under the `ACCESS EXCLUSIVE`
///   lock the batch already takes on the claim table, nothing is scanned or
///   rewritten.
/// - The two indexes are **not** here. `CREATE INDEX CONCURRENTLY` cannot run
///   inside a transaction, so [`PostgresKnowledgeGraphStore::migrate`] sends
///   each as a statement of its own after this batch. A concurrent build does
///   not block reads or writes; it takes time in proportion to the table, and
///   waits for the transactions that were open when it began.
/// - A repeat run alters nothing: no column, no trigger, no function and no
///   index is written again.
///
/// An earlier binary's append leaves the four columns `NULL`, which is what
/// "not indexed" means; its trust transition and its delete do not involve
/// them; and its tombstone is covered by the trigger.
pub const MIGRATION_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS rakka_agent_knowledge_claim (
    tenant TEXT NOT NULL,
    space TEXT NOT NULL,
    claim_id TEXT COLLATE "C" NOT NULL,
    operation_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    predicate TEXT NOT NULL,
    object_node TEXT,
    trust TEXT NOT NULL CHECK (trust IN ('proposed', 'verified', 'disputed', 'retracted')),
    transition_count INTEGER NOT NULL CHECK (transition_count >= 0),
    record BYTEA NOT NULL,
    tombstoned BOOLEAN NOT NULL DEFAULT FALSE,
    search_tokens TEXT[] COLLATE "C",
    search_classification TEXT,
    search_confidence_bps INTEGER,
    search_read_capabilities TEXT[] COLLATE "C",
    PRIMARY KEY (tenant, space, claim_id)
);

DO $migrate$
BEGIN
    IF to_regclass(format('%I.rakka_agent_knowledge_claim_subject', current_schema())) IS NULL THEN
        CREATE INDEX IF NOT EXISTS rakka_agent_knowledge_claim_subject
            ON rakka_agent_knowledge_claim (tenant, space, subject);
    END IF;
    IF to_regclass(format('%I.rakka_agent_knowledge_claim_object', current_schema())) IS NULL THEN
        CREATE INDEX IF NOT EXISTS rakka_agent_knowledge_claim_object
            ON rakka_agent_knowledge_claim (tenant, space, object_node)
            WHERE object_node IS NOT NULL;
    END IF;
END
$migrate$;

CREATE TABLE IF NOT EXISTS rakka_agent_knowledge_claim_transition (
    tenant TEXT NOT NULL,
    space TEXT NOT NULL,
    claim_id TEXT COLLATE "C" NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal > 0),
    record BYTEA NOT NULL,
    PRIMARY KEY (tenant, space, claim_id, ordinal)
);

CREATE TABLE IF NOT EXISTS rakka_agent_knowledge_claim_op (
    tenant TEXT NOT NULL,
    space TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    result BYTEA NOT NULL,
    PRIMARY KEY (tenant, space, operation_id),
    CONSTRAINT rakka_agent_knowledge_claim_op_kind_check
        CHECK (kind IN ('append', 'transition', 'tombstone', 'delete', 'erased'))
);

DO $migrate$
DECLARE
    stale RECORD;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'rakka_agent_knowledge_claim'::regclass
          AND attname = 'tombstoned'
          AND NOT attisdropped
    ) THEN
        ALTER TABLE rakka_agent_knowledge_claim
            ADD COLUMN tombstoned BOOLEAN NOT NULL DEFAULT FALSE;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'rakka_agent_knowledge_claim_op'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%''erased''%'
    ) THEN
        FOR stale IN
            SELECT conname FROM pg_constraint
            WHERE conrelid = 'rakka_agent_knowledge_claim_op'::regclass
              AND contype = 'c'
              AND pg_get_constraintdef(oid) LIKE '%kind%'
        LOOP
            EXECUTE format(
                'ALTER TABLE rakka_agent_knowledge_claim_op DROP CONSTRAINT %I',
                stale.conname
            );
        END LOOP;
        ALTER TABLE rakka_agent_knowledge_claim_op
            ADD CONSTRAINT rakka_agent_knowledge_claim_op_kind_check
            CHECK (kind IN ('append', 'transition', 'tombstone', 'delete', 'erased'))
            NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'rakka_agent_knowledge_claim'::regclass
          AND attname = 'search_tokens'
          AND NOT attisdropped
    ) THEN
        ALTER TABLE rakka_agent_knowledge_claim
            ADD COLUMN search_tokens TEXT[] COLLATE "C",
            ADD COLUMN search_classification TEXT,
            ADD COLUMN search_confidence_bps INTEGER,
            ADD COLUMN search_read_capabilities TEXT[] COLLATE "C";
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'rakka_agent_knowledge_claim'::regclass
          AND tgname = 'rakka_agent_knowledge_claim_clear_search'
          AND NOT tgisinternal
    ) THEN
        CREATE OR REPLACE FUNCTION rakka_agent_knowledge_claim_clear_search() RETURNS trigger
        LANGUAGE plpgsql AS $clear$
        BEGIN
            NEW.search_tokens := NULL;
            RETURN NEW;
        END
        $clear$;

        CREATE TRIGGER rakka_agent_knowledge_claim_clear_search
            BEFORE INSERT OR UPDATE ON rakka_agent_knowledge_claim
            FOR EACH ROW
            WHEN (NEW.tombstoned AND NEW.search_tokens IS NOT NULL)
            EXECUTE FUNCTION rakka_agent_knowledge_claim_clear_search();
    END IF;
END
$migrate$;
"#;

/// The two search indexes, by name, each with the statement that builds it.
///
/// Each statement is sent alone by
/// [`PostgresKnowledgeGraphStore::migrate`]: a concurrent build cannot share
/// a transaction with anything.
const SEARCH_INDEX_BUILDS: [(&str, &str); 2] = [
    (
        SEARCH_TOKENS_INDEX_NAME,
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS rakka_agent_knowledge_claim_search_tokens \
         ON rakka_agent_knowledge_claim USING GIN (search_tokens)",
    ),
    (
        UNINDEXED_INDEX_NAME,
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS rakka_agent_knowledge_claim_unindexed \
         ON rakka_agent_knowledge_claim (tenant, space, claim_id) \
         WHERE search_tokens IS NULL AND NOT tombstoned",
    ),
];

/// The pause between two attempts to take the migration lock: fifty
/// milliseconds, spent in the database so the crate needs no timer of its
/// own. The statement ends by itself, so nothing can wait on it for long.
const MIGRATION_LOCK_PAUSE_SQL: &str = "SELECT pg_sleep(0.05)";

/// Reads the session that holds the migration lock: its backend process id,
/// and what `pg_stat_activity` says of its state and of how long it has been
/// connected.
///
/// `pg_locks` shows a 64-bit advisory key as two 32-bit halves, the high
/// half in `classid` and the low half in `objid`, with `objsubid` 1. An
/// advisory lock belongs to one database, so the row is matched on this
/// one. The join is a left join, and the state and the connection time may
/// be null: the server withholds both, of another role's session, from a
/// role without `pg_read_all_stats`. Nothing else is selected: no query
/// text, no application name, no client address.
const MIGRATION_LOCK_HOLDER_SQL: &str = "\
    SELECT l.pid, a.state, EXTRACT(EPOCH FROM (now() - a.backend_start))::bigint \
    FROM pg_locks l \
    LEFT JOIN pg_stat_activity a ON a.pid = l.pid \
    WHERE l.locktype = 'advisory' AND l.granted \
      AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
      AND l.classid = (($1::bigint >> 32) & 4294967295)::oid \
      AND l.objid = ($1::bigint & 4294967295)::oid \
      AND l.objsubid = 1 \
    LIMIT 1";

/// Whether one index of the claim table exists and is valid; no row when it
/// does not exist.
///
/// The index is found through its table, not by name along the search path,
/// where another schema's index of the same name would pass for it.
const INDEX_VALID_SQL: &str = "
SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE i.indrelid = 'rakka_agent_knowledge_claim'::regclass AND c.relname = $1
";

/// Validates the ledger's widened `kind` check, when [`MIGRATION_SQL`] left
/// it unvalidated.
///
/// A statement of its own, and so a transaction of its own: `VALIDATE
/// CONSTRAINT` takes a `SHARE UPDATE EXCLUSIVE` lock, which reads and writes
/// do not conflict with, but only once the `ACCESS EXCLUSIVE` lock the check
/// was added under has been released by a commit. Run inside the batch that
/// added the check, the scan of the whole ledger would happen under that
/// exclusive lock and stall every graph statement for as long as it took.
///
/// The check refuses new rows from the moment it is added, validated or not,
/// and every row written before it passed the narrower check it replaced, so
/// validation cannot fail and nothing depends on it having run. It is run so
/// an upgraded schema ends identical to a fresh one. A repeat run does nothing.
pub const MIGRATION_VALIDATE_SQL: &str = r#"
DO $validate$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'rakka_agent_knowledge_claim_op'::regclass
          AND conname = 'rakka_agent_knowledge_claim_op_kind_check'
          AND NOT convalidated
    ) THEN
        ALTER TABLE rakka_agent_knowledge_claim_op
            VALIDATE CONSTRAINT rakka_agent_knowledge_claim_op_kind_check;
    END IF;
END
$validate$;
"#;

/// One append: the ledger is consulted, the claim row and its ledger row are
/// written together, and the final row reports which door answered — all one
/// statement, so there is no crash window between the claim and its ledger.
///
/// The ledger insert carries no `ON CONFLICT` clause, on purpose. It runs only
/// when the claim row was inserted, so a ledger row already there means the
/// operation id was spent between this statement's snapshot and its insert —
/// and the one way that happens for an honest writer is the dangerous one: a
/// duplicate of an append waits on the original's uncommitted claim row, the
/// original commits, a delete of that claim commits, and the duplicate then
/// finds no claim row and inserts it. Skipping the ledger insert there would
/// leave a deleted claim restored beside its erased ledger row. Failing it
/// aborts the whole statement, claim insert included; `append` then reads the
/// ledger and answers from it.
///
/// The claim insert also writes the row's search index (`$11` to `$14`), so a
/// claim is searchable as soon as it is stored and no second write exists
/// that could be lost.
const APPEND_SQL: &str = "
WITH existing_op AS (
    SELECT kind, result FROM rakka_agent_knowledge_claim_op
    WHERE tenant = $1 AND space = $2 AND operation_id = $3
), ins_claim AS (
    INSERT INTO rakka_agent_knowledge_claim
        (tenant, space, claim_id, operation_id, subject, predicate,
         object_node, trust, transition_count, record,
         search_tokens, search_classification, search_confidence_bps,
         search_read_capabilities)
    SELECT $1, $2, $4, $3, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14
    WHERE NOT EXISTS (SELECT 1 FROM existing_op)
    ON CONFLICT (tenant, space, claim_id) DO NOTHING
    RETURNING claim_id
), ins_op AS (
    INSERT INTO rakka_agent_knowledge_claim_op (tenant, space, operation_id, kind, result)
    SELECT $1, $2, $3, 'append', $10 FROM ins_claim
)
SELECT EXISTS (SELECT 1 FROM existing_op) AS replayed,
       (SELECT kind   FROM existing_op)   AS replay_kind,
       (SELECT result FROM existing_op)   AS replay_result,
       EXISTS (SELECT 1 FROM ins_claim)   AS applied
";

/// One transition write: the compare-and-set fence on `transition_count` is
/// what makes the claim update, the transition append, and the ledger row an
/// all-or-nothing outcome of exactly the state the caller read.
const TRANSITION_SQL: &str = "
WITH existing_op AS (
    SELECT kind, result FROM rakka_agent_knowledge_claim_op
    WHERE tenant = $1 AND space = $2 AND operation_id = $3
), upd AS (
    UPDATE rakka_agent_knowledge_claim
    SET trust = $4, transition_count = $5, record = $6
    WHERE tenant = $1 AND space = $2 AND claim_id = $7
      AND transition_count = $8
      AND NOT EXISTS (SELECT 1 FROM existing_op)
    RETURNING claim_id
), ins_tr AS (
    INSERT INTO rakka_agent_knowledge_claim_transition (tenant, space, claim_id, ordinal, record)
    SELECT $1, $2, $7, $9, $10 FROM upd
), ins_op AS (
    INSERT INTO rakka_agent_knowledge_claim_op (tenant, space, operation_id, kind, result)
    SELECT $1, $2, $3, 'transition', $11 FROM upd
    ON CONFLICT (tenant, space, operation_id) DO NOTHING
)
SELECT EXISTS (SELECT 1 FROM existing_op) AS replayed,
       (SELECT kind   FROM existing_op)   AS replay_kind,
       (SELECT result FROM existing_op)   AS replay_result,
       EXISTS (SELECT 1 FROM upd)         AS applied
";

const GET_SQL: &str = "
SELECT record, tombstoned FROM rakka_agent_knowledge_claim
WHERE tenant = $1 AND space = $2 AND claim_id = $3
";

/// What every fenced write starts from: the ledger row of its operation id
/// and the head of its claim, read by **one statement** and therefore under
/// one snapshot.
///
/// Read separately, the two leave a window: a racer running the same
/// operation can commit between them, and a reader that saw no ledger row
/// then sees a claim its own operation already moved — and refuses a replay
/// it should have answered (`claim-transition-illegal` for a transition whose
/// target the claim now holds, `claim-tombstoned` for a tombstone that
/// already landed, `claim-not-found` for a delete that already did). A write
/// commits its claim change and its ledger row together, so one snapshot sees
/// both or neither.
const WRITE_START_SQL: &str = "
SELECT op.kind, op.result, claim.record, claim.tombstoned, claim.transition_count
FROM (SELECT 1) AS one
LEFT JOIN rakka_agent_knowledge_claim_op AS op
       ON op.tenant = $1 AND op.space = $2 AND op.operation_id = $3
LEFT JOIN rakka_agent_knowledge_claim AS claim
       ON claim.tenant = $1 AND claim.space = $2 AND claim.claim_id = $4
";

const LEDGER_SQL: &str = "
SELECT kind, result FROM rakka_agent_knowledge_claim_op
WHERE tenant = $1 AND space = $2 AND operation_id = $3
";

const QUERY_SCAN_FIRST_SQL: &str = "
SELECT claim_id, record, tombstoned FROM rakka_agent_knowledge_claim
WHERE tenant = $1 AND space = $2
ORDER BY claim_id
LIMIT $3
";

const QUERY_SCAN_AFTER_SQL: &str = "
SELECT claim_id, record, tombstoned FROM rakka_agent_knowledge_claim
WHERE tenant = $1 AND space = $2 AND claim_id > $3
ORDER BY claim_id
LIMIT $4
";

const TRANSITIONS_SQL: &str = "
SELECT record FROM rakka_agent_knowledge_claim_transition
WHERE tenant = $1 AND space = $2 AND claim_id = $3 AND ordinal > $4
ORDER BY ordinal
LIMIT $5
";

/// The candidate edges one frontier node yields, every traversal predicate —
/// edge shape, trust, predicate set, spent exclusion, direction — ahead of
/// the `LIMIT`, so a budget's worth of candidates is a budget's worth of
/// followable edges, never a shorter answer post-filtered in Rust.
const TRAVERSAL_EDGE_SCAN_SQL: &str = "
SELECT claim_id, record, tombstoned FROM rakka_agent_knowledge_claim
WHERE tenant = $1 AND space = $2
  AND NOT tombstoned
  AND object_node IS NOT NULL
  AND trust = ANY($3)
  AND ($4::TEXT[] IS NULL OR predicate = ANY($4))
  AND NOT (claim_id = ANY($5))
  AND (CASE $6::TEXT
       WHEN 'outbound' THEN subject = $7
       WHEN 'inbound' THEN object_node = $7
       ELSE (subject = $7 OR object_node = $7)
       END)
ORDER BY claim_id
LIMIT $8
";

/// The ledger kind of an applied append.
const KIND_APPEND: &str = "append";
/// The ledger kind of an applied transition.
const KIND_TRANSITION: &str = "transition";
/// The ledger kind of an applied tombstone; its payload is the stub.
const KIND_TOMBSTONE: &str = "tombstone";
/// The ledger kind of an applied delete; its payload is empty.
const KIND_DELETE: &str = "delete";
/// The ledger kind of an operation whose payload a later tombstone or delete
/// of its claim erased; its payload is empty.
const KIND_ERASED: &str = "erased";

/// What the operation ledger answered for one operation id.
enum LedgerHit {
    /// An applied append, with the claim it stored.
    Append(Vec<u8>),
    /// An applied transition, with the outcome it produced.
    Transition(Vec<u8>),
    /// An applied tombstone, with the stub it stored.
    Tombstone(Vec<u8>),
    /// An applied delete.
    Deleted,
    /// An operation whose payload was erased with its claim.
    Erased,
}

/// What one fenced write found when it read its operation and its claim
/// together.
enum WriteStart {
    /// The operation id is already spent; the ledger answers. The flag says
    /// whether the claim the request names exists in the scope, which is how
    /// an erasure tells its own replay from the same id sent for another
    /// claim.
    Spent(LedgerHit, bool),
    /// The operation is new and the claim does not exist in the scope.
    Absent,
    /// The operation is new; the claim, and the fence its row holds.
    Present(Box<Claim>, i32),
}

impl LedgerHit {
    /// Reads one ledger row. An unrecognized kind is a failure, never a guess:
    /// a row this build cannot interpret must not be replayed as an append.
    fn from_row(kind: &str, result: Vec<u8>) -> ClaimResult<Self> {
        match kind {
            KIND_APPEND => Ok(Self::Append(result)),
            KIND_TRANSITION => Ok(Self::Transition(result)),
            KIND_TOMBSTONE => Ok(Self::Tombstone(result)),
            KIND_DELETE => Ok(Self::Deleted),
            KIND_ERASED => Ok(Self::Erased),
            other => Err(ClaimError::Backend {
                backend: BACKEND_NAME.to_string(),
                message: format!("the ledger holds an operation of unknown kind {other:?}"),
            }),
        }
    }
}

/// The PostgreSQL [`KnowledgeGraphStore`].
#[derive(Clone)]
pub struct PostgresKnowledgeGraphStore {
    client: Arc<Client>,
    migration_lock_wait: Duration,
    /// Whether this store opted in to meaning-based search.
    semantic_search: bool,
    /// Whether this store erases a claim whose stored history is damaged.
    damaged_history_erasure: bool,
}

impl PostgresKnowledgeGraphStore {
    /// Creates a store over an owned client.
    #[must_use]
    pub fn new(client: Client) -> Self {
        Self::from_shared_client(Arc::new(client))
    }

    /// Creates a store that shares an already-`Arc`-wrapped client.
    #[must_use]
    pub fn from_shared_client(client: Arc<Client>) -> Self {
        Self {
            client,
            migration_lock_wait: DEFAULT_MIGRATION_LOCK_WAIT,
            semantic_search: false,
            damaged_history_erasure: false,
        }
    }

    /// Opts this store in to meaning-based search.
    ///
    /// A store built this way reports
    /// [`KnowledgeGraphCapability::SemanticSearch`], serves its three
    /// operations, and its [`Self::migrate`] also applies
    /// [`SEMANTIC_MIGRATION_SQL`], which needs the `vector` extension
    /// (pgvector) and fails where the database cannot provide it. A store
    /// built without it never names the extension and refuses the three
    /// operations with `claim-capability-unsupported`, whatever another node
    /// did to the table: this flag is the only source of the capability,
    /// because the capability report reads no database.
    ///
    /// Every session of a store that opted in must have the schema that
    /// holds the extension on its search path.
    #[must_use]
    pub const fn with_semantic_search(mut self) -> Self {
        self.semantic_search = true;
        self
    }

    /// Whether this store opted in to meaning-based search.
    #[must_use]
    pub const fn serves_semantic_search(&self) -> bool {
        self.semantic_search
    }

    /// Sets how long [`Self::migrate`] waits for another migrator's lock
    /// before it gives up. The default is [`DEFAULT_MIGRATION_LOCK_WAIT`].
    ///
    /// The lock is always tried at least once, so a wait of zero means "try
    /// once". A node that starts while a first migration is still building
    /// its indexes for longer than the wait fails, and succeeds on a retry;
    /// give such a node a longer wait.
    #[must_use]
    pub fn with_migration_lock_wait(mut self, wait: Duration) -> Self {
        self.migration_lock_wait = wait;
        self
    }

    /// Lets this store tombstone and delete a claim whose stored history is
    /// damaged.
    ///
    /// A claim's history is whole when, for each ordinal from one to its
    /// record's transition count, the store holds one row whose record is
    /// that claim's transition of that ordinal, and no other row. Anything
    /// else is damage: a row missing, a row too many, a row that is another
    /// claim's, or a row that cannot be read. The store never leaves a claim
    /// so; rows edited by hand, or tables restored to different moments, do.
    /// A store that has not opted in refuses the tombstone and the delete of
    /// such a claim `claim-history-damaged`, writes nothing and spends no
    /// operation id.
    ///
    /// A store that opted in erases it as it erases any claim, in one fenced
    /// statement. It clears the stored results of the operations the claim
    /// itself names, its append and its tombstone. For its transitions it
    /// asks no stored row, and reads **every transition row of the tenant
    /// and space in the operation ledger** for stored results that belong to
    /// the claim: the result of a transition holds the whole claim as it
    /// stood, and for one with no row only the ledger still has it. That
    /// read is not keyed. It takes time in proportion to the space's ledger,
    /// once for each attempt to erase a damaged claim, and an attempt that
    /// loses a race reads it again, which is why it is a choice. A claim
    /// whose history is whole is erased exactly as by a store that did not
    /// opt in.
    ///
    /// What it cannot do: a stored result in that ledger that mentions the
    /// claim and cannot be parsed fails the erasure with
    /// `claim-backend-failed`, in a message that names the result's
    /// operation.
    ///
    /// The retention sweep run through an opted-in store deletes a damaged
    /// claim whose history ends where its record says, and so pays that read
    /// for each one. It still only counts the rest
    /// ([`rakka_agent_knowledge_graph::retention`]).
    #[must_use]
    pub const fn with_damaged_history_erasure(mut self) -> Self {
        self.damaged_history_erasure = true;
        self
    }

    /// Whether this store erases a claim whose stored history is damaged.
    #[must_use]
    pub const fn damaged_history_erasure(&self) -> bool {
        self.damaged_history_erasure
    }

    /// How long [`Self::migrate`] waits for another migrator's lock.
    #[must_use]
    pub const fn migration_lock_wait(&self) -> Duration {
        self.migration_lock_wait
    }

    /// Applies the idempotent schema under the crate's advisory lock.
    ///
    /// Three steps, each its own transaction: [`MIGRATION_SQL`], then
    /// [`MIGRATION_VALIDATE_SQL`], then the two search indexes, each built
    /// `CONCURRENTLY` in a statement of its own so that a build never blocks a
    /// reader or a writer. A concurrent build that was cancelled leaves an
    /// invalid index behind, which `IF NOT EXISTS` would keep; such an index
    /// is dropped and built again.
    ///
    /// The index builds take time in proportion to the claim table and wait
    /// for transactions that were open when they began, so the first run
    /// against a large table returns when the builds do. A repeat run alters
    /// nothing.
    ///
    /// Migrators on this build serialize on the advisory lock without holding
    /// anything while they wait, so any number may start at once. **A node on
    /// a build from before the search index is different:** its `migrate`
    /// blocks inside `pg_advisory_lock`, holding a snapshot, and a concurrent
    /// index build waits for every older snapshot. If such a node starts its
    /// own `migrate` while the indexes are first being built, the two wait on
    /// each other and PostgreSQL fails one of them with `deadlock detected`.
    /// Nothing is damaged: a cancelled build leaves an invalid index, which
    /// the next run of this `migrate` drops and builds again. Run the first
    /// migration to its end before starting or restarting a node on an
    /// earlier build.
    ///
    /// # Do not cancel
    ///
    /// The advisory lock is a session lock, released by the last statement
    /// of this call. A call that is dropped or timed out part-way never
    /// reaches that statement, and the lock stays held on the connection for
    /// as long as that connection lives. A retry on the same connection
    /// succeeds, because a session lock is re-entrant, and still leaves one
    /// hold behind. After a cancelled `migrate`, close the connection. Do
    /// not run `migrate` under a deadline shorter than the index builds.
    ///
    /// # The wait for another migrator
    ///
    /// A migrator that finds the lock held waits for it, trying again every
    /// fifty milliseconds, for no longer than the store's lock wait:
    /// [`DEFAULT_MIGRATION_LOCK_WAIT`] unless
    /// [`Self::with_migration_lock_wait`] set another. Then it stops and
    /// returns a refusal that names the session holding the lock: its
    /// backend process id, how long it has been connected, and its state.
    /// The refusal carries no query text, application name, client address
    /// or connection string. A waiter that gives up holds nothing.
    ///
    /// The refusal's message begins `migration lock not acquired within`.
    /// That beginning is stable, and is how a caller tells this refusal from
    /// another backend failure; the rest is written for a person. Where the
    /// server withholds the holder's connection age or state, the message
    /// says they are unknown. Where the holder released the lock just before
    /// it was read, the message says so, and `migrate` can be run again.
    /// Where the holder could not be read at all, the message says that and
    /// gives the SQLSTATE of the failed read.
    ///
    /// A waiter cannot tell a lock a cancelled call left behind from one a
    /// first migration still holds while it builds its indexes. The holder's
    /// state is the best signal there is, and it is a weak one. A session
    /// that is `idle` is not migrating. A session that is `active` may be
    /// migrating, or may be serving an unrelated query on a connection that
    /// kept the lock: the store runs on a client the application supplies,
    /// so a leaked lock usually sits on a connection still in use. A node
    /// that starts during a first migration longer than its wait gets the
    /// refusal and succeeds on a retry; give such a node a longer wait.
    ///
    /// # Errors
    ///
    /// Returns [`ClaimError::Backend`] if the DDL cannot be applied, or if
    /// another session still holds the migration lock when the lock wait
    /// ends.
    pub async fn migrate(&self) -> ClaimResult<()> {
        self.lock_for_migration().await?;
        // Two batches, two transactions: the validating scan must not run under
        // the exclusive locks the first batch takes (see
        // `MIGRATION_VALIDATE_SQL`).
        let applied = match self.client.batch_execute(MIGRATION_SQL).await {
            Ok(()) => match self.client.batch_execute(MIGRATION_VALIDATE_SQL).await {
                Ok(()) => self.build_search_indexes().await,
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        // The opt-in migration comes last and builds no index, so it adds no
        // concurrent build for a waiting migrator to deadlock with. A store
        // that did not opt in ends here, exactly as it always did.
        let applied = match applied {
            Ok(()) if self.semantic_search => self.apply_semantic_migration().await,
            other => other,
        };
        let unlocked = self
            .client
            .execute("SELECT pg_advisory_unlock($1)", &[&MIGRATION_LOCK_ID])
            .await;
        applied.map_err(map_error)?;
        unlocked.map_err(map_error)?;
        Ok(())
    }

    /// Takes the crate's migration lock, waiting for another migrator without
    /// holding anything while it waits, and for no longer than the store's
    /// lock wait.
    ///
    /// The lock is *tried*, never waited on. A concurrent index build waits
    /// for every transaction whose snapshot is older than its own, and a
    /// session blocked inside `pg_advisory_lock` holds exactly such a
    /// snapshot for as long as it is blocked. Two migrators would then wait
    /// on each other, the second for the lock and the first for the second's
    /// snapshot, and PostgreSQL would break the cycle by failing one with
    /// `deadlock detected`. Each attempt here is a statement that ends at
    /// once, and so is each pause between attempts and the read of the
    /// holder.
    ///
    /// The bound is checked after a failed try and before the pause, so the
    /// lock is always tried at least once and a wait of zero is one try. A
    /// waiter that gives up holds nothing.
    async fn lock_for_migration(&self) -> ClaimResult<()> {
        let started = Instant::now();
        loop {
            let locked: bool = self
                .client
                .query_one("SELECT pg_try_advisory_lock($1)", &[&MIGRATION_LOCK_ID])
                .await
                .map_err(map_error)?
                .get(0);
            if locked {
                return Ok(());
            }
            if started.elapsed() >= self.migration_lock_wait {
                // The refusal is what the caller must hear. A holder that
                // cannot be read changes what the refusal can say about the
                // holder, and never replaces it with the read's own error.
                let message = match self.migration_lock_holder().await {
                    Ok(holder) => lock_wait_refusal(self.migration_lock_wait, holder.as_ref()),
                    Err(error) => lock_wait_refusal_unread(
                        self.migration_lock_wait,
                        error.code().map(SqlState::code),
                    ),
                };
                return Err(ClaimError::Backend {
                    backend: BACKEND_NAME.to_string(),
                    message,
                });
            }
            self.client
                .batch_execute(MIGRATION_LOCK_PAUSE_SQL)
                .await
                .map_err(map_error)?;
        }
    }

    /// Reads which session holds the migration lock in this database, or
    /// `None` when none does any more.
    async fn migration_lock_holder(
        &self,
    ) -> Result<Option<MigrationLockHolder>, tokio_postgres::Error> {
        let row = self
            .client
            .query_opt(MIGRATION_LOCK_HOLDER_SQL, &[&MIGRATION_LOCK_ID])
            .await?;
        Ok(row.map(|row| MigrationLockHolder {
            pid: row.get(0),
            state: row.get(1),
            connected_secs: row.get(2),
        }))
    }

    /// Builds the two search indexes without blocking a reader or a writer,
    /// replacing any that an earlier cancelled build left invalid.
    ///
    /// Called under the migration's advisory lock, so two migrators never
    /// build the same index at once. Every statement is sent alone: a
    /// concurrent build or drop cannot run inside a transaction, and a
    /// multi-statement batch is one.
    async fn build_search_indexes(&self) -> Result<(), tokio_postgres::Error> {
        for (name, build) in SEARCH_INDEX_BUILDS {
            let valid = self
                .client
                .query_opt(INDEX_VALID_SQL, &[&name])
                .await?
                .map(|row| row.get::<_, bool>(0));
            match valid {
                // Built and usable: nothing to do, and nothing is sent.
                Some(true) => continue,
                Some(false) => {
                    self.client
                        .batch_execute(&format!("DROP INDEX CONCURRENTLY IF EXISTS {name}"))
                        .await?;
                }
                None => {}
            }
            self.client.batch_execute(build).await?;
        }
        Ok(())
    }

    /// Reads the ledger row of one operation id, when any.
    async fn ledger_hit(
        &self,
        scope: &KnowledgeSpaceScope,
        operation_id: &str,
    ) -> ClaimResult<Option<LedgerHit>> {
        let row = self
            .client
            .query_opt(
                LEDGER_SQL,
                &[
                    &scope.tenant().as_str(),
                    &scope.space().as_str(),
                    &operation_id,
                ],
            )
            .await
            .map_err(map_error)?;
        row.map(|row| {
            let kind: String = row.get("kind");
            LedgerHit::from_row(&kind, row.get("result"))
        })
        .transpose()
    }

    /// Reads, in one snapshot, the ledger row of one operation id and the
    /// head of one claim — what every fenced write decides from.
    ///
    /// A spent operation is answered from the ledger alone, without decoding
    /// the claim: a replay does not depend on the state the claim has since
    /// moved to. Otherwise the claim is decoded with the fence its row holds —
    /// the `transition_count` column: the claim's count for a live row,
    /// [`TOMBSTONE_FENCE_TRANSITION_COUNT`] for a stub. Any other pairing is
    /// drift, refused here so no write is ever fenced on it.
    async fn write_start(
        &self,
        scope: &KnowledgeSpaceScope,
        operation_id: &ClaimOperationId,
        claim_id: &ClaimId,
    ) -> ClaimResult<WriteStart> {
        let row = self
            .client
            .query_one(
                WRITE_START_SQL,
                &[
                    &scope.tenant().as_str(),
                    &scope.space().as_str(),
                    &operation_id.as_str(),
                    &claim_id.as_str(),
                ],
            )
            .await
            .map_err(map_error)?;
        let record: Option<Vec<u8>> = row.get("record");
        if let Some(kind) = row.get::<_, Option<String>>("kind") {
            let result: Option<Vec<u8>> = row.get("result");
            return Ok(WriteStart::Spent(
                LedgerHit::from_row(&kind, result.unwrap_or_default())?,
                record.is_some(),
            ));
        }
        let Some(record) = record else {
            return Ok(WriteStart::Absent);
        };
        let tombstoned: Option<bool> = row.get("tombstoned");
        let fence: Option<i32> = row.get("transition_count");
        let (Some(tombstoned), Some(fence)) = (tombstoned, fence) else {
            return Err(ClaimError::Backend {
                backend: BACKEND_NAME.to_string(),
                message: "a claim row was read without its fence columns".to_string(),
            });
        };
        let claim = decode_claim_columns(&record, tombstoned)?;
        let expected = if claim.is_tombstoned() {
            TOMBSTONE_FENCE_TRANSITION_COUNT
        } else {
            int_count(claim.transition_count())?
        };
        if fence != expected {
            return Err(drift_error(&claim.claim_id));
        }
        Ok(WriteStart::Present(Box::new(claim), fence))
    }

    /// The candidate edges one frontier node yields, in ascending claim-id
    /// order, re-verified against the authoritative record.
    async fn edge_candidates(
        &self,
        scope: &KnowledgeSpaceScope,
        traversal: &ClaimTraversal,
        node: &ClaimNodeId,
        spent: &BTreeSet<String>,
        limit: i64,
    ) -> ClaimResult<Vec<(Claim, ClaimNodeId)>> {
        let trust: Vec<String> = traversal
            .trust()
            .iter()
            .map(|status| status.as_label().to_string())
            .collect();
        let predicates: Option<Vec<String>> = traversal
            .predicates()
            .map(|set| set.iter().map(|p| p.as_str().to_string()).collect());
        let spent: Vec<String> = spent.iter().cloned().collect();
        let direction = match traversal.direction() {
            ClaimTraversalDirection::Outbound => "outbound",
            ClaimTraversalDirection::Inbound => "inbound",
            ClaimTraversalDirection::Both => "both",
        };
        let params: [&(dyn ToSql + Sync); 8] = [
            &scope.tenant().as_str(),
            &scope.space().as_str(),
            &trust,
            &predicates,
            &spent,
            &direction,
            &node.as_str(),
            &limit,
        ];
        let rows = self
            .client
            .query(TRAVERSAL_EDGE_SCAN_SQL, &params)
            .await
            .map_err(map_error)?;
        let mut candidates = Vec::with_capacity(rows.len());
        for row in rows {
            let claim = decode_claim_row(&row)?;
            // The SQL predicates mirror the reference `follows`/`neighbor`
            // closures exactly, so a candidate the record itself does not
            // admit means the denormalized columns drifted from the record —
            // corruption, refused rather than skipped (a skip would answer a
            // traversal short of what the corpus holds).
            let followable = claim.object.node().is_some()
                && traversal.trust().contains(&claim.trust())
                && traversal
                    .predicates()
                    .is_none_or(|predicates| predicates.contains(&claim.predicate));
            let reached = traversal_neighbor(&claim, node, traversal.direction());
            match (followable, reached) {
                (true, Some(reached)) => candidates.push((claim, reached)),
                _ => {
                    return Err(drift_error(&claim.claim_id));
                }
            }
        }
        Ok(candidates)
    }
}

impl KnowledgeGraphStore for PostgresKnowledgeGraphStore {
    fn backend_name(&self) -> &'static str {
        BACKEND_NAME
    }

    fn capabilities(&self) -> KnowledgeGraphCapabilities {
        let capabilities = KnowledgeGraphCapabilities::core()
            .with_capability(KnowledgeGraphCapability::KeywordSearch);
        if self.semantic_search {
            capabilities.with_capability(KnowledgeGraphCapability::SemanticSearch)
        } else {
            capabilities
        }
    }

    fn search_semantic<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        search: &'a ClaimSemanticSearch,
    ) -> ClaimFuture<'a, ClaimSearchReport> {
        Box::pin(self.search_semantic_claims(scope, search))
    }

    fn store_claim_embedding<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        claim_id: &'a ClaimId,
        embedding: &'a ClaimEmbedding,
    ) -> ClaimFuture<'a, bool> {
        Box::pin(self.store_embedding(scope, claim_id, embedding))
    }

    fn unembedded_claims<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        reference: &'a MemoryEmbeddingRef,
        classifications: &'a BTreeSet<MemoryClassification>,
        after: Option<&'a ClaimId>,
        limit: usize,
    ) -> ClaimFuture<'a, ClaimEmbeddingPage> {
        Box::pin(self.unembedded(scope, reference, classifications, after, limit))
    }

    fn search<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        search: &'a ClaimSearch,
    ) -> ClaimFuture<'a, ClaimSearchReport> {
        Box::pin(self.search_claims(scope, search))
    }

    fn append<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        claim: &'a Claim,
    ) -> ClaimFuture<'a, Claim> {
        Box::pin(async move {
            // The same precedence as the reference implementation: bounds,
            // born-`Proposed`, derived identity — all before any I/O.
            claim.validate()?;
            // An append stores a live claim: a stub row is written only by the
            // tombstone statement, which sets its columns and its fence.
            if claim.is_tombstoned() {
                return Err(ClaimError::Tombstoned {
                    claim_id: claim.claim_id.clone(),
                });
            }
            if claim.trust() != ClaimTrustStatus::Proposed || claim.transition_count() != 0 {
                return Err(ClaimError::AppendNotProposed {
                    claim_id: claim.claim_id.clone(),
                });
            }
            let derived = ClaimId::derive_appended(scope, &claim.operation_id)?;
            if claim.claim_id != derived {
                return Err(ClaimError::AppendIdNotDerived {
                    claim_id: claim.claim_id.clone(),
                    derived,
                });
            }
            let record = encode(&claim.to_record())?;
            let transition_count = 0_i32;
            let index = search::search_columns(claim);
            let params: [&(dyn ToSql + Sync); 14] = [
                &scope.tenant().as_str(),
                &scope.space().as_str(),
                &claim.operation_id.as_str(),
                &claim.claim_id.as_str(),
                &claim.subject.as_str(),
                &claim.predicate.as_str(),
                &claim.object.node().map(ClaimNodeId::as_str),
                &claim.trust().as_label(),
                &transition_count,
                &record,
                &index.tokens,
                &index.classification,
                &index.confidence_bps,
                &index.read_capabilities,
            ];
            match self.client.query_one(APPEND_SQL, &params).await {
                Ok(row) => {
                    if row.get::<_, bool>("replayed") {
                        return replayed_append(&row, &claim.operation_id);
                    }
                    if row.get::<_, bool>("applied") {
                        return Ok(claim.clone());
                    }
                }
                // The claim row went in and the ledger row was already there:
                // the operation id was spent while this statement waited. The
                // statement aborted whole, so nothing was written — the ledger
                // decides below, and an erased row answers
                // `claim-operation-erased` instead of a restored claim.
                Err(error) if is_unique_violation(&error) => {}
                Err(error) => return Err(map_error(error)),
            }
            // Neither door answered: a concurrent writer got between the
            // ledger read and the insert. Re-consult the ledger once — a
            // same-operation race replays its winner — then the claim row,
            // whose presence under a different operation is the id collision.
            match self.ledger_hit(scope, claim.operation_id.as_str()).await? {
                Some(LedgerHit::Append(result)) => decode_claim(&result),
                Some(LedgerHit::Erased) => Err(ClaimError::OperationErased {
                    operation_id: claim.operation_id.clone(),
                }),
                Some(LedgerHit::Transition(_) | LedgerHit::Tombstone(_) | LedgerHit::Deleted) => {
                    Err(ClaimError::OperationConflict {
                        operation_id: claim.operation_id.clone(),
                    })
                }
                None => {
                    let occupied = self
                        .client
                        .query_opt(
                            GET_SQL,
                            &[
                                &scope.tenant().as_str(),
                                &scope.space().as_str(),
                                &claim.claim_id.as_str(),
                            ],
                        )
                        .await
                        .map_err(map_error)?
                        .is_some();
                    if occupied {
                        Err(ClaimError::AlreadyExists {
                            claim_id: claim.claim_id.clone(),
                        })
                    } else {
                        Err(ClaimError::Backend {
                            backend: BACKEND_NAME.to_string(),
                            message: "the append raced a concurrent writer and neither door \
                                      answered; retry"
                                .to_string(),
                        })
                    }
                }
            }
        })
    }

    fn get<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        claim_id: &'a ClaimId,
    ) -> ClaimFuture<'a, Option<Claim>> {
        Box::pin(async move {
            let row = self
                .client
                .query_opt(
                    GET_SQL,
                    &[
                        &scope.tenant().as_str(),
                        &scope.space().as_str(),
                        &claim_id.as_str(),
                    ],
                )
                .await
                .map_err(map_error)?;
            row.map(|row| decode_claim_row(&row)).transpose()
        })
    }

    fn query<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        filter: &'a ClaimFilter,
        cursor: ClaimCursor,
    ) -> ClaimFuture<'a, ClaimPage> {
        Box::pin(async move {
            let mut position: Option<String> = cursor.position().map(|id| id.as_str().to_string());
            let mut page: Vec<Claim> = Vec::new();
            let mut next: Option<ClaimCursor> = None;
            'scan: loop {
                let rows = match &position {
                    Some(after) => {
                        let params: [&(dyn ToSql + Sync); 4] = [
                            &scope.tenant().as_str(),
                            &scope.space().as_str(),
                            after,
                            &QUERY_SCAN_BATCH_ROWS,
                        ];
                        self.client.query(QUERY_SCAN_AFTER_SQL, &params).await
                    }
                    None => {
                        let params: [&(dyn ToSql + Sync); 3] = [
                            &scope.tenant().as_str(),
                            &scope.space().as_str(),
                            &QUERY_SCAN_BATCH_ROWS,
                        ];
                        self.client.query(QUERY_SCAN_FIRST_SQL, &params).await
                    }
                }
                .map_err(map_error)?;
                let exhausted = rows.len() < QUERY_SCAN_BATCH_ROWS as usize;
                for row in rows {
                    let id: String = row.get("claim_id");
                    position = Some(id);
                    let claim = decode_claim_row(&row)?;
                    if !filter.admits(&claim) {
                        continue;
                    }
                    if page.len() == cursor.limit() {
                        // The (limit+1)-th admitted claim proves more remain:
                        // the next cursor resumes after the last returned
                        // claim, at the same limit — the reference
                        // implementation's convention exactly.
                        let last = page.last().expect("a full page holds its limit");
                        next = Some(
                            ClaimCursor::after(last.claim_id.clone()).with_limit(cursor.limit()),
                        );
                        break 'scan;
                    }
                    page.push(claim);
                }
                if exhausted {
                    break;
                }
            }
            Ok(ClaimPage { claims: page, next })
        })
    }

    fn traverse<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        traversal: &'a ClaimTraversal,
    ) -> ClaimFuture<'a, ClaimTraversalReport> {
        Box::pin(async move {
            let mut report = ClaimTraversalReport {
                nodes: Vec::new(),
                edges: Vec::new(),
                truncated: false,
            };
            let mut visited: BTreeSet<ClaimNodeId> = BTreeSet::new();
            let mut spent: BTreeSet<String> = BTreeSet::new();
            let mut frontier: VecDeque<ClaimNodeId> = VecDeque::new();

            // The start node enters the report only when at least one
            // in-scope edge touches it, so an unknown and a foreign-scope
            // start are indistinguishable (scenario 18).
            let touched = !self
                .edge_candidates(scope, traversal, traversal.start(), &spent, 1)
                .await?
                .is_empty();
            if !touched {
                return Ok(report);
            }
            report.nodes.push(traversal.start().clone());
            visited.insert(traversal.start().clone());
            frontier.push_back(traversal.start().clone());

            for _ in 0..traversal.depth() {
                if frontier.is_empty() {
                    break;
                }
                let mut next_level: BTreeSet<ClaimNodeId> = BTreeSet::new();
                for node in std::mem::take(&mut frontier) {
                    // One more candidate than the remaining budget: the
                    // extra, if it exists, is exactly the edge whose arrival
                    // proves the cut.
                    let remaining = traversal.edge_budget() - report.edges.len();
                    let limit = i64::try_from(remaining)
                        .unwrap_or(i64::MAX)
                        .saturating_add(1);
                    let candidates = self
                        .edge_candidates(scope, traversal, &node, &spent, limit)
                        .await?;
                    for (claim, reached) in candidates {
                        if report.edges.len() == traversal.edge_budget() {
                            report.truncated = true;
                            return Ok(report);
                        }
                        spent.insert(claim.claim_id.as_str().to_string());
                        report.edges.push(claim);
                        if !visited.contains(&reached) {
                            next_level.insert(reached);
                        }
                    }
                }
                for reached in next_level {
                    if report.nodes.len() == traversal.node_budget() {
                        report.truncated = true;
                        return Ok(report);
                    }
                    report.nodes.push(reached.clone());
                    visited.insert(reached.clone());
                    frontier.push_back(reached);
                }
            }
            // Depth exhausted with reachable work left is a cut, not an end.
            for node in &frontier {
                if !self
                    .edge_candidates(scope, traversal, node, &spent, 1)
                    .await?
                    .is_empty()
                {
                    report.truncated = true;
                    break;
                }
            }
            Ok(report)
        })
    }

    fn transition<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        request: &'a ClaimTrustTransitionRequest,
        policy: &'a ClaimPromotionPolicy,
        now: AgentTimestampMillis,
    ) -> ClaimFuture<'a, ClaimTransitionOutcome> {
        Box::pin(async move {
            for _ in 0..TRANSITION_CAS_MAX_ATTEMPTS {
                // The ledger first, on every attempt, and in the same
                // snapshot as the claim: a replay answers the original outcome
                // without re-running legality or the gate — a decided
                // promotion is not re-litigated, even by a grant that has
                // since expired — and never against a claim the same
                // operation already moved.
                let (claim, fence) = match self
                    .write_start(scope, &request.operation_id, &request.claim_id)
                    .await?
                {
                    WriteStart::Spent(LedgerHit::Transition(result), _) => {
                        return decode_outcome(&result);
                    }
                    WriteStart::Spent(LedgerHit::Erased, _) => {
                        return Err(ClaimError::OperationErased {
                            operation_id: request.operation_id.clone(),
                        });
                    }
                    WriteStart::Spent(
                        LedgerHit::Append(_) | LedgerHit::Tombstone(_) | LedgerHit::Deleted,
                        _,
                    ) => {
                        return Err(ClaimError::OperationConflict {
                            operation_id: request.operation_id.clone(),
                        });
                    }
                    // Absent and out-of-scope are the same refusal
                    // (scenario 18).
                    WriteStart::Absent => {
                        return Err(ClaimError::NotFound {
                            claim_id: request.claim_id.clone(),
                        });
                    }
                    WriteStart::Present(claim, fence) => (*claim, fence),
                };

                // Refuses a stub (`claim-tombstoned`) before the table is
                // consulted: a stub's trust is frozen.
                let updated = claim.apply_transition(request.to)?;
                let gate = if request.to == ClaimTrustStatus::Verified {
                    validate_promotion(scope, &claim, policy, request.promotion.as_deref(), now)?
                } else {
                    None
                };

                let mut transition = ClaimTrustTransition::new(
                    claim.claim_id.clone(),
                    request.operation_id.clone(),
                    updated.transition_count(),
                    claim.trust(),
                    request.to,
                    request.actor.clone(),
                    request.occurred_at,
                )?;
                if let Some(provenance) = &request.provenance {
                    transition = transition.with_provenance(provenance.clone())?;
                }
                if let Some(reason) = &request.reason {
                    transition = transition.with_reason(reason.clone())?;
                }
                if !request.evidence.is_empty() {
                    transition = transition.with_evidence(request.evidence.clone())?;
                }
                if let Some(policy_ref) = &request.policy {
                    transition = transition.with_policy(policy_ref.clone());
                }
                if let Some(receipt) = gate {
                    transition = transition.with_gate(receipt);
                }
                let outcome = ClaimTransitionOutcome {
                    claim: updated.clone(),
                    transition: transition.clone(),
                };

                let updated_count = int_count(updated.transition_count())?;
                let updated_record = encode(&updated.to_record())?;
                let transition_record = encode(&transition.to_record())?;
                let outcome_record = encode(&outcome)?;
                let params: [&(dyn ToSql + Sync); 11] = [
                    &scope.tenant().as_str(),
                    &scope.space().as_str(),
                    &request.operation_id.as_str(),
                    &updated.trust().as_label(),
                    &updated_count,
                    &updated_record,
                    &request.claim_id.as_str(),
                    &fence,
                    &updated_count,
                    &transition_record,
                    &outcome_record,
                ];
                let row = self
                    .client
                    .query_one(TRANSITION_SQL, &params)
                    .await
                    .map_err(map_error)?;
                if row.get::<_, bool>("replayed") {
                    return replayed_transition(&row, &request.operation_id);
                }
                if row.get::<_, bool>("applied") {
                    return Ok(outcome);
                }
                // The fence moved: a concurrent operation won the race. Loop —
                // the fresh read re-runs legality against the state that won,
                // which may now be a stub (`claim-tombstoned`) or no claim at
                // all (`claim-not-found`).
            }
            Err(ClaimError::Backend {
                backend: BACKEND_NAME.to_string(),
                message: format!(
                    "the transition lost {TRANSITION_CAS_MAX_ATTEMPTS} compare-and-set races; \
                     retry"
                ),
            })
        })
    }

    fn transitions<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        claim_id: &'a ClaimId,
        cursor: ClaimTransitionCursor,
    ) -> ClaimFuture<'a, ClaimTransitionPage> {
        Box::pin(async move {
            let after = i32::try_from(cursor.position().unwrap_or(0)).unwrap_or(i32::MAX);
            let probe = i64::try_from(cursor.limit())
                .unwrap_or(i64::MAX)
                .saturating_add(1);
            let params: [&(dyn ToSql + Sync); 5] = [
                &scope.tenant().as_str(),
                &scope.space().as_str(),
                &claim_id.as_str(),
                &after,
                &probe,
            ];
            let rows = self
                .client
                .query(TRANSITIONS_SQL, &params)
                .await
                .map_err(map_error)?;
            let more = rows.len() > cursor.limit();
            let mut transitions = Vec::with_capacity(rows.len().min(cursor.limit()));
            for row in rows.iter().take(cursor.limit()) {
                let record: Vec<u8> = row.get("record");
                transitions.push(decode_transition(&record)?);
            }
            let next = if more {
                let last = transitions.last().expect("a full page holds its limit");
                Some(ClaimTransitionCursor::after_ordinal(last.ordinal).with_limit(cursor.limit()))
            } else {
                None
            };
            Ok(ClaimTransitionPage { transitions, next })
        })
    }

    fn tombstone<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        request: &'a ClaimTombstoneRequest,
    ) -> ClaimFuture<'a, Claim> {
        Box::pin(self.tombstone_claim(scope, request))
    }

    fn delete<'a>(
        &'a self,
        scope: &'a KnowledgeSpaceScope,
        request: &'a ClaimDeleteRequest,
    ) -> ClaimFuture<'a, ()> {
        Box::pin(self.delete_claim(scope, request))
    }
}

/// The neighbor an edge yields for a frontier node, per direction — the
/// reference implementation's rule verbatim.
fn traversal_neighbor(
    claim: &Claim,
    node: &ClaimNodeId,
    direction: ClaimTraversalDirection,
) -> Option<ClaimNodeId> {
    let object = claim.object.node()?;
    match direction {
        ClaimTraversalDirection::Outbound if &claim.subject == node => Some(object.clone()),
        ClaimTraversalDirection::Inbound if object == node => Some(claim.subject.clone()),
        ClaimTraversalDirection::Both if &claim.subject == node => Some(object.clone()),
        ClaimTraversalDirection::Both if object == node => Some(claim.subject.clone()),
        _ => None,
    }
}

/// Answers a replayed append from its ledger bytes, refusing a cross-kind hit.
fn replayed_append(row: &Row, operation_id: &ClaimOperationId) -> ClaimResult<Claim> {
    let kind: Option<String> = row.get("replay_kind");
    let result: Option<Vec<u8>> = row.get("replay_result");
    match (kind.as_deref(), result) {
        (Some(KIND_APPEND), Some(result)) => decode_claim(&result),
        // Found before anything was inserted: this is what stops a replayed
        // append from restoring a tombstoned or deleted claim.
        (Some(KIND_ERASED), _) => Err(ClaimError::OperationErased {
            operation_id: operation_id.clone(),
        }),
        (Some(_), _) => Err(ClaimError::OperationConflict {
            operation_id: operation_id.clone(),
        }),
        _ => Err(ClaimError::Backend {
            backend: BACKEND_NAME.to_string(),
            message: "the ledger reported a replay without its stored result".to_string(),
        }),
    }
}

/// Answers a replayed transition from its ledger bytes, refusing a cross-kind
/// hit.
fn replayed_transition(
    row: &Row,
    operation_id: &ClaimOperationId,
) -> ClaimResult<ClaimTransitionOutcome> {
    let kind: Option<String> = row.get("replay_kind");
    let result: Option<Vec<u8>> = row.get("replay_result");
    match (kind.as_deref(), result) {
        (Some(KIND_TRANSITION), Some(result)) => decode_outcome(&result),
        (Some(KIND_ERASED), _) => Err(ClaimError::OperationErased {
            operation_id: operation_id.clone(),
        }),
        (Some(_), _) => Err(ClaimError::OperationConflict {
            operation_id: operation_id.clone(),
        }),
        _ => Err(ClaimError::Backend {
            backend: BACKEND_NAME.to_string(),
            message: "the ledger reported a replay without its stored result".to_string(),
        }),
    }
}

/// A denormalized column disagreed with the authoritative record it was
/// derived from — corruption, refused rather than repaired or skipped.
fn drift_error(claim_id: &ClaimId) -> ClaimError {
    ClaimError::Backend {
        backend: BACKEND_NAME.to_string(),
        message: format!(
            "the denormalized columns of claim {claim_id} disagree with its authoritative record"
        ),
    }
}

/// A bounded transition count as the column type; the crate cap (32) keeps
/// this infallible in practice, and an out-of-range value fails closed.
fn int_count(count: u32) -> ClaimResult<i32> {
    i32::try_from(count).map_err(|_| ClaimError::Backend {
        backend: BACKEND_NAME.to_string(),
        message: format!("the transition count {count} exceeds the column range"),
    })
}

/// Encodes one record as its canonical `serde_json` bytes.
fn encode<T: serde::Serialize>(value: &T) -> ClaimResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|error| ClaimError::Encoding {
        message: format!("the record could not be encoded: {error}"),
    })
}

/// Decodes a claim through its record mirror and [`Claim::restore`], so
/// schema gating, digest re-derivation, and coherence checks keep their typed
/// refusal codes; only a JSON parse failure is a backend error.
fn decode_claim(bytes: &[u8]) -> ClaimResult<Claim> {
    let record: ClaimRecord =
        serde_json::from_slice(bytes).map_err(|error| ClaimError::Backend {
            backend: BACKEND_NAME.to_string(),
            message: format!("a stored claim record could not be parsed: {error}"),
        })?;
    Claim::restore(record)
}

/// Decodes one claim row, refusing a `tombstoned` column that disagrees with
/// the record it sits beside.
///
/// Every read statement selects the column, so a stub record under a live
/// column — or a live record under a stub column — is refused on every load
/// rather than preferred either way.
fn decode_claim_row(row: &Row) -> ClaimResult<Claim> {
    let record: Vec<u8> = row.get("record");
    decode_claim_columns(&record, row.get("tombstoned"))
}

/// Decodes one claim from its record and the `tombstoned` column beside it.
fn decode_claim_columns(record: &[u8], tombstoned: bool) -> ClaimResult<Claim> {
    let claim = decode_claim(record)?;
    if tombstoned != claim.is_tombstoned() {
        return Err(drift_error(&claim.claim_id));
    }
    Ok(claim)
}

/// Decodes a transition through its record mirror and
/// [`ClaimTrustTransition::restore`], like [`decode_claim`].
fn decode_transition(bytes: &[u8]) -> ClaimResult<ClaimTrustTransition> {
    let record: ClaimTrustTransitionRecord =
        serde_json::from_slice(bytes).map_err(|error| ClaimError::Backend {
            backend: BACKEND_NAME.to_string(),
            message: format!("a stored transition record could not be parsed: {error}"),
        })?;
    ClaimTrustTransition::restore(record)
}

/// Decodes a ledger outcome; its embedded claim and transition run their own
/// restore validation inside deserialization.
fn decode_outcome(bytes: &[u8]) -> ClaimResult<ClaimTransitionOutcome> {
    serde_json::from_slice(bytes).map_err(|error| ClaimError::Backend {
        backend: BACKEND_NAME.to_string(),
        message: format!("a stored transition outcome could not be parsed: {error}"),
    })
}

/// What the database says about the session that holds the migration lock.
///
/// Only the backend's process id is always known. The server withholds the
/// rest of another role's session from a role without `pg_read_all_stats`.
struct MigrationLockHolder {
    /// The holding session's backend process id.
    pid: i32,
    /// Whole seconds since that session connected.
    connected_secs: Option<i64>,
    /// The session's state, as `pg_stat_activity` reports it.
    state: Option<String>,
}

/// The message of the refusal a migrator returns when it stops waiting for
/// the migration lock.
///
/// It names what an operator needs to find the connection: the holder's
/// backend process id, how long it has been connected, and its state. It
/// carries no query text, application name, client address or connection
/// string. `None` is a holder that released the lock between the last try
/// and the read.
fn lock_wait_refusal(wait: Duration, holder: Option<&MigrationLockHolder>) -> String {
    let Some(holder) = holder else {
        return format!(
            "migration lock not acquired within {wait:?}: the holder released it since. Run \
             migrate again."
        );
    };
    let connected = holder.connected_secs.map_or_else(
        || "connection age unknown".to_string(),
        |seconds| format!("connected for {seconds}s"),
    );
    let state = holder.state.as_deref().unwrap_or("unknown");
    format!(
        "migration lock not acquired within {wait:?}: held by backend pid {}, {connected}, state \
         {state}. If no migration is running on that connection, close it.",
        holder.pid
    )
}

/// The refusal's message when the read of the holder itself failed, as it
/// does for a role the server refuses `pg_stat_activity`.
///
/// It still says the lock was not acquired, which is what happened. Of the
/// failed read it carries only the five-character SQLSTATE, when the server
/// gave one, and never the server's own text.
fn lock_wait_refusal_unread(wait: Duration, sqlstate: Option<&str>) -> String {
    match sqlstate {
        Some(sqlstate) => format!(
            "migration lock not acquired within {wait:?}: the holder could not be read \
             (SQLSTATE {sqlstate})."
        ),
        None => {
            format!("migration lock not acquired within {wait:?}: the holder could not be read.")
        }
    }
}

/// Whether a statement failed on a primary-key or unique constraint.
fn is_unique_violation(error: &tokio_postgres::Error) -> bool {
    error
        .as_db_error()
        .is_some_and(|db_error| db_error.code() == &SqlState::UNIQUE_VIOLATION)
}

/// Maps a PostgreSQL error into the claim-domain backend error.
///
/// A `tokio_postgres` database error stringifies to a bare "db error", so the
/// server's own message is pulled from the underlying database error when
/// present, keeping a failure diagnosable.
fn map_error(error: tokio_postgres::Error) -> ClaimError {
    let message = error.as_db_error().map_or_else(
        || error.to_string(),
        |db_error| db_error.message().to_string(),
    );
    ClaimError::Backend {
        backend: BACKEND_NAME.to_string(),
        message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_refusal_names_the_holder() {
        let holder = MigrationLockHolder {
            pid: 4242,
            connected_secs: Some(1830),
            state: Some("idle".to_string()),
        };
        assert_eq!(
            lock_wait_refusal(Duration::from_secs(300), Some(&holder)),
            "migration lock not acquired within 300s: held by backend pid 4242, connected for \
             1830s, state idle. If no migration is running on that connection, close it."
        );
    }

    #[test]
    fn the_refusal_says_what_the_server_withheld() {
        let holder = MigrationLockHolder {
            pid: 4242,
            connected_secs: None,
            state: None,
        };
        assert_eq!(
            lock_wait_refusal(Duration::from_millis(300), Some(&holder)),
            "migration lock not acquired within 300ms: held by backend pid 4242, connection age \
             unknown, state unknown. If no migration is running on that connection, close it."
        );
    }

    #[test]
    fn the_refusal_survives_a_holder_that_could_not_be_read() {
        assert_eq!(
            lock_wait_refusal_unread(Duration::from_secs(300), Some("42501")),
            "migration lock not acquired within 300s: the holder could not be read (SQLSTATE \
             42501)."
        );
        assert_eq!(
            lock_wait_refusal_unread(Duration::from_secs(300), None),
            "migration lock not acquired within 300s: the holder could not be read."
        );
    }

    #[test]
    fn the_refusal_says_when_the_holder_is_gone() {
        assert_eq!(
            lock_wait_refusal(Duration::from_secs(300), None),
            "migration lock not acquired within 300s: the holder released it since. Run migrate \
             again."
        );
    }
}
