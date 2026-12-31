//! Re-running the knowledge graph migrations takes no lock a writer waits for (issue #252).
//!
//! A deployment migrates from every node's boot, so nearly every run finds
//! its objects already there. `CREATE INDEX IF NOT EXISTS` and `ALTER TABLE …
//! ADD COLUMN IF NOT EXISTS` lock the table before they look, so such a run
//! used to queue behind any open write, and every later write queued behind
//! it. The migration looks first now, and sends only what is missing.
//!
//! Skipped unless `RAKKA_POSTGRES_TEST_DSN` names a reachable database:
//!
//! ```sh
//! RAKKA_POSTGRES_TEST_DSN=postgres://postgres:postgres@localhost:5432/postgres \
//!     cargo test -p rakka-agent-knowledge-graph-postgres --test postgres_migration_rerun_locks
//! ```
//!
//! Each test works in schemas of its own, which it drops when it passes.
//!
//! The tests take turns. The migration builds two indexes `CONCURRENTLY`, and
//! such a build waits for the whole transaction of any session it caught
//! reading, in whatever schema. One test here holds a write open while it
//! migrates. Beside another test's build, that write could wait for the
//! migration lock the build holds while the build waited for the write, until
//! the lock timeout failed one of them.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use rakka_agent_knowledge_graph_postgres::{
    PostgresKnowledgeGraphStore, MIGRATION_SQL, SEMANTIC_MIGRATION_SQL,
    SEMANTIC_MIGRATION_VALIDATE_SQL,
};
use tokio_postgres::{error::SqlState, Client, NoTls};

/// Serialises this file's `CREATE EXTENSION`, as the crate's other suites do.
const EXTENSION_LOCK_KEY: i64 = 982_451_929;

/// One test at a time: see the file's own notes.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Whether the database can provide the `vector` extension, which is created
/// in the default schema where it can: created from a session on a private
/// schema it would live there, and drop with it.
async fn vector_available(dsn: &str) -> bool {
    let client = connect(dsn).await;
    let available: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'vector')",
            &[],
        )
        .await
        .expect("the catalog reads")
        .get(0);
    if !available {
        assert!(
            std::env::var("RAKKA_POSTGRES_PGVECTOR_REQUIRED").as_deref() != Ok("1"),
            "the `vector` extension is unavailable on this database"
        );
        eprintln!("SKIPPED: the vector migration's clauses need the `vector` extension");
        return false;
    }
    client
        .batch_execute(&format!(
            "BEGIN; SELECT pg_advisory_xact_lock({EXTENSION_LOCK_KEY}); \
             CREATE EXTENSION IF NOT EXISTS vector; COMMIT;"
        ))
        .await
        .expect("the extension is created in the default schema");
    true
}

/// Runs the graph's migration, and the one a store opts into for searching
/// by meaning where the database can, in a session on `path`.
async fn migrate(dsn: &str, path: &str) {
    let vector = vector_available(dsn).await;
    let client = Arc::new(session(dsn, &format!("{path}, public")).await);
    PostgresKnowledgeGraphStore::from_shared_client(client.clone())
        .migrate()
        .await
        .expect("the graph migrates");
    if vector {
        for sql in [SEMANTIC_MIGRATION_SQL, SEMANTIC_MIGRATION_VALIDATE_SQL] {
            client
                .batch_execute(sql)
                .await
                .expect("the semantic migration applies");
        }
    }
}

fn dsn() -> Option<String> {
    std::env::var("RAKKA_POSTGRES_TEST_DSN").ok()
}

async fn connect(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .expect("the database is reachable");
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("postgres test connection error: {error}");
        }
    });
    client
}

/// A session on `path` that gives up a lock wait after five seconds, so a
/// migration that waits for a writer fails instead of hanging.
async fn session(dsn: &str, path: &str) -> Client {
    let client = connect(dsn).await;
    client
        .batch_execute(&format!(
            "SET search_path TO {path}; SET lock_timeout = '5s'"
        ))
        .await
        .expect("the session is set up");
    client
}

/// Creates an empty schema of this test's own.
async fn private_schema(admin: &Client, label: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after the epoch")
        .as_nanos();
    let schema = format!("rakka_migration_rerun_{label}_{nanos}");
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await
        .expect("the schema is created");
    schema
}

async fn drop_schema(admin: &Client, schema: &str) {
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .expect("the schema is dropped");
}

async fn names(admin: &Client, sql: &str, schema: &str) -> Vec<String> {
    admin
        .query(sql, &[&schema])
        .await
        .expect("the catalog reads")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn tables(admin: &Client, schema: &str) -> Vec<String> {
    let sql = "SELECT tablename::text FROM pg_tables WHERE schemaname = $1 ORDER BY 1";
    names(admin, sql, schema).await
}

/// The indexes that `CREATE INDEX` made: every one no constraint owns.
async fn plain_indexes(admin: &Client, schema: &str) -> Vec<String> {
    let sql = "SELECT c.relname::text FROM pg_class c \
               JOIN pg_namespace n ON n.oid = c.relnamespace \
               WHERE n.nspname = $1 AND c.relkind = 'i' \
                 AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = c.oid) \
               ORDER BY 1";
    names(admin, sql, schema).await
}

/// Every column, index and constraint of `schema`, without the schema's own
/// name, so that two schemas of one shape compare equal.
async fn shape(admin: &Client, schema: &str) -> Vec<String> {
    let sql = "SELECT format('column %s.%s %s notnull=%s default=%s', c.relname, a.attname, \
                      format_type(a.atttypid, a.atttypmod), a.attnotnull, \
                      pg_get_expr(d.adbin, d.adrelid)) \
               FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
               JOIN pg_namespace n ON n.oid = c.relnamespace \
               LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
               WHERE n.nspname = $1 AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped \
               UNION ALL SELECT 'index ' || indexdef FROM pg_indexes WHERE schemaname = $1 \
               UNION ALL SELECT format('constraint %s.%s %s', r.relname, k.conname, \
                                       pg_get_constraintdef(k.oid)) \
               FROM pg_constraint k JOIN pg_class r ON r.oid = k.conrelid \
               JOIN pg_namespace n ON n.oid = r.relnamespace WHERE n.nspname = $1 \
               ORDER BY 1";
    names(admin, sql, schema)
        .await
        .into_iter()
        .map(|line| line.replace(&format!("{schema}."), ""))
        .collect()
}

/// A second run succeeds while a write is open on every table, and changes
/// nothing.
#[tokio::test]
async fn a_re_run_waits_for_no_open_write() {
    let Some(dsn) = dsn() else { return };
    let _turn = TURN.lock().await;
    let admin = connect(&dsn).await;
    let schema = private_schema(&admin, "beside").await;
    migrate(&dsn, &schema).await;
    let before = shape(&admin, &schema).await;

    // `ROW EXCLUSIVE` is what an open insert, update or delete holds. It
    // conflicts with every lock that would make a writer wait.
    let writer = connect(&dsn).await;
    let tables = tables(&admin, &schema).await;
    assert!(!tables.is_empty(), "the migration made its tables");
    writer.batch_execute("BEGIN").await.expect("BEGIN");
    for table in &tables {
        writer
            .batch_execute(&format!(
                "LOCK TABLE {schema}.{table} IN ROW EXCLUSIVE MODE"
            ))
            .await
            .expect("the open write holds its lock");
    }
    // The lock a bare `CREATE INDEX IF NOT EXISTS` takes does wait here.
    let refused = connect(&dsn)
        .await
        .batch_execute(&format!(
            "BEGIN; SET LOCAL lock_timeout = '50ms'; LOCK TABLE {schema}.{} IN SHARE MODE",
            tables[0]
        ))
        .await
        .expect_err("the open write blocks it");
    assert_eq!(refused.code(), Some(&SqlState::LOCK_NOT_AVAILABLE));

    migrate(&dsn, &schema).await;

    writer.batch_execute("ROLLBACK").await.expect("ROLLBACK");
    assert_eq!(shape(&admin, &schema).await, before);
    drop_schema(&admin, &schema).await;
}

/// A run still makes whatever is missing: every index it builds.
#[tokio::test]
async fn a_re_run_still_makes_what_is_missing() {
    let Some(dsn) = dsn() else { return };
    let _turn = TURN.lock().await;
    let admin = connect(&dsn).await;
    let schema = private_schema(&admin, "missing").await;
    migrate(&dsn, &schema).await;
    let before = shape(&admin, &schema).await;

    // Every index the SQL names, so a guard that never lets one through shows.
    let indexes = plain_indexes(&admin, &schema).await;
    let named = MIGRATION_SQL.split("CREATE INDEX IF NOT EXISTS ").skip(1);
    for name in named.filter_map(|rest| rest.split_whitespace().next()) {
        assert!(indexes.iter().any(|index| index == name), "{name} is built");
    }
    for index in indexes {
        admin
            .batch_execute(&format!("DROP INDEX {schema}.{index}"))
            .await
            .expect("the index drops");
    }
    assert_ne!(shape(&admin, &schema).await, before);

    migrate(&dsn, &schema).await;
    assert_eq!(shape(&admin, &schema).await, before);
    drop_schema(&admin, &schema).await;
}

/// An index of the same name in another schema on the search path is not
/// this table's, so the migration still builds its own. `CREATE INDEX IF NOT
/// EXISTS` looks in the table's schema alone, and so does the check before
/// it.
#[tokio::test]
async fn a_namesake_in_another_schema_hides_nothing() {
    let Some(dsn) = dsn() else { return };
    let _turn = TURN.lock().await;
    let admin = connect(&dsn).await;
    let other = private_schema(&admin, "other").await;
    migrate(&dsn, &other).await;
    let fresh = private_schema(&admin, "fresh").await;
    migrate(&dsn, &format!("{fresh}, {other}")).await;
    assert_eq!(shape(&admin, &fresh).await, shape(&admin, &other).await);
    drop_schema(&admin, &fresh).await;
    drop_schema(&admin, &other).await;
}
