//! Re-running the coordinator migrations takes no lock a writer waits for (issue #252).
//!
//! A deployment migrates from every node's boot, so nearly every run finds
//! its objects already there. `ALTER TABLE … ADD COLUMN IF NOT EXISTS`
//! locks the table before it looks, so such a run used to queue behind any open write, and every later write queued behind
//! it. The migration looks first now, and sends only what is missing.
//!
//! Skipped unless `RAKKA_POSTGRES_TEST_DSN` names a reachable database:
//!
//! ```sh
//! RAKKA_POSTGRES_TEST_DSN=postgres://postgres:postgres@localhost:5432/postgres \
//!     cargo test -p rakka-sharding-postgres --test migration_rerun_locks
//! ```
//!
//! Each test works in schemas of its own, which it drops when it passes.

use std::time::{SystemTime, UNIX_EPOCH};

use rakka_sharding_postgres::{
    PostgresRememberedEntityStore, PostgresShardCoordinatorLease, PostgresShardCoordinatorStore,
};
use tokio_postgres::{error::SqlState, Client, NoTls};

/// Migrates each of the crate's stores, in sessions on `path`.
async fn migrate(dsn: &str, path: &str) {
    PostgresShardCoordinatorStore::new(session(dsn, path).await)
        .migrate()
        .await
        .expect("the coordinator store migrates");
    PostgresShardCoordinatorLease::new(session(dsn, path).await)
        .migrate()
        .await
        .expect("the lease migrates");
    PostgresRememberedEntityStore::new(session(dsn, path).await)
        .migrate()
        .await
        .expect("the remembered entity store migrates");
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
///
/// The limit covers the wait for the migration's advisory lock too, so a
/// migration stuck behind a writer can fail the tests running beside it.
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
    // The lock a bare `ADD COLUMN IF NOT EXISTS` takes does wait here.
    let refused = connect(&dsn)
        .await
        .batch_execute(&format!(
            "BEGIN; SET LOCAL lock_timeout = '50ms'; LOCK TABLE {schema}.{} IN ACCESS EXCLUSIVE MODE",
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

/// A run still adds the one column an earlier build's table can lack.
#[tokio::test]
async fn a_re_run_still_adds_the_missing_column() {
    let Some(dsn) = dsn() else { return };
    let admin = connect(&dsn).await;
    let schema = private_schema(&admin, "missing").await;
    migrate(&dsn, &schema).await;
    let mut expected = shape(&admin, &schema).await;
    // The upgrade has always added this column without the check that a table
    // made with it gets.
    expected.retain(|line| !line.contains("rakka_shard_coordinator_state_fencing_token_check"));

    admin
        .batch_execute(&format!(
            "ALTER TABLE {schema}.rakka_shard_coordinator_state DROP COLUMN fencing_token"
        ))
        .await
        .expect("the column drops");
    assert_ne!(shape(&admin, &schema).await, expected);

    migrate(&dsn, &schema).await;
    assert_eq!(shape(&admin, &schema).await, expected);
    drop_schema(&admin, &schema).await;
}

/// Tables of the same names in another schema on the search path are not this
/// deployment's, so the migration still makes its own.
#[tokio::test]
async fn a_namesake_in_another_schema_hides_nothing() {
    let Some(dsn) = dsn() else { return };
    let admin = connect(&dsn).await;
    let other = private_schema(&admin, "other").await;
    migrate(&dsn, &other).await;
    let fresh = private_schema(&admin, "fresh").await;
    migrate(&dsn, &format!("{fresh}, {other}")).await;
    assert_eq!(shape(&admin, &fresh).await, shape(&admin, &other).await);
    drop_schema(&admin, &fresh).await;
    drop_schema(&admin, &other).await;
}
