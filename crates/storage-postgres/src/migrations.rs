// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL schema migration helpers for catalog and data databases.

use extenddb_storage::management_store::{OpError, OpResult};
use sqlx::PgPool;

/// Embedded catalog migration files, applied in order.
pub(crate) const CATALOG_MIGRATIONS: &[(&str, &str)] = &[(
    "001_schema.sql",
    include_str!("../../storage-postgres/migrations/001_schema.sql"),
)];

/// Run catalog migrations, skipping already-applied ones.
pub(crate) async fn run_catalog_migrations(pool: &PgPool) -> OpResult<()> {
    println!("--- Running catalog migrations...");
    for (filename, sql) in CATALOG_MIGRATIONS {
        if is_migration_applied(pool, filename).await? {
            println!("    {filename} — already applied, skipping.");
            continue;
        }
        println!("    Applying {filename}...");
        sqlx::raw_sql(sql)
            .execute(pool)
            .await
            .map_err(|e| OpError::Internal(format!("Migration {filename} failed: {e}")))?;
        record_migration(pool, filename).await?;
    }
    println!("    Migrations applied.");
    Ok(())
}

/// Embedded data-database migration files, applied in order. Tracked in the
/// data database's own `schema_history` table (a separate database from the
/// catalog), so `extenddb migrate` applies exactly the pending migrations.
pub(crate) const DATA_MIGRATIONS: &[(&str, &str)] = &[
    (
        "001_data_schema.sql",
        include_str!("../../storage-postgres/data_migrations/001_data_schema.sql"),
    ),
    (
        "002_gsi_pending.sql",
        include_str!("../../storage-postgres/data_migrations/002_gsi_pending.sql"),
    ),
];

/// Run data database migrations, skipping already-applied ones.
///
/// Mirrors [`run_catalog_migrations`]: each migration is recorded in
/// `schema_history` and skipped on later runs. The data database has its own
/// ledger because it is a separate database from the catalog.
pub(crate) async fn run_data_migrations(pool: &PgPool) -> OpResult<()> {
    println!("--- Running data migrations...");

    // Ensure the data database has a migration ledger before tracking. (The
    // catalog ledger lives in a different database and cannot be reused here.)
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS schema_history (\
             filename TEXT PRIMARY KEY, \
             applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()\
         )",
    )
    .execute(pool)
    .await
    .map_err(|e| OpError::Internal(format!("Create data schema_history: {e}")))?;

    // Adopt a pre-tracking deployment: if 001 was applied by an earlier version
    // (its tables exist) but isn't recorded, record it WITHOUT re-running it.
    // Re-running 001 would execute `setval('stream_seq', ...)` again and could
    // regress the stream sequence on a live database, producing duplicate
    // sequence numbers.
    if !is_migration_applied(pool, "001_data_schema.sql").await?
        && table_exists(pool, "stream_shards").await?
    {
        println!("    Adopting existing 001_data_schema.sql (pre-tracking deployment).");
        record_migration(pool, "001_data_schema.sql").await?;
    }

    for (filename, sql) in DATA_MIGRATIONS {
        if is_migration_applied(pool, filename).await? {
            println!("    {filename} — already applied, skipping.");
            continue;
        }
        println!("    Applying {filename}...");
        sqlx::raw_sql(sql)
            .execute(pool)
            .await
            .map_err(|e| OpError::Internal(format!("Data migration {filename} failed: {e}")))?;
        record_migration(pool, filename).await?;
    }
    println!("    Data migrations applied.");
    Ok(())
}

/// Check if a table exists in the public schema.
pub(crate) async fn table_exists(pool: &PgPool, name: &str) -> OpResult<bool> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables \
         WHERE table_name = $1 AND table_schema = 'public')",
    )
    .bind(name)
    .fetch_one(pool)
    .await
    .map_err(|e| OpError::Internal(format!("Check table exists: {e}")))?;
    Ok(exists)
}

/// Check if a migration has already been applied.
async fn is_migration_applied(pool: &PgPool, filename: &str) -> OpResult<bool> {
    if table_exists(pool, "schema_history").await? {
        let applied: (bool,) =
            sqlx::query_as("SELECT EXISTS(SELECT 1 FROM schema_history WHERE filename = $1)")
                .bind(filename)
                .fetch_one(pool)
                .await
                .map_err(|e| OpError::Internal(format!("Check migration: {e}")))?;
        return Ok(applied.0);
    }
    Ok(false)
}

/// Record a migration in the `schema_history` table.
async fn record_migration(pool: &PgPool, filename: &str) -> OpResult<()> {
    if !table_exists(pool, "schema_history").await? {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO schema_history (filename) VALUES ($1) ON CONFLICT (filename) DO NOTHING",
    )
    .bind(filename)
    .execute(pool)
    .await
    .map_err(|e| OpError::Internal(format!("Record migration: {e}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    //! Data-migration tracking tests. Gated on `EXTENDDB_TEST_PG_CONNECTION_STRING`;
    //! each test uses an isolated throwaway database and no-ops when unset.

    use super::*;

    async fn temp_db() -> Option<(PgPool, PgPool, String)> {
        let base = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").ok()?;
        let admin = PgPool::connect(&base).await.expect("connect admin");
        let dbname = format!(
            "edb_mig_test_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        sqlx::raw_sql(&format!("CREATE DATABASE \"{dbname}\""))
            .execute(&admin)
            .await
            .expect("create test db");
        let slash = base
            .rfind('/')
            .expect("connection string has a database segment");
        let pool = PgPool::connect(&format!("{}/{}", &base[..slash], dbname))
            .await
            .expect("connect test db");
        Some((pool, admin, dbname))
    }

    async fn drop_db(pool: PgPool, admin: PgPool, dbname: &str) {
        pool.close().await;
        let _ = sqlx::raw_sql(&format!(
            "DROP DATABASE IF EXISTS \"{dbname}\" WITH (FORCE)"
        ))
        .execute(&admin)
        .await;
        admin.close().await;
    }

    async fn applied_migrations(pool: &PgPool) -> Vec<String> {
        sqlx::query_as::<_, (String,)>("SELECT filename FROM schema_history ORDER BY filename")
            .fetch_all(pool)
            .await
            .unwrap()
            .into_iter()
            .map(|(f,)| f)
            .collect()
    }

    /// A fresh run records every migration in `schema_history`, and a second
    /// run is a no-op (so `extenddb migrate` knows nothing is pending).
    #[tokio::test]
    async fn data_migrations_tracked_and_idempotent() {
        let Some((pool, admin, dbname)) = temp_db().await else {
            eprintln!("skipping: EXTENDDB_TEST_PG_CONNECTION_STRING not set");
            return;
        };

        run_data_migrations(&pool).await.expect("first run");
        let applied = applied_migrations(&pool).await;
        assert!(applied.contains(&"001_data_schema.sql".to_owned()));
        assert!(applied.contains(&"002_gsi_pending.sql".to_owned()));
        assert_eq!(applied.len(), DATA_MIGRATIONS.len());

        // Second run must not error or re-record anything.
        run_data_migrations(&pool)
            .await
            .expect("second run is idempotent");
        assert_eq!(applied_migrations(&pool).await.len(), DATA_MIGRATIONS.len());

        drop_db(pool, admin, &dbname).await;
    }

    /// A pre-tracking deployment (001 applied, no `schema_history`) must be
    /// adopted: 001 is recorded WITHOUT being re-run. Re-running 001 would
    /// execute `setval('stream_seq', ...)` again and could regress the stream
    /// sequence; we prove non-re-run by setting the sequence very high and
    /// asserting it is untouched.
    #[tokio::test]
    async fn legacy_001_adopted_without_rerun() {
        let Some((pool, admin, dbname)) = temp_db().await else {
            eprintln!("skipping: EXTENDDB_TEST_PG_CONNECTION_STRING not set");
            return;
        };

        // Simulate an existing deployment that applied 001 before tracking existed.
        sqlx::raw_sql(DATA_MIGRATIONS[0].1)
            .execute(&pool)
            .await
            .expect("apply legacy 001");
        let sentinel: i64 = 9_000_000_000_000_000_000;
        sqlx::query("SELECT setval('stream_seq', $1)")
            .bind(sentinel)
            .execute(&pool)
            .await
            .expect("bump stream_seq");

        run_data_migrations(&pool).await.expect("run with adoption");

        // 001 adopted (recorded), 002 applied.
        let applied = applied_migrations(&pool).await;
        assert!(applied.contains(&"001_data_schema.sql".to_owned()));
        assert!(applied.contains(&"002_gsi_pending.sql".to_owned()));

        // The sequence must be untouched → 001 was not re-run.
        let last_value: i64 = sqlx::query_scalar("SELECT last_value FROM stream_seq")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            last_value, sentinel,
            "001 must be adopted, not re-run (re-running would reset stream_seq)"
        );

        drop_db(pool, admin, &dbname).await;
    }
}
