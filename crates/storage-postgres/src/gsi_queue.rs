// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Persistent GSI update queue (D-4, D-5, D-6).
//!
//! Base table writes insert a row into `gsi_pending` within the same
//! transaction as the item mutation. Each row is **self-describing**: it
//! carries the base key schema, attribute definitions, and the target index
//! definitions captured at enqueue time (`GsiApplyContext`), so workers apply
//! updates with **zero catalog reads**. A GSI's key schema and projection are
//! immutable after creation, so the snapshot can never be stale relative to
//! the live index definition; if the index is dropped, the apply is skipped.
//!
//! Workers claim, apply, and delete each row inside a **single transaction**
//! (`SELECT ... FOR UPDATE SKIP LOCKED` → index writes → `DELETE` → `COMMIT`).
//! A crash or transient error before `COMMIT` rolls the whole unit back, so the
//! pending row reappears and is reprocessed — nothing is lost once enqueued.

use std::sync::Arc;

use extenddb_core::types::{AttributeDefinition, Item, KeySchemaElement, Projection};
use extenddb_storage::error::StorageError;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::Notify;

use crate::data::{
    all_sort_key_info, delete_index_row_multi, index_table_name, insert_index_row_multi,
    item_has_index_keys, project_item_for_index,
};

/// Number of worker tasks consuming from the persistent queue.
const NUM_WORKERS: u64 = 4;

/// Maximum rows a single `process_batch` call claims before yielding. Each row
/// is processed in its own transaction, so this bounds work per wakeup without
/// holding a long-lived transaction.
const BATCH_SIZE: usize = 100;

/// PostgreSQL SQLSTATE code for "undefined_table" (relation does not exist).
const PG_UNDEFINED_TABLE: &str = "42P01";

/// Check if a `StorageError` is caused by an undefined table (SQLSTATE 42P01).
///
/// This occurs when an index table is dropped (table deleted) while an async
/// GSI update is still queued. The pending row is consumed rather than retried.
fn is_undefined_table(err: &StorageError) -> bool {
    match err {
        StorageError::Internal(msg) => msg.contains(PG_UNDEFINED_TABLE),
        _ => false,
    }
}

/// A single target index definition, snapshotted at enqueue time.
///
/// Only the fields the worker needs to apply the update: the propagation delay
/// is not stored because it is already encoded in the row's `ready_at`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct GsiIndexDef {
    pub(crate) index_id: String,
    pub(crate) key_schema: Vec<KeySchemaElement>,
    pub(crate) projection: Projection,
}

/// Everything a worker needs to apply a pending GSI update without touching the
/// catalog. Serialized into the `gsi_pending.index_context` column at enqueue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct GsiApplyContext {
    pub(crate) base_key_schema: Vec<KeySchemaElement>,
    pub(crate) attribute_definitions: Vec<AttributeDefinition>,
    pub(crate) indexes: Vec<GsiIndexDef>,
}

/// A row claimed from `gsi_pending`:
/// `(id, table_id, old_item, new_item, index_context)`.
type ClaimedRow = (
    i64,
    String,
    Option<serde_json::Value>,
    Option<serde_json::Value>,
    serde_json::Value,
);

/// Persistent GSI propagation queue backed by the `gsi_pending` table.
pub struct GsiQueue {
    data_pool: PgPool,
    notify: Arc<Notify>,
}

impl GsiQueue {
    /// Create the queue and spawn worker tasks.
    pub fn spawn(data_pool: PgPool) -> Arc<Self> {
        let q = Arc::new(Self {
            data_pool,
            notify: Arc::new(Notify::new()),
        });

        for worker_id in 0..NUM_WORKERS {
            let q = Arc::clone(&q);
            tokio::spawn(async move {
                worker(worker_id, q).await;
            });
        }

        q
    }

    /// Wake workers after a write inserts into `gsi_pending`.
    pub fn notify_workers(&self) {
        self.notify.notify_waiters();
    }
}

/// Insert a pending GSI update within an existing transaction.
///
/// `delay_ms` is the effective propagation delay — the row becomes eligible for
/// processing after `NOW() + delay_ms`. `context` is the self-describing
/// snapshot the worker uses to apply the update without a catalog read.
pub(crate) async fn enqueue_gsi_pending(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: &str,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    delay_ms: u64,
    context: &GsiApplyContext,
) -> Result<(), StorageError> {
    let old_json = old_item
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let new_json = new_item
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let context_json =
        serde_json::to_value(context).map_err(|e| StorageError::Internal(e.to_string()))?;

    let delay_interval = delay_ms as f64 / 1000.0;
    sqlx::query(
        "INSERT INTO gsi_pending (table_id, old_item, new_item, index_context, ready_at) \
         VALUES ($1, $2, $3, $4, NOW() + make_interval(secs => $5))",
    )
    .bind(table_id)
    .bind(old_json)
    .bind(new_json)
    .bind(context_json)
    .bind(delay_interval)
    .execute(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;

    Ok(())
}

/// Worker loop. Drains ready rows, then sleeps until notified or a poll tick.
async fn worker(worker_id: u64, q: Arc<GsiQueue>) {
    const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

    tracing::debug!("GSI worker {worker_id} started");

    loop {
        match process_batch(worker_id, &q).await {
            Ok(0) => {
                tokio::time::timeout(POLL_INTERVAL, q.notify.notified())
                    .await
                    .ok();
            }
            Ok(_) => continue,
            Err(e) => {
                tracing::error!("GSI worker {worker_id}: batch error: {e}");
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
    }
}

/// Claim and process up to `BATCH_SIZE` ready rows. Returns the number applied.
///
/// Each row is claimed, applied, and deleted inside a **single transaction**:
///   1. `SELECT ... WHERE ready_at <= NOW() ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`
///   2. apply the snapshotted index updates (savepoint-guarded per index)
///   3. `DELETE` the claimed row
///   4. `COMMIT`
///
/// A crash or error before the `COMMIT` rolls all of it back — the row stays in
/// `gsi_pending` and is retried. `FOR UPDATE SKIP LOCKED` lets workers run
/// concurrently without blocking each other. Only rows whose `ready_at` has
/// elapsed are eligible; the propagation delay is enforced by that timestamp.
async fn process_batch(worker_id: u64, q: &GsiQueue) -> Result<usize, StorageError> {
    let mut processed = 0usize;

    for _ in 0..BATCH_SIZE {
        let mut tx = q
            .data_pool
            .begin()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let row: Option<ClaimedRow> = sqlx::query_as(
            "SELECT id, table_id, old_item, new_item, index_context FROM gsi_pending \
             WHERE ready_at <= NOW() \
             ORDER BY id \
             LIMIT 1 \
             FOR UPDATE SKIP LOCKED",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let Some((id, table_id, old_json, new_json, ctx_json)) = row else {
            // No ready rows visible to this worker; end the batch.
            let _ = tx.rollback().await;
            break;
        };

        apply_claimed_row(
            worker_id, &mut tx, id, &table_id, old_json, new_json, ctx_json,
        )
        .await?;

        sqlx::query("DELETE FROM gsi_pending WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        processed += 1;
    }

    Ok(processed)
}

/// Apply the GSI updates for one claimed row, within the caller's transaction.
///
/// Each index's writes are wrapped in a `SAVEPOINT`: if the target index table
/// has been dropped (table deleted; SQLSTATE 42P01), that index is skipped and
/// the row is still consumed. Any other error propagates, rolling back the
/// whole transaction so the row is retried.
#[allow(clippy::too_many_arguments)]
async fn apply_claimed_row(
    worker_id: u64,
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: i64,
    table_id: &str,
    old_json: Option<serde_json::Value>,
    new_json: Option<serde_json::Value>,
    ctx_json: serde_json::Value,
) -> Result<(), StorageError> {
    let old_item: Option<Item> = old_json
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let new_item: Option<Item> = new_json
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let context: GsiApplyContext =
        serde_json::from_value(ctx_json).map_err(|e| StorageError::Internal(e.to_string()))?;

    for (i, idx) in context.indexes.iter().enumerate() {
        let savepoint = format!("gsi_idx_{i}");
        sqlx::query(&format!("SAVEPOINT {savepoint}"))
            .execute(&mut **tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        match apply_index(
            tx,
            idx,
            old_item.as_ref(),
            new_item.as_ref(),
            &context.base_key_schema,
            &context.attribute_definitions,
        )
        .await
        {
            Ok(()) => {
                sqlx::query(&format!("RELEASE SAVEPOINT {savepoint}"))
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            Err(e) if is_undefined_table(&e) => {
                // Index table dropped (table deleted) — recover the aborted
                // subtransaction and skip this index; the row is still consumed.
                sqlx::query(&format!("ROLLBACK TO SAVEPOINT {savepoint}"))
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                tracing::debug!(
                    "GSI worker {worker_id}: index {} gone, skipping id={id} table={table_id}",
                    idx.index_id
                );
            }
            Err(e) => return Err(e),
        }
    }

    tracing::trace!("GSI worker {worker_id}: applied id={id} table={table_id}");
    Ok(())
}

/// Apply a single index's delete-old / insert-new within the transaction.
async fn apply_index(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    idx: &GsiIndexDef,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    base_key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), StorageError> {
    let idx_table = index_table_name(&idx.index_id);
    let idx_sks = all_sort_key_info(&idx.key_schema, attr_defs);
    let base_sks = all_sort_key_info(base_key_schema, attr_defs);

    if let Some(old) = old_item {
        if item_has_index_keys(old, &idx.key_schema) {
            delete_index_row_multi(tx, &idx_table, old, base_key_schema, &base_sks).await?;
        }
    }

    if let Some(new) = new_item {
        if item_has_index_keys(new, &idx.key_schema) {
            let projected =
                project_item_for_index(new, &idx.key_schema, base_key_schema, &idx.projection);
            insert_index_row_multi(
                tx,
                &idx_table,
                new,
                &projected,
                &idx.key_schema,
                base_key_schema,
                &idx_sks,
                &base_sks,
            )
            .await?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    //! Crash-safety regression tests for the persistent GSI queue.
    //!
    //! These connect to PostgreSQL via `EXTENDDB_TEST_PG_CONNECTION_STRING`
    //! (pointing at any database on a test server) and create an isolated
    //! throwaway database per test, so they are parallel-safe and never touch
    //! real data. When the variable is unset the test no-ops, so
    //! `cargo test --workspace` stays green without a database.

    use super::*;
    use extenddb_core::types::{
        AttributeDefinition, Item, KeySchemaElement, KeyType, Projection, ProjectionType,
        ScalarAttributeType,
    };

    fn ks(name: &str, key_type: KeyType) -> KeySchemaElement {
        KeySchemaElement {
            attribute_name: name.to_owned(),
            key_type,
        }
    }

    fn ad(name: &str) -> AttributeDefinition {
        AttributeDefinition {
            attribute_name: name.to_owned(),
            attribute_type: ScalarAttributeType::S,
        }
    }

    /// Create an isolated throwaway database; returns (test pool, admin pool,
    /// db name) or `None` when no test server is configured.
    async fn temp_db() -> Option<(PgPool, PgPool, String)> {
        let base = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").ok()?;
        let admin = PgPool::connect(&base).await.expect("connect admin");
        let dbname = format!(
            "edb_gsiq_test_{}",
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
        let test_conn = format!("{}/{}", &base[..slash], dbname);
        let pool = PgPool::connect(&test_conn).await.expect("connect test db");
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

    async fn create_queue(pool: &PgPool) {
        sqlx::raw_sql(include_str!("../data_migrations/002_gsi_pending.sql"))
            .execute(pool)
            .await
            .expect("create gsi_pending");
    }

    fn context_for(index_id: &str) -> GsiApplyContext {
        GsiApplyContext {
            base_key_schema: vec![ks("pk", KeyType::Hash)],
            attribute_definitions: vec![ad("pk"), ad("gpk")],
            indexes: vec![GsiIndexDef {
                index_id: index_id.to_owned(),
                key_schema: vec![ks("gpk", KeyType::Hash)],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
            }],
        }
    }

    fn sample_item() -> Item {
        serde_json::from_value(serde_json::json!({
            "pk": {"S": "a"},
            "gpk": {"S": "b"},
        }))
        .unwrap()
    }

    async fn enqueue_one(pool: &PgPool, ctx: &GsiApplyContext) {
        let item = sample_item();
        let mut tx = pool.begin().await.unwrap();
        enqueue_gsi_pending(&mut tx, "tbl", None, Some(&item), 0, ctx)
            .await
            .expect("enqueue");
        tx.commit().await.unwrap();
    }

    async fn pending_count(pool: &PgPool) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM gsi_pending")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    fn queue(pool: &PgPool) -> GsiQueue {
        GsiQueue {
            data_pool: pool.clone(),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// A non-skippable apply error must NOT consume the row: claim, apply, and
    /// delete are one transaction, so a failure rolls the delete back and the
    /// pending row survives to be retried. This guards against regressing to a
    /// design where the claim is committed before the apply.
    #[tokio::test]
    async fn pending_row_survives_apply_failure() {
        let Some((pool, admin, dbname)) = temp_db().await else {
            eprintln!("skipping: EXTENDDB_TEST_PG_CONNECTION_STRING not set");
            return;
        };
        create_queue(&pool).await;

        // Index table exists but is malformed (missing the columns the insert
        // targets) → a non-42P01 error during apply.
        let index_id = "crashtest_bad";
        sqlx::raw_sql(&format!("CREATE TABLE \"_ddb_{index_id}\" (pk TEXT)"))
            .execute(&pool)
            .await
            .expect("create malformed index table");

        enqueue_one(&pool, &context_for(index_id)).await;
        assert_eq!(pending_count(&pool).await, 1);

        let result = process_batch(0, &queue(&pool)).await;
        assert!(
            result.is_err(),
            "a non-skippable apply error must propagate, not be swallowed"
        );
        assert_eq!(
            pending_count(&pool).await,
            1,
            "row must survive a failed apply (claim+apply+delete is one transaction)"
        );

        drop_db(pool, admin, &dbname).await;
    }

    /// A row whose target index table has been dropped (table deleted; 42P01)
    /// must be consumed, not retried forever as a poison row.
    #[tokio::test]
    async fn pending_row_consumed_when_index_dropped() {
        let Some((pool, admin, dbname)) = temp_db().await else {
            eprintln!("skipping: EXTENDDB_TEST_PG_CONNECTION_STRING not set");
            return;
        };
        create_queue(&pool).await;

        // No index table created → apply hits 42P01 → savepoint skip → consumed.
        enqueue_one(&pool, &context_for("crashtest_gone")).await;

        let applied = process_batch(0, &queue(&pool))
            .await
            .expect("a dropped-index row should be consumed, not error");
        assert_eq!(applied, 1);
        assert_eq!(
            pending_count(&pool).await,
            0,
            "row referencing a dropped index must be consumed"
        );

        drop_db(pool, admin, &dbname).await;
    }
}
