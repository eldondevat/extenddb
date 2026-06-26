// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! GSI/LSI index maintenance for the SQLite backend.
//!
//! Index updates are synchronous on every write (no async propagation queue):
//! local SQLite I/O is fast and this keeps index reads strongly consistent with
//! the base table. Index key columns follow D2 — `N` keys are stored as the
//! order-preserving TEXT encoding, `S` as TEXT, `B` as BLOB — via [`sk_bound`].

use extenddb_core::types::{
    AttributeDefinition, Item, KeySchemaElement, Projection, ProjectionType, ScalarAttributeType,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{composite_pk_to_text, parse_sk, sk_column, sk_column_n};

use super::{BoundValue, all_sort_key_info, index_table_name, sk_bound};

/// Metadata for a single index, used on the write path and by the GSI worker.
pub(crate) struct IndexMeta {
    pub(super) index_id: String,
    pub(super) index_type: String,
    pub(super) key_schema: Vec<KeySchemaElement>,
    pub(super) projection: Projection,
    /// Per-GSI propagation delay (ms). `None` = use system default; `Some(0)` =
    /// synchronous.
    pub(super) propagation_delay_ms: Option<i64>,
}

/// Fetch all index metadata for a table from the catalog.
pub(crate) async fn fetch_indexes_for_table(
    table_id: &str,
    pool: &sqlx::SqlitePool,
) -> Result<Vec<IndexMeta>, StorageError> {
    let rows: Vec<(String, String, String, String, Option<i64>)> = sqlx::query_as(
        "SELECT index_id, index_type, key_schema, projection, propagation_delay_ms \
         FROM indexes WHERE table_id = ?",
    )
    .bind(table_id)
    .fetch_all(pool)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;

    rows.into_iter()
        .map(|(index_id, index_type, ks, proj, delay)| {
            Ok(IndexMeta {
                index_id,
                index_type,
                key_schema: serde_json::from_str(&ks)
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
                projection: serde_json::from_str(&proj)
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
                propagation_delay_ms: delay,
            })
        })
        .collect()
}

/// Effective GSI propagation delay (ms): per-GSI override, else system default.
/// `Some(0)` forces synchronous; negative is treated as "use system default".
pub(crate) fn effective_delay(idx: &IndexMeta, system_default: u64) -> u64 {
    match idx.propagation_delay_ms {
        Some(0) => 0,
        Some(ms) if ms > 0 => ms as u64,
        _ => system_default,
    }
}

/// Whether any index requires async propagation (a non-LSI GSI with non-zero
/// effective delay), i.e. the write must enqueue a `gsi_pending` row.
pub(crate) fn has_async_indexes(indexes: &[IndexMeta], system_default: u64) -> bool {
    indexes
        .iter()
        .any(|idx| idx.index_type != "LSI" && effective_delay(idx, system_default) != 0)
}

/// Insert a pending async-GSI update inside the base write transaction (zero
/// crash window). The row becomes eligible for the worker once `ready_at`
/// (now + `delay_ms`) has passed.
pub(crate) async fn enqueue_gsi_pending(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    table_id: &str,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    delay_ms: u64,
) -> Result<(), StorageError> {
    let old_json = old_item
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let new_json = new_item
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    // ready_at is computed in Rust as RFC 3339 so it compares correctly against
    // the worker's RFC 3339 `now` cutoff.
    let ready_at = crate::sqlite_util::format_timestamp(
        time::OffsetDateTime::now_utc()
            + time::Duration::milliseconds(i64::try_from(delay_ms).unwrap_or(i64::MAX)),
    );
    sqlx::query(
        "INSERT INTO gsi_pending (table_id, old_item, new_item, ready_at) VALUES (?, ?, ?, ?)",
    )
    .bind(table_id)
    .bind(&old_json)
    .bind(&new_json)
    .bind(&ready_at)
    .execute(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(())
}

/// Project an item according to an index's projection configuration.
pub(crate) fn project_item_for_index(
    item: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
    projection: &Projection,
) -> Item {
    match projection.projection_type {
        ProjectionType::All => item.clone(),
        ProjectionType::KeysOnly | ProjectionType::Include => {
            let mut projected = Item::new();
            for ks in base_ks.iter().chain(index_ks.iter()) {
                if let Some(v) = item.get(&ks.attribute_name) {
                    projected.insert(ks.attribute_name.clone(), v.clone());
                }
            }
            if projection.projection_type == ProjectionType::Include
                && let Some(attrs) = &projection.non_key_attributes
            {
                for attr in attrs {
                    if let Some(v) = item.get(attr) {
                        projected.insert(attr.clone(), v.clone());
                    }
                }
            }
            projected
        }
    }
}

/// Whether an item carries every key attribute an index requires.
pub(crate) fn item_has_index_keys(item: &Item, index_ks: &[KeySchemaElement]) -> bool {
    index_ks
        .iter()
        .all(|ks| item.contains_key(&ks.attribute_name))
}

/// Synchronously reconcile index tables for a base-item change — but only for
/// indexes that are synchronous: LSIs (always) and GSIs whose effective delay
/// is 0. GSIs with a non-zero delay are deferred via `gsi_pending` and applied
/// by the worker, so they are skipped here.
pub(crate) async fn sync_indexes(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    base_key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
    indexes: &[IndexMeta],
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    system_default_delay: u64,
) -> Result<(), StorageError> {
    let base_sks = all_sort_key_info(base_key_schema, attr_defs);
    for idx in indexes {
        if idx.index_type != "LSI" && effective_delay(idx, system_default_delay) != 0 {
            continue; // Async GSI — applied later by the propagation worker.
        }
        let idx_table = index_table_name(&idx.index_id);
        let idx_sks = all_sort_key_info(&idx.key_schema, attr_defs);

        if let Some(old) = old_item
            && item_has_index_keys(old, &idx.key_schema)
        {
            delete_index_row_multi(tx, &idx_table, old, base_key_schema, &base_sks).await?;
        }

        if let Some(new) = new_item
            && item_has_index_keys(new, &idx.key_schema)
        {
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

/// Delete an index row identified by its base-table key columns.
pub(crate) async fn delete_index_row_multi(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    idx_table: &str,
    item: &Item,
    base_ks: &[KeySchemaElement],
    base_sks: &[(&str, ScalarAttributeType)],
) -> Result<(), StorageError> {
    let base_pk_text = composite_pk_to_text(item, base_ks)?;

    let mut where_parts = vec!["base_pk = ?".to_owned()];
    for (i, &(_, sk_type)) in base_sks.iter().enumerate() {
        where_parts.push(format!("base_{} = ?", sk_column_n(i, sk_type)));
    }
    let sql = format!(
        "DELETE FROM {idx_table} WHERE {}",
        where_parts.join(" AND ")
    );

    let mut query = sqlx::query(&sql).bind(base_pk_text);
    for &(sk_name, sk_type) in base_sks {
        // Bind a value for every placeholder, mirroring insert_index_row_multi:
        // a missing sort-key attribute binds an empty string rather than
        // skipping the bind (which would desynchronise placeholders and binds).
        let bound = match item.get(sk_name) {
            Some(v) => sk_bound(&parse_sk(v, sk_type)?),
            None => BoundValue::Text(String::new()),
        };
        query = super::bind_bound!(query, bound);
    }
    query
        .execute(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(())
}

/// Insert (or replace) an index row for a base item.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_index_row_multi(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    idx_table: &str,
    item: &Item,
    projected: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
    idx_sks: &[(&str, ScalarAttributeType)],
    base_sks: &[(&str, ScalarAttributeType)],
) -> Result<(), StorageError> {
    let idx_pk_text = composite_pk_to_text(item, index_ks)?;
    let base_pk_text = composite_pk_to_text(item, base_ks)?;
    let item_json =
        serde_json::to_string(projected).map_err(|e| StorageError::Internal(e.to_string()))?;

    // Columns and the matching bound values, in column order.
    let mut cols = vec!["pk".to_owned()];
    let mut values: Vec<BoundValue> = vec![BoundValue::Text(idx_pk_text)];

    for (i, &(sk_name, sk_type)) in idx_sks.iter().enumerate() {
        cols.push(sk_column_n(i, sk_type));
        if let Some(v) = item.get(sk_name) {
            values.push(sk_bound(&parse_sk(v, sk_type)?));
        } else {
            values.push(BoundValue::Text(String::new()));
        }
    }

    cols.push("base_pk".to_owned());
    values.push(BoundValue::Text(base_pk_text));

    for (i, &(sk_name, sk_type)) in base_sks.iter().enumerate() {
        cols.push(format!("base_{}", sk_column_n(i, sk_type)));
        if let Some(v) = item.get(sk_name) {
            values.push(sk_bound(&parse_sk(v, sk_type)?));
        } else {
            values.push(BoundValue::Text(String::new()));
        }
    }

    cols.push("item_data".to_owned());
    values.push(BoundValue::Text(item_json));

    let placeholders = vec!["?"; cols.len()].join(", ");
    let sql = format!(
        "INSERT OR REPLACE INTO {idx_table} ({}) VALUES ({placeholders})",
        cols.join(", ")
    );

    let mut query = sqlx::query(&sql);
    for v in values {
        query = super::bind_bound!(query, v);
    }
    query
        .execute(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(())
}

/// Helper: derive the sort-key column name used by an index data table for the
/// Nth index sort key. Exposed for query routing.
#[allow(dead_code)]
pub(crate) fn index_sk_column(index: usize, sk_type: ScalarAttributeType) -> String {
    if index == 0 {
        sk_column(sk_type).to_owned()
    } else {
        sk_column_n(index, sk_type)
    }
}

/// True if a storage error is a "missing table" error (the `_ddb_*` index table
/// was dropped, e.g. the base table was deleted while a `gsi_pending` row was
/// in flight). Such rows are benignly skipped.
fn is_no_such_table(e: &StorageError) -> bool {
    matches!(e, StorageError::Internal(msg) if msg.contains("no such table"))
}

/// Apply a claimed `gsi_pending` row: reconcile every async GSI of the table
/// for the recorded base-item transition, within the worker's transaction.
///
/// Reads the table's key schema / attribute definitions and index set from the
/// catalog (same file, same txn). If the table no longer exists, the row is a
/// no-op. Missing index data tables are skipped benignly.
pub(crate) async fn apply_pending_gsi(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    table_id: &str,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    system_default: u64,
) -> Result<(), StorageError> {
    let meta: Option<(String, String)> =
        sqlx::query_as("SELECT key_schema, attribute_definitions FROM tables WHERE table_id = ?")
            .bind(table_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
    let Some((ks_json, ad_json)) = meta else {
        return Ok(()); // Table deleted — nothing to propagate.
    };
    let base_key_schema: Vec<KeySchemaElement> =
        serde_json::from_str(&ks_json).map_err(|e| StorageError::Internal(e.to_string()))?;
    let attr_defs: Vec<AttributeDefinition> =
        serde_json::from_str(&ad_json).map_err(|e| StorageError::Internal(e.to_string()))?;

    let index_rows: Vec<(String, String, String, String, Option<i64>)> = sqlx::query_as(
        "SELECT index_id, index_type, key_schema, projection, propagation_delay_ms \
         FROM indexes WHERE table_id = ?",
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;

    let base_sks = all_sort_key_info(&base_key_schema, &attr_defs);

    for (index_id, index_type, ks, proj, delay) in index_rows {
        let idx = IndexMeta {
            index_id,
            index_type,
            key_schema: serde_json::from_str(&ks)
                .map_err(|e| StorageError::Internal(e.to_string()))?,
            projection: serde_json::from_str(&proj)
                .map_err(|e| StorageError::Internal(e.to_string()))?,
            propagation_delay_ms: delay,
        };
        // Only async GSIs were deferred; sync ones were already applied at write.
        if idx.index_type == "LSI" || effective_delay(&idx, system_default) == 0 {
            continue;
        }
        let idx_table = index_table_name(&idx.index_id);
        let idx_sks = all_sort_key_info(&idx.key_schema, &attr_defs);

        if let Some(old) = old_item
            && item_has_index_keys(old, &idx.key_schema)
        {
            delete_index_row_multi(tx, &idx_table, old, &base_key_schema, &base_sks)
                .await
                .or_else(|e| if is_no_such_table(&e) { Ok(()) } else { Err(e) })?;
        }
        if let Some(new) = new_item
            && item_has_index_keys(new, &idx.key_schema)
        {
            let projected =
                project_item_for_index(new, &idx.key_schema, &base_key_schema, &idx.projection);
            insert_index_row_multi(
                tx,
                &idx_table,
                new,
                &projected,
                &idx.key_schema,
                &base_key_schema,
                &idx_sks,
                &base_sks,
            )
            .await
            .or_else(|e| if is_no_such_table(&e) { Ok(()) } else { Err(e) })?;
        }
    }
    Ok(())
}
