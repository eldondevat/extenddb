// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! SQLite storage backend for ExtendDB.
//!
//! Implements the full `StorageEngine` + `CatalogStore` trait surface using
//! SQLite via `sqlx`, persisting to a single file (or `:memory:` for testing).
//! WAL mode enables concurrent readers; writers are serialized by the engine
//! (see `store`).
//!
//! # Design decisions vs the PostgreSQL backend
//!
//! - Placeholders: `?` positional (not `$N`).
//! - Concurrency: single WAL-mode pool; an engine-level write lock plus
//!   `BEGIN IMMEDIATE` replaces `SERIALIZABLE` / `FOR UPDATE`.
//! - Numbers: `N` sort keys stored as order-preserving TEXT (never `REAL`),
//!   full precision retained in the item JSON. See `docs/design-decisions.md`.
//! - One file holds catalog and data (no separate catalog/data databases).
//!
//! NOTE: this is the catalog-layer build slice. The data-plane engine modules
//! and the `ServerComponents` registration are added in the engine slice.

mod admin_store;
mod authorization_store;
mod backup;
mod bootstrapper;
mod catalog_store;
pub mod config;
mod create_table;
mod credential_store;
mod data;
mod delete_table;
mod hooks;
mod management_store;
mod metadata;
mod number_key;
mod operations;
mod schema;
mod sqlite_util;
mod store;
mod stream;
mod table_engine;
mod table_helpers;
mod update_table;
mod worker;
mod workers;

pub use bootstrapper::SqliteBootstrapper;
pub use catalog_store::SqliteCatalogStore;
pub use config::SqliteConfig;
pub use credential_store::SqliteCredentialStore;
pub use schema::CATALOG_VERSION;
pub use store::SqliteEngine;

/// Link this backend into a consuming binary so its `inventory::submit!`
/// registrations are retained.
///
/// Registrations live in this crate and survive only if the crate is linked,
/// which the linker does only when it is referenced. The `extenddb` binary's
/// `backends` module calls this for every enabled backend. The function body is
/// intentionally empty; being a real, called symbol is its entire purpose.
pub fn link() {}

use extenddb_storage::bootstrapper::{BackendRegistration, BootstrapperFactory};
use extenddb_storage::config::{StorageConfigDeserializer, StorageConfigRegistration};
use extenddb_storage::diagnostics::DiagnosticsStore;
use extenddb_storage::diagnostics_store::{
    DiagnosticsStoreError, DiagnosticsStoreFactory, DiagnosticsStoreRegistration,
};
use extenddb_storage::management_store::SettingsStore;
use extenddb_storage::operations::OperationsEngineRegistration;
use extenddb_storage::settings_store::{
    SettingsStoreError, SettingsStoreFactory, SettingsStoreRegistration,
};

use crate::sqlite_util::sqlite_url;

/// Open a small catalog-only pool for the settings/diagnostics factories,
/// applying the same PRAGMAs as the engine.
async fn catalog_pool(connection_string: &str) -> Result<sqlx_turso::TursoPool, sqlx::Error> {
    sqlx_turso::TursoPoolOptions::new()
        .max_connections(4)
        .after_connect(|conn, _| {
            Box::pin(async move {
                use sqlx::Executor;
                conn.execute("PRAGMA journal_mode = WAL").await?;
                conn.execute("PRAGMA foreign_keys = ON").await?;
                conn.execute("PRAGMA busy_timeout = 5000").await?;
                Ok(())
            })
        })
        .connect(&sqlite_url(connection_string))
        .await
}

// ── Bootstrapper ───────────────────────────────────────────────────────

fn sqlite_bootstrapper_factory(
    config_path: String,
    cli_args: Vec<String>,
) -> futures::future::BoxFuture<
    'static,
    Result<
        Box<dyn extenddb_storage::bootstrapper::Bootstrapper>,
        extenddb_storage::error::StorageError,
    >,
> {
    Box::pin(async move {
        let store = SqliteBootstrapper::from_config(&config_path, &cli_args).await?;
        Ok(Box::new(store) as Box<dyn extenddb_storage::bootstrapper::Bootstrapper>)
    })
}

inventory::submit! {
    BackendRegistration {
        name: "sqlite",
        factory: sqlite_bootstrapper_factory as BootstrapperFactory,
    }
}

// ── Operations engine ──────────────────────────────────────────────────

inventory::submit! {
    OperationsEngineRegistration {
        name: "sqlite",
        operations: &operations::SqliteOperationsEngine
            as &'static dyn extenddb_storage::operations::OperationsEngine,
    }
}

// ── Config deserializer ────────────────────────────────────────────────

inventory::submit! {
    StorageConfigRegistration {
        backend: "sqlite",
        deserializer: config::deserialize_config as StorageConfigDeserializer,
    }
}

// ── Settings store factory ─────────────────────────────────────────────

fn sqlite_settings_store_factory(
    connection_string: &str,
) -> futures::future::BoxFuture<'static, Result<Box<dyn SettingsStore>, SettingsStoreError>> {
    let connection_string = connection_string.to_owned();
    Box::pin(async move {
        let pool = catalog_pool(&connection_string)
            .await
            .map_err(|e| SettingsStoreError::ConnectionFailed(e.to_string()))?;
        Ok(Box::new(SqliteCatalogStore::new(pool)) as Box<dyn SettingsStore>)
    })
}

inventory::submit! {
    SettingsStoreRegistration {
        backend: "sqlite",
        factory: sqlite_settings_store_factory as SettingsStoreFactory,
    }
}

// ── Diagnostics store factory ──────────────────────────────────────────

fn sqlite_diagnostics_store_factory(
    connection_string: &str,
) -> futures::future::BoxFuture<'static, Result<Box<dyn DiagnosticsStore>, DiagnosticsStoreError>> {
    let connection_string = connection_string.to_owned();
    Box::pin(async move {
        let pool = catalog_pool(&connection_string)
            .await
            .map_err(|e| DiagnosticsStoreError::ConnectionFailed(e.to_string()))?;
        Ok(Box::new(SqliteCatalogStore::new(pool)) as Box<dyn DiagnosticsStore>)
    })
}

inventory::submit! {
    DiagnosticsStoreRegistration {
        backend: "sqlite",
        factory: sqlite_diagnostics_store_factory as DiagnosticsStoreFactory,
    }
}

// ── Server components factory ──────────────────────────────────────────

use std::sync::Arc;

use extenddb_auth::CredentialStore;
use extenddb_storage::server_components::{
    BackendError, ServerComponents, ServerComponentsFactory, ServerComponentsRegistration,
};

use crate::hooks::SqliteRuntimeHooks;

/// Maximum DynamoDB item size in bytes (post-update validation bound).
const MAX_ITEM_SIZE_BYTES: usize = 400_000;

fn sqlite_server_components_factory(
    config: &dyn extenddb_storage::config::StorageConfig,
    region: &str,
) -> futures::future::BoxFuture<'static, Result<ServerComponents, BackendError>> {
    let db_path = config.connection_config().to_owned();
    let pool_size = config.max_connections();
    let region = region.to_owned();
    Box::pin(async move {
        let engine = SqliteEngine::new(&db_path, pool_size, &region, MAX_ITEM_SIZE_BYTES)
            .await
            .map_err(|e| BackendError::ConnectionFailed {
                backend: "sqlite".to_owned(),
                details: e.to_string(),
            })?;

        // In-memory databases do not persist across the `init` process, so the
        // catalog must be bootstrapped here, at serve time, on the engine's own
        // shared connection (a second pool would open a separate empty DB).
        let in_memory = db_path == ":memory:"
            || db_path.starts_with("file::memory:")
            || db_path.contains("mode=memory");
        if in_memory {
            let admin_user = std::env::var("EXTENDDB_ADMIN_USER").ok();
            let admin_password = std::env::var("EXTENDDB_ADMIN_PASSWORD").ok();
            if let Some(password) = engine
                .bootstrap_ephemeral(admin_user.as_deref(), admin_password.as_deref())
                .await
                .map_err(|e| BackendError::InitializationFailed(e.to_string()))?
            {
                let user = admin_user.as_deref().unwrap_or("admin");
                println!(
                    "\n  In-memory backend: ephemeral admin credentials (lost on restart)\n  \
                     Username: {user}\n  Password: {password}\n"
                );
            }
        }

        engine.check_catalog_version().await.map_err(|e| match e {
            extenddb_storage::error::StorageError::CatalogVersionMismatch { expected, found } => {
                BackendError::CatalogVersionMismatch { expected, found }
            }
            other => BackendError::InitializationFailed(other.to_string()),
        })?;

        // Recover any in-flight control-plane transitions from a prior run.
        match engine.process_control_plane_transitions().await {
            Ok(transitions) => {
                for (name, transition) in &transitions {
                    tracing::info!("Recovered table '{name}': {transition}");
                }
            }
            Err(e) => tracing::error!("Failed to recover control plane transitions: {e}"),
        }

        let control_plane_notify = engine.control_plane_notify();
        let engine = Arc::new(engine);

        // Catalog + auth queries: a file-backed database opens a dedicated
        // catalog pool over the same file; an in-memory database must reuse the
        // engine's single shared connection (its data lives only there).
        let catalog_pool = if in_memory {
            engine.pool.clone()
        } else {
            catalog_pool(&db_path)
                .await
                .map_err(|e| BackendError::ConnectionFailed {
                    backend: "sqlite".to_owned(),
                    details: format!("catalog pool: {e}"),
                })?
        };

        let enc_key: Option<String> =
            sqlx::query_scalar("SELECT value FROM settings WHERE key = 'encryption_key'")
                .fetch_optional(&catalog_pool)
                .await
                .map_err(|e| {
                    BackendError::InitializationFailed(format!("fetch encryption key: {e}"))
                })?;
        let enc_key = enc_key.ok_or(BackendError::MissingEncryptionKey)?;

        let catalog_store: Arc<dyn extenddb_storage::CatalogStore> = Arc::new(
            SqliteCatalogStore::with_encryption_key(catalog_pool.clone(), enc_key.clone()),
        );
        let credential_store: Arc<dyn CredentialStore> =
            Arc::new(SqliteCredentialStore::new(catalog_pool, enc_key));

        let runtime_hooks = Box::new(SqliteRuntimeHooks {
            engine: engine.clone(),
            control_plane_notify,
        });

        Ok(ServerComponents {
            engine,
            catalog_store,
            credential_store,
            runtime_hooks: Some(runtime_hooks),
        })
    })
}

inventory::submit! {
    ServerComponentsRegistration {
        backend: "sqlite",
        factory: sqlite_server_components_factory as ServerComponentsFactory,
    }
}
