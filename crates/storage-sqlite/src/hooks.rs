// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `ServerRuntimeHooks` for the SQLite backend: spawns the background workers
//! (control-plane poller, table-size refresh, stream/idempotency cleanup, TTL
//! sweep).

use std::sync::Arc;

use async_trait::async_trait;
use extenddb_storage::hooks::{ServerRuntimeHooks, WorkerContext};

use crate::store::SqliteEngine;
use crate::workers;

pub(crate) struct SqliteRuntimeHooks {
    pub(crate) engine: Arc<SqliteEngine>,
    pub(crate) control_plane_notify: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl ServerRuntimeHooks for SqliteRuntimeHooks {
    async fn spawn_workers(&self, ctx: &WorkerContext) {
        let engine = self.engine.clone();
        let notify = self.control_plane_notify.clone();
        let catalog_store = ctx.catalog_store.clone();
        tokio::spawn(async move {
            workers::poll_control_plane_transitions(engine, notify, catalog_store).await;
        });

        let engine = self.engine.clone();
        tokio::spawn(async move { workers::table_size_refresh_worker(engine).await });

        let engine = self.engine.clone();
        let metrics = ctx.metrics.clone();
        tokio::spawn(async move { workers::stream_record_cleanup_worker(engine, metrics).await });

        let engine = self.engine.clone();
        let metrics = ctx.metrics.clone();
        tokio::spawn(async move {
            workers::idempotency_token_cleanup_worker(engine, metrics).await;
        });

        let engine = self.engine.clone();
        let metrics = ctx.metrics.clone();
        tokio::spawn(async move { workers::ttl_cleanup_worker(engine, metrics).await });

        // GSI propagation: drain gsi_pending after each write / on a sweep.
        let engine = self.engine.clone();
        let gsi_notify = engine.gsi_notify();
        tokio::spawn(async move { workers::gsi_propagation_worker(engine, gsi_notify).await });

        // Keep the cached GSI propagation delay in sync with the setting.
        let gsi_default = self.engine.gsi_default_delay_ms.clone();
        let catalog_store = ctx.catalog_store.clone();
        tokio::spawn(async move { workers::poll_gsi_delay(catalog_store, gsi_default).await });
    }

    fn backend_info(&self) -> Option<String> {
        Some("storage=sqlite (single-file)".to_owned())
    }
}
