-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
-- Persistent queue for async GSI propagation.
--
-- Rows are inserted atomically within the base write transaction and consumed
-- by background workers in a single claim+apply+delete transaction, so an
-- uncommitted claim rolls back and the row is reprocessed after a crash.
--
-- Each row is self-describing: `index_context` carries the base key schema,
-- attribute definitions, and the target index definitions captured at enqueue
-- time, so workers apply updates with zero catalog reads. A GSI's key schema
-- and projection are immutable after creation, so the snapshot can never be
-- stale relative to the live index definition.

CREATE TABLE IF NOT EXISTS gsi_pending (
    id BIGSERIAL PRIMARY KEY,
    table_id TEXT NOT NULL,
    old_item JSONB,
    new_item JSONB,
    index_context JSONB NOT NULL,
    ready_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gsi_pending_ready
    ON gsi_pending (ready_at);
