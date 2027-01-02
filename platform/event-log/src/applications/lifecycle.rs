/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! Terminal lifecycle governance, 3-tuple identity settlement, cold-archive pin
//! protection, and durable off-lock owned_by_apps=1 pack GC for application tables.

use crate::{
    StoreError,
    content::packs::{
        ENCODING_PACKED, PACK_TARGET_LOGICAL_BYTES, PackPointer, compress_pack_level,
        decompress_pack, insert_app_pack,
    },
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Terminal application_operations / application_intents retention window (7 days).
/// Preserves RecoveryRef idempotency receipts across extended offline restarts.
pub const OPERATION_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Settled (non-orphaned) shell_runs retention window (14 days).
pub const SHELL_RUN_RETENTION_MS: u64 = 14 * 24 * 60 * 60 * 1000;

const MIGRATION_BACKFILL_BATCH: i64 = 4_096;
const LIFECYCLE_MAX_INSPECT_PER_BATCH: usize = 2_048;
const APP_PACK_GC_MAX_PACKS_PER_STEP: usize = 16;
const APP_PACK_GC_MAX_LIVE_BYTES_PER_STEP: usize = PACK_TARGET_LOGICAL_BYTES;

/// Canonical operation identity triple: (deployment, canonical_namespace_json, operation).
pub type OperationTriple = (String, String, String);

/// Per-table monotonic keyset position across bounded lifecycle prune batches.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeysetCursor {
    #[default]
    Start,
    After(i64, i64),
    Done,
}

/// Monotonic keyset cursor across bounded lifecycle prune batches so a long prefix
/// of expired-but-pinned rows never causes O(N^2) rescanning on every batch.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LifecyclePruneCursor {
    pub op: KeysetCursor,
    pub intent: KeysetCursor,
}

impl LifecyclePruneCursor {
    pub(crate) fn is_active(&self) -> bool {
        self.op != KeysetCursor::Start || self.intent != KeysetCursor::Start
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct PruneBatchReport {
    pub deleted_operations: usize,
    pub deleted_intents: usize,
    pub deleted_shell_runs: usize,
    pub queued_app_packs: usize,
    pub inspected_operations: usize,
    pub inspected_intents: usize,
    pub has_more: bool,
    pub next_cursor: LifecyclePruneCursor,
}

impl PruneBatchReport {
    pub fn total_deleted(&self) -> usize {
        self.deleted_operations + self.deleted_intents + self.deleted_shell_runs
    }
}

pub(crate) fn now_millis() -> Result<u64, StoreError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .map_err(|_| StoreError::Io(std::io::Error::other("system clock before UNIX_EPOCH")))
}

fn has_table(conn: &Connection, name: &str) -> Result<bool, StoreError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [name],
        |row| row.get(0),
    )?)
}

/// Extract canonical (deployment, namespace_json, operation) from a RecoveryRef JSON document.
pub fn parse_recovery_ref_triple(raw: &str) -> Option<OperationTriple> {
    let value: serde_json::Value = serde_json::from_str(raw).ok()?;
    let deployment = value
        .get("source")
        .and_then(|s| s.get("deployment"))
        .and_then(|d| d.as_str())?;
    let namespace_val = value.get("namespace")?;
    if !namespace_val.is_array() {
        return None;
    }
    let namespace = serde_json::to_string(namespace_val).ok()?;
    let operation = value.get("operation").and_then(|o| o.as_str())?;
    Some((deployment.to_owned(), namespace, operation.to_owned()))
}

fn parse_intent_namespace(raw: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(raw).ok()?;
    let ns = value.get("namespace")?;
    if !ns.is_array() {
        return None;
    }
    serde_json::to_string(ns).ok()
}

/// Indexed O(log N) pin checker probing both hot agent_operation_pins
/// (via agent_operation_pins_key expression index) and cold-archive
/// agent_archive_operation_pins (via agent_archive_operation_pins_key) without
/// loading or scanning all pins per prune batch.
struct PinLookup {
    has_hot_pins: bool,
    has_cold_pins: bool,
}

impl PinLookup {
    fn open(conn: &Connection) -> Result<Self, StoreError> {
        Ok(Self {
            has_hot_pins: has_table(conn, "agent_operation_pins")?,
            has_cold_pins: has_table(conn, "agent_archive_operation_pins")?,
        })
    }

    fn is_pinned(
        &self,
        conn: &Connection,
        deployment: &str,
        namespace: &str,
        operation: &str,
    ) -> Result<bool, StoreError> {
        if self.has_cold_pins {
            let cold: bool = conn
                .prepare_cached(
                    "SELECT EXISTS(
                         SELECT 1 FROM agent_archive_operation_pins
                         WHERE deployment = ?1 AND namespace = ?2 AND operation = ?3
                     )",
                )?
                .query_row(params![deployment, namespace, operation], |r| r.get(0))?;
            if cold {
                return Ok(true);
            }
        }
        if self.has_hot_pins {
            let hot: bool = conn
                .prepare_cached(
                    "SELECT EXISTS(
                         SELECT 1 FROM agent_operation_pins
                         WHERE json_extract(reference_json, '$.source.deployment') = ?1
                           AND json_extract(reference_json, '$.namespace') = ?2
                           AND json_extract(reference_json, '$.operation') = ?3
                     )",
                )?
                .query_row(params![deployment, namespace, operation], |r| r.get(0))?;
            if hot {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn decode_pack_id(val: rusqlite::types::ValueRef<'_>, encoding: i64) -> Option<i64> {
    if encoding != ENCODING_PACKED {
        return None;
    }
    let bytes = match val {
        rusqlite::types::ValueRef::Blob(b) => b,
        _ => return None,
    };
    PackPointer::decode(bytes).ok().map(|p| p.pack_id)
}

/// Migration 0132 data step (runs inside the migration transaction):
/// 1. Backfill application_operations.request_pack_id for packed rows in bounded batches.
/// 2. Backfill application_intents.(target_deployment, namespace, reference_pack_id,
///    recovery_pack_id) in bounded streaming batches.
/// 3. Stamp settled_at = upgrade_time on all existing terminal application_operations and
///    matching (target_deployment, namespace, operation) application_intents, preserving
///    the full 7-day recovery window from upgrade time (zero arbitrary row-count truncation).
/// 4. Prune settled non-orphaned shell_runs whose authoritative started_at is older than
///    SHELL_RUN_RETENTION_MS.
pub(crate) fn migrate_v132_application_operation_lifecycle(
    conn: &Connection,
) -> Result<(), StoreError> {
    let now_ms = now_millis()? as i64;

    // 1. Backfill application_operations.request_pack_id for existing packed rows.
    {
        let mut select = conn.prepare(
            "SELECT rowid, request_json
             FROM application_operations
             WHERE rowid > ?1 AND request_encoding = 4 AND request_pack_id IS NULL
             ORDER BY rowid
             LIMIT ?2",
        )?;
        let mut update = conn
            .prepare("UPDATE application_operations SET request_pack_id = ?1 WHERE rowid = ?2")?;
        let mut after_rowid = 0i64;
        loop {
            let mut batch: Vec<(i64, i64)> = Vec::new();
            let mut last_seen = after_rowid;
            let mut fetched = 0i64;
            {
                let mut rows = select.query(params![after_rowid, MIGRATION_BACKFILL_BATCH])?;
                while let Some(row) = rows.next()? {
                    let rowid: i64 = row.get(0)?;
                    last_seen = rowid;
                    fetched += 1;
                    if let Some(pid) = decode_pack_id(row.get_ref(1)?, ENCODING_PACKED) {
                        batch.push((rowid, pid));
                    }
                }
            }
            for (rowid, pid) in batch {
                update.execute(params![pid, rowid])?;
            }
            if fetched < MIGRATION_BACKFILL_BATCH {
                break;
            }
            after_rowid = last_seen;
        }
    }

    // 2. Backfill application_intents.(target_deployment, namespace, reference_pack_id, recovery_pack_id).
    {
        let mut select = conn.prepare(
            "SELECT cursor, deployment, reference_json, reference_encoding, recovery_json, recovery_encoding
             FROM application_intents
             WHERE cursor > ?1
               AND (target_deployment IS NULL
                    OR namespace IS NULL
                    OR (reference_encoding = 4 AND reference_pack_id IS NULL)
                    OR (recovery_encoding = 4 AND recovery_pack_id IS NULL))
             ORDER BY cursor
             LIMIT ?2",
        )?;
        let mut update = conn.prepare(
            "UPDATE application_intents
             SET target_deployment = ?1, namespace = ?2,
                 reference_pack_id = ?3, recovery_pack_id = ?4
             WHERE cursor = ?5",
        )?;
        let mut after_cursor = 0i64;
        loop {
            type IntentBackfill = (i64, String, Option<String>, Option<i64>, Option<i64>);
            let mut batch: Vec<IntentBackfill> = Vec::new();
            let mut last_seen = after_cursor;
            let mut fetched = 0i64;
            {
                let mut rows = select.query(params![after_cursor, MIGRATION_BACKFILL_BATCH])?;
                while let Some(row) = rows.next()? {
                    let cursor: i64 = row.get(0)?;
                    let caller_dep: String = row.get(1)?;
                    let ref_enc: i64 = row.get(3)?;
                    let rec_enc: i64 = row.get(5)?;
                    last_seen = cursor;
                    fetched += 1;
                    let ref_pid = decode_pack_id(row.get_ref(2)?, ref_enc);
                    let rec_pid = decode_pack_id(row.get_ref(4)?, rec_enc);
                    let raw = crate::content::decode_inline_text_with_conn(
                        conn,
                        row.get_ref(2)?,
                        ref_enc,
                    )?;
                    let (target_dep, ns) =
                        if let Some((dep, ns, _)) = parse_recovery_ref_triple(&raw) {
                            (dep, Some(ns))
                        } else {
                            (caller_dep, parse_intent_namespace(&raw))
                        };
                    batch.push((cursor, target_dep, ns, ref_pid, rec_pid));
                }
            }
            for (cursor, target_dep, ns, ref_pid, rec_pid) in batch {
                update.execute(params![target_dep, ns, ref_pid, rec_pid, cursor])?;
            }
            if fetched < MIGRATION_BACKFILL_BATCH {
                break;
            }
            after_cursor = last_seen;
        }
    }

    // 3. Stamp settled_at = now_ms on all existing terminal application_operations.
    // Historical rows have no authoritative settlement timestamp, so the 7-day retention
    // window starts at upgrade time rather than truncating by insertion order.
    conn.execute(
        "UPDATE application_operations
         SET settled_at = ?1
         WHERE settled_at IS NULL
           AND json_extract(outcome_json, '$.kind') IN ('returned', 'not_executed')
           AND json_extract(cleanup_json, '$.kind') = 'confirmed'",
        [now_ms],
    )?;

    // 4. Stamp settled_at = now_ms on existing intents whose full 3-tuple
    // (target_deployment, namespace, operation) matches a settled operation via PK seek.
    // Unsettled/crashed/different-namespace intents remain with settled_at IS NULL.
    conn.execute(
        "UPDATE application_intents
         SET settled_at = ?1
         WHERE settled_at IS NULL
           AND target_deployment IS NOT NULL
           AND namespace IS NOT NULL
           AND EXISTS (
               SELECT 1 FROM application_operations o
               WHERE o.deployment = application_intents.target_deployment
                 AND o.namespace = application_intents.namespace
                 AND o.operation = application_intents.operation
                 AND o.settled_at IS NOT NULL
           )",
        [now_ms],
    )?;

    // 5. Prune settled non-orphaned shell_runs older than SHELL_RUN_RETENTION_MS.
    let shell_cutoff = (now_ms as u64).saturating_sub(SHELL_RUN_RETENTION_MS) as i64;
    conn.execute(
        "DELETE FROM shell_runs
         WHERE active = 0
           AND started_at <= ?1
           AND COALESCE(json_extract(record_json, '$.state.outcome.kind'), '') <> 'orphaned'",
        [shell_cutoff],
    )?;

    // 6. Build all partial indexes AFTER backfill and pruning so unsettled-intent
    // indexes are built directly over the small live set instead of churning through
    // every historical settled row and leaving freelist bloat.
    conn.execute_batch(
        "CREATE INDEX application_operations_open
         ON application_operations(deployment, source_revision, operation)
         WHERE json_extract(outcome_json, '$.kind') NOT IN ('returned', 'not_executed')
            OR json_extract(cleanup_json, '$.kind') <> 'confirmed';

         CREATE INDEX application_operations_settled
         ON application_operations(settled_at)
         WHERE settled_at IS NOT NULL;

         CREATE INDEX application_operations_request_pack
         ON application_operations(request_pack_id)
         WHERE request_pack_id IS NOT NULL;

         CREATE INDEX application_intents_unsettled
         ON application_intents(deployment, source_revision, operation)
         WHERE settled_at IS NULL;

         CREATE INDEX application_intents_unsettled_key
         ON application_intents(target_deployment, namespace, operation)
         WHERE settled_at IS NULL;

         CREATE INDEX application_intents_settled
         ON application_intents(settled_at)
         WHERE settled_at IS NOT NULL;

         CREATE INDEX application_intents_reference_pack
         ON application_intents(reference_pack_id)
         WHERE reference_pack_id IS NOT NULL;

         CREATE INDEX application_intents_recovery_pack
         ON application_intents(recovery_pack_id)
         WHERE recovery_pack_id IS NOT NULL;

         CREATE INDEX shell_runs_settled
         ON shell_runs(started_at)
         WHERE active = 0;",
    )?;

    Ok(())
}

/// Fast bounded index-backed probe for whether any unpinned settled operations,
/// intents, or non-orphaned shell runs have aged past their retention window (or an
/// in-progress monotonic cursor sweep still has remaining pages to inspect).
pub(crate) fn has_expired_lifecycle_rows(
    conn: &Connection,
    now_ms: u64,
    cursor: LifecyclePruneCursor,
) -> Result<bool, StoreError> {
    if !has_table(conn, "application_pack_gc_candidates")? {
        return Ok(false);
    }
    if cursor.is_active() {
        return Ok(true);
    }
    let op_cutoff = now_ms.saturating_sub(OPERATION_RETENTION_MS) as i64;
    let shell_cutoff = now_ms.saturating_sub(SHELL_RUN_RETENTION_MS) as i64;
    let has_shell: bool = conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM shell_runs
             WHERE active = 0 AND started_at <= ?1
               AND COALESCE(json_extract(record_json, '$.state.outcome.kind'), '') <> 'orphaned'
         )",
        [shell_cutoff],
        |row| row.get(0),
    )?;
    if has_shell {
        return Ok(true);
    }
    let has_any_op: bool = conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM application_operations
             WHERE settled_at IS NOT NULL AND settled_at <= ?1
         )",
        [op_cutoff],
        |row| row.get(0),
    )?;
    let has_any_intent: bool = if has_any_op {
        false
    } else {
        conn.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM application_intents
                 WHERE settled_at IS NOT NULL AND settled_at <= ?1
             )",
            [op_cutoff],
            |row| row.get(0),
        )?
    };
    if !has_any_op && !has_any_intent {
        return Ok(false);
    }
    let pins = PinLookup::open(conn)?;
    let probe_cap = i64::try_from(LIFECYCLE_MAX_INSPECT_PER_BATCH).unwrap_or(2_048);
    if has_any_op {
        let mut stmt = conn.prepare_cached(
            "SELECT deployment, namespace, operation FROM application_operations
             WHERE settled_at IS NOT NULL AND settled_at <= ?1
             ORDER BY settled_at, rowid
             LIMIT ?2",
        )?;
        let mut rows = stmt.query(params![op_cutoff, probe_cap + 1])?;
        let mut seen = 0i64;
        while let Some(row) = rows.next()? {
            seen += 1;
            if seen > probe_cap {
                // Pinned prefix exceeds probe cap; hand off to bounded cursor sweep.
                return Ok(true);
            }
            let dep: String = row.get(0)?;
            let ns: String = row.get(1)?;
            let op: String = row.get(2)?;
            if !pins.is_pinned(conn, &dep, &ns, &op)? {
                return Ok(true);
            }
        }
    }
    let mut stmt = conn.prepare_cached(
        "SELECT COALESCE(target_deployment, deployment), namespace, operation
         FROM application_intents
         WHERE settled_at IS NOT NULL AND settled_at <= ?1
         ORDER BY settled_at, cursor
         LIMIT ?2",
    )?;
    let mut rows = stmt.query(params![op_cutoff, probe_cap + 1])?;
    let mut seen = 0i64;
    while let Some(row) = rows.next()? {
        seen += 1;
        if seen > probe_cap {
            return Ok(true);
        }
        let dep: String = row.get(0)?;
        let ns: Option<String> = row.get(1)?;
        let op: String = row.get(2)?;
        let is_pinned = match ns.as_deref() {
            Some(n) => pins.is_pinned(conn, &dep, n, &op)?,
            None => false,
        };
        if !is_pinned {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Prune one bounded batch of expired terminal operations, settled intents, and
/// settled non-orphaned shell runs inside an immediate write transaction.
/// Advances monotonically via `LifecyclePruneCursor` with an explicit per-batch
/// inspection cap so a large prefix of expired pinned rows never causes O(N^2)
/// rescanning under `BEGIN IMMEDIATE`.
/// Durably records any owned_by_apps = 1 pack IDs referenced by deleted rows into
/// application_pack_gc_candidates and clamps content_pack_state cursors in the SAME
/// transaction so crashes never leak island packs and reused rowids are never skipped.
pub(crate) fn prune_expired_lifecycle_batch(
    conn: &mut Connection,
    now_ms: u64,
    limit: usize,
    cursor: LifecyclePruneCursor,
) -> Result<PruneBatchReport, StoreError> {
    let op_cutoff = now_ms.saturating_sub(OPERATION_RETENTION_MS) as i64;
    let shell_cutoff = now_ms.saturating_sub(SHELL_RUN_RETENTION_MS) as i64;
    let limit = limit.max(1);
    let inspect_cap = LIFECYCLE_MAX_INSPECT_PER_BATCH.max(limit);
    let limit_i64 = i64::try_from(limit).unwrap_or(512);
    let inspect_cap_i64 = i64::try_from(inspect_cap).unwrap_or(2_048);

    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let pins = PinLookup::open(&tx)?;
    let mut report = PruneBatchReport {
        next_cursor: cursor,
        ..PruneBatchReport::default()
    };
    let mut candidate_packs = BTreeSet::new();

    // 1. Expired terminal application_operations (bounded monotonic keyset scan).
    let mut op_candidates: Vec<(String, String, String, Option<i64>)> = Vec::new();
    let mut op_more = false;
    if cursor.op != KeysetCursor::Done {
        let (after_settled, after_rowid) = match cursor.op {
            KeysetCursor::After(ts, id) => (ts, id),
            KeysetCursor::Start | KeysetCursor::Done => (i64::MIN, i64::MIN),
        };
        let mut stmt = tx.prepare_cached(
            "SELECT rowid, settled_at, deployment, namespace, operation, request_pack_id
             FROM application_operations
             WHERE settled_at IS NOT NULL
               AND settled_at <= ?1
               AND (settled_at, rowid) > (?2, ?3)
             ORDER BY settled_at, rowid
             LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            op_cutoff,
            after_settled,
            after_rowid,
            inspect_cap_i64 + 1
        ])?;
        let mut last_key = cursor.op;
        while let Some(row) = rows.next()? {
            if report.inspected_operations >= inspect_cap {
                op_more = true;
                break;
            }
            let rowid: i64 = row.get(0)?;
            let settled_at: i64 = row.get(1)?;
            let dep: String = row.get(2)?;
            let ns: String = row.get(3)?;
            let op: String = row.get(4)?;
            report.inspected_operations += 1;
            last_key = KeysetCursor::After(settled_at, rowid);
            if pins.is_pinned(&tx, &dep, &ns, &op)? {
                continue;
            }
            let pack_id: Option<i64> = row.get(5)?;
            op_candidates.push((dep, ns, op, pack_id));
            if op_candidates.len() >= limit {
                if rows.next()?.is_some() {
                    op_more = true;
                }
                break;
            }
        }
        report.next_cursor.op = if op_more {
            last_key
        } else {
            KeysetCursor::Done
        };
    }
    if !op_candidates.is_empty() {
        let mut del_op = tx.prepare_cached(
            "DELETE FROM application_operations
             WHERE deployment = ?1 AND namespace = ?2 AND operation = ?3",
        )?;
        for (dep, ns, op, pack_id) in op_candidates {
            let n = del_op.execute(params![&dep, &ns, &op])?;
            report.deleted_operations += n;
            if n > 0
                && let Some(pid) = pack_id
            {
                candidate_packs.insert(pid);
            }
        }
    }

    // 2. Expired settled application_intents (bounded monotonic keyset scan).
    let mut intent_candidates: Vec<(i64, Option<i64>, Option<i64>)> = Vec::new();
    let mut intent_more = false;
    if cursor.intent != KeysetCursor::Done {
        let (after_settled, after_cursor) = match cursor.intent {
            KeysetCursor::After(ts, id) => (ts, id),
            KeysetCursor::Start | KeysetCursor::Done => (i64::MIN, i64::MIN),
        };
        let mut stmt = tx.prepare_cached(
            "SELECT cursor, settled_at, COALESCE(target_deployment, deployment), namespace, operation,
                    reference_pack_id, recovery_pack_id
             FROM application_intents
             WHERE settled_at IS NOT NULL
               AND settled_at <= ?1
               AND (settled_at, cursor) > (?2, ?3)
             ORDER BY settled_at, cursor
             LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            op_cutoff,
            after_settled,
            after_cursor,
            inspect_cap_i64 + 1
        ])?;
        let mut last_key = cursor.intent;
        while let Some(row) = rows.next()? {
            if report.inspected_intents >= inspect_cap {
                intent_more = true;
                break;
            }
            let row_cursor: i64 = row.get(0)?;
            let settled_at: i64 = row.get(1)?;
            let dep: String = row.get(2)?;
            let ns: Option<String> = row.get(3)?;
            let op: String = row.get(4)?;
            report.inspected_intents += 1;
            last_key = KeysetCursor::After(settled_at, row_cursor);
            if let Some(n) = ns.as_deref()
                && pins.is_pinned(&tx, &dep, n, &op)?
            {
                continue;
            }
            let ref_pid: Option<i64> = row.get(5)?;
            let rec_pid: Option<i64> = row.get(6)?;
            intent_candidates.push((row_cursor, ref_pid, rec_pid));
            if intent_candidates.len() >= limit {
                if rows.next()?.is_some() {
                    intent_more = true;
                }
                break;
            }
        }
        report.next_cursor.intent = if intent_more {
            last_key
        } else {
            KeysetCursor::Done
        };
    }
    if !intent_candidates.is_empty() {
        let mut del_intent =
            tx.prepare_cached("DELETE FROM application_intents WHERE cursor = ?1")?;
        for (cursor_id, ref_pid, rec_pid) in intent_candidates {
            let n = del_intent.execute([cursor_id])?;
            report.deleted_intents += n;
            if n > 0 {
                if let Some(pid) = ref_pid {
                    candidate_packs.insert(pid);
                }
                if let Some(pid) = rec_pid {
                    candidate_packs.insert(pid);
                }
            }
        }
    }
    report.has_more = op_more || intent_more;

    // Clamp content_pack_state high-water cursors if pruning deleted the highest rowid/cursor
    // so newly inserted rows reusing that rowid are never skipped by normal app packing.
    if (report.deleted_operations > 0 || report.deleted_intents > 0)
        && has_table(&tx, "content_pack_state")?
    {
        if report.deleted_operations > 0 {
            tx.prepare_cached(
                "UPDATE content_pack_state
                 SET ops_cursor_rowid = MIN(
                     ops_cursor_rowid,
                     COALESCE((SELECT MAX(rowid) FROM application_operations), 0)
                 )
                 WHERE singleton = 1",
            )?
            .execute([])?;
        }
        if report.deleted_intents > 0 {
            tx.prepare_cached(
                "UPDATE content_pack_state
                 SET intents_cursor = MIN(
                     intents_cursor,
                     COALESCE((SELECT MAX(cursor) FROM application_intents), 0)
                 )
                 WHERE singleton = 1",
            )?
            .execute([])?;
        }
    }

    // Durably persist candidate owned_by_apps=1 pack IDs atomically with the prune commit.
    if !candidate_packs.is_empty() {
        let mut insert_cand = tx.prepare_cached(
            "INSERT OR IGNORE INTO application_pack_gc_candidates(pack_id)
             SELECT id FROM content_packs WHERE id = ?1 AND owned_by_apps = 1",
        )?;
        for pack_id in &candidate_packs {
            report.queued_app_packs += insert_cand.execute([pack_id])?;
        }
    }

    // 3. Settled non-orphaned shell_runs older than SHELL_RUN_RETENTION_MS.
    report.deleted_shell_runs = tx
        .prepare_cached(
            "DELETE FROM shell_runs
             WHERE rowid IN (
                 SELECT rowid FROM shell_runs
                 WHERE active = 0
                   AND started_at <= ?1
                   AND COALESCE(json_extract(record_json, '$.state.outcome.kind'), '') <> 'orphaned'
                 ORDER BY started_at
                 LIMIT ?2
             )",
        )?
        .execute(params![shell_cutoff, limit_i64])?;
    if report.deleted_shell_runs >= limit {
        report.has_more = true;
    }
    if !report.has_more {
        report.next_cursor = LifecyclePruneCursor::default();
    }

    tx.commit().map_err(StoreError::CommitUnknown)?;
    Ok(report)
}

/// Surviving operation reference inside a sparse app pack (keyed by full primary key).
struct SparseOpTarget {
    deployment: String,
    namespace: String,
    operation: String,
    old_ptr: Vec<u8>,
}

/// Surviving intent reference inside a sparse app pack.
struct SparseIntentTarget {
    cursor: i64,
    is_ref: bool,
    old_ptr: Vec<u8>,
}

/// Bounded, off-lock work plan computed from durable application_pack_gc_candidates.
pub(crate) struct AppPackGcPlan {
    pub empty_packs: Vec<i64>,
    pub dense_packs: Vec<i64>,
    pub sparse_packs: Vec<i64>,
    op_inputs: Vec<(SparseOpTarget, i64, PackPointer)>,
    intent_inputs: Vec<(SparseIntentTarget, i64, PackPointer)>,
    pack_blobs: BTreeMap<i64, (Vec<u8>, i64)>,
}

pub(crate) enum PreparedAppPayload {
    None,
    Packed {
        logical_bytes: usize,
        compressed: Vec<u8>,
        slices: Vec<(usize, usize)>,
    },
    Inline(Vec<(Vec<u8>, i64)>),
}

pub(crate) struct PreparedAppPackGc {
    pub empty_packs: Vec<i64>,
    pub dense_packs: Vec<i64>,
    pub sparse_packs: Vec<i64>,
    op_targets: Vec<SparseOpTarget>,
    op_payload: PreparedAppPayload,
    intent_targets: Vec<SparseIntentTarget>,
    intent_payload: PreparedAppPayload,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct AppPackGcApplyReport {
    pub reap_ids: Vec<i64>,
    pub cleared_dense: usize,
}

/// Measure current live bytes referencing a pack_id using O(log N) indexed pack_id lookups.
fn measure_pack_live_bytes(conn: &Connection, pack_id: i64) -> Result<usize, StoreError> {
    let mut live_bytes = 0usize;
    {
        let mut stmt = conn.prepare_cached(
            "SELECT request_json FROM application_operations WHERE request_pack_id = ?1",
        )?;
        let mut rows = stmt.query([pack_id])?;
        while let Some(row) = rows.next()? {
            if let rusqlite::types::ValueRef::Blob(b) = row.get_ref(0)?
                && let Ok(ptr) = PackPointer::decode(b)
            {
                live_bytes = live_bytes.saturating_add(ptr.len);
            }
        }
    }
    {
        let mut stmt = conn.prepare_cached(
            "SELECT reference_json FROM application_intents WHERE reference_pack_id = ?1",
        )?;
        let mut rows = stmt.query([pack_id])?;
        while let Some(row) = rows.next()? {
            if let rusqlite::types::ValueRef::Blob(b) = row.get_ref(0)?
                && let Ok(ptr) = PackPointer::decode(b)
            {
                live_bytes = live_bytes.saturating_add(ptr.len);
            }
        }
    }
    {
        let mut stmt = conn.prepare_cached(
            "SELECT recovery_json FROM application_intents WHERE recovery_pack_id = ?1",
        )?;
        let mut rows = stmt.query([pack_id])?;
        while let Some(row) = rows.next()? {
            if let rusqlite::types::ValueRef::Blob(b) = row.get_ref(0)?
                && let Ok(ptr) = PackPointer::decode(b)
            {
                live_bytes = live_bytes.saturating_add(ptr.len);
            }
        }
    }
    Ok(live_bytes)
}

/// Phase 1 (Read-only, off write lock): inspect up to APP_PACK_GC_MAX_PACKS_PER_STEP
/// persisted candidates using O(log N) indexed pack_id lookups (zero full-table scans),
/// classifying each pack as empty, dense, or sparse, and loading compressed payloads
/// only for sparse packs within APP_PACK_GC_MAX_LIVE_BYTES_PER_STEP.
pub(crate) fn fetch_app_pack_gc_plan(
    conn: &Connection,
) -> Result<Option<AppPackGcPlan>, StoreError> {
    if !has_table(conn, "application_pack_gc_candidates")? {
        return Ok(None);
    }
    let candidate_ids: Vec<i64> = conn
        .prepare_cached(
            "SELECT c.pack_id
             FROM application_pack_gc_candidates c
             JOIN content_packs p ON p.id = c.pack_id AND p.owned_by_apps = 1
             ORDER BY c.pack_id
             LIMIT ?1",
        )?
        .query_map([APP_PACK_GC_MAX_PACKS_PER_STEP as i64], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    if candidate_ids.is_empty() {
        return Ok(None);
    }

    let mut pack_logical: BTreeMap<i64, usize> = BTreeMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT logical_bytes FROM content_packs WHERE id = ?1 AND owned_by_apps = 1",
        )?;
        for &pid in &candidate_ids {
            if let Some(lb) = stmt.query_row([pid], |r| r.get::<_, i64>(0)).optional()? {
                pack_logical.insert(pid, usize::try_from(lb.max(0)).unwrap_or(0));
            }
        }
    }

    let mut op_refs: BTreeMap<i64, Vec<(SparseOpTarget, PackPointer)>> = BTreeMap::new();
    let mut intent_refs: BTreeMap<i64, Vec<(SparseIntentTarget, PackPointer)>> = BTreeMap::new();
    let mut live_bytes_by_pack: BTreeMap<i64, usize> = BTreeMap::new();

    {
        let mut op_stmt = conn.prepare_cached(
            "SELECT deployment, namespace, operation, request_json
             FROM application_operations
             WHERE request_pack_id = ?1",
        )?;
        let mut ref_stmt = conn.prepare_cached(
            "SELECT cursor, reference_json
             FROM application_intents
             WHERE reference_pack_id = ?1",
        )?;
        let mut rec_stmt = conn.prepare_cached(
            "SELECT cursor, recovery_json
             FROM application_intents
             WHERE recovery_pack_id = ?1",
        )?;

        for &pid in &candidate_ids {
            let mut op_rows = op_stmt.query([pid])?;
            while let Some(row) = op_rows.next()? {
                if let rusqlite::types::ValueRef::Blob(b) = row.get_ref(3)?
                    && let Ok(ptr) = PackPointer::decode(b)
                {
                    let live = live_bytes_by_pack.entry(pid).or_insert(0);
                    *live = live.saturating_add(ptr.len);
                    op_refs.entry(pid).or_default().push((
                        SparseOpTarget {
                            deployment: row.get(0)?,
                            namespace: row.get(1)?,
                            operation: row.get(2)?,
                            old_ptr: b.to_vec(),
                        },
                        ptr,
                    ));
                }
            }
            let mut ref_rows = ref_stmt.query([pid])?;
            while let Some(row) = ref_rows.next()? {
                if let rusqlite::types::ValueRef::Blob(b) = row.get_ref(1)?
                    && let Ok(ptr) = PackPointer::decode(b)
                {
                    let live = live_bytes_by_pack.entry(pid).or_insert(0);
                    *live = live.saturating_add(ptr.len);
                    intent_refs.entry(pid).or_default().push((
                        SparseIntentTarget {
                            cursor: row.get(0)?,
                            is_ref: true,
                            old_ptr: b.to_vec(),
                        },
                        ptr,
                    ));
                }
            }
            let mut rec_rows = rec_stmt.query([pid])?;
            while let Some(row) = rec_rows.next()? {
                if let rusqlite::types::ValueRef::Blob(b) = row.get_ref(1)?
                    && let Ok(ptr) = PackPointer::decode(b)
                {
                    let live = live_bytes_by_pack.entry(pid).or_insert(0);
                    *live = live.saturating_add(ptr.len);
                    intent_refs.entry(pid).or_default().push((
                        SparseIntentTarget {
                            cursor: row.get(0)?,
                            is_ref: false,
                            old_ptr: b.to_vec(),
                        },
                        ptr,
                    ));
                }
            }
        }
    }

    let mut empty_packs = Vec::new();
    let mut dense_packs = Vec::new();
    let mut sparse_packs = Vec::new();
    let mut op_inputs = Vec::new();
    let mut intent_inputs = Vec::new();
    let mut acc_live_bytes = 0usize;

    for &pid in &candidate_ids {
        let Some(&logical) = pack_logical.get(&pid) else {
            empty_packs.push(pid);
            continue;
        };
        let live = live_bytes_by_pack.get(&pid).copied().unwrap_or(0);
        if live == 0 {
            empty_packs.push(pid);
            continue;
        }
        if logical == 0 || live.saturating_mul(2) >= logical {
            dense_packs.push(pid);
            continue;
        }
        if !sparse_packs.is_empty()
            && acc_live_bytes.saturating_add(live) > APP_PACK_GC_MAX_LIVE_BYTES_PER_STEP
        {
            break;
        }
        acc_live_bytes = acc_live_bytes.saturating_add(live);
        sparse_packs.push(pid);
        if let Some(items) = op_refs.remove(&pid) {
            for (target, ptr) in items {
                op_inputs.push((target, pid, ptr));
            }
        }
        if let Some(items) = intent_refs.remove(&pid) {
            for (target, ptr) in items {
                intent_inputs.push((target, pid, ptr));
            }
        }
    }

    let mut pack_blobs = BTreeMap::new();
    if !sparse_packs.is_empty() {
        let mut stmt =
            conn.prepare_cached("SELECT payload, logical_bytes FROM content_packs WHERE id = ?1")?;
        for &pid in &sparse_packs {
            let (blob, logical_bytes): (Vec<u8>, i64) =
                stmt.query_row([pid], |r| Ok((r.get(0)?, r.get(1)?)))?;
            pack_blobs.insert(pid, (blob, logical_bytes));
        }
    }

    Ok(Some(AppPackGcPlan {
        empty_packs,
        dense_packs,
        sparse_packs,
        op_inputs,
        intent_inputs,
        pack_blobs,
    }))
}

fn prepare_surviving_payload(raw_items: Vec<Vec<u8>>) -> Result<PreparedAppPayload, StoreError> {
    if raw_items.is_empty() {
        return Ok(PreparedAppPayload::None);
    }
    if raw_items.len() >= 16 {
        let mut raw_buf = Vec::new();
        let mut slices = Vec::with_capacity(raw_items.len());
        for bytes in &raw_items {
            let off = raw_buf.len();
            raw_buf.extend_from_slice(bytes);
            slices.push((off, bytes.len()));
        }
        let compressed = compress_pack_level(&raw_buf)?;
        Ok(PreparedAppPayload::Packed {
            logical_bytes: raw_buf.len(),
            compressed,
            slices,
        })
    } else {
        let mut encoded = Vec::with_capacity(raw_items.len());
        for bytes in raw_items {
            let enc = crate::content::encode(&bytes)?;
            encoded.push((enc.payload.into_owned(), enc.encoding));
        }
        Ok(PreparedAppPayload::Inline(encoded))
    }
}

/// Phase 2 (Pure CPU off SQLite locks, suitable for spawn_blocking): decompress
/// sparse pack blobs through `packs::decompress_pack` (verifying pack_tag and exact
/// logical_bytes) and re-compress surviving payloads through `packs::compress_pack_level`.
pub(crate) fn build_app_pack_gc_writes(
    plan: AppPackGcPlan,
) -> Result<PreparedAppPackGc, StoreError> {
    let mut decompressed: BTreeMap<i64, (Arc<[u8]>, u32)> = BTreeMap::new();
    let mut decode_pack = |pid: i64, expected_tag: u32| -> Result<Arc<[u8]>, StoreError> {
        if let Some((raw, verified_tag)) = decompressed.get(&pid) {
            if *verified_tag != expected_tag {
                return Err(StoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "content pack tag mismatch",
                )));
            }
            return Ok(Arc::clone(raw));
        }
        let (comp, logical_bytes) = plan
            .pack_blobs
            .get(&pid)
            .ok_or_else(|| StoreError::InvalidTransition("missing app pack payload".into()))?;
        let raw = decompress_pack(comp.as_slice(), *logical_bytes, expected_tag)?;
        decompressed.insert(pid, (Arc::clone(&raw), expected_tag));
        Ok(raw)
    };

    let mut op_targets = Vec::with_capacity(plan.op_inputs.len());
    let mut op_raws = Vec::with_capacity(plan.op_inputs.len());
    for (target, pid, ptr) in plan.op_inputs {
        let raw = decode_pack(pid, ptr.tag)?;
        let end = ptr
            .offset
            .checked_add(ptr.len)
            .ok_or_else(|| StoreError::InvalidTransition("app pack slice overflow".into()))?;
        if end > raw.len() {
            return Err(StoreError::InvalidTransition(
                "app pack slice out of bounds".into(),
            ));
        }
        op_targets.push(target);
        op_raws.push(raw[ptr.offset..end].to_vec());
    }

    let mut intent_targets = Vec::with_capacity(plan.intent_inputs.len());
    let mut intent_raws = Vec::with_capacity(plan.intent_inputs.len());
    for (target, pid, ptr) in plan.intent_inputs {
        let raw = decode_pack(pid, ptr.tag)?;
        let end = ptr
            .offset
            .checked_add(ptr.len)
            .ok_or_else(|| StoreError::InvalidTransition("app pack slice overflow".into()))?;
        if end > raw.len() {
            return Err(StoreError::InvalidTransition(
                "app pack slice out of bounds".into(),
            ));
        }
        intent_targets.push(target);
        intent_raws.push(raw[ptr.offset..end].to_vec());
    }

    let op_payload = prepare_surviving_payload(op_raws)?;
    let intent_payload = prepare_surviving_payload(intent_raws)?;

    Ok(PreparedAppPackGc {
        empty_packs: plan.empty_packs,
        dense_packs: plan.dense_packs,
        sparse_packs: plan.sparse_packs,
        op_targets,
        op_payload,
        intent_targets,
        intent_payload,
    })
}

/// Phase 3 (Short immediate write transaction): CAS-update surviving rows to point to
/// newly packed or inline payloads (deleting any newly created pack if 0 rows moved so
/// concurrent GC replays never leak orphan owned_by_apps=1 packs), and re-verify dense
/// candidates inside the same write transaction before removing them from the queue.
/// Empty and repacked sparse pack IDs stay in application_pack_gc_candidates until
/// Phase 4 deletes them after wait_reader_barrier().
pub(crate) fn apply_app_pack_gc_repack(
    conn: &mut Connection,
    prepared: PreparedAppPackGc,
) -> Result<AppPackGcApplyReport, StoreError> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if !prepared.op_targets.is_empty() {
        let total = prepared.op_targets.len();
        match prepared.op_payload {
            PreparedAppPayload::None => {}
            PreparedAppPayload::Packed {
                logical_bytes,
                compressed,
                slices,
            } => {
                let ptrs = insert_app_pack(&tx, logical_bytes, &compressed, &slices)?;
                let new_pack_id = PackPointer::decode(&ptrs[0])?.pack_id;
                let mut moved = 0usize;
                {
                    let mut update = tx.prepare_cached(
                        "UPDATE application_operations
                         SET request_json = ?1, request_encoding = ?2, request_pack_id = ?3
                         WHERE deployment = ?4 AND namespace = ?5 AND operation = ?6
                           AND request_encoding = 4 AND request_json = ?7",
                    )?;
                    for (target, ptr) in prepared.op_targets.into_iter().zip(ptrs) {
                        moved += update.execute(params![
                            ptr.as_slice(),
                            ENCODING_PACKED,
                            new_pack_id,
                            &target.deployment,
                            &target.namespace,
                            &target.operation,
                            target.old_ptr.as_slice(),
                        ])?;
                    }
                }
                if moved == 0 {
                    tx.prepare_cached(
                        "DELETE FROM content_packs WHERE id = ?1 AND owned_by_apps = 1",
                    )?
                    .execute([new_pack_id])?;
                } else if moved.saturating_mul(2) < total {
                    tx.prepare_cached(
                        "INSERT OR IGNORE INTO application_pack_gc_candidates(pack_id) VALUES (?1)",
                    )?
                    .execute([new_pack_id])?;
                }
            }
            PreparedAppPayload::Inline(items) => {
                let mut update = tx.prepare_cached(
                    "UPDATE application_operations
                     SET request_json = ?1, request_encoding = ?2, request_pack_id = NULL
                     WHERE deployment = ?3 AND namespace = ?4 AND operation = ?5
                       AND request_encoding = 4 AND request_json = ?6",
                )?;
                for (target, (bytes, enc)) in prepared.op_targets.into_iter().zip(items) {
                    update.execute(params![
                        bytes,
                        enc,
                        &target.deployment,
                        &target.namespace,
                        &target.operation,
                        target.old_ptr.as_slice(),
                    ])?;
                }
            }
        }
    }

    if !prepared.intent_targets.is_empty() {
        let total = prepared.intent_targets.len();
        match prepared.intent_payload {
            PreparedAppPayload::None => {}
            PreparedAppPayload::Packed {
                logical_bytes,
                compressed,
                slices,
            } => {
                let ptrs = insert_app_pack(&tx, logical_bytes, &compressed, &slices)?;
                let new_pack_id = PackPointer::decode(&ptrs[0])?.pack_id;
                let mut moved = 0usize;
                {
                    let mut update_ref = tx.prepare_cached(
                        "UPDATE application_intents
                         SET reference_json = ?1, reference_encoding = ?2, reference_pack_id = ?3
                         WHERE cursor = ?4 AND reference_encoding = 4 AND reference_json = ?5",
                    )?;
                    let mut update_rec = tx.prepare_cached(
                        "UPDATE application_intents
                         SET recovery_json = ?1, recovery_encoding = ?2, recovery_pack_id = ?3
                         WHERE cursor = ?4 AND recovery_encoding = 4 AND recovery_json = ?5",
                    )?;
                    for (target, ptr) in prepared.intent_targets.into_iter().zip(ptrs) {
                        moved += if target.is_ref {
                            update_ref.execute(params![
                                ptr.as_slice(),
                                ENCODING_PACKED,
                                new_pack_id,
                                target.cursor,
                                target.old_ptr.as_slice(),
                            ])?
                        } else {
                            update_rec.execute(params![
                                ptr.as_slice(),
                                ENCODING_PACKED,
                                new_pack_id,
                                target.cursor,
                                target.old_ptr.as_slice(),
                            ])?
                        };
                    }
                }
                if moved == 0 {
                    tx.prepare_cached(
                        "DELETE FROM content_packs WHERE id = ?1 AND owned_by_apps = 1",
                    )?
                    .execute([new_pack_id])?;
                } else if moved.saturating_mul(2) < total {
                    tx.prepare_cached(
                        "INSERT OR IGNORE INTO application_pack_gc_candidates(pack_id) VALUES (?1)",
                    )?
                    .execute([new_pack_id])?;
                }
            }
            PreparedAppPayload::Inline(items) => {
                let mut update_ref = tx.prepare_cached(
                    "UPDATE application_intents
                     SET reference_json = ?1, reference_encoding = ?2, reference_pack_id = NULL
                     WHERE cursor = ?3 AND reference_encoding = 4 AND reference_json = ?4",
                )?;
                let mut update_rec = tx.prepare_cached(
                    "UPDATE application_intents
                     SET recovery_json = ?1, recovery_encoding = ?2, recovery_pack_id = NULL
                     WHERE cursor = ?3 AND recovery_encoding = 4 AND recovery_json = ?4",
                )?;
                for (target, (bytes, enc)) in prepared.intent_targets.into_iter().zip(items) {
                    if target.is_ref {
                        update_ref.execute(params![
                            bytes,
                            enc,
                            target.cursor,
                            target.old_ptr.as_slice()
                        ])?;
                    } else {
                        update_rec.execute(params![
                            bytes,
                            enc,
                            target.cursor,
                            target.old_ptr.as_slice()
                        ])?;
                    }
                }
            }
        }
    }

    // Re-verify dense candidates inside the SAME write transaction via indexed pack_id
    // lookups before dequeuing, so a concurrent prune dropping a pack below dense cannot
    // lose its GC candidate entry.
    let mut cleared_dense = 0usize;
    if !prepared.dense_packs.is_empty() {
        let mut pack_logical = tx.prepare_cached(
            "SELECT logical_bytes FROM content_packs WHERE id = ?1 AND owned_by_apps = 1",
        )?;
        let mut clear_dense =
            tx.prepare_cached("DELETE FROM application_pack_gc_candidates WHERE pack_id = ?1")?;
        for &pack_id in &prepared.dense_packs {
            let Some(lb) = pack_logical
                .query_row([pack_id], |r| r.get::<_, i64>(0))
                .optional()?
            else {
                cleared_dense += clear_dense.execute([pack_id])?;
                continue;
            };
            let logical = usize::try_from(lb.max(0)).unwrap_or(0);
            let live = measure_pack_live_bytes(&tx, pack_id)?;
            if live > 0 && (logical == 0 || live.saturating_mul(2) >= logical) {
                cleared_dense += clear_dense.execute([pack_id])?;
            }
        }
    }
    tx.commit().map_err(StoreError::CommitUnknown)?;

    let mut reap_ids = prepared.empty_packs;
    reap_ids.extend(prepared.sparse_packs);
    Ok(AppPackGcApplyReport {
        reap_ids,
        cleared_dense,
    })
}

/// Phase 4 (After wait_reader_barrier()): re-verify zero remaining references to each
/// candidate pack via O(log N) indexed pack_id EXISTS probes (zero full-table scans
/// inside BEGIN IMMEDIATE) and delete empty owned_by_apps = 1 packs atomically.
pub(crate) fn delete_reaped_app_packs_tx(
    conn: &mut Connection,
    pack_ids: &[i64],
) -> Result<usize, StoreError> {
    if pack_ids.is_empty() {
        return Ok(0);
    }
    let candidates: BTreeSet<i64> = pack_ids.iter().copied().collect();
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let mut deleted = 0usize;
    {
        let mut check_live = tx.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM application_operations WHERE request_pack_id = ?1)
                 OR EXISTS(SELECT 1 FROM application_intents WHERE reference_pack_id = ?1)
                 OR EXISTS(SELECT 1 FROM application_intents WHERE recovery_pack_id = ?1)",
        )?;
        let mut del_pack = tx.prepare_cached(
            "DELETE FROM content_packs
             WHERE id = ?1 AND owned_by_apps = 1
               AND NOT EXISTS(SELECT 1 FROM contents c WHERE c.pack_id = ?1)",
        )?;
        let mut clear_cand =
            tx.prepare_cached("DELETE FROM application_pack_gc_candidates WHERE pack_id = ?1")?;
        for &pack_id in &candidates {
            let still_live: bool = check_live.query_row([pack_id], |r| r.get(0))?;
            if !still_live {
                deleted += del_pack.execute([pack_id])?;
                clear_cand.execute([pack_id])?;
            }
        }
    }
    tx.commit().map_err(StoreError::CommitUnknown)?;
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ROOT_MIGRATIONS;

    #[test]
    fn release_superseded_trigger_and_pack_gc_queries_use_indexes_with_zero_scans() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("eqp.sqlite");
        let conn = Connection::open(&db_path).unwrap();
        crate::migration::run(&conn, ROOT_MIGRATIONS).unwrap();
        conn.execute_batch(
            "CREATE TABLE agent_operation_pins (
                 run TEXT NOT NULL,
                 tool TEXT NOT NULL,
                 reference_json TEXT NOT NULL,
                 PRIMARY KEY (run, tool)
             );
             CREATE INDEX agent_operation_pins_key
             ON agent_operation_pins(
                 json_extract(reference_json, '$.source.deployment'),
                 json_extract(reference_json, '$.namespace'),
                 json_extract(reference_json, '$.operation')
             );
             CREATE TABLE agent_archive_operation_pins (
                 namespace_id INTEGER NOT NULL,
                 deployment TEXT NOT NULL,
                 namespace TEXT NOT NULL,
                 operation TEXT NOT NULL,
                 PRIMARY KEY (namespace_id, deployment, namespace, operation)
             );
             CREATE INDEX agent_archive_operation_pins_key
             ON agent_archive_operation_pins(deployment, namespace, operation);",
        )
        .unwrap();

        let explain = |sql: &str, p: &[&dyn rusqlite::ToSql]| -> String {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(p, |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .join(
                    "
",
                )
        };

        let cold_start = explain(
            "SELECT source_revision FROM application_operations
             WHERE deployment=?1 AND source_revision<?2
               AND (json_extract(outcome_json,'$.kind') NOT IN ('returned','not_executed')
                    OR json_extract(cleanup_json,'$.kind')<>'confirmed')
             UNION
             SELECT source_revision FROM application_intents
             WHERE deployment=?1 AND source_revision<?2
               AND settled_at IS NULL",
            &[&"dep-1", &10i64],
        );
        assert!(
            cold_start.contains("application_operations_open"),
            "{cold_start}"
        );
        assert!(
            cold_start.contains("application_intents_unsettled"),
            "{cold_start}"
        );
        assert!(
            !cold_start.contains("SCAN application_operations"),
            "{cold_start}"
        );
        assert!(
            !cold_start.contains("SCAN application_intents"),
            "{cold_start}"
        );

        let trigger = explain(
            "UPDATE application_intents SET settled_at = 1
             WHERE target_deployment = ?1 AND namespace = ?2 AND operation = ?3 AND settled_at IS NULL",
            &[&"dep-1", &r#"["ns-a"]"#, &"op-1"],
        );
        assert!(
            trigger.contains("application_intents_unsettled_key"),
            "{trigger}"
        );
        assert!(!trigger.contains("SCAN application_intents"), "{trigger}");

        let pack_check = explain(
            "SELECT EXISTS(SELECT 1 FROM application_operations WHERE request_pack_id = ?1)
                 OR EXISTS(SELECT 1 FROM application_intents WHERE reference_pack_id = ?1)
                 OR EXISTS(SELECT 1 FROM application_intents WHERE recovery_pack_id = ?1)",
            &[&1i64],
        );
        assert!(
            pack_check.contains("application_operations_request_pack"),
            "{pack_check}"
        );
        assert!(
            pack_check.contains("application_intents_reference_pack"),
            "{pack_check}"
        );
        assert!(
            pack_check.contains("application_intents_recovery_pack"),
            "{pack_check}"
        );
        assert!(
            !pack_check.contains("SCAN application_operations"),
            "{pack_check}"
        );
        assert!(
            !pack_check.contains("SCAN application_intents"),
            "{pack_check}"
        );

        let hot_pin = explain(
            "SELECT EXISTS(
                 SELECT 1 FROM agent_operation_pins
                 WHERE json_extract(reference_json, '$.source.deployment') = ?1
                   AND json_extract(reference_json, '$.namespace') = ?2
                   AND json_extract(reference_json, '$.operation') = ?3
             )",
            &[&"dep-1", &r#"["ns-a"]"#, &"op-1"],
        );
        assert!(hot_pin.contains("agent_operation_pins_key"), "{hot_pin}");
        assert!(!hot_pin.contains("SCAN agent_operation_pins"), "{hot_pin}");

        let cold_pin = explain(
            "SELECT EXISTS(
                 SELECT 1 FROM agent_archive_operation_pins
                 WHERE deployment = ?1 AND namespace = ?2 AND operation = ?3
             )",
            &[&"dep-1", &r#"["ns-a"]"#, &"op-1"],
        );
        assert!(
            cold_pin.contains("agent_archive_operation_pins_key"),
            "{cold_pin}"
        );
        assert!(
            !cold_pin.contains("SCAN agent_archive_operation_pins"),
            "{cold_pin}"
        );
    }

    #[test]
    fn v132_preserves_all_terminal_ops_for_7d_window_and_isolates_namespaces() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("v132_window.sqlite");
        let mut conn = Connection::open(&db_path).unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        let split = ROOT_MIGRATIONS.partition_point(|m| m.version < 132);
        crate::migration::run(&conn, &ROOT_MIGRATIONS[..split]).unwrap();
        crate::content::register_sql_functions(&conn).unwrap();

        conn.execute_batch(
            "INSERT INTO application_operation_contracts(digest, contract_json, contract_encoding)
             VALUES ('d1', CAST('{}' AS BLOB), 0);
             INSERT INTO session_control(id, fingerprint, revision, created_at, updated_at, archived, configuration)
             VALUES ('s1', 'fp', 1, 1, 1, 0, '{}');",
        )
        .unwrap();

        let tx = conn.transaction().unwrap();
        for i in 0..2100usize {
            let op_id = format!("op-{i}");
            let ref_json = format!(
                r#"{{"source":{{"deployment":"dep","revision":1}},"namespace":["ns-a"],"operation":"{op_id}"}}"#
            );
            tx.execute(
                r#"INSERT INTO application_operations(
                     deployment, namespace, operation, source_revision,
                     request_json, request_encoding, outcome_content_id,
                     outcome_json, cleanup_json, contract_digest
                 ) VALUES ('dep', '["ns-a"]', ?1, 1, CAST('{}' AS BLOB), 0, NULL,
                           '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1')"#,
                [&op_id],
            )
            .unwrap();
            tx.execute(
                r#"INSERT INTO application_intents(
                     deployment, consumer, operation, source_revision,
                     reference_json, reference_encoding, recovery_json, recovery_encoding
                 ) VALUES ('dep', '["c-a"]', ?1, 1, CAST(?2 AS BLOB), 0, X'6e756c6c', 0)"#,
                params![op_id, ref_json],
            )
            .unwrap();
        }
        tx.execute(
            r#"INSERT INTO application_operations(
                 deployment, namespace, operation, source_revision,
                 request_json, request_encoding, outcome_content_id,
                 outcome_json, cleanup_json, contract_digest
             ) VALUES
             ('dep', '["ns-a"]', 'shared-op', 1, CAST('{}' AS BLOB), 0, NULL,
              '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1'),
             ('dep', '["ns-b"]', 'shared-op', 1, CAST('{}' AS BLOB), 0, NULL,
              '{"kind":"unresolved"}', '{"kind":"unconfirmed"}', 'd1')"#,
            [],
        )
        .unwrap();
        tx.execute(
            r#"INSERT INTO application_intents(
                 deployment, consumer, operation, source_revision,
                 reference_json, reference_encoding, recovery_json, recovery_encoding
             ) VALUES
             ('dep', '["c-a"]', 'shared-op', 1,
              CAST('{"source":{"deployment":"dep","revision":1},"namespace":["ns-a"],"operation":"shared-op"}' AS BLOB),
              0, X'6e756c6c', 0),
             ('dep', '["c-b"]', 'shared-op', 1,
              CAST('{"source":{"deployment":"dep","revision":1},"namespace":["ns-b"],"operation":"shared-op"}' AS BLOB),
              0, X'6e756c6c', 0)"#,
            [],
        )
        .unwrap();

        let now_ms = now_millis().unwrap() as i64;
        let old_ts = now_ms - (SHELL_RUN_RETENTION_MS as i64) - 60_000;
        let recent_ts = now_ms - 60_000;
        tx.execute(
            "INSERT INTO shell_runs(session_id, id, started_at, active, record_json) VALUES
             ('s1', 'old-settled', ?1, 0, ?2),
             ('s1', 'old-orphaned', ?1, 0, ?3),
             ('s1', 'recent-settled', ?4, 0, ?5)",
            params![
                old_ts,
                format!(
                    r#"{{"sessionId":"s1","id":"old-settled","startedAt":{old_ts},"state":{{"kind":"settled","outcome":{{"kind":"exited"}}}}}}"#
                ),
                format!(
                    r#"{{"sessionId":"s1","id":"old-orphaned","startedAt":{old_ts},"state":{{"kind":"settled","outcome":{{"kind":"orphaned"}}}}}}"#
                ),
                recent_ts,
                format!(
                    r#"{{"sessionId":"s1","id":"recent-settled","startedAt":{recent_ts},"state":{{"kind":"settled","outcome":{{"kind":"exited"}}}}}}"#
                ),
            ],
        )
        .unwrap();
        tx.commit().unwrap();

        crate::migration::run(&conn, ROOT_MIGRATIONS).unwrap();

        let op_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM application_operations", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(op_count, 2102);

        let settled_a: Option<i64> = conn
            .query_row(
                r#"SELECT settled_at FROM application_intents WHERE consumer = '["c-a"]' AND operation = 'shared-op'"#,
                [],
                |r| r.get(0),
            )
            .unwrap();
        let settled_b: Option<i64> = conn
            .query_row(
                r#"SELECT settled_at FROM application_intents WHERE consumer = '["c-b"]' AND operation = 'shared-op'"#,
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(settled_a.is_some());
        assert!(settled_b.is_none());

        // Live trigger namespace isolation (current write shape with target_deployment + namespace).
        conn.execute(
            r#"INSERT INTO application_intents(
                 deployment, consumer, target_deployment, namespace, operation, source_revision,
                 reference_json, reference_encoding, recovery_json, recovery_encoding
             ) VALUES
             ('dep', '["c-a"]', 'dep', '["ns-a"]', 'live-shared', 1,
              CAST('{"source":{"deployment":"dep","revision":1},"namespace":["ns-a"],"operation":"live-shared"}' AS BLOB),
              0, X'6e756c6c', 0),
             ('dep', '["c-b"]', 'dep', '["ns-b"]', 'live-shared', 1,
              CAST('{"source":{"deployment":"dep","revision":1},"namespace":["ns-b"],"operation":"live-shared"}' AS BLOB),
              0, X'6e756c6c', 0)"#,
            [],
        )
        .unwrap();
        conn.execute(
            r#"INSERT INTO application_operations(
                 deployment, namespace, operation, source_revision,
                 request_json, request_encoding, outcome_content_id,
                 outcome_json, cleanup_json, contract_digest
             ) VALUES ('dep', '["ns-a"]', 'live-shared', 1, CAST('{}' AS BLOB), 0, NULL,
                       '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1')"#,
            [],
        )
        .unwrap();
        let live_a: Option<i64> = conn
            .query_row(
                r#"SELECT settled_at FROM application_intents WHERE consumer = '["c-a"]' AND operation = 'live-shared'"#,
                [],
                |r| r.get(0),
            )
            .unwrap();
        let live_b: Option<i64> = conn
            .query_row(
                r#"SELECT settled_at FROM application_intents WHERE consumer = '["c-b"]' AND operation = 'live-shared'"#,
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(live_a.is_some());
        assert!(live_b.is_none());

        let shells: Vec<String> = conn
            .prepare("SELECT id FROM shell_runs ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(shells, vec!["old-orphaned", "recent-settled"]);
    }

    #[test]
    fn durable_app_pack_gc_concurrent_replay_zero_orphans_and_dense_race_protection() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("app_pack_gc_races.sqlite");
        let mut conn = Connection::open(&db_path).unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        crate::migration::run(&conn, ROOT_MIGRATIONS).unwrap();
        crate::content::register_sql_functions(&conn).unwrap();

        conn.execute_batch(
            "CREATE TABLE agent_archive_operation_pins (
                 namespace_id INTEGER NOT NULL,
                 deployment TEXT NOT NULL,
                 namespace TEXT NOT NULL,
                 operation TEXT NOT NULL,
                 PRIMARY KEY (namespace_id, deployment, namespace, operation)
             );
             CREATE INDEX agent_archive_operation_pins_key
             ON agent_archive_operation_pins(deployment, namespace, operation);
             INSERT INTO application_operation_contracts(digest, contract_json, contract_encoding)
             VALUES ('d1', CAST('{}' AS BLOB), 0);",
        )
        .unwrap();

        // Pack 1 (sparse with 20 surviving pinned ops + 20 intents -> triggers Packed repack >=16!)
        // Insert 100 entries in one pack: 20 pinned ops + 20 pinned intents = 40/100 (40% < 50% -> sparse).
        let mut raw_buf = Vec::new();
        let mut slices = Vec::new();
        for i in 0..100usize {
            let s = format!(r#"{{"op":"op-{i}","pad":"{}"}}"#, "x".repeat(256));
            let start = raw_buf.len();
            raw_buf.extend_from_slice(s.as_bytes());
            slices.push((start, s.len()));
        }
        let comp = compress_pack_level(&raw_buf).unwrap();
        let ptrs = insert_app_pack(&conn, raw_buf.len(), &comp, &slices).unwrap();
        let sparse_pack_id = PackPointer::decode(&ptrs[0]).unwrap().pack_id;

        // Pack 2 (initially dense: 4 ops in pack, 3 surviving -> 75% live).
        let mut dense_buf = Vec::new();
        let mut dense_slices = Vec::new();
        for i in 0..4usize {
            let s = format!(r#"{{"dense":"d-{i}","pad":"{}"}}"#, "y".repeat(256));
            let start = dense_buf.len();
            dense_buf.extend_from_slice(s.as_bytes());
            dense_slices.push((start, s.len()));
        }
        let dense_comp = compress_pack_level(&dense_buf).unwrap();
        let dense_ptrs =
            insert_app_pack(&conn, dense_buf.len(), &dense_comp, &dense_slices).unwrap();
        let dense_pack_id = PackPointer::decode(&dense_ptrs[0]).unwrap().pack_id;

        // Unrelated owned_by_apps = 1 pack (must never be touched).
        conn.execute(
            "INSERT INTO content_packs(logical_bytes, payload, owned_by_apps) VALUES (64, ?1, 1)",
            [comp.as_slice()],
        )
        .unwrap();
        let unrelated_pack_id = conn.last_insert_rowid();

        let tx = conn.transaction().unwrap();
        for (i, ptr) in ptrs.iter().enumerate() {
            let op_id = format!("op-{i}");
            tx.execute(
                r#"INSERT INTO application_intents(
                     deployment, consumer, target_deployment, namespace, operation, source_revision,
                     reference_json, reference_encoding, reference_pack_id, recovery_json, recovery_encoding
                 ) VALUES ('dep', '["c"]', 'dep', '["ns"]', ?1, 1, ?2, 4, ?3, X'6e756c6c', 0)"#,
                params![op_id, ptr.as_slice(), sparse_pack_id],
            )
            .unwrap();
            tx.execute(
                r#"INSERT INTO application_operations(
                     deployment, namespace, operation, source_revision,
                     request_json, request_encoding, request_pack_id, outcome_content_id,
                     outcome_json, cleanup_json, contract_digest
                 ) VALUES ('dep', '["ns"]', ?1, 1, ?2, 4, ?3, NULL,
                           '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1')"#,
                params![op_id, ptr.as_slice(), sparse_pack_id],
            )
            .unwrap();
            if i < 20 {
                tx.execute(
                    r#"INSERT INTO agent_archive_operation_pins(namespace_id, deployment, namespace, operation)
                     VALUES (1, 'dep', '["ns"]', ?1)"#,
                    [&op_id],
                )
                .unwrap();
            }
        }
        for (i, ptr) in dense_ptrs.iter().enumerate() {
            let op_id = format!("dense-op-{i}");
            tx.execute(
                r#"INSERT INTO application_operations(
                     deployment, namespace, operation, source_revision,
                     request_json, request_encoding, request_pack_id, outcome_content_id,
                     outcome_json, cleanup_json, contract_digest
                 ) VALUES ('dep', '["ns"]', ?1, 1, ?2, 4, ?3, NULL,
                           '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1')"#,
                params![op_id, ptr.as_slice(), dense_pack_id],
            )
            .unwrap();
            if i < 3 {
                tx.execute(
                    r#"INSERT INTO agent_archive_operation_pins(namespace_id, deployment, namespace, operation)
                     VALUES (1, 'dep', '["ns"]', ?1)"#,
                    [&op_id],
                )
                .unwrap();
            }
        }
        tx.commit().unwrap();

        let settled_at: i64 = conn
            .query_row(
                "SELECT settled_at FROM application_operations WHERE operation = 'op-20'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let future_ms = (settled_at as u64) + OPERATION_RETENTION_MS + 1_000;

        // Prune 80 unpinned ops from sparse_pack + 1 unpinned op from dense_pack.
        let report = prune_expired_lifecycle_batch(
            &mut conn,
            future_ms,
            128,
            LifecyclePruneCursor::default(),
        )
        .unwrap();
        assert_eq!(report.deleted_operations, 81);
        assert_eq!(report.deleted_intents, 80);
        assert_eq!(report.queued_app_packs, 2);

        // Simulate TWO concurrent GC tasks taking identical snapshots BEFORE either commits!
        let plan_a = fetch_app_pack_gc_plan(&conn).unwrap().unwrap();
        let plan_b = fetch_app_pack_gc_plan(&conn).unwrap().unwrap();
        assert_eq!(plan_a.sparse_packs, vec![sparse_pack_id]);
        assert_eq!(plan_a.dense_packs, vec![dense_pack_id]);
        let prep_a = build_app_pack_gc_writes(plan_a).unwrap();
        let prep_b = build_app_pack_gc_writes(plan_b).unwrap();

        // Meanwhile, BEFORE prep_a commits, concurrently delete all remaining dense_pack rows
        // (simulating a concurrent prune dropping dense_pack from 75% to 0% live)!
        conn.execute(
            "DELETE FROM application_operations WHERE request_pack_id = ?1",
            [dense_pack_id],
        )
        .unwrap();

        // Task A commits: repacks sparse_pack (20 ops + 20 intents -> 2 new packs),
        // AND must REFUSE to dequeue dense_pack because its live bytes dropped to 0!
        let apply_a = apply_app_pack_gc_repack(&mut conn, prep_a).unwrap();
        assert_eq!(apply_a.reap_ids, vec![sparse_pack_id]);
        assert_eq!(
            apply_a.cleared_dense, 0,
            "dense pack turned empty must NOT be dequeued"
        );
        let dense_still_queued: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM application_pack_gc_candidates WHERE pack_id = ?1)",
                [dense_pack_id],
                |r| r.get(0),
            )
            .unwrap();
        assert!(dense_still_queued);

        // Task B commits the stale duplicate snapshot: 0 CAS rows match -> MUST NOT leak any
        // orphan owned_by_apps = 1 pack!
        let packs_before_b: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM content_packs WHERE owned_by_apps = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let _apply_b = apply_app_pack_gc_repack(&mut conn, prep_b).unwrap();
        let packs_after_b: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM content_packs WHERE owned_by_apps = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            packs_after_b, packs_before_b,
            "duplicate concurrent GC replay must commit ZERO orphan owned_by_apps=1 packs"
        );

        // Reap sparse_pack after barrier; then next GC pass reaps the now-empty dense_pack!
        let deleted_sparse = delete_reaped_app_packs_tx(&mut conn, &apply_a.reap_ids).unwrap();
        assert_eq!(deleted_sparse, 1);

        let plan_next = fetch_app_pack_gc_plan(&conn)
            .unwrap()
            .expect("previously-dense pack turned empty must be picked up on next GC pass");
        assert_eq!(plan_next.empty_packs, vec![dense_pack_id]);
        let prep_next = build_app_pack_gc_writes(plan_next).unwrap();
        let apply_next = apply_app_pack_gc_repack(&mut conn, prep_next).unwrap();
        let deleted_dense = delete_reaped_app_packs_tx(&mut conn, &apply_next.reap_ids).unwrap();
        assert_eq!(deleted_dense, 1);

        // Surviving pinned op-0 is intact and readable; unrelated pack untouched; queue empty.
        let (req_bytes, req_enc): (Vec<u8>, i64) = conn
            .query_row(
                "SELECT request_json, request_encoding FROM application_operations WHERE operation = 'op-0'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let decoded = crate::content::decode_inline_text_with_conn(
            &conn,
            rusqlite::types::ValueRef::Blob(&req_bytes),
            req_enc,
        )
        .unwrap();
        assert!(decoded.contains(r#""op":"op-0""#));
        let unrelated_exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM content_packs WHERE id = ?1)",
                [unrelated_pack_id],
                |r| r.get(0),
            )
            .unwrap();
        assert!(unrelated_exists);
        let remaining_candidates: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM application_pack_gc_candidates",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(remaining_candidates, 0);
    }

    #[test]
    fn prune_advances_monotonically_past_large_pinned_prefix_with_bounded_inspection() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("pinned_prefix.sqlite");
        let mut conn = Connection::open(&db_path).unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        crate::migration::run(&conn, ROOT_MIGRATIONS).unwrap();
        conn.execute_batch(
            "CREATE TABLE agent_archive_operation_pins (
                 namespace_id INTEGER NOT NULL,
                 deployment TEXT NOT NULL,
                 namespace TEXT NOT NULL,
                 operation TEXT NOT NULL,
                 PRIMARY KEY (namespace_id, deployment, namespace, operation)
             );
             CREATE INDEX agent_archive_operation_pins_key
             ON agent_archive_operation_pins(deployment, namespace, operation);
             INSERT INTO application_operation_contracts(digest, contract_json, contract_encoding)
             VALUES ('d1', CAST('{}' AS BLOB), 0);",
        )
        .unwrap();

        let expired_ts = 1_000i64;
        let now_ms = (expired_ts as u64) + OPERATION_RETENTION_MS + 60_000;
        let pinned_count = LIFECYCLE_MAX_INSPECT_PER_BATCH + 500;
        {
            let tx = conn.transaction().unwrap();
            for i in 0..pinned_count {
                let op = format!("pinned-{i:05}");
                tx.execute(
                    r#"INSERT INTO application_operations(
                         deployment, namespace, operation, source_revision,
                         request_json, request_encoding, outcome_content_id,
                         outcome_json, cleanup_json, contract_digest, settled_at
                     ) VALUES ('dep', '["ns"]', ?1, 1, CAST('{}' AS BLOB), 0, NULL,
                               '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1', ?2)"#,
                    params![&op, expired_ts],
                )
                .unwrap();
                tx.execute(
                    r#"INSERT INTO agent_archive_operation_pins(namespace_id, deployment, namespace, operation)
                     VALUES (1, 'dep', '["ns"]', ?1)"#,
                    [&op],
                )
                .unwrap();
            }
            // Insert 10 expired unpinned operations AFTER the pinned prefix.
            for i in 0..10usize {
                let op = format!("unpinned-{i}");
                tx.execute(
                    r#"INSERT INTO application_operations(
                         deployment, namespace, operation, source_revision,
                         request_json, request_encoding, outcome_content_id,
                         outcome_json, cleanup_json, contract_digest, settled_at
                     ) VALUES ('dep', '["ns"]', ?1, 1, CAST('{}' AS BLOB), 0, NULL,
                               '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1', ?2)"#,
                    params![&op, expired_ts + 1],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }

        // Batch 1 hits the bounded inspection cap inside the pinned prefix:
        // must NOT scan all rows, must report has_more=true, and advance cursor.
        let r1 =
            prune_expired_lifecycle_batch(&mut conn, now_ms, 64, LifecyclePruneCursor::default())
                .unwrap();
        assert_eq!(r1.deleted_operations, 0);
        assert_eq!(r1.inspected_operations, LIFECYCLE_MAX_INSPECT_PER_BATCH);
        assert!(r1.has_more);
        assert!(matches!(r1.next_cursor.op, KeysetCursor::After(_, _)));

        // Batch 2 resumes monotonically from cursor, crosses the remaining 500 pinned
        // rows, deletes all 10 unpinned rows, and resets cursor back to Start.
        let r2 = prune_expired_lifecycle_batch(&mut conn, now_ms, 64, r1.next_cursor).unwrap();
        assert_eq!(r2.deleted_operations, 10);
        assert_eq!(r2.inspected_operations, 510);
        assert!(!r2.has_more);
        assert_eq!(r2.next_cursor, LifecyclePruneCursor::default());

        let remaining: i64 = conn
            .query_row("SELECT COUNT(*) FROM application_operations", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(remaining as usize, pinned_count);
    }

    #[test]
    fn app_pack_gc_rejects_corrupted_pack_tag_instead_of_resigning() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("corrupt_pack.sqlite");
        let conn = Connection::open(&db_path).unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        crate::migration::run(&conn, ROOT_MIGRATIONS).unwrap();
        conn.execute(
            "INSERT INTO application_operation_contracts(digest, contract_json, contract_encoding)
             VALUES ('d1', CAST('{}' AS BLOB), 0)",
            [],
        )
        .unwrap();

        let mut raw_buf = Vec::new();
        let mut slices = Vec::new();
        for i in 0..4usize {
            let s = format!(r#"{{"op":"op-{i}","pad":"{}"}}"#, "k".repeat(256));
            let off = raw_buf.len();
            raw_buf.extend_from_slice(s.as_bytes());
            slices.push((off, s.len()));
        }
        let comp = compress_pack_level(&raw_buf).unwrap();
        let ptrs = insert_app_pack(&conn, raw_buf.len(), &comp, &slices).unwrap();
        let pack_id = PackPointer::decode(&ptrs[0]).unwrap().pack_id;

        // Only 1 surviving op (<50% live -> sparse), plus queue candidate.
        conn.execute(
            r#"INSERT INTO application_operations(
                 deployment, namespace, operation, source_revision,
                 request_json, request_encoding, request_pack_id, outcome_content_id,
                 outcome_json, cleanup_json, contract_digest
             ) VALUES ('dep', '["ns"]', 'op-0', 1, ?1, 4, ?2, NULL,
                       '{"kind":"unresolved"}', '{"kind":"unconfirmed"}', 'd1')"#,
            params![ptrs[0].as_slice(), pack_id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO application_pack_gc_candidates(pack_id) VALUES (?1)",
            [pack_id],
        )
        .unwrap();

        // Corrupt the stored pack payload (replace with valid zstd of DIFFERENT bytes -> tag mismatch!).
        let tampered = compress_pack_level(&vec![b'Z'; raw_buf.len()]).unwrap();
        conn.execute(
            "UPDATE content_packs SET payload = ?1 WHERE id = ?2",
            params![tampered.as_slice(), pack_id],
        )
        .unwrap();

        let plan = fetch_app_pack_gc_plan(&conn).unwrap().unwrap();
        let err = build_app_pack_gc_writes(plan)
            .err()
            .expect("corrupted pack payload must be rejected by decompress_pack tag check");
        assert!(
            err.to_string().contains("tag mismatch"),
            "unexpected error: {err}"
        );
    }
}
