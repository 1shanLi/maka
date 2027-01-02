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

//! Root reclaims content nominated by committed domain releases, recompresses
//! legacy raw `contents` rows in bounded batches outside the write lock, and
//! compacts the resulting free pages back to the OS.

use super::EventLog;
use crate::content::{
    RECOMPRESS_DEFAULT_BATCH_BYTES, RecompressCandidates, apply_recompressed_batch,
    compress_candidates, compress_oversized_candidate, fetch_recompress_candidates,
    packs::{
        PACK_BACKLOG_PROBE_MAX_ROWS, PACK_MIN_LOGICAL_BACKGROUND, PACK_MIN_ROWS_BACKGROUND,
        PackBacklogEstimate, PackCandidates, apply_pack, build_pack, delete_orphan_pack_ids,
        fetch_pack_candidates, list_orphan_pack_ids, probe_pack_backlog_high_water,
    },
};
use std::time::Duration;
use tokio::{sync::oneshot, time::Instant};
use tokio_util::sync::CancellationToken;

const PENDING_RELEASE_BATCH_LIMIT: usize = 512;
const LIFECYCLE_PRUNE_BATCH_LIMIT: usize = 512;
const LIFECYCLE_PRUNE_INTERVAL: Duration = Duration::from_secs(10 * 60);
const BACKGROUND_COALESCE_WINDOW: Duration = Duration::from_millis(250);
const BACKGROUND_BUSY_RETRY_DELAY: Duration = Duration::from_millis(250);
const BACKGROUND_MAX_DEFER_WINDOW: Duration = Duration::from_secs(2);
const PACK_BACKLOG_HIGH_WATER_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy)]
struct MaintenancePolicy {
    coalesce_window: Duration,
    busy_retry_delay: Duration,
    max_defer_window: Duration,
    pack_backlog_high_water_bytes: usize,
    lifecycle_prune_interval: Duration,
}

impl Default for MaintenancePolicy {
    fn default() -> Self {
        Self {
            coalesce_window: BACKGROUND_COALESCE_WINDOW,
            busy_retry_delay: BACKGROUND_BUSY_RETRY_DELAY,
            max_defer_window: BACKGROUND_MAX_DEFER_WINDOW,
            pack_backlog_high_water_bytes: PACK_BACKLOG_HIGH_WATER_BYTES,
            lifecycle_prune_interval: LIFECYCLE_PRUNE_INTERVAL,
        }
    }
}

pub(super) async fn maintain(
    log: &EventLog,
    compact_lock: &tokio::sync::Mutex<()>,
    ready: oneshot::Receiver<()>,
    stop: CancellationToken,
) {
    tokio::select! {
        biased;
        () = stop.cancelled() => {},
        () = async {
            if ready.await.is_ok() {
                collect_with_policy(
                    log,
                    compact_lock,
                    &stop,
                    MaintenancePolicy::default(),
                    PACK_BACKLOG_PROBE_MAX_ROWS,
                    run_incremental_vacuum,
                )
                .await;
            }
        } => {},
    }
    // Dropping a pending collector only cancels its observer. Already accepted
    // SQL jobs still drain on their original actors before Root releases authority.
}

struct BackgroundState {
    pending: bool,
    first_deferred_at: Option<Instant>,
    next_background_at: Option<Instant>,
    next_high_water_check_at: Option<Instant>,
    next_lifecycle_prune_at: Option<Instant>,
    lifecycle_prune_due: bool,
    lifecycle_prune_cursor: crate::applications::lifecycle::LifecyclePruneCursor,
    try_vacuum: bool,
    backlog: PackBacklogEstimate,
}

impl BackgroundState {
    fn startup() -> Self {
        Self {
            pending: true,
            first_deferred_at: None,
            next_background_at: None,
            next_high_water_check_at: None,
            next_lifecycle_prune_at: None,
            lifecycle_prune_due: true,
            lifecycle_prune_cursor: Default::default(),
            try_vacuum: true,
            backlog: PackBacklogEstimate::default(),
        }
    }

    fn schedule_coalesced(&mut self, policy: MaintenancePolicy) {
        let now = Instant::now();
        let start = *self.first_deferred_at.get_or_insert(now);
        self.pending = true;
        self.next_background_at =
            Some((now + policy.coalesce_window).min(start + policy.max_defer_window));
        // Keep high-water probing on its own cadence so continuous notifications cannot
        // push high-water detection all the way out to `max_defer_window`.
        self.next_high_water_check_at
            .get_or_insert(now + policy.busy_retry_delay);
    }

    fn defer_within_cap(&mut self, now: Instant, policy: MaintenancePolicy) {
        let start = *self.first_deferred_at.get_or_insert(now);
        let cap = start + policy.max_defer_window;
        self.next_background_at = Some((now + policy.busy_retry_delay).min(cap));
        self.next_high_water_check_at = Some(now + policy.busy_retry_delay);
    }

    fn pace_after_high_water_pack(&mut self, policy: MaintenancePolicy) {
        let after = Instant::now();
        let start = *self.first_deferred_at.get_or_insert(after);
        let cap = start + policy.max_defer_window;
        self.next_background_at = Some(
            self.next_background_at
                .unwrap_or(after + policy.busy_retry_delay)
                .max(after + policy.busy_retry_delay)
                .min(cap),
        );
        self.next_high_water_check_at = Some(after + policy.busy_retry_delay);
    }

    fn pace_after_busy_step(&mut self, policy: MaintenancePolicy) {
        let after = Instant::now();
        self.first_deferred_at = Some(after);
        self.next_background_at = Some(after + policy.busy_retry_delay);
        self.next_high_water_check_at = Some(after + policy.busy_retry_delay);
    }

    fn continue_immediately_while_idle(&mut self) {
        self.first_deferred_at = None;
        self.next_background_at = None;
        self.next_high_water_check_at = None;
    }

    fn clear_after_done(&mut self) {
        self.pending = false;
        self.first_deferred_at = None;
        self.next_background_at = None;
        self.next_high_water_check_at = None;
        self.backlog.reset();
    }

    fn fail(&mut self, error: crate::StoreError, policy: MaintenancePolicy) {
        // A later release or reopen resumes the durable work; push the periodic
        // lifecycle wake out by lifecycle_prune_interval so persistent failures
        // never busy-spin on an already-expired deadline.
        eprintln!("Root material compaction failed: {error}");
        self.pending = false;
        self.first_deferred_at = None;
        self.next_background_at = None;
        self.next_high_water_check_at = None;
        self.lifecycle_prune_due = false;
        self.lifecycle_prune_cursor = Default::default();
        self.next_lifecycle_prune_at = Some(Instant::now() + policy.lifecycle_prune_interval);
        self.backlog.reset();
    }

    fn next_wake_at(&self) -> Option<Instant> {
        if self.pending {
            let background_at = self.next_background_at?;
            Some(match self.next_high_water_check_at {
                Some(hw_at) => background_at.min(hw_at),
                None => background_at,
            })
        } else {
            self.next_lifecycle_prune_at
        }
    }
}

async fn collect_with_policy<V>(
    log: &EventLog,
    compact_lock: &tokio::sync::Mutex<()>,
    stop: &CancellationToken,
    policy: MaintenancePolicy,
    backlog_probe_max_rows: usize,
    vacuum: V,
) where
    V: Fn(&mut rusqlite::Connection) -> Result<VacuumOutcome, crate::StoreError>
        + Copy
        + Send
        + 'static,
{
    let mut releases = log.commits.subscribe_material_releases();
    let mut urgent_pending = true;
    let mut bg = BackgroundState::startup();

    loop {
        if stop.is_cancelled() {
            return;
        }

        let new_release = releases.has_changed().unwrap_or(false);
        if urgent_pending || new_release {
            releases.borrow_and_update();
            urgent_pending = false;
            if new_release {
                bg.schedule_coalesced(policy);
            }
            match drain_pending_releases(log, stop).await {
                Ok(true) => bg.try_vacuum = true,
                Ok(false) => {}
                Err(error) => bg.fail(error, policy),
            }
            if stop.is_cancelled() {
                return;
            }
        }

        // Wake an idle Host when the periodic lifecycle prune timer expires so 7-day
        // operation/intent and 14-day shell_run expiries drain without needing a write burst.
        // Consume next_lifecycle_prune_at immediately so busy deferrals never re-wake in the past.
        if !bg.pending
            && bg
                .next_lifecycle_prune_at
                .is_some_and(|deadline| Instant::now() >= deadline)
        {
            bg.next_lifecycle_prune_at = None;
            bg.lifecycle_prune_due = true;
            bg.pending = true;
            bg.next_background_at = None;
        }

        // Evaluate due background deadlines before looping back to newly arrived releases so
        // continuous notification bursts cannot starve high-water checks or \`max_defer_window\`.
        if bg.pending {
            let now = Instant::now();
            let background_due = bg.next_background_at.is_none_or(|deadline| now >= deadline);
            let high_water_due = bg
                .next_high_water_check_at
                .is_some_and(|deadline| now >= deadline);

            if background_due {
                let foreground_busy = log.connection.in_flight_writes() > 0;
                let defer_expired = bg.first_deferred_at.is_some_and(|start| {
                    now.saturating_duration_since(start) >= policy.max_defer_window
                });

                if foreground_busy && !defer_expired {
                    match check_pack_backlog_high_water(
                        log,
                        &mut bg.backlog,
                        policy.pack_backlog_high_water_bytes,
                        backlog_probe_max_rows,
                    )
                    .await
                    {
                        Ok(true) => {
                            match run_pack_only_step(
                                log,
                                compact_lock,
                                stop,
                                &mut bg.try_vacuum,
                                &mut bg.backlog,
                            )
                            .await
                            {
                                Ok(_) => bg.pace_after_high_water_pack(policy),
                                Err(error) => bg.fail(error, policy),
                            }
                        }
                        Ok(false) => bg.defer_within_cap(now, policy),
                        Err(error) => bg.fail(error, policy),
                    }
                } else {
                    match run_background_step(
                        log,
                        compact_lock,
                        stop,
                        &mut bg.try_vacuum,
                        &mut bg.backlog,
                        &mut bg.lifecycle_prune_due,
                        &mut bg.lifecycle_prune_cursor,
                        &mut bg.next_lifecycle_prune_at,
                        policy.lifecycle_prune_interval,
                        vacuum,
                    )
                    .await
                    {
                        Ok(true) if foreground_busy => bg.pace_after_busy_step(policy),
                        Ok(true) => bg.continue_immediately_while_idle(),
                        Ok(false) => bg.clear_after_done(),
                        Err(error) => bg.fail(error, policy),
                    }
                }
            } else if high_water_due {
                match check_pack_backlog_high_water(
                    log,
                    &mut bg.backlog,
                    policy.pack_backlog_high_water_bytes,
                    backlog_probe_max_rows,
                )
                .await
                {
                    Ok(true) => {
                        match run_pack_only_step(
                            log,
                            compact_lock,
                            stop,
                            &mut bg.try_vacuum,
                            &mut bg.backlog,
                        )
                        .await
                        {
                            Ok(_) => bg.pace_after_high_water_pack(policy),
                            Err(error) => bg.fail(error, policy),
                        }
                    }
                    Ok(false) => {
                        bg.next_high_water_check_at =
                            Some(Instant::now() + policy.busy_retry_delay);
                    }
                    Err(error) => bg.fail(error, policy),
                }
            }
        }

        if stop.is_cancelled() {
            return;
        }
        if releases.has_changed().unwrap_or(false) {
            continue;
        }

        if let Some(deadline) = bg.next_wake_at() {
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                changed = releases.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    urgent_pending = true;
                    bg.schedule_coalesced(policy);
                }
                () = tokio::time::sleep_until(deadline) => {}
            }
        } else if bg.pending {
            continue;
        } else {
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                changed = releases.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    urgent_pending = true;
                    bg.schedule_coalesced(policy);
                }
            }
        }
    }
}

async fn drain_pending_releases(
    log: &EventLog,
    stop: &CancellationToken,
) -> Result<bool, crate::StoreError> {
    let has_pending = log
        .connection
        .read(|connection| {
            let pending: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM pending_content_releases)",
                [],
                |row| row.get(0),
            )?;
            Ok(pending)
        })
        .await?;
    if !has_pending {
        return Ok(false);
    }

    let mut drained_any = false;
    loop {
        if stop.is_cancelled() {
            return Ok(drained_any);
        }
        let deleted = log
            .connection
            .run(|connection| {
                let tx = rusqlite::Transaction::new_unchecked(
                    connection,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                let deleted = tx.execute(
                    "WITH batch AS MATERIALIZED (SELECT content_id FROM pending_content_releases ORDER BY content_id LIMIT ?1)
                     DELETE FROM pending_content_releases WHERE content_id IN (SELECT content_id FROM batch)",
                    [PENDING_RELEASE_BATCH_LIMIT as i64],
                )?;
                tx.commit().map_err(crate::StoreError::CommitUnknown)?;
                Ok(deleted)
            })
            .await?;
        if deleted > 0 {
            drained_any = true;
        }
        if deleted < PENDING_RELEASE_BATCH_LIMIT {
            return Ok(drained_any);
        }
    }
}

async fn check_pack_backlog_high_water(
    log: &EventLog,
    backlog: &mut PackBacklogEstimate,
    high_water_bytes: usize,
    scan_limit: usize,
) -> Result<bool, crate::StoreError> {
    let mut estimate = *backlog;
    let (updated, high_water) = log
        .connection
        .read(move |connection| {
            let high = probe_pack_backlog_high_water(
                connection,
                &mut estimate,
                high_water_bytes,
                scan_limit,
            )?;
            Ok((estimate, high))
        })
        .await?;
    *backlog = updated;
    Ok(high_water)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackgroundProbe {
    Full,
    PackAndVacuum,
}

enum BackgroundAction {
    Done,
    Recompress(RecompressCandidates),
    SweepOrphanPacks(Vec<i64>),
    ReapAppPacks(crate::applications::lifecycle::AppPackGcPlan),
    PruneLifecycle(u64),
    Pack(PackCandidates),
    IncrementalVacuum,
}

enum VacuumOutcome {
    Empty,
    Reclaimed,
    Stalled,
}

fn run_incremental_vacuum(
    connection: &mut rusqlite::Connection,
) -> Result<VacuumOutcome, crate::StoreError> {
    let free: i64 = connection.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    if free <= 0 {
        return Ok(VacuumOutcome::Empty);
    }
    let mode: i64 = connection.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if mode != 2 {
        return Err(crate::StoreError::UnsupportedDatabase);
    }
    incremental_vacuum(connection, 2048)?;
    let remaining: i64 = connection.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    Ok(if remaining < free {
        VacuumOutcome::Reclaimed
    } else {
        VacuumOutcome::Stalled
    })
}

async fn run_pack_only_step(
    log: &EventLog,
    compact_lock: &tokio::sync::Mutex<()>,
    stop: &CancellationToken,
    try_vacuum: &mut bool,
    backlog: &mut PackBacklogEstimate,
) -> Result<bool, crate::StoreError> {
    let _compact_guard = tokio::select! {
        biased;
        () = stop.cancelled() => return Ok(false),
        guard = compact_lock.lock() => guard,
    };
    let candidates = log
        .connection
        .read(|connection| {
            fetch_pack_candidates(
                connection,
                PACK_MIN_ROWS_BACKGROUND,
                PACK_MIN_LOGICAL_BACKGROUND,
            )
        })
        .await?;
    let Some(candidates) = candidates else {
        backlog.reset();
        return Ok(false);
    };
    let applied = apply_pack_candidates(log, candidates, try_vacuum, backlog).await?;
    // Reset after a high-water pass so deleted pending_content_releases cannot leave
    // positive phantom-byte drift while cross-batch probing still keeps progress before trigger.
    backlog.reset();
    Ok(applied)
}

#[allow(clippy::too_many_arguments)]
async fn run_background_step<V>(
    log: &EventLog,
    compact_lock: &tokio::sync::Mutex<()>,
    stop: &CancellationToken,
    try_vacuum: &mut bool,
    backlog: &mut PackBacklogEstimate,
    lifecycle_prune_due: &mut bool,
    lifecycle_prune_cursor: &mut crate::applications::lifecycle::LifecyclePruneCursor,
    next_lifecycle_prune_at: &mut Option<Instant>,
    lifecycle_prune_interval: Duration,
    vacuum: V,
) -> Result<bool, crate::StoreError>
where
    V: Fn(&mut rusqlite::Connection) -> Result<VacuumOutcome, crate::StoreError>
        + Copy
        + Send
        + 'static,
{
    let _compact_guard = tokio::select! {
        biased;
        () = stop.cancelled() => return Ok(false),
        guard = compact_lock.lock() => guard,
    };
    let mut probe = BackgroundProbe::Full;
    loop {
        if stop.is_cancelled() {
            return Ok(false);
        }
        let check_vacuum = *try_vacuum;
        if !*lifecycle_prune_due && next_lifecycle_prune_at.is_some_and(|at| Instant::now() >= at) {
            *lifecycle_prune_due = true;
            *next_lifecycle_prune_at = None;
        }
        let prune_due = *lifecycle_prune_due;
        let prune_cursor = *lifecycle_prune_cursor;
        let now_ms = if prune_due {
            Some(crate::applications::lifecycle::now_millis()?)
        } else {
            None
        };
        // Complete SQLite read probes and release the reader snapshot before pack/batch
        // Zstd compression, reader barriers, or sleeping so WAL checkpoints never pin.
        // Legacy oversized (>8 MiB) recompression still streams through \`blob_open\`.
        let action = log
            .connection
            .read(move |connection| {
                if probe == BackgroundProbe::Full {
                    if let Some(candidates) =
                        fetch_recompress_candidates(connection, RECOMPRESS_DEFAULT_BATCH_BYTES)?
                    {
                        return Ok(BackgroundAction::Recompress(candidates));
                    }
                    let orphan_ids = list_orphan_pack_ids(connection, 256)?;
                    if !orphan_ids.is_empty() {
                        return Ok(BackgroundAction::SweepOrphanPacks(orphan_ids));
                    }
                    if let Some(plan) =
                        crate::applications::lifecycle::fetch_app_pack_gc_plan(connection)?
                    {
                        return Ok(BackgroundAction::ReapAppPacks(plan));
                    }
                    if let Some(now_ms) = now_ms
                        && crate::applications::lifecycle::has_expired_lifecycle_rows(
                            connection,
                            now_ms,
                            prune_cursor,
                        )?
                    {
                        return Ok(BackgroundAction::PruneLifecycle(now_ms));
                    }
                }
                if let Some(candidates) = fetch_pack_candidates(
                    connection,
                    PACK_MIN_ROWS_BACKGROUND,
                    PACK_MIN_LOGICAL_BACKGROUND,
                )? {
                    return Ok(BackgroundAction::Pack(candidates));
                }
                if check_vacuum {
                    let free: i64 =
                        connection.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
                    if free > 0 {
                        return Ok(BackgroundAction::IncrementalVacuum);
                    }
                }
                Ok(BackgroundAction::Done)
            })
            .await?;

        // Advance lifecycle prune cooldown ONLY when the Full probe actually ran
        // has_expired_lifecycle_rows and confirmed nothing expired (never when
        // Recompress, SweepOrphanPacks, or ReapAppPacks preempted it).
        if probe == BackgroundProbe::Full
            && prune_due
            && matches!(
                action,
                BackgroundAction::Pack(_)
                    | BackgroundAction::IncrementalVacuum
                    | BackgroundAction::Done
            )
        {
            *lifecycle_prune_due = false;
            *lifecycle_prune_cursor = Default::default();
            *next_lifecycle_prune_at = Some(Instant::now() + lifecycle_prune_interval);
        }

        let candidates = match action {
            BackgroundAction::Done => return Ok(false),
            BackgroundAction::Pack(candidates) => {
                return apply_pack_candidates(log, candidates, try_vacuum, backlog).await;
            }
            BackgroundAction::SweepOrphanPacks(orphan_ids) => {
                log.connection.wait_reader_barrier().await?;
                let deleted = log
                    .connection
                    .run(move |connection| delete_orphan_pack_ids(connection, &orphan_ids))
                    .await?;
                if deleted > 0 {
                    *try_vacuum = true;
                    return Ok(true);
                }
                // Orphan packs were already cleared concurrently; fall through to Pack/Vacuum
                // in the same step instead of terminating the pass early.
                probe = BackgroundProbe::PackAndVacuum;
                continue;
            }
            BackgroundAction::ReapAppPacks(plan) => {
                let prepared = tokio::task::spawn_blocking(move || {
                    crate::applications::lifecycle::build_app_pack_gc_writes(plan)
                })
                .await
                .map_err(|err| crate::StoreError::Io(std::io::Error::other(err)))??;
                let applied = log
                    .connection
                    .run(move |connection| {
                        crate::applications::lifecycle::apply_app_pack_gc_repack(
                            connection, prepared,
                        )
                    })
                    .await?;
                let mut deleted = 0usize;
                if !applied.reap_ids.is_empty() {
                    log.connection.wait_reader_barrier().await?;
                    let reap_ids = applied.reap_ids;
                    deleted = log
                        .connection
                        .run(move |connection| {
                            crate::applications::lifecycle::delete_reaped_app_packs_tx(
                                connection, &reap_ids,
                            )
                        })
                        .await?;
                }
                if deleted > 0 {
                    *try_vacuum = true;
                    return Ok(true);
                }
                if applied.cleared_dense > 0 {
                    return Ok(true);
                }
                probe = BackgroundProbe::PackAndVacuum;
                continue;
            }
            BackgroundAction::PruneLifecycle(now_ms) => {
                let cursor_in = *lifecycle_prune_cursor;
                let report = log
                    .connection
                    .run(move |connection| {
                        crate::applications::lifecycle::prune_expired_lifecycle_batch(
                            connection,
                            now_ms,
                            LIFECYCLE_PRUNE_BATCH_LIMIT,
                            cursor_in,
                        )
                    })
                    .await?;
                *lifecycle_prune_cursor = report.next_cursor;
                let deleted = report.total_deleted();
                if report.deleted_operations > 0 {
                    // Wake urgent pending_content_releases drain so outcome_content_id rows
                    // released by operation_content_released do not stall until next commit.
                    log.commits.notice().material_released();
                }
                if !report.has_more {
                    // Pass exhausted all expired operations, intents, and shell runs.
                    // Consume the due cycle before returning so a final deleting batch
                    // never triggers a redundant full rescan of a long pinned prefix.
                    *lifecycle_prune_due = false;
                    *lifecycle_prune_cursor = Default::default();
                    *next_lifecycle_prune_at = Some(Instant::now() + lifecycle_prune_interval);
                }
                if deleted > 0 {
                    *try_vacuum = true;
                    return Ok(true);
                }
                if report.has_more {
                    // Bounded inspection hit a pinned prefix; continue advancing monotonically
                    // on the next step instead of declaring the pass finished.
                    return Ok(true);
                }
                probe = BackgroundProbe::PackAndVacuum;
                continue;
            }
            BackgroundAction::IncrementalVacuum => match log.connection.run(vacuum).await? {
                VacuumOutcome::Reclaimed => return Ok(true),
                VacuumOutcome::Empty => return Ok(false),
                VacuumOutcome::Stalled => {
                    *try_vacuum = false;
                    return Ok(false);
                }
            },
            BackgroundAction::Recompress(candidates) => candidates,
        };

        let prepared = match candidates {
            RecompressCandidates::Batch {
                rows,
                next_cursor,
                target_max_id,
            } => tokio::task::spawn_blocking(move || {
                compress_candidates(rows, next_cursor, target_max_id)
            })
            .await
            .map_err(|err| crate::StoreError::Io(std::io::Error::other(err)))??,
            RecompressCandidates::Oversized {
                id,
                content_sha256,
                raw_len,
                next_cursor,
                target_max_id,
            } => {
                let cancel = stop.clone();
                log.connection
                    .read(move |connection| {
                        compress_oversized_candidate(
                            connection,
                            id,
                            content_sha256,
                            raw_len,
                            next_cursor,
                            target_max_id,
                            Some(&cancel),
                        )
                    })
                    .await?
            }
        };

        let report = log
            .connection
            .run(move |connection| apply_recompressed_batch(connection, prepared))
            .await?;
        if report.recompressed > 0 {
            *try_vacuum = true;
        }
        return Ok(!stop.is_cancelled());
    }
}

async fn apply_pack_candidates(
    log: &EventLog,
    candidates: PackCandidates,
    try_vacuum: &mut bool,
    backlog: &mut PackBacklogEstimate,
) -> Result<bool, crate::StoreError> {
    let advance_cursor = candidates.next_cursor;
    let candidate_logical_bytes = candidates.logical_bytes;
    let prepared = tokio::task::spawn_blocking(move || build_pack(candidates))
        .await
        .map_err(|err| crate::StoreError::Io(std::io::Error::other(err)))??;
    let report = log
        .connection
        .run(move |connection| apply_pack(connection, prepared, advance_cursor))
        .await?;
    backlog.on_pack_applied(advance_cursor, candidate_logical_bytes);
    if report.packed_rows > 0 {
        *try_vacuum = true;
    }
    Ok(!report.done || report.packed_rows > 0)
}

/// Drain all rows yielded by `PRAGMA incremental_vacuum(pages)`.
///
/// SQLite yields one `SQLITE_ROW` per freed page; `Connection::execute_batch` only steps
/// once and therefore reclaims at most a single page per call instead of `pages`.
pub(super) fn incremental_vacuum(
    connection: &rusqlite::Connection,
    pages: u32,
) -> Result<(), crate::StoreError> {
    let mut stmt = connection.prepare(&format!("PRAGMA incremental_vacuum({pages})"))?;
    let mut rows = stmt.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ROOT_MIGRATIONS, content,
        root_store::OpenPurpose,
        writeback::{Notification, Prepared, Statement},
    };
    use sha2::{Digest, Sha256};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct NotifyMaterialReleased;

    impl Statement for NotifyMaterialReleased {
        type Value = ();
        type Output = ();

        fn execute(
            &self,
            _connection: &rusqlite::Connection,
        ) -> Result<Prepared<Self::Value>, crate::StoreError> {
            Ok(Prepared {
                value: (),
                notification: Notification::MATERIAL_RELEASED,
                changed: false,
            })
        }

        fn committed(value: Self::Value) -> Self::Output {
            value
        }

        fn isolated_rejection(_error: &crate::StoreError) -> bool {
            false
        }
    }

    fn incompressible_bytes(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            out.extend_from_slice(&state.to_le_bytes());
        }
        out.truncate(len);
        out
    }

    struct ReleaseEphemeralBatch {
        tag: usize,
        count: usize,
    }

    impl Statement for ReleaseEphemeralBatch {
        type Value = Vec<i64>;
        type Output = Vec<i64>;

        fn execute(
            &self,
            connection: &rusqlite::Connection,
        ) -> Result<Prepared<Self::Value>, crate::StoreError> {
            let mut ids = Vec::with_capacity(self.count);
            for i in 0..self.count {
                // High-entropy 16 KiB blobs resist Zstd compression so deleting them
                // releases real SQLite pages into the freelist.
                let seed = ((self.tag as u64) << 16) | (i as u64 + 1);
                let raw = incompressible_bytes(seed, 16 * 1024);
                let digest = format!("sha256:{}", hex::encode(Sha256::digest(&raw)));
                let id = content::put(connection, &digest, &raw)?;
                connection.execute(
                    "INSERT INTO pending_content_releases(content_id) VALUES (?1)",
                    [id],
                )?;
                ids.push(id);
            }
            Ok(Prepared {
                value: ids,
                notification: Notification::MATERIAL_RELEASED,
                changed: true,
            })
        }

        fn committed(value: Self::Value) -> Self::Output {
            value
        }

        fn isolated_rejection(_error: &crate::StoreError) -> bool {
            false
        }
    }

    struct CollectorFixture {
        _dir: tempfile::TempDir,
        log: Arc<EventLog>,
        stop: CancellationToken,
        worker: Option<tokio::task::JoinHandle<()>>,
    }

    impl CollectorFixture {
        async fn open() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("runtime.db");
            let log = Arc::new(
                EventLog::open_owned(&db_path, None, OpenPurpose::Execution, ROOT_MIGRATIONS)
                    .await
                    .unwrap(),
            );
            Self {
                _dir: dir,
                log,
                stop: CancellationToken::new(),
                worker: None,
            }
        }

        fn start(&mut self, policy: MaintenancePolicy) {
            self.start_with_options(policy, PACK_BACKLOG_PROBE_MAX_ROWS, run_incremental_vacuum);
        }

        fn start_with_vacuum<V>(&mut self, policy: MaintenancePolicy, vacuum: V)
        where
            V: Fn(&mut rusqlite::Connection) -> Result<VacuumOutcome, crate::StoreError>
                + Copy
                + Send
                + 'static,
        {
            self.start_with_options(policy, PACK_BACKLOG_PROBE_MAX_ROWS, vacuum);
        }

        fn start_with_options<V>(
            &mut self,
            policy: MaintenancePolicy,
            backlog_probe_max_rows: usize,
            vacuum: V,
        ) where
            V: Fn(&mut rusqlite::Connection) -> Result<VacuumOutcome, crate::StoreError>
                + Copy
                + Send
                + 'static,
        {
            let log = Arc::clone(&self.log);
            let stop = self.stop.clone();
            let compact_lock = Arc::new(tokio::sync::Mutex::new(()));
            self.worker = Some(tokio::spawn(async move {
                collect_with_policy(
                    &log,
                    &compact_lock,
                    &stop,
                    policy,
                    backlog_probe_max_rows,
                    vacuum,
                )
                .await;
            }));
        }

        async fn notify_release(&self) {
            self.log
                .connection
                .write(NotifyMaterialReleased, self.log.commits.notice())
                .await
                .unwrap();
        }

        async fn enqueue_ephemeral_releases(&self, tag: usize, count: usize) -> Vec<i64> {
            self.log
                .connection
                .write(
                    ReleaseEphemeralBatch { tag, count },
                    self.log.commits.notice(),
                )
                .await
                .unwrap()
        }

        async fn insert_packable_loose_rows(
            &self,
            offset: usize,
            count: usize,
            payload_repeat: usize,
        ) -> Vec<(i64, Vec<u8>)> {
            self.log
                .connection
                .run(move |conn| {
                    let tx = conn.transaction()?;
                    let mut inserted = Vec::with_capacity(count);
                    for i in offset..(offset + count) {
                        let mut raw = format!(
                            r#"{{"kind":"tool_output","session":"s-{:03}","step":{i},"body":""#,
                            i % 16
                        )
                        .into_bytes();
                        for j in 0..payload_repeat {
                            raw.extend_from_slice(
                                format!("segment-{j:03}-row-{i:04}-repeated-json-payload-")
                                    .as_bytes(),
                            );
                        }
                        raw.extend_from_slice(br#""}"#);
                        let digest = format!("sha256:{}", hex::encode(Sha256::digest(&raw)));
                        let id = content::put(&tx, &digest, &raw)?;
                        inserted.push((id, raw));
                    }
                    tx.commit()?;
                    Ok(inserted)
                })
                .await
                .unwrap()
        }

        async fn counts(&self) -> (i64, i64, i64, i64) {
            self.log
                .connection
                .read(|conn| {
                    let packs: i64 = conn.query_row(
                        "SELECT COUNT(*) FROM content_packs WHERE owned_by_apps = 0",
                        [],
                        |r| r.get(0),
                    )?;
                    let loose: i64 =
                        conn.query_row("SELECT COUNT(*) FROM loose_contents", [], |r| r.get(0))?;
                    let pending: i64 =
                        conn.query_row("SELECT COUNT(*) FROM pending_content_releases", [], |r| {
                            r.get(0)
                        })?;
                    let free: i64 = conn.query_row("PRAGMA freelist_count", [], |r| r.get(0))?;
                    Ok((packs, loose, pending, free))
                })
                .await
                .unwrap()
        }

        async fn count_existing_contents(&self, ids: Vec<i64>) -> i64 {
            self.log
                .connection
                .read(move |conn| {
                    let mut count = 0i64;
                    for id in ids {
                        let exists: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM contents WHERE id = ?1",
                            [id],
                            |r| r.get(0),
                        )?;
                        count += exists;
                    }
                    Ok(count)
                })
                .await
                .unwrap()
        }

        async fn assert_rows_readable(&self, rows: &[(i64, Vec<u8>)]) {
            let sample: Vec<(i64, Vec<u8>)> = rows.iter().step_by(25).cloned().collect();
            self.log
                .connection
                .read(move |conn| {
                    for (id, expected) in sample {
                        let actual: Vec<u8> = conn.query_row(
                            "SELECT maka_content_bytes(payload, encoding) FROM contents WHERE id = ?1",
                            [id],
                            |r| r.get(0),
                        )?;
                        assert_eq!(actual, expected, "content row {id} must decode identically");
                    }
                    Ok(())
                })
                .await
                .unwrap();
        }

        async fn shutdown(mut self) {
            self.stop.cancel();
            if let Some(worker) = self.worker.take() {
                worker.await.unwrap();
            }
            self.log.shutdown().await.unwrap();
        }
    }

    async fn wait_until<F, Fut>(timeout: Duration, mut predicate: F) -> bool
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if predicate().await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        predicate().await
    }

    #[tokio::test]
    async fn foreground_busy_yields_pack_while_pending_releases_drain_and_idle_converges() {
        let mut fixture = CollectorFixture::open().await;
        let packable = fixture.insert_packable_loose_rows(0, 300, 12).await;
        let released_ids = fixture.enqueue_ephemeral_releases(0, 12).await;

        let busy_permit = fixture.log.connection.acquire_write_permit_for_test().await;
        assert!(fixture.log.connection.in_flight_writes() > 0);

        fixture.start(MaintenancePolicy {
            coalesce_window: Duration::from_millis(40),
            busy_retry_delay: Duration::from_millis(40),
            max_defer_window: Duration::from_secs(10),
            pack_backlog_high_water_bytes: 16 * 1024 * 1024,
            lifecycle_prune_interval: LIFECYCLE_PRUNE_INTERVAL,
        });

        assert!(
            wait_until(Duration::from_secs(2), || async {
                fixture.counts().await.2 == 0
            })
            .await,
            "pending_content_releases must drain without defer"
        );
        assert_eq!(fixture.count_existing_contents(released_ids).await, 0);

        tokio::time::sleep(Duration::from_millis(160)).await;
        let (packs_while_busy, loose_while_busy, _, _) = fixture.counts().await;
        assert_eq!(
            packs_while_busy, 0,
            "pack must yield while foreground writes are in flight"
        );
        assert_eq!(loose_while_busy, 300);

        let mid_defer_released = fixture.enqueue_ephemeral_releases(1, 6).await;
        assert!(
            wait_until(Duration::from_secs(2), || async {
                fixture.counts().await.2 == 0
            })
            .await,
            "mid-defer pending_content_releases must drain immediately"
        );
        assert_eq!(fixture.count_existing_contents(mid_defer_released).await, 0);

        tokio::time::sleep(Duration::from_millis(120)).await;
        let (packs_still_busy, loose_still_busy, _, _) = fixture.counts().await;
        assert_eq!(
            packs_still_busy, 0,
            "pack must stay yielded while foreground remains busy"
        );
        assert_eq!(loose_still_busy, 300);

        drop(busy_permit);
        assert!(
            wait_until(Duration::from_secs(5), || async {
                let (packs, loose, _, free) = fixture.counts().await;
                packs >= 1 && loose == 0 && free == 0
            })
            .await,
            "pack and incremental_vacuum must converge once foreground becomes idle without new notifications"
        );
        fixture.assert_rows_readable(&packable).await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn max_defer_window_converges_pack_under_sustained_load_with_continuous_releases_and_freelist()
     {
        let mut fixture = CollectorFixture::open().await;
        let packable = fixture.insert_packable_loose_rows(0, 300, 12).await;
        // Enqueue incompressible ephemeral rows upfront so draining them creates real SQLite
        // freelist pages before Pack is allowed to run.
        let _ = fixture.enqueue_ephemeral_releases(0, 8).await;

        let busy_permit = fixture.log.connection.acquire_write_permit_for_test().await;
        // SQLite actors run outside Tokio. Inhibit clock auto-advance while their writes drain.
        let (resume, hold) = oneshot::channel();
        let clock = tokio::task::spawn_blocking(move || hold.blocking_recv());
        tokio::time::pause();
        fixture.start(MaintenancePolicy {
            coalesce_window: Duration::from_millis(40),
            busy_retry_delay: Duration::from_millis(40),
            max_defer_window: Duration::from_millis(240),
            pack_backlog_high_water_bytes: 16 * 1024 * 1024,
            lifecycle_prune_interval: LIFECYCLE_PRUNE_INTERVAL,
        });

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let (packs, _, pending, free) = fixture.counts().await;
            assert_eq!(packs, 0);
            if pending == 0 && free > 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "releases must drain and create freelist pages"
            );
        }

        let mut released_batches = 0;
        let deadline = Instant::now() + Duration::from_secs(3);
        let packed = loop {
            if fixture.counts().await.0 >= 1 {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            released_batches += 1;
            fixture
                .enqueue_ephemeral_releases(released_batches, 4)
                .await;
            tokio::time::advance(Duration::from_millis(20)).await;
        };
        tokio::time::resume();
        resume.send(()).unwrap();
        clock.await.unwrap().unwrap();
        drop(busy_permit);

        assert!(
            released_batches >= 4,
            "test must exercise continuous release bursts"
        );
        assert!(
            packed,
            "max_defer_window must advance Pack even with continuous pending releases and freelist"
        );
        assert!(
            wait_until(Duration::from_secs(3), || async {
                fixture.counts().await.2 == 0
            })
            .await,
            "pending_content_releases must finish draining cleanly"
        );
        fixture.assert_rows_readable(&packable).await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn pack_backlog_high_water_triggers_pack_during_continuous_release_bursts_before_max_defer()
     {
        let mut fixture = CollectorFixture::open().await;
        // Start with 260 small rows (~140 KiB logical): above pack threshold, below 512 KiB high-water.
        // With backlog_probe_max_rows = 128, crossing 512 KiB after mid-defer inserts requires
        // incremental scanning across multiple probe batches (1..128, 129..256, 257..384+).
        let mut packable = fixture.insert_packable_loose_rows(0, 260, 2).await;

        let busy_permit = fixture.log.connection.acquire_write_permit_for_test().await;
        fixture.start_with_options(
            MaintenancePolicy {
                coalesce_window: Duration::from_millis(40),
                busy_retry_delay: Duration::from_millis(40),
                max_defer_window: Duration::from_secs(30),
                pack_backlog_high_water_bytes: 512 * 1024,
                lifecycle_prune_interval: LIFECYCLE_PRUNE_INTERVAL,
            },
            128,
            run_incremental_vacuum,
        );

        let spam_log = Arc::clone(&fixture.log);
        let spam_stop = CancellationToken::new();
        let spam_cancel = spam_stop.clone();
        let released_batches = Arc::new(AtomicUsize::new(0));
        let released_counter = Arc::clone(&released_batches);
        let spammer = tokio::spawn(async move {
            let mut tag = 1000usize;
            while !spam_cancel.is_cancelled() {
                spam_log
                    .connection
                    .write(
                        ReleaseEphemeralBatch { tag, count: 2 },
                        spam_log.commits.notice(),
                    )
                    .await
                    .expect("release burst write must succeed");
                released_counter.fetch_add(1, Ordering::Relaxed);
                tag += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        // While below 512 KiB high-water under busy foreground, pack must stay deferred even
        // as pending_content_releases continuously drains.
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert_eq!(
            fixture.counts().await.0,
            0,
            "pack must stay yielded while backlog is below high-water"
        );

        // Push real unpacked backlog past 512 KiB mid-defer while release bursts keep arriving
        // faster than coalesce_window; incremental probing must advance across batches past
        // backlog_probe_max_rows = 128 without resetting on release drains and trigger Pack.
        let extra = fixture.insert_packable_loose_rows(260, 220, 60).await;
        packable.extend(extra);

        let packed = wait_until(Duration::from_secs(3), || async {
            fixture.counts().await.0 >= 1
        })
        .await;
        spam_stop.cancel();
        spammer.await.unwrap();
        drop(busy_permit);

        assert!(
            released_batches.load(Ordering::Relaxed) >= 4,
            "test must exercise continuous release bursts"
        );
        assert!(
            packed,
            "high-water probe must advance across batches and trigger Pack before max_defer_window"
        );
        assert!(
            wait_until(Duration::from_secs(3), || async {
                fixture.counts().await.2 == 0
            })
            .await
        );
        fixture.assert_rows_readable(&packable).await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn stalled_incremental_vacuum_does_not_block_pack_or_livelock_on_empty_releases() {
        static VACUUM_CALLS: AtomicUsize = AtomicUsize::new(0);
        VACUUM_CALLS.store(0, Ordering::SeqCst);

        fn stalled_vacuum(
            _conn: &mut rusqlite::Connection,
        ) -> Result<VacuumOutcome, crate::StoreError> {
            VACUUM_CALLS.fetch_add(1, Ordering::SeqCst);
            Ok(VacuumOutcome::Stalled)
        }

        let mut fixture = CollectorFixture::open().await;
        // Generate real freelist pages before inserting packable rows.
        let released = fixture.enqueue_ephemeral_releases(2000, 16).await;
        let packable = fixture.insert_packable_loose_rows(0, 300, 12).await;

        fixture.start_with_vacuum(
            MaintenancePolicy {
                coalesce_window: Duration::from_millis(30),
                busy_retry_delay: Duration::from_millis(30),
                max_defer_window: Duration::from_millis(200),
                pack_backlog_high_water_bytes: 16 * 1024 * 1024,
                lifecycle_prune_interval: LIFECYCLE_PRUNE_INTERVAL,
            },
            stalled_vacuum,
        );

        assert!(
            wait_until(Duration::from_secs(3), || async {
                let (packs, loose, pending, free) = fixture.counts().await;
                packs >= 1
                    && loose == 0
                    && pending == 0
                    && free > 0
                    && VACUUM_CALLS.load(Ordering::SeqCst) >= 1
            })
            .await,
            "Pack must complete and stalled vacuum must attempt once even when freelist cannot shrink"
        );
        assert_eq!(fixture.count_existing_contents(released).await, 0);
        fixture.assert_rows_readable(&packable).await;

        // Wait briefly for the post-pack probe to settle, then send empty MATERIAL_RELEASED
        // bursts: try_vacuum must stay disabled so stalled vacuum does not livelock.
        tokio::time::sleep(Duration::from_millis(80)).await;
        let calls_after_stall = VACUUM_CALLS.load(Ordering::SeqCst);
        for _ in 0..5 {
            fixture.notify_release().await;
            tokio::time::sleep(Duration::from_millis(35)).await;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            VACUUM_CALLS.load(Ordering::SeqCst),
            calls_after_stall,
            "empty MATERIAL_RELEASED notifications must not re-trigger stalled incremental_vacuum"
        );

        // Once a real pending release deletes rows, try_vacuum must re-enable and retry.
        let _ = fixture.enqueue_ephemeral_releases(2001, 4).await;
        assert!(
            wait_until(Duration::from_secs(2), || async {
                VACUUM_CALLS.load(Ordering::SeqCst) > calls_after_stall
            })
            .await,
            "deleting real pending releases must re-enable incremental_vacuum"
        );

        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn idle_host_wakes_for_lifecycle_prune_and_reap_app_packs_does_not_delay_prune() {
        let mut fixture = CollectorFixture::open().await;

        // Start collector with a short lifecycle prune interval on an otherwise idle Host.
        // Initial startup pass finds nothing expired and transitions to idle (bg.pending = false).
        fixture.start(MaintenancePolicy {
            coalesce_window: Duration::from_millis(20),
            busy_retry_delay: Duration::from_millis(20),
            max_defer_window: Duration::from_millis(100),
            pack_backlog_high_water_bytes: 16 * 1024 * 1024,
            lifecycle_prune_interval: Duration::from_millis(120),
        });
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Seed BOTH a queued empty owned_by_apps=1 pack (so ReapAppPacks runs first!)
        // AND an expired settled operation — WITHOUT sending any material release notification!
        fixture
            .log
            .connection
            .run(|conn| {
                conn.execute(
                    "INSERT INTO application_operation_contracts(digest, contract_json, contract_encoding)
                     VALUES ('d1', CAST('{}' AS BLOB), 0)",
                    [],
                )?;
                conn.execute(
                    "INSERT INTO content_packs(logical_bytes, payload, owned_by_apps)
                     VALUES (128, X'010203', 1)",
                    [],
                )?;
                let dead_pack_id = conn.last_insert_rowid();
                conn.execute(
                    "INSERT INTO application_pack_gc_candidates(pack_id) VALUES (?1)",
                    [dead_pack_id],
                )?;
                let expired_ts = crate::applications::lifecycle::now_millis()?
                    .saturating_sub(crate::applications::lifecycle::OPERATION_RETENTION_MS + 60_000)
                    as i64;
                conn.execute(
                    r#"INSERT INTO application_operations(
                         deployment, namespace, operation, source_revision,
                         request_json, request_encoding, outcome_content_id,
                         outcome_json, cleanup_json, contract_digest, settled_at
                     ) VALUES ('dep', '["ns"]', 'expired-op', 1, CAST('{}' AS BLOB), 0, NULL,
                               '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1', ?1)"#,
                    [expired_ts],
                )?;
                Ok(())
            })
            .await
            .unwrap();

        // Idle Host must wake automatically when lifecycle_prune_interval elapses, reap the
        // queued app pack WITHOUT pushing back lifecycle prune, AND prune the expired op.
        assert!(
            wait_until(Duration::from_secs(3), || async {
                fixture
                    .log
                    .connection
                    .read(|conn| {
                        let ops: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM application_operations",
                            [],
                            |r| r.get(0),
                        )?;
                        let cands: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM application_pack_gc_candidates",
                            [],
                            |r| r.get(0),
                        )?;
                        let app_packs: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM content_packs WHERE owned_by_apps = 1",
                            [],
                            |r| r.get(0),
                        )?;
                        Ok(ops == 0 && cands == 0 && app_packs == 0)
                    })
                    .await
                    .unwrap()
            })
            .await,
            "idle Host must wake on lifecycle_prune_interval and drain both ReapAppPacks and PruneLifecycle"
        );

        fixture.shutdown().await;
    }

    #[test]
    fn background_state_never_busy_spins_on_expired_lifecycle_deadline_or_fail() {
        let policy = MaintenancePolicy {
            coalesce_window: Duration::from_millis(50),
            busy_retry_delay: Duration::from_millis(40),
            max_defer_window: Duration::from_millis(200),
            pack_backlog_high_water_bytes: 16 * 1024 * 1024,
            lifecycle_prune_interval: Duration::from_secs(60),
        };
        let mut bg = BackgroundState::startup();
        let past = Instant::now() - Duration::from_secs(10);
        bg.next_lifecycle_prune_at = Some(past);

        // When pending work is deferred for busy foreground / coalescing, next_wake_at()
        // must follow work_at (in the future) and NEVER return the expired lifecycle deadline.
        let now = Instant::now();
        bg.defer_within_cap(now, policy);
        let wake = bg
            .next_wake_at()
            .expect("deferred pending work must have wake");
        assert!(
            wake >= now + Duration::from_millis(30),
            "pending wake must respect busy_retry_delay instead of spinning on past lifecycle deadline"
        );

        // On fail(), pending clears and next_lifecycle_prune_at is pushed forward by
        // lifecycle_prune_interval so persistent SQL errors never tight-loop.
        bg.fail(
            crate::StoreError::Io(std::io::Error::other("simulated sql failure")),
            policy,
        );
        assert!(!bg.pending);
        assert!(!bg.lifecycle_prune_due);
        let retry_wake = bg
            .next_wake_at()
            .expect("idle state after fail must schedule future lifecycle retry");
        assert!(
            retry_wake > Instant::now() + Duration::from_secs(30),
            "fail() must push expired lifecycle deadline into the future"
        );
    }

    #[tokio::test]
    async fn busy_foreground_with_due_lifecycle_deadline_defers_without_spinning_then_prunes() {
        let mut fixture = CollectorFixture::open().await;
        fixture.start(MaintenancePolicy {
            coalesce_window: Duration::from_millis(30),
            busy_retry_delay: Duration::from_millis(40),
            max_defer_window: Duration::from_secs(5),
            pack_backlog_high_water_bytes: 16 * 1024 * 1024,
            lifecycle_prune_interval: Duration::from_millis(60),
        });
        // Let startup settle into idle with next_lifecycle_prune_at armed.
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Seed an expired operation, then hold a foreground write permit across the
        // lifecycle deadline so the collector wakes while foreground is busy.
        fixture
            .log
            .connection
            .run(|conn| {
                conn.execute(
                    "INSERT INTO application_operation_contracts(digest, contract_json, contract_encoding)
                     VALUES ('d1', CAST('{}' AS BLOB), 0)",
                    [],
                )?;
                let expired_ts = crate::applications::lifecycle::now_millis()?
                    .saturating_sub(crate::applications::lifecycle::OPERATION_RETENTION_MS + 60_000)
                    as i64;
                conn.execute(
                    r#"INSERT INTO application_operations(
                         deployment, namespace, operation, source_revision,
                         request_json, request_encoding, outcome_content_id,
                         outcome_json, cleanup_json, contract_digest, settled_at
                     ) VALUES ('dep', '["ns"]', 'busy-op', 1, CAST('{}' AS BLOB), 0, NULL,
                               '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1', ?1)"#,
                    [expired_ts],
                )?;
                Ok(())
            })
            .await
            .unwrap();

        let busy_permit = fixture.log.connection.acquire_write_permit_for_test().await;
        // Wait past lifecycle_prune_interval while foreground stays busy: the row must
        // stay deferred (not force-pruned) and the loop must not starve the runtime.
        tokio::time::sleep(Duration::from_millis(160)).await;
        let ops_while_busy: i64 = fixture
            .log
            .connection
            .read(|conn| {
                Ok(
                    conn.query_row("SELECT COUNT(*) FROM application_operations", [], |r| {
                        r.get(0)
                    })?,
                )
            })
            .await
            .unwrap();
        assert_eq!(ops_while_busy, 1);

        // Once foreground releases, the due lifecycle prune must complete promptly.
        drop(busy_permit);
        assert!(
            wait_until(Duration::from_secs(3), || async {
                fixture
                    .log
                    .connection
                    .read(|conn| {
                        let count: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM application_operations",
                            [],
                            |r| r.get(0),
                        )?;
                        Ok(count)
                    })
                    .await
                    .unwrap()
                    == 0
            })
            .await,
            "deferred lifecycle prune must drain once foreground becomes idle"
        );

        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn lifecycle_prune_pass_does_not_rescan_pinned_prefix_after_final_deleting_batch() {
        let fixture = CollectorFixture::open().await;
        let pinned_count = 2_098usize;
        let expired_ts = crate::applications::lifecycle::now_millis()
            .unwrap()
            .saturating_sub(crate::applications::lifecycle::OPERATION_RETENTION_MS + 60_000)
            as i64;

        fixture
            .log
            .connection
            .run(move |conn| {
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
                )?;
                let tx = conn.transaction()?;
                for i in 0..pinned_count {
                    let op = format!("pinned-{i:05}");
                    tx.execute(
                        r#"INSERT INTO application_operations(
                             deployment, namespace, operation, source_revision,
                             request_json, request_encoding, outcome_content_id,
                             outcome_json, cleanup_json, contract_digest, settled_at
                         ) VALUES ('dep', '["ns"]', ?1, 1, CAST('{}' AS BLOB), 0, NULL,
                                   '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1', ?2)"#,
                        rusqlite::params![&op, expired_ts],
                    )?;
                    tx.execute(
                        r#"INSERT INTO agent_archive_operation_pins(namespace_id, deployment, namespace, operation)
                         VALUES (1, 'dep', '["ns"]', ?1)"#,
                        [&op],
                    )?;
                }
                for i in 0..5usize {
                    let op = format!("tail-unpinned-{i}");
                    tx.execute(
                        r#"INSERT INTO application_operations(
                             deployment, namespace, operation, source_revision,
                             request_json, request_encoding, outcome_content_id,
                             outcome_json, cleanup_json, contract_digest, settled_at
                         ) VALUES ('dep', '["ns"]', ?1, 1, CAST('{}' AS BLOB), 0, NULL,
                                   '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1', ?2)"#,
                        rusqlite::params![&op, expired_ts + 1],
                    )?;
                }
                tx.commit()?;
                Ok(())
            })
            .await
            .unwrap();

        let compact_lock = tokio::sync::Mutex::new(());
        let stop = CancellationToken::new();
        let mut try_vacuum = false;
        let mut backlog = PackBacklogEstimate::default();
        let mut lifecycle_prune_due = true;
        let mut lifecycle_prune_cursor =
            crate::applications::lifecycle::LifecyclePruneCursor::default();
        let mut next_lifecycle_prune_at = None;
        let interval = Duration::from_secs(600);

        // Step 1: bounded inspection stops inside the pinned prefix (has_more = true).
        let more1 = run_background_step(
            &fixture.log,
            &compact_lock,
            &stop,
            &mut try_vacuum,
            &mut backlog,
            &mut lifecycle_prune_due,
            &mut lifecycle_prune_cursor,
            &mut next_lifecycle_prune_at,
            interval,
            run_incremental_vacuum,
        )
        .await
        .unwrap();
        assert!(more1);
        assert!(lifecycle_prune_due);
        assert!(lifecycle_prune_cursor.is_active());
        assert!(next_lifecycle_prune_at.is_none());

        // Step 2: crosses remaining pinned rows, deletes all 5 tail unpinned ops, hits
        // !report.has_more -> must consume lifecycle_prune_due and schedule the next
        // cooldown immediately even though deleted > 0 returns Ok(true) for vacuum/pack.
        let more2 = run_background_step(
            &fixture.log,
            &compact_lock,
            &stop,
            &mut try_vacuum,
            &mut backlog,
            &mut lifecycle_prune_due,
            &mut lifecycle_prune_cursor,
            &mut next_lifecycle_prune_at,
            interval,
            run_incremental_vacuum,
        )
        .await
        .unwrap();
        assert!(more2);
        assert!(try_vacuum);
        assert!(
            !lifecycle_prune_due,
            "final deleting batch with !has_more must consume lifecycle_prune_due"
        );
        assert_eq!(
            lifecycle_prune_cursor,
            crate::applications::lifecycle::LifecyclePruneCursor::default()
        );
        assert!(
            next_lifecycle_prune_at
                .is_some_and(|at| at > Instant::now() + Duration::from_secs(300)),
            "final deleting batch with !has_more must schedule next lifecycle cooldown"
        );

        let remaining: i64 = fixture
            .log
            .connection
            .read(|conn| {
                Ok(
                    conn.query_row("SELECT COUNT(*) FROM application_operations", [], |r| {
                        r.get(0)
                    })?,
                )
            })
            .await
            .unwrap();
        assert_eq!(remaining as usize, pinned_count);

        // Insert another expired op now and run step 3: because the pass already closed
        // and cooldown is active, step 3 must NOT re-enter lifecycle pruning or rescan
        // the pinned prefix.
        fixture
            .log
            .connection
            .run(move |conn| {
                conn.execute(
                    r#"INSERT INTO application_operations(
                         deployment, namespace, operation, source_revision,
                         request_json, request_encoding, outcome_content_id,
                         outcome_json, cleanup_json, contract_digest, settled_at
                     ) VALUES ('dep', '["ns"]', 'post-pass-op', 1, CAST('{}' AS BLOB), 0, NULL,
                               '{"kind":"returned","resultVersion":1}', '{"kind":"confirmed"}', 'd1', ?1)"#,
                    [expired_ts + 2],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        let _ = run_background_step(
            &fixture.log,
            &compact_lock,
            &stop,
            &mut try_vacuum,
            &mut backlog,
            &mut lifecycle_prune_due,
            &mut lifecycle_prune_cursor,
            &mut next_lifecycle_prune_at,
            interval,
            run_incremental_vacuum,
        )
        .await
        .unwrap();
        let post_pass_present: bool = fixture
            .log
            .connection
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM application_operations WHERE operation = 'post-pass-op')",
                    [],
                    |r| r.get(0),
                )?)
            })
            .await
            .unwrap();
        assert!(
            post_pass_present,
            "step after completed pass must not re-run lifecycle prune before cooldown"
        );
    }
}
