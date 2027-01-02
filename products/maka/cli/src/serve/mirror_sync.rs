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

mod history;
mod project;

use history::{HistoryState, HistoryUpdate};

use crate::server::Membership;
use maka_agent_api::session::StoredSessionConfiguration;
use maka_agent_facts::{durable::RunOwner, interaction::InteractionRequest};
use maka_agent_state::{
    interactions::InteractionsStore,
    session_catalog::{Record, SessionCatalog},
};
use maka_event_log::{
    projects::ProjectRecord,
    root::RootOwner,
    root_store::{DataWriter, RootStore},
};
use maka_host_runtime::{
    HostError,
    application::{
        host::{Client, Host},
        transport::Reply,
    },
    storage::instance_prefix,
};
use maka_remote_transport::maka_server::{
    MakaServerClient, MirrorActivity, MirrorApproval, MirrorApprovals, MirrorDelta, MirrorProject,
    MirrorPush, MirrorPushed, MirrorSession, MirrorSessionKind, MirrorSyncPolicy,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SYNC_INTERVAL: Duration = Duration::from_secs(2);
const PROJECT_REFRESH: Duration = Duration::from_secs(30);
const SESSION_RETRY_BASE: Duration = Duration::from_secs(20);
const SESSION_RETRY_MAX: Duration = Duration::from_secs(300);
const CHECKPOINT_FLUSH_INTERVAL: Duration = Duration::from_secs(5);
const CHECKPOINT_DB_FILE: &str = "mirror-sync-checkpoint.sqlite";
const LEGACY_CHECKPOINT_JSON_FILE: &str = "mirror-sync-checkpoint.json";
const CHECKPOINT_VERSION: u32 = 3;
const CHECKPOINT_JOURNAL_SIZE_LIMIT: i64 = 4 * 1024 * 1024;
const ENDPOINT: &str = maka_agent_api::EXPORT;

#[derive(Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Settings {
    #[serde(default)]
    disabled: bool,
    #[serde(default)]
    excluded_session_ids: BTreeSet<String>,
    #[serde(default)]
    project_groups: BTreeMap<String, String>,
}

impl Settings {
    async fn read(path: &Path) -> Result<Self, HostError> {
        match tokio::fs::read(path).await {
            Ok(data) => Ok(serde_json::from_slice(&data)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.into()),
        }
    }

    fn permits(&self, id: &str, configuration: &StoredSessionConfiguration) -> bool {
        !self.disabled
            && !configuration.incognito
            && !configuration
                .labels
                .iter()
                .any(|label| label == "mirror:off")
            && !self.excluded_session_ids.contains(id)
    }
}

/// Legacy JSON format decoded solely during one-shot startup migration into SQLite.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LegacyMirrorSyncCheckpointJson {
    version: u32,
    server_key: String,
    cursor: Uuid,
    projects: BTreeMap<String, Option<MirrorProject>>,
    sessions: BTreeMap<String, Option<KnownSession>>,
}

struct LoadedCheckpoint {
    cursor: Uuid,
    projects: BTreeMap<String, Option<Arc<MirrorProject>>>,
    sessions: BTreeMap<String, Option<Arc<KnownSession>>>,
}

struct CheckpointStore {
    root: Arc<RootOwner>,
    db_path: PathBuf,
    legacy_json_path: PathBuf,
    server_key: String,
    conn: Arc<Mutex<Option<Connection>>>,
    persisted_cursor: Option<Uuid>,
    last_persisted: Option<Instant>,
    persisted_projects: BTreeMap<String, Option<Arc<MirrorProject>>>,
    persisted_sessions: BTreeMap<String, Option<Arc<KnownSession>>>,
    known_clean_and_retired: bool,
}

enum CheckpointLoad {
    Missing,
    Loaded {
        version: u32,
        server_key: String,
        checkpoint: LoadedCheckpoint,
        trimmed: bool,
    },
    Corrupt(String),
    Io(io::Error),
}

fn option_arc_ptr_eq<T>(a: Option<&Arc<T>>, b: Option<&Arc<T>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => Arc::ptr_eq(x, y),
        _ => false,
    }
}

fn open_checkpoint_db(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    let tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        [],
        |row| row.get(0),
    )?;
    if tables == 0 {
        conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL;")?;
    }
    conn.execute_batch(&format!(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA journal_size_limit = {CHECKPOINT_JOURNAL_SIZE_LIMIT};
         PRAGMA wal_autocheckpoint = 256;
         CREATE TABLE IF NOT EXISTS mirror_sync_meta (
             singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
             version INTEGER NOT NULL,
             server_key TEXT NOT NULL,
             cursor TEXT NOT NULL
         ) STRICT;
         CREATE TABLE IF NOT EXISTS mirror_sync_projects (
             project_id TEXT PRIMARY KEY NOT NULL,
             payload_json TEXT
         ) STRICT;
         CREATE TABLE IF NOT EXISTS mirror_sync_sessions (
             session_id TEXT PRIMARY KEY NOT NULL,
             payload_json TEXT
         ) STRICT;
         CREATE TABLE IF NOT EXISTS mirror_sync_state (
             key TEXT PRIMARY KEY NOT NULL,
             value TEXT NOT NULL
         ) STRICT;"
    ))?;
    Ok(conn)
}

fn mark_legacy_json_retired(conn: &mut Connection) -> io::Result<()> {
    conn.execute_batch("PRAGMA synchronous = FULL;")
        .map_err(io::Error::other)?;
    let res: io::Result<()> = (|| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        tx.execute(
            "INSERT OR REPLACE INTO mirror_sync_state(key, value) VALUES ('legacy_json_retired', '1')",
            [],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .map_err(io::Error::other)?;
        Ok(())
    })();
    let _ = conn.execute_batch("PRAGMA synchronous = NORMAL;");
    res
}

fn clear_checkpoint_db(conn: &mut Connection) -> rusqlite::Result<bool> {
    // Pure read-only precheck: when all checkpoint tables are already empty and
    // legacy_json_retired is set, return immediately with ZERO SQLite writes and
    // ZERO incremental_vacuum so disabled mirror ticks do not write every 2 seconds.
    let has_rows: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM mirror_sync_meta)
             OR EXISTS(SELECT 1 FROM mirror_sync_projects)
             OR EXISTS(SELECT 1 FROM mirror_sync_sessions)",
        [],
        |row| row.get(0),
    )?;
    let retired: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM mirror_sync_state WHERE key = 'legacy_json_retired' AND value = '1')",
        [],
        |row| row.get(0),
    )?;
    if !has_rows && retired {
        return Ok(false);
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if has_rows {
        tx.execute_batch(
            "DELETE FROM mirror_sync_meta;
             DELETE FROM mirror_sync_projects;
             DELETE FROM mirror_sync_sessions;",
        )?;
    }
    if !retired {
        tx.execute(
            "INSERT OR REPLACE INTO mirror_sync_state(key, value) VALUES ('legacy_json_retired', '1')",
            [],
        )?;
    }
    tx.commit()?;
    if has_rows {
        let _ = conn.execute_batch("PRAGMA incremental_vacuum;");
    }
    Ok(true)
}

fn remove_legacy_json(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    }
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        let _ = std::fs::File::open(dir).and_then(|d| d.sync_all());
    }
    Ok(())
}

/// One-shot migration from legacy `mirror-sync-checkpoint.json` into SQLite.
/// Atomically commits all rows into SQLite and deletes the legacy JSON file so
/// runtime code never reads or writes JSON again.
fn migrate_legacy_json_if_present(
    conn: &mut Connection,
    legacy_path: &Path,
    expected_server_key: &str,
    fallback_server_urls: &[String],
) -> io::Result<()> {
    let bytes = match std::fs::read(legacy_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    // Legacy JSON retirement is persisted independently of mirror_sync_meta so
    // clear(), disable/no_mirror, or a previous successful migration whose JSON unlink
    // failed transiently can NEVER re-import a stale legacy JSON file on restart.
    let already_retired: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM mirror_sync_state WHERE key = 'legacy_json_retired' AND value = '1')
                 OR EXISTS(SELECT 1 FROM mirror_sync_meta WHERE singleton = 1)",
            [],
            |row| row.get(0),
        )
        .map_err(io::Error::other)?;
    if already_retired {
        remove_legacy_json(legacy_path)?;
        return Ok(());
    }
    match serde_json::from_slice::<LegacyMirrorSyncCheckpointJson>(&bytes) {
        Ok(mut legacy)
            if legacy.version == CHECKPOINT_VERSION
                && (legacy.server_key == expected_server_key
                    || fallback_server_urls
                        .iter()
                        .any(|url| url == &legacy.server_key)) =>
        {
            for known in legacy.sessions.values_mut().flatten() {
                if let Some(HistoryState::Agent(history)) = known.history.as_mut() {
                    history.trim_to_anchors();
                }
            }
            // Enforce full fsync durability before deleting the source JSON file so
            // power loss cannot lose both the JSON and the SQLite WAL commit.
            conn.execute_batch("PRAGMA synchronous = FULL;")
                .map_err(io::Error::other)?;
            let commit_result: io::Result<()> = (|| {
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(io::Error::other)?;
                tx.execute_batch(
                    "DELETE FROM mirror_sync_meta;
                     DELETE FROM mirror_sync_projects;
                     DELETE FROM mirror_sync_sessions;",
                )
                .map_err(io::Error::other)?;
                tx.execute(
                    "INSERT INTO mirror_sync_meta(singleton, version, server_key, cursor)
                     VALUES (1, ?1, ?2, ?3)",
                    params![
                        i64::from(legacy.version),
                        expected_server_key,
                        legacy.cursor.to_string(),
                    ],
                )
                .map_err(io::Error::other)?;
                tx.execute(
                    "INSERT OR REPLACE INTO mirror_sync_state(key, value) VALUES ('legacy_json_retired', '1')",
                    [],
                )
                .map_err(io::Error::other)?;
                {
                    let mut stmt = tx
                        .prepare(
                            "INSERT INTO mirror_sync_projects(project_id, payload_json)
                             VALUES (?1, ?2)",
                        )
                        .map_err(io::Error::other)?;
                    for (id, project) in &legacy.projects {
                        let payload = project
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .map_err(io::Error::other)?;
                        stmt.execute(params![id, payload])
                            .map_err(io::Error::other)?;
                    }
                }
                {
                    let mut stmt = tx
                        .prepare(
                            "INSERT INTO mirror_sync_sessions(session_id, payload_json)
                             VALUES (?1, ?2)",
                        )
                        .map_err(io::Error::other)?;
                    for (id, session) in &legacy.sessions {
                        let payload = session
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .map_err(io::Error::other)?;
                        stmt.execute(params![id, payload])
                            .map_err(io::Error::other)?;
                    }
                }
                tx.commit().map_err(io::Error::other)?;
                conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                    .map_err(io::Error::other)?;
                Ok(())
            })();
            let _ = conn.execute_batch("PRAGMA synchronous = NORMAL;");
            commit_result?;
            remove_legacy_json(legacy_path)?;
        }
        Ok(_) => {
            log::debug!(
                "discarding legacy mirror sync JSON checkpoint with mismatched version or server"
            );
            mark_legacy_json_retired(conn)?;
            remove_legacy_json(legacy_path)?;
        }
        Err(error) => {
            log::debug!("discarding corrupt legacy mirror sync JSON checkpoint: {error}");
            mark_legacy_json_retired(conn)?;
            remove_legacy_json(legacy_path)?;
        }
    }
    Ok(())
}

impl CheckpointStore {
    fn new(root: Arc<RootOwner>, server_key: String) -> Self {
        let dir = root.canonical_path();
        Self {
            db_path: dir.join(CHECKPOINT_DB_FILE),
            legacy_json_path: dir.join(LEGACY_CHECKPOINT_JSON_FILE),
            root,
            server_key,
            conn: Arc::new(Mutex::new(None)),
            persisted_cursor: None,
            last_persisted: None,
            persisted_projects: BTreeMap::new(),
            persisted_sessions: BTreeMap::new(),
            known_clean_and_retired: false,
        }
    }

    async fn load(&mut self, membership: &Membership) -> Option<LoadedCheckpoint> {
        self.known_clean_and_retired = false;
        let root = self.root.clone();
        let db_path = self.db_path.clone();
        let legacy_path = self.legacy_json_path.clone();
        let expected_server_key = self.server_key.clone();
        let fallback_urls: Vec<String> = if membership.config_sync_key.is_none() {
            membership.server_urls.clone()
        } else {
            Vec::new()
        };
        let conn_slot = self.conn.clone();
        let outcome = match tokio::task::spawn_blocking(move || {
            if let Err(error) = root.validate_current() {
                return CheckpointLoad::Io(error);
            }
            let mut guard = conn_slot.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_none() {
                match open_checkpoint_db(&db_path) {
                    Ok(conn) => *guard = Some(conn),
                    Err(error) => return CheckpointLoad::Corrupt(error.to_string()),
                }
            }
            let conn = guard.as_mut().expect("checkpoint db opened");
            if let Err(error) = migrate_legacy_json_if_present(
                conn,
                &legacy_path,
                &expected_server_key,
                &fallback_urls,
            ) {
                log::warn!("failed to migrate legacy mirror sync JSON checkpoint: {error}");
            }

            let meta: Option<(i64, String, String)> = match conn
                .query_row(
                    "SELECT version, server_key, cursor FROM mirror_sync_meta WHERE singleton = 1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
            {
                Ok(meta) => meta,
                Err(error) => return CheckpointLoad::Corrupt(error.to_string()),
            };
            let Some((version_i64, server_key, cursor_str)) = meta else {
                return CheckpointLoad::Missing;
            };
            let Ok(version) = u32::try_from(version_i64) else {
                return CheckpointLoad::Corrupt("invalid checkpoint version".into());
            };
            let Ok(cursor) = Uuid::parse_str(&cursor_str) else {
                return CheckpointLoad::Corrupt("invalid checkpoint cursor uuid".into());
            };

            let mut projects = BTreeMap::new();
            let projects_res = (|| -> Result<(), String> {
                let mut stmt = conn
                    .prepare("SELECT project_id, payload_json FROM mirror_sync_projects")
                    .map_err(|e| e.to_string())?;
                let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
                while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                    let id: String = row.get(0).map_err(|e| e.to_string())?;
                    let payload: Option<String> = row.get(1).map_err(|e| e.to_string())?;
                    let parsed = payload
                        .map(|raw| serde_json::from_str::<MirrorProject>(&raw).map(Arc::new))
                        .transpose()
                        .map_err(|e| e.to_string())?;
                    projects.insert(id, parsed);
                }
                Ok(())
            })();
            if let Err(error) = projects_res {
                return CheckpointLoad::Corrupt(error);
            }

            let mut sessions = BTreeMap::new();
            let mut trimmed = false;
            let sessions_res = (|| -> Result<(), String> {
                let mut stmt = conn
                    .prepare("SELECT session_id, payload_json FROM mirror_sync_sessions")
                    .map_err(|e| e.to_string())?;
                let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
                while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                    let id: String = row.get(0).map_err(|e| e.to_string())?;
                    let payload: Option<String> = row.get(1).map_err(|e| e.to_string())?;
                    let parsed = match payload {
                        Some(raw) => {
                            let mut known: KnownSession =
                                serde_json::from_str(&raw).map_err(|e| e.to_string())?;
                            if let Some(HistoryState::Agent(history)) = known.history.as_mut() {
                                trimmed |= history.trim_to_anchors();
                            }
                            Some(Arc::new(known))
                        }
                        None => None,
                    };
                    sessions.insert(id, parsed);
                }
                Ok(())
            })();
            if let Err(error) = sessions_res {
                return CheckpointLoad::Corrupt(error);
            }

            CheckpointLoad::Loaded {
                version,
                server_key,
                checkpoint: LoadedCheckpoint {
                    cursor,
                    projects,
                    sessions,
                },
                trimmed,
            }
        })
        .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                log::debug!("could not join derived mirror sync checkpoint loader: {error}");
                return None;
            }
        };

        match outcome {
            CheckpointLoad::Missing => None,
            CheckpointLoad::Io(error) => {
                log::debug!("could not read derived mirror sync checkpoint: {error}");
                None
            }
            CheckpointLoad::Loaded {
                version,
                server_key,
                checkpoint,
                trimmed,
            } if version == CHECKPOINT_VERSION
                && (server_key == self.server_key
                    || (membership.config_sync_key.is_none()
                        && membership.server_urls.iter().any(|url| url == &server_key))) =>
            {
                if !trimmed {
                    self.persisted_cursor = Some(checkpoint.cursor);
                    self.last_persisted = Some(Instant::now());
                    self.persisted_projects = checkpoint
                        .projects
                        .iter()
                        .map(|(k, v)| (k.clone(), v.as_ref().map(Arc::clone)))
                        .collect();
                    self.persisted_sessions = checkpoint
                        .sessions
                        .iter()
                        .map(|(k, v)| (k.clone(), v.as_ref().map(Arc::clone)))
                        .collect();
                }
                Some(checkpoint)
            }
            CheckpointLoad::Loaded { .. } => {
                log::debug!("discarding mirror sync checkpoint with mismatched version or server");
                self.clear().await;
                None
            }
            CheckpointLoad::Corrupt(error) => {
                log::debug!("discarding corrupt derived mirror sync checkpoint: {error}");
                self.clear().await;
                None
            }
        }
    }

    async fn save(
        &mut self,
        cursor: Option<Uuid>,
        projects: &BTreeMap<String, Option<Arc<MirrorProject>>>,
        sessions: &BTreeMap<String, Option<Arc<KnownSession>>>,
        force: bool,
    ) {
        let Some(cursor) = cursor else {
            return;
        };
        if self.persisted_cursor == Some(cursor) {
            return;
        }
        if !force
            && self
                .last_persisted
                .is_some_and(|at| at.elapsed() < CHECKPOINT_FLUSH_INTERVAL)
        {
            return;
        }

        let mut upserted_projects: Vec<(String, Option<Arc<MirrorProject>>)> = Vec::new();
        for (id, project) in projects {
            let prev = self.persisted_projects.get(id);
            let unchanged =
                prev.is_some_and(|prev_opt| option_arc_ptr_eq(prev_opt.as_ref(), project.as_ref()));
            if !unchanged {
                upserted_projects.push((id.clone(), project.as_ref().map(Arc::clone)));
            }
        }
        let deleted_projects: Vec<String> = self
            .persisted_projects
            .keys()
            .filter(|id| !projects.contains_key(*id))
            .cloned()
            .collect();

        let mut upserted_sessions: Vec<(String, Option<Arc<KnownSession>>)> = Vec::new();
        for (id, session) in sessions {
            let prev = self.persisted_sessions.get(id);
            let unchanged =
                prev.is_some_and(|prev_opt| option_arc_ptr_eq(prev_opt.as_ref(), session.as_ref()));
            if !unchanged {
                upserted_sessions.push((id.clone(), session.as_ref().map(Arc::clone)));
            }
        }
        let deleted_sessions: Vec<String> = self
            .persisted_sessions
            .keys()
            .filter(|id| !sessions.contains_key(*id))
            .cloned()
            .collect();

        let upserted_projects_commit = upserted_projects.clone();
        let deleted_projects_commit = deleted_projects.clone();
        let upserted_sessions_commit = upserted_sessions.clone();
        let deleted_sessions_commit = deleted_sessions.clone();

        if let Err(error) = write_checkpoint_delta(
            self.root.clone(),
            self.db_path.clone(),
            self.conn.clone(),
            self.server_key.clone(),
            cursor,
            upserted_projects,
            deleted_projects,
            upserted_sessions,
            deleted_sessions,
        )
        .await
        {
            log::warn!("failed to persist derived mirror sync checkpoint: {error}");
            return;
        }
        for id in deleted_projects_commit {
            self.persisted_projects.remove(&id);
        }
        for (id, project) in upserted_projects_commit {
            self.persisted_projects.insert(id, project);
        }
        for id in deleted_sessions_commit {
            self.persisted_sessions.remove(&id);
        }
        for (id, session) in upserted_sessions_commit {
            self.persisted_sessions.insert(id, session);
        }
        self.persisted_cursor = Some(cursor);
        self.last_persisted = Some(Instant::now());
        self.known_clean_and_retired = false;
    }

    /// Permanently retire any legacy JSON checkpoint file even when mirror sync is
    /// disabled (`membership.no_mirror`) so re-enabling later cannot revive stale JSON.
    async fn retire_legacy_json(&mut self) {
        let root = self.root.clone();
        let db_path = self.db_path.clone();
        let legacy_path = self.legacy_json_path.clone();
        let conn_slot = self.conn.clone();
        let result = tokio::task::spawn_blocking(move || -> io::Result<()> {
            root.validate_current()?;
            if !legacy_path.exists() {
                return Ok(());
            }
            let mut guard = conn_slot.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_none() {
                *guard = Some(open_checkpoint_db(&db_path).map_err(io::Error::other)?);
            }
            if let Some(conn) = guard.as_mut() {
                mark_legacy_json_retired(conn)?;
            }
            remove_legacy_json(&legacy_path)?;
            Ok(())
        })
        .await;
        if let Err(error) = result.map_err(io::Error::other).and_then(|inner| inner) {
            log::warn!("failed to retire legacy mirror sync JSON checkpoint: {error}");
        }
    }

    async fn clear(&mut self) {
        self.persisted_cursor = None;
        self.last_persisted = None;
        self.persisted_projects.clear();
        self.persisted_sessions.clear();
        if self.known_clean_and_retired {
            return;
        }
        let root = self.root.clone();
        let db_path = self.db_path.clone();
        let legacy_path = self.legacy_json_path.clone();
        let conn_slot = self.conn.clone();
        let result = tokio::task::spawn_blocking(move || -> io::Result<bool> {
            root.validate_current()?;
            let legacy_exists = legacy_path.exists();
            let mut guard = conn_slot.lock().unwrap_or_else(|e| e.into_inner());
            let cleared_in_place = match guard.as_mut() {
                Some(conn) => clear_checkpoint_db(conn).is_ok(),
                None if db_path.exists() || legacy_exists => open_checkpoint_db(&db_path)
                    .and_then(|mut conn| {
                        let _ = clear_checkpoint_db(&mut conn)?;
                        *guard = Some(conn);
                        Ok(())
                    })
                    .is_ok(),
                None => true,
            };
            let mut legacy_removed = true;
            if legacy_exists && let Err(error) = remove_legacy_json(&legacy_path) {
                log::warn!("failed to remove legacy mirror sync JSON during clear: {error}");
                legacy_removed = false;
            }
            if !cleared_in_place {
                *guard = None;
                for suffix in ["", "-wal", "-shm", "-journal"] {
                    let mut p = db_path.as_os_str().to_os_string();
                    p.push(suffix);
                    let _ = std::fs::remove_file(PathBuf::from(p));
                }
                // Only recreate the DB to persist retirement if the legacy JSON file still
                // could not be unlinked; otherwise keep the corrupt DB file cleanly removed.
                if legacy_path.exists()
                    && let Ok(mut conn) = open_checkpoint_db(&db_path)
                {
                    let _ = mark_legacy_json_retired(&mut conn);
                    *guard = Some(conn);
                }
            }
            Ok(cleared_in_place && legacy_removed && !legacy_path.exists())
        })
        .await;
        match result.map_err(io::Error::other).and_then(|inner| inner) {
            Ok(clean) => self.known_clean_and_retired = clean,
            Err(error) => {
                log::debug!("failed to clear derived mirror sync checkpoint: {error}");
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn write_checkpoint_delta(
    root: Arc<RootOwner>,
    db_path: PathBuf,
    conn_slot: Arc<Mutex<Option<Connection>>>,
    server_key: String,
    cursor: Uuid,
    upserted_projects: Vec<(String, Option<Arc<MirrorProject>>)>,
    deleted_projects: Vec<String>,
    upserted_sessions: Vec<(String, Option<Arc<KnownSession>>)>,
    deleted_sessions: Vec<String>,
) -> io::Result<()> {
    tokio::task::spawn_blocking(move || -> io::Result<()> {
        root.validate_current()?;
        let encoded_projects: Vec<(String, Option<String>)> = upserted_projects
            .iter()
            .map(|(id, project)| {
                let json = project
                    .as_deref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(io::Error::other)?;
                Ok((id.clone(), json))
            })
            .collect::<io::Result<_>>()?;
        let encoded_sessions: Vec<(String, Option<String>)> = upserted_sessions
            .iter()
            .map(|(id, session)| {
                let json = session
                    .as_deref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(io::Error::other)?;
                Ok((id.clone(), json))
            })
            .collect::<io::Result<_>>()?;

        let mut guard = conn_slot.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            *guard = Some(open_checkpoint_db(&db_path).map_err(io::Error::other)?);
        }
        let conn = guard.as_mut().expect("checkpoint db opened");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        tx.execute(
            "INSERT INTO mirror_sync_meta(singleton, version, server_key, cursor)
             VALUES (1, ?1, ?2, ?3)
             ON CONFLICT(singleton) DO UPDATE SET
                 version = excluded.version,
                 server_key = excluded.server_key,
                 cursor = excluded.cursor",
            params![
                i64::from(CHECKPOINT_VERSION),
                server_key,
                cursor.to_string()
            ],
        )
        .map_err(io::Error::other)?;
        if !deleted_projects.is_empty() {
            let mut stmt = tx
                .prepare_cached("DELETE FROM mirror_sync_projects WHERE project_id = ?1")
                .map_err(io::Error::other)?;
            for id in &deleted_projects {
                stmt.execute([id]).map_err(io::Error::other)?;
            }
        }
        if !encoded_projects.is_empty() {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO mirror_sync_projects(project_id, payload_json)
                     VALUES (?1, ?2)
                     ON CONFLICT(project_id) DO UPDATE SET payload_json = excluded.payload_json",
                )
                .map_err(io::Error::other)?;
            for (id, payload) in &encoded_projects {
                stmt.execute(params![id, payload])
                    .map_err(io::Error::other)?;
            }
        }
        if !deleted_sessions.is_empty() {
            let mut stmt = tx
                .prepare_cached("DELETE FROM mirror_sync_sessions WHERE session_id = ?1")
                .map_err(io::Error::other)?;
            for id in &deleted_sessions {
                stmt.execute([id]).map_err(io::Error::other)?;
            }
        }
        if !encoded_sessions.is_empty() {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO mirror_sync_sessions(session_id, payload_json)
                     VALUES (?1, ?2)
                     ON CONFLICT(session_id) DO UPDATE SET payload_json = excluded.payload_json",
                )
                .map_err(io::Error::other)?;
            for (id, payload) in &encoded_sessions {
                stmt.execute(params![id, payload])
                    .map_err(io::Error::other)?;
            }
        }
        tx.commit().map_err(io::Error::other)?;
        Ok(())
    })
    .await
    .map_err(io::Error::other)?
}

pub(super) async fn run(
    host: &Host,
    store: &RootStore,
    socket: &Path,
    client: &MakaServerClient,
    membership: &Membership,
    stop: &CancellationToken,
) {
    let root = host.root_owner().clone();
    let settings_path = root.canonical_path().join("mirror.json");
    let fallback_key = client.server_url();
    let server_key = membership
        .config_sync_key
        .as_deref()
        .unwrap_or(fallback_key.as_str())
        .to_owned();
    let mut checkpoint_store = CheckpointStore::new(root, server_key);
    let hydrated = if membership.no_mirror {
        checkpoint_store.retire_legacy_json().await;
        None
    } else {
        checkpoint_store.load(membership).await
    };
    let (cursor, projects, sessions) = match hydrated {
        Some(checkpoint) => (
            Some(checkpoint.cursor),
            checkpoint.projects,
            checkpoint.sessions,
        ),
        None => (None, BTreeMap::new(), BTreeMap::new()),
    };
    let mut source = None;
    let mut publisher = Publisher {
        client,
        token: &membership.host_token,
        cursor,
        projects,
        sessions,
        supports_history_digests: false,
        reconciling: false,
        remote_history_digests: BTreeMap::new(),
        failed_sessions: BTreeMap::new(),
        settings: None,
        server_policy: MirrorSyncPolicy::default(),
        project_refresh: Instant::now(),
        catalog_dirty: true,
        synced_catalog_revision: None,
        project_records: Vec::new(),
        checkpoint: Some(checkpoint_store),
    };
    let mut delay = SYNC_INTERVAL;
    loop {
        let result = stop
            .run_until_cancelled(async {
                let cursor_at_tick_start = publisher.cursor;
                let settings = if membership.no_mirror {
                    Settings {
                        disabled: true,
                        ..Settings::default()
                    }
                } else {
                    Settings::read(&settings_path).await?
                };
                let status = publisher.reconcile().await?;
                if settings.disabled {
                    if status {
                        publisher.disable().await?;
                    } else {
                        publisher.reset_local_state().await;
                    }
                    source = None;
                    return Ok(());
                }
                if publisher.server_policy.paused && publisher.sessions.is_empty() {
                    source = None;
                    return Ok(());
                }
                if source.is_none() {
                    source = Some(
                        Source::open(store, socket, host.epoch(), &settings_path, stop).await?,
                    );
                }
                let source = source.as_mut().expect("opened mirror source");
                let step = if publisher.server_policy.paused {
                    publisher.retract_while_paused(source, settings).await
                } else {
                    publisher.refresh(source, settings, status).await
                };
                // Flush throttled checkpoints immediately once activity settles on an idle tick.
                let settled = step.is_ok() && publisher.cursor == cursor_at_tick_start;
                publisher.persist_checkpoint(settled).await;
                step
            })
            .await;
        match result {
            // Do not persist a checkpoint when cancelled mid-tick: an in-flight session push
            // may have advanced self.cursor before updating self.sessions.
            None => return,
            Some(Ok(())) => delay = SYNC_INTERVAL,
            Some(Err(error)) => {
                log::debug!("Maka Server mirror sync deferred: {error}");
                delay = (delay * 2).min(Duration::from_secs(20));
            }
        }
        tokio::select! {
            () = stop.cancelled() => {
                publisher.persist_checkpoint(true).await;
                return;
            }
            () = tokio::time::sleep(delay) => {}
        }
    }
}

struct Source<'a> {
    root: &'a RootStore,
    socket: &'a Path,
    epoch: Uuid,
    settings_path: &'a Path,
    data: DataWriter,
    owner: RunOwner,
    prefix: String,
    catalog: SessionCatalog,
    changes: watch::Receiver<()>,
}

impl<'a> Source<'a> {
    async fn open(
        store: &'a RootStore,
        socket: &'a Path,
        epoch: Uuid,
        settings_path: &'a Path,
        stop: &CancellationToken,
    ) -> Result<Self, HostError> {
        let mut client = Client::connect_internal(socket, epoch).await?;
        let instance = client
            .catalogue()
            .select(ENDPOINT)?
            .description()
            .provider
            .clone();
        let source = client.source();
        let prefix = instance_prefix(&source.state_domain, source.deployment, &instance);
        let owner = RunOwner {
            deployment: source.deployment,
            namespace: instance,
        };
        client.close().await?;
        let data = store.data_writer()?;
        let catalog = SessionCatalog::new(data.clone(), owner.clone(), prefix.clone())?
            .with_cancellation(stop.clone());
        let changes = data.subscribe_changes()?;
        Ok(Self {
            root: store,
            socket,
            epoch,
            settings_path,
            data,
            owner,
            prefix,
            catalog,
            changes,
        })
    }

    async fn catalog_revision(&self) -> Result<String, HostError> {
        Ok(self
            .catalog
            .revision_by_id(Some(self.prefix.clone()))
            .await?)
    }

    async fn catalog(
        &self,
        settings: &Settings,
    ) -> Result<(BTreeMap<String, CatalogEntry>, String), HostError> {
        let mut after_id = None;
        let mut revision = None;
        let mut sessions = BTreeMap::new();
        loop {
            let page = self
                .catalog
                .page_by_id(Some(self.prefix.clone()), revision, after_id, 256)
                .await?;
            for record in page.sessions {
                let configuration = serde_json::from_value::<StoredSessionConfiguration>(
                    record.metadata.configuration.clone(),
                )?;
                if settings.permits(&record.metadata.id, &configuration) {
                    let room_revision = record.room_revision;
                    let item = CatalogSession::new(record, configuration)?;
                    sessions.insert(
                        item.session.session_id.clone(),
                        CatalogEntry {
                            item,
                            room_revision,
                        },
                    );
                }
            }
            let Some(next) = page.next_after_id else {
                return Ok((sessions, page.revision));
            };
            after_id = Some(next);
            revision = Some(page.revision);
        }
    }

    async fn permits(&self, id: &str) -> Result<bool, HostError> {
        let settings = Settings::read(self.settings_path).await?;
        let metadata = self
            .root
            .get_session::<StoredSessionConfiguration>(id)
            .await?;
        Ok(metadata.is_some_and(|metadata| settings.permits(id, &metadata.configuration)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CatalogEntry {
    item: CatalogSession,
    room_revision: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogSession {
    session: MirrorSession,
    revision: u64,
    tail: Option<String>,
    late_evidence: bool,
    late_sequence: Option<u64>,
}

impl CatalogSession {
    fn new(record: Record, configuration: StoredSessionConfiguration) -> Result<Self, HostError> {
        let metadata = record.metadata;
        let binding = metadata
            .workspace_binding
            .ok_or("Agent session has no workspace binding")?;
        let workspace =
            serde_json::from_value::<maka_agent_api::contract::Workspace>(binding.workspace)?;
        let activity = if record.status.pending_interaction_since.is_some() {
            MirrorActivity::Waiting
        } else if record.status.working {
            MirrorActivity::Working
        } else {
            MirrorActivity::Idle
        };
        let updated_at_ms = record
            .last_message
            .as_ref()
            .map_or(metadata.updated_at, |message| {
                metadata.updated_at.max(message.recorded_at)
            });
        Ok(Self {
            session: MirrorSession {
                session_id: metadata.id,
                project_id: workspace.project_id.map(|id| id.to_string()),
                title: configuration.title,
                kind: if record.is_room {
                    MirrorSessionKind::Room
                } else {
                    MirrorSessionKind::Agent
                },
                activity,
                archived: metadata.archived,
                pending_approvals_count: 0,
                updated_at_ms,
            },
            revision: metadata.revision,
            tail: record.last_message.map(|message| message.tail_message_id),
            late_evidence: record.status.late_evidence,
            late_sequence: record.status.latest.map(|run| run.late_sequence),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KnownSession {
    item: CatalogSession,
    approvals_revision: Option<u64>,
    history: Option<HistoryState>,
}

pub(super) enum SyncStepError {
    Session(HostError),
    Transport(HostError),
}

impl SyncStepError {
    fn into_host_error(self) -> HostError {
        match self {
            Self::Session(error) | Self::Transport(error) => error,
        }
    }
}

struct FailedSession {
    item: CatalogSession,
    room_revision: Option<u64>,
    approvals_revision: Option<u64>,
    attempts: u32,
    next_retry_at: Instant,
}

struct Publisher<'a> {
    client: &'a MakaServerClient,
    token: &'a str,
    cursor: Option<Uuid>,
    projects: BTreeMap<String, Option<Arc<MirrorProject>>>,
    sessions: BTreeMap<String, Option<Arc<KnownSession>>>,
    pub(super) supports_history_digests: bool,
    reconciling: bool,
    remote_history_digests: BTreeMap<String, String>,
    failed_sessions: BTreeMap<String, FailedSession>,
    settings: Option<Settings>,
    server_policy: MirrorSyncPolicy,
    project_refresh: Instant,
    catalog_dirty: bool,
    synced_catalog_revision: Option<String>,
    project_records: Vec<ProjectRecord>,
    checkpoint: Option<CheckpointStore>,
}

impl Publisher<'_> {
    async fn reconcile(&mut self) -> Result<bool, HostError> {
        let status = self.client.mirror_sync(self.token, self.cursor).await?;
        self.supports_history_digests = status.supports_history_digests;
        let next_policy = status.policy.unwrap_or_default();
        if next_policy != self.server_policy {
            self.server_policy = next_policy;
            self.catalog_dirty = true;
            self.synced_catalog_revision = None;
        }
        if let Some(inventory) = status.inventory {
            self.cursor = status.cursor;
            self.projects = inventory
                .project_ids
                .into_iter()
                .map(|id| (id, None))
                .collect();
            self.sessions = inventory
                .session_ids
                .into_iter()
                .map(|id| (id, None))
                .collect();
            self.remote_history_digests = inventory.history_digests;
            self.reconciling = !self.remote_history_digests.is_empty();
            self.failed_sessions.clear();
            self.project_refresh = Instant::now();
            self.catalog_dirty = true;
            self.synced_catalog_revision = None;
            self.clear_checkpoint().await;
        }
        Ok(status.mirror_enabled)
    }

    async fn send(&mut self, delta: MirrorDelta) -> Result<(), HostError> {
        let cursor = Uuid::new_v4();
        let reply = self
            .client
            .mirror_push(
                self.token,
                &MirrorPush::Update {
                    previous_cursor: self.cursor,
                    cursor,
                    delta: Box::new(delta),
                },
            )
            .await?;
        match reply {
            MirrorPushed::Applied { cursor: accepted } if accepted == cursor => {
                self.cursor = Some(accepted);
                Ok(())
            }
            MirrorPushed::CursorMismatch { .. } => Err("Maka Server mirror cursor changed".into()),
            _ => Err("unexpected Maka Server mirror push response".into()),
        }
    }

    async fn disable(&mut self) -> Result<(), HostError> {
        let reply = self
            .client
            .mirror_push(
                self.token,
                &MirrorPush::Disable {
                    previous_cursor: self.cursor,
                },
            )
            .await?;
        if !matches!(reply, MirrorPushed::Disabled) {
            return Err("unexpected Maka Server mirror disable response".into());
        }
        self.reset_local_state().await;
        Ok(())
    }

    async fn reset_local_state(&mut self) {
        self.cursor = None;
        self.projects.clear();
        self.sessions.clear();
        self.reconciling = false;
        self.remote_history_digests.clear();
        self.failed_sessions.clear();
        self.catalog_dirty = true;
        self.synced_catalog_revision = None;
        self.clear_checkpoint().await;
    }

    async fn persist_checkpoint(&mut self, force: bool) {
        if self.reconciling {
            return;
        }
        if let Some(store) = self.checkpoint.as_mut() {
            store
                .save(self.cursor, &self.projects, &self.sessions, force)
                .await;
        }
    }

    async fn clear_checkpoint(&mut self) {
        if let Some(store) = self.checkpoint.as_mut() {
            store.clear().await;
        }
    }

    async fn resolve_catalog_dirty(
        &mut self,
        source: &Source<'_>,
        force: bool,
        data_changed: bool,
    ) -> Result<(), HostError> {
        if force {
            self.catalog_dirty = true;
        } else if !self.catalog_dirty && data_changed {
            let revision = match source.catalog_revision().await {
                Ok(revision) => revision,
                Err(error) => {
                    self.catalog_dirty = true;
                    return Err(error);
                }
            };
            if self.synced_catalog_revision.as_deref() != Some(revision.as_str()) {
                self.catalog_dirty = true;
            }
        }
        Ok(())
    }

    async fn retract_while_paused(
        &mut self,
        source: &mut Source<'_>,
        settings: Settings,
    ) -> Result<(), HostError> {
        let settings_changed = self.settings.as_ref() != Some(&settings);
        let data_changed = source.changes.has_changed()?;
        if data_changed {
            source.changes.borrow_and_update();
        }
        self.resolve_catalog_dirty(source, settings_changed, data_changed)
            .await?;
        if self.catalog_dirty {
            let (local_permitted, catalog_rev) = source.catalog(&settings).await?;
            let removed: Vec<_> = self
                .sessions
                .keys()
                .filter(|id| !local_permitted.contains_key(*id))
                .cloned()
                .collect();
            self.remove_sessions(&removed).await?;
            self.failed_sessions
                .retain(|id, _| local_permitted.contains_key(id));
            self.catalog_dirty = false;
            self.synced_catalog_revision = Some(catalog_rev);
        }
        self.settings = Some(settings);
        Ok(())
    }

    async fn refresh(
        &mut self,
        source: &mut Source<'_>,
        settings: Settings,
        enabled: bool,
    ) -> Result<(), HostError> {
        let settings_changed = self.settings.as_ref() != Some(&settings);
        let previous_cursor = self.cursor;
        let data_changed = source.changes.has_changed()?;
        if data_changed {
            source.changes.borrow_and_update();
        }
        let now = Instant::now();
        let retry_due = self
            .failed_sessions
            .values()
            .any(|failed| failed.next_retry_at <= now);
        self.resolve_catalog_dirty(
            source,
            settings_changed || !enabled || retry_due,
            data_changed,
        )
        .await?;
        let mut full_catalog_rev = None;
        let mut sessions = None;
        if self.catalog_dirty {
            let excluded = self
                .sessions
                .keys()
                .filter(|id| settings.excluded_session_ids.contains(*id))
                .cloned()
                .collect::<Vec<_>>();
            self.remove_sessions(&excluded).await?;
            let (local_permitted, catalog_rev) = source.catalog(&settings).await?;
            // Only emit removals for sessions deleted or excluded locally; server-side retention
            // policies are enforced using the server's own clock so a skewed Host clock cannot
            // delete unexpired mirrored copies.
            let removed: Vec<_> = self
                .sessions
                .keys()
                .filter(|id| !local_permitted.contains_key(*id))
                .cloned()
                .collect();
            self.remove_sessions(&removed).await?;
            self.failed_sessions
                .retain(|id, _| local_permitted.contains_key(id));
            full_catalog_rev = Some(catalog_rev);
            sessions = Some(local_permitted.into_values().collect::<Vec<_>>());
        } else if data_changed {
            // Non-catalog writes (tool calls, cells, usage, recall, plugin_data) do not bump
            // catalog revisions; only live Agent sessions can produce new mid-run history facts.
            // Exclude backed-off failed_sessions so stale Working snapshots cannot overwrite
            // pending newer states (e.g. Waiting + approvals) awaiting retry_due.
            let live_sessions: Vec<CatalogEntry> = self
                .sessions
                .iter()
                .filter(|(id, _)| !self.failed_sessions.contains_key(*id))
                .filter_map(|(_, known)| known.as_deref())
                .filter(|known| {
                    known.item.session.kind == MirrorSessionKind::Agent
                        && (known.item.session.activity == MirrorActivity::Working
                            || known.item.late_evidence)
                })
                .map(|known| CatalogEntry {
                    item: known.item.clone(),
                    room_revision: None,
                })
                .collect();
            if !live_sessions.is_empty() {
                sessions = Some(live_sessions);
            }
        }
        let refresh_projects = self.project_refresh <= Instant::now() || settings_changed;
        if refresh_projects || self.catalog_dirty || data_changed {
            let project_result: Result<(), HostError> = async {
                let records = source
                    .root
                    .projects_with_identity_prefix(&format!("{}project:", source.prefix))
                    .await?;
                if refresh_projects || self.project_records != records {
                    self.refresh_projects(&records, &source.prefix, &settings)
                        .await?;
                    self.project_records = records;
                    self.project_refresh = Instant::now() + PROJECT_REFRESH;
                }
                Ok(())
            }
            .await;
            if let Err(error) = project_result {
                if data_changed {
                    self.catalog_dirty = true;
                }
                return Err(error);
            }
        }
        if let Some(sessions) = sessions {
            let full_scan = full_catalog_rev.is_some();
            if full_scan {
                self.catalog_dirty = false;
            }
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
            let mut agent_client: Option<Client> = None;
            let loop_result: Result<(), HostError> = async {
                for entry in sessions {
                    let CatalogEntry {
                        item,
                        room_revision,
                    } = entry;
                    let already_mirrored = self.sessions.contains_key(&item.session.session_id);
                    let active = item.session.activity != MirrorActivity::Idle;
                    // Only skip uploading sessions that are not yet on the server; for already-mirrored
                    // sessions, always deliver metadata updates (such as archiving) so the server
                    // enforces policy with its own clock and rotates synced_cursor on deletion.
                    if !already_mirrored
                        && !self.server_policy.permits_session(
                            &item.session.session_id,
                            item.session.archived,
                            active,
                            item.session.updated_at_ms,
                            now_ms,
                        )
                    {
                        self.failed_sessions.remove(&item.session.session_id);
                        continue;
                    }
                    let session_id = item.session.session_id.clone();
                    let current_approvals_revision = if item.session.activity
                        == MirrorActivity::Waiting
                        && self.failed_sessions.contains_key(&session_id)
                    {
                        InteractionsStore::new(source.data.clone())
                            .pending(&session_id)
                            .await
                            .ok()
                            .map(|page| page.revision)
                    } else {
                        None
                    };
                    if self
                        .failed_sessions
                        .get(&session_id)
                        .is_some_and(|failed| {
                            failed.item == item
                                && failed.room_revision == room_revision
                                && failed.next_retry_at > now
                                && (item.session.activity != MirrorActivity::Waiting
                                    || failed.approvals_revision == current_approvals_revision)
                        })
                    {
                        continue;
                    }
                    let snapshot = item.clone();
                    let mut synced_approvals_revision = None;
                    match self
                        .refresh_session(
                            source,
                            &mut agent_client,
                            item,
                            room_revision,
                            &mut synced_approvals_revision,
                        )
                        .await
                    {
                        Ok(()) => {
                            self.failed_sessions.remove(&session_id);
                            self.persist_checkpoint(false).await;
                        }
                        Err(SyncStepError::Transport(error)) => return Err(error),
                        Err(SyncStepError::Session(error)) => {
                            let attempts = self
                                .failed_sessions
                                .get(&session_id)
                                .filter(|failed| {
                                    failed.item == snapshot
                                        && failed.room_revision == room_revision
                                        && failed.approvals_revision == synced_approvals_revision
                                })
                                .map_or(1, |failed| failed.attempts.saturating_add(1));
                            let backoff = SESSION_RETRY_BASE
                                .saturating_mul(1u32 << (attempts - 1).min(4))
                                .min(SESSION_RETRY_MAX);
                            log::warn!(
                                "Maka Server mirror sync skipped failing session {session_id} (retry in {}s): {error}",
                                backoff.as_secs()
                            );
                            self.failed_sessions.insert(
                                session_id,
                                FailedSession {
                                    item: snapshot,
                                    room_revision,
                                    approvals_revision: synced_approvals_revision,
                                    attempts,
                                    next_retry_at: Instant::now() + backoff,
                                },
                            );
                        }
                    }
                }
                Ok(())
            }
            .await;
            if let Some(mut client) = agent_client {
                let _ = client.close().await;
            }
            if let Err(error) = loop_result {
                self.catalog_dirty = true;
                if full_scan {
                    self.synced_catalog_revision = None;
                }
                return Err(error);
            }
            if let Some(catalog_rev) = full_catalog_rev {
                self.reconciling = false;
                self.remote_history_digests
                    .retain(|id, _| self.failed_sessions.contains_key(id));
                if !self.catalog_dirty {
                    self.synced_catalog_revision = Some(catalog_rev);
                }
            }
        }
        if self.cursor.is_none() || !enabled && self.cursor == previous_cursor {
            self.send(MirrorDelta::default()).await?;
        }
        self.settings = Some(settings);
        Ok(())
    }

    async fn refresh_projects(
        &mut self,
        records: &[ProjectRecord],
        prefix: &str,
        settings: &Settings,
    ) -> Result<(), HostError> {
        let current = project::collect(records, prefix, &settings.project_groups).await?;
        let removed: Vec<_> = self
            .projects
            .keys()
            .filter(|id| !current.contains_key(*id))
            .cloned()
            .collect();
        for ids in removed.chunks(128) {
            self.send(MirrorDelta {
                removed_project_ids: ids.to_vec(),
                ..Default::default()
            })
            .await?;
            for id in ids {
                self.projects.remove(id);
            }
        }
        let changed: Vec<_> = current
            .into_values()
            .filter(|project| {
                self.projects
                    .get(&project.project_id)
                    .and_then(|existing| existing.as_deref())
                    != Some(project)
            })
            .collect();
        for projects in changed.chunks(32) {
            self.send(MirrorDelta {
                projects: projects.to_vec(),
                ..Default::default()
            })
            .await?;
            self.projects.extend(
                projects
                    .iter()
                    .map(|project| (project.project_id.clone(), Some(Arc::new(project.clone())))),
            );
        }
        Ok(())
    }

    async fn refresh_session(
        &mut self,
        source: &Source<'_>,
        agent_client: &mut Option<Client>,
        mut item: CatalogSession,
        room_revision: Option<u64>,
        synced_approvals_revision: &mut Option<u64>,
    ) -> Result<(), SyncStepError> {
        let id = item.session.session_id.clone();
        let cursor_before = self.cursor;
        // Retain the old read fences only while no partial delta has reached the server.
        let mut old = self.sessions.get_mut(&id).and_then(Option::take);
        match self
            .update_session(
                source,
                agent_client,
                &mut item,
                room_revision,
                old.as_mut().map(Arc::make_mut),
                synced_approvals_revision,
            )
            .await
        {
            Ok(Some((history, approvals_revision))) => {
                self.remote_history_digests.remove(&id);
                let history =
                    history.or_else(|| old.and_then(|known| Arc::unwrap_or_clone(known).history));
                self.sessions.insert(
                    id,
                    Some(Arc::new(KnownSession {
                        item,
                        approvals_revision,
                        history,
                    })),
                );
                Ok(())
            }
            Ok(None) => {
                self.remote_history_digests.remove(&id);
                self.sessions.remove(&id);
                self.catalog_dirty = true;
                self.synced_catalog_revision = None;
                Ok(())
            }
            Err(error) => {
                if self.cursor == cursor_before {
                    if let Some(slot) = self.sessions.get_mut(&id) {
                        *slot = old;
                    }
                } else {
                    // Partial deltas already advanced the server cursor; mark this session
                    // unknown so the next refresh or restart forces full reconciliation.
                    self.remote_history_digests.remove(&id);
                    self.sessions.insert(id, None);
                    self.catalog_dirty = true;
                    self.synced_catalog_revision = None;
                }
                Err(error)
            }
        }
    }

    async fn update_session(
        &mut self,
        source: &Source<'_>,
        agent_client: &mut Option<Client>,
        item: &mut CatalogSession,
        room_revision: Option<u64>,
        old: Option<&mut KnownSession>,
        synced_approvals_revision: &mut Option<u64>,
    ) -> Result<Option<(Option<HistoryState>, Option<u64>)>, SyncStepError> {
        let id = &item.session.session_id;
        let previous_approvals = old.as_deref().and_then(|known| known.approvals_revision);
        let (approvals_revision, approvals) = if old.is_none()
            || item.session.activity == MirrorActivity::Waiting
            || old
                .as_deref()
                .is_some_and(|known| known.item.session.pending_approvals_count != 0)
        {
            approvals(source, id, previous_approvals)
                .await
                .map_err(SyncStepError::Session)?
        } else {
            (None, None)
        };
        item.session.pending_approvals_count =
            match &approvals {
                Some(snapshot) => snapshot.entries.len().try_into().map_err(
                    |error: std::num::TryFromIntError| SyncStepError::Session(error.into()),
                )?,
                None => old
                    .as_deref()
                    .map_or(0, |known| known.item.session.pending_approvals_count),
            };
        let needs_metadata = old
            .as_deref()
            .is_none_or(|known| known.item.session != item.session);
        let needs_history = old.as_deref().is_none_or(|known| {
            let room_changed = match (&item.session.kind, known.history.as_ref()) {
                (MirrorSessionKind::Room, Some(HistoryState::Room(history))) => {
                    room_revision != Some(history.cut.revision)
                }
                (MirrorSessionKind::Room, _) => true,
                _ => false,
            };
            known.history.is_none()
                || room_changed
                || item.session.activity == MirrorActivity::Working
                || known.item.session.activity == MirrorActivity::Working
                || item.revision != known.item.revision
                || item.tail != known.item.tail
                || item.late_evidence
                || item.late_sequence != known.item.late_sequence
                || item.session.updated_at_ms != known.item.session.updated_at_ms
        });
        if !needs_metadata && !needs_history && approvals.is_none() {
            return Ok(Some((None, approvals_revision)));
        }
        if !source.permits(id).await.map_err(SyncStepError::Transport)? {
            self.remove_session(id)
                .await
                .map_err(SyncStepError::Transport)?;
            return Ok(None);
        }
        if needs_metadata || approvals.is_some() {
            self.send(MirrorDelta {
                sessions: needs_metadata
                    .then(|| item.session.clone())
                    .into_iter()
                    .collect(),
                approvals,
                ..Default::default()
            })
            .await
            .map_err(SyncStepError::Transport)?;
        }
        *synced_approvals_revision = approvals_revision;
        let history = if needs_history {
            let previous = old.and_then(|known| known.history.as_mut());
            let remote_digest = if previous.is_none() {
                self.remote_history_digests.get(id).cloned()
            } else {
                None
            };
            match self
                .history(
                    source,
                    agent_client,
                    &item.session,
                    previous,
                    remote_digest.as_deref(),
                )
                .await?
            {
                HistoryUpdate::Published(state) => Some(state),
                HistoryUpdate::Unchanged => None,
                HistoryUpdate::Excluded => {
                    self.remove_session(id)
                        .await
                        .map_err(SyncStepError::Transport)?;
                    return Ok(None);
                }
            }
        } else {
            None
        };
        Ok(Some((history, approvals_revision)))
    }

    async fn remove_session(&mut self, id: &str) -> Result<(), HostError> {
        self.send(MirrorDelta {
            removed_session_ids: vec![id.to_owned()],
            ..Default::default()
        })
        .await
    }

    async fn remove_sessions(&mut self, removed: &[String]) -> Result<(), HostError> {
        for ids in removed.chunks(128) {
            self.send(MirrorDelta {
                removed_session_ids: ids.to_vec(),
                ..Default::default()
            })
            .await?;
            for id in ids {
                self.sessions.remove(id);
                self.remote_history_digests.remove(id);
                self.failed_sessions.remove(id);
            }
        }
        Ok(())
    }
}

async fn approvals(
    source: &Source<'_>,
    id: &str,
    previous: Option<u64>,
) -> Result<(Option<u64>, Option<MirrorApprovals>), HostError> {
    let store = InteractionsStore::new(source.data.clone());
    let mut page = store.pending(id).await?;
    let revision = page.revision;
    if previous == Some(revision) {
        return Ok((previous, None));
    }
    let mut entries = Vec::new();
    loop {
        entries.extend(page.records.into_iter().filter_map(|record| {
            let summary = match record.request {
                InteractionRequest::SessionApproval { .. } => "Session approval".to_owned(),
                InteractionRequest::ServiceApproval {
                    service, method, ..
                } => format!("Approve {service}.{method}"),
                InteractionRequest::Permissions { .. } => "Workspace permissions".to_owned(),
                InteractionRequest::ClientCapability { target, .. } => {
                    format!("Approve {}", target.tool_name)
                }
                InteractionRequest::Historical { .. } => return None,
                InteractionRequest::SystemPermission { application, .. } => {
                    format!("System permissions for {application}")
                }
                InteractionRequest::HumanHandover { reason, .. } => reason.clone(),
                InteractionRequest::Question { .. } | InteractionRequest::Form { .. } => {
                    return None;
                }
            };
            Some(MirrorApproval {
                request_id: record.request_id,
                summary,
                created_at_ms: record.created_at,
            })
        }));
        let Some(after) = page.next else { break };
        page = store.pending_page(id, Some(after), 256).await?;
        if page.revision != revision {
            return Err(format!(
                "pending approvals changed from revision {revision} to {}",
                page.revision
            )
            .into());
        }
    }
    Ok((
        Some(revision),
        Some(MirrorApprovals {
            session_id: id.to_owned(),
            entries,
        }),
    ))
}

pub(super) async fn query<T: DeserializeOwned>(
    client: &Client,
    method: &str,
    input: Value,
) -> Result<T, HostError> {
    query_step(client, method, input)
        .await
        .map_err(SyncStepError::into_host_error)
}

pub(super) async fn query_step<T: DeserializeOwned>(
    client: &Client,
    method: &str,
    input: Value,
) -> Result<T, SyncStepError> {
    let mut call = client
        .call(ENDPOINT, method.into(), input, Default::default())
        .await
        .map_err(|error| SyncStepError::Transport(error.into()))?;
    call.start()
        .await
        .map_err(|error| SyncStepError::Transport(error.into()))?;
    match call
        .receive()
        .await
        .map_err(|error| SyncStepError::Transport(error.into()))?
    {
        Reply::Finished { result, cleanup } => {
            cleanup.map_err(|error| SyncStepError::Transport(error.into()))?;
            let value = result.map_err(|error| SyncStepError::Session(error.into()))?;
            serde_json::from_value(value).map_err(|error| SyncStepError::Session(error.into()))
        }
        Reply::Aborted { reason, cleanup } => {
            cleanup.map_err(|error| SyncStepError::Transport(error.into()))?;
            Err(SyncStepError::Session(reason.into()))
        }
        _ => {
            call.close()
                .await
                .map_err(|error| SyncStepError::Transport(error.into()))?;
            Err(SyncStepError::Transport(
                format!("unexpected reply for Agent {method}").into(),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use history::{AgentHistory, Checkpoint, RoomCut, RoomHistory};
    use maka_agent_facts::history::HistoryRowAddress;
    use maka_agent_ports::session::history::{Cursor, HistoryField};
    use maka_agent_state::session_history::HistoryCut;
    use maka_event_log::root::RootNamespaces;

    fn test_root(dir: &Path) -> Arc<RootOwner> {
        Arc::new(
            RootOwner::create(
                &dir.join("root"),
                &RootNamespaces {
                    ownership: dir.join("owners"),
                    control: dir.join("control"),
                },
            )
            .unwrap(),
        )
    }

    fn sample_sessions() -> BTreeMap<String, Option<KnownSession>> {
        let mut checkpoints = BTreeMap::new();
        checkpoints.insert(
            42,
            Checkpoint {
                cursor: Cursor {
                    field: HistoryField::Body,
                    position: HistoryRowAddress::Live {
                        sequence: 42,
                        fact: maka_agent_facts::durable::FactId::new(),
                        item_index: 0,
                    },
                    offset: 128,
                },
                count: 7,
            },
        );
        let mut sessions = BTreeMap::new();
        sessions.insert(
            "agent-1".into(),
            Some(KnownSession {
                item: CatalogSession {
                    session: MirrorSession {
                        session_id: "agent-1".into(),
                        project_id: Some("proj-1".into()),
                        title: "Alpha".into(),
                        kind: MirrorSessionKind::Agent,
                        activity: MirrorActivity::Idle,
                        archived: false,
                        pending_approvals_count: 0,
                        updated_at_ms: 1_700_000_000_000,
                    },
                    revision: 5,
                    tail: Some("msg-1".into()),
                    late_evidence: false,
                    late_sequence: Some(42),
                },
                approvals_revision: Some(2),
                history: Some(HistoryState::Agent(AgentHistory {
                    cut: HistoryCut {
                        owner: serde_json::from_value(serde_json::json!({
                            "deployment": Uuid::new_v4(),
                            "namespace": [Uuid::new_v4()]
                        }))
                        .unwrap(),
                        session: "agent-1".into(),
                        through_sequence: 42,
                        digest: "sha256:abc".into(),
                    },
                    checkpoints,
                })),
            }),
        );
        sessions.insert(
            "room-1".into(),
            Some(KnownSession {
                item: CatalogSession {
                    session: MirrorSession {
                        session_id: "room-1".into(),
                        project_id: None,
                        title: "Room".into(),
                        kind: MirrorSessionKind::Room,
                        activity: MirrorActivity::Idle,
                        archived: false,
                        pending_approvals_count: 0,
                        updated_at_ms: 1_700_000_000_100,
                    },
                    revision: 3,
                    tail: Some("rm-1".into()),
                    late_evidence: false,
                    late_sequence: None,
                },
                approvals_revision: None,
                history: Some(HistoryState::Room(RoomHistory {
                    cut: RoomCut {
                        through: 10,
                        revision: 3,
                        amendments: [7u8; 32],
                    },
                    tail: Some("rm-1".into()),
                    count: 4,
                })),
            }),
        );
        sessions
    }

    fn test_membership(server_url: &str, config_sync_key: Option<String>) -> Membership {
        let mut membership: Membership = serde_json::from_value(serde_json::json!({
            "rootId": "a".repeat(64),
            "peerId": "b".repeat(64),
            "serverUrl": server_url,
            "hostToken": "test-host-token",
            "relayUrls": [],
            "relayAuthToken": null,
            "allowInsecureHttp": true,
            "trust": "system"
        }))
        .unwrap();
        membership.config_sync_key = config_sync_key;
        membership
    }

    fn wrap_projects(
        projects: &BTreeMap<String, Option<MirrorProject>>,
    ) -> BTreeMap<String, Option<Arc<MirrorProject>>> {
        projects
            .iter()
            .map(|(k, v)| (k.clone(), v.clone().map(Arc::new)))
            .collect()
    }

    fn wrap_sessions(
        sessions: &BTreeMap<String, Option<KnownSession>>,
    ) -> BTreeMap<String, Option<Arc<KnownSession>>> {
        sessions
            .iter()
            .map(|(k, v)| (k.clone(), v.clone().map(Arc::new)))
            .collect()
    }

    #[tokio::test]
    async fn checkpoint_store_roundtrip_throttle_and_invalid_drop() {
        let temp = tempfile::tempdir().unwrap();
        let root = test_root(temp.path());
        let server_key = "builtin:/tmp/maka-server".to_owned();
        let membership = test_membership("http://127.0.0.1:9999", Some(server_key.clone()));
        let cursor = Uuid::new_v4();
        let projects = BTreeMap::from([(
            "proj-1".to_owned(),
            Some(MirrorProject {
                project_id: "proj-1".into(),
                name: "Maka".into(),
                path: Some("/work/maka".into()),
                repo_identity: None,
                updated_at_ms: 1_700_000_000_000,
            }),
        )]);
        let sessions = sample_sessions();
        let projects_arc = wrap_projects(&projects);
        let sessions_arc = wrap_sessions(&sessions);

        let mut store = CheckpointStore::new(root.clone(), server_key.clone());
        store
            .save(Some(cursor), &projects_arc, &sessions_arc, false)
            .await;
        assert_eq!(store.persisted_cursor, Some(cursor));
        assert!(store.db_path.exists());
        assert!(!store.legacy_json_path.exists());

        // Immediate non-forced save within CHECKPOINT_FLUSH_INTERVAL is coalesced.
        let cursor2 = Uuid::new_v4();
        store
            .save(Some(cursor2), &projects_arc, &sessions_arc, false)
            .await;
        assert_eq!(store.persisted_cursor, Some(cursor));

        // Forced save (e.g. idle settle or shutdown) flushes immediately.
        store
            .save(Some(cursor2), &projects_arc, &sessions_arc, true)
            .await;
        assert_eq!(store.persisted_cursor, Some(cursor2));

        let mut reloaded = CheckpointStore::new(root.clone(), server_key.clone());
        let cp = reloaded
            .load(&membership)
            .await
            .expect("expected valid checkpoint");
        assert_eq!(cp.cursor, cursor2);
        assert_eq!(cp.projects, projects_arc);
        assert_eq!(cp.sessions, sessions_arc);
        assert_eq!(reloaded.persisted_cursor, Some(cursor2));

        // Oversized legacy checkpoints (>2 anchors) are trimmed on load and flushed on next save.
        let mut bloated_sessions = sample_sessions();
        if let Some(Some(known)) = bloated_sessions.get_mut("agent-1")
            && let Some(HistoryState::Agent(history)) = known.history.as_mut()
        {
            let base = history.checkpoints.values().next().unwrap().clone();
            for seq in 10u64..20 {
                history.checkpoints.insert(seq, base.clone());
            }
            assert!(history.checkpoints.len() > 2);
        }
        let bloated_arc = wrap_sessions(&bloated_sessions);
        let mut writer = CheckpointStore::new(root.clone(), server_key.clone());
        writer
            .save(Some(cursor2), &projects_arc, &bloated_arc, true)
            .await;

        let mut trimmed_loader = CheckpointStore::new(root.clone(), server_key.clone());
        let trimmed = trimmed_loader
            .load(&membership)
            .await
            .expect("expected trimmed legacy checkpoint");
        assert_eq!(trimmed_loader.persisted_cursor, None);
        let Some(Some(known)) = trimmed.sessions.get("agent-1") else {
            panic!("missing agent-1");
        };
        let Some(HistoryState::Agent(history)) = known.history.as_ref() else {
            panic!("missing agent history");
        };
        assert_eq!(history.checkpoints.len(), 2);
        assert_eq!(
            history.checkpoints.keys().copied().collect::<Vec<_>>(),
            vec![19, 42]
        );
        trimmed_loader
            .save(Some(cursor2), &projects_arc, &trimmed.sessions, false)
            .await;
        assert_eq!(trimmed_loader.persisted_cursor, Some(cursor2));

        let mut other_server = CheckpointStore::new(root.clone(), "https://other.example".into());
        let other_membership = test_membership("https://other.example", None);
        assert!(other_server.load(&other_membership).await.is_none());
        assert!(other_server.load(&other_membership).await.is_none());

        drop((store, reloaded, writer, trimmed_loader, other_server));
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut p = root
                .canonical_path()
                .join(CHECKPOINT_DB_FILE)
                .into_os_string();
            p.push(suffix);
            let _ = std::fs::remove_file(PathBuf::from(p));
        }
        std::fs::write(
            root.canonical_path().join(CHECKPOINT_DB_FILE),
            b"{not-valid-sqlite",
        )
        .unwrap();
        let mut corrupt = CheckpointStore::new(root.clone(), server_key.clone());
        assert!(corrupt.load(&membership).await.is_none());
        assert!(!corrupt.db_path.exists());

        std::fs::write(
            root.canonical_path().join(LEGACY_CHECKPOINT_JSON_FILE),
            serde_json::to_vec(&serde_json::json!({
                "version": CHECKPOINT_VERSION + 1,
                "serverKey": server_key,
                "cursor": cursor2,
                "projects": {},
                "sessions": {},
            }))
            .unwrap(),
        )
        .unwrap();
        let mut wrong_version = CheckpointStore::new(root.clone(), server_key);
        assert!(wrong_version.load(&membership).await.is_none());
        assert!(!wrong_version.legacy_json_path.exists());
    }

    #[tokio::test]
    async fn clear_on_clean_retired_checkpoint_is_zero_write_noop() {
        let temp = tempfile::tempdir().unwrap();
        let root = test_root(temp.path());
        let server_key = "builtin:/tmp/maka-server".to_owned();
        let cursor = Uuid::new_v4();
        let projects_arc = wrap_projects(&BTreeMap::new());
        let sessions_arc = wrap_sessions(&sample_sessions());

        let mut store = CheckpointStore::new(root.clone(), server_key.clone());
        store
            .save(Some(cursor), &projects_arc, &sessions_arc, true)
            .await;

        // First clear empties tables and marks legacy_json_retired = '1'.
        store.clear().await;
        assert!(store.known_clean_and_retired);

        // Open an independent observer connection to watch SQLite PRAGMA data_version
        // (which increments on every external write transaction) and WAL file length.
        let observer = Connection::open(&store.db_path).unwrap();
        let version_before: i64 = observer
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .unwrap();
        let wal_path = PathBuf::from(format!("{}-wal", store.db_path.display()));
        let wal_len_before = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);

        // Repeated clear() on the same CheckpointStore (disabled mirror 2s tick) must
        // perform ZERO SQLite writes.
        for _ in 0..5 {
            store.clear().await;
        }
        let version_after_same: i64 = observer
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .unwrap();
        let wal_len_after_same = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        assert_eq!(
            version_after_same, version_before,
            "repeated clear() on clean retired CheckpointStore must not write to SQLite"
        );
        assert_eq!(wal_len_after_same, wal_len_before);

        // A freshly constructed CheckpointStore (e.g. after Host restart while mirror
        // stays disabled) must also perform ZERO SQLite writes on clear().
        let mut reopened = CheckpointStore::new(root.clone(), server_key);
        reopened.clear().await;
        assert!(reopened.known_clean_and_retired);
        let version_after_reopen: i64 = observer
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .unwrap();
        let wal_len_after_reopen = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        assert_eq!(
            version_after_reopen, version_before,
            "fresh CheckpointStore::clear() on clean retired DB must not write to SQLite"
        );
        assert_eq!(wal_len_after_reopen, wal_len_before);

        // Verify direct helper returns Ok(false) (no write performed).
        let mut raw_conn = open_checkpoint_db(&store.db_path).unwrap();
        assert!(!clear_checkpoint_db(&mut raw_conn).unwrap());
    }

    #[tokio::test]
    async fn refresh_skips_unchanged_catalog_and_untouched_rooms_while_syncing_room_amendments() {
        use maka_agent_facts::{
            durable::UnixMillis,
            input::MessageInput,
            room::{RoomActor, RoomAuthor},
        };
        use maka_agent_state::room::{Post, RoomStore};
        use maka_event_log::RootStore;
        use maka_remote_transport::{
            TlsTrust,
            maka_server::{MirrorPush, MirrorPushed},
        };
        use std::sync::Mutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let recorded_deltas: Arc<Mutex<Vec<MirrorDelta>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let deltas_for_server = recorded_deltas.clone();
        let server_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let deltas = deltas_for_server.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let header_end = loop {
                        let n = match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let headers = String::from_utf8_lossy(&buf[..header_end]);
                    let content_len: usize = headers
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + content_len {
                        let n = match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let push: MirrorPush =
                        serde_json::from_slice(&buf[header_end..header_end + content_len]).unwrap();
                    let reply = match push {
                        MirrorPush::Update { cursor, delta, .. } => {
                            deltas.lock().unwrap().push(*delta);
                            MirrorPushed::Applied { cursor }
                        }
                        MirrorPush::Disable { .. } => MirrorPushed::Disabled,
                    };
                    let body = serde_json::to_vec(&reply).unwrap();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                });
            }
        });

        let temp = tempfile::tempdir().unwrap();
        let root_owner = test_root(temp.path());
        let migrations: Vec<_> = maka_event_log::ROOT_MIGRATIONS
            .iter()
            .chain(maka_agent_state::MIGRATIONS)
            .copied()
            .collect();
        let store = RootStore::open(root_owner.clone(), &migrations)
            .await
            .unwrap();
        let owner: RunOwner = serde_json::from_value(serde_json::json!({
            "deployment": Uuid::new_v4(),
            "namespace": [Uuid::new_v4()]
        }))
        .unwrap();
        let prefix = "s_".to_owned();
        let data = store.data_writer().unwrap();
        let rooms = RoomStore::new(data.clone(), owner.clone());
        let ws_binding = store
            .attach_workspace(
                &prefix,
                &maka_agent_api::contract::Workspace {
                    worktree: None,
                    project_id: None,
                    path: temp.path().to_string_lossy().into_owned(),
                },
            )
            .await
            .unwrap();
        for (id, title, at) in [
            ("s_room_a", "Room A", 1_000u64),
            ("s_room_b", "Room B", 1_100u64),
        ] {
            let cfg = serde_json::json!({
                "title": title,
                "titleIsManual": false,
                "pinned": false,
                "labels": [],
                "workspace": ws_binding,
                "permissions": {
                    "access": "read_only",
                    "requestPermissions": false,
                },
                "boundary_revision": 0,
            });
            let _: StoredSessionConfiguration = serde_json::from_value(cfg.clone()).unwrap();
            store
                .create_session(id, &format!("fp-{id}"), &cfg, at)
                .await
                .unwrap();
            data.write(rooms.create_statement(id.into())).await.unwrap();
            let content: MessageInput = serde_json::from_value(serde_json::json!({
                "text": format!("initial {id}"),
                "displayText": null
            }))
            .unwrap();
            data.write(rooms.post_statement(Post {
                session: id.into(),
                id: format!("msg_{id}_1"),
                at: UnixMillis(at as i64 + 10),
                author: RoomAuthor::Human,
                content,
                reply_to: None,
                mentions: Vec::new(),
                deliveries: Vec::new(),
                published_evidence: Vec::new(),
            }))
            .await
            .unwrap();
        }

        let settings_path = temp.path().join("mirror.json");
        let membership = test_membership(&format!("http://{addr}"), None);
        let client = MakaServerClient::new(&membership.server_url, TlsTrust::System).unwrap();
        let stop = CancellationToken::new();
        let catalog = SessionCatalog::new(data.clone(), owner.clone(), prefix.clone())
            .unwrap()
            .with_cancellation(stop.clone());
        let changes = data.subscribe_changes().unwrap();
        let mut source = Source {
            root: &store,
            socket: Path::new("/nonexistent"),
            epoch: Uuid::new_v4(),
            settings_path: &settings_path,
            data: data.clone(),
            owner: owner.clone(),
            prefix,
            catalog,
            changes,
        };
        let mut publisher = Publisher {
            client: &client,
            token: &membership.host_token,
            cursor: None,
            projects: BTreeMap::new(),
            sessions: BTreeMap::new(),
            supports_history_digests: true,
            reconciling: false,
            remote_history_digests: BTreeMap::new(),
            failed_sessions: BTreeMap::new(),
            settings: None,
            server_policy: MirrorSyncPolicy::default(),
            project_refresh: Instant::now() + PROJECT_REFRESH,
            catalog_dirty: true,
            synced_catalog_revision: None,
            project_records: Vec::new(),
            checkpoint: None,
        };

        // Initial refresh syncs both Rooms and records the catalog revision.
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        let initial_rev = publisher.synced_catalog_revision.clone().unwrap();
        assert!(!publisher.catalog_dirty);
        recorded_deltas.lock().unwrap().clear();

        // Non-catalog plugin_data write wakes data_changed but skips catalog scan and pushes nothing.
        let ns = maka_plugin_core::storage::Namespace::new(
            "maka.test.mirror",
            maka_plugin_core::scope::Scope::Profile,
        )
        .unwrap();
        store
            .plugin_data_batch(
                &ns,
                vec![maka_plugin_core::storage::Mutation {
                    key: "watch/x".into(),
                    expected_revision: None,
                    data: maka_plugin_core::storage::Data::Present(serde_json::json!({"ok": true})),
                }],
            )
            .await
            .unwrap();
        assert!(source.changes.has_changed().unwrap());
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        assert_eq!(
            publisher.synced_catalog_revision.as_deref(),
            Some(initial_rev.as_str())
        );
        assert!(recorded_deltas.lock().unwrap().is_empty());

        // Editing a message in room_a pushes only room_a's rewritten transcript, leaving room_b untouched.
        data.write(rooms.edit_message_statement(
            "s_room_a".into(),
            "msg_s_room_a_1".into(),
            RoomActor::Human,
            "edited room_a".into(),
            UnixMillis(2_000),
        ))
        .await
        .unwrap();
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        let edit_deltas = std::mem::take(&mut *recorded_deltas.lock().unwrap());
        assert!(
            edit_deltas.iter().any(|d| {
                d.history.as_ref().is_some_and(|h| {
                    h.session_id == "s_room_a"
                        && h.messages
                            .iter()
                            .any(|p| p.message.body_text == "edited room_a")
                })
            }),
            "expected edited room_a transcript delta, got {edit_deltas:?}"
        );
        assert!(
            edit_deltas.iter().all(|d| {
                d.history
                    .as_ref()
                    .is_none_or(|h| h.session_id != "s_room_b")
                    && d.sessions.iter().all(|s| s.session_id != "s_room_b")
            }),
            "untouched room_b must not emit deltas, got {edit_deltas:?}"
        );

        // Deleting the message in room_a bumps room_revision again and rewrites its mirrored history.
        data.write(rooms.delete_message_statement(
            "s_room_a".into(),
            "msg_s_room_a_1".into(),
            RoomActor::Human,
            UnixMillis(2_100),
        ))
        .await
        .unwrap();
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        let delete_deltas = std::mem::take(&mut *recorded_deltas.lock().unwrap());
        assert!(
            delete_deltas.iter().any(|d| {
                d.history
                    .as_ref()
                    .is_some_and(|h| h.session_id == "s_room_a" && h.truncate_after == Some(0))
            }),
            "expected room_a truncate delta on delete, got {delete_deltas:?}"
        );

        // Non-history room revision bump (topic update) updates cut.revision without pushing history.
        data.write(rooms.set_topic_statement("s_room_a".into(), "New Topic".into()))
            .await
            .unwrap();
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        assert!(recorded_deltas.lock().unwrap().is_empty());
        let Some(Some(known_a)) = publisher.sessions.get("s_room_a") else {
            panic!("missing s_room_a");
        };
        let Some(HistoryState::Room(room_a_history)) = known_a.history.as_ref() else {
            panic!("missing s_room_a history");
        };
        assert_eq!(room_a_history.cut.revision, 3);

        server_task.abort();
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn fast_path_failures_preserve_dirty_state_and_backed_off_waiting_session() {
        use maka_agent_facts::{
            durable::{
                BackendSpec, Budget, ExecutionIdentity, RunOrigin, RunSpec, SCHEMA_VERSION,
                Trigger, UnixMillis,
            },
            execution::CollaborationMode,
            input::RunInput,
            interaction::{InteractionRecord, InteractionRequest},
            language::Language,
        };
        use maka_agent_state::{Admission, ContentBlob, DriverDomain, Store};
        use maka_event_log::{
            RootStore,
            projects::{ProjectMutation, ProjectRegistration},
        };
        use maka_remote_transport::{
            TlsTrust,
            maka_server::{MirrorPush, MirrorPushed},
        };
        use std::sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let recorded_deltas: Arc<Mutex<Vec<MirrorDelta>>> = Arc::new(Mutex::new(Vec::new()));
        let fail_pushes = Arc::new(AtomicBool::new(false));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let deltas_for_server = recorded_deltas.clone();
        let fail_for_server = fail_pushes.clone();
        let server_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let deltas = deltas_for_server.clone();
                let fail = fail_for_server.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let header_end = loop {
                        let n = match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let headers = String::from_utf8_lossy(&buf[..header_end]);
                    let content_len: usize = headers
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + content_len {
                        let n = match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    if fail.load(Ordering::SeqCst) {
                        let _ = stream
                            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                        return;
                    }
                    let push: MirrorPush =
                        serde_json::from_slice(&buf[header_end..header_end + content_len]).unwrap();
                    let reply = match push {
                        MirrorPush::Update { cursor, delta, .. } => {
                            deltas.lock().unwrap().push(*delta);
                            MirrorPushed::Applied { cursor }
                        }
                        MirrorPush::Disable { .. } => MirrorPushed::Disabled,
                    };
                    let body = serde_json::to_vec(&reply).unwrap();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                });
            }
        });

        let temp = tempfile::tempdir().unwrap();
        let root_owner = test_root(temp.path());
        let migrations: Vec<_> = maka_event_log::ROOT_MIGRATIONS
            .iter()
            .chain(maka_agent_state::MIGRATIONS)
            .copied()
            .collect();
        let store = RootStore::open(root_owner.clone(), &migrations)
            .await
            .unwrap();
        let owner: RunOwner = serde_json::from_value(serde_json::json!({
            "deployment": Uuid::new_v4(),
            "namespace": [Uuid::new_v4()]
        }))
        .unwrap();
        let prefix = "s_".to_owned();
        let data = store.data_writer().unwrap();
        let project = store
            .register_project(
                ProjectRegistration {
                    identity: format!("{prefix}project:demo"),
                    name: "Demo".into(),
                    path: temp.path().to_string_lossy().into_owned(),
                    is_worktree: false,
                },
                false,
                1_000,
            )
            .await
            .unwrap();
        let ws_binding = store
            .attach_workspace(
                &prefix,
                &maka_agent_api::contract::Workspace {
                    worktree: None,
                    project_id: Some(Uuid::parse_str(&project.id).unwrap()),
                    path: temp.path().to_string_lossy().into_owned(),
                },
            )
            .await
            .unwrap();
        let cfg = serde_json::json!({
            "title": "Agent A",
            "titleIsManual": false,
            "pinned": false,
            "labels": [],
            "workspace": ws_binding,
            "permissions": {
                "access": "read_only",
                "requestPermissions": false,
            },
            "boundary_revision": 0,
        });
        store
            .create_session("s_agent_a", "fp-agent-a", &cfg, 1_000)
            .await
            .unwrap();

        let settings_path = temp.path().join("mirror.json");
        let membership = test_membership(&format!("http://{addr}"), None);
        let client = MakaServerClient::new(&membership.server_url, TlsTrust::System).unwrap();
        let stop = CancellationToken::new();
        let catalog = SessionCatalog::new(data.clone(), owner.clone(), prefix.clone())
            .unwrap()
            .with_cancellation(stop.clone());
        let changes = data.subscribe_changes().unwrap();
        let mut source = Source {
            root: &store,
            socket: Path::new("/nonexistent"),
            epoch: Uuid::new_v4(),
            settings_path: &settings_path,
            data: data.clone(),
            owner: owner.clone(),
            prefix: prefix.clone(),
            catalog,
            changes,
        };
        let mut publisher = Publisher {
            client: &client,
            token: &membership.host_token,
            cursor: None,
            projects: BTreeMap::new(),
            sessions: BTreeMap::new(),
            supports_history_digests: true,
            reconciling: false,
            remote_history_digests: BTreeMap::new(),
            failed_sessions: BTreeMap::new(),
            settings: None,
            server_policy: MirrorSyncPolicy::default(),
            project_refresh: Instant::now() + PROJECT_REFRESH,
            catalog_dirty: true,
            synced_catalog_revision: None,
            project_records: Vec::new(),
            checkpoint: None,
        };

        // Seed remote digest for the empty agent session so initial sync does not need an IPC socket.
        let empty_cut = maka_agent_state::session_history::SessionHistory::new(
            data.clone(),
            owner.clone(),
            "s_agent_a".into(),
        )
        .capture()
        .await
        .unwrap();
        publisher.remote_history_digests.insert(
            "s_agent_a".into(),
            history::agent_source_digest("s_agent_a", &empty_cut).unwrap(),
        );

        // Initial sync establishes baseline state.
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        recorded_deltas.lock().unwrap().clear();

        // 1) Transient failure during fast-path project push after borrow_and_update() must
        // re-dirty catalog so the next tick retries with zero new DB writes.
        store
            .mutate_project(
                &project.id,
                ProjectMutation::Rename("Demo Renamed".into()),
                1_500,
            )
            .await
            .unwrap();
        fail_pushes.store(true, Ordering::SeqCst);
        assert!(
            publisher
                .refresh(&mut source, Settings::default(), true)
                .await
                .is_err()
        );
        assert!(!source.changes.has_changed().unwrap());
        assert!(publisher.catalog_dirty);
        fail_pushes.store(false, Ordering::SeqCst);
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        let project_deltas = std::mem::take(&mut *recorded_deltas.lock().unwrap());
        assert!(
            project_deltas
                .iter()
                .any(|d| d.projects.iter().any(|p| p.name == "Demo Renamed")),
            "expected retried project rename delta without new DB writes, got {project_deltas:?}"
        );

        // 2) Simulated Working -> Waiting failure backed off in failed_sessions at current
        // catalog revision: an unrelated plugin_data write must NOT wipe failed_sessions with
        // the stale Working snapshot, and expiring backoff must sync Waiting + approval.
        let agent_store =
            Store::new(data.clone(), DriverDomain::new(data.clone()).unwrap()).unwrap();
        let empty = ContentBlob::json(&serde_json::json!({})).unwrap();
        let input = ContentBlob::json(&RunInput::Message {
            content: serde_json::from_value(serde_json::json!({
                "text": "approve me",
                "displayText": null
            }))
            .unwrap(),
            request_fingerprint: None,
            source_messages: Vec::new(),
        })
        .unwrap();
        let spec = RunSpec {
            schema_version: SCHEMA_VERSION,
            session_id: "s_agent_a".into(),
            owner: owner.clone(),
            turn_id: Uuid::new_v4().to_string(),
            origin: RunOrigin::Local,
            trigger: Trigger::Message {
                message_id: "m-agent-a-1".into(),
            },
            workspace: temp.path().to_string_lossy().into_owned(),
            permission_basis: maka_sandbox::workspace::PermissionBasis {
                boundary_revision: 0,
                binding: maka_sandbox::workspace::BindingStamp {
                    id: ws_binding.id,
                    permission_epoch: ws_binding.permission_epoch_at_attach,
                },
            },
            permission_ceiling: maka_sandbox::Permissions {
                sandbox: maka_sandbox::Sandbox::Disabled,
                approval: maka_sandbox::Approval::Never,
            },
            host_capabilities: Default::default(),
            network_approval_ceiling: None,
            filesystem_approval_ceiling: None,
            backend: BackendSpec::Model {
                binding: maka_agent_facts::execution::ModelBinding {
                    host_root_id: None,
                    connection_id: "conn-1".into(),
                    connection_slug: "fixture".into(),
                    model: "fixture".into(),
                },
                descriptor: empty.reference().clone(),
            },
            collaboration: CollaborationMode::Agent,
            language: Language::EN,
            tool_discovery: false,
            allowed_tools: None,
            mcp_revision: None,
            compaction_prompt: None,
            memory_projection: None,
            work_facts_delta: None,
            memory_admission: Default::default(),
            automatic_memory_epoch: None,
            system_prompt: empty.reference().clone(),
            tool_selection: empty.reference().clone(),
            input: input.reference().clone(),
            budget: Budget {
                tokens: None,
                retries: 1,
                deadline: None,
            },
            budget_basis: None,
        };
        let admitted = agent_store
            .admit(Admission::new(spec, UnixMillis(2_000), vec![empty, input]))
            .await
            .unwrap();
        let run_id = admitted.facts[0].run;
        let claim = agent_store.claim(run_id).await.unwrap();
        let interaction = InteractionRecord {
            execution: ExecutionIdentity {
                session_id: "s_agent_a".into(),
                turn_id: Uuid::new_v4().to_string(),
                run_id,
            },
            request_id: "req-1".into(),
            created_at: 2_010,
            request: InteractionRequest::SystemPermission {
                tool_use_id: "tool-req-1".into(),
                grants: vec![maka_agent_facts::interaction::SystemPermissionGrant::Accessibility],
                application: "Maka".into(),
                application_location: None,
            },
            outcome: None,
        };
        agent_store
            .interactions()
            .establish(&claim, admitted.head, interaction, None, vec![])
            .await
            .unwrap();
        let waiting_rev = source.catalog_revision().await.unwrap();
        source.changes.borrow_and_update();
        let (entries, _) = source.catalog(&Settings::default()).await.unwrap();
        let waiting_item = entries.get("s_agent_a").unwrap().item.clone();
        assert_eq!(waiting_item.session.activity, MirrorActivity::Waiting);

        // Put stale Working snapshot (with history already at current cut, so an unfiltered
        // fast-path refresh would succeed without IPC and wipe failed_sessions) in
        // publisher.sessions and the newer Waiting snapshot in failed_sessions.
        let waiting_cut = maka_agent_state::session_history::SessionHistory::new(
            data.clone(),
            owner.clone(),
            "s_agent_a".into(),
        )
        .capture()
        .await
        .unwrap();
        if let Some(Some(known)) = publisher.sessions.get_mut("s_agent_a") {
            let known = Arc::make_mut(known);
            known.item.session.activity = MirrorActivity::Working;
            known.history = Some(HistoryState::Agent(history::AgentHistory {
                cut: waiting_cut,
                checkpoints: BTreeMap::new(),
            }));
        }
        publisher.synced_catalog_revision = Some(waiting_rev);
        publisher.catalog_dirty = false;
        publisher.failed_sessions.insert(
            "s_agent_a".into(),
            FailedSession {
                item: waiting_item,
                room_revision: None,
                approvals_revision: None,
                attempts: 1,
                next_retry_at: Instant::now() + Duration::from_secs(60),
            },
        );

        let ns = maka_plugin_core::storage::Namespace::new(
            "maka.test.mirror",
            maka_plugin_core::scope::Scope::Profile,
        )
        .unwrap();
        store
            .plugin_data_batch(
                &ns,
                vec![maka_plugin_core::storage::Mutation {
                    key: "watch/unrelated".into(),
                    expected_revision: None,
                    data: maka_plugin_core::storage::Data::Present(serde_json::json!({"ok": 1})),
                }],
            )
            .await
            .unwrap();
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        assert!(
            publisher.failed_sessions.contains_key("s_agent_a"),
            "unrelated write must not clear backed-off Waiting failure via stale Working snapshot"
        );
        assert!(recorded_deltas.lock().unwrap().is_empty());

        // Once backoff expires (with zero new DB writes), retry_due scans catalog and pushes Waiting + approval.
        publisher
            .failed_sessions
            .get_mut("s_agent_a")
            .unwrap()
            .next_retry_at = Instant::now() - Duration::from_secs(1);
        publisher
            .refresh(&mut source, Settings::default(), true)
            .await
            .unwrap();
        assert!(!publisher.failed_sessions.contains_key("s_agent_a"));
        let waiting_deltas = std::mem::take(&mut *recorded_deltas.lock().unwrap());
        assert!(
            waiting_deltas.iter().any(|d| {
                d.sessions.iter().any(|s| {
                    s.session_id == "s_agent_a"
                        && s.activity == MirrorActivity::Waiting
                        && s.pending_approvals_count == 1
                }) && d
                    .approvals
                    .as_ref()
                    .is_some_and(|a| a.session_id == "s_agent_a" && a.entries.len() == 1)
            }),
            "expected Waiting + approval delta after retry_due, got {waiting_deltas:?}"
        );

        // 3) Paused privacy retraction: deleting s_agent_a followed by a transient
        // catalog_revision error after borrow_and_update() must re-dirty catalog so the
        // next paused tick retracts s_agent_a under identical Settings and zero new DB writes.
        let session_rev = store
            .get_session::<serde_json::Value>("s_agent_a")
            .await
            .unwrap()
            .unwrap()
            .revision;
        store
            .remove_session_family("s_agent_a", session_rev)
            .await
            .unwrap();
        publisher.catalog_dirty = false;
        let closed_temp = tempfile::tempdir().unwrap();
        let closed_store = RootStore::open(test_root(closed_temp.path()), &migrations)
            .await
            .unwrap();
        let closed_data = closed_store.data_writer().unwrap();
        closed_store.shutdown().await.unwrap();
        source.catalog = SessionCatalog::new(closed_data, owner.clone(), prefix.clone()).unwrap();
        assert!(
            publisher
                .retract_while_paused(&mut source, Settings::default())
                .await
                .is_err()
        );
        assert!(!source.changes.has_changed().unwrap());
        assert!(publisher.catalog_dirty);

        source.catalog = SessionCatalog::new(data.clone(), owner.clone(), prefix)
            .unwrap()
            .with_cancellation(stop);
        publisher
            .retract_while_paused(&mut source, Settings::default())
            .await
            .unwrap();
        let retract_deltas = std::mem::take(&mut *recorded_deltas.lock().unwrap());
        assert!(
            retract_deltas
                .iter()
                .any(|d| d.removed_session_ids.iter().any(|id| id == "s_agent_a")),
            "expected paused retraction delta after catalog_revision failure, got {retract_deltas:?}"
        );

        server_task.abort();
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn checkpoint_migrates_legacy_json_once_and_persists_incrementally() {
        let dir = tempfile::tempdir().unwrap();
        let owner = test_root(dir.path());
        let server_key = "https://mirror.example.test".to_owned();
        let membership = test_membership(&server_key, Some(server_key.clone()));
        let cursor1 = Uuid::new_v4();
        let project_a = MirrorProject {
            project_id: "proj-a".into(),
            name: "Alpha".into(),
            path: Some("/work/alpha".into()),
            repo_identity: None,
            updated_at_ms: 1_700_000_000_000,
        };
        let mut initial_sessions = sample_sessions();
        initial_sessions.insert("sess-unknown".into(), None);
        let legacy_json = serde_json::json!({
            "version": CHECKPOINT_VERSION,
            "serverKey": server_key,
            "cursor": cursor1,
            "projects": { "proj-a": project_a },
            "sessions": initial_sessions,
        });
        let legacy_path = owner.canonical_path().join(LEGACY_CHECKPOINT_JSON_FILE);
        std::fs::write(&legacy_path, serde_json::to_vec(&legacy_json).unwrap()).unwrap();
        assert!(legacy_path.exists());

        let mut store = CheckpointStore::new(owner.clone(), server_key.clone());
        let loaded = store.load(&membership).await.expect("migrated checkpoint");
        assert!(
            !legacy_path.exists(),
            "legacy mirror-sync-checkpoint.json must be deleted after one-shot migration"
        );
        assert!(owner.canonical_path().join(CHECKPOINT_DB_FILE).exists());
        assert_eq!(loaded.cursor, cursor1);
        assert_eq!(loaded.projects.len(), 1);
        assert!(loaded.sessions.get("agent-1").unwrap().is_some());
        assert!(loaded.sessions.get("sess-unknown").unwrap().is_none());

        // Incrementally add sess-b and delete sess-unknown, leaving proj-a and agent-1 untouched.
        let projects = loaded.projects;
        let mut sessions = loaded.sessions;
        sessions.remove("sess-unknown");
        let cloned = sessions
            .get("agent-1")
            .unwrap()
            .as_ref()
            .unwrap()
            .as_ref()
            .clone();
        sessions.insert("sess-b".into(), Some(Arc::new(cloned)));
        let cursor2 = Uuid::new_v4();
        store.save(Some(cursor2), &projects, &sessions, true).await;
        assert!(
            !legacy_path.exists(),
            "runtime save must never recreate legacy JSON checkpoint"
        );

        // Reopen fresh CheckpointStore and verify SQLite state persisted accurately.
        drop(store);
        let mut reopened = CheckpointStore::new(owner.clone(), server_key.clone());
        let loaded2 = reopened
            .load(&membership)
            .await
            .expect("reopened sqlite checkpoint");
        assert_eq!(loaded2.cursor, cursor2);
        assert!(loaded2.projects.contains_key("proj-a"));
        assert!(loaded2.sessions.contains_key("agent-1"));
        assert!(loaded2.sessions.contains_key("sess-b"));
        assert!(!loaded2.sessions.contains_key("sess-unknown"));

        // If a stale legacy JSON file reappears / failed to unlink on a prior run,
        // reopening must delete the stale JSON WITHOUT overwriting newer SQLite state.
        std::fs::write(&legacy_path, serde_json::to_vec(&legacy_json).unwrap()).unwrap();
        assert!(legacy_path.exists());
        drop(reopened);
        let mut reopened2 = CheckpointStore::new(owner, server_key);
        let loaded3 = reopened2
            .load(&membership)
            .await
            .expect("sqlite state must not be overwritten by stale legacy json");
        assert!(!legacy_path.exists());
        assert_eq!(loaded3.cursor, cursor2);
        assert!(loaded3.sessions.contains_key("sess-b"));
        assert!(!loaded3.sessions.contains_key("sess-unknown"));

        // After clear(), even if a stale legacy JSON file remains/reappears on disk,
        // reopening MUST stay empty (legacy_json_retired decoupled from mirror_sync_meta)
        // and clean up the stale JSON file.
        reopened2.clear().await;
        std::fs::write(&legacy_path, serde_json::to_vec(&legacy_json).unwrap()).unwrap();
        let owner_after_clear = reopened2.root.clone();
        let key_after_clear = reopened2.server_key.clone();
        drop(reopened2);
        let mut after_clear = CheckpointStore::new(owner_after_clear, key_after_clear);
        assert!(
            after_clear.load(&membership).await.is_none(),
            "clear() must permanently retire legacy JSON so restart cannot revive stale state"
        );
        assert!(!legacy_path.exists());

        // Disable (no_mirror) path: retire_legacy_json must remove legacy JSON and prevent future import.
        let temp2 = tempfile::tempdir().unwrap();
        let ns2 = maka_event_log::root::RootNamespaces {
            ownership: temp2.path().join("owners"),
            control: temp2.path().join("control"),
        };
        let owner2 = Arc::new(
            maka_event_log::root::RootOwner::create(&temp2.path().join("root"), &ns2).unwrap(),
        );
        let legacy2 = owner2.canonical_path().join(LEGACY_CHECKPOINT_JSON_FILE);
        std::fs::write(&legacy2, serde_json::to_vec(&legacy_json).unwrap()).unwrap();
        let mut disabled_store =
            CheckpointStore::new(owner2.clone(), after_clear.server_key.clone());
        disabled_store.retire_legacy_json().await;
        assert!(!legacy2.exists());
        // Even if the stale JSON reappears after retirement, a later load when re-enabled ignores it.
        std::fs::write(&legacy2, serde_json::to_vec(&legacy_json).unwrap()).unwrap();
        assert!(disabled_store.load(&membership).await.is_none());
        assert!(!legacy2.exists());
    }
}
