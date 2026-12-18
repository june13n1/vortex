//! SQLite-backed implementation of [`vortex_core::StorageBackend`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, ErrorCode, OptionalExtension};
use url::Url;
use uuid::Uuid;
use vortex_core::{
    ChunkInfo, DownloadTask, Package, PackageId, StorageBackend, StorageError, TaskId, TaskState,
};

use crate::batcher::ProgressUpdate;
use crate::{migrations, DbError};

/// Local-first SQLite persistence backend for Vortex tasks, packages, chunks, and settings.
#[derive(Clone)]
pub struct SqliteStorage {
    conn: Arc<Mutex<Connection>>,
}

impl std::fmt::Debug for SqliteStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteStorage").finish_non_exhaustive()
    }
}

impl SqliteStorage {
    /// Opens (or creates) a file-backed SQLite database at `path`, enables WAL mode and
    /// foreign-key enforcement, and runs all pending schema migrations.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DbError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    DbError::Core(StorageError::Connection(format!(
                        "failed to create database directory '{}': {e}",
                        parent.display()
                    )))
                })?;
            }
        }

        let mut conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )?;

        migrations::run_migrations(&mut conn)?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Opens an isolated in-memory SQLite database with foreign keys enabled and runs migrations.
    pub fn open_in_memory() -> Result<Self, DbError> {
        let mut conn = Connection::open_in_memory()?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")?;
        migrations::run_migrations(&mut conn)?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Returns the active SQLite `PRAGMA journal_mode` (e.g. `"wal"` or `"memory"`).
    pub async fn journal_mode(&self) -> Result<String, DbError> {
        self.run_blocking(|conn| {
            let mode: String = conn.query_row("PRAGMA journal_mode;", [], |row| row.get(0))?;
            Ok(mode.to_ascii_lowercase())
        })
        .await
    }

    /// Retrieves a setting value by `key`, returning `None` if not set.
    pub async fn get_setting(&self, key: &str) -> Result<Option<String>, DbError> {
        let key = key.to_owned();
        self.run_blocking(move |conn| {
            let value = conn
                .query_row(
                    "SELECT value FROM settings WHERE key = ?1",
                    params![key],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(value)
        })
        .await
    }

    /// Inserts or updates a setting `key` with `value`.
    pub async fn set_setting(&self, key: &str, value: &str) -> Result<(), DbError> {
        let key = key.to_owned();
        let value = value.to_owned();
        self.run_blocking(move |conn| {
            let now = Utc::now().to_rfc3339();
            conn.execute(
                "INSERT INTO settings (key, value, updated_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET
                     value = excluded.value,
                     updated_at = excluded.updated_at",
                params![key, value, now],
            )?;
            Ok(())
        })
        .await
    }

    /// Deletes a setting by `key` (no-op if it does not exist).
    pub async fn delete_setting(&self, key: &str) -> Result<(), DbError> {
        let key = key.to_owned();
        self.run_blocking(move |conn| {
            conn.execute("DELETE FROM settings WHERE key = ?1", params![key])?;
            Ok(())
        })
        .await
    }

    /// Returns all persisted settings as a key-value map.
    pub async fn list_settings(&self) -> Result<HashMap<String, String>, DbError> {
        self.run_blocking(|conn| {
            let mut stmt = conn.prepare("SELECT key, value FROM settings ORDER BY key ASC")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut map = HashMap::new();
            for row in rows {
                let (k, v) = row?;
                map.insert(k, v);
            }
            Ok(map)
        })
        .await
    }

    /// Applies a batch of coalesced [`ProgressUpdate`] entries inside a single SQLite transaction.
    pub(crate) async fn apply_progress_batch(
        &self,
        updates: Vec<ProgressUpdate>,
    ) -> Result<(), DbError> {
        if updates.is_empty() {
            return Ok(());
        }

        self.run_blocking(move |conn| {
            let mut tx = conn.transaction()?;
            let now = Utc::now().to_rfc3339();

            for update in updates {
                // One savepoint per task: a row that fails (bad data, constraint) is rolled
                // back on its own instead of discarding every other task's progress in the batch.
                let sp = tx.savepoint()?;
                match apply_progress_update(&sp, &update, &now) {
                    Ok(()) => sp.commit()?,
                    Err(err) => {
                        tracing::warn!(
                            task_id = %update.task_id,
                            error = %err,
                            "skipping progress batch entry that failed to apply"
                        );
                        // Dropping `sp` rolls back only this task's changes.
                    }
                }
            }

            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn run_blocking<F, T>(&self, f: F) -> Result<T, DbError>
    where
        F: FnOnce(&mut Connection) -> Result<T, DbError> + Send + 'static,
        T: Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.lock().map_err(|_| {
                DbError::Core(StorageError::Backend("sqlite mutex poisoned".into()))
            })?;
            f(&mut guard)
        })
        .await
        .map_err(|e| DbError::TaskJoin(e.to_string()))?
    }

    #[cfg(test)]
    pub(crate) async fn count_chunks_for_task(&self, id: TaskId) -> Result<i64, DbError> {
        self.run_blocking(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM chunks WHERE task_id = ?1",
                params![id.to_string()],
                |row| row.get(0),
            )?;
            Ok(count)
        })
        .await
    }
}

#[async_trait]
impl StorageBackend for SqliteStorage {
    async fn upsert_task(&self, task: &DownloadTask) -> Result<(), StorageError> {
        let task = task.clone();
        self.run_blocking(move |conn| {
            let tx = conn.transaction()?;

            let id_str = task.id.to_string();
            let package_id_str = task.package_id.map(|id| id.to_string());
            let source_url_str = task.source_url.as_str().to_owned();
            let resolved_url_str = task.resolved_url.as_ref().map(|u| u.as_str().to_owned());
            let dest_dir_str = task.destination_dir.to_string_lossy().into_owned();
            let total_bytes_i64 = task.total_bytes.map(u64_to_i64).transpose()?;
            let downloaded_bytes_i64 = u64_to_i64(task.downloaded_bytes)?;
            let (state_kind, state_detail) = encode_state(&task.state);
            let headers_json = serde_json::to_string(&task.headers)?;
            let max_retries_i64 = i64::from(task.max_retries);
            let retry_count_i64 = i64::from(task.retry_count);
            let created_at_str = task.created_at.to_rfc3339();
            let updated_at_str = task.updated_at.to_rfc3339();

            tx.execute(
                "INSERT INTO tasks (
                    id, package_id, source_url, resolved_url, file_name, destination_dir,
                    total_bytes, downloaded_bytes, state_kind, state_detail, headers_json,
                    checksum, priority, max_retries, retry_count, plugin_id, created_at, updated_at
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6,
                    ?7, ?8, ?9, ?10, ?11,
                    ?12, ?13, ?14, ?15, ?16, ?17, ?18
                )
                ON CONFLICT(id) DO UPDATE SET
                    package_id = excluded.package_id,
                    source_url = excluded.source_url,
                    resolved_url = excluded.resolved_url,
                    file_name = excluded.file_name,
                    destination_dir = excluded.destination_dir,
                    total_bytes = excluded.total_bytes,
                    downloaded_bytes = excluded.downloaded_bytes,
                    state_kind = excluded.state_kind,
                    state_detail = excluded.state_detail,
                    headers_json = excluded.headers_json,
                    checksum = excluded.checksum,
                    priority = excluded.priority,
                    max_retries = excluded.max_retries,
                    retry_count = excluded.retry_count,
                    plugin_id = excluded.plugin_id,
                    created_at = excluded.created_at,
                    updated_at = excluded.updated_at",
                params![
                    id_str,
                    package_id_str,
                    source_url_str,
                    resolved_url_str,
                    task.file_name,
                    dest_dir_str,
                    total_bytes_i64,
                    downloaded_bytes_i64,
                    state_kind,
                    state_detail,
                    headers_json,
                    task.checksum,
                    task.priority,
                    max_retries_i64,
                    retry_count_i64,
                    task.plugin_id,
                    created_at_str,
                    updated_at_str,
                ],
            )?;

            tx.execute("DELETE FROM chunks WHERE task_id = ?1", params![id_str])?;
            insert_task_chunks(&tx, &id_str, &task.chunks)?;

            tx.commit()?;
            Ok(())
        })
        .await
        .map_err(StorageError::from)
    }

    async fn get_task(&self, id: TaskId) -> Result<Option<DownloadTask>, StorageError> {
        self.run_blocking(move |conn| {
            let id_str = id.to_string();
            let raw_task = conn
                .query_row(
                    "SELECT
                        id, package_id, source_url, resolved_url, file_name, destination_dir,
                        total_bytes, downloaded_bytes, state_kind, state_detail, headers_json,
                        checksum, priority, max_retries, retry_count, plugin_id, created_at, updated_at
                     FROM tasks
                     WHERE id = ?1",
                    params![id_str],
                    RawTaskRow::from_row,
                )
                .optional()?;

            let Some(raw) = raw_task else {
                return Ok(None);
            };

            let chunks = load_chunks_for_task(conn, &id_str)?;
            Ok(Some(raw.into_task(chunks)?))
        })
        .await
        .map_err(StorageError::from)
    }

    async fn list_tasks(&self) -> Result<Vec<DownloadTask>, StorageError> {
        self.run_blocking(|conn| {
            let mut stmt = conn.prepare(
                "SELECT
                    id, package_id, source_url, resolved_url, file_name, destination_dir,
                    total_bytes, downloaded_bytes, state_kind, state_detail, headers_json,
                    checksum, priority, max_retries, retry_count, plugin_id, created_at, updated_at
                 FROM tasks
                 ORDER BY priority DESC, created_at ASC",
            )?;
            let raw_rows: Vec<RawTaskRow> = stmt
                .query_map([], RawTaskRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;

            let mut chunks_by_task = load_all_chunks_grouped(conn)?;
            let mut tasks = Vec::with_capacity(raw_rows.len());
            for raw in raw_rows {
                let chunks = chunks_by_task.remove(&raw.id).unwrap_or_default();
                tasks.push(raw.into_task(chunks)?);
            }
            Ok(tasks)
        })
        .await
        .map_err(StorageError::from)
    }

    async fn list_tasks_by_state(
        &self,
        state: &TaskState,
    ) -> Result<Vec<DownloadTask>, StorageError> {
        let (kind, detail) = encode_state(state);
        let kind = kind.to_owned();
        let detail = detail
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        self.run_blocking(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT
                    id, package_id, source_url, resolved_url, file_name, destination_dir,
                    total_bytes, downloaded_bytes, state_kind, state_detail, headers_json,
                    checksum, priority, max_retries, retry_count, plugin_id, created_at, updated_at
                 FROM tasks
                 WHERE state_kind = ?1 AND (?2 IS NULL OR state_detail = ?2)
                 ORDER BY priority DESC, created_at ASC",
            )?;
            let raw_rows: Vec<RawTaskRow> = stmt
                .query_map(params![kind, detail], RawTaskRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;

            if raw_rows.is_empty() {
                return Ok(Vec::new());
            }

            let mut chunks_by_task = load_chunks_for_state(conn, &kind, detail.as_deref())?;
            let mut tasks = Vec::with_capacity(raw_rows.len());
            for raw in raw_rows {
                let chunks = chunks_by_task.remove(&raw.id).unwrap_or_default();
                tasks.push(raw.into_task(chunks)?);
            }
            Ok(tasks)
        })
        .await
        .map_err(StorageError::from)
    }

    async fn update_task_state(&self, id: TaskId, state: TaskState) -> Result<(), StorageError> {
        self.run_blocking(move |conn| {
            let id_str = id.to_string();
            let (state_kind, state_detail) = encode_state(&state);
            let now = Utc::now().to_rfc3339();

            let affected = conn.execute(
                "UPDATE tasks
                 SET state_kind = ?2, state_detail = ?3, updated_at = ?4
                 WHERE id = ?1",
                params![id_str, state_kind, state_detail, now],
            )?;

            if affected == 0 {
                return Err(DbError::Core(StorageError::NotFound(format!(
                    "task {id} not found"
                ))));
            }
            Ok(())
        })
        .await
        .map_err(StorageError::from)
    }

    async fn update_task_chunks(
        &self,
        id: TaskId,
        chunks: Vec<ChunkInfo>,
        downloaded_bytes: u64,
    ) -> Result<(), StorageError> {
        self.run_blocking(move |conn| {
            let tx = conn.transaction()?;
            let id_str = id.to_string();
            let downloaded_i64 = u64_to_i64(downloaded_bytes)?;
            let now = Utc::now().to_rfc3339();

            let affected = tx.execute(
                "UPDATE tasks
                 SET downloaded_bytes = ?2, updated_at = ?3
                 WHERE id = ?1",
                params![id_str, downloaded_i64, now],
            )?;

            if affected == 0 {
                return Err(DbError::Core(StorageError::NotFound(format!(
                    "task {id} not found"
                ))));
            }

            tx.execute("DELETE FROM chunks WHERE task_id = ?1", params![id_str])?;
            insert_task_chunks(&tx, &id_str, &chunks)?;
            tx.commit()?;
            Ok(())
        })
        .await
        .map_err(StorageError::from)
    }

    async fn delete_task(&self, id: TaskId) -> Result<(), StorageError> {
        self.run_blocking(move |conn| {
            let id_str = id.to_string();
            conn.execute("DELETE FROM tasks WHERE id = ?1", params![id_str])?;
            Ok(())
        })
        .await
        .map_err(StorageError::from)
    }

    async fn upsert_package(&self, package: &Package) -> Result<(), StorageError> {
        let package = package.clone();
        self.run_blocking(move |conn| {
            let tx = conn.transaction()?;

            let id_str = package.id.to_string();
            let dest_dir_str = package.destination_dir.to_string_lossy().into_owned();
            let created_at_str = package.created_at.to_rfc3339();
            let updated_at_str = package.updated_at.to_rfc3339();

            tx.execute(
                "INSERT INTO packages (
                    id, name, destination_dir, auto_extract, extract_password,
                    comment, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    destination_dir = excluded.destination_dir,
                    auto_extract = excluded.auto_extract,
                    extract_password = excluded.extract_password,
                    comment = excluded.comment,
                    created_at = excluded.created_at,
                    updated_at = excluded.updated_at",
                params![
                    id_str,
                    package.name,
                    dest_dir_str,
                    package.auto_extract,
                    package.extract_password,
                    package.comment,
                    created_at_str,
                    updated_at_str,
                ],
            )?;

            if !package.task_ids.is_empty() {
                let mut stmt =
                    tx.prepare_cached("UPDATE tasks SET package_id = ?1 WHERE id = ?2")?;
                for task_id in &package.task_ids {
                    stmt.execute(params![id_str, task_id.to_string()])?;
                }
            }

            tx.commit()?;
            Ok(())
        })
        .await
        .map_err(StorageError::from)
    }

    async fn get_package(&self, id: PackageId) -> Result<Option<Package>, StorageError> {
        self.run_blocking(move |conn| {
            let id_str = id.to_string();
            let raw_pkg = conn
                .query_row(
                    "SELECT id, name, destination_dir, auto_extract, extract_password,
                            comment, created_at, updated_at
                     FROM packages
                     WHERE id = ?1",
                    params![id_str],
                    RawPackageRow::from_row,
                )
                .optional()?;

            let Some(raw) = raw_pkg else {
                return Ok(None);
            };

            let mut stmt = conn.prepare(
                "SELECT id FROM tasks WHERE package_id = ?1 ORDER BY priority DESC, created_at ASC",
            )?;
            let task_id_strs: Vec<String> = stmt
                .query_map(params![id_str], |row| row.get(0))?
                .collect::<Result<Vec<_>, _>>()?;
            let mut task_ids = Vec::with_capacity(task_id_strs.len());
            for tid in task_id_strs {
                task_ids.push(parse_uuid(&tid, "task_id")?);
            }

            Ok(Some(raw.into_package(task_ids)?))
        })
        .await
        .map_err(StorageError::from)
    }

    async fn list_packages(&self) -> Result<Vec<Package>, StorageError> {
        self.run_blocking(|conn| {
            let mut pkg_stmt = conn.prepare(
                "SELECT id, name, destination_dir, auto_extract, extract_password,
                        comment, created_at, updated_at
                 FROM packages
                 ORDER BY created_at ASC",
            )?;
            let raw_packages: Vec<RawPackageRow> = pkg_stmt
                .query_map([], RawPackageRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;

            let mut task_stmt = conn.prepare(
                "SELECT id, package_id
                 FROM tasks
                 WHERE package_id IS NOT NULL
                 ORDER BY priority DESC, created_at ASC",
            )?;
            let task_links = task_stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;

            let mut tasks_by_pkg: HashMap<String, Vec<TaskId>> = HashMap::new();
            for link in task_links {
                let (task_id_str, pkg_id_str) = link?;
                let task_id = parse_uuid(&task_id_str, "task_id")?;
                tasks_by_pkg.entry(pkg_id_str).or_default().push(task_id);
            }

            let mut packages = Vec::with_capacity(raw_packages.len());
            for raw in raw_packages {
                let task_ids = tasks_by_pkg.remove(&raw.id).unwrap_or_default();
                packages.push(raw.into_package(task_ids)?);
            }
            Ok(packages)
        })
        .await
        .map_err(StorageError::from)
    }

    async fn delete_package(&self, id: PackageId) -> Result<(), StorageError> {
        self.run_blocking(move |conn| {
            let id_str = id.to_string();
            conn.execute("DELETE FROM packages WHERE id = ?1", params![id_str])?;
            Ok(())
        })
        .await
        .map_err(StorageError::from)
    }
}

pub(crate) fn map_sqlite_to_storage_error(err: rusqlite::Error) -> StorageError {
    match &err {
        rusqlite::Error::SqliteFailure(ffi_err, _) => match ffi_err.code {
            ErrorCode::ConstraintViolation => StorageError::Conflict(err.to_string()),
            ErrorCode::CannotOpen
            | ErrorCode::ReadOnly
            | ErrorCode::DatabaseBusy
            | ErrorCode::DatabaseLocked => StorageError::Connection(err.to_string()),
            _ => StorageError::Backend(err.to_string()),
        },
        _ => StorageError::Backend(err.to_string()),
    }
}

fn apply_progress_update(
    tx: &Connection,
    update: &ProgressUpdate,
    now: &str,
) -> Result<(), DbError> {
    let task_id_str = update.task_id.to_string();
    let downloaded_i64 = u64_to_i64(update.downloaded_bytes)?;

    let affected = {
        let mut stmt = tx.prepare_cached(
            "UPDATE tasks SET downloaded_bytes = ?2, updated_at = ?3 WHERE id = ?1",
        )?;
        stmt.execute(params![task_id_str, downloaded_i64, now])?
    };

    if affected == 0 {
        tracing::debug!(
            task_id = %update.task_id,
            "skipping progress batch entry for missing task"
        );
        return Ok(());
    }

    {
        let mut del_stmt = tx.prepare_cached("DELETE FROM chunks WHERE task_id = ?1")?;
        del_stmt.execute(params![task_id_str])?;
    }

    insert_task_chunks(tx, &task_id_str, &update.chunks)
}

fn insert_task_chunks(
    tx: &Connection,
    task_id: &str,
    chunks: &[ChunkInfo],
) -> Result<(), DbError> {
    if chunks.is_empty() {
        return Ok(());
    }

    let mut stmt = tx.prepare_cached(
        "INSERT INTO chunks (
            task_id, chunk_index, start_byte, end_byte, downloaded_bytes, completed, etag
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?;

    for chunk in chunks {
        let chunk_index_i64 = i64::from(chunk.index);
        let start_i64 = u64_to_i64(chunk.start_byte)?;
        let end_i64 = encode_end_byte(chunk.end_byte)?;
        let downloaded_i64 = u64_to_i64(chunk.downloaded_bytes)?;
        stmt.execute(params![
            task_id,
            chunk_index_i64,
            start_i64,
            end_i64,
            downloaded_i64,
            chunk.completed,
            chunk.etag,
        ])?;
    }

    Ok(())
}

fn load_chunks_for_task(conn: &Connection, task_id: &str) -> Result<Vec<ChunkInfo>, DbError> {
    let mut stmt = conn.prepare(
        "SELECT task_id, chunk_index, start_byte, end_byte, downloaded_bytes, completed, etag
         FROM chunks
         WHERE task_id = ?1
         ORDER BY chunk_index ASC",
    )?;
    let raw_rows: Vec<RawChunkRow> = stmt
        .query_map(params![task_id], RawChunkRow::from_row)?
        .collect::<Result<Vec<_>, _>>()?;

    raw_rows
        .into_iter()
        .map(RawChunkRow::into_chunk)
        .collect()
}

fn load_all_chunks_grouped(conn: &Connection) -> Result<HashMap<String, Vec<ChunkInfo>>, DbError> {
    let mut stmt = conn.prepare(
        "SELECT task_id, chunk_index, start_byte, end_byte, downloaded_bytes, completed, etag
         FROM chunks
         ORDER BY task_id ASC, chunk_index ASC",
    )?;
    let raw_rows = stmt.query_map([], RawChunkRow::from_row)?;
    group_raw_chunks(raw_rows)
}

fn load_chunks_for_state(
    conn: &Connection,
    state_kind: &str,
    state_detail: Option<&str>,
) -> Result<HashMap<String, Vec<ChunkInfo>>, DbError> {
    let mut stmt = conn.prepare(
        "SELECT task_id, chunk_index, start_byte, end_byte, downloaded_bytes, completed, etag
         FROM chunks
         WHERE task_id IN (
             SELECT id FROM tasks WHERE state_kind = ?1 AND (?2 IS NULL OR state_detail = ?2)
         )
         ORDER BY task_id ASC, chunk_index ASC",
    )?;
    let raw_rows = stmt.query_map(params![state_kind, state_detail], RawChunkRow::from_row)?;
    group_raw_chunks(raw_rows)
}

fn group_raw_chunks<I>(raw_rows: I) -> Result<HashMap<String, Vec<ChunkInfo>>, DbError>
where
    I: Iterator<Item = rusqlite::Result<RawChunkRow>>,
{
    let mut grouped: HashMap<String, Vec<ChunkInfo>> = HashMap::new();
    for row in raw_rows {
        let raw = row?;
        let task_id = raw.task_id.clone();
        let chunk = raw.into_chunk()?;
        grouped.entry(task_id).or_default().push(chunk);
    }
    Ok(grouped)
}

fn encode_state(state: &TaskState) -> (&'static str, Option<&str>) {
    match state {
        TaskState::Pending => ("pending", None),
        TaskState::Resolving => ("resolving", None),
        TaskState::Queued => ("queued", None),
        TaskState::Downloading => ("downloading", None),
        TaskState::Paused => ("paused", None),
        TaskState::Verifying => ("verifying", None),
        TaskState::Extracting => ("extracting", None),
        TaskState::Completed => ("completed", None),
        TaskState::Failed { reason } => ("failed", Some(reason.as_str())),
        TaskState::Cancelled => ("cancelled", None),
    }
}

fn decode_state(kind: &str, detail: Option<String>) -> Result<TaskState, DbError> {
    match kind {
        "pending" => Ok(TaskState::Pending),
        "resolving" => Ok(TaskState::Resolving),
        "queued" => Ok(TaskState::Queued),
        "downloading" => Ok(TaskState::Downloading),
        "paused" => Ok(TaskState::Paused),
        "verifying" => Ok(TaskState::Verifying),
        "extracting" => Ok(TaskState::Extracting),
        "completed" => Ok(TaskState::Completed),
        "failed" => Ok(TaskState::Failed {
            reason: detail.unwrap_or_default(),
        }),
        "cancelled" => Ok(TaskState::Cancelled),
        other => Err(DbError::InvalidData(format!(
            "unknown task state_kind '{other}'"
        ))),
    }
}

/// Stored `end_byte` for an open-ended chunk (unknown total size, `u64::MAX` in memory).
/// SQLite integers are signed 64-bit, so `u64::MAX` itself cannot be stored.
const OPEN_ENDED_END_BYTE: i64 = -1;

fn encode_end_byte(value: u64) -> Result<i64, DbError> {
    if value == u64::MAX {
        Ok(OPEN_ENDED_END_BYTE)
    } else {
        u64_to_i64(value)
    }
}

fn decode_end_byte(value: i64) -> Result<u64, DbError> {
    if value == OPEN_ENDED_END_BYTE {
        Ok(u64::MAX)
    } else {
        i64_to_u64(value, "chunks.end_byte")
    }
}

fn u64_to_i64(value: u64) -> Result<i64, DbError> {
    i64::try_from(value).map_err(|_| {
        DbError::InvalidData(format!("u64 value {value} exceeds SQLite signed integer max"))
    })
}

fn i64_to_u64(value: i64, field: &str) -> Result<u64, DbError> {
    u64::try_from(value).map_err(|_| {
        DbError::InvalidData(format!("negative integer {value} for unsigned field '{field}'"))
    })
}

fn i64_to_u32(value: i64, field: &str) -> Result<u32, DbError> {
    u32::try_from(value).map_err(|_| {
        DbError::InvalidData(format!("integer {value} out of u32 range for field '{field}'"))
    })
}

fn parse_uuid(value: &str, field: &str) -> Result<Uuid, DbError> {
    Uuid::parse_str(value)
        .map_err(|e| DbError::InvalidData(format!("invalid UUID in '{field}' ('{value}'): {e}")))
}

fn parse_url(value: &str, field: &str) -> Result<Url, DbError> {
    Url::parse(value)
        .map_err(|e| DbError::InvalidData(format!("invalid URL in '{field}' ('{value}'): {e}")))
}

fn parse_datetime(value: &str, field: &str) -> Result<DateTime<Utc>, DbError> {
    DateTime::parse_from_rfc3339(value)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| {
            DbError::InvalidData(format!("invalid RFC3339 timestamp in '{field}' ('{value}'): {e}"))
        })
}

struct RawTaskRow {
    id: String,
    package_id: Option<String>,
    source_url: String,
    resolved_url: Option<String>,
    file_name: String,
    destination_dir: String,
    total_bytes: Option<i64>,
    downloaded_bytes: i64,
    state_kind: String,
    state_detail: Option<String>,
    headers_json: String,
    checksum: Option<String>,
    priority: i32,
    max_retries: i64,
    retry_count: i64,
    plugin_id: Option<String>,
    created_at: String,
    updated_at: String,
}

impl RawTaskRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            package_id: row.get(1)?,
            source_url: row.get(2)?,
            resolved_url: row.get(3)?,
            file_name: row.get(4)?,
            destination_dir: row.get(5)?,
            total_bytes: row.get(6)?,
            downloaded_bytes: row.get(7)?,
            state_kind: row.get(8)?,
            state_detail: row.get(9)?,
            headers_json: row.get(10)?,
            checksum: row.get(11)?,
            priority: row.get(12)?,
            max_retries: row.get(13)?,
            retry_count: row.get(14)?,
            plugin_id: row.get(15)?,
            created_at: row.get(16)?,
            updated_at: row.get(17)?,
        })
    }

    fn into_task(self, chunks: Vec<ChunkInfo>) -> Result<DownloadTask, DbError> {
        let id = parse_uuid(&self.id, "tasks.id")?;
        let package_id = self
            .package_id
            .as_deref()
            .map(|s| parse_uuid(s, "tasks.package_id"))
            .transpose()?;
        let source_url = parse_url(&self.source_url, "tasks.source_url")?;
        let resolved_url = self
            .resolved_url
            .as_deref()
            .map(|s| parse_url(s, "tasks.resolved_url"))
            .transpose()?;
        let total_bytes = self
            .total_bytes
            .map(|v| i64_to_u64(v, "tasks.total_bytes"))
            .transpose()?;
        let downloaded_bytes = i64_to_u64(self.downloaded_bytes, "tasks.downloaded_bytes")?;
        let state = decode_state(&self.state_kind, self.state_detail)?;
        let headers: HashMap<String, String> = serde_json::from_str(&self.headers_json)?;
        let max_retries = i64_to_u32(self.max_retries, "tasks.max_retries")?;
        let retry_count = i64_to_u32(self.retry_count, "tasks.retry_count")?;
        let created_at = parse_datetime(&self.created_at, "tasks.created_at")?;
        let updated_at = parse_datetime(&self.updated_at, "tasks.updated_at")?;

        Ok(DownloadTask {
            id,
            package_id,
            source_url,
            resolved_url,
            file_name: self.file_name,
            destination_dir: PathBuf::from(self.destination_dir),
            total_bytes,
            downloaded_bytes,
            state,
            chunks,
            headers,
            checksum: self.checksum,
            priority: self.priority,
            max_retries,
            retry_count,
            plugin_id: self.plugin_id,
            created_at,
            updated_at,
        })
    }
}

struct RawChunkRow {
    task_id: String,
    chunk_index: i64,
    start_byte: i64,
    end_byte: i64,
    downloaded_bytes: i64,
    completed: bool,
    etag: Option<String>,
}

impl RawChunkRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            task_id: row.get(0)?,
            chunk_index: row.get(1)?,
            start_byte: row.get(2)?,
            end_byte: row.get(3)?,
            downloaded_bytes: row.get(4)?,
            completed: row.get(5)?,
            etag: row.get(6)?,
        })
    }

    fn into_chunk(self) -> Result<ChunkInfo, DbError> {
        Ok(ChunkInfo {
            index: i64_to_u32(self.chunk_index, "chunks.chunk_index")?,
            start_byte: i64_to_u64(self.start_byte, "chunks.start_byte")?,
            end_byte: decode_end_byte(self.end_byte)?,
            downloaded_bytes: i64_to_u64(self.downloaded_bytes, "chunks.downloaded_bytes")?,
            completed: self.completed,
            etag: self.etag,
        })
    }
}

struct RawPackageRow {
    id: String,
    name: String,
    destination_dir: String,
    auto_extract: bool,
    extract_password: Option<String>,
    comment: Option<String>,
    created_at: String,
    updated_at: String,
}

impl RawPackageRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            name: row.get(1)?,
            destination_dir: row.get(2)?,
            auto_extract: row.get(3)?,
            extract_password: row.get(4)?,
            comment: row.get(5)?,
            created_at: row.get(6)?,
            updated_at: row.get(7)?,
        })
    }

    fn into_package(self, task_ids: Vec<TaskId>) -> Result<Package, DbError> {
        Ok(Package {
            id: parse_uuid(&self.id, "packages.id")?,
            name: self.name,
            destination_dir: PathBuf::from(self.destination_dir),
            task_ids,
            auto_extract: self.auto_extract,
            extract_password: self.extract_password,
            comment: self.comment,
            created_at: parse_datetime(&self.created_at, "packages.created_at")?,
            updated_at: parse_datetime(&self.updated_at, "packages.updated_at")?,
        })
    }
}
