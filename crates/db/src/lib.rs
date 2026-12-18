//! Local-first persistence backend implementing [`vortex_core::StorageBackend`].

mod batcher;
mod migrations;
mod sqlite;

use thiserror::Error;
use vortex_core::StorageError;

pub use batcher::{
    ProgressBatcher, ProgressUpdate, DEFAULT_BATCH_INTERVAL, DEFAULT_CHANNEL_CAPACITY,
};
pub use sqlite::SqliteStorage;

/// Crate-specific errors for database initialization, migrations, and queries.
#[derive(Debug, Error)]
pub enum DbError {
    #[error(transparent)]
    Core(#[from] StorageError),

    #[error("database migration failed: {0}")]
    Migration(String),

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("blocking task failed: {0}")]
    TaskJoin(String),

    #[error("invalid persisted data: {0}")]
    InvalidData(String),

    #[error("progress batcher channel closed")]
    ChannelClosed,
}

impl From<DbError> for StorageError {
    fn from(err: DbError) -> Self {
        match err {
            DbError::Core(e) => e,
            DbError::Migration(msg) => StorageError::Backend(msg),
            DbError::Sqlite(e) => sqlite::map_sqlite_to_storage_error(e),
            DbError::Serialization(e) => StorageError::Serialization(e.to_string()),
            DbError::TaskJoin(msg) | DbError::InvalidData(msg) => StorageError::Backend(msg),
            DbError::ChannelClosed => {
                StorageError::Backend("progress batcher channel closed".to_owned())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::time::Duration;

    use chrono::Utc;
    use tempfile::TempDir;
    use url::Url;
    use uuid::Uuid;
    use vortex_core::{ChunkInfo, DownloadTask, Package, StorageBackend, StorageError, TaskState};

    use super::*;

    fn sample_package(name: &str) -> Package {
        let now = Utc::now();
        Package {
            id: Uuid::new_v4(),
            name: name.to_owned(),
            destination_dir: PathBuf::from("/downloads/pkg"),
            task_ids: Vec::new(),
            auto_extract: true,
            extract_password: Some("secret123".to_owned()),
            comment: Some("archive package".to_owned()),
            created_at: now,
            updated_at: now,
        }
    }

    fn sample_task(package_id: Option<Uuid>, file_name: &str, state: TaskState) -> DownloadTask {
        let now = Utc::now();
        let mut headers = HashMap::new();
        headers.insert("User-Agent".to_owned(), "Vortex/0.1".to_owned());
        headers.insert("Referer".to_owned(), "https://example.com/".to_owned());

        DownloadTask {
            id: Uuid::new_v4(),
            package_id,
            source_url: Url::parse("https://example.com/file.zip").expect("valid url"),
            resolved_url: Some(Url::parse("https://cdn.example.com/file.zip").expect("valid url")),
            file_name: file_name.to_owned(),
            destination_dir: PathBuf::from("/downloads"),
            total_bytes: Some(2048),
            downloaded_bytes: 512,
            state,
            chunks: vec![
                ChunkInfo {
                    index: 0,
                    start_byte: 0,
                    end_byte: 1023,
                    downloaded_bytes: 512,
                    completed: false,
                    etag: Some("\"etag-0\"".to_owned()),
                },
                ChunkInfo {
                    index: 1,
                    start_byte: 1024,
                    end_byte: 2047,
                    downloaded_bytes: 0,
                    completed: false,
                    etag: None,
                },
            ],
            headers,
            checksum: Some("sha256:deadbeef".to_owned()),
            priority: 10,
            max_retries: 5,
            retry_count: 1,
            plugin_id: Some("direct".to_owned()),
            created_at: now,
            updated_at: now,
        }
    }

    #[tokio::test]
    async fn wal_mode_enabled_on_file_db_and_migrations_idempotent() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let db_path = temp_dir.path().join("nested").join("vortex.db");

        let storage = SqliteStorage::open(&db_path).expect("open file db");
        let mode = storage.journal_mode().await.expect("query journal_mode");
        assert_eq!(mode, "wal");

        // Re-opening runs migrations again and must remain idempotent.
        drop(storage);
        let reopened = SqliteStorage::open(&db_path).expect("reopen file db");
        assert_eq!(reopened.journal_mode().await.expect("journal_mode"), "wal");
    }

    #[tokio::test]
    async fn package_crud_and_task_ids_population() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");
        let mut pkg = sample_package("My Archive");

        storage.upsert_package(&pkg).await.expect("insert package");

        let fetched = storage
            .get_package(pkg.id)
            .await
            .expect("get package")
            .expect("package exists");
        assert_eq!(fetched, pkg);

        let task1 = sample_task(Some(pkg.id), "part1.rar", TaskState::Queued);
        let task2 = sample_task(Some(pkg.id), "part2.rar", TaskState::Pending);
        storage.upsert_task(&task1).await.expect("upsert task1");
        storage.upsert_task(&task2).await.expect("upsert task2");

        let fetched_with_tasks = storage
            .get_package(pkg.id)
            .await
            .expect("get package")
            .expect("package exists");
        assert_eq!(fetched_with_tasks.task_ids.len(), 2);
        assert!(fetched_with_tasks.task_ids.contains(&task1.id));
        assert!(fetched_with_tasks.task_ids.contains(&task2.id));

        pkg.name = "Renamed Archive".to_owned();
        pkg.auto_extract = false;
        pkg.comment = None;
        storage.upsert_package(&pkg).await.expect("update package");

        let all_pkgs = storage.list_packages().await.expect("list packages");
        assert_eq!(all_pkgs.len(), 1);
        assert_eq!(all_pkgs[0].name, "Renamed Archive");
        assert!(!all_pkgs[0].auto_extract);
        assert_eq!(all_pkgs[0].task_ids.len(), 2);

        // Deleting package sets task.package_id to NULL rather than failing FK constraint.
        storage
            .delete_package(pkg.id)
            .await
            .expect("delete package");
        assert!(storage
            .get_package(pkg.id)
            .await
            .expect("get deleted pkg")
            .is_none());

        let orphaned = storage
            .get_task(task1.id)
            .await
            .expect("get task1")
            .expect("task1 still exists");
        assert_eq!(orphaned.package_id, None);
    }

    #[tokio::test]
    async fn task_crud_state_filtering_chunks_and_cascade_delete() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");

        let mut t1 = sample_task(None, "alpha.bin", TaskState::Queued);
        t1.priority = 5;
        let mut t2 = sample_task(None, "beta.bin", TaskState::Downloading);
        t2.priority = 20;
        let t3 = sample_task(
            None,
            "gamma.bin",
            TaskState::Failed {
                reason: "http 503".to_owned(),
            },
        );

        storage.upsert_task(&t1).await.expect("upsert t1");
        storage.upsert_task(&t2).await.expect("upsert t2");
        storage.upsert_task(&t3).await.expect("upsert t3");

        let loaded = storage
            .get_task(t1.id)
            .await
            .expect("get t1")
            .expect("t1 exists");
        assert_eq!(loaded, t1);
        assert_eq!(loaded.chunks.len(), 2);
        assert_eq!(loaded.chunks[0].index, 0);
        assert_eq!(loaded.chunks[1].index, 1);

        let all = storage.list_tasks().await.expect("list tasks");
        assert_eq!(all.len(), 3);
        // Ordered by priority DESC, so t2 (priority 20) comes before t3 (10) and t1 (5).
        assert_eq!(all[0].id, t2.id);

        let downloading = storage
            .list_tasks_by_state(&TaskState::Downloading)
            .await
            .expect("list downloading");
        assert_eq!(downloading.len(), 1);
        assert_eq!(downloading[0].id, t2.id);

        let failed_exact = storage
            .list_tasks_by_state(&TaskState::Failed {
                reason: "http 503".to_owned(),
            })
            .await
            .expect("list failed exact");
        assert_eq!(failed_exact.len(), 1);
        assert_eq!(failed_exact[0].id, t3.id);

        storage
            .update_task_state(t1.id, TaskState::Paused)
            .await
            .expect("update state");
        let paused = storage
            .list_tasks_by_state(&TaskState::Paused)
            .await
            .expect("list paused");
        assert_eq!(paused.len(), 1);
        assert_eq!(paused[0].id, t1.id);

        let new_chunks = vec![
            ChunkInfo {
                index: 0,
                start_byte: 0,
                end_byte: 1023,
                downloaded_bytes: 1024,
                completed: true,
                etag: Some("\"done\"".to_owned()),
            },
            ChunkInfo {
                index: 1,
                start_byte: 1024,
                end_byte: 2047,
                downloaded_bytes: 512,
                completed: false,
                etag: None,
            },
        ];
        storage
            .update_task_chunks(t1.id, new_chunks.clone(), 1536)
            .await
            .expect("update chunks");

        let updated = storage
            .get_task(t1.id)
            .await
            .expect("get updated t1")
            .expect("t1 exists");
        assert_eq!(updated.downloaded_bytes, 1536);
        assert_eq!(updated.chunks, new_chunks);

        // Updating chunks of a missing task returns NotFound.
        let missing_err = storage
            .update_task_chunks(Uuid::new_v4(), vec![], 0)
            .await
            .expect_err("missing task must error");
        assert!(matches!(missing_err, StorageError::NotFound(_)));

        // Deleting task must cascade-delete its chunks in :memory: DB.
        assert_eq!(storage.count_chunks_for_task(t1.id).await.expect("count"), 2);
        storage.delete_task(t1.id).await.expect("delete t1");
        assert!(storage
            .get_task(t1.id)
            .await
            .expect("get deleted t1")
            .is_none());
        assert_eq!(storage.count_chunks_for_task(t1.id).await.expect("count"), 0);
    }

    #[tokio::test]
    async fn delete_task_cascades_to_chunks_table() {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("cascade.db");
        let storage = SqliteStorage::open(&db_path).expect("open db");

        let task = sample_task(None, "cascade.bin", TaskState::Downloading);
        storage.upsert_task(&task).await.expect("upsert task");
        storage.delete_task(task.id).await.expect("delete task");

        let conn = rusqlite::Connection::open(&db_path).expect("raw open");
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM chunks WHERE task_id = ?1",
                rusqlite::params![task.id.to_string()],
                |row| row.get(0),
            )
            .expect("count chunks");
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn settings_crud() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");

        assert_eq!(
            storage.get_setting("max_concurrent").await.expect("get"),
            None
        );

        storage
            .set_setting("max_concurrent", "4")
            .await
            .expect("set");
        storage
            .set_setting("download_dir", "/tmp/vortex")
            .await
            .expect("set");
        assert_eq!(
            storage.get_setting("max_concurrent").await.expect("get"),
            Some("4".to_owned())
        );

        storage
            .set_setting("max_concurrent", "8")
            .await
            .expect("overwrite");
        assert_eq!(
            storage.get_setting("max_concurrent").await.expect("get"),
            Some("8".to_owned())
        );

        let all = storage.list_settings().await.expect("list");
        assert_eq!(all.len(), 2);
        assert_eq!(all.get("max_concurrent").map(String::as_str), Some("8"));
        assert_eq!(
            all.get("download_dir").map(String::as_str),
            Some("/tmp/vortex")
        );

        storage
            .delete_setting("max_concurrent")
            .await
            .expect("delete");
        assert_eq!(
            storage.get_setting("max_concurrent").await.expect("get"),
            None
        );
    }

    #[tokio::test]
    async fn open_ended_chunk_of_unknown_size_download_round_trips() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");
        let mut task = sample_task(None, "stream.bin", TaskState::Downloading);
        task.total_bytes = None;
        task.downloaded_bytes = 4096;
        task.chunks = vec![ChunkInfo {
            index: 0,
            start_byte: 0,
            end_byte: u64::MAX, // what the engine uses when Content-Length is unknown
            downloaded_bytes: 4096,
            completed: false,
            etag: None,
        }];

        storage
            .upsert_task(&task)
            .await
            .expect("upsert of open-ended chunk must not overflow");
        let reloaded = storage.get_task(task.id).await.unwrap().unwrap();
        assert_eq!(reloaded.chunks, task.chunks);
    }

    #[tokio::test]
    async fn one_bad_progress_row_does_not_discard_the_rest_of_the_batch() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");
        let good = sample_task(None, "good.bin", TaskState::Downloading);
        let bad = sample_task(None, "bad.bin", TaskState::Downloading);
        storage.upsert_task(&good).await.unwrap();
        storage.upsert_task(&bad).await.unwrap();

        let chunk = |downloaded_bytes| ChunkInfo {
            index: 0,
            start_byte: 0,
            end_byte: 2047,
            downloaded_bytes,
            completed: false,
            etag: None,
        };
        storage
            .apply_progress_batch(vec![
                ProgressUpdate {
                    task_id: bad.id,
                    // Does not fit SQLite's signed integer: this row must fail on its own.
                    downloaded_bytes: u64::MAX - 1,
                    chunks: vec![chunk(u64::MAX - 1)],
                },
                ProgressUpdate {
                    task_id: good.id,
                    downloaded_bytes: 1500,
                    chunks: vec![chunk(1500)],
                },
            ])
            .await
            .expect("batch commits despite one bad row");

        let good_reloaded = storage.get_task(good.id).await.unwrap().unwrap();
        assert_eq!(good_reloaded.downloaded_bytes, 1500);
        assert_eq!(good_reloaded.chunks[0].downloaded_bytes, 1500);

        // The failed row is rolled back to its previous, consistent state.
        let bad_reloaded = storage.get_task(bad.id).await.unwrap().unwrap();
        assert_eq!(bad_reloaded.downloaded_bytes, bad.downloaded_bytes);
        assert_eq!(bad_reloaded.chunks, bad.chunks);
    }

    #[tokio::test]
    async fn progress_batcher_coalesces_and_flushes_explicitly() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");
        let task = sample_task(None, "batch.bin", TaskState::Downloading);
        storage.upsert_task(&task).await.expect("upsert task");

        // Long interval so only explicit flush triggers persistence in this test.
        let batcher = ProgressBatcher::with_config(storage.clone(), 8, Duration::from_secs(60));

        for step in 1..=5_u64 {
            let update = ProgressUpdate {
                task_id: task.id,
                downloaded_bytes: step * 256,
                chunks: vec![ChunkInfo {
                    index: 0,
                    start_byte: 0,
                    end_byte: 2047,
                    downloaded_bytes: step * 256,
                    completed: false,
                    etag: None,
                }],
            };
            batcher.send(update).await.expect("send progress");
        }

        batcher.flush().await.expect("explicit flush");

        let reloaded = storage
            .get_task(task.id)
            .await
            .expect("get task")
            .expect("task exists");
        assert_eq!(reloaded.downloaded_bytes, 5 * 256);
        assert_eq!(reloaded.chunks.len(), 1);
        assert_eq!(reloaded.chunks[0].downloaded_bytes, 5 * 256);

        batcher.shutdown().await.expect("shutdown batcher");
    }

    #[tokio::test]
    async fn progress_batcher_flushes_on_interval_and_shutdown() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");
        let t1 = sample_task(None, "interval1.bin", TaskState::Downloading);
        let t2 = sample_task(None, "interval2.bin", TaskState::Downloading);
        storage.upsert_task(&t1).await.expect("upsert t1");
        storage.upsert_task(&t2).await.expect("upsert t2");

        let batcher =
            ProgressBatcher::with_config(storage.clone(), 16, Duration::from_millis(80));

        assert!(batcher
            .try_send(ProgressUpdate {
                task_id: t1.id,
                downloaded_bytes: 900,
                chunks: vec![ChunkInfo {
                    index: 0,
                    start_byte: 0,
                    end_byte: 1023,
                    downloaded_bytes: 900,
                    completed: false,
                    etag: None,
                }],
            })
            .expect("try_send t1"));

        tokio::time::sleep(Duration::from_millis(200)).await;

        let loaded_t1 = storage
            .get_task(t1.id)
            .await
            .expect("get t1")
            .expect("t1 exists");
        assert_eq!(loaded_t1.downloaded_bytes, 900);

        batcher
            .send(ProgressUpdate {
                task_id: t2.id,
                downloaded_bytes: 1800,
                chunks: vec![ChunkInfo {
                    index: 0,
                    start_byte: 0,
                    end_byte: 2047,
                    downloaded_bytes: 1800,
                    completed: false,
                    etag: None,
                }],
            })
            .await
            .expect("send t2");

        batcher.shutdown().await.expect("shutdown flushes t2");

        let loaded_t2 = storage
            .get_task(t2.id)
            .await
            .expect("get t2")
            .expect("t2 exists");
        assert_eq!(loaded_t2.downloaded_bytes, 1800);
    }

    #[tokio::test]
    async fn progress_batcher_default_500ms_flush_and_bounded_try_send() {
        let storage = SqliteStorage::open_in_memory().expect("open in-memory db");
        let task = sample_task(None, "default_interval.bin", TaskState::Downloading);
        storage.upsert_task(&task).await.expect("upsert task");

        let batcher = ProgressBatcher::new(storage.clone());
        batcher
            .send(ProgressUpdate {
                task_id: task.id,
                downloaded_bytes: 1234,
                chunks: vec![ChunkInfo {
                    index: 0,
                    start_byte: 0,
                    end_byte: 2047,
                    downloaded_bytes: 1234,
                    completed: false,
                    etag: None,
                }],
            })
            .await
            .expect("send update");

        // Wait slightly longer than DEFAULT_BATCH_INTERVAL (500ms).
        tokio::time::sleep(Duration::from_millis(650)).await;

        let reloaded = storage
            .get_task(task.id)
            .await
            .expect("get task")
            .expect("task exists");
        assert_eq!(reloaded.downloaded_bytes, 1234);
        batcher.shutdown().await.expect("shutdown");

        // Verify bounded try_send does not block when capacity is tiny.
        let tiny_batcher =
            ProgressBatcher::with_config(storage, 1, Duration::from_secs(60));
        for i in 0..50_u64 {
            let _ = tiny_batcher.try_send(ProgressUpdate {
                task_id: task.id,
                downloaded_bytes: i,
                chunks: Vec::new(),
            });
        }
        tiny_batcher.shutdown().await.expect("shutdown tiny");
    }
}
