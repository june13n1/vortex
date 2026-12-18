//! Idempotent SQLite schema migration runner.

use chrono::Utc;
use rusqlite::{params, Connection};

use crate::DbError;

const MIGRATIONS: &[(i64, &str)] = &[(1, include_str!("../migrations/0001_init.sql"))];

/// Ensures the `schema_migrations` table exists and applies all pending migrations idempotently.
pub(crate) fn run_migrations(conn: &mut Connection) -> Result<(), DbError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL
        );",
    )
    .map_err(|e| DbError::Migration(format!("failed to create schema_migrations table: {e}")))?;

    for &(version, sql) in MIGRATIONS {
        let already_applied: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = ?1)",
                params![version],
                |row| row.get(0),
            )
            .map_err(|e| {
                DbError::Migration(format!(
                    "failed to query migration version {version}: {e}"
                ))
            })?;

        if already_applied {
            continue;
        }

        let tx = conn.transaction().map_err(|e| {
            DbError::Migration(format!("failed to start migration {version} tx: {e}"))
        })?;

        tx.execute_batch(sql).map_err(|e| {
            DbError::Migration(format!("failed to apply migration {version}: {e}"))
        })?;

        let now = Utc::now().to_rfc3339();
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
            params![version, now],
        )
        .map_err(|e| {
            DbError::Migration(format!(
                "failed to record migration {version} in schema_migrations: {e}"
            ))
        })?;

        tx.commit().map_err(|e| {
            DbError::Migration(format!("failed to commit migration {version}: {e}"))
        })?;

        tracing::info!(migration_version = version, "applied sqlite migration");
    }

    Ok(())
}
