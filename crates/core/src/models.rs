use std::collections::HashMap;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

/// Unique identifier for a [`DownloadTask`].
pub type TaskId = Uuid;

/// Unique identifier for a [`Package`].
pub type PackageId = Uuid;

/// Lifecycle states of a download task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", content = "detail", rename_all = "snake_case")]
pub enum TaskState {
    Pending,
    Resolving,
    Queued,
    Downloading,
    Paused,
    Verifying,
    Extracting,
    Completed,
    Failed { reason: String },
    Cancelled,
}

/// Byte-range progress metadata for a single download chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkInfo {
    pub index: u32,
    pub start_byte: u64,
    pub end_byte: u64,
    pub downloaded_bytes: u64,
    pub completed: bool,
    pub etag: Option<String>,
}

/// Core unit of work representing a single file download.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadTask {
    pub id: TaskId,
    pub package_id: Option<PackageId>,
    pub source_url: Url,
    pub resolved_url: Option<Url>,
    pub file_name: String,
    pub destination_dir: PathBuf,
    pub total_bytes: Option<u64>,
    pub downloaded_bytes: u64,
    pub state: TaskState,
    pub chunks: Vec<ChunkInfo>,
    pub headers: HashMap<String, String>,
    pub checksum: Option<String>,
    pub priority: i32,
    pub max_retries: u32,
    pub retry_count: u32,
    pub plugin_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Logical grouping of related [`DownloadTask`] items (e.g. multi-part archives or albums).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Package {
    pub id: PackageId,
    pub name: String,
    pub destination_dir: PathBuf,
    pub task_ids: Vec<TaskId>,
    pub auto_extract: bool,
    pub extract_password: Option<String>,
    pub comment: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Direct downloadable resource metadata produced by a plugin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedFile {
    pub direct_url: Url,
    pub file_name: Option<String>,
    pub file_size: Option<u64>,
    pub headers: HashMap<String, String>,
    pub checksum: Option<String>,
    pub resumable: bool,
    pub max_connections: Option<u32>,
}

/// Result returned by a hoster/crawler plugin after inspecting a URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum PluginResult {
    DirectDownload(ResolvedFile),
    LinkCollection {
        package_name: Option<String>,
        urls: Vec<Url>,
    },
    WaitRequired {
        wait_seconds: u64,
        reason: Option<String>,
    },
    RequiresAuth {
        provider: String,
    },
    CaptchaRequired {
        challenge_type: String,
        payload: serde_json::Value,
    },
    Unavailable {
        reason: String,
    },
}

/// Static descriptor for an available hoster/crawler plugin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginMetadata {
    pub id: String,
    pub name: String,
    pub version: String,
    pub supported_domains: Vec<String>,
}

/// Execution context passed to a plugin during URL resolution.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginContext {
    pub headers: HashMap<String, String>,
    pub cookies: HashMap<String, String>,
    pub credentials: Option<serde_json::Value>,
    pub timeout_secs: Option<u64>,
}

/// Domain events broadcast across layers via [`crate::traits::EventBus`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", content = "payload", rename_all = "snake_case")]
pub enum DomainEvent {
    TaskAdded {
        task_id: TaskId,
        package_id: Option<PackageId>,
    },
    TaskStateChanged {
        task_id: TaskId,
        previous: TaskState,
        current: TaskState,
    },
    TaskProgress {
        task_id: TaskId,
        downloaded_bytes: u64,
        total_bytes: Option<u64>,
        speed_bytes_per_sec: u64,
    },
    ChunkUpdated {
        task_id: TaskId,
        chunk: ChunkInfo,
    },
    TaskRemoved {
        task_id: TaskId,
    },
    PackageUpdated {
        package_id: PackageId,
    },
    ExtractionStarted {
        package_id: PackageId,
        archive_path: PathBuf,
    },
    ExtractionCompleted {
        package_id: PackageId,
        extracted_files: Vec<PathBuf>,
    },
    ExtractionFailed {
        package_id: PackageId,
        reason: String,
    },
    PluginEvent {
        plugin_id: String,
        message: String,
    },
}
