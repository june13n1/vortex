use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use url::Url;
use uuid::Uuid;
use vortex_api::{AddTaskRequest, ApiError, ApiService, ApiState, LinkAnalysisItem};
use vortex_core::{
    ArchiveExtractor, BroadcastEventBus, ChunkInfo, DomainEvent, DownloadConfig, DownloadEngine,
    DownloadError, DownloadTask, EventBus, EventBusError, Package, PackageId, PluginContext,
    PluginResult, PluginRunner, QueueHandle, QueueManager, ResolvedFile, StorageBackend,
    StorageError, TaskId, TaskState,
};
use vortex_db::{ProgressBatcher, ProgressUpdate, SqliteStorage};
use vortex_extractor::SystemArchiveExtractor;
use vortex_plugin_host::JsPluginHost;

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:17890";
const DEFAULT_DB_PATH: &str = "./vortex.db";
const DEFAULT_PLUGINS_DIR: &str = "./plugins/examples";
const DEFAULT_DOWNLOAD_DIR: &str = "./downloads";
const DEFAULT_MAX_CONCURRENT_DOWNLOADS: usize = 4;
const DEFAULT_EVENT_BUS_CAPACITY: usize = 1024;
const DEFAULT_QUEUE_CHANNEL_CAPACITY: usize = 256;
const SPEED_LIMIT_SETTING_KEY: &str = "global_speed_limit";

/// Runtime configuration for the Vortex daemon.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub bind_addr: SocketAddr,
    pub db_path: PathBuf,
    pub plugins_dir: Option<PathBuf>,
    pub plugins_dir_explicit: bool,
    pub default_download_dir: PathBuf,
    pub max_concurrent_downloads: usize,
    pub event_bus_capacity: usize,
    pub download_config: DownloadConfig,
    /// Secret required by the HTTP/WebSocket API. `None` generates a random one at startup
    /// (read it back with [`DaemonService::api_token`]).
    pub api_token: Option<String>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            bind_addr: DEFAULT_BIND_ADDR
                .parse()
                .expect("default bind address is valid"),
            db_path: PathBuf::from(DEFAULT_DB_PATH),
            plugins_dir: Some(PathBuf::from(DEFAULT_PLUGINS_DIR)),
            plugins_dir_explicit: false,
            default_download_dir: PathBuf::from(DEFAULT_DOWNLOAD_DIR),
            max_concurrent_downloads: DEFAULT_MAX_CONCURRENT_DOWNLOADS,
            event_bus_capacity: DEFAULT_EVENT_BUS_CAPACITY,
            download_config: DownloadConfig {
                persist_interval: Duration::from_millis(500),
                ..DownloadConfig::default()
            },
            api_token: None,
        }
    }
}

impl DaemonConfig {
    /// Builds [`DaemonConfig`] from environment variables with sensible defaults.
    pub fn from_env() -> anyhow::Result<Self> {
        let mut config = Self::default();

        if let Ok(raw_addr) = std::env::var("VORTEX_BIND_ADDR") {
            let trimmed = raw_addr.trim();
            if !trimmed.is_empty() {
                config.bind_addr = trimmed.parse()?;
            }
        }

        if let Ok(raw_db) = std::env::var("VORTEX_DB_PATH") {
            let trimmed = raw_db.trim();
            if !trimmed.is_empty() {
                config.db_path = PathBuf::from(trimmed);
            }
        }

        if let Ok(raw_plugins) = std::env::var("VORTEX_PLUGINS_DIR") {
            let trimmed = raw_plugins.trim();
            if trimmed.is_empty() {
                config.plugins_dir = None;
            } else {
                config.plugins_dir = Some(PathBuf::from(trimmed));
                config.plugins_dir_explicit = true;
            }
        }

        if let Ok(raw_dl_dir) = std::env::var("VORTEX_DOWNLOAD_DIR") {
            let trimmed = raw_dl_dir.trim();
            if !trimmed.is_empty() {
                config.default_download_dir = PathBuf::from(trimmed);
            }
        }

        if let Ok(raw_max) = std::env::var("VORTEX_MAX_CONCURRENT_DOWNLOADS") {
            let trimmed = raw_max.trim();
            if !trimmed.is_empty() {
                config.max_concurrent_downloads = trimmed.parse::<usize>()?.max(1);
            }
        }

        if let Ok(raw_token) = std::env::var("VORTEX_API_TOKEN") {
            let trimmed = raw_token.trim();
            if !trimmed.is_empty() {
                if trimmed.len() < 32 {
                    anyhow::bail!("VORTEX_API_TOKEN must be at least 32 characters");
                }
                config.api_token = Some(trimmed.to_string());
            }
        }

        Ok(config)
    }
}

/// [`StorageBackend`] adapter that routes high-frequency chunk progress updates through
/// [`ProgressBatcher`] (500ms coalesced SQLite transactions) while flushing before
/// full task mutations or deletes so newer task snapshots are never overwritten.
#[derive(Clone)]
struct BatchedStorage {
    sqlite: SqliteStorage,
    batcher: Arc<ProgressBatcher>,
}

#[async_trait]
impl StorageBackend for BatchedStorage {
    async fn upsert_task(&self, task: &DownloadTask) -> Result<(), StorageError> {
        // Flush any buffered chunk progress first so older progress snapshots
        // cannot overwrite this task's updated bytes/chunks afterwards.
        let _ = self.batcher.flush().await;
        self.sqlite.upsert_task(task).await
    }

    async fn get_task(&self, id: TaskId) -> Result<Option<DownloadTask>, StorageError> {
        self.sqlite.get_task(id).await
    }

    async fn list_tasks(&self) -> Result<Vec<DownloadTask>, StorageError> {
        self.sqlite.list_tasks().await
    }

    async fn list_tasks_by_state(&self, state: &TaskState) -> Result<Vec<DownloadTask>, StorageError> {
        self.sqlite.list_tasks_by_state(state).await
    }

    async fn update_task_state(&self, id: TaskId, state: TaskState) -> Result<(), StorageError> {
        self.sqlite.update_task_state(id, state).await
    }

    async fn update_task_chunks(
        &self,
        id: TaskId,
        chunks: Vec<ChunkInfo>,
        downloaded_bytes: u64,
    ) -> Result<(), StorageError> {
        let update = ProgressUpdate {
            task_id: id,
            chunks,
            downloaded_bytes,
        };
        match self.batcher.try_send(update) {
            Ok(_) => Ok(()),
            Err(err) => Err(StorageError::from(err)),
        }
    }

    async fn delete_task(&self, id: TaskId) -> Result<(), StorageError> {
        let _ = self.batcher.flush().await;
        self.sqlite.delete_task(id).await
    }

    async fn upsert_package(&self, package: &Package) -> Result<(), StorageError> {
        self.sqlite.upsert_package(package).await
    }

    async fn get_package(&self, id: PackageId) -> Result<Option<Package>, StorageError> {
        self.sqlite.get_package(id).await
    }

    async fn list_packages(&self) -> Result<Vec<Package>, StorageError> {
        self.sqlite.list_packages().await
    }

    async fn delete_package(&self, id: PackageId) -> Result<(), StorageError> {
        self.sqlite.delete_package(id).await
    }
}

/// Core Vortex daemon application service implementing [`vortex_api::ApiService`].
pub struct DaemonService {
    storage: SqliteStorage,
    batched_storage: Arc<BatchedStorage>,
    batcher: Arc<ProgressBatcher>,
    event_bus: Arc<BroadcastEventBus>,
    plugin_host: Arc<JsPluginHost>,
    extractor: Arc<SystemArchiveExtractor>,
    queue: QueueHandle,
    default_download_dir: PathBuf,
    event_worker: Mutex<Option<JoinHandle<()>>>,
    api_token: Arc<str>,
}

impl DaemonService {
    /// Initializes all daemon subsystems (SQLite WAL DB, ProgressBatcher, EventBus,
    /// JsPluginHost, SystemArchiveExtractor, DownloadEngine, QueueManager, and
    /// domain event post-processing).
    pub async fn start(config: DaemonConfig) -> anyhow::Result<Arc<Self>> {
        let storage = SqliteStorage::open(&config.db_path)?;
        let batcher = Arc::new(ProgressBatcher::new(storage.clone()));
        let batched_storage = Arc::new(BatchedStorage {
            sqlite: storage.clone(),
            batcher: Arc::clone(&batcher),
        });

        let event_bus = Arc::new(BroadcastEventBus::new(config.event_bus_capacity));
        let plugin_host = Arc::new(JsPluginHost::new()?);

        if let Some(plugins_dir) = &config.plugins_dir {
            if plugins_dir.is_dir() {
                let loaded = plugin_host.load_dir(plugins_dir).await?;
                tracing::info!(
                    dir = %plugins_dir.display(),
                    count = loaded.len(),
                    "loaded JavaScript plugins"
                );
            } else if config.plugins_dir_explicit {
                tracing::warn!(
                    dir = %plugins_dir.display(),
                    "configured VORTEX_PLUGINS_DIR does not exist"
                );
            }
        }

        let extractor = Arc::new(SystemArchiveExtractor::new());
        let engine = Arc::new(DownloadEngine::new(config.download_config)?);
        let global_limiter = Arc::clone(engine.global_limiter());

        if let Some(raw_limit) = storage.get_setting(SPEED_LIMIT_SETTING_KEY).await? {
            if let Ok(limit) = raw_limit.trim().parse::<u64>() {
                if limit > 0 {
                    global_limiter.set_limit(Some(limit)).await;
                }
            }
        }

        let engine = Arc::new(
            DownloadEngine::with_dependencies(
                engine.config().clone(),
                global_limiter,
                Some(event_bus.clone()),
                Some(batched_storage.clone()),
            )?,
        );

        let queue = QueueManager::spawn(
            engine,
            config.max_concurrent_downloads,
            DEFAULT_QUEUE_CHANNEL_CAPACITY,
        );

        recover_interrupted_tasks(&storage).await?;

        let subscription = event_bus.subscribe().await?;
        let worker_storage = storage.clone();
        let worker_extractor = Arc::clone(&extractor);
        let worker_bus = Arc::clone(&event_bus);
        let event_worker = tokio::spawn(run_domain_event_bridge(
            subscription,
            worker_storage,
            worker_extractor,
            worker_bus,
        ));

        Ok(Arc::new(Self {
            storage,
            batched_storage,
            batcher,
            event_bus,
            plugin_host,
            extractor,
            queue,
            default_download_dir: config.default_download_dir,
            event_worker: Mutex::new(Some(event_worker)),
            api_token: Arc::from(
                config
                    .api_token
                    .unwrap_or_else(vortex_api::generate_api_token),
            ),
        }))
    }

    /// Returns the secret API clients must present (see [`vortex_api::ApiState::auth_token`]).
    pub fn api_token(&self) -> &str {
        &self.api_token
    }

    /// Returns the [`ApiState`] required by `vortex_api::serve` / `serve_with_listener`.
    pub fn api_state(self: &Arc<Self>) -> ApiState {
        ApiState {
            service: Arc::clone(self) as Arc<dyn ApiService>,
            event_bus: Arc::clone(&self.event_bus) as Arc<dyn EventBus>,
            auth_token: Arc::clone(&self.api_token),
        }
    }

    /// Returns a handle to the underlying [`SqliteStorage`].
    pub fn storage(&self) -> &SqliteStorage {
        &self.storage
    }

    /// Returns a handle to the [`BroadcastEventBus`].
    pub fn event_bus(&self) -> &Arc<BroadcastEventBus> {
        &self.event_bus
    }

    /// Returns a handle to the [`JsPluginHost`].
    pub fn plugin_host(&self) -> &Arc<JsPluginHost> {
        &self.plugin_host
    }

    /// Returns a handle to the [`SystemArchiveExtractor`].
    pub fn extractor(&self) -> &Arc<SystemArchiveExtractor> {
        &self.extractor
    }

    /// Returns a clone of the [`QueueHandle`].
    pub fn queue(&self) -> &QueueHandle {
        &self.queue
    }

    /// Gracefully shuts down active downloads, flushes pending progress batches,
    /// and stops background workers.
    pub async fn shutdown(&self) -> anyhow::Result<()> {
        if let Err(err) = self.queue.shutdown().await {
            tracing::warn!(error = %err, "queue shutdown returned error");
        }

        if let Err(err) = self.batcher.shutdown().await {
            tracing::warn!(error = %err, "progress batcher shutdown returned error");
        }

        let worker_handle = {
            let mut guard = self.event_worker.lock().await;
            guard.take()
        };
        if let Some(handle) = worker_handle {
            handle.abort();
            let _ = handle.await;
        }

        Ok(())
    }

    /// Removes a cancelled task from the queue once its worker has really exited.
    ///
    /// The reported state can already read `Cancelled` while the worker is still writing
    /// its final state to storage. Deleting the row before that write lands would let the
    /// write bring the task back, so keep retrying until the queue lets go of it, and
    /// report a retryable conflict (leaving the row alone) if the worker is too slow.
    async fn remove_from_queue_when_stopped(&self, id: TaskId) -> Result<(), ApiError> {
        let deadline = tokio::time::Instant::now() + DELETE_STOP_TIMEOUT;
        loop {
            match self.queue.remove(id).await {
                Ok(()) | Err(DownloadError::TaskNotFound(_)) => return Ok(()),
                Err(DownloadError::InvalidState(_)) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(DownloadError::InvalidState(_)) => {
                    return Err(ApiError::Conflict(format!(
                        "task {id} is still stopping; retry the delete shortly"
                    )));
                }
                Err(err) => return Err(map_download_error(err)),
            }
        }
    }
}

#[async_trait]
impl ApiService for DaemonService {
    async fn list_tasks(&self) -> Result<Vec<DownloadTask>, ApiError> {
        let persisted = self
            .storage
            .list_tasks()
            .await
            .map_err(vortex_core::CoreError::from)?;
        let live = self.queue.list_tasks().await;

        let mut merged: HashMap<TaskId, DownloadTask> =
            persisted.into_iter().map(|t| (t.id, t)).collect();
        for task in live {
            if let Some(entry) = merged.get_mut(&task.id) {
                *entry = task;
            }
        }

        let mut tasks: Vec<DownloadTask> = merged.into_values().collect();
        tasks.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then_with(|| a.created_at.cmp(&b.created_at))
        });
        Ok(tasks)
    }

    async fn add_task(&self, req: AddTaskRequest) -> Result<DownloadTask, ApiError> {
        validate_http_url(&req.url)?;

        let mut resolved_url = req.url.clone();
        let mut resolved_file_name: Option<String> = None;
        let mut resolved_size: Option<u64> = None;
        let mut resolved_headers: HashMap<String, String> = HashMap::new();
        let mut resolved_checksum: Option<String> = None;
        let mut used_plugin_id: Option<String> = None;

        let plugin_ctx = PluginContext {
            headers: req.headers.clone(),
            ..Default::default()
        };

        if let Some(plugin_id) = self
            .plugin_host
            .can_handle(&req.url)
            .await
            .map_err(vortex_core::CoreError::from)?
        {
            match self.plugin_host.resolve_url(&req.url, &plugin_ctx).await {
                Ok(PluginResult::DirectDownload(file)) => {
                    resolved_url = file.direct_url;
                    resolved_file_name = file.file_name;
                    resolved_size = file.file_size;
                    resolved_headers = file.headers;
                    resolved_checksum = file.checksum;
                    used_plugin_id = Some(plugin_id);
                }
                Ok(PluginResult::LinkCollection { urls, .. }) => {
                    if let Some(first_url) = urls.into_iter().next() {
                        resolved_url = first_url;
                        used_plugin_id = Some(plugin_id);
                    }
                }
                Ok(PluginResult::RequiresAuth { provider }) => {
                    return Err(ApiError::BadRequest(format!(
                        "authentication required for provider '{provider}'"
                    )));
                }
                Ok(PluginResult::CaptchaRequired { challenge_type, .. }) => {
                    return Err(ApiError::BadRequest(format!(
                        "captcha challenge required ({challenge_type})"
                    )));
                }
                Ok(PluginResult::WaitRequired {
                    wait_seconds,
                    reason,
                }) => {
                    return Err(ApiError::BadRequest(format!(
                        "hoster wait required ({wait_seconds}s): {}",
                        reason.unwrap_or_else(|| "please retry later".to_string())
                    )));
                }
                Ok(PluginResult::Unavailable { reason }) => {
                    tracing::warn!(
                        url = %req.url,
                        plugin_id = %plugin_id,
                        reason = %reason,
                        "plugin returned unavailable; falling back to direct download"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        url = %req.url,
                        plugin_id = %plugin_id,
                        error = %err,
                        "plugin resolution failed; falling back to direct download"
                    );
                }
            }
        }

        let file_name = choose_file_name(
            req.file_name.as_deref(),
            resolved_file_name.as_deref(),
            &resolved_url,
            &req.url,
        );
        let destination_dir =
            resolve_destination_dir(req.destination_dir, &self.default_download_dir)?;

        resolved_headers.extend(req.headers);

        let now = Utc::now();
        let task = DownloadTask {
            id: Uuid::new_v4(),
            package_id: req.package_id,
            source_url: req.url,
            resolved_url: Some(resolved_url),
            file_name,
            destination_dir,
            total_bytes: resolved_size,
            downloaded_bytes: 0,
            state: TaskState::Pending,
            chunks: Vec::new(),
            headers: resolved_headers,
            checksum: resolved_checksum,
            priority: req.priority.unwrap_or(0),
            max_retries: 3,
            retry_count: 0,
            plugin_id: used_plugin_id,
            created_at: now,
            updated_at: now,
        };

        let task_id = task.id;
        self.queue
            .enqueue(task.clone())
            .await
            .map_err(map_download_error)?;

        let queued_task = match self.queue.get_task(task_id).await {
            Some(live) => live,
            None => self
                .storage
                .get_task(task_id)
                .await
                .map_err(vortex_core::CoreError::from)?
                .unwrap_or(DownloadTask {
                    state: TaskState::Queued,
                    ..task
                }),
        };

        Ok(queued_task)
    }

    async fn pause_task(&self, id: TaskId) -> Result<(), ApiError> {
        match self.queue.pause(id).await {
            Ok(()) => Ok(()),
            Err(DownloadError::TaskNotFound(_)) => {
                let Some(task) = self
                    .storage
                    .get_task(id)
                    .await
                    .map_err(vortex_core::CoreError::from)?
                else {
                    return Err(ApiError::NotFound(format!("task {id} not found")));
                };

                match task.state {
                    TaskState::Paused => Ok(()),
                    TaskState::Pending
                    | TaskState::Resolving
                    | TaskState::Queued
                    | TaskState::Downloading => {
                        let previous = task.state;
                        self.batched_storage
                            .update_task_state(id, TaskState::Paused)
                            .await
                            .map_err(vortex_core::CoreError::from)?;
                        let _ = self
                            .event_bus
                            .publish(DomainEvent::TaskStateChanged {
                                task_id: id,
                                previous,
                                current: TaskState::Paused,
                            })
                            .await;
                        Ok(())
                    }
                    other => Err(ApiError::Conflict(format!(
                        "cannot pause task in state {other:?}"
                    ))),
                }
            }
            Err(err) => Err(map_download_error(err)),
        }
    }

    async fn resume_task(&self, id: TaskId) -> Result<(), ApiError> {
        match self.queue.resume(id).await {
            Ok(()) => Ok(()),
            Err(DownloadError::TaskNotFound(_)) => {
                let Some(mut task) = self
                    .storage
                    .get_task(id)
                    .await
                    .map_err(vortex_core::CoreError::from)?
                else {
                    return Err(ApiError::NotFound(format!("task {id} not found")));
                };

                // The task is not in the live queue, so a persisted Queued/Downloading/Resolving
                // state is stale (left by a crash or a kill) and must be re-enqueued too.
                match task.state {
                    TaskState::Queued
                    | TaskState::Downloading
                    | TaskState::Resolving
                    | TaskState::Paused
                    | TaskState::Failed { .. }
                    | TaskState::Cancelled
                    | TaskState::Pending => {
                        task.state = TaskState::Pending;
                        task.updated_at = Utc::now();
                        self.queue
                            .enqueue(task)
                            .await
                            .map_err(map_download_error)?;
                        Ok(())
                    }
                    other => Err(ApiError::Conflict(format!(
                        "cannot resume task in state {other:?}"
                    ))),
                }
            }
            Err(err) => Err(map_download_error(err)),
        }
    }

    async fn delete_task(&self, id: TaskId) -> Result<(), ApiError> {
        let in_queue = self.queue.get_task(id).await.is_some();
        let in_storage = self
            .storage
            .get_task(id)
            .await
            .map_err(vortex_core::CoreError::from)?
            .is_some();

        if !in_queue && !in_storage {
            return Err(ApiError::NotFound(format!("task {id} not found")));
        }

        if in_queue {
            match self.queue.cancel(id).await {
                Ok(()) | Err(DownloadError::TaskNotFound(_)) => {}
                Err(DownloadError::InvalidState(_)) => {
                    // Already completed or cancelled; safe to remove and delete.
                }
                Err(err) => return Err(map_download_error(err)),
            }
            self.remove_from_queue_when_stopped(id).await?;
        }

        self.batched_storage
            .delete_task(id)
            .await
            .map_err(vortex_core::CoreError::from)?;
        let _ = self
            .event_bus
            .publish(DomainEvent::TaskRemoved { task_id: id })
            .await;

        Ok(())
    }

    async fn list_packages(&self) -> Result<Vec<Package>, ApiError> {
        let packages = self
            .storage
            .list_packages()
            .await
            .map_err(vortex_core::CoreError::from)?;
        Ok(packages)
    }

    async fn analyze_urls(&self, urls: Vec<Url>) -> Result<Vec<LinkAnalysisItem>, ApiError> {
        let ctx = PluginContext::default();
        let mut results = Vec::with_capacity(urls.len());

        for url in urls {
            if validate_http_url(&url).is_err() {
                results.push(LinkAnalysisItem {
                    url,
                    plugin_id: None,
                    result: PluginResult::Unavailable {
                        reason: "only http and https URLs are supported".to_string(),
                    },
                });
                continue;
            }

            match self.plugin_host.can_handle(&url).await {
                Ok(Some(plugin_id)) => match self.plugin_host.resolve_url(&url, &ctx).await {
                    Ok(result) => results.push(LinkAnalysisItem {
                        url,
                        plugin_id: Some(plugin_id),
                        result,
                    }),
                    Err(err) => results.push(LinkAnalysisItem {
                        url,
                        plugin_id: Some(plugin_id),
                        result: PluginResult::Unavailable {
                            reason: err.to_string(),
                        },
                    }),
                },
                Ok(None) => {
                    let direct = ResolvedFile {
                        direct_url: url.clone(),
                        file_name: infer_file_name(&url),
                        file_size: None,
                        headers: HashMap::new(),
                        checksum: None,
                        resumable: true,
                        max_connections: None,
                    };
                    results.push(LinkAnalysisItem {
                        url,
                        plugin_id: None,
                        result: PluginResult::DirectDownload(direct),
                    });
                }
                Err(err) => results.push(LinkAnalysisItem {
                    url,
                    plugin_id: None,
                    result: PluginResult::Unavailable {
                        reason: err.to_string(),
                    },
                }),
            }
        }

        Ok(results)
    }

    async fn get_global_speed_limit(&self) -> Result<Option<u64>, ApiError> {
        Ok(self.queue.global_speed_limit().await)
    }

    async fn set_global_speed_limit(&self, bytes_per_sec: Option<u64>) -> Result<(), ApiError> {
        let normalized = bytes_per_sec.filter(|&v| v > 0);
        self.queue
            .set_global_speed_limit(normalized)
            .await
            .map_err(map_download_error)?;

        match normalized {
            Some(limit) => self
                .storage
                .set_setting(SPEED_LIMIT_SETTING_KEY, &limit.to_string())
                .await
                .map_err(|e| vortex_core::CoreError::Storage(e.into()))?,
            None => self
                .storage
                .delete_setting(SPEED_LIMIT_SETTING_KEY)
                .await
                .map_err(|e| vortex_core::CoreError::Storage(e.into()))?,
        }

        Ok(())
    }
}

/// Marks tasks that were active when the previous process ended without a graceful
/// shutdown (crash, kill, power loss) as `Paused`.
///
/// Graceful shutdown already pauses everything; this makes a hard stop end in the same
/// state, so `resume` works on them and the UI does not show a download that never runs.
/// Chunk progress is kept, so resuming continues from the persisted offsets.
async fn recover_interrupted_tasks(storage: &SqliteStorage) -> anyhow::Result<()> {
    let mut recovered = 0usize;
    for task in storage.list_tasks().await? {
        if matches!(
            task.state,
            TaskState::Pending
                | TaskState::Resolving
                | TaskState::Queued
                | TaskState::Downloading
                | TaskState::Verifying
        ) {
            storage.update_task_state(task.id, TaskState::Paused).await?;
            recovered += 1;
        }
    }
    if recovered > 0 {
        tracing::info!(
            count = recovered,
            "marked tasks interrupted by an unclean shutdown as paused"
        );
    }
    Ok(())
}

async fn run_domain_event_bridge(
    mut subscription: Box<dyn vortex_core::EventSubscription>,
    storage: SqliteStorage,
    extractor: Arc<SystemArchiveExtractor>,
    event_bus: Arc<BroadcastEventBus>,
) {
    let mut extracted_packages: HashSet<PackageId> = HashSet::new();

    loop {
        match subscription.recv().await {
            Ok(DomainEvent::TaskStateChanged {
                task_id,
                current: TaskState::Completed,
                ..
            }) => {
                handle_completed_task_auto_extract(
                    task_id,
                    &storage,
                    &extractor,
                    &event_bus,
                    &mut extracted_packages,
                )
                .await;
            }
            Ok(_) => {}
            Err(EventBusError::Lagged(skipped)) => {
                tracing::warn!(skipped, "daemon domain event bridge lagged behind");
            }
            Err(EventBusError::Closed) => break,
            Err(err) => {
                tracing::warn!(error = %err, "daemon domain event bridge stopped");
                break;
            }
        }
    }
}

async fn handle_completed_task_auto_extract(
    task_id: TaskId,
    storage: &SqliteStorage,
    extractor: &SystemArchiveExtractor,
    event_bus: &BroadcastEventBus,
    extracted_packages: &mut HashSet<PackageId>,
) {
    let Ok(Some(task)) = storage.get_task(task_id).await else {
        return;
    };
    let Some(package_id) = task.package_id else {
        return;
    };
    if extracted_packages.contains(&package_id) {
        return;
    }

    let Ok(Some(package)) = storage.get_package(package_id).await else {
        return;
    };
    if !package.auto_extract {
        return;
    }

    let mut archive_entries = Vec::new();
    for member_id in &package.task_ids {
        let Ok(Some(member)) = storage.get_task(*member_id).await else {
            return;
        };
        if member.state != TaskState::Completed {
            return;
        }
        let path = member.destination_dir.join(&member.file_name);
        if extractor.supports(&path) {
            archive_entries.push(path);
        }
    }

    if archive_entries.is_empty() {
        return;
    }

    extracted_packages.insert(package_id);

    for archive_path in archive_entries {
        let _ = event_bus
            .publish(DomainEvent::ExtractionStarted {
                package_id,
                archive_path: archive_path.clone(),
            })
            .await;

        match extractor
            .extract(
                &archive_path,
                &package.destination_dir,
                package.extract_password.as_deref(),
            )
            .await
        {
            Ok(extracted_files) => {
                let _ = event_bus
                    .publish(DomainEvent::ExtractionCompleted {
                        package_id,
                        extracted_files,
                    })
                    .await;
            }
            Err(err) => {
                let _ = event_bus
                    .publish(DomainEvent::ExtractionFailed {
                        package_id,
                        reason: err.to_string(),
                    })
                    .await;
            }
        }
    }
}

fn validate_http_url(url: &Url) -> Result<(), ApiError> {
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(ApiError::BadRequest(format!(
            "unsupported URL '{url}': only http and https URLs with a host are allowed"
        )));
    }
    Ok(())
}

fn infer_file_name(url: &Url) -> Option<String> {
    let segment = url
        .path_segments()?
        .rev()
        .find(|seg| !seg.trim().is_empty())?;
    sanitize_file_name(segment)
}

/// Resolves the requested destination directory.
///
/// Absolute paths stay allowed because the user picks folders in the UI; the API itself is
/// now token-protected. `..` components are rejected so a relative path cannot climb out of
/// the default download directory, and so no path hides where it really points.
fn resolve_destination_dir(
    requested: Option<PathBuf>,
    default_dir: &Path,
) -> Result<PathBuf, ApiError> {
    let resolved = resolve_destination_dir_unchecked(requested, default_dir);
    if resolved
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(ApiError::BadRequest(format!(
            "destination_dir must not contain '..': {}",
            resolved.display()
        )));
    }
    Ok(resolved)
}

fn resolve_destination_dir_unchecked(requested: Option<PathBuf>, default_dir: &Path) -> PathBuf {
    let Some(raw) = requested else {
        return default_dir.to_path_buf();
    };

    let raw_str = raw.to_string_lossy().trim().to_string();
    if raw_str.is_empty()
        || raw_str.eq_ignore_ascii_case("downloads")
        || raw_str.eq_ignore_ascii_case("./downloads")
        || raw_str.eq_ignore_ascii_case(".\\downloads")
    {
        return default_dir.to_path_buf();
    }

    let expanded = if let Some(rest) = raw_str.strip_prefix("~/").or_else(|| raw_str.strip_prefix("~\\")) {
        if let Some(home) = std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME")) {
            PathBuf::from(home).join(rest)
        } else {
            default_dir.join(rest)
        }
    } else if raw_str == "~" {
        std::env::var_os("USERPROFILE")
            .or_else(|| std::env::var_os("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|| default_dir.to_path_buf())
    } else {
        PathBuf::from(&raw_str)
    };

    if expanded.is_absolute() {
        expanded
    } else {
        default_dir.join(expanded)
    }
}

fn sanitize_file_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let leaf = Path::new(trimmed)
        .file_name()
        .and_then(|n| n.to_str())?;
    let cleaned: String = leaf
        .chars()
        .map(|ch| {
            if matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') || ch.is_control()
            {
                '_'
            } else {
                ch
            }
        })
        .collect();
    let name = cleaned.trim().trim_end_matches(['.', ' ']);
    if name.is_empty() || name == "." || name == ".." {
        None
    } else {
        Some(name.to_string())
    }
}

fn choose_file_name(
    requested: Option<&str>,
    resolved: Option<&str>,
    resolved_url: &Url,
    source_url: &Url,
) -> String {
    requested
        .and_then(sanitize_file_name)
        .or_else(|| resolved.and_then(sanitize_file_name))
        .or_else(|| infer_file_name(resolved_url))
        .or_else(|| infer_file_name(source_url))
        .unwrap_or_else(|| "download.bin".to_string())
}

/// How long a delete waits for the cancelled task's worker to exit.
const DELETE_STOP_TIMEOUT: Duration = Duration::from_secs(5);

fn map_download_error(err: DownloadError) -> ApiError {
    match err {
        DownloadError::TaskNotFound(msg) => ApiError::NotFound(msg),
        DownloadError::InvalidState(msg) => ApiError::Conflict(msg),
        DownloadError::Storage(e) => ApiError::Core(vortex_core::CoreError::Storage(e)),
        DownloadError::EventBus(e) => ApiError::Core(vortex_core::CoreError::EventBus(e)),
        other => ApiError::Core(vortex_core::CoreError::Download(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_destination_dir_handles_defaults_relative_and_absolute() {
        let default_dir = PathBuf::from(r"C:\Users\demo\Downloads\Vortex");
        let resolve = |p: Option<PathBuf>| resolve_destination_dir(p, &default_dir).unwrap();
        assert_eq!(resolve(None), default_dir);
        assert_eq!(resolve(Some(PathBuf::from(""))), default_dir);
        assert_eq!(resolve(Some(PathBuf::from("downloads"))), default_dir);
        assert_eq!(resolve(Some(PathBuf::from("./downloads"))), default_dir);
        assert_eq!(resolve(Some(PathBuf::from("ISO"))), default_dir.join("ISO"));
        #[cfg(windows)]
        {
            let abs = PathBuf::from(r"D:\Archives");
            assert_eq!(resolve(Some(abs.clone())), abs);
        }
    }

    #[test]
    fn resolve_destination_dir_rejects_parent_components() {
        let default_dir = PathBuf::from(r"C:\Users\demo\Downloads\Vortex");
        for raw in ["../../AppData", "ISO/../../x", "~/../Public", r"C:\Users\demo\..\Public"] {
            assert!(
                resolve_destination_dir(Some(PathBuf::from(raw)), &default_dir).is_err(),
                "{raw} should be rejected"
            );
        }
    }

    #[test]
    fn sanitize_file_name_replaces_illegal_windows_chars() {
        assert_eq!(
            sanitize_file_name("my:file*name?.zip "),
            Some("my_file_name_.zip".to_string())
        );
        assert_eq!(sanitize_file_name(".."), None);
        assert_eq!(sanitize_file_name("   "), None);
    }
}
