use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures_util::StreamExt;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH,
    CONTENT_RANGE, ETAG, RANGE,
};
use reqwest::{Client, StatusCode};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::error::DownloadError;
use crate::models::{ChunkInfo, DomainEvent, DownloadTask, TaskState};
use crate::rate_limiter::{CompositeRateLimiter, TokenBucketLimiter};
use crate::traits::{EventBus, StorageBackend};

/// Control signal sent to an active download via `tokio::sync::watch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadControl {
    Run,
    Pause,
    Cancel,
}

/// Configuration parameters for [`DownloadEngine`].
#[derive(Debug, Clone)]
pub struct DownloadConfig {
    pub max_connections_per_task: u32,
    pub min_chunk_size: u64,
    pub progress_emit_interval: Duration,
    pub persist_interval: Duration,
    pub request_timeout: Duration,
    pub user_agent: String,
}

impl Default for DownloadConfig {
    fn default() -> Self {
        Self {
            max_connections_per_task: 4,
            min_chunk_size: 256 * 1024,
            progress_emit_interval: Duration::from_millis(200),
            persist_interval: Duration::from_secs(1),
            request_timeout: Duration::from_secs(30),
            user_agent: "Vortex/0.1".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
struct ProbeResult {
    total_bytes: Option<u64>,
    accept_ranges: bool,
    etag: Option<String>,
    suggested_file_name: Option<String>,
}

#[derive(Debug)]
struct WorkerProgress {
    chunk_index: usize,
    /// Bytes written (drives UI progress and speed).
    downloaded_bytes: u64,
    /// Bytes synced to disk (the only value safe to persist as a resume offset).
    durable_bytes: u64,
    completed: bool,
}

/// Asynchronous multi-chunk HTTP download engine with resume, pre-allocation,
/// rate limiting, pause/cancel control, event emission, and optional persistence.
#[derive(Clone)]
pub struct DownloadEngine {
    client: Client,
    config: DownloadConfig,
    global_limiter: Arc<TokenBucketLimiter>,
    event_bus: Option<Arc<dyn EventBus>>,
    storage: Option<Arc<dyn StorageBackend>>,
}

impl std::fmt::Debug for DownloadEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DownloadEngine")
            .field("config", &self.config)
            .field("has_event_bus", &self.event_bus.is_some())
            .field("has_storage", &self.storage.is_some())
            .finish()
    }
}

impl DownloadEngine {
    /// Creates a new [`DownloadEngine`] with the given configuration and an unlimited global rate limiter.
    pub fn new(config: DownloadConfig) -> Result<Self, DownloadError> {
        let read_timeout = config.request_timeout.max(Duration::from_secs(60));
        let client = Client::builder()
            .user_agent(&config.user_agent)
            .connect_timeout(config.request_timeout)
            .read_timeout(read_timeout)
            .build()?;

        Ok(Self {
            client,
            config,
            global_limiter: Arc::new(TokenBucketLimiter::unlimited()),
            event_bus: None,
            storage: None,
        })
    }

    /// Creates a new [`DownloadEngine`] with explicit dependencies.
    pub fn with_dependencies(
        config: DownloadConfig,
        global_limiter: Arc<TokenBucketLimiter>,
        event_bus: Option<Arc<dyn EventBus>>,
        storage: Option<Arc<dyn StorageBackend>>,
    ) -> Result<Self, DownloadError> {
        let mut engine = Self::new(config)?;
        engine.global_limiter = global_limiter;
        engine.event_bus = event_bus;
        engine.storage = storage;
        Ok(engine)
    }

    /// Sets the global rate limiter.
    pub fn with_global_limiter(mut self, limiter: Arc<TokenBucketLimiter>) -> Self {
        self.global_limiter = limiter;
        self
    }

    /// Sets the event bus for domain event publication.
    pub fn with_event_bus(mut self, event_bus: Arc<dyn EventBus>) -> Self {
        self.event_bus = Some(event_bus);
        self
    }

    /// Sets the persistence backend for task and chunk updates.
    pub fn with_storage(mut self, storage: Arc<dyn StorageBackend>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Sets a custom `reqwest::Client`.
    pub fn with_client(mut self, client: Client) -> Self {
        self.client = client;
        self
    }

    /// Returns a reference to the engine's configuration.
    pub fn config(&self) -> &DownloadConfig {
        &self.config
    }

    /// Returns a reference to the shared global rate limiter.
    pub fn global_limiter(&self) -> &Arc<TokenBucketLimiter> {
        &self.global_limiter
    }

    /// Returns a reference to the configured event bus, if any.
    pub fn event_bus(&self) -> Option<&Arc<dyn EventBus>> {
        self.event_bus.as_ref()
    }

    /// Returns a reference to the configured storage backend, if any.
    pub fn storage(&self) -> Option<&Arc<dyn StorageBackend>> {
        self.storage.as_ref()
    }

    /// Downloads (or resumes) `task` to disk under `control_rx` and an optional per-task rate limiter.
    pub async fn download(
        &self,
        task: &mut DownloadTask,
        control_rx: watch::Receiver<DownloadControl>,
        task_limiter: Option<Arc<TokenBucketLimiter>>,
    ) -> Result<(), DownloadError> {
        self.download_internal(task, control_rx, task_limiter, None)
            .await
    }

    pub(crate) async fn download_with_snapshots(
        &self,
        task: &mut DownloadTask,
        control_rx: watch::Receiver<DownloadControl>,
        task_limiter: Option<Arc<TokenBucketLimiter>>,
        snapshot_tx: mpsc::Sender<DownloadTask>,
    ) -> Result<(), DownloadError> {
        self.download_internal(task, control_rx, task_limiter, Some(snapshot_tx))
            .await
    }

    async fn download_internal(
        &self,
        task: &mut DownloadTask,
        mut control_rx: watch::Receiver<DownloadControl>,
        task_limiter: Option<Arc<TokenBucketLimiter>>,
        snapshot_tx: Option<mpsc::Sender<DownloadTask>>,
    ) -> Result<(), DownloadError> {
        let initial_control = *control_rx.borrow();
        match initial_control {
            DownloadControl::Pause => {
                self.transition_state(task, TaskState::Paused).await;
                send_snapshot(&snapshot_tx, task);
                return Err(DownloadError::Paused);
            }
            DownloadControl::Cancel => {
                self.transition_state(task, TaskState::Cancelled).await;
                send_snapshot(&snapshot_tx, task);
                return Err(DownloadError::Cancelled);
            }
            DownloadControl::Run => {}
        }

        self.transition_state(task, TaskState::Downloading).await;
        send_snapshot(&snapshot_tx, task);

        match self
            .download_active(task, &mut control_rx, task_limiter, &snapshot_tx)
            .await
        {
            Ok(()) => Ok(()),
            Err(err @ DownloadError::Paused) => {
                self.persist_chunks(task).await;
                self.transition_state(task, TaskState::Paused).await;
                send_snapshot(&snapshot_tx, task);
                Err(err)
            }
            Err(err @ DownloadError::Cancelled) => {
                self.persist_chunks(task).await;
                self.transition_state(task, TaskState::Cancelled).await;
                send_snapshot(&snapshot_tx, task);
                Err(err)
            }
            Err(err) => {
                self.persist_chunks(task).await;
                self.transition_state(
                    task,
                    TaskState::Failed {
                        reason: err.to_string(),
                    },
                )
                .await;
                send_snapshot(&snapshot_tx, task);
                Err(err)
            }
        }
    }

    async fn download_active(
        &self,
        task: &mut DownloadTask,
        control_rx: &mut watch::Receiver<DownloadControl>,
        task_limiter: Option<Arc<TokenBucketLimiter>>,
        snapshot_tx: &Option<mpsc::Sender<DownloadTask>>,
    ) -> Result<(), DownloadError> {
        let target_url = task
            .resolved_url
            .as_ref()
            .unwrap_or(&task.source_url)
            .clone();
        let headers = build_header_map(&task.headers)?;

        let probe = self.probe_url(&target_url, &headers, control_rx).await?;

        if task.chunks.is_empty() && should_apply_suggested_name(&task.file_name) {
            if let Some(suggested) = &probe.suggested_file_name {
                task.file_name = suggested.clone();
            }
        }

        tokio::fs::create_dir_all(&task.destination_dir).await?;
        if task.chunks.is_empty() {
            // Fresh download: claim a name nobody else uses. Without this an existing user
            // file with the same name was truncated to 0 bytes, and two tasks with the same
            // name wrote into one file concurrently.
            task.file_name = allocate_unique_file(&task.destination_dir, &task.file_name).await?;
        }
        let dest_path = task.destination_dir.join(&task.file_name);
        let file_exists = tokio::fs::try_exists(&dest_path).await?;

        let can_resume = !task.chunks.is_empty()
            && file_exists
            && probe.accept_ranges
            && probe.total_bytes.is_some()
            && task.total_bytes == probe.total_bytes
            && task.chunks.iter().all(|c| c.etag == probe.etag);

        if !can_resume && !task.chunks.is_empty() {
            debug!(task_id = %task.id, "restarting download cleanly instead of resuming");
        }

        if can_resume {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&dest_path)
                .await?;
            if let Some(total) = probe.total_bytes {
                file.set_len(total)
                    .await
                    .map_err(|source| DownloadError::PreallocationFailed {
                        size: total,
                        source,
                    })?;
            }
            task.downloaded_bytes = task.chunks.iter().map(|c| c.downloaded_bytes).sum();
        } else {
            let initial_chunks = self.build_initial_chunks(&probe);
            let is_large_multi_chunk =
                initial_chunks.len() > 1 && probe.total_bytes.is_some_and(|t| t > 64 * 1024 * 1024);

            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(true)
                .open(&dest_path)
                .await?;
            drop(file);

            if is_large_multi_chunk {
                enable_windows_sparse_file(&dest_path).await;
            }

            if let Some(total) = probe.total_bytes {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&dest_path)
                    .await?;
                file.set_len(total)
                    .await
                    .map_err(|source| DownloadError::PreallocationFailed {
                        size: total,
                        source,
                    })?;
            }

            task.total_bytes = probe.total_bytes;
            task.downloaded_bytes = 0;
            task.chunks = initial_chunks;
        }

        task.updated_at = Utc::now();
        self.persist_task(task).await;
        self.emit_progress(task, 0).await;
        send_snapshot(snapshot_tx, task);

        if probe.total_bytes == Some(0) {
            self.verify_checksum(task, &dest_path, snapshot_tx).await?;
            self.transition_state(task, TaskState::Completed).await;
            send_snapshot(snapshot_tx, task);
            return Ok(());
        }

        let mut use_range = probe.accept_ranges && probe.total_bytes.is_some();
        let num_chunks = task.chunks.len();

        if task.chunks.iter().all(|c| c.completed) {
            self.emit_progress(task, 0).await;
            self.verify_checksum(task, &dest_path, snapshot_tx).await?;
            self.transition_state(task, TaskState::Completed).await;
            send_snapshot(snapshot_tx, task);
            return Ok(());
        }

        let composite_limiter = CompositeRateLimiter::new(self.global_limiter.clone(), task_limiter);

        match self
            .run_chunk_workers(
                task,
                &target_url,
                &headers,
                &dest_path,
                use_range,
                probe.etag.clone(),
                probe.total_bytes.is_some(),
                &composite_limiter,
                control_rx,
                snapshot_tx,
            )
            .await
        {
            Ok(()) => {}
            Err(err)
                if num_chunks > 1
                    && task.downloaded_bytes == 0
                    && is_range_fallback_error(&err) =>
            {
                warn!(
                    task_id = %task.id,
                    error = %err,
                    "multi-chunk range download failed before transferring bytes; falling back to single connection"
                );
                use_range = false;
                let file = OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .truncate(true)
                    .open(&dest_path)
                    .await?;
                if let Some(total) = probe.total_bytes {
                    file.set_len(total)
                        .await
                        .map_err(|source| DownloadError::PreallocationFailed {
                            size: total,
                            source,
                        })?;
                }
                task.downloaded_bytes = 0;
                task.chunks = vec![build_single_chunk(probe.total_bytes, probe.etag.clone())];
                task.updated_at = Utc::now();
                self.persist_task(task).await;
                send_snapshot(snapshot_tx, task);

                self.run_chunk_workers(
                    task,
                    &target_url,
                    &headers,
                    &dest_path,
                    use_range,
                    probe.etag.clone(),
                    probe.total_bytes.is_some(),
                    &composite_limiter,
                    control_rx,
                    snapshot_tx,
                )
                .await?;
            }
            Err(err) => return Err(err),
        }

        if probe.total_bytes.is_none() {
            task.total_bytes = Some(task.downloaded_bytes);
        }
        task.updated_at = Utc::now();
        self.persist_task(task).await;
        self.emit_progress(task, 0).await;
        self.verify_checksum(task, &dest_path, snapshot_tx).await?;
        self.transition_state(task, TaskState::Completed).await;
        send_snapshot(snapshot_tx, task);
        Ok(())
    }

    /// Verifies the finished file against `task.checksum` (if any), passing through
    /// [`TaskState::Verifying`].
    ///
    /// Accepted formats: `sha256:<hex>`, `sha512:<hex>` (also `=`-separated, any case,
    /// `sha-256` spelling) and bare 64/128-digit hex. Other algorithms are logged and skipped rather than
    /// failing the download. On mismatch every chunk is reset, so a resume re-downloads the
    /// file in place instead of re-checking the same bad bytes forever.
    async fn verify_checksum(
        &self,
        task: &mut DownloadTask,
        dest_path: &Path,
        snapshot_tx: &Option<mpsc::Sender<DownloadTask>>,
    ) -> Result<(), DownloadError> {
        let Some(raw) = task.checksum.clone() else {
            return Ok(());
        };
        let Some((algorithm, expected)) = parse_checksum(&raw) else {
            warn!(task_id = %task.id, checksum = %raw, "unsupported checksum format; skipping verification");
            return Ok(());
        };

        self.transition_state(task, TaskState::Verifying).await;
        send_snapshot(snapshot_tx, task);

        let path = dest_path.to_path_buf();
        let actual = tokio::task::spawn_blocking(move || hash_file(&path, algorithm))
            .await
            .map_err(|err| DownloadError::WorkerFailed(err.to_string()))??;

        if actual != expected {
            for chunk in &mut task.chunks {
                chunk.downloaded_bytes = 0;
                chunk.completed = false;
            }
            task.downloaded_bytes = 0;
            return Err(DownloadError::ChecksumMismatch {
                algorithm: algorithm.name().to_string(),
                expected,
                actual,
            });
        }
        debug!(task_id = %task.id, algorithm = algorithm.name(), "checksum verified");
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_chunk_workers(
        &self,
        task: &mut DownloadTask,
        target_url: &url::Url,
        headers: &HeaderMap,
        dest_path: &Path,
        use_range: bool,
        expected_etag: Option<String>,
        known_total: bool,
        composite_limiter: &CompositeRateLimiter,
        control_rx: &mut watch::Receiver<DownloadControl>,
        snapshot_tx: &Option<mpsc::Sender<DownloadTask>>,
    ) -> Result<(), DownloadError> {
        let num_chunks = task.chunks.len();
        let pending_chunks: Vec<ChunkInfo> = task
            .chunks
            .iter()
            .filter(|c| !c.completed)
            .cloned()
            .collect();

        if pending_chunks.is_empty() {
            return Ok(());
        }

        let (progress_tx, mut progress_rx) = mpsc::channel::<WorkerProgress>(256);
        let (abort_tx, abort_rx) = watch::channel(false);
        let mut join_set = JoinSet::new();

        // Per chunk: bytes synced to disk (what may be persisted), and whether its worker
        // has returned. After a worker returns, its final chunk is authoritative, so any
        // progress message still queued from it is stale and must be ignored.
        let mut durable: Vec<u64> = task.chunks.iter().map(|c| c.downloaded_bytes).collect();
        let mut finished = vec![false; task.chunks.len()];
        let spawned: Vec<usize> = pending_chunks.iter().map(|c| c.index as usize).collect();

        for chunk in pending_chunks {
            let worker_ctx = ChunkWorkerContext {
                client: self.client.clone(),
                url: target_url.clone(),
                headers: headers.clone(),
                dest_path: dest_path.to_path_buf(),
                use_range,
                require_partial_status: use_range
                    && (num_chunks > 1 || chunk.start_byte + chunk.downloaded_bytes > 0),
                expected_etag: expected_etag.clone(),
                known_total,
                limiter: composite_limiter.clone(),
                control_rx: control_rx.clone(),
                abort_rx: abort_rx.clone(),
                progress_tx: progress_tx.clone(),
            };
            join_set.spawn(async move { download_chunk(chunk, worker_ctx).await });
        }
        drop(progress_tx);

        let mut last_emit = Instant::now();
        let mut last_persist = Instant::now();
        let mut last_emitted_bytes = task.downloaded_bytes;
        let mut first_error: Option<DownloadError> = None;
        let mut saw_pause = false;
        let mut saw_cancel = false;

        loop {
            tokio::select! {
                biased;
                maybe_joined = join_set.join_next(), if !join_set.is_empty() => {
                    match maybe_joined {
                        Some(Ok((final_chunk, res))) => {
                            let idx = final_chunk.index as usize;
                            if idx < task.chunks.len() {
                                // Workers sync before returning, so the final chunk is durable.
                                durable[idx] = final_chunk.downloaded_bytes;
                                finished[idx] = true;
                                task.chunks[idx] = final_chunk.clone();
                            }
                            task.downloaded_bytes = task.chunks.iter().map(|c| c.downloaded_bytes).sum();
                            task.updated_at = Utc::now();
                            self.emit_event(DomainEvent::ChunkUpdated {
                                task_id: task.id,
                                chunk: final_chunk,
                            }).await;

                            match res {
                                Ok(()) => {}
                                Err(DownloadError::Paused) => saw_pause = true,
                                Err(DownloadError::Cancelled) => {
                                    // Sibling abort sends `abort_tx = true` after `first_error` is recorded;
                                    // only count cancellation when it comes from user control, not sibling abort.
                                    if *control_rx.borrow() == DownloadControl::Cancel
                                        || first_error.is_none()
                                    {
                                        saw_cancel = true;
                                    }
                                }
                                Err(err) => {
                                    if first_error.is_none() {
                                        first_error = Some(err);
                                        let _ = abort_tx.send(true);
                                    }
                                }
                            }
                        }
                        Some(Err(join_err)) => {
                            if first_error.is_none() {
                                first_error = Some(DownloadError::WorkerFailed(join_err.to_string()));
                                let _ = abort_tx.send(true);
                            }
                        }
                        None => break,
                    }
                }
                maybe_prog = progress_rx.recv() => {
                    match maybe_prog {
                        Some(prog) => {
                            let idx = prog.chunk_index;
                            if idx < task.chunks.len() && !finished[idx] {
                                task.chunks[idx].downloaded_bytes = prog.downloaded_bytes;
                                task.chunks[idx].completed = prog.completed;
                                durable[idx] = prog.durable_bytes;
                            }
                            task.downloaded_bytes = task.chunks.iter().map(|c| c.downloaded_bytes).sum();
                            task.updated_at = Utc::now();

                            let emit_elapsed = last_emit.elapsed();
                            if emit_elapsed >= self.config.progress_emit_interval {
                                let delta = task.downloaded_bytes.saturating_sub(last_emitted_bytes);
                                let secs = emit_elapsed.as_secs_f64().max(0.001);
                                let speed = (delta as f64 / secs) as u64;
                                self.emit_progress(task, speed).await;
                                if prog.chunk_index < task.chunks.len() {
                                    self.emit_event(DomainEvent::ChunkUpdated {
                                        task_id: task.id,
                                        chunk: task.chunks[prog.chunk_index].clone(),
                                    }).await;
                                }
                                last_emitted_bytes = task.downloaded_bytes;
                                last_emit = Instant::now();
                                send_snapshot(snapshot_tx, task);
                            }

                            if last_persist.elapsed() >= self.config.persist_interval {
                                self.persist_durable_chunks(task, &durable, &finished).await;
                                last_persist = Instant::now();
                            }
                        }
                        None if join_set.is_empty() => break,
                        None => {}
                    }
                }
            }

            if join_set.is_empty() {
                // Every worker has returned; leftover progress messages are stale.
                while progress_rx.try_recv().is_ok() {}
                // A worker that panicked never returned its chunk: fall back to the last
                // offset known to be on disk.
                for &idx in &spawned {
                    if idx < task.chunks.len() && !finished[idx] {
                        task.chunks[idx].downloaded_bytes = durable[idx];
                        task.chunks[idx].completed = false;
                    }
                }
                task.downloaded_bytes = task.chunks.iter().map(|c| c.downloaded_bytes).sum();
                break;
            }
        }

        let final_control = *control_rx.borrow();
        if final_control == DownloadControl::Cancel || (saw_cancel && first_error.is_none()) {
            return Err(DownloadError::Cancelled);
        }

        if saw_pause || final_control == DownloadControl::Pause {
            return Err(DownloadError::Paused);
        }

        if let Some(err) = first_error {
            return Err(err);
        }

        Ok(())
    }

    async fn probe_url(
        &self,
        url: &url::Url,
        headers: &HeaderMap,
        control_rx: &mut watch::Receiver<DownloadControl>,
    ) -> Result<ProbeResult, DownloadError> {
        let mut head_len: Option<u64> = None;
        let mut head_etag: Option<String> = None;
        let mut head_name: Option<String> = None;

        let head_fut = self
            .client
            .head(url.as_str())
            .headers(headers.clone())
            .timeout(self.config.request_timeout)
            .send();

        let head_res = run_cancellable(head_fut, control_rx).await?;
        if let Ok(resp) = head_res {
            let status = resp.status();
            if status.is_success() {
                head_len = parse_content_length(resp.headers());
                let head_accept_ranges = parse_accept_ranges(resp.headers());
                head_etag = parse_etag(resp.headers());
                head_name = parse_content_disposition_filename(resp.headers());

                if let (Some(total), Some(accept_ranges)) = (head_len, head_accept_ranges) {
                    return Ok(ProbeResult {
                        total_bytes: Some(total),
                        accept_ranges,
                        etag: head_etag,
                        suggested_file_name: head_name,
                    });
                }
                debug!(
                    url = %url,
                    head_len = ?head_len,
                    head_accept_ranges = ?head_accept_ranges,
                    "HEAD omitted Content-Length or Accept-Ranges; falling back to GET Range: bytes=0-0"
                );
            } else {
                debug!(url = %url, status = %status, "HEAD returned non-success; falling back to GET Range: bytes=0-0");
            }
        } else {
            debug!(url = %url, "HEAD request failed; falling back to GET Range: bytes=0-0");
        }

        let get_fut = self
            .client
            .get(url.as_str())
            .headers(headers.clone())
            .header(RANGE, "bytes=0-0")
            .timeout(self.config.request_timeout)
            .send();

        let resp = run_cancellable(get_fut, control_rx).await??;
        let status = resp.status();
        let etag = parse_etag(resp.headers()).or(head_etag);
        let suggested_file_name =
            parse_content_disposition_filename(resp.headers()).or(head_name);

        let result = if status == StatusCode::PARTIAL_CONTENT {
            let total_bytes = parse_content_range_total(resp.headers()).or(head_len);
            Ok(ProbeResult {
                total_bytes,
                accept_ranges: true,
                etag,
                suggested_file_name,
            })
        } else if status.is_success() {
            let total_bytes = parse_content_length(resp.headers()).or(head_len);
            Ok(ProbeResult {
                total_bytes,
                accept_ranges: false,
                etag,
                suggested_file_name,
            })
        } else if status == StatusCode::RANGE_NOT_SATISFIABLE {
            if parse_content_range_total(resp.headers()) == Some(0) {
                Ok(ProbeResult {
                    total_bytes: Some(0),
                    accept_ranges: true,
                    etag,
                    suggested_file_name,
                })
            } else {
                Ok(ProbeResult {
                    total_bytes: head_len,
                    accept_ranges: false,
                    etag,
                    suggested_file_name,
                })
            }
        } else if status == StatusCode::BAD_REQUEST || status == StatusCode::NOT_IMPLEMENTED {
            Ok(ProbeResult {
                total_bytes: head_len,
                accept_ranges: false,
                etag,
                suggested_file_name,
            })
        } else {
            Err(DownloadError::UnexpectedStatus {
                status: status.as_u16(),
                url: url.to_string(),
            })
        };

        drop(resp);
        result
    }

    fn build_initial_chunks(&self, probe: &ProbeResult) -> Vec<ChunkInfo> {
        let Some(total) = probe.total_bytes else {
            return vec![ChunkInfo {
                index: 0,
                start_byte: 0,
                end_byte: u64::MAX,
                downloaded_bytes: 0,
                completed: false,
                etag: probe.etag.clone(),
            }];
        };

        if total == 0 {
            return Vec::new();
        }

        let min_chunk = self.config.min_chunk_size.max(1);
        let max_conn = self.config.max_connections_per_task.max(1) as u64;
        let num_chunks = if !probe.accept_ranges || total < min_chunk {
            1u32
        } else {
            (total / min_chunk).min(max_conn).max(1) as u32
        };

        let base_size = total / num_chunks as u64;
        let remainder = total % num_chunks as u64;
        let mut chunks = Vec::with_capacity(num_chunks as usize);
        let mut offset = 0u64;

        for i in 0..num_chunks {
            let extra = if (i as u64) < remainder { 1 } else { 0 };
            let len = base_size + extra;
            let start_byte = offset;
            let end_byte = offset + len - 1;
            offset = end_byte + 1;

            chunks.push(ChunkInfo {
                index: i,
                start_byte,
                end_byte,
                downloaded_bytes: 0,
                completed: false,
                etag: probe.etag.clone(),
            });
        }

        chunks
    }

    async fn transition_state(&self, task: &mut DownloadTask, new_state: TaskState) {
        let previous = task.state.clone();
        if previous == new_state {
            return;
        }
        task.state = new_state.clone();
        task.updated_at = Utc::now();
        self.persist_task(task).await;
        self.emit_event(DomainEvent::TaskStateChanged {
            task_id: task.id,
            previous,
            current: new_state,
        })
        .await;
    }

    async fn emit_progress(&self, task: &DownloadTask, speed_bytes_per_sec: u64) {
        self.emit_event(DomainEvent::TaskProgress {
            task_id: task.id,
            downloaded_bytes: task.downloaded_bytes,
            total_bytes: task.total_bytes,
            speed_bytes_per_sec,
        })
        .await;
    }

    async fn emit_event(&self, event: DomainEvent) {
        if let Some(bus) = &self.event_bus {
            if let Err(err) = bus.publish(event).await {
                warn!(error = %err, "failed to publish domain event");
            }
        }
    }

    async fn persist_task(&self, task: &DownloadTask) {
        if let Some(storage) = &self.storage {
            if let Err(err) = storage.upsert_task(task).await {
                warn!(task_id = %task.id, error = %err, "failed to persist download task");
            }
        }
    }

    /// Persists chunk progress using only bytes known to be synced to disk.
    async fn persist_durable_chunks(&self, task: &DownloadTask, durable: &[u64], finished: &[bool]) {
        let Some(storage) = &self.storage else {
            return;
        };
        let mut chunks = task.chunks.clone();
        for (idx, chunk) in chunks.iter_mut().enumerate() {
            if finished.get(idx).copied().unwrap_or(true) {
                continue;
            }
            if let Some(&synced) = durable.get(idx) {
                if synced < chunk.downloaded_bytes {
                    chunk.downloaded_bytes = synced;
                    chunk.completed = false;
                }
            }
        }
        let downloaded: u64 = chunks.iter().map(|c| c.downloaded_bytes).sum();
        if let Err(err) = storage.update_task_chunks(task.id, chunks, downloaded).await {
            warn!(task_id = %task.id, error = %err, "failed to persist chunk progress");
        }
    }

    async fn persist_chunks(&self, task: &DownloadTask) {
        if let Some(storage) = &self.storage {
            if let Err(err) = storage
                .update_task_chunks(task.id, task.chunks.clone(), task.downloaded_bytes)
                .await
            {
                warn!(task_id = %task.id, error = %err, "failed to persist chunk progress");
            }
        }
    }
}

struct ChunkWorkerContext {
    client: Client,
    url: url::Url,
    headers: HeaderMap,
    dest_path: PathBuf,
    use_range: bool,
    require_partial_status: bool,
    expected_etag: Option<String>,
    known_total: bool,
    limiter: CompositeRateLimiter,
    control_rx: watch::Receiver<DownloadControl>,
    abort_rx: watch::Receiver<bool>,
    progress_tx: mpsc::Sender<WorkerProgress>,
}

async fn download_chunk(
    mut chunk: ChunkInfo,
    mut ctx: ChunkWorkerContext,
) -> (ChunkInfo, Result<(), DownloadError>) {
    let res = download_chunk_inner(&mut chunk, &mut ctx).await;
    (chunk, res)
}

async fn download_chunk_inner(
    chunk: &mut ChunkInfo,
    ctx: &mut ChunkWorkerContext,
) -> Result<(), DownloadError> {
    check_control(&ctx.control_rx, &ctx.abort_rx)?;

    let resume_offset = chunk.start_byte + chunk.downloaded_bytes;
    if ctx.known_total && resume_offset > chunk.end_byte {
        chunk.completed = true;
        return Ok(());
    }

    let mut req = ctx.client.get(ctx.url.as_str()).headers(ctx.headers.clone());
    if ctx.use_range {
        let range_header = format!("bytes={resume_offset}-{}", chunk.end_byte);
        req = req.header(RANGE, range_header);
    }

    let resp = run_cancellable_with_abort(req.send(), &mut ctx.control_rx, &mut ctx.abort_rx).await??;
    let status = resp.status();

    if ctx.use_range {
        if ctx.require_partial_status && status != StatusCode::PARTIAL_CONTENT {
            return Err(DownloadError::UnexpectedStatus {
                status: status.as_u16(),
                url: ctx.url.to_string(),
            });
        }
        if !ctx.require_partial_status
            && status != StatusCode::PARTIAL_CONTENT
            && status != StatusCode::OK
        {
            return Err(DownloadError::UnexpectedStatus {
                status: status.as_u16(),
                url: ctx.url.to_string(),
            });
        }
        if status == StatusCode::PARTIAL_CONTENT {
            if let Some(actual_start) = parse_content_range_start(resp.headers()) {
                if actual_start != resume_offset {
                    return Err(DownloadError::InvalidRange(format!(
                        "expected Content-Range start {resume_offset}, got {actual_start}"
                    )));
                }
            }
        }
    } else if !status.is_success() {
        return Err(DownloadError::UnexpectedStatus {
            status: status.as_u16(),
            url: ctx.url.to_string(),
        });
    }

    if let Some(expected) = &ctx.expected_etag {
        if let Some(actual) = parse_etag(resp.headers()) {
            if &actual != expected {
                return Err(DownloadError::EtagMismatch {
                    expected: Some(expected.clone()),
                    actual: Some(actual),
                });
            }
        }
    }

    let seek_offset = if ctx.use_range && status == StatusCode::OK {
        // Single-chunk fallback where server returned 200 OK instead of 206.
        chunk.downloaded_bytes = 0;
        chunk.start_byte
    } else {
        resume_offset
    };

    let mut file = OpenOptions::new().write(true).open(&ctx.dest_path).await?;
    file.seek(SeekFrom::Start(seek_offset)).await?;

    // Bytes known to be on stable storage. Only this value may be persisted as progress:
    // reporting bytes still sitting in the OS cache would let a crash or power loss turn a
    // later resume into a file with zero-filled holes.
    let mut durable_bytes = chunk.downloaded_bytes;
    let stream_res = stream_chunk_body(chunk, ctx, &mut file, resp, &mut durable_bytes).await;

    // Whatever happened (done, paused, cancelled, network error), make the written bytes
    // durable before this chunk is reported back for persistence.
    let sync_res = async {
        file.flush().await?;
        file.sync_data().await
    }
    .await;
    match &sync_res {
        Ok(()) => durable_bytes = chunk.downloaded_bytes,
        Err(err) => {
            warn!(chunk = chunk.index, error = %err, "failed to sync chunk data; rolling progress back");
            chunk.downloaded_bytes = durable_bytes;
            chunk.completed = false;
        }
    }
    stream_res?;
    sync_res?;

    if ctx.known_total {
        let expected_len = chunk.end_byte - chunk.start_byte + 1;
        if chunk.downloaded_bytes < expected_len {
            return Err(DownloadError::InvalidResponse(format!(
                "chunk {} ended prematurely: got {} of {} bytes",
                chunk.index, chunk.downloaded_bytes, expected_len
            )));
        }
        chunk.completed = true;
    } else {
        chunk.end_byte = chunk.downloaded_bytes.saturating_sub(1);
        chunk.completed = true;
    }

    let _ = ctx.progress_tx.try_send(WorkerProgress {
        chunk_index: chunk.index as usize,
        downloaded_bytes: chunk.downloaded_bytes,
        durable_bytes,
        completed: true,
    });

    Ok(())
}

/// Sync written chunk data to disk at least this often (by bytes or by time), so the
/// persisted resume offset never runs far behind what is actually downloaded.
const SYNC_EVERY_BYTES: u64 = 8 * 1024 * 1024;
const SYNC_EVERY: Duration = Duration::from_secs(1);

async fn stream_chunk_body(
    chunk: &mut ChunkInfo,
    ctx: &mut ChunkWorkerContext,
    file: &mut tokio::fs::File,
    resp: reqwest::Response,
    durable_bytes: &mut u64,
) -> Result<(), DownloadError> {
    let mut stream = resp.bytes_stream();
    let mut control_closed = false;
    let mut abort_closed = false;
    let mut last_sync = Instant::now();

    loop {
        check_control(&ctx.control_rx, &ctx.abort_rx)?;

        let next_item = tokio::select! {
            biased;
            changed = ctx.control_rx.changed(), if !control_closed => {
                if changed.is_err() {
                    control_closed = true;
                }
                check_control(&ctx.control_rx, &ctx.abort_rx)?;
                continue;
            }
            abort_changed = ctx.abort_rx.changed(), if !abort_closed => {
                if abort_changed.is_err() {
                    abort_closed = true;
                }
                check_control(&ctx.control_rx, &ctx.abort_rx)?;
                continue;
            }
            item = stream.next() => item,
        };

        match next_item {
            Some(Ok(data)) => {
                if data.is_empty() {
                    continue;
                }

                let to_write = if ctx.known_total {
                    let current_pos = chunk.start_byte + chunk.downloaded_bytes;
                    if current_pos > chunk.end_byte {
                        break;
                    }
                    let remaining = (chunk.end_byte - current_pos + 1) as usize;
                    data.len().min(remaining)
                } else {
                    data.len()
                };

                if to_write == 0 {
                    break;
                }

                run_cancellable_with_abort(
                    ctx.limiter.acquire(to_write),
                    &mut ctx.control_rx,
                    &mut ctx.abort_rx,
                )
                .await?;

                file.write_all(&data[..to_write]).await?;
                chunk.downloaded_bytes += to_write as u64;

                let is_done = ctx.known_total
                    && (chunk.start_byte + chunk.downloaded_bytes > chunk.end_byte);
                if is_done {
                    chunk.completed = true;
                }

                if chunk.downloaded_bytes - *durable_bytes >= SYNC_EVERY_BYTES
                    || last_sync.elapsed() >= SYNC_EVERY
                {
                    file.flush().await?;
                    file.sync_data().await?;
                    *durable_bytes = chunk.downloaded_bytes;
                    last_sync = Instant::now();
                }

                let _ = ctx.progress_tx.try_send(WorkerProgress {
                    chunk_index: chunk.index as usize,
                    downloaded_bytes: chunk.downloaded_bytes,
                    durable_bytes: *durable_bytes,
                    completed: chunk.completed,
                });

                if is_done {
                    break;
                }
            }
            Some(Err(err)) => return Err(DownloadError::Http(err)),
            None => break,
        }
    }

    Ok(())
}

fn check_control(
    control_rx: &watch::Receiver<DownloadControl>,
    abort_rx: &watch::Receiver<bool>,
) -> Result<(), DownloadError> {
    match *control_rx.borrow() {
        DownloadControl::Pause => return Err(DownloadError::Paused),
        DownloadControl::Cancel => return Err(DownloadError::Cancelled),
        DownloadControl::Run => {}
    }
    if *abort_rx.borrow() {
        return Err(DownloadError::Cancelled);
    }
    Ok(())
}

async fn run_cancellable<F, T>(
    fut: F,
    control_rx: &mut watch::Receiver<DownloadControl>,
) -> Result<T, DownloadError>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    let mut control_closed = false;

    loop {
        match *control_rx.borrow() {
            DownloadControl::Pause => return Err(DownloadError::Paused),
            DownloadControl::Cancel => return Err(DownloadError::Cancelled),
            DownloadControl::Run => {}
        }

        tokio::select! {
            biased;
            changed = control_rx.changed(), if !control_closed => {
                if changed.is_err() {
                    control_closed = true;
                }
            }
            res = &mut fut => return Ok(res),
        }
    }
}

async fn run_cancellable_with_abort<F, T>(
    fut: F,
    control_rx: &mut watch::Receiver<DownloadControl>,
    abort_rx: &mut watch::Receiver<bool>,
) -> Result<T, DownloadError>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    let mut control_closed = false;
    let mut abort_closed = false;

    loop {
        check_control(control_rx, abort_rx)?;

        tokio::select! {
            biased;
            changed = control_rx.changed(), if !control_closed => {
                if changed.is_err() {
                    control_closed = true;
                }
            }
            abort_changed = abort_rx.changed(), if !abort_closed => {
                if abort_changed.is_err() {
                    abort_closed = true;
                }
            }
            res = &mut fut => return Ok(res),
        }
    }
}

fn send_snapshot(snapshot_tx: &Option<mpsc::Sender<DownloadTask>>, task: &DownloadTask) {
    if let Some(tx) = snapshot_tx {
        let _ = tx.try_send(task.clone());
    }
}

fn build_header_map(headers: &std::collections::HashMap<String, String>) -> Result<HeaderMap, DownloadError> {
    let mut map = HeaderMap::new();
    for (k, v) in headers {
        let name = HeaderName::from_bytes(k.as_bytes())
            .map_err(|e| DownloadError::InvalidResponse(format!("invalid header name '{k}': {e}")))?;
        let value = HeaderValue::from_str(v)
            .map_err(|e| DownloadError::InvalidResponse(format!("invalid header value for '{k}': {e}")))?;
        map.insert(name, value);
    }
    Ok(map)
}

fn parse_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

fn parse_accept_ranges(headers: &HeaderMap) -> Option<bool> {
    let val = headers.get(ACCEPT_RANGES)?.to_str().ok()?.trim();
    Some(val.eq_ignore_ascii_case("bytes"))
}

fn parse_etag(headers: &HeaderMap) -> Option<String> {
    headers
        .get(ETAG)?
        .to_str()
        .ok()
        .map(|s| s.trim().to_string())
}

fn parse_content_range_total(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(CONTENT_RANGE)?.to_str().ok()?.trim();
    let (_, total_part) = raw.split_once('/')?;
    let total_part = total_part.trim();
    if total_part == "*" {
        None
    } else {
        total_part.parse::<u64>().ok()
    }
}

fn parse_content_range_start(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(CONTENT_RANGE)?.to_str().ok()?.trim();
    let rest = raw.strip_prefix("bytes ")?;
    let (range_part, _) = rest.split_once('/')?;
    let (start_part, _) = range_part.split_once('-')?;
    start_part.trim().parse::<u64>().ok()
}

fn build_single_chunk(total_bytes: Option<u64>, etag: Option<String>) -> ChunkInfo {
    ChunkInfo {
        index: 0,
        start_byte: 0,
        end_byte: total_bytes
            .map(|t| t.saturating_sub(1))
            .unwrap_or(u64::MAX),
        downloaded_bytes: 0,
        completed: false,
        etag,
    }
}

fn is_range_fallback_error(err: &DownloadError) -> bool {
    matches!(
        err,
        DownloadError::UnexpectedStatus {
            status: 200 | 403 | 429 | 503,
            ..
        } | DownloadError::InvalidRange(_)
    )
}

/// Atomically reserves `file_name` in `dir`, or `stem (n).ext` if it is taken, by creating
/// an empty placeholder with `create_new` (fails if the file already exists, so concurrent
/// tasks can never claim the same path). Returns the reserved file name.
async fn allocate_unique_file(dir: &Path, file_name: &str) -> Result<String, DownloadError> {
    let path = Path::new(file_name);
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("download");
    let ext = path.extension().and_then(|e| e.to_str());

    for n in 0..10_000u32 {
        let candidate = match (n, ext) {
            (0, _) => file_name.to_string(),
            (_, Some(ext)) => format!("{stem} ({n}).{ext}"),
            (_, None) => format!("{stem} ({n})"),
        };
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dir.join(&candidate))
            .await
        {
            Ok(_) => return Ok(candidate),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err.into()),
        }
    }

    Err(DownloadError::Io(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        format!("no free file name for '{file_name}' in {}", dir.display()),
    )))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChecksumAlgorithm {
    Sha256,
    Sha512,
}

impl ChecksumAlgorithm {
    fn name(self) -> &'static str {
        match self {
            ChecksumAlgorithm::Sha256 => "sha256",
            ChecksumAlgorithm::Sha512 => "sha512",
        }
    }
}

/// Parses `algo:hex`, `algo=hex` or bare hex into `(algorithm, lowercase hex)`.
fn parse_checksum(raw: &str) -> Option<(ChecksumAlgorithm, String)> {
    let raw = raw.trim();
    let (algo, hex) = match raw.find([':', '=']) {
        Some(pos) => (Some(&raw[..pos]), &raw[pos + 1..]),
        None => (None, raw),
    };
    let hex = hex.trim().to_ascii_lowercase();
    if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let algorithm = match algo.map(|a| a.trim().to_ascii_lowercase().replace('-', "")) {
        Some(a) if a == "sha256" => ChecksumAlgorithm::Sha256,
        Some(a) if a == "sha512" => ChecksumAlgorithm::Sha512,
        Some(_) => return None,
        None if hex.len() == 64 => ChecksumAlgorithm::Sha256,
        None if hex.len() == 128 => ChecksumAlgorithm::Sha512,
        None => return None,
    };
    let expected_len = match algorithm {
        ChecksumAlgorithm::Sha256 => 64,
        ChecksumAlgorithm::Sha512 => 128,
    };
    (hex.len() == expected_len).then_some((algorithm, hex))
}

fn hash_file(path: &Path, algorithm: ChecksumAlgorithm) -> std::io::Result<String> {
    use sha2::Digest;
    use std::io::Read;

    fn run<D: Digest>(mut file: std::fs::File) -> std::io::Result<String> {
        let mut hasher = D::new();
        let mut buf = vec![0u8; 1024 * 1024];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect())
    }

    let file = std::fs::File::open(path)?;
    match algorithm {
        ChecksumAlgorithm::Sha256 => run::<sha2::Sha256>(file),
        ChecksumAlgorithm::Sha512 => run::<sha2::Sha512>(file),
    }
}

fn should_apply_suggested_name(current: &str) -> bool {
    let trimmed = current.trim();
    trimmed.is_empty() || trimmed == "download.bin" || !trimmed.contains('.')
}

fn parse_content_disposition_filename(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(CONTENT_DISPOSITION)?.to_str().ok()?.trim();

    for part in raw.split(';') {
        let trimmed = part.trim();
        let lower = trimmed.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("filename*=") {
            let orig_rest = &trimmed[trimmed.len() - rest.len()..];
            let value = orig_rest.split("''").nth(1).unwrap_or(orig_rest);
            let decoded = percent_decode(value.trim().trim_matches('"'));
            if let Some(clean) = sanitize_header_file_name(&decoded) {
                return Some(clean);
            }
        }
    }

    for part in raw.split(';') {
        let trimmed = part.trim();
        let lower = trimmed.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("filename=") {
            let orig_rest = &trimmed[trimmed.len() - rest.len()..];
            let value = orig_rest.trim().trim_matches('"');
            let decoded = percent_decode(value);
            if let Some(clean) = sanitize_header_file_name(&decoded) {
                return Some(clean);
            }
        }
    }

    None
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn sanitize_header_file_name(raw: &str) -> Option<String> {
    let leaf = Path::new(raw.trim()).file_name()?.to_str()?;
    let sanitized: String = leaf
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
    let trimmed = sanitized.trim().trim_end_matches(['.', ' ']);
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[cfg(windows)]
async fn enable_windows_sparse_file(path: &Path) {
    use std::process::Stdio;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    let mut cmd = tokio::process::Command::new("fsutil");
    cmd.arg("sparse")
        .arg("setflag")
        .arg(path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW);

    match cmd.status().await {
        Ok(status) if status.success() => {
            debug!(path = %path.display(), "enabled NTFS sparse file flag for large multi-chunk download");
        }
        Ok(status) => {
            debug!(path = %path.display(), code = ?status.code(), "fsutil sparse setflag returned non-zero status");
        }
        Err(err) => {
            debug!(path = %path.display(), error = %err, "failed to invoke fsutil sparse setflag");
        }
    }
}

#[cfg(not(windows))]
async fn enable_windows_sparse_file(_path: &Path) {}
