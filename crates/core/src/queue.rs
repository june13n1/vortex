use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tracing::warn;

use crate::downloader::{DownloadControl, DownloadEngine};
use crate::error::DownloadError;
use crate::models::{DomainEvent, DownloadTask, TaskId, TaskState};
use crate::rate_limiter::TokenBucketLimiter;

enum QueueCommand {
    Enqueue {
        task: Box<DownloadTask>,
        reply: oneshot::Sender<Result<(), DownloadError>>,
    },
    Pause {
        task_id: TaskId,
        reply: oneshot::Sender<Result<(), DownloadError>>,
    },
    Resume {
        task_id: TaskId,
        reply: oneshot::Sender<Result<(), DownloadError>>,
    },
    Cancel {
        task_id: TaskId,
        reply: oneshot::Sender<Result<(), DownloadError>>,
    },
    Remove {
        task_id: TaskId,
        reply: oneshot::Sender<Result<(), DownloadError>>,
    },
    GetTaskState {
        task_id: TaskId,
        reply: oneshot::Sender<Option<TaskState>>,
    },
    GetTask {
        task_id: TaskId,
        reply: oneshot::Sender<Option<DownloadTask>>,
    },
    ListTasks {
        reply: oneshot::Sender<Vec<DownloadTask>>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<(), DownloadError>>,
    },
}

enum InternalEvent {
    TaskSnapshot(DownloadTask),
    WorkerFinished {
        task_id: TaskId,
        task: DownloadTask,
        /// The worker failed with an error worth retrying (network, 5xx, 429, ...).
        transient_failure: bool,
    },
    /// Backoff for an automatic retry elapsed; put the task back in line.
    RetryDue(TaskId),
}

struct ManagedTask {
    task: DownloadTask,
    control_tx: Option<watch::Sender<DownloadControl>>,
    task_limiter: Option<Arc<TokenBucketLimiter>>,
    active: bool,
    /// `resume` arrived while the worker was still stopping after a pause/cancel;
    /// re-queue the task as soon as that worker exits instead of dropping the request.
    resume_after_stop: bool,
}

/// Default base delay for automatic retries; attempt `n` waits `base * 2^(n-1)`.
pub const DEFAULT_RETRY_BASE_DELAY: Duration = Duration::from_secs(2);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

/// Cloneable handle for interacting with a running [`QueueManager`].
#[derive(Clone, Debug)]
pub struct QueueHandle {
    cmd_tx: mpsc::Sender<QueueCommand>,
    global_limiter: Arc<TokenBucketLimiter>,
    active_count: Arc<AtomicUsize>,
    max_concurrent_downloads: usize,
}

impl QueueHandle {
    /// Enqueues a new download task into the queue.
    pub async fn enqueue(&self, task: DownloadTask) -> Result<(), DownloadError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::Enqueue {
                task: Box::new(task),
                reply,
            })
            .await
            .map_err(|_| DownloadError::ChannelClosed)?;
        rx.await.map_err(|_| DownloadError::ChannelClosed)?
    }

    /// Pauses a queued or actively downloading task, preserving chunk offsets.
    pub async fn pause(&self, task_id: TaskId) -> Result<(), DownloadError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::Pause { task_id, reply })
            .await
            .map_err(|_| DownloadError::ChannelClosed)?;
        rx.await.map_err(|_| DownloadError::ChannelClosed)?
    }

    /// Resumes a paused or failed task by re-queuing it for download.
    pub async fn resume(&self, task_id: TaskId) -> Result<(), DownloadError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::Resume { task_id, reply })
            .await
            .map_err(|_| DownloadError::ChannelClosed)?;
        rx.await.map_err(|_| DownloadError::ChannelClosed)?
    }

    /// Cancels a queued, paused, or actively downloading task.
    pub async fn cancel(&self, task_id: TaskId) -> Result<(), DownloadError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::Cancel { task_id, reply })
            .await
            .map_err(|_| DownloadError::ChannelClosed)?;
        rx.await.map_err(|_| DownloadError::ChannelClosed)?
    }

    /// Removes an inactive task from the queue manager's in-memory registry.
    pub async fn remove(&self, task_id: TaskId) -> Result<(), DownloadError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::Remove { task_id, reply })
            .await
            .map_err(|_| DownloadError::ChannelClosed)?;
        rx.await.map_err(|_| DownloadError::ChannelClosed)?
    }

    /// Dynamically updates the global download speed limit (`None` = unlimited).
    pub async fn set_global_speed_limit(
        &self,
        bytes_per_sec: Option<u64>,
    ) -> Result<(), DownloadError> {
        self.global_limiter.set_limit(bytes_per_sec).await;
        Ok(())
    }

    /// Returns the currently configured global speed limit in bytes/sec, if any.
    pub async fn global_speed_limit(&self) -> Option<u64> {
        self.global_limiter.limit().await
    }

    /// Returns the number of currently active download workers.
    pub fn active_downloads(&self) -> usize {
        self.active_count.load(Ordering::SeqCst)
    }

    /// Returns the configured maximum number of concurrent downloads.
    pub fn max_concurrent_downloads(&self) -> usize {
        self.max_concurrent_downloads
    }

    /// Returns a reference to the shared global rate limiter.
    pub fn global_limiter(&self) -> &Arc<TokenBucketLimiter> {
        &self.global_limiter
    }

    /// Returns the current [`TaskState`] for `task_id`, if present.
    pub async fn get_task_state(&self, task_id: TaskId) -> Option<TaskState> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::GetTaskState { task_id, reply })
            .await
            .ok()?;
        rx.await.ok().flatten()
    }

    /// Returns a snapshot of `task_id`, if present.
    pub async fn get_task(&self, task_id: TaskId) -> Option<DownloadTask> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::GetTask { task_id, reply })
            .await
            .ok()?;
        rx.await.ok().flatten()
    }

    /// Returns snapshots of all managed tasks.
    pub async fn list_tasks(&self) -> Vec<DownloadTask> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(QueueCommand::ListTasks { reply })
            .await
            .is_err()
        {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    /// Gracefully pauses all active downloads, waits for workers to exit, and shuts down the manager.
    pub async fn shutdown(&self) -> Result<(), DownloadError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(QueueCommand::Shutdown { reply })
            .await
            .map_err(|_| DownloadError::ChannelClosed)?;
        rx.await.map_err(|_| DownloadError::ChannelClosed)?
    }
}

/// Bounded-channel download queue manager enforcing `max_concurrent_downloads`
/// via an `Arc<tokio::sync::Semaphore>`.
pub struct QueueManager {
    engine: Arc<DownloadEngine>,
    semaphore: Arc<Semaphore>,
    active_count: Arc<AtomicUsize>,
    cmd_rx: mpsc::Receiver<QueueCommand>,
    internal_tx: mpsc::Sender<InternalEvent>,
    internal_rx: mpsc::Receiver<InternalEvent>,
    tasks: HashMap<TaskId, ManagedTask>,
    pending_queue: Vec<TaskId>,
    active_workers: usize,
    shutting_down: bool,
    shutdown_waiters: Vec<oneshot::Sender<Result<(), DownloadError>>>,
    retry_base_delay: Duration,
}

impl QueueManager {
    /// Creates a new [`QueueManager`] and its [`QueueHandle`].
    ///
    /// Both `max_concurrent_downloads` and `channel_capacity` are clamped to `>= 1`.
    pub fn new(
        engine: Arc<DownloadEngine>,
        max_concurrent_downloads: usize,
        channel_capacity: usize,
    ) -> (Self, QueueHandle) {
        let max_concurrent = max_concurrent_downloads.max(1);
        let capacity = channel_capacity.max(1);

        let (cmd_tx, cmd_rx) = mpsc::channel(capacity);
        let internal_capacity = (max_concurrent * 4).max(64);
        let (internal_tx, internal_rx) = mpsc::channel(internal_capacity);

        let semaphore = Arc::new(Semaphore::new(max_concurrent));
        let active_count = Arc::new(AtomicUsize::new(0));
        let global_limiter = engine.global_limiter().clone();

        let manager = Self {
            engine,
            semaphore,
            active_count: active_count.clone(),
            cmd_rx,
            internal_tx,
            internal_rx,
            tasks: HashMap::new(),
            pending_queue: Vec::new(),
            active_workers: 0,
            shutting_down: false,
            shutdown_waiters: Vec::new(),
            retry_base_delay: DEFAULT_RETRY_BASE_DELAY,
        };

        let handle = QueueHandle {
            cmd_tx,
            global_limiter,
            active_count,
            max_concurrent_downloads: max_concurrent,
        };

        (manager, handle)
    }

    /// Overrides the base delay between automatic retries of transiently failed tasks.
    pub fn set_retry_base_delay(&mut self, delay: Duration) {
        self.retry_base_delay = delay;
    }

    /// Spawns the [`QueueManager`] loop onto the current Tokio runtime and returns its [`QueueHandle`].
    pub fn spawn(
        engine: Arc<DownloadEngine>,
        max_concurrent_downloads: usize,
        channel_capacity: usize,
    ) -> QueueHandle {
        let (manager, handle) = Self::new(engine, max_concurrent_downloads, channel_capacity);
        tokio::spawn(manager.run());
        handle
    }

    /// Runs the queue manager actor loop until shutdown or all handles are dropped and workers exit.
    pub async fn run(mut self) {
        let mut cmd_closed = false;

        loop {
            tokio::select! {
                maybe_cmd = self.cmd_rx.recv(), if !cmd_closed => {
                    match maybe_cmd {
                        Some(cmd) => {
                            self.handle_command(cmd).await;
                            if self.shutting_down && self.active_workers == 0 {
                                self.finish_shutdown();
                                break;
                            }
                        }
                        None => {
                            cmd_closed = true;
                            if self.active_workers == 0 {
                                break;
                            }
                        }
                    }
                }
                maybe_internal = self.internal_rx.recv() => {
                    match maybe_internal {
                        Some(InternalEvent::TaskSnapshot(snapshot)) => {
                            if let Some(entry) = self.tasks.get_mut(&snapshot.id) {
                                entry.task = snapshot;
                            }
                        }
                        Some(InternalEvent::WorkerFinished { task_id, task, transient_failure }) => {
                            self.active_workers = self.active_workers.saturating_sub(1);
                            let mut resume_after_stop = false;
                            if let Some(entry) = self.tasks.get_mut(&task_id) {
                                entry.task = task;
                                entry.active = false;
                                entry.control_tx = None;
                                resume_after_stop = std::mem::take(&mut entry.resume_after_stop);
                            }

                            if !self.shutting_down {
                                if resume_after_stop {
                                    self.requeue_after_stop(task_id).await;
                                } else if transient_failure {
                                    self.schedule_retry(task_id).await;
                                }
                            }

                            if self.shutting_down {
                                if self.active_workers == 0 {
                                    self.finish_shutdown();
                                    break;
                                }
                            } else {
                                self.dispatch_pending().await;
                                if cmd_closed && self.active_workers == 0 {
                                    break;
                                }
                            }
                        }
                        Some(InternalEvent::RetryDue(task_id)) => {
                            if !self.shutting_down {
                                let due = self.tasks.get(&task_id).is_some_and(|entry| {
                                    !entry.active && entry.task.state == TaskState::Queued
                                });
                                if due && !self.pending_queue.contains(&task_id) {
                                    self.pending_queue.push(task_id);
                                    self.dispatch_pending().await;
                                }
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    }

    /// Re-queues a task whose `resume` arrived while its worker was still stopping.
    async fn requeue_after_stop(&mut self, task_id: TaskId) {
        let Some(entry) = self.tasks.get_mut(&task_id) else {
            return;
        };
        if !matches!(entry.task.state, TaskState::Paused | TaskState::Cancelled) {
            return; // finished or failed meanwhile; nothing to resume
        }
        let previous = entry.task.state.clone();
        entry.task.state = TaskState::Queued;
        entry.task.updated_at = Utc::now();
        let snapshot = entry.task.clone();
        if !self.pending_queue.contains(&task_id) {
            self.pending_queue.push(task_id);
        }
        self.persist_task(&snapshot).await;
        self.emit_event(DomainEvent::TaskStateChanged {
            task_id,
            previous,
            current: TaskState::Queued,
        })
        .await;
    }

    /// Puts a transiently failed task back in line after an exponential backoff,
    /// up to `max_retries` attempts.
    async fn schedule_retry(&mut self, task_id: TaskId) {
        let Some(entry) = self.tasks.get_mut(&task_id) else {
            return;
        };
        if !matches!(entry.task.state, TaskState::Failed { .. })
            || entry.task.retry_count >= entry.task.max_retries
        {
            return;
        }
        entry.task.retry_count += 1;
        let attempt = entry.task.retry_count;
        let previous = entry.task.state.clone();
        entry.task.state = TaskState::Queued;
        entry.task.updated_at = Utc::now();
        let snapshot = entry.task.clone();

        let delay = self
            .retry_base_delay
            .saturating_mul(1u32 << (attempt - 1).min(16))
            .min(MAX_RETRY_DELAY);
        tracing::info!(
            task_id = %task_id,
            attempt,
            max_retries = snapshot.max_retries,
            delay_ms = delay.as_millis() as u64,
            "scheduling automatic retry after transient failure"
        );

        self.persist_task(&snapshot).await;
        self.emit_event(DomainEvent::TaskStateChanged {
            task_id,
            previous,
            current: TaskState::Queued,
        })
        .await;

        let internal_tx = self.internal_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = internal_tx.send(InternalEvent::RetryDue(task_id)).await;
        });
    }

    async fn handle_command(&mut self, cmd: QueueCommand) {
        match cmd {
            QueueCommand::Enqueue { mut task, reply } => {
                if self.shutting_down {
                    let _ = reply.send(Err(DownloadError::ChannelClosed));
                    return;
                }
                if self.tasks.contains_key(&task.id) {
                    let _ = reply.send(Err(DownloadError::InvalidState(format!(
                        "task {} is already in queue",
                        task.id
                    ))));
                    return;
                }

                let prev_state = task.state.clone();
                task.state = TaskState::Queued;
                task.updated_at = Utc::now();
                let task_id = task.id;
                let package_id = task.package_id;

                self.persist_task(&task).await;
                self.emit_event(DomainEvent::TaskAdded {
                    task_id,
                    package_id,
                })
                .await;
                if prev_state != TaskState::Queued {
                    self.emit_event(DomainEvent::TaskStateChanged {
                        task_id,
                        previous: prev_state,
                        current: TaskState::Queued,
                    })
                    .await;
                }

                self.tasks.insert(
                    task_id,
                    ManagedTask {
                        task: *task,
                        control_tx: None,
                        task_limiter: None,
                        active: false,
                        resume_after_stop: false,
                    },
                );
                self.pending_queue.push(task_id);
                let _ = reply.send(Ok(()));

                self.dispatch_pending().await;
            }
            QueueCommand::Pause { task_id, reply } => {
                let res = self.pause_task(task_id).await;
                let _ = reply.send(res);
            }
            QueueCommand::Resume { task_id, reply } => {
                let res = self.resume_task(task_id).await;
                let _ = reply.send(res);
                if !self.shutting_down {
                    self.dispatch_pending().await;
                }
            }
            QueueCommand::Cancel { task_id, reply } => {
                let res = self.cancel_task(task_id).await;
                let _ = reply.send(res);
            }
            QueueCommand::Remove { task_id, reply } => {
                let res = self.remove_task(task_id);
                let _ = reply.send(res);
            }
            QueueCommand::GetTaskState { task_id, reply } => {
                let state = self.tasks.get(&task_id).map(|m| m.task.state.clone());
                let _ = reply.send(state);
            }
            QueueCommand::GetTask { task_id, reply } => {
                let task = self.tasks.get(&task_id).map(|m| m.task.clone());
                let _ = reply.send(task);
            }
            QueueCommand::ListTasks { reply } => {
                let mut tasks: Vec<DownloadTask> =
                    self.tasks.values().map(|m| m.task.clone()).collect();
                tasks.sort_by_key(|a| a.created_at);
                let _ = reply.send(tasks);
            }
            QueueCommand::Shutdown { reply } => {
                self.shutting_down = true;
                self.shutdown_waiters.push(reply);
                self.initiate_shutdown().await;
            }
        }
    }

    async fn pause_task(&mut self, task_id: TaskId) -> Result<(), DownloadError> {
        let Some(entry) = self.tasks.get_mut(&task_id) else {
            return Err(DownloadError::TaskNotFound(task_id.to_string()));
        };

        if entry.active {
            entry.resume_after_stop = false;
            if let Some(tx) = &entry.control_tx {
                let _ = tx.send(DownloadControl::Pause);
            }
            return Ok(());
        }

        match &entry.task.state {
            TaskState::Paused => Ok(()),
            TaskState::Pending | TaskState::Resolving | TaskState::Queued => {
                self.pending_queue.retain(|id| *id != task_id);
                let previous = entry.task.state.clone();
                entry.task.state = TaskState::Paused;
                entry.task.updated_at = Utc::now();
                let snapshot = entry.task.clone();
                self.persist_task(&snapshot).await;
                self.emit_event(DomainEvent::TaskStateChanged {
                    task_id,
                    previous,
                    current: TaskState::Paused,
                })
                .await;
                Ok(())
            }
            other => Err(DownloadError::InvalidState(format!(
                "cannot pause task in state {other:?}"
            ))),
        }
    }

    async fn resume_task(&mut self, task_id: TaskId) -> Result<(), DownloadError> {
        if self.shutting_down {
            return Err(DownloadError::ChannelClosed);
        }

        let Some(entry) = self.tasks.get_mut(&task_id) else {
            return Err(DownloadError::TaskNotFound(task_id.to_string()));
        };

        if entry.active {
            // A pause/cancel sent earlier may still be stopping this worker; if so, the
            // worker will exit Paused/Cancelled and this resume would be lost. Remember it.
            let stopping = entry
                .control_tx
                .as_ref()
                .is_some_and(|tx| *tx.borrow() != DownloadControl::Run);
            if stopping {
                entry.resume_after_stop = true;
            }
            return Ok(());
        }

        match &entry.task.state {
            TaskState::Queued | TaskState::Downloading => Ok(()),
            TaskState::Paused
            | TaskState::Failed { .. }
            | TaskState::Cancelled
            | TaskState::Pending => {
                let previous = entry.task.state.clone();
                if matches!(previous, TaskState::Failed { .. }) {
                    // A manual resume starts a fresh round of automatic retries.
                    entry.task.retry_count = 0;
                }
                entry.task.state = TaskState::Queued;
                entry.task.updated_at = Utc::now();
                let snapshot = entry.task.clone();
                if !self.pending_queue.contains(&task_id) {
                    self.pending_queue.push(task_id);
                }
                self.persist_task(&snapshot).await;
                self.emit_event(DomainEvent::TaskStateChanged {
                    task_id,
                    previous,
                    current: TaskState::Queued,
                })
                .await;
                Ok(())
            }
            other => Err(DownloadError::InvalidState(format!(
                "cannot resume task in state {other:?}"
            ))),
        }
    }

    async fn cancel_task(&mut self, task_id: TaskId) -> Result<(), DownloadError> {
        let Some(entry) = self.tasks.get_mut(&task_id) else {
            return Err(DownloadError::TaskNotFound(task_id.to_string()));
        };

        if entry.active {
            entry.resume_after_stop = false;
            if let Some(tx) = &entry.control_tx {
                let _ = tx.send(DownloadControl::Cancel);
            }
            return Ok(());
        }

        match &entry.task.state {
            TaskState::Cancelled => Ok(()),
            TaskState::Completed => Err(DownloadError::InvalidState(
                "cannot cancel an already completed task".to_string(),
            )),
            _ => {
                self.pending_queue.retain(|id| *id != task_id);
                let previous = entry.task.state.clone();
                entry.task.state = TaskState::Cancelled;
                entry.task.updated_at = Utc::now();
                let snapshot = entry.task.clone();
                self.persist_task(&snapshot).await;
                self.emit_event(DomainEvent::TaskStateChanged {
                    task_id,
                    previous,
                    current: TaskState::Cancelled,
                })
                .await;
                Ok(())
            }
        }
    }

    fn remove_task(&mut self, task_id: TaskId) -> Result<(), DownloadError> {
        let Some(entry) = self.tasks.get(&task_id) else {
            return Err(DownloadError::TaskNotFound(task_id.to_string()));
        };
        if entry.active {
            return Err(DownloadError::InvalidState(format!(
                "cannot remove active task {task_id}"
            )));
        }
        self.pending_queue.retain(|id| *id != task_id);
        self.tasks.remove(&task_id);
        Ok(())
    }

    async fn dispatch_pending(&mut self) {
        while !self.pending_queue.is_empty() {
            let Ok(permit) = self.semaphore.clone().try_acquire_owned() else {
                break;
            };

            let Some(task_id) = self.pop_next_pending() else {
                drop(permit);
                break;
            };

            let Some(entry) = self.tasks.get_mut(&task_id) else {
                drop(permit);
                continue;
            };

            if entry.active || entry.task.state != TaskState::Queued {
                drop(permit);
                continue;
            }

            let (control_tx, control_rx) = watch::channel(DownloadControl::Run);
            entry.control_tx = Some(control_tx);
            entry.active = true;
            let mut task_for_worker = entry.task.clone();
            let task_limiter = entry.task_limiter.clone();

            self.active_workers += 1;
            self.active_count.fetch_add(1, Ordering::SeqCst);

            let engine = self.engine.clone();
            let internal_tx = self.internal_tx.clone();
            let active_count = self.active_count.clone();

            tokio::spawn(async move {
                let (snap_tx, mut snap_rx) = mpsc::channel(16);
                let transient_failure = {
                    let dl_fut = engine.download_with_snapshots(
                        &mut task_for_worker,
                        control_rx,
                        task_limiter,
                        snap_tx,
                    );
                    tokio::pin!(dl_fut);

                    loop {
                        tokio::select! {
                            res = &mut dl_fut => {
                                break res.as_ref().err().is_some_and(DownloadError::is_transient);
                            }
                            maybe_snap = snap_rx.recv() => {
                                if let Some(snap) = maybe_snap {
                                    let _ = internal_tx.try_send(InternalEvent::TaskSnapshot(snap));
                                }
                            }
                        }
                    }
                };

                active_count.fetch_sub(1, Ordering::SeqCst);
                drop(permit);

                let _ = internal_tx
                    .send(InternalEvent::WorkerFinished {
                        task_id,
                        task: task_for_worker,
                        transient_failure,
                    })
                    .await;
            });
        }
    }

    fn pop_next_pending(&mut self) -> Option<TaskId> {
        if self.pending_queue.is_empty() {
            return None;
        }
        let mut best_idx = 0;
        for idx in 1..self.pending_queue.len() {
            let best_id = self.pending_queue[best_idx];
            let cand_id = self.pending_queue[idx];
            if let (Some(best), Some(cand)) = (self.tasks.get(&best_id), self.tasks.get(&cand_id)) {
                let better = cand.task.priority > best.task.priority
                    || (cand.task.priority == best.task.priority
                        && cand.task.created_at < best.task.created_at);
                if better {
                    best_idx = idx;
                }
            }
        }
        Some(self.pending_queue.remove(best_idx))
    }

    async fn initiate_shutdown(&mut self) {
        let pending_ids = std::mem::take(&mut self.pending_queue);
        for task_id in pending_ids {
            if let Some(entry) = self.tasks.get_mut(&task_id) {
                if entry.task.state == TaskState::Queued {
                    let previous = entry.task.state.clone();
                    entry.task.state = TaskState::Paused;
                    entry.task.updated_at = Utc::now();
                    let snapshot = entry.task.clone();
                    self.persist_task(&snapshot).await;
                    self.emit_event(DomainEvent::TaskStateChanged {
                        task_id,
                        previous,
                        current: TaskState::Paused,
                    })
                    .await;
                }
            }
        }

        for entry in self.tasks.values() {
            if entry.active {
                if let Some(tx) = &entry.control_tx {
                    let _ = tx.send(DownloadControl::Pause);
                }
            }
        }
    }

    fn finish_shutdown(&mut self) {
        for waiter in self.shutdown_waiters.drain(..) {
            let _ = waiter.send(Ok(()));
        }
    }

    async fn emit_event(&self, event: DomainEvent) {
        if let Some(bus) = self.engine.event_bus() {
            if let Err(err) = bus.publish(event).await {
                warn!(error = %err, "queue manager failed to publish domain event");
            }
        }
    }

    async fn persist_task(&self, task: &DownloadTask) {
        if let Some(storage) = self.engine.storage() {
            if let Err(err) = storage.upsert_task(task).await {
                warn!(task_id = %task.id, error = %err, "queue manager failed to persist task");
            }
        }
    }
}
