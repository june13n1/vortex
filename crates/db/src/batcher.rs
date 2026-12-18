//! Coalescing progress and chunk batcher for high-frequency download updates.

use std::collections::HashMap;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use vortex_core::{ChunkInfo, TaskId};

use crate::{DbError, SqliteStorage};

/// Default flush interval for [`ProgressBatcher`] (500 ms).
pub const DEFAULT_BATCH_INTERVAL: Duration = Duration::from_millis(500);

/// Default bounded channel capacity for [`ProgressBatcher`].
pub const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

/// High-frequency progress snapshot for a single download task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressUpdate {
    pub task_id: TaskId,
    pub chunks: Vec<ChunkInfo>,
    pub downloaded_bytes: u64,
}

enum BatcherCommand {
    Update(ProgressUpdate),
    Flush(oneshot::Sender<Result<(), DbError>>),
    Shutdown(oneshot::Sender<Result<(), DbError>>),
}

/// Coalesces rapid [`ProgressUpdate`] events per [`TaskId`] and persists them to SQLite
/// in single transactions at a fixed interval or on explicit flush/shutdown.
pub struct ProgressBatcher {
    tx: mpsc::Sender<BatcherCommand>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for ProgressBatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProgressBatcher").finish_non_exhaustive()
    }
}

impl ProgressBatcher {
    /// Creates a [`ProgressBatcher`] with the default 500 ms interval and bounded capacity (1024).
    pub fn new(storage: SqliteStorage) -> Self {
        Self::with_config(storage, DEFAULT_CHANNEL_CAPACITY, DEFAULT_BATCH_INTERVAL)
    }

    /// Creates a [`ProgressBatcher`] with an explicit bounded channel `capacity` and `flush_interval`.
    pub fn with_config(
        storage: SqliteStorage,
        capacity: usize,
        flush_interval: Duration,
    ) -> Self {
        let bounded_capacity = capacity.max(1);
        let safe_interval = if flush_interval.is_zero() {
            Duration::from_millis(1)
        } else {
            flush_interval
        };

        let (tx, rx) = mpsc::channel(bounded_capacity);
        let handle = tokio::spawn(run_batcher_loop(storage, rx, safe_interval));

        Self {
            tx,
            handle: Mutex::new(Some(handle)),
        }
    }

    /// Enqueues a [`ProgressUpdate`], applying backpressure if the bounded channel is full.
    pub async fn send(&self, update: ProgressUpdate) -> Result<(), DbError> {
        self.tx
            .send(BatcherCommand::Update(update))
            .await
            .map_err(|_| DbError::ChannelClosed)
    }

    /// Attempts to enqueue a [`ProgressUpdate`] without awaiting.
    ///
    /// Returns `Ok(true)` if queued, `Ok(false)` if the bounded channel is momentarily full
    /// (dropping this intermediate progress snapshot), or `Err(DbError::ChannelClosed)` if shut down.
    pub fn try_send(&self, update: ProgressUpdate) -> Result<bool, DbError> {
        match self.tx.try_send(BatcherCommand::Update(update)) {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::debug!("progress batcher channel full; dropping intermediate snapshot");
                Ok(false)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => Err(DbError::ChannelClosed),
        }
    }

    /// Immediately flushes all queued and coalesced updates to SQLite and waits for completion.
    pub async fn flush(&self) -> Result<(), DbError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.tx
            .send(BatcherCommand::Flush(ack_tx))
            .await
            .map_err(|_| DbError::ChannelClosed)?;

        ack_rx.await.map_err(|_| DbError::ChannelClosed)?
    }

    /// Flushes all pending updates, stops the background task, and waits for it to exit.
    pub async fn shutdown(&self) -> Result<(), DbError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        let flush_res = match self.tx.send(BatcherCommand::Shutdown(ack_tx)).await {
            Ok(()) => ack_rx.await.map_err(|_| DbError::ChannelClosed)?,
            Err(_) => Ok(()),
        };

        let join_handle = {
            let mut guard = self.handle.lock().await;
            guard.take()
        };

        if let Some(handle) = join_handle {
            handle
                .await
                .map_err(|e| DbError::TaskJoin(e.to_string()))?;
        }

        flush_res
    }
}

async fn run_batcher_loop(
    storage: SqliteStorage,
    mut rx: mpsc::Receiver<BatcherCommand>,
    flush_interval: Duration,
) {
    let mut pending: HashMap<TaskId, ProgressUpdate> = HashMap::new();
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Consume the immediate initial tick at t=0 so periodic flushes happen after flush_interval.
    ticker.tick().await;

    loop {
        tokio::select! {
            maybe_cmd = rx.recv() => {
                match maybe_cmd {
                    Some(BatcherCommand::Update(update)) => {
                        pending.insert(update.task_id, update);
                    }
                    Some(BatcherCommand::Flush(ack)) => {
                        let (mut acks, should_stop) = drain_ready_commands(&mut rx, &mut pending);
                        acks.push(ack);
                        let res = flush_pending(&storage, &mut pending).await;
                        notify_acks(acks, res);
                        if should_stop {
                            break;
                        }
                    }
                    Some(BatcherCommand::Shutdown(ack)) => {
                        let (mut acks, _) = drain_ready_commands(&mut rx, &mut pending);
                        acks.push(ack);
                        let res = flush_pending(&storage, &mut pending).await;
                        notify_acks(acks, res);
                        break;
                    }
                    None => {
                        if !pending.is_empty() {
                            if let Err(err) = flush_pending(&storage, &mut pending).await {
                                tracing::error!(error = %err, "failed to flush progress batch on channel drop");
                            }
                        }
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !pending.is_empty() {
                    if let Err(err) = flush_pending(&storage, &mut pending).await {
                        tracing::error!(error = %err, "failed to flush periodic progress batch");
                    }
                }
            }
        }
    }
}

fn drain_ready_commands(
    rx: &mut mpsc::Receiver<BatcherCommand>,
    pending: &mut HashMap<TaskId, ProgressUpdate>,
) -> (Vec<oneshot::Sender<Result<(), DbError>>>, bool) {
    let mut acks = Vec::new();
    let mut should_stop = false;

    while let Ok(cmd) = rx.try_recv() {
        match cmd {
            BatcherCommand::Update(update) => {
                pending.insert(update.task_id, update);
            }
            BatcherCommand::Flush(ack) => {
                acks.push(ack);
            }
            BatcherCommand::Shutdown(ack) => {
                acks.push(ack);
                should_stop = true;
            }
        }
    }

    (acks, should_stop)
}

async fn flush_pending(
    storage: &SqliteStorage,
    pending: &mut HashMap<TaskId, ProgressUpdate>,
) -> Result<(), DbError> {
    if pending.is_empty() {
        return Ok(());
    }
    let updates: Vec<ProgressUpdate> = pending.drain().map(|(_, v)| v).collect();
    storage.apply_progress_batch(updates).await
}

fn notify_acks(acks: Vec<oneshot::Sender<Result<(), DbError>>>, res: Result<(), DbError>) {
    match res {
        Ok(()) => {
            for ack in acks {
                let _ = ack.send(Ok(()));
            }
        }
        Err(err) => {
            let msg = err.to_string();
            let mut iter = acks.into_iter();
            if let Some(first) = iter.next() {
                let _ = first.send(Err(err));
            }
            for ack in iter {
                let _ = ack.send(Err(DbError::Core(vortex_core::StorageError::Backend(
                    msg.clone(),
                ))));
            }
        }
    }
}
