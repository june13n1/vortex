use thiserror::Error;

/// Errors returned by [`crate::traits::StorageBackend`] implementations.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("entity not found: {0}")]
    NotFound(String),

    #[error("storage conflict: {0}")]
    Conflict(String),

    #[error("storage connection error: {0}")]
    Connection(String),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("storage backend error: {0}")]
    Backend(String),
}

/// Errors returned by [`crate::traits::PluginRunner`] implementations.
#[derive(Debug, Error)]
pub enum PluginError {
    #[error("plugin not found: {0}")]
    NotFound(String),

    #[error("unsupported URL: {0}")]
    UnsupportedUrl(String),

    #[error("plugin execution failed: {0}")]
    ExecutionFailed(String),

    #[error("plugin execution timed out")]
    Timeout,

    #[error("invalid plugin output: {0}")]
    InvalidOutput(String),
}

/// Errors returned by [`crate::traits::EventBus`] and [`crate::traits::EventSubscription`].
#[derive(Debug, Error)]
pub enum EventBusError {
    #[error("event bus channel closed")]
    Closed,

    #[error("event subscriber lagged behind by {0} messages")]
    Lagged(u64),

    #[error("failed to publish event: {0}")]
    PublishFailed(String),

    #[error("failed to subscribe to event bus: {0}")]
    SubscribeFailed(String),
}

/// Errors returned by [`crate::traits::ArchiveExtractor`] implementations.
#[derive(Debug, Error)]
pub enum ExtractorError {
    #[error("unsupported archive format: {0}")]
    UnsupportedFormat(String),

    #[error("invalid archive password")]
    InvalidPassword,

    #[error("corrupted archive: {0}")]
    CorruptedArchive(String),

    #[error("I/O error during extraction: {0}")]
    Io(#[from] std::io::Error),

    #[error("archive extraction failed: {0}")]
    Failed(String),
}

/// Errors returned by the download engine and queue manager.
#[derive(Debug, Error)]
pub enum DownloadError {
    #[error("HTTP request error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("unexpected HTTP status {status} for {url}")]
    UnexpectedStatus { status: u16, url: String },

    #[error("invalid server response: {0}")]
    InvalidResponse(String),

    #[error("invalid byte range: {0}")]
    InvalidRange(String),

    #[error("I/O error during download: {0}")]
    Io(#[from] std::io::Error),

    #[error("failed to pre-allocate file of {size} bytes: {source}")]
    PreallocationFailed {
        size: u64,
        #[source]
        source: std::io::Error,
    },

    #[error("ETag mismatch: expected {expected:?}, got {actual:?}")]
    EtagMismatch {
        expected: Option<String>,
        actual: Option<String>,
    },

    #[error("download paused")]
    Paused,

    #[error("download cancelled")]
    Cancelled,

    #[error("invalid download state: {0}")]
    InvalidState(String),

    #[error("control or queue channel closed")]
    ChannelClosed,

    #[error("task not found: {0}")]
    TaskNotFound(String),

    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("event bus error: {0}")]
    EventBus(#[from] EventBusError),

    #[error("chunk worker failed: {0}")]
    WorkerFailed(String),

    #[error("checksum mismatch ({algorithm}): expected {expected}, got {actual}")]
    ChecksumMismatch {
        algorithm: String,
        expected: String,
        actual: String,
    },
}

impl DownloadError {
    /// Returns `true` for failures that a later attempt can plausibly get past: network
    /// errors, timeouts, truncated bodies, a file changed mid-download, and HTTP
    /// 408/425/429/5xx. Disk errors, 4xx, bad ranges and checksum mismatches are final.
    pub fn is_transient(&self) -> bool {
        match self {
            DownloadError::Http(err) => !err.is_builder() && !err.is_redirect(),
            DownloadError::UnexpectedStatus { status, .. } => {
                matches!(status, 408 | 425 | 429 | 500..=599)
            }
            DownloadError::InvalidResponse(_) | DownloadError::EtagMismatch { .. } => true,
            _ => false,
        }
    }
}

/// Top-level domain error unifying errors across all core contracts.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Plugin(#[from] PluginError),

    #[error(transparent)]
    EventBus(#[from] EventBusError),

    #[error(transparent)]
    Extractor(#[from] ExtractorError),

    #[error(transparent)]
    Download(#[from] DownloadError),

    #[error("invalid task state transition from {from} to {to}")]
    InvalidStateTransition { from: String, to: String },

    #[error("invalid URL: {0}")]
    InvalidUrl(#[from] url::ParseError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Convenience alias for operations returning [`CoreError`].
pub type CoreResult<T> = Result<T, CoreError>;
