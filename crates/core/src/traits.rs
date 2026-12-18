use std::path::{Path, PathBuf};

use async_trait::async_trait;
use url::Url;

use crate::error::{EventBusError, ExtractorError, PluginError, StorageError};
use crate::models::{
    ChunkInfo, DomainEvent, DownloadTask, Package, PackageId, PluginContext, PluginMetadata,
    PluginResult, TaskId, TaskState,
};

/// Persistence contract for storing and querying download tasks and packages.
#[async_trait]
pub trait StorageBackend: Send + Sync {
    async fn upsert_task(&self, task: &DownloadTask) -> Result<(), StorageError>;
    async fn get_task(&self, id: TaskId) -> Result<Option<DownloadTask>, StorageError>;
    async fn list_tasks(&self) -> Result<Vec<DownloadTask>, StorageError>;
    async fn list_tasks_by_state(&self, state: &TaskState) -> Result<Vec<DownloadTask>, StorageError>;
    async fn update_task_state(&self, id: TaskId, state: TaskState) -> Result<(), StorageError>;
    async fn update_task_chunks(
        &self,
        id: TaskId,
        chunks: Vec<ChunkInfo>,
        downloaded_bytes: u64,
    ) -> Result<(), StorageError>;
    async fn delete_task(&self, id: TaskId) -> Result<(), StorageError>;

    async fn upsert_package(&self, package: &Package) -> Result<(), StorageError>;
    async fn get_package(&self, id: PackageId) -> Result<Option<Package>, StorageError>;
    async fn list_packages(&self) -> Result<Vec<Package>, StorageError>;
    async fn delete_package(&self, id: PackageId) -> Result<(), StorageError>;
}

/// Execution contract for hoster/crawler plugins that resolve external links.
#[async_trait]
pub trait PluginRunner: Send + Sync {
    async fn list_plugins(&self) -> Result<Vec<PluginMetadata>, PluginError>;
    async fn can_handle(&self, url: &Url) -> Result<Option<String>, PluginError>;
    async fn resolve_url(
        &self,
        url: &Url,
        context: &PluginContext,
    ) -> Result<PluginResult, PluginError>;
}

/// Receiver handle for subscribing to [`DomainEvent`] notifications.
#[async_trait]
pub trait EventSubscription: Send {
    async fn recv(&mut self) -> Result<DomainEvent, EventBusError>;
}

/// Asynchronous publish/subscribe contract for cross-layer domain events.
#[async_trait]
pub trait EventBus: Send + Sync {
    async fn publish(&self, event: DomainEvent) -> Result<(), EventBusError>;
    async fn subscribe(&self) -> Result<Box<dyn EventSubscription>, EventBusError>;
}

/// Archive extraction contract for post-download package processing.
#[async_trait]
pub trait ArchiveExtractor: Send + Sync {
    fn supports(&self, archive_path: &Path) -> bool;
    async fn extract(
        &self,
        archive_path: &Path,
        destination_dir: &Path,
        password: Option<&str>,
    ) -> Result<Vec<PathBuf>, ExtractorError>;
}
