//! Tauri IPC command layer and HTTP client bridge to the local Vortex daemon.
//!
//! When the `tauri` dependency is enabled in `Cargo.toml`, the top-level async
//! command functions in this module can be annotated directly with `#[tauri::command]`
//! and registered via `tauri::generate_handler!`.

use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use vortex_core::{DownloadTask, Package, PackageId, PluginResult, TaskId};

/// Default base URL for the local Vortex daemon HTTP API.
pub const DEFAULT_DAEMON_URL: &str = "http://127.0.0.1:17890";

/// Request payload for creating a new download task (`POST /api/tasks`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddTaskRequest {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package_id: Option<PackageId>,
}

/// Request payload for analyzing URLs via LinkGrabber (`POST /api/linkgrabber/analyze`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzeUrlsRequest {
    pub urls: Vec<String>,
}

/// Per-URL analysis item returned by LinkGrabber.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzedUrlItem {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<PluginResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Global download bandwidth limit setting (`GET`/`PUT /api/settings/speed-limit`).
///
/// `bytes_per_sec = None` (or `0`) disables throttling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpeedLimitSetting {
    pub bytes_per_sec: Option<u64>,
}

/// HTTP client wrapping [`reqwest::Client`] for communicating with the local Vortex daemon.
#[derive(Clone)]
pub struct DaemonClient {
    client: reqwest::Client,
    base_url: String,
    api_token: Option<String>,
}

impl std::fmt::Debug for DaemonClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print the API token.
        f.debug_struct("DaemonClient")
            .field("base_url", &self.base_url)
            .field("has_api_token", &self.api_token.is_some())
            .finish()
    }
}

impl Default for DaemonClient {
    fn default() -> Self {
        Self::new(DEFAULT_DAEMON_URL)
    }
}

impl DaemonClient {
    /// Creates a new [`DaemonClient`] pointing at `base_url` (trailing slash trimmed).
    pub fn new(base_url: impl Into<String>) -> Self {
        Self::with_token(base_url, None)
    }

    /// Creates a [`DaemonClient`] that sends `Authorization: Bearer <api_token>` on every request.
    pub fn with_token(base_url: impl Into<String>, api_token: Option<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(token) = &api_token {
            match reqwest::header::HeaderValue::from_str(&format!("Bearer {token}")) {
                Ok(mut value) => {
                    value.set_sensitive(true);
                    headers.insert(reqwest::header::AUTHORIZATION, value);
                }
                Err(err) => tracing::error!(error = %err, "API token is not a valid header value"),
            }
        }
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            base_url,
            api_token,
        }
    }

    /// Returns the API token this client authenticates with, if any.
    pub fn api_token(&self) -> Option<&str> {
        self.api_token.as_deref()
    }

    /// Creates a [`DaemonClient`] targeting [`DEFAULT_DAEMON_URL`].
    pub fn default_local() -> Self {
        Self::default()
    }

    /// Returns the configured daemon base URL.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn endpoint(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    async fn ensure_success(resp: reqwest::Response) -> Result<reqwest::Response> {
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("daemon returned HTTP {status}: {body}")
    }

    /// Fetches all download tasks (`GET /api/tasks`).
    pub async fn list_tasks(&self) -> Result<Vec<DownloadTask>> {
        let resp = self
            .client
            .get(self.endpoint("/api/tasks"))
            .send()
            .await
            .context("failed to request GET /api/tasks")?;
        let resp = Self::ensure_success(resp).await?;
        let value: serde_json::Value = resp
            .json()
            .await
            .context("failed to decode /api/tasks JSON")?;

        if let Some(tasks_val) = value.get("tasks") {
            serde_json::from_value(tasks_val.clone()).context("failed to parse tasks array")
        } else {
            serde_json::from_value(value).context("failed to parse tasks response")
        }
    }

    /// Fetches all packages (`GET /api/packages`).
    pub async fn list_packages(&self) -> Result<Vec<Package>> {
        let resp = self
            .client
            .get(self.endpoint("/api/packages"))
            .send()
            .await
            .context("failed to request GET /api/packages")?;
        let resp = Self::ensure_success(resp).await?;
        let value: serde_json::Value = resp
            .json()
            .await
            .context("failed to decode /api/packages JSON")?;

        if let Some(packages_val) = value.get("packages") {
            serde_json::from_value(packages_val.clone()).context("failed to parse packages array")
        } else {
            serde_json::from_value(value).context("failed to parse packages response")
        }
    }

    /// Creates a new download task (`POST /api/tasks`).
    pub async fn add_task(&self, request: &AddTaskRequest) -> Result<DownloadTask> {
        let resp = self
            .client
            .post(self.endpoint("/api/tasks"))
            .json(request)
            .send()
            .await
            .context("failed to request POST /api/tasks")?;
        let resp = Self::ensure_success(resp).await?;
        let value: serde_json::Value = resp
            .json()
            .await
            .context("failed to decode POST /api/tasks JSON")?;

        if let Some(task_val) = value.get("task") {
            serde_json::from_value(task_val.clone()).context("failed to parse created task")
        } else {
            serde_json::from_value(value).context("failed to parse created task response")
        }
    }

    /// Pauses an active or queued download task (`POST /api/tasks/{id}/pause`).
    pub async fn pause_task(&self, task_id: TaskId) -> Result<Option<DownloadTask>> {
        let path = format!("/api/tasks/{task_id}/pause");
        let resp = self
            .client
            .post(self.endpoint(&path))
            .send()
            .await
            .with_context(|| format!("failed to request POST {path}"))?;
        let resp = Self::ensure_success(resp).await?;
        Self::parse_optional_task(resp).await
    }

    /// Resumes a paused or failed download task (`POST /api/tasks/{id}/resume`).
    pub async fn resume_task(&self, task_id: TaskId) -> Result<Option<DownloadTask>> {
        let path = format!("/api/tasks/{task_id}/resume");
        let resp = self
            .client
            .post(self.endpoint(&path))
            .send()
            .await
            .with_context(|| format!("failed to request POST {path}"))?;
        let resp = Self::ensure_success(resp).await?;
        Self::parse_optional_task(resp).await
    }

    /// Deletes a download task (`DELETE /api/tasks/{id}`).
    pub async fn delete_task(&self, task_id: TaskId) -> Result<()> {
        let path = format!("/api/tasks/{task_id}");
        let resp = self
            .client
            .delete(self.endpoint(&path))
            .send()
            .await
            .with_context(|| format!("failed to request DELETE {path}"))?;
        Self::ensure_success(resp).await?;
        Ok(())
    }

    /// Analyzes a batch of URLs through LinkGrabber (`POST /api/linkgrabber/analyze`).
    pub async fn analyze_urls(&self, urls: Vec<String>) -> Result<Vec<AnalyzedUrlItem>> {
        let payload = AnalyzeUrlsRequest { urls };
        let resp = self
            .client
            .post(self.endpoint("/api/linkgrabber/analyze"))
            .json(&payload)
            .send()
            .await
            .context("failed to request POST /api/linkgrabber/analyze")?;
        let resp = Self::ensure_success(resp).await?;
        let value: serde_json::Value = resp
            .json()
            .await
            .context("failed to decode /api/linkgrabber/analyze JSON")?;

        if let Some(results_val) = value.get("results") {
            serde_json::from_value(results_val.clone()).context("failed to parse analyze results")
        } else {
            serde_json::from_value(value).context("failed to parse analyze response")
        }
    }

    /// Retrieves the current global bandwidth limit (`GET /api/settings/speed-limit`).
    pub async fn get_speed_limit(&self) -> Result<SpeedLimitSetting> {
        let resp = self
            .client
            .get(self.endpoint("/api/settings/speed-limit"))
            .send()
            .await
            .context("failed to request GET /api/settings/speed-limit")?;
        let resp = Self::ensure_success(resp).await?;
        let value: serde_json::Value = resp
            .json()
            .await
            .context("failed to decode GET /api/settings/speed-limit JSON")?;

        Ok(Self::extract_speed_limit(&value))
    }

    /// Updates the global bandwidth limit (`PUT /api/settings/speed-limit`).
    pub async fn set_speed_limit(&self, bytes_per_sec: Option<u64>) -> Result<SpeedLimitSetting> {
        let normalized = bytes_per_sec.filter(|&v| v > 0);
        let payload = SpeedLimitSetting {
            bytes_per_sec: normalized,
        };
        let resp = self
            .client
            .put(self.endpoint("/api/settings/speed-limit"))
            .json(&payload)
            .send()
            .await
            .context("failed to request PUT /api/settings/speed-limit")?;
        let resp = Self::ensure_success(resp).await?;
        let body = resp.text().await.unwrap_or_default();
        if body.trim().is_empty() {
            return Ok(payload);
        }
        let value: serde_json::Value =
            serde_json::from_str(&body).context("failed to parse speed limit response")?;
        Ok(Self::extract_speed_limit(&value))
    }

    async fn parse_optional_task(resp: reqwest::Response) -> Result<Option<DownloadTask>> {
        let body = resp.text().await.unwrap_or_default();
        if body.trim().is_empty() {
            return Ok(None);
        }
        let value: serde_json::Value =
            serde_json::from_str(&body).context("failed to parse task action JSON")?;
        if let Some(task_val) = value.get("task") {
            let task = serde_json::from_value(task_val.clone())
                .context("failed to parse wrapped task")?;
            return Ok(Some(task));
        }
        if let Ok(task) = serde_json::from_value::<DownloadTask>(value) {
            return Ok(Some(task));
        }
        Ok(None)
    }

    fn extract_speed_limit(value: &serde_json::Value) -> SpeedLimitSetting {
        let candidate = value
            .get("bytes_per_sec")
            .or_else(|| value.get("limit_bytes_per_sec"))
            .or_else(|| value.get("max_bytes_per_sec"))
            .or_else(|| value.get("speed_limit_bytes_per_sec"));

        let bytes_per_sec = candidate.and_then(|v| v.as_u64()).filter(|&v| v > 0);
        SpeedLimitSetting { bytes_per_sec }
    }
}

/// IPC command: lists all download tasks from the daemon.
pub async fn list_tasks(client: &DaemonClient) -> Result<Vec<DownloadTask>> {
    client.list_tasks().await
}

/// IPC command: lists all download packages from the daemon.
pub async fn list_packages(client: &DaemonClient) -> Result<Vec<Package>> {
    client.list_packages().await
}

/// IPC command: adds a new download task.
pub async fn add_task(client: &DaemonClient, request: AddTaskRequest) -> Result<DownloadTask> {
    client.add_task(&request).await
}

/// IPC command: pauses a download task.
pub async fn pause_task(client: &DaemonClient, task_id: TaskId) -> Result<Option<DownloadTask>> {
    client.pause_task(task_id).await
}

/// IPC command: resumes a download task.
pub async fn resume_task(client: &DaemonClient, task_id: TaskId) -> Result<Option<DownloadTask>> {
    client.resume_task(task_id).await
}

/// IPC command: removes a download task.
pub async fn delete_task(client: &DaemonClient, task_id: TaskId) -> Result<()> {
    client.delete_task(task_id).await
}

/// IPC command: resolves/analyzes URLs via the daemon LinkGrabber service.
pub async fn analyze_urls(
    client: &DaemonClient,
    urls: Vec<String>,
) -> Result<Vec<AnalyzedUrlItem>> {
    client.analyze_urls(urls).await
}

/// IPC command: retrieves the global speed limit.
pub async fn get_speed_limit(client: &DaemonClient) -> Result<SpeedLimitSetting> {
    client.get_speed_limit().await
}

/// IPC command: updates the global speed limit.
pub async fn set_speed_limit(
    client: &DaemonClient,
    bytes_per_sec: Option<u64>,
) -> Result<SpeedLimitSetting> {
    client.set_speed_limit(bytes_per_sec).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use vortex_core::{DomainEvent, ResolvedFile, TaskState};

    #[test]
    fn daemon_client_trims_trailing_slash() {
        let client = DaemonClient::new("http://127.0.0.1:17890/");
        assert_eq!(client.base_url(), "http://127.0.0.1:17890");
        assert_eq!(DaemonClient::default_local().base_url(), DEFAULT_DAEMON_URL);
    }

    #[test]
    fn task_state_serde_matches_tagged_schema() {
        let states = vec![
            (TaskState::Pending, r#"{"status":"pending"}"#),
            (TaskState::Resolving, r#"{"status":"resolving"}"#),
            (TaskState::Queued, r#"{"status":"queued"}"#),
            (TaskState::Downloading, r#"{"status":"downloading"}"#),
            (TaskState::Paused, r#"{"status":"paused"}"#),
            (TaskState::Verifying, r#"{"status":"verifying"}"#),
            (TaskState::Extracting, r#"{"status":"extracting"}"#),
            (TaskState::Completed, r#"{"status":"completed"}"#),
            (TaskState::Cancelled, r#"{"status":"cancelled"}"#),
            (
                TaskState::Failed {
                    reason: "network timeout".to_string(),
                },
                r#"{"status":"failed","detail":{"reason":"network timeout"}}"#,
            ),
        ];

        for (state, expected_json) in states {
            let serialized = serde_json::to_string(&state).expect("serialize TaskState");
            assert_eq!(serialized, expected_json);
            let roundtrip: TaskState =
                serde_json::from_str(&serialized).expect("deserialize TaskState");
            assert_eq!(roundtrip, state);
        }
    }

    #[test]
    fn domain_event_serde_matches_tagged_schema() {
        let task_id = TaskId::nil();
        let progress = DomainEvent::TaskProgress {
            task_id,
            downloaded_bytes: 1024,
            total_bytes: Some(4096),
            speed_bytes_per_sec: 512,
        };
        let value = serde_json::to_value(&progress).expect("serialize TaskProgress");
        assert_eq!(value["event"], "task_progress");
        assert_eq!(value["payload"]["downloaded_bytes"], 1024);
        assert_eq!(value["payload"]["total_bytes"], 4096);
        assert_eq!(value["payload"]["speed_bytes_per_sec"], 512);

        let decoded: DomainEvent =
            serde_json::from_value(value).expect("deserialize TaskProgress");
        assert_eq!(decoded, progress);

        let state_changed = DomainEvent::TaskStateChanged {
            task_id,
            previous: TaskState::Downloading,
            current: TaskState::Paused,
        };
        let state_value =
            serde_json::to_value(&state_changed).expect("serialize TaskStateChanged");
        assert_eq!(state_value["event"], "task_state_changed");
        assert_eq!(state_value["payload"]["previous"]["status"], "downloading");
        assert_eq!(state_value["payload"]["current"]["status"], "paused");

        let decoded_state: DomainEvent =
            serde_json::from_value(state_value).expect("deserialize TaskStateChanged");
        assert_eq!(decoded_state, state_changed);
    }

    #[test]
    fn analyzed_url_item_and_plugin_result_serde_roundtrip() {
        let direct_url = "https://cdn.example.com/archive.zip"
            .parse()
            .expect("valid url");
        let item = AnalyzedUrlItem {
            url: "https://example.com/file".to_string(),
            result: Some(PluginResult::DirectDownload(ResolvedFile {
                direct_url,
                file_name: Some("archive.zip".to_string()),
                file_size: Some(1_048_576),
                headers: HashMap::new(),
                checksum: None,
                resumable: true,
                max_connections: Some(4),
            })),
            error: None,
        };

        let json = serde_json::to_value(&item).expect("serialize AnalyzedUrlItem");
        assert_eq!(json["result"]["kind"], "direct_download");
        assert_eq!(json["result"]["data"]["file_name"], "archive.zip");
        assert_eq!(json["result"]["data"]["resumable"], true);

        let decoded: AnalyzedUrlItem =
            serde_json::from_value(json).expect("deserialize AnalyzedUrlItem");
        assert_eq!(decoded, item);
    }

    #[test]
    fn speed_limit_extracts_flexible_keys() {
        let primary = serde_json::json!({ "bytes_per_sec": 2_097_152 });
        assert_eq!(
            DaemonClient::extract_speed_limit(&primary).bytes_per_sec,
            Some(2_097_152)
        );

        let alias = serde_json::json!({ "limit_bytes_per_sec": 524_288 });
        assert_eq!(
            DaemonClient::extract_speed_limit(&alias).bytes_per_sec,
            Some(524_288)
        );

        let unlimited = serde_json::json!({ "bytes_per_sec": 0 });
        assert_eq!(
            DaemonClient::extract_speed_limit(&unlimited).bytes_per_sec,
            None
        );
    }
}
