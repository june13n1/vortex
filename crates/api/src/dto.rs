use std::collections::HashMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use url::Url;
use vortex_core::{PackageId, PluginResult};

/// Request payload for `POST /api/tasks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddTaskRequest {
    pub url: Url,
    #[serde(default)]
    pub destination_dir: Option<PathBuf>,
    #[serde(default)]
    pub file_name: Option<String>,
    #[serde(default)]
    pub package_id: Option<PackageId>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub priority: Option<i32>,
}

/// Request payload for `POST /api/linkgrabber/analyze`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzeUrlsRequest {
    pub urls: Vec<Url>,
}

/// Single link inspection entry returned by `POST /api/linkgrabber/analyze`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkAnalysisItem {
    pub url: Url,
    pub plugin_id: Option<String>,
    pub result: PluginResult,
}

/// Request/response payload for `GET` and `PUT /api/settings/speed-limit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpeedLimitPayload {
    pub bytes_per_sec: Option<u64>,
}

/// Response payload for `GET /api/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
}

/// Structured error envelope returned for failed HTTP API requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorResponse {
    pub error: String,
    pub code: u16,
}
