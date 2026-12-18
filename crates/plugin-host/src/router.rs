//! Plugin registry, domain/subdomain routing, and [`vortex_core::PluginRunner`] implementation.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use reqwest::Client;
use url::Url;
use vortex_core::{PluginContext, PluginError, PluginMetadata, PluginResult, PluginRunner};

use crate::runtime::{execute_plugin_resolve, inspect_plugin_metadata, SandboxConfig};
use crate::PluginHostError;

#[derive(Debug, Clone)]
struct LoadedPlugin {
    metadata: PluginMetadata,
    source: Arc<str>,
}

/// Priority rank for domain matching (`Exact` > `Subdomain` > `Wildcard`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MatchRank {
    Wildcard = 0,
    Subdomain = 1,
    Exact = 2,
}

/// Matches a normalized domain pattern against a normalized host string.
///
/// Supports:
/// - Exact domain match: `"example.com"` matches `"example.com"`
/// - Subdomain match: `"example.com"` or `"*.example.com"` matches `"dl.example.com"`
/// - Wildcard fallback: `"*"` matches any non-empty host
pub fn match_domain(pattern: &str, host: &str) -> Option<MatchRank> {
    let pattern = pattern.trim().trim_end_matches('.').to_ascii_lowercase();
    let host = host.trim().trim_end_matches('.').to_ascii_lowercase();

    if pattern.is_empty() || host.is_empty() {
        return None;
    }

    if pattern == "*" {
        return Some(MatchRank::Wildcard);
    }

    if let Some(base) = pattern.strip_prefix("*.") {
        if !base.is_empty() && host.ends_with(&format!(".{base}")) {
            return Some(MatchRank::Subdomain);
        }
        return None;
    }

    if host == pattern {
        return Some(MatchRank::Exact);
    }

    if host.ends_with(&format!(".{pattern}")) {
        return Some(MatchRank::Subdomain);
    }

    None
}

/// Sandboxed JavaScript plugin host implementing [`vortex_core::PluginRunner`].
pub struct JsPluginHost {
    plugins: RwLock<Vec<LoadedPlugin>>,
    http_client: Client,
    sandbox_config: SandboxConfig,
}

impl JsPluginHost {
    /// Creates a new [`JsPluginHost`] with default sandbox limits.
    pub fn new() -> Result<Self, PluginHostError> {
        Self::with_config(SandboxConfig::default())
    }

    /// Creates a new [`JsPluginHost`] with custom [`SandboxConfig`].
    pub fn with_config(sandbox_config: SandboxConfig) -> Result<Self, PluginHostError> {
        let http_client = Client::builder()
            .connect_timeout(sandbox_config.http_timeout)
            .timeout(sandbox_config.http_timeout)
            .build()
            .map_err(|err| {
                PluginHostError::RuntimeInit(format!("failed to build HTTP client: {err}"))
            })?;

        Ok(Self {
            plugins: RwLock::new(Vec::new()),
            http_client,
            sandbox_config,
        })
    }

    /// Loads and registers a single JavaScript plugin from an in-memory source string.
    ///
    /// If a plugin with the same `id` is already registered, it is replaced.
    pub async fn load_script(
        &self,
        name: &str,
        source: impl Into<String>,
    ) -> Result<PluginMetadata, PluginHostError> {
        let script_name = name.to_string();
        let source_str = source.into();
        let source_clone = source_str.clone();

        let metadata = tokio::task::spawn_blocking(move || inspect_plugin_metadata(&source_clone))
            .await
            .map_err(|err| PluginHostError::InvalidPlugin {
                name: script_name.clone(),
                reason: format!("metadata inspection task failed: {err}"),
            })?
            .map_err(|err| PluginHostError::InvalidPlugin {
                name: script_name,
                reason: err.to_string(),
            })?;

        let entry = LoadedPlugin {
            metadata: metadata.clone(),
            source: Arc::<str>::from(source_str),
        };

        let mut guard = self.plugins.write().map_err(|_| {
            PluginHostError::RuntimeInit("plugin registry lock poisoned".to_string())
        })?;
        if let Some(existing) = guard
            .iter_mut()
            .find(|plugin| plugin.metadata.id == entry.metadata.id)
        {
            *existing = entry;
        } else {
            guard.push(entry);
        }

        Ok(metadata)
    }

    /// Loads all `*.js` plugin files from `dir` (non-recursively, sorted by filename).
    pub async fn load_dir(
        &self,
        dir: impl AsRef<Path>,
    ) -> Result<Vec<PluginMetadata>, PluginHostError> {
        let dir_path = dir.as_ref();
        let mut entries = tokio::fs::read_dir(dir_path).await?;
        let mut js_files: Vec<PathBuf> = Vec::new();

        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path.is_file()
                && path
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("js"))
            {
                js_files.push(path);
            }
        }

        js_files.sort();

        // One unreadable or invalid plugin must not take the whole daemon down: skip it,
        // log why, and keep loading the rest.
        let mut loaded = Vec::with_capacity(js_files.len());
        for path in js_files {
            let label = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("plugin.js")
                .to_string();
            let source = match tokio::fs::read_to_string(&path).await {
                Ok(source) => source,
                Err(err) => {
                    tracing::warn!(plugin = %label, error = %err, "skipping unreadable plugin");
                    continue;
                }
            };
            match self.load_script(&label, source).await {
                Ok(meta) => loaded.push(meta),
                Err(err) => {
                    tracing::warn!(plugin = %label, error = %err, "skipping invalid plugin");
                }
            }
        }

        Ok(loaded)
    }

    fn find_best_plugin(&self, url: &Url) -> Result<Option<LoadedPlugin>, PluginError> {
        if !matches!(url.scheme(), "http" | "https") {
            return Ok(None);
        }
        let Some(host) = url.host_str() else {
            return Ok(None);
        };

        let guard = self.plugins.read().map_err(|_| {
            PluginError::ExecutionFailed("plugin registry lock poisoned".to_string())
        })?;

        let mut best: Option<(MatchRank, LoadedPlugin)> = None;
        for plugin in guard.iter() {
            for pattern in &plugin.metadata.supported_domains {
                if let Some(rank) = match_domain(pattern, host) {
                    let replace = match &best {
                        None => true,
                        Some((best_rank, _)) => rank > *best_rank,
                    };
                    if replace {
                        best = Some((rank, plugin.clone()));
                    }
                }
            }
        }

        Ok(best.map(|(_, plugin)| plugin))
    }
}

#[async_trait]
impl PluginRunner for JsPluginHost {
    async fn list_plugins(&self) -> Result<Vec<PluginMetadata>, PluginError> {
        let guard = self.plugins.read().map_err(|_| {
            PluginError::ExecutionFailed("plugin registry lock poisoned".to_string())
        })?;
        Ok(guard.iter().map(|p| p.metadata.clone()).collect())
    }

    async fn can_handle(&self, url: &Url) -> Result<Option<String>, PluginError> {
        Ok(self.find_best_plugin(url)?.map(|p| p.metadata.id))
    }

    async fn resolve_url(
        &self,
        url: &Url,
        context: &PluginContext,
    ) -> Result<PluginResult, PluginError> {
        let plugin = self
            .find_best_plugin(url)?
            .ok_or_else(|| PluginError::UnsupportedUrl(url.to_string()))?;

        execute_plugin_resolve(
            plugin.metadata.id,
            plugin.source,
            url.clone(),
            context.clone(),
            self.http_client.clone(),
            self.sandbox_config.clone(),
        )
        .await
    }
}
