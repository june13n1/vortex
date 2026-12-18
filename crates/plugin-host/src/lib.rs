//! Sandboxed hoster/crawler plugin runtime implementing [`vortex_core::PluginRunner`].
//!
//! Plugins run inside an isolated QuickJS VM with memory limits, execution timeouts,
//! and a strictly minimal Host API (`http_get`, `http_post`, `regex_extract`, `log`).

#![forbid(unsafe_code)]

pub mod host_api;
pub mod router;
pub mod runtime;

use thiserror::Error;
use vortex_core::PluginError;

pub use router::{match_domain, JsPluginHost, MatchRank};
pub use runtime::SandboxConfig;

/// Crate-specific errors for plugin loading and runtime isolation.
#[derive(Debug, Error)]
pub enum PluginHostError {
    #[error(transparent)]
    Core(#[from] PluginError),

    #[error("failed to initialize plugin runtime: {0}")]
    RuntimeInit(String),

    #[error("I/O error loading plugins: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid plugin '{name}': {reason}")]
    InvalidPlugin { name: String, reason: String },
}

impl From<PluginHostError> for PluginError {
    fn from(err: PluginHostError) -> Self {
        match err {
            PluginHostError::Core(core_err) => core_err,
            other => PluginError::ExecutionFailed(other.to_string()),
        }
    }
}
