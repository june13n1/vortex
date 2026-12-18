//! Shared domain models, error contracts, async layer traits, and core download
//! orchestration primitives (event bus, rate limiter, download engine, queue manager)
//! for Vortex.

pub mod downloader;
pub mod error;
pub mod event_bus;
pub mod models;
pub mod queue;
pub mod rate_limiter;
pub mod traits;

#[cfg(test)]
mod tests;

pub use downloader::{DownloadConfig, DownloadControl, DownloadEngine};
pub use error::*;
pub use event_bus::{BroadcastEventBus, BroadcastEventSubscription};
pub use models::*;
pub use queue::{QueueHandle, QueueManager};
pub use rate_limiter::{CompositeRateLimiter, TokenBucketLimiter};
pub use traits::*;
