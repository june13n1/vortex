use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

const MAX_SLEEP_SLICE: Duration = Duration::from_millis(50);

#[derive(Debug)]
struct BucketState {
    limit_bytes_per_sec: Option<u64>,
    tokens: f64,
    last_refill: Instant,
}

/// Async token-bucket rate limiter supporting dynamic runtime throughput updates.
///
/// The internal `tokio::sync::Mutex` is held only for short synchronous token
/// arithmetic and is **never** held across `.await` points.
#[derive(Debug)]
pub struct TokenBucketLimiter {
    state: Mutex<BucketState>,
}

impl TokenBucketLimiter {
    /// Creates a new [`TokenBucketLimiter`].
    ///
    /// `None` disables rate limiting (unlimited throughput). `Some(0)` is
    /// safely clamped to `Some(1)` byte/sec to prevent division-by-zero or busy-waiting.
    pub fn new(bytes_per_sec: Option<u64>) -> Self {
        let normalized = bytes_per_sec.map(|v| v.max(1));
        Self {
            state: Mutex::new(BucketState {
                limit_bytes_per_sec: normalized,
                tokens: 0.0,
                last_refill: Instant::now(),
            }),
        }
    }

    /// Creates an unlimited rate limiter.
    pub fn unlimited() -> Self {
        Self::new(None)
    }

    /// Dynamically updates the rate limit in bytes per second (`None` = unlimited).
    ///
    /// `Some(0)` is safely clamped to `Some(1)` byte/sec.
    pub async fn set_limit(&self, bytes_per_sec: Option<u64>) {
        let normalized = bytes_per_sec.map(|v| v.max(1));
        let mut state = self.state.lock().await;
        let now = Instant::now();
        if let Some(prev_rate) = state.limit_bytes_per_sec {
            let elapsed = now.duration_since(state.last_refill).as_secs_f64();
            let prev_max = prev_rate as f64;
            state.tokens = (state.tokens + elapsed * prev_max).min(prev_max);
        }
        state.last_refill = now;
        state.limit_bytes_per_sec = normalized;
        if let Some(new_rate) = normalized {
            state.tokens = state.tokens.min(new_rate as f64);
        } else {
            state.tokens = 0.0;
        }
    }

    /// Returns the currently configured limit in bytes per second, or `None` if unlimited.
    pub async fn limit(&self) -> Option<u64> {
        let state = self.state.lock().await;
        state.limit_bytes_per_sec
    }

    /// Waits until `bytes` tokens are available and consumes them.
    ///
    /// Returns immediately when the limit is `None` or `bytes == 0`.
    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }

        let mut remaining = bytes as f64;
        while remaining > 0.0 {
            let wait_duration = {
                let mut state = self.state.lock().await;
                let Some(rate) = state.limit_bytes_per_sec else {
                    return;
                };

                let rate_f64 = rate.max(1) as f64;
                let now = Instant::now();
                let elapsed = now.duration_since(state.last_refill).as_secs_f64();
                state.last_refill = now;
                // Cap accumulated burst at 1 second of the configured rate.
                state.tokens = (state.tokens + elapsed * rate_f64).min(rate_f64);

                if state.tokens >= remaining {
                    state.tokens -= remaining;
                    remaining = 0.0;
                    None
                } else {
                    if state.tokens > 0.0 {
                        remaining -= state.tokens;
                        state.tokens = 0.0;
                    }
                    let needed = remaining.min(rate_f64);
                    let wait = Duration::from_secs_f64(needed / rate_f64)
                        .min(MAX_SLEEP_SLICE)
                        .max(Duration::from_millis(1));
                    Some(wait)
                }
            };

            if let Some(duration) = wait_duration {
                tokio::time::sleep(duration).await;
            }
        }
    }
}

/// Combines a shared global rate limiter with an optional per-task rate limiter.
#[derive(Debug, Clone)]
pub struct CompositeRateLimiter {
    global: Arc<TokenBucketLimiter>,
    task: Option<Arc<TokenBucketLimiter>>,
}

impl CompositeRateLimiter {
    /// Creates a new [`CompositeRateLimiter`].
    pub fn new(global: Arc<TokenBucketLimiter>, task: Option<Arc<TokenBucketLimiter>>) -> Self {
        Self { global, task }
    }

    /// Returns a reference to the global [`TokenBucketLimiter`].
    pub fn global(&self) -> &Arc<TokenBucketLimiter> {
        &self.global
    }

    /// Returns a reference to the optional per-task [`TokenBucketLimiter`].
    pub fn task(&self) -> Option<&Arc<TokenBucketLimiter>> {
        self.task.as_ref()
    }

    /// Acquires `bytes` tokens from both the global and (if present) per-task limiters.
    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        if let Some(task) = &self.task {
            tokio::join!(self.global.acquire(bytes), task.acquire(bytes));
        } else {
            self.global.acquire(bytes).await;
        }
    }
}
