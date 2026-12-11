//! Priority lanes (`high`, `normal`, `low`) and Token-Storm Burst Circuit Breaker
//! to shed low-priority agent traffic when LLM token burn rate spikes.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

use chaski_core::now_ns;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

/// Traffic priority lane for AI Gateway & event-driven agent triggers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriorityLane {
    /// Critical traffic (e.g. HITL approvals, incident response) — never shed by soft/hard storm limits.
    High,
    /// Standard production agent workflows — shed only when `hard_limit_tokens` is exceeded.
    #[default]
    Normal,
    /// Background / batch / speculative agent triggers — shed first when `soft_limit_tokens` is exceeded.
    Low,
}

impl PriorityLane {
    /// Parses a header value (`"high"`, `"normal"`, `"low"`), defaulting to [`Self::Normal`].
    #[must_use]
    pub fn from_header(val: &str) -> Self {
        match val.trim().to_ascii_lowercase().as_str() {
            "high" | "critical" | "p0" => Self::High,
            "low" | "background" | "batch" | "p2" => Self::Low,
            _ => Self::Normal,
        }
    }
}

/// Configuration for [`TokenStormLimiter`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct TokenStormConfig {
    /// Sliding window length in seconds (default `60`).
    pub window_secs: u64,
    /// Token burn threshold above which `Low` priority calls are shed (`0` = disabled).
    pub soft_limit_tokens: u64,
    /// Token burn threshold above which both `Low` and `Normal` calls are shed (`0` = disabled).
    pub hard_limit_tokens: u64,
}

impl Default for TokenStormConfig {
    fn default() -> Self {
        Self {
            window_secs: 60,
            soft_limit_tokens: 0,
            hard_limit_tokens: 0,
        }
    }
}

/// Live telemetry snapshot of the token-storm circuit breaker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenBurnSnapshot {
    /// Active sliding window in seconds.
    pub window_secs: u64,
    /// Tokens burned within the current sliding window.
    pub window_tokens: u64,
    /// Configured soft limit (sheds `Low`).
    pub soft_limit_tokens: u64,
    /// Configured hard limit (sheds `Low` + `Normal`).
    pub hard_limit_tokens: u64,
    /// Total requests shed due to token storms.
    pub shed_total: u64,
    /// Current breaker state (`"normal"`, `"shedding_low"`, `"shedding_normal"`).
    pub state: String,
}

#[derive(Debug)]
struct LimiterState {
    config: TokenStormConfig,
    samples: VecDeque<(i64, u64)>,
    window_sum: u64,
}

/// Sliding-window LLM token burn limiter with priority-lane shedding.
#[derive(Debug)]
pub struct TokenStormLimiter {
    inner: Mutex<LimiterState>,
    shed_total: AtomicU64,
}

impl Default for TokenStormLimiter {
    fn default() -> Self {
        Self::new(TokenStormConfig::default())
    }
}

impl TokenStormLimiter {
    /// Creates a new [`TokenStormLimiter`] with `config`.
    #[must_use]
    pub fn new(config: TokenStormConfig) -> Self {
        Self {
            inner: Mutex::new(LimiterState {
                config,
                samples: VecDeque::new(),
                window_sum: 0,
            }),
            shed_total: AtomicU64::new(0),
        }
    }

    /// Updates limiter thresholds at runtime.
    pub async fn configure(&self, config: TokenStormConfig) {
        let mut st = self.inner.lock().await;
        st.config = config;
        Self::evict_expired(&mut st, now_ns());
    }

    /// Records `tokens` burned at the current timestamp.
    pub async fn record_tokens(&self, tokens: u64) {
        if tokens == 0 {
            return;
        }
        let now = now_ns();
        let mut st = self.inner.lock().await;
        Self::evict_expired(&mut st, now);
        st.samples.push_back((now, tokens));
        st.window_sum = st.window_sum.saturating_add(tokens);
    }

    /// Checks whether a request on `lane` should be admitted or shed under the current burn rate.
    ///
    /// # Errors
    /// Returns a human-readable shedding reason if the request is rejected.
    pub async fn check_admission(&self, lane: PriorityLane) -> Result<(), String> {
        let now = now_ns();
        let mut st = self.inner.lock().await;
        Self::evict_expired(&mut st, now);

        let burned = st.window_sum;
        let cfg = st.config;

        match lane {
            PriorityLane::High => Ok(()),
            PriorityLane::Normal => {
                if cfg.hard_limit_tokens > 0 && burned >= cfg.hard_limit_tokens {
                    self.shed_total.fetch_add(1, Ordering::Relaxed);
                    Err(format!(
                        "token-storm circuit breaker shedding NORMAL priority ({burned}/{} tokens in {}s window)",
                        cfg.hard_limit_tokens, cfg.window_secs
                    ))
                } else {
                    Ok(())
                }
            }
            PriorityLane::Low => {
                let threshold = if cfg.soft_limit_tokens > 0 {
                    cfg.soft_limit_tokens
                } else {
                    cfg.hard_limit_tokens
                };
                if threshold > 0 && burned >= threshold {
                    self.shed_total.fetch_add(1, Ordering::Relaxed);
                    Err(format!(
                        "token-storm circuit breaker shedding LOW priority ({burned}/{threshold} tokens in {}s window)",
                        cfg.window_secs
                    ))
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Returns a live [`TokenBurnSnapshot`].
    pub async fn snapshot(&self) -> TokenBurnSnapshot {
        let now = now_ns();
        let mut st = self.inner.lock().await;
        Self::evict_expired(&mut st, now);
        let burned = st.window_sum;
        let cfg = st.config;
        let state = if cfg.hard_limit_tokens > 0 && burned >= cfg.hard_limit_tokens {
            "shedding_normal"
        } else if cfg.soft_limit_tokens > 0 && burned >= cfg.soft_limit_tokens {
            "shedding_low"
        } else {
            "normal"
        };
        TokenBurnSnapshot {
            window_secs: cfg.window_secs,
            window_tokens: burned,
            soft_limit_tokens: cfg.soft_limit_tokens,
            hard_limit_tokens: cfg.hard_limit_tokens,
            shed_total: self.shed_total.load(Ordering::Relaxed),
            state: state.to_owned(),
        }
    }

    fn evict_expired(st: &mut LimiterState, now: i64) {
        let window_ns = i64::try_from(st.config.window_secs.max(1).saturating_mul(1_000_000_000))
            .unwrap_or(i64::MAX);
        while let Some(&(ts, toks)) = st.samples.front() {
            if now.saturating_sub(ts) > window_ns {
                st.samples.pop_front();
                st.window_sum = st.window_sum.saturating_sub(toks);
            } else {
                break;
            }
        }
    }
}
