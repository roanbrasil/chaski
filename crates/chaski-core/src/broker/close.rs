//! Closing a broker inside a process that keeps running.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chaski_log::LogError;

use super::Broker;
use crate::error::{BrokerError, BrokerResult};

impl Broker {
    /// Flushes the broker, closes its files and returns once its directory can be opened again.
    ///
    /// Dropping the broker is not enough for that: background tasks hold it for a moment while
    /// they write to disk, and until then another open is refused. A process that ends does not
    /// need this. In a cluster, the log stays open until its node is dropped.
    ///
    /// # Errors
    /// Returns storage errors, and an error if the broker is still in use after `wait`. Whoever
    /// uses it can then go on.
    pub async fn close(self: Arc<Self>, wait: Duration) -> BrokerResult<()> {
        self.flush().await?;
        let deadline = Instant::now() + wait;
        let meta = Arc::clone(&self.meta);
        let log = self.raft().is_none().then(|| Arc::clone(&self.log));
        drop(self);
        if let Some(log) = log {
            release(log, deadline).await?;
        }
        release(meta, deadline).await
    }
}

/// Drops `shared` here, as its last owner, so that its files are closed when this returns.
async fn release<T>(mut shared: Arc<T>, deadline: Instant) -> BrokerResult<()> {
    loop {
        shared = match Arc::try_unwrap(shared) {
            Ok(last) => {
                drop(last);
                return Ok(());
            }
            Err(shared) => shared,
        };
        if Instant::now() >= deadline {
            return Err(BrokerError::Log(LogError::Meta(
                "the broker is still in use".into(),
            )));
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
