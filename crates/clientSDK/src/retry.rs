use std::time::Duration;
use anyhow::Result;
use tracing::debug;

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts:  usize,
    pub base_delay_ms: u64,
    pub max_delay_ms:  u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts:  5,
            base_delay_ms: 50,
            max_delay_ms:  2_000,
        }
    }
}

impl RetryPolicy {
    pub fn delay(&self, attempt: usize) -> Duration {
        let ms = (self.base_delay_ms * (1 << attempt.min(10))).min(self.max_delay_ms);
        Duration::from_millis(ms)
    }
}

/// Run an async closure with retry on transient errors.
pub async fn with_retry<F, Fut, T>(
    policy:      &RetryPolicy,
    mut action:  F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, tonic::Status>>,
{
    let mut last_err: Option<tonic::Status> = None;

    for attempt in 0..policy.max_attempts {
        match action().await {
            Ok(v) => return Ok(v),
            Err(status) => {
                debug!("attempt {attempt} failed: {}", status.message());
                last_err = Some(status);
                if attempt + 1 < policy.max_attempts {
                    tokio::time::sleep(policy.delay(attempt)).await;
                }
            }
        }
    }

    Err(anyhow::anyhow!(
        "all {} attempts failed: {}",
        policy.max_attempts,
        last_err.map(|s| s.message().to_string()).unwrap_or_default()
    ))
}
