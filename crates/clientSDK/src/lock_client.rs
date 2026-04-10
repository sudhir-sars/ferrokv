use anyhow::Result;
use tonic::transport::{Channel, Endpoint};

use ferrokv_proto::lock::{
    lock_service_client::LockServiceClient, AcquireRequest, KeepAliveRequest, ReleaseRequest,
};

use crate::retry::{with_retry, RetryPolicy};

#[derive(Debug, Clone)]
pub struct LockLease {
    pub token: String,
    pub expires_at: u64,
}

#[derive(Clone)]
pub struct LockClient {
    channel: Channel,
    policy: RetryPolicy,
}

impl LockClient {
    pub async fn new(addr: String) -> Result<Self> {
        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;
        Ok(Self {
            channel,
            policy: RetryPolicy::default(),
        })
    }

    pub fn with_policy(mut self, policy: RetryPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub async fn acquire(
        &self,
        lock_key: impl Into<String>,
        owner_id: impl Into<String>,
        ttl_ms: u64,
        timeout_ms: u64,
    ) -> Result<Option<LockLease>> {
        let lock_key = lock_key.into();
        let owner_id = owner_id.into();
        let policy = self.policy.clone();
        let channel = self.channel.clone();

        with_retry(&policy, || {
            let lock_key = lock_key.clone();
            let owner_id = owner_id.clone();
            let channel = channel.clone();
            async move {
                let mut c = LockServiceClient::new(channel);
                let resp = c
                    .acquire(AcquireRequest {
                        lock_key,
                        owner_id,
                        ttl_ms,
                        timeout_ms,
                    })
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(if resp.acquired {
                    Some(LockLease {
                        token: resp.token,
                        expires_at: resp.expires_at,
                    })
                } else {
                    None
                })
            }
        })
        .await
    }

    pub async fn try_acquire(
        &self,
        lock_key: impl Into<String>,
        owner_id: impl Into<String>,
        ttl_ms: u64,
    ) -> Result<Option<LockLease>> {
        let lock_key = lock_key.into();
        let owner_id = owner_id.into();
        let policy = self.policy.clone();
        let channel = self.channel.clone();

        with_retry(&policy, || {
            let lock_key = lock_key.clone();
            let owner_id = owner_id.clone();
            let channel = channel.clone();
            async move {
                let mut c = LockServiceClient::new(channel);
                let resp = c
                    .try_acquire(AcquireRequest {
                        lock_key,
                        owner_id,
                        ttl_ms,
                        timeout_ms: 0,
                    })
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(if resp.acquired {
                    Some(LockLease {
                        token: resp.token,
                        expires_at: resp.expires_at,
                    })
                } else {
                    None
                })
            }
        })
        .await
    }

    pub async fn release(
        &self,
        lock_key: impl Into<String>,
        token: impl Into<String>,
    ) -> Result<bool> {
        let lock_key = lock_key.into();
        let token = token.into();
        let policy = self.policy.clone();
        let channel = self.channel.clone();

        with_retry(&policy, || {
            let lock_key = lock_key.clone();
            let token = token.clone();
            let channel = channel.clone();
            async move {
                let mut c = LockServiceClient::new(channel);
                let resp = c
                    .release(ReleaseRequest { lock_key, token })
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(resp.released)
            }
        })
        .await
    }

    pub async fn keep_alive(&self, token: impl Into<String>, ttl_ms: u64) -> Result<Option<u64>> {
        let token = token.into();
        let policy = self.policy.clone();
        let channel = self.channel.clone();

        with_retry(&policy, || {
            let token = token.clone();
            let channel = channel.clone();
            async move {
                let mut c = LockServiceClient::new(channel);
                let resp = c
                    .keep_alive(KeepAliveRequest { token, ttl_ms })
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(if resp.ok { Some(resp.expires_at) } else { None })
            }
        })
        .await
    }
}
