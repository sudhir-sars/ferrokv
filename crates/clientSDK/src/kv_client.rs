use anyhow::Result;
use tonic::transport::{Channel, Endpoint};

use ferrokv_proto::kv::{
    kv_service_client::KvServiceClient, DeleteRequest, GetRequest, PutRequest,
};

use crate::retry::{with_retry, RetryPolicy};

#[derive(Clone)]
pub struct KvClient {
    channel: Channel,
    policy: RetryPolicy,
}

impl KvClient {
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

    pub async fn get(&self, key: impl Into<Vec<u8>>) -> Result<Option<Vec<u8>>> {
        let key = key.into();
        let policy = self.policy.clone();
        let channel = self.channel.clone();

        with_retry(&policy, || {
            let key = key.clone();
            let channel = channel.clone();
            async move {
                let mut c = KvServiceClient::new(channel);
                let resp = c.get(GetRequest { key }).await?.into_inner();
                Ok::<_, tonic::Status>(if resp.found { Some(resp.value) } else { None })
            }
        })
        .await
    }

    pub async fn put(
        &self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
        ttl_ms: Option<u64>,
    ) -> Result<()> {
        let key = key.into();
        let value = value.into();
        let policy = self.policy.clone();
        let channel = self.channel.clone();

        with_retry(&policy, || {
            let key = key.clone();
            let value = value.clone();
            let channel = channel.clone();
            async move {
                let mut c = KvServiceClient::new(channel);
                c.put(PutRequest {
                    key,
                    value,
                    ttl_ms: ttl_ms.unwrap_or(0),
                })
                .await?
                .into_inner();
                Ok::<_, tonic::Status>(())
            }
        })
        .await
    }

    pub async fn delete(&self, key: impl Into<Vec<u8>>) -> Result<()> {
        let key = key.into();
        let policy = self.policy.clone();
        let channel = self.channel.clone();

        with_retry(&policy, || {
            let key = key.clone();
            let channel = channel.clone();
            async move {
                let mut c = KvServiceClient::new(channel);
                c.delete(DeleteRequest { key }).await?.into_inner();
                Ok::<_, tonic::Status>(())
            }
        })
        .await
    }
}
