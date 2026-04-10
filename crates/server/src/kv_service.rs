use std::sync::Arc;
use std::time::Instant;

use tonic::{Request, Response, Status};

use ferrokv_proto::kv::{
    kv_service_server::KvService,
    DeleteRequest, DeleteResponse,
    GetRequest,    GetResponse,
    PutRequest,    PutResponse,
};
use ferrokv_storage::StorageEngine;

use crate::metrics;

pub struct KvServiceImpl<S: StorageEngine> {
    pub storage: Arc<S>,
}

#[tonic::async_trait]
impl<S: StorageEngine> KvService for KvServiceImpl<S> {
    async fn get(&self, req: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let start = Instant::now();
        let r     = req.into_inner();

        let value = self.storage.get(&r.key).await
            .map_err(|e| Status::internal(e.to_string()))?;

        let reply = GetResponse {
            value: value.clone().unwrap_or_default(),
            found: value.is_some(),
        };

        metrics::record_request("get", "ok");
        metrics::observe_latency("get", start.elapsed().as_secs_f64());
        Ok(Response::new(reply))
    }

    async fn put(&self, req: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let start = Instant::now();
        let r     = req.into_inner();

        self.storage.put(
            r.key,
            r.value,
            if r.ttl_ms > 0 { Some(r.ttl_ms) } else { None },
        ).await.map_err(|e| Status::internal(e.to_string()))?;

        metrics::record_request("put", "ok");
        metrics::observe_latency("put", start.elapsed().as_secs_f64());
        Ok(Response::new(PutResponse {}))
    }

    async fn delete(&self, req: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        let start = Instant::now();
        let r     = req.into_inner();

        self.storage.delete(r.key).await
            .map_err(|e| Status::internal(e.to_string()))?;

        metrics::record_request("delete", "ok");
        metrics::observe_latency("delete", start.elapsed().as_secs_f64());
        Ok(Response::new(DeleteResponse {}))
    }
}
