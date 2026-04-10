use std::sync::Arc;

use tonic::{Request, Response, Status};

use ferrokv_lock::LockManager;
use ferrokv_proto::lock::{
    lock_service_server::LockService, AcquireRequest, AcquireResponse, KeepAliveRequest,
    KeepAliveResponse, ReleaseRequest, ReleaseResponse,
};

pub struct LockServiceImpl {
    pub manager: Arc<LockManager>,
}

#[tonic::async_trait]
impl LockService for LockServiceImpl {
    async fn acquire(
        &self,
        req: Request<AcquireRequest>,
    ) -> Result<Response<AcquireResponse>, Status> {
        let r = req.into_inner();
        match self
            .manager
            .acquire(&r.lock_key, &r.owner_id, r.ttl_ms, r.timeout_ms)
            .await
        {
            Err(e) => Err(Status::internal(e.to_string())),
            Ok(None) => Ok(Response::new(AcquireResponse {
                acquired: false,
                token: String::new(),
                expires_at: 0,
            })),
            Ok(Some(l)) => Ok(Response::new(AcquireResponse {
                acquired: true,
                token: l.token,
                expires_at: l.expires_at,
            })),
        }
    }

    async fn try_acquire(
        &self,
        req: Request<AcquireRequest>,
    ) -> Result<Response<AcquireResponse>, Status> {
        let r = req.into_inner();
        match self
            .manager
            .try_acquire(&r.lock_key, &r.owner_id, r.ttl_ms)
            .await
        {
            Err(e) => Err(Status::internal(e.to_string())),
            Ok(None) => Ok(Response::new(AcquireResponse {
                acquired: false,
                token: String::new(),
                expires_at: 0,
            })),
            Ok(Some(l)) => Ok(Response::new(AcquireResponse {
                acquired: true,
                token: l.token,
                expires_at: l.expires_at,
            })),
        }
    }

    async fn release(
        &self,
        req: Request<ReleaseRequest>,
    ) -> Result<Response<ReleaseResponse>, Status> {
        let r = req.into_inner();
        let released = self
            .manager
            .release(&r.lock_key, &r.token)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(ReleaseResponse { released }))
    }

    async fn keep_alive(
        &self,
        req: Request<KeepAliveRequest>,
    ) -> Result<Response<KeepAliveResponse>, Status> {
        let r = req.into_inner();
        match self.manager.keep_alive(&r.token, r.ttl_ms).await {
            Err(e) => Err(Status::internal(e.to_string())),
            Ok(None) => Ok(Response::new(KeepAliveResponse {
                ok: false,
                expires_at: 0,
            })),
            Ok(Some(expires)) => Ok(Response::new(KeepAliveResponse {
                ok: true,
                expires_at: expires,
            })),
        }
    }
}
