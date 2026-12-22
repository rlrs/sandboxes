//! Managed job admission uses the same owners and refusals as the service.

use std::sync::Arc;

use super::Owner;
use super::service::{AdmissionService, BoxFuture, Refusal};

pub trait AdmissionPort: Send + Sync {
    fn launch(self: Arc<Self>, owner: Owner, job: String, digest: String) -> BoxFuture<Result<String, Refusal>>;
    fn bind(self: Arc<Self>, owner: Owner, job: String, digest: String) -> BoxFuture<Result<(), Refusal>>;
    fn terminal(self: Arc<Self>, owner: Owner, job: String) -> BoxFuture<Result<(), Refusal>>;
}

impl AdmissionPort for AdmissionService {
    fn launch(self: Arc<Self>, owner: Owner, job: String, digest: String) -> BoxFuture<Result<String, Refusal>> {
        Box::pin(async move { AdmissionService::launch(&self, &owner, &job, &digest).await })
    }

    fn bind(self: Arc<Self>, owner: Owner, job: String, digest: String) -> BoxFuture<Result<(), Refusal>> {
        Box::pin(async move { AdmissionService::bind(&self, &owner, &job, &digest).await.map(drop) })
    }

    fn terminal(self: Arc<Self>, owner: Owner, job: String) -> BoxFuture<Result<(), Refusal>> {
        Box::pin(async move { AdmissionService::terminal(&self, &owner, &job).await.map(drop) })
    }
}
