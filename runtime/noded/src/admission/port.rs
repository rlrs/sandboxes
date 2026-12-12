//! In-process callers of managed growth admission (job start launch/bind and
//! terminal observation).

use std::sync::Arc;

use super::service::{AdmissionService, BoxFuture, Refusal};

const MANAGED_PRIMARY_OWNED: &str = "sandbox generation already owns another primary process";

#[derive(Debug, PartialEq, Eq)]
pub enum LaunchError {
    StartupBusy(String),
    PrimaryOwned { message: String, job_id: String },
    Forward(&'static str),
}

#[derive(Debug, PartialEq, Eq)]
pub enum BindError {
    PrimaryOwned { message: String, job_id: String },
    Failed(String),
}

pub trait AdmissionPort: Send + Sync {
    fn launch(&self, sandbox_id: &str, generation: u64, job_id: &str, launch_sha256: &str) -> BoxFuture<Result<String, LaunchError>>;
    fn bind(&self, sandbox_id: &str, generation: u64, job_id: &str, launch_sha256: &str) -> BoxFuture<Result<(), BindError>>;
    fn terminal(&self, sandbox_id: &str, generation: u64, job_id: &str) -> BoxFuture<Result<(), String>>;
}

/// noded's in-process admission service.
#[derive(Clone)]
pub struct LocalAdmission {
    service: Arc<AdmissionService>,
}

impl LocalAdmission {
    pub fn new(service: Arc<AdmissionService>) -> LocalAdmission {
        LocalAdmission { service }
    }
}

impl AdmissionPort for LocalAdmission {
    fn launch(&self, sandbox_id: &str, generation: u64, job_id: &str, launch_sha256: &str) -> BoxFuture<Result<String, LaunchError>> {
        let service = self.service.clone();
        let (owner, job_id, launch_sha256) = ((sandbox_id.to_string(), generation), job_id.to_string(), launch_sha256.to_string());
        Box::pin(async move {
            match service.launch(&owner, &job_id, &launch_sha256).await {
                Ok(job_id) => Ok(job_id),
                Err(Refusal::Busy(message) | Refusal::Capacity(message)) => Err(LaunchError::StartupBusy(message)),
                Err(Refusal::PrimaryOwned(job_id)) => Err(LaunchError::PrimaryOwned { message: MANAGED_PRIMARY_OWNED.into(), job_id }),
                Err(_) => Err(LaunchError::Forward("launch declined")),
            }
        })
    }

    fn bind(&self, sandbox_id: &str, generation: u64, job_id: &str, launch_sha256: &str) -> BoxFuture<Result<(), BindError>> {
        let service = self.service.clone();
        let (owner, job_id, launch_sha256) = ((sandbox_id.to_string(), generation), job_id.to_string(), launch_sha256.to_string());
        Box::pin(async move {
            match service.bind(&owner, &job_id, &launch_sha256).await {
                Ok(_) => Ok(()),
                Err(Refusal::PrimaryOwned(job_id)) => Err(BindError::PrimaryOwned { message: MANAGED_PRIMARY_OWNED.into(), job_id }),
                Err(refusal) => Err(BindError::Failed(refusal.message())),
            }
        })
    }

    fn terminal(&self, sandbox_id: &str, generation: u64, job_id: &str) -> BoxFuture<Result<(), String>> {
        let service = self.service.clone();
        let (owner, job_id) = ((sandbox_id.to_string(), generation), job_id.to_string());
        Box::pin(async move { service.terminal(&owner, &job_id).await.map(|_| ()).map_err(|refusal| refusal.message()) })
    }
}
