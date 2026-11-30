//! Worker half of C3.1 sandbox commit export (`sandboxes/node_commit.py` &
//! `sandboxes/commit_policy.py`).
//!
//! `POST /v1/sandboxes/{id}/commit-export` is idempotent per `operation_id` and
//! doubles as the poll endpoint: 202 while exporting/uploading, 200 once staged
//! or terminally failed.

use std::collections::HashMap;
use std::ffi::CString;
use std::fs::File;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use hyper::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::registry::{is_operation_id, is_sandbox_id};
use crate::registry_client::RegistryHttpClient;

pub const EXPORT_SCHEMA: &str = "ucloud-commit-export-v1";
pub const SCRATCH_SLACK_BYTES: u64 = 64 * 1024 * 1024;
pub const MIN_FREE_BYTES: u64 = 1024 * 1024 * 1024;
const RESULT_RETENTION: Duration = Duration::from_secs(7 * 86_400);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitExportRequest {
    pub operation_id: String,
    pub generation: i64,
    pub image_id: String,
    pub resume: bool,
    pub max_bytes: u64,
}

impl CommitExportRequest {
    pub fn from_value(raw: &Value) -> Result<Self, String> {
        let Some(obj) = raw.as_object() else {
            return Err("invalid commit export request".into());
        };
        if obj.len() != 5 {
            return Err("invalid commit export request".into());
        }
        let op = obj.get("operation_id").and_then(Value::as_str).ok_or("invalid commit export request")?;
        let generation = obj.get("generation").and_then(Value::as_i64).ok_or("invalid commit export request")?;
        let img = obj.get("image_id").and_then(Value::as_str).ok_or("invalid commit export request")?;
        let resume = obj.get("resume").and_then(Value::as_bool).ok_or("invalid commit export request")?;
        let max_bytes = obj.get("max_bytes").and_then(Value::as_u64).ok_or("invalid commit export request")?;
        if !is_operation_id(op) || generation < 1 || !is_sandbox_id(img) || max_bytes == 0 || max_bytes > (1u64 << 40) {
            return Err("invalid commit export request".into());
        }
        Ok(CommitExportRequest {
            operation_id: op.to_string(),
            generation,
            image_id: img.to_string(),
            resume,
            max_bytes,
        })
    }
}

pub fn staging_repository(image_id: &str) -> String {
    let hex: String = Sha256::digest(image_id.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();
    format!("commits/{}", &hex[..32])
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitExport {
    pub schema: String,
    pub sandbox_id: String,
    pub request: CommitExportRequest,
    pub state: String,
    pub was_paused: bool,
    pub identity: Vec<String>,
    pub repository: String,
    #[serde(default)]
    pub blob_digest: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub error_code: String,
}

#[derive(Debug)]
pub struct CommitRefused {
    pub code: &'static str,
    pub detail: String,
    pub status: StatusCode,
    pub retryable: bool,
}

impl CommitRefused {
    pub fn new(code: &'static str, detail: impl Into<String>, status: StatusCode, retryable: bool) -> Self {
        CommitRefused { code, detail: detail.into(), status, retryable }
    }

    pub fn payload(&self) -> Value {
        json!({
            "error": format!("{}: {}", self.code, self.detail),
            "error_code": self.code,
            "retryable": self.retryable,
        })
    }
}

pub type ExportHook = Arc<
    dyn Fn(&str, i64, &Path, bool) -> Result<(bool, Vec<String>, u64), CommitRefused> + Send + Sync,
>;

pub struct CommitExports {
    results_dir: PathBuf,
    staging_dir: PathBuf,
    registry: Option<RegistryHttpClient>,
    min_free_bytes: u64,
    state: Mutex<ExportState>,
}

#[derive(Default)]
struct ExportState {
    active: HashMap<String, u64>,
    reserved: u64,
}

impl CommitExports {
    pub fn open(state_root: &Path, registry: Option<RegistryHttpClient>) -> std::io::Result<Arc<Self>> {
        Self::open_with_min_free(state_root, registry, MIN_FREE_BYTES)
    }

    pub fn open_with_min_free(
        state_root: &Path,
        registry: Option<RegistryHttpClient>,
        min_free_bytes: u64,
    ) -> std::io::Result<Arc<Self>> {
        let results_dir = state_root.join("commit-exports");
        let staging_dir = state_root.join("commit-staging");
        std::fs::create_dir_all(&results_dir)?;
        std::fs::create_dir_all(&staging_dir)?;
        // Clean stale staging files from previous runs.
        if let Ok(entries) = std::fs::read_dir(&staging_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() && !path.is_symlink() {
                    let _ = std::fs::remove_dir_all(&path);
                } else {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        // Prune expired replay cache entries.
        if let Ok(entries) = std::fs::read_dir(&results_dir) {
            let now = SystemTime::now();
            for entry in entries.flatten() {
                if let Ok(meta) = entry.metadata() {
                    if meta.is_file()
                        && meta.modified().ok().and_then(|m| now.duration_since(m).ok()).is_some_and(|age| age > RESULT_RETENTION)
                    {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
        Ok(Arc::new(CommitExports {
            results_dir,
            staging_dir,
            registry,
            min_free_bytes,
            state: Mutex::new(ExportState::default()),
        }))
    }

    fn load(&self, path: &Path) -> Option<CommitExport> {
        let bytes = std::fs::read(path).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    fn save(&self, path: &Path, record: &CommitExport) -> std::io::Result<()> {
        let bytes = serde_json::to_vec(record).map_err(std::io::Error::other)?;
        crate::fsutil::atomic_write(path, &bytes)
    }

    fn reserve(&self, operation: &str, bytes: u64) -> Result<(), CommitRefused> {
        let available = statvfs_available(&self.staging_dir).unwrap_or(0);
        let mut guard = self.state.lock().expect("not poisoned");
        if available.saturating_sub(guard.reserved).saturating_sub(bytes) < self.min_free_bytes {
            return Err(CommitRefused::new(
                "commit_scratch_full",
                "worker commit staging is waiting for disk space",
                StatusCode::SERVICE_UNAVAILABLE,
                true,
            ));
        }
        let prev = guard.active.insert(operation.to_string(), bytes).unwrap_or(0);
        guard.reserved = guard.reserved.saturating_sub(prev).saturating_add(bytes);
        Ok(())
    }

    fn release(&self, operation: &str) {
        let mut guard = self.state.lock().expect("not poisoned");
        if let Some(prev) = guard.active.remove(operation) {
            guard.reserved = guard.reserved.saturating_sub(prev);
        }
    }

    pub fn request(
        self: &Arc<Self>,
        sandbox_id: &str,
        raw: &Value,
        exporter: ExportHook,
    ) -> Result<(StatusCode, Value), CommitRefused> {
        let req = CommitExportRequest::from_value(raw)
            .map_err(|msg| CommitRefused::new("invalid_request", msg, StatusCode::BAD_REQUEST, false))?;
        let record_path = self.results_dir.join(format!("{}.json", req.operation_id));
        let recorded = {
            let mut guard = self.state.lock().expect("not poisoned");
            let existing = self.load(&record_path);
            if let Some(ref rec) = existing {
                if rec.sandbox_id != sandbox_id || rec.request != req {
                    return Err(CommitRefused::new(
                        "commit_conflict",
                        "operation_id is bound to another commit export",
                        StatusCode::CONFLICT,
                        false,
                    ));
                }
            }
            if guard.active.contains_key(&req.operation_id)
                || existing.as_ref().is_some_and(|r| r.state != "exporting")
            {
                return Ok(answer_record(existing.as_ref()));
            }
            if self.registry.is_none() {
                return Err(CommitRefused::new(
                    "commit_export_unavailable",
                    "this worker has no registry for commit staging",
                    StatusCode::SERVICE_UNAVAILABLE,
                    false,
                ));
            }
            guard.active.insert(req.operation_id.clone(), 0);
            existing
        };

        let tar_path = self.staging_dir.join(format!("{}.tar", req.operation_id));
        let export_res = exporter(sandbox_id, req.generation, &tar_path, req.resume);
        let (was_paused, identity, filestore_bytes) = match export_res {
            Ok(tuple) => tuple,
            Err(refused) => {
                let _ = std::fs::remove_file(&tar_path);
                self.release(&req.operation_id);
                return Err(refused);
            }
        };
        if filestore_bytes > req.max_bytes {
            let _ = std::fs::remove_file(&tar_path);
            self.release(&req.operation_id);
            return Err(CommitRefused::new(
                "commit_too_large",
                "the sandbox's filesystem writes exceed max_bytes",
                StatusCode::PAYLOAD_TOO_LARGE,
                false,
            ));
        }
        if let Err(refused) = self.reserve(&req.operation_id, filestore_bytes.saturating_add(SCRATCH_SLACK_BYTES)) {
            let _ = std::fs::remove_file(&tar_path);
            self.release(&req.operation_id);
            return Err(refused);
        }

        let intent = recorded.unwrap_or_else(|| CommitExport {
            schema: EXPORT_SCHEMA.into(),
            sandbox_id: sandbox_id.to_string(),
            request: req.clone(),
            state: "exporting".into(),
            was_paused,
            identity,
            repository: staging_repository(&req.image_id),
            blob_digest: String::new(),
            size: 0,
            error_code: String::new(),
        });
        if let Err(err) = self.save(&record_path, &intent) {
            let _ = std::fs::remove_file(&tar_path);
            self.release(&req.operation_id);
            return Err(CommitRefused::new(
                "commit_export_failed",
                err.to_string(),
                StatusCode::SERVICE_UNAVAILABLE,
                true,
            ));
        }

        let this = self.clone();
        let intent_bg = intent.clone();
        let registry = self.registry.clone().expect("checked above");
        tokio::spawn(async move {
            this.upload_background(registry, intent_bg, record_path, tar_path).await;
        });

        Ok((StatusCode::ACCEPTED, json!({"export": intent})))
    }

    async fn upload_background(
        self: Arc<Self>,
        registry: RegistryHttpClient,
        mut intent: CommitExport,
        record_path: PathBuf,
        tar_path: PathBuf,
    ) {
        let op = intent.request.operation_id.clone();
        let hashed = tokio::task::spawn_blocking({
            let tar = tar_path.clone();
            move || -> std::io::Result<(String, Vec<u8>)> {
                let mut file = File::open(&tar)?;
                let mut data = Vec::new();
                file.read_to_end(&mut data)?;
                let hex: String = Sha256::digest(&data).iter().map(|b| format!("{b:02x}")).collect();
                Ok((format!("sha256:{hex}"), data))
            }
        })
        .await;

        let upload_ok = match hashed {
            Ok(Ok((digest, bytes))) => {
                let size = bytes.len() as u64;
                let res = registry.put_blob(&intent.repository, &digest, Bytes::from(bytes)).await;
                let _ = std::fs::remove_file(&tar_path);
                match res {
                    Ok(()) => {
                        intent.state = "staged".into();
                        intent.blob_digest = digest;
                        intent.size = size;
                        self.save(&record_path, &intent).is_ok()
                    }
                    Err(err) => {
                        eprintln!("ucloud-noded: commit export {op} upload failed: {err}");
                        false
                    }
                }
            }
            _ => {
                let _ = std::fs::remove_file(&tar_path);
                false
            }
        };
        if !upload_ok {
            let _ = std::fs::remove_file(&record_path);
        }
        self.release(&op);
    }
}

fn answer_record(recorded: Option<&CommitExport>) -> (StatusCode, Value) {
    match recorded {
        None => (StatusCode::ACCEPTED, json!({"export": null})),
        Some(rec) => {
            let status = if rec.state == "exporting" {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            (status, json!({"export": rec}))
        }
    }
}

fn statvfs_available(path: &Path) -> std::io::Result<u64> {
    let cpath = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains NUL"))?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut stat) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}
