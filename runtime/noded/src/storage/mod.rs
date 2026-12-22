//! Embedded storage-native lifecycle engine for `ucloud-noded`.
//!
//! Absorbs the privileged worker storage daemon directly into `ucloud-noded`,
//! eliminating the root Python `ucloud-storage-native.service` process and its
//! Unix-socket JSON-RPC hop while preserving the exact SQLite WAL v4 journal,
//! fencing semantics and S3/OCI snapshot publishers.

pub mod compaction;
pub mod engine;
pub mod fake;
pub mod host;
pub mod journal;
pub mod publisher;
pub mod transitions;
pub mod ublk;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod verify;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use self::engine::StorageEngine;
use self::fake::FakeDirectoryStorage;
use self::host::{LinuxHost, StorageHost};
use self::journal::StorageJournal;
use self::publisher::{
    PublishedLayer, PublisherRouter, RegistryPublisherConfig, RegistrySnapshotPublisher,
    S3PublisherConfig, S3SnapshotPublisher, SnapshotPublisher,
};
use self::ublk::{UblkBackend, UblkClient};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// The operation id is mid-flight or waiting on backend release.
    Pending(String),
    Capacity(String),
    /// Includes "volume does not exist" (`GetVolume`) and fencing conflicts.
    Conflict(String),
    /// Internal stale-revision conflict allowing `converge_volume` retry on
    /// concurrent background-publication races; mapped to `Conflict` externally.
    RevisionConflict(String),
    Terminal(String),
    /// Any other failure: host, backend, SQLite, or snapshot store error.
    Node(String),
}

impl StorageError {
    /// Normalize internal `RevisionConflict` to public `Conflict` for external callers.
    pub fn into_public(self) -> Self {
        match self {
            StorageError::RevisionConflict(m) => StorageError::Conflict(m),
            other => other,
        }
    }
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageError::Pending(m) => write!(f, "storage-native pending: {m}"),
            StorageError::Capacity(m) => write!(f, "storage-native capacity: {m}"),
            StorageError::Conflict(m) | StorageError::RevisionConflict(m) => {
                write!(f, "storage-native conflict: {m}")
            }
            StorageError::Terminal(m) => write!(f, "storage-native terminal: {m}"),
            StorageError::Node(m) => write!(f, "storage-native error: {m}"),
        }
    }
}

impl std::error::Error for StorageError {}

/// The owner every lifecycle operation names.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VolumeOwner {
    pub volume_id: String,
    pub sandbox_id: String,
    pub sandbox_generation: u64,
}

impl From<&crate::registry::Registration> for VolumeOwner {
    fn from(reg: &crate::registry::Registration) -> Self {
        Self {
            volume_id: reg.workspace_volume_id(),
            sandbox_id: reg.sandbox_id().into(),
            sandbox_generation: reg.sandbox_generation as u64,
        }
    }
}

/// A desired volume state, with only the inputs needed to reach it.
pub enum VolumeAction {
    Prepare { virtual_size: u64, granted_size: Option<u64> },
    Delete { accounting_id: Option<i64>, virtual_size: Option<u64> },
    Import { publication: Value, capture_id: String },
    Publish { expected_revision: Option<i64> },
    Mount,
    Discard,
    Release,
    // Split workspaces seal before the checkpoint's COMPLETE marker.
    PreparePark,
    CommitPark,
    AbortPark,
}

impl VolumeOwner {
    pub fn to_json_value(&self) -> Value {
        json!({
            "volume_id": self.volume_id,
            "sandbox_id": self.sandbox_id,
            "sandbox_generation": self.sandbox_generation,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeState {
    Creating,
    Importing,
    Acquiring,
    Mounted,
    #[serde(alias = "sealing")] // Older v4 journals.
    PreparingCapture,
    CapturePrepared,
    Sealed,
    Releasing,
    Released,
    Publishing,
    Published,
    Deleting,
    Deleted,
    Error,
}

impl VolumeState {
    pub fn as_str(&self) -> &'static str {
        match self {
            VolumeState::Creating => "creating",
            VolumeState::Importing => "importing",
            VolumeState::Acquiring => "acquiring",
            VolumeState::Mounted => "mounted",
            VolumeState::PreparingCapture => "preparing_capture",
            VolumeState::CapturePrepared => "capture_prepared",
            VolumeState::Sealed => "sealed",
            VolumeState::Releasing => "releasing",
            VolumeState::Released => "released",
            VolumeState::Publishing => "publishing",
            VolumeState::Published => "published",
            VolumeState::Deleting => "deleting",
            VolumeState::Deleted => "deleted",
            VolumeState::Error => "error",
        }
    }

    pub fn charges_capacity(&self) -> bool {
        !matches!(self, VolumeState::Deleted | VolumeState::Importing | VolumeState::Published)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeRecord {
    pub volume_id: String,
    pub sandbox_id: String,
    pub sandbox_generation: u64,
    pub revision: i64,
    pub state: VolumeState,
    pub operation_id: String,
    pub virtual_size: u64,
    pub runtime_dir: String,
    pub mount_path: String,
    pub source_image_config: String,
    pub device_owner_id: String,
    pub device_id: Option<i64>,
    pub device_path: String,
    pub runtime_image_config: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub capture_id: String,
    pub sealed_layer_bytes: u64,
    pub sealed_layer_paths: Vec<String>,
    pub cached_layer_paths: Vec<String>,
    #[serde(default)]
    pub published_manifest_digest: String,
    pub published_tag: String,
    pub published_repository: String,
    #[serde(default)]
    pub published_repo_blob_url: String,
    #[serde(default)]
    pub published_backend: String,
    #[serde(default)]
    pub published_layers: Vec<PublishedLayer>,
    pub accounting_id: i64,
    pub error: String,
    pub updated_ns: i64,
    #[serde(default)]
    pub granted_size: u64,
    #[serde(default)]
    pub local_layer_bytes: u64,
}

impl VolumeRecord {
    pub fn charged_bytes(&self) -> u64 {
        let grant = if self.granted_size == 0 { self.virtual_size } else { self.granted_size };
        grant.saturating_add(self.local_layer_bytes)
    }

    pub fn owner(&self) -> VolumeOwner {
        VolumeOwner {
            volume_id: self.volume_id.clone(),
            sandbox_id: self.sandbox_id.clone(),
            sandbox_generation: self.sandbox_generation,
        }
    }

    pub fn to_json_value(&self) -> Value {
        let mut record = json!(self);
        if self.granted_size == 0 {
            record["granted_size"] = json!(self.virtual_size);
        }
        record
    }

    pub fn from_json_str(raw: &str) -> Result<Self, StorageError> {
        let mut record: Self = serde_json::from_str(raw)
            .map_err(|e| StorageError::Node(format!("invalid journal record json: {e}")))?;
        if record.accounting_id <= 0 {
            return Err(StorageError::Node("journaled storage volumes require a positive accounting ID".into()));
        }
        // Records written before separate grants and publisher selection.
        if record.granted_size == 0 {
            record.granted_size = record.virtual_size;
        }
        if record.published_backend.is_empty() {
            if record.published_repo_blob_url.starts_with("s3://") {
                record.published_backend = "s3".into();
            } else if !record.published_manifest_digest.is_empty() {
                record.published_backend = "registry".into();
            }
        }
        Ok(record)
    }
}

/// Configuration for the embedded storage-native engine inside `ucloud-noded`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EmbeddedStorageConfig {
    /// `"real"` (production Linux ublk + XFS) or `"fake_directory"` (LocalFleet tests).
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(default)]
    pub backend_socket: PathBuf,
    #[serde(default)]
    pub global_config_path: PathBuf,
    pub journal_path: PathBuf,
    pub runtime_root: PathBuf,
    pub mount_root: PathBuf,
    pub hard_capacity_bytes: u64,
    #[serde(default = "default_upper_mode")]
    pub upper_mode: String,
    #[serde(default = "default_max_ops")]
    pub max_concurrent_operations: usize,
    #[serde(default = "default_max_prepares")]
    pub max_concurrent_prepares: usize,
    #[serde(default)]
    pub max_ublk_devices: usize,
    #[serde(default)]
    pub device_pool_enabled: bool,
    #[serde(default)]
    pub device_pool_low_watermark: usize,
    #[serde(default)]
    pub device_pool_high_watermark: usize,
    #[serde(default = "default_backend_timeout")]
    pub backend_timeout_seconds: u64,
    #[serde(default = "default_host_timeout")]
    pub host_timeout_seconds: u64,
    #[serde(default = "default_compaction_max_layers")]
    pub snapshot_compaction_max_layers: usize,
    #[serde(default = "default_compaction_max_delta")]
    pub snapshot_compaction_max_delta_bytes: u64,
    #[serde(default = "default_true")]
    pub local_compaction_enabled: bool,
    #[serde(default = "default_local_cache_bytes")]
    pub published_local_cache_bytes: u64,
    #[serde(default = "default_trim_threshold")]
    pub trim_before_seal_bytes: u64,
    #[serde(default = "default_device_release_wait_ms")]
    pub device_release_wait_ms: u64,
    #[serde(default = "default_device_reclaim_wait_ms")]
    pub device_reclaim_wait_ms: u64,
    #[serde(default)]
    pub publication_stream_root: Option<PathBuf>,
    #[serde(default)]
    pub snapshot: Option<SnapshotBackendConfig>,
    /// Optional fault-injection hold directory for `fake_directory` mode.
    #[serde(default)]
    pub hold_dir: Option<PathBuf>,
    /// Use shared-XFS project-quota directories for fresh workspaces instead of
    /// per-sandbox ublk+XFS mounts (lazily promoted to ublk on S3 capture).
    #[serde(default)]
    pub quota_dir_workspaces: bool,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct SnapshotBackendConfig {
    /// `"s3"`, `"registry"`, or empty (disabled).
    #[serde(default)]
    pub backend: String,
    #[serde(default = "default_max_pubs")]
    pub max_concurrent_publications: usize,
    #[serde(default = "default_snapshot_timeout")]
    pub timeout_seconds: u64,
    // S3 fields
    #[serde(default)]
    pub s3_endpoint_url: String,
    #[serde(default)]
    pub s3_bucket: String,
    #[serde(default)]
    pub s3_prefix: String,
    #[serde(default)]
    pub s3_region: String,
    #[serde(default)]
    pub s3_credential_process: String,
    #[serde(default)]
    pub s3_path_style: bool,
    #[serde(default = "default_s3_upload_chunk_bytes")]
    pub s3_upload_chunk_bytes: usize,
    #[serde(default = "default_s3_upload_concurrency")]
    pub s3_upload_concurrency: usize,
    // Registry fields
    #[serde(default)]
    pub registry_url: String,
    #[serde(default)]
    pub registry_repository: String,
    #[serde(default = "default_registry_upload_chunk_bytes")]
    pub registry_upload_chunk_bytes: usize,
}

fn default_s3_upload_chunk_bytes() -> usize { 64 * 1024 * 1024 }
fn default_s3_upload_concurrency() -> usize { 4 }
fn default_registry_upload_chunk_bytes() -> usize { 8 * 1024 * 1024 }

fn default_mode() -> String { "real".into() }
fn default_upper_mode() -> String { "hybridLogStructured".into() }
fn default_max_ops() -> usize { 8 }
fn default_max_prepares() -> usize { 32 }
fn default_backend_timeout() -> u64 { 120 }
fn default_host_timeout() -> u64 { 120 }
fn default_compaction_max_layers() -> usize { 8 }
fn default_compaction_max_delta() -> u64 { 4 * 1024 * 1024 * 1024 }
fn default_true() -> bool { true }
fn default_local_cache_bytes() -> u64 { 4 * 1024 * 1024 * 1024 }
fn default_trim_threshold() -> u64 { 256 * 1024 * 1024 }
fn default_max_pubs() -> usize { 4 }
fn default_snapshot_timeout() -> u64 { 300 }
fn default_device_release_wait_ms() -> u64 { 500 }
fn default_device_reclaim_wait_ms() -> u64 { 2000 }

impl EmbeddedStorageConfig {
    /// Minimal fake-directory configuration for unit/harness tests rooted under `dir`.
    pub fn fake_in(dir: &std::path::Path) -> Self {
        Self {
            mode: "fake_directory".into(),
            backend_socket: PathBuf::new(),
            global_config_path: dir.join("global.json"),
            journal_path: dir.join("journal/storage.sqlite3"),
            runtime_root: dir.join("runtime"),
            mount_root: dir.join("mounts"),
            hard_capacity_bytes: 64 * 1024 * 1024 * 1024,
            upper_mode: "hybridLogStructured".into(),
            max_concurrent_operations: 8,
            max_concurrent_prepares: 32,
            max_ublk_devices: 0,
            device_pool_enabled: false,
            device_pool_low_watermark: 0,
            device_pool_high_watermark: 0,
            backend_timeout_seconds: 60,
            host_timeout_seconds: 60,
            snapshot_compaction_max_layers: 8,
            snapshot_compaction_max_delta_bytes: 4 * 1024 * 1024 * 1024,
            local_compaction_enabled: false,
            published_local_cache_bytes: 0,
            trim_before_seal_bytes: 0,
            device_release_wait_ms: 0,
            device_reclaim_wait_ms: 0,
            publication_stream_root: None,
            snapshot: None,
            hold_dir: None,
            quota_dir_workspaces: false,
        }
    }
}

fn publisher_runtime_handle() -> Result<tokio::runtime::Handle, StorageError> {
    if let Ok(h) = tokio::runtime::Handle::try_current() {
        return Ok(h);
    }
    static FALLBACK: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    let rt = FALLBACK.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("create storage publisher tokio runtime")
    });
    Ok(rt.handle().clone())
}

fn build_publisher(cfg: &EmbeddedStorageConfig) -> Result<Option<Arc<dyn SnapshotPublisher>>, StorageError> {
    let Some(sc) = &cfg.snapshot else {
        return Ok(None);
    };
    if sc.backend.is_empty() {
        return Ok(None);
    }
    let rt = publisher_runtime_handle()?;
    let stream_root = cfg
        .publication_stream_root
        .clone()
        .unwrap_or_else(|| cfg.runtime_root.join(".snapshot-streams"));
    let timeout = Duration::from_secs(sc.timeout_seconds.max(1));
    let mut verifiers: HashMap<String, Arc<dyn SnapshotPublisher>> = HashMap::new();

    if !sc.s3_endpoint_url.is_empty() && !sc.s3_bucket.is_empty() {
        let s3 = Arc::new(S3SnapshotPublisher::new(
            S3PublisherConfig {
                endpoint: sc.s3_endpoint_url.clone(),
                bucket: sc.s3_bucket.clone(),
                region: sc.s3_region.clone(),
                prefix: sc.s3_prefix.clone(),
                credential_process: sc.s3_credential_process.clone(),
                force_path_style: sc.s3_path_style,
                stream_socket_root: stream_root.clone(),
                upload_chunk_bytes: sc.s3_upload_chunk_bytes.max(5 * 1024 * 1024),
                upload_part_concurrency: sc.s3_upload_concurrency.max(1),
                max_concurrent_publications: sc.max_concurrent_publications,
                compact_after_layers: cfg.snapshot_compaction_max_layers,
                compact_after_bytes: cfg.snapshot_compaction_max_delta_bytes,
                timeout,
            },
            rt.clone(),
        )?) as Arc<dyn SnapshotPublisher>;
        verifiers.insert("s3".into(), s3);
    }
    if !sc.registry_url.is_empty() && !sc.registry_repository.is_empty() {
        let reg = Arc::new(RegistrySnapshotPublisher::new(
            RegistryPublisherConfig {
                registry_url: sc.registry_url.clone(),
                repository: sc.registry_repository.clone(),
                stream_socket_root: stream_root,
                upload_chunk_bytes: sc.registry_upload_chunk_bytes.max(1024 * 1024),
                max_concurrent_publications: sc.max_concurrent_publications,
                compact_after_layers: cfg.snapshot_compaction_max_layers,
                compact_after_bytes: cfg.snapshot_compaction_max_delta_bytes,
                timeout,
            },
            rt,
        )?) as Arc<dyn SnapshotPublisher>;
        verifiers.insert("registry".into(), reg);
    }
    let primary = verifiers
        .get(&sc.backend)
        .cloned()
        .ok_or_else(|| StorageError::Node(format!("snapshot backend '{}' is not properly configured", sc.backend)))?;
    Ok(Some(Arc::new(PublisherRouter::new(primary, verifiers))))
}

/// Async storage facade used by `NodePipeline`, `NodeLifecycle`, `Standalone`, and `Heartbeat`.
///
/// Wraps `Arc<StorageEngine>` directly in-process (zero Unix-socket IPC hop) and runs
/// blocking SQLite/ublk/XFS/S3 operations on tokio's blocking thread pool.
#[derive(Clone)]
pub struct StorageClient {
    engine: Arc<StorageEngine>,
}

impl std::fmt::Debug for StorageClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageClient")
            .field("mode", &self.engine.config.mode)
            .field("runtime_root", &self.engine.config.runtime_root)
            .finish()
    }
}

impl StorageClient {
    /// Open an embedded `StorageClient` from configuration (real Linux ublk+XFS or fake directory).
    pub fn open(config: EmbeddedStorageConfig) -> Result<Self, StorageError> {
        let journal = Arc::new(StorageJournal::open(config.journal_path.clone())?);
        let publisher = build_publisher(&config)?;
        let (backend, host): (Arc<dyn UblkBackend>, Arc<dyn StorageHost>) =
            if config.mode == "fake_directory" {
                let fake = Arc::new(FakeDirectoryStorage::new(
                    config.runtime_root.clone(),
                    config.hold_dir.clone(),
                ));
                (fake.clone(), fake)
            } else {
                let ublk = UblkClient::new(
                    config.backend_socket.clone(),
                    Duration::from_secs(config.backend_timeout_seconds.max(1)),
                )?;
                ublk.wait_ready(Duration::from_secs(30))?;
                let host = LinuxHost::new(Duration::from_secs(config.host_timeout_seconds.max(1)));
                (Arc::new(ublk), Arc::new(host))
            };
        let engine = StorageEngine::new(config, journal, backend, host, publisher)?;
        engine.reconcile()?;
        Ok(Self { engine })
    }

    /// Construct with custom backend/host/publisher (for tests).
    pub fn from_engine(engine: Arc<StorageEngine>) -> Self {
        Self { engine }
    }

    pub fn engine(&self) -> &Arc<StorageEngine> {
        &self.engine
    }

    /// Reconcile journaled volumes and orphan backend devices on startup.
    pub fn reconcile_blocking(&self) -> Result<Map<String, Value>, StorageError> {
        self.engine.reconcile().map_err(StorageError::into_public)
    }

    async fn run_blocking<T, F>(&self, f: F) -> Result<T, StorageError>
    where
        T: Send + 'static,
        F: FnOnce(Arc<StorageEngine>) -> Result<T, StorageError> + Send + 'static,
    {
        let engine = self.engine.clone();
        tokio::task::spawn_blocking(move || f(engine))
            .await
            .map_err(|e| StorageError::Node(format!("storage worker panicked: {e}")))?
            .map_err(StorageError::into_public)
    }

    pub async fn converge(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        action: VolumeAction,
    ) -> Result<VolumeRecord, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| eng.converge_volume(&owner, &op, action)).await
    }

    pub async fn get_volume(&self, volume_id: &str) -> Result<VolumeRecord, StorageError> {
        let vid = volume_id.to_string();
        self.run_blocking(move |eng| eng.get_volume(&vid)).await
    }

    pub async fn get_metrics(&self) -> Result<Map<String, Value>, StorageError> {
        self.run_blocking(move |eng| eng.metrics()).await
    }

    pub async fn grow_volume(&self, owner: &VolumeOwner, granted_size: u64) -> Result<VolumeRecord, StorageError> {
        let owner = owner.clone();
        self.run_blocking(move |eng| eng.grow_volume(&owner, granted_size)).await
    }
}

pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub fn is_safe_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
        && !s.starts_with('.')
        && !s.contains("..")
}

pub fn is_sha256_digest(s: &str) -> bool {
    let Some(hex) = s.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn request_sha256(value: &Value) -> String {
    let sum = Sha256::digest(canonical_json(value));
    let mut out = String::with_capacity(64);
    for b in sum {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn storage_operation_id(owner: &VolumeOwner, operation_id: &str, step: &str) -> String {
    let digest = request_sha256(&json!({
        "operation_id": operation_id,
        "sandbox_generation": owner.sandbox_generation,
        "sandbox_id": owner.sandbox_id,
        "step": step,
        "volume_id": owner.volume_id,
    }));
    format!("storage-{digest}")
}

pub fn device_owner_id(volume_id: &str, revision: i64, operation_id: &str) -> String {
    let digest = request_sha256(&json!({
        "operation_id": operation_id,
        "revision": revision,
        "volume_id": volume_id,
    }));
    format!("device:{digest}")
}

pub fn random_hex32() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let mut seed = Vec::with_capacity(32);
    seed.extend_from_slice(&now_ns().to_le_bytes());
    seed.extend_from_slice(&std::process::id().to_le_bytes());
    seed.extend_from_slice(&COUNTER.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    let sum = Sha256::digest(&seed);
    let mut out = String::with_capacity(32);
    for b in &sum[..16] {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Python's `json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)`.
pub fn canonical_json(value: &Value) -> Vec<u8> {
    crate::pyjson::dumps(value).into_bytes()
}
