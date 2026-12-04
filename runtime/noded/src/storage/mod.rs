//! Embedded storage-native lifecycle engine for `ucloud-noded`.
//!
//! Absorbs the privileged worker storage daemon directly into `ucloud-noded`,
//! eliminating the root Python `ucloud-storage-native.service` process and its
//! Unix-socket JSON-RPC hop while preserving the exact SQLite WAL v4 journal,
//! fencing semantics, S3/OCI snapshot publishers, and `StorageClient` async API.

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
    Sealing,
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
            VolumeState::Sealing => "sealing",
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

    pub fn parse(s: &str) -> Result<Self, StorageError> {
        match s {
            "creating" => Ok(VolumeState::Creating),
            "importing" => Ok(VolumeState::Importing),
            "acquiring" => Ok(VolumeState::Acquiring),
            "mounted" => Ok(VolumeState::Mounted),
            "sealing" => Ok(VolumeState::Sealing),
            "preparing_capture" => Ok(VolumeState::PreparingCapture),
            "capture_prepared" => Ok(VolumeState::CapturePrepared),
            "sealed" => Ok(VolumeState::Sealed),
            "releasing" => Ok(VolumeState::Releasing),
            "released" => Ok(VolumeState::Released),
            "publishing" => Ok(VolumeState::Publishing),
            "published" => Ok(VolumeState::Published),
            "deleting" => Ok(VolumeState::Deleting),
            "deleted" => Ok(VolumeState::Deleted),
            "error" => Ok(VolumeState::Error),
            other => Err(StorageError::Node(format!("unknown storage volume state: {other}"))),
        }
    }

    pub fn charges_capacity(&self) -> bool {
        !matches!(self, VolumeState::Deleted | VolumeState::Importing | VolumeState::Published)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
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
    pub capture_id: String,
    pub sealed_layer_bytes: u64,
    pub sealed_layer_paths: Vec<String>,
    pub cached_layer_paths: Vec<String>,
    pub published_manifest_digest: String,
    pub published_tag: String,
    pub published_repository: String,
    pub published_repo_blob_url: String,
    pub published_backend: String,
    pub published_layers: Vec<PublishedLayer>,
    pub accounting_id: i64,
    pub error: String,
    pub updated_ns: i64,
    pub granted_size: u64,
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

    pub fn to_json_map(&self) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("accounting_id".into(), json!(self.accounting_id));
        m.insert("cached_layer_paths".into(), json!(self.cached_layer_paths));
        if !self.capture_id.is_empty() {
            m.insert("capture_id".into(), json!(self.capture_id));
        }
        m.insert("device_id".into(), match self.device_id {
            Some(id) => json!(id),
            None => Value::Null,
        });
        m.insert("device_owner_id".into(), json!(self.device_owner_id));
        m.insert("device_path".into(), json!(self.device_path));
        m.insert("error".into(), json!(self.error));
        m.insert("granted_size".into(), json!(if self.granted_size == 0 { self.virtual_size } else { self.granted_size }));
        m.insert("local_layer_bytes".into(), json!(self.local_layer_bytes));
        m.insert("mount_path".into(), json!(self.mount_path));
        m.insert("operation_id".into(), json!(self.operation_id));
        m.insert("published_backend".into(), json!(self.published_backend));
        m.insert("published_layers".into(), json!(self.published_layers));
        m.insert("published_manifest_digest".into(), json!(self.published_manifest_digest));
        m.insert("published_repo_blob_url".into(), json!(self.published_repo_blob_url));
        m.insert("published_repository".into(), json!(self.published_repository));
        m.insert("published_tag".into(), json!(self.published_tag));
        m.insert("revision".into(), json!(self.revision));
        m.insert("runtime_dir".into(), json!(self.runtime_dir));
        m.insert("runtime_image_config".into(), json!(self.runtime_image_config));
        m.insert("sandbox_generation".into(), json!(self.sandbox_generation));
        m.insert("sandbox_id".into(), json!(self.sandbox_id));
        m.insert("sealed_layer_bytes".into(), json!(self.sealed_layer_bytes));
        m.insert("sealed_layer_paths".into(), json!(self.sealed_layer_paths));
        m.insert("source_image_config".into(), json!(self.source_image_config));
        m.insert("state".into(), json!(self.state.as_str()));
        m.insert("updated_ns".into(), json!(self.updated_ns));
        m.insert("virtual_size".into(), json!(self.virtual_size));
        m.insert("volume_id".into(), json!(self.volume_id));
        m
    }

    pub fn to_json_value(&self) -> Value {
        Value::Object(self.to_json_map())
    }

    pub fn from_json_str(raw: &str) -> Result<Self, StorageError> {
        let v: Value = serde_json::from_str(raw)
            .map_err(|e| StorageError::Node(format!("invalid journal record json: {e}")))?;
        let Value::Object(obj) = v else {
            return Err(StorageError::Node("journal record is not an object".into()));
        };
        let get_str = |k: &str| -> Result<String, StorageError> {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::to_string)
                .ok_or_else(|| StorageError::Node(format!("journal record missing string {k}")))
        };
        let get_u64 = |k: &str| -> Result<u64, StorageError> {
            obj.get(k)
                .and_then(Value::as_u64)
                .ok_or_else(|| StorageError::Node(format!("journal record missing u64 {k}")))
        };
        let get_i64 = |k: &str| -> Result<i64, StorageError> {
            obj.get(k)
                .and_then(Value::as_i64)
                .ok_or_else(|| StorageError::Node(format!("journal record missing i64 {k}")))
        };
        let virtual_size = get_u64("virtual_size")?;
        let granted_size = obj.get("granted_size").and_then(Value::as_u64).unwrap_or(virtual_size);
        let granted_size = if granted_size == 0 { virtual_size } else { granted_size };
        let local_layer_bytes = obj.get("local_layer_bytes").and_then(Value::as_u64).unwrap_or(0);
        let published_repo_blob_url = get_str("published_repo_blob_url").unwrap_or_default();
        let published_manifest_digest = get_str("published_manifest_digest").unwrap_or_default();
        let published_backend = obj
            .get("published_backend")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| {
                if published_repo_blob_url.starts_with("s3://") {
                    "s3".into()
                } else if !published_manifest_digest.is_empty() {
                    "registry".into()
                } else {
                    String::new()
                }
            });
        let parse_str_list = |k: &str| -> Result<Vec<String>, StorageError> {
            let arr = obj
                .get(k)
                .and_then(Value::as_array)
                .ok_or_else(|| StorageError::Node(format!("journal record missing array {k}")))?;
            arr.iter()
                .map(|x| x.as_str().map(str::to_string).ok_or_else(|| StorageError::Node(format!("invalid {k} entry"))))
                .collect()
        };
        let published_layers: Vec<PublishedLayer> = match obj.get("published_layers") {
            Some(v) => serde_json::from_value(v.clone())
                .map_err(|e| StorageError::Node(format!("invalid published_layers: {e}")))?,
            None => Vec::new(),
        };
        let accounting_id = get_i64("accounting_id")?;
        if accounting_id <= 0 {
            return Err(StorageError::Node("journaled storage volumes require a positive accounting ID".into()));
        }
        Ok(VolumeRecord {
            volume_id: get_str("volume_id")?,
            sandbox_id: get_str("sandbox_id")?,
            sandbox_generation: get_u64("sandbox_generation")?,
            revision: get_i64("revision")?,
            state: VolumeState::parse(&get_str("state")?)?,
            operation_id: get_str("operation_id")?,
            virtual_size,
            runtime_dir: get_str("runtime_dir")?,
            mount_path: get_str("mount_path")?,
            source_image_config: get_str("source_image_config")?,
            device_owner_id: get_str("device_owner_id")?,
            device_id: obj.get("device_id").and_then(Value::as_i64),
            device_path: get_str("device_path")?,
            runtime_image_config: get_str("runtime_image_config")?,
            capture_id: obj.get("capture_id").and_then(Value::as_str).unwrap_or("").to_string(),
            sealed_layer_bytes: get_u64("sealed_layer_bytes")?,
            sealed_layer_paths: parse_str_list("sealed_layer_paths")?,
            cached_layer_paths: parse_str_list("cached_layer_paths")?,
            published_manifest_digest,
            published_tag: get_str("published_tag")?,
            published_repository: get_str("published_repository")?,
            published_repo_blob_url,
            published_backend,
            published_layers,
            accounting_id,
            error: get_str("error")?,
            updated_ns: get_i64("updated_ns")?,
            granted_size,
            local_layer_bytes,
        })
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

    /// `PrepareVolume`: create/mount a writable workspace volume.
    pub async fn prepare_volume(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        virtual_size: u64,
        granted_size: Option<u64>,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.converge_volume(&owner, "prepare", &op, None, Some(virtual_size), None, "", None, granted_size)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `GetVolume`: `Conflict` means the volume does not exist.
    pub async fn get_volume(
        &self,
        volume_id: &str,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let vid = volume_id.to_string();
        self.run_blocking(move |eng| eng.get_volume(&vid).map(|r| r.to_json_map()))
            .await
    }

    /// `GetMetrics`: node-wide storage-native capacity, reservations, and pool counters.
    pub async fn get_metrics(
        &self,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        self.run_blocking(move |eng| eng.metrics()).await
    }

    /// `DeleteVolume`: tear down the workspace volume and release its quota.
    pub async fn delete_volume(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_accounting_id: Option<i64>,
        expected_virtual_size: Option<u64>,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.converge_volume(
                &owner,
                "delete",
                &op,
                None,
                expected_virtual_size,
                expected_accounting_id,
                "",
                None,
                None,
            )
            .map(|r| r.to_json_map())
        })
        .await
    }

    /// `PrepareCapture`: flush/sync the mounted workspace before sealing.
    pub async fn prepare_capture(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.prepare_capture(&owner, &op, expected_revision)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `CommitCapture`: seal the prepared workspace capture into a local layer.
    pub async fn commit_capture(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.commit_capture(&owner, &op, expected_revision)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `AbortCapture`: roll back a prepared capture if checkpointing failed.
    pub async fn abort_capture(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.abort_capture(&owner, &op, expected_revision)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `EnsureReleased`: unmount workspace ublk device and release its active lease.
    pub async fn ensure_released(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.converge_volume(&owner, "release", &op, None, None, None, "", None, None)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `EnsureMounted`: attach and mount a parked workspace volume for resume.
    pub async fn ensure_mounted(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.converge_volume(&owner, "mount", &op, None, None, None, "", None, None)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `EnsurePublished`: push sealed workspace layers to the snapshot store.
    pub async fn ensure_published(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: Option<i64>,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.converge_volume(&owner, "publish", &op, None, None, None, "", expected_revision, None)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `PrepareImport`: stage a published workspace snapshot on this destination node.
    pub async fn prepare_import(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        publication: Value,
        capture_id: Option<&str>,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        let cap = capture_id.unwrap_or("").to_string();
        self.run_blocking(move |eng| {
            eng.converge_volume(&owner, "import", &op, Some(&publication), None, None, &cap, None, None)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `DiscardResume`: detach a mounted resume workspace if restore rolls back.
    pub async fn discard_resume(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        _trace_context: Map<String, Value>,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        let op = operation_id.to_string();
        self.run_blocking(move |eng| {
            eng.converge_volume(&owner, "discard", &op, None, None, None, "", None, None)
                .map(|r| r.to_json_map())
        })
        .await
    }

    /// `GrowVolume`: grow a mounted workspace filesystem online toward its virtual ceiling.
    pub async fn grow_volume(
        &self,
        owner: &VolumeOwner,
        granted_size: u64,
    ) -> Result<Map<String, Value>, StorageError> {
        let owner = owner.clone();
        self.run_blocking(move |eng| eng.grow_volume(&owner, granted_size).map(|r| r.to_json_map()))
            .await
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
    let mut out = Vec::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Object(map) => {
            out.push(b'{');
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_string(key, out);
                out.push(b':');
                write_canonical(&map[key], out);
            }
            out.push(b'}');
        }
        Value::Array(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_canonical(item, out);
            }
            out.push(b']');
        }
        Value::String(text) => write_string(text, out),
        other => out.extend_from_slice(other.to_string().as_bytes()),
    }
}

fn write_string(text: &str, out: &mut Vec<u8>) {
    out.push(b'"');
    for character in text.chars() {
        match character {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            '\u{08}' => out.extend_from_slice(b"\\b"),
            '\u{0c}' => out.extend_from_slice(b"\\f"),
            c if (c as u32) < 0x20 => {
                out.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes());
            }
            c if c.is_ascii() => out.push(c as u8),
            c => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.extend_from_slice(format!("\\u{unit:04x}").as_bytes());
                }
            }
        }
    }
    out.push(b'"');
}
