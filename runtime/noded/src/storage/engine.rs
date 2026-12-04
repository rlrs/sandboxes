//! Core embedded storage-native lifecycle state machine (`StorageEngine`).
//!
//! Replaces `StorageNativeNodeService` + `_StorageNativeUnixServer` admission
//! control from `sandboxes/storage_native_daemon.py`. Runs in-process inside
//! `ucloud-noded` with zero IPC serialization overhead between node lifecycle
//! and storage operations.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};

use super::compaction::{LocalCheckpointCompactor, PublishedLocalCache, local_layer_data_bytes};
use super::host::StorageHost;
use super::journal::{ReserveOutcome, StorageJournal};
use super::publisher::{PublishedLayer, SnapshotPublication, SnapshotPublisher};
use super::ublk::{UblkBackend, UblkDevice, UblkDeviceOwner};
use super::{
    EmbeddedStorageConfig, StorageError, VolumeOwner, VolumeRecord, VolumeState, canonical_json,
    device_owner_id, is_safe_id, now_ns, request_sha256, storage_operation_id,
};

pub const MIN_WORKSPACE_GRANT_BYTES: u64 = 512 * 1024 * 1024;
const CONVERGE_REVISION_ATTEMPTS: usize = 3;

struct AdmissionState {
    active: u64,
    waiting: u64,
    admissions: u64,
    wait_ms_total: u64,
    wait_ms_max: u64,
}

/// Bounded concurrency semaphore with wait/active/max metrics matching Python's `_AdmissionClass`.
pub struct AdmissionClass {
    name: &'static str,
    plural: &'static str,
    limit: u64,
    mu: Mutex<AdmissionState>,
    cv: Condvar,
}

pub struct AdmissionGuard<'a> {
    class: &'a AdmissionClass,
}

impl Drop for AdmissionGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.class.mu.lock().unwrap();
        st.active = st.active.saturating_sub(1);
        self.class.cv.notify_one();
    }
}

impl AdmissionClass {
    pub fn new(name: &'static str, plural: &'static str, limit: usize) -> Self {
        Self {
            name,
            plural,
            limit: (limit.max(1)) as u64,
            mu: Mutex::new(AdmissionState {
                active: 0,
                waiting: 0,
                admissions: 0,
                wait_ms_total: 0,
                wait_ms_max: 0,
            }),
            cv: Condvar::new(),
        }
    }

    pub fn acquire(&self) -> AdmissionGuard<'_> {
        let started = Instant::now();
        let mut st = self.mu.lock().unwrap();
        st.waiting += 1;
        while st.active >= self.limit {
            st = self.cv.wait(st).unwrap();
        }
        st.waiting -= 1;
        st.active += 1;
        st.admissions += 1;
        let wait_ms = started.elapsed().as_millis() as u64;
        st.wait_ms_total = st.wait_ms_total.saturating_add(wait_ms);
        st.wait_ms_max = st.wait_ms_max.max(wait_ms);
        AdmissionGuard { class: self }
    }

    pub fn metrics(&self) -> Map<String, Value> {
        let st = self.mu.lock().unwrap();
        let mut m = Map::new();
        m.insert(format!("active_{}", self.plural), Value::from(st.active));
        m.insert(format!("waiting_{}", self.plural), Value::from(st.waiting));
        m.insert(format!("max_concurrent_{}", self.plural), Value::from(self.limit));
        m.insert(format!("{}_admissions", self.name), Value::from(st.admissions));
        m.insert(format!("{}_queue_wait_ms_total", self.name), Value::from(st.wait_ms_total));
        m.insert(format!("{}_queue_wait_ms_max", self.name), Value::from(st.wait_ms_max));
        m
    }
}

#[derive(Default)]
struct PoolMetrics {
    acquires: u64,
    reused_acquires: u64,
    new_acquires: u64,
    releases: u64,
    discards: u64,
    released_device_ids: HashSet<i64>,
}

struct DeviceSlotGuard<'a> {
    guard: &'a Mutex<usize>,
    pending: bool,
}

impl Drop for DeviceSlotGuard<'_> {
    fn drop(&mut self) {
        if self.pending {
            let mut count = self.guard.lock().unwrap();
            *count = count.saturating_sub(1);
            self.pending = false;
        }
    }
}

#[derive(Debug)]
struct BackendReleasePending(String);

pub struct StorageEngine {
    pub config: EmbeddedStorageConfig,
    pub journal: Arc<StorageJournal>,
    pub backend: Arc<dyn UblkBackend>,
    pub host: Arc<dyn StorageHost>,
    pub publisher: Option<Arc<dyn SnapshotPublisher>>,
    local_cache: Arc<PublishedLocalCache>,
    compactor: Option<Arc<LocalCheckpointCompactor>>,
    ops_gate: RwLock<()>,
    lifecycle_admission: AdmissionClass,
    prepare_admission: AdmissionClass,
    device_slot_guard: Mutex<usize>,
    retirement_lock: Mutex<()>,
    pool_metrics: Mutex<PoolMetrics>,
}

impl StorageEngine {
    pub fn new(
        config: EmbeddedStorageConfig,
        journal: Arc<StorageJournal>,
        backend: Arc<dyn UblkBackend>,
        host: Arc<dyn StorageHost>,
        publisher: Option<Arc<dyn SnapshotPublisher>>,
    ) -> Result<Arc<Self>, StorageError> {
        ensure_roots(&config.runtime_root, &config.mount_root)?;
        let cache_root = config.runtime_root.join(".published-local-cache");
        let local_cache = Arc::new(PublishedLocalCache::open(
            cache_root,
            config.published_local_cache_bytes,
        ));
        let engine = Arc::new(Self {
            lifecycle_admission: AdmissionClass::new("lifecycle", "operations", config.max_concurrent_operations),
            prepare_admission: AdmissionClass::new("prepare", "prepares", config.max_concurrent_prepares),
            config: config.clone(),
            journal: journal.clone(),
            backend: backend.clone(),
            host,
            publisher,
            local_cache,
            compactor: None,
            ops_gate: RwLock::new(()),
            device_slot_guard: Mutex::new(0),
            retirement_lock: Mutex::new(()),
            pool_metrics: Mutex::new(PoolMetrics::default()),
        });
        let compactor = if config.local_compaction_enabled && backend.supports_compacted_export() {
            let j = journal.clone();
            let eng_weak = Arc::downgrade(&engine);
            Some(LocalCheckpointCompactor::new(
                config.runtime_root.clone(),
                config.global_config_path.clone(),
                backend,
                Arc::new(move |vol_id| j.load(vol_id)),
                Arc::new(move |paths| {
                    if let Some(eng) = eng_weak.upgrade() {
                        eng.remove_local_layers(paths);
                    }
                }),
                config.snapshot_compaction_max_layers.max(2),
                config.snapshot_compaction_max_delta_bytes,
                Duration::from_secs(config.backend_timeout_seconds.max(1)),
            ))
        } else {
            None
        };
        // SAFETY: We just created `engine` and have the only strong reference (plus weak inside compactor).
        let mut eng = engine;
        if let Some(inner) = Arc::get_mut(&mut eng) {
            inner.compactor = compactor;
        }
        Ok(eng)
    }

    pub fn metrics(&self) -> Result<Map<String, Value>, StorageError> {
        let _ = self.reap_retired_devices(None, None);
        self.local_cache.maintain();
        let (records, volume_count) = self.journal.metrics_inventory()?;
        let mut reserved: u64 = records
            .iter()
            .filter(|r| r.state.charges_capacity())
            .map(|r| r.charged_bytes())
            .fold(0u64, u64::saturating_add);
        let retired = self.journal.retired_devices()?;
        let retired_bytes: u64 = retired.iter().map(|r| r.virtual_size).fold(0u64, u64::saturating_add);
        reserved = reserved.saturating_add(retired_bytes);

        let mut cache_bytes: u64 = 0;
        let mut cache_inodes: HashSet<(u64, u64)> = HashSet::new();
        for path in self
            .local_cache
            .paths()
            .into_iter()
            .chain(records.iter().flat_map(|r| r.cached_layer_paths.iter().map(PathBuf::from)))
        {
            if let Ok(info) = fs::metadata(&path) {
                if cache_inodes.insert((info.dev(), info.ino())) {
                    cache_bytes = cache_bytes.saturating_add(info.len().min(info.blocks().saturating_mul(512)));
                }
            }
        }

        let live_device_ids = self.host.ublk_device_ids();
        let active_device_ids: HashSet<i64> = self
            .backend_ownership()
            .unwrap_or_default()
            .values()
            .map(|o| o.device_id)
            .collect();
        let idle_device_ids = live_device_ids.difference(&active_device_ids).count();
        let active_live = active_device_ids.intersection(&live_device_ids).count();

        let mut out = self.journal.batch_metrics();
        out.insert("retired_devices".into(), Value::from(retired.len() as u64));
        out.insert("retired_reserved_bytes".into(), Value::from(retired_bytes));
        out.insert("cache_bytes".into(), Value::from(cache_bytes));
        out.insert("device_pool_enabled".into(), Value::from(self.config.device_pool_enabled));
        out.insert("device_pool_low_watermark".into(), Value::from(self.config.device_pool_low_watermark as u64));
        out.insert("device_pool_high_watermark".into(), Value::from(self.config.device_pool_high_watermark as u64));
        out.insert("device_pool_idle_devices".into(), Value::from(idle_device_ids as u64));
        out.insert("ublk_active_devices".into(), Value::from(active_live as u64));
        out.insert("ublk_live_devices".into(), Value::from(live_device_ids.len() as u64));
        out.insert("ublk_max_devices".into(), Value::from(self.config.max_ublk_devices as u64));
        out.insert(
            "error_volumes".into(),
            Value::from(records.iter().filter(|r| r.state == VolumeState::Error).count() as u64),
        );
        out.insert("hard_capacity_bytes".into(), Value::from(self.config.hard_capacity_bytes));
        out.insert("hard_reserved_bytes".into(), Value::from(reserved));
        out.insert(
            "published_volumes".into(),
            Value::from(records.iter().filter(|r| r.state == VolumeState::Published).count() as u64),
        );
        out.insert("volume_count".into(), Value::from(volume_count));

        if let Some(pub_impl) = &self.publisher {
            out.extend(pub_impl.metrics());
        }
        {
            let pm = self.pool_metrics.lock().unwrap();
            out.insert("device_pool_acquires".into(), Value::from(pm.acquires));
            out.insert("device_pool_reused_acquires".into(), Value::from(pm.reused_acquires));
            out.insert("device_pool_new_acquires".into(), Value::from(pm.new_acquires));
            out.insert("device_pool_releases".into(), Value::from(pm.releases));
            out.insert("device_pool_discards".into(), Value::from(pm.discards));
        }
        if let Some(comp) = &self.compactor {
            out.extend(comp.metrics());
        }
        out.extend(self.local_cache.metrics());
        out.extend(self.lifecycle_admission.metrics());
        out.extend(self.prepare_admission.metrics());
        Ok(out)
    }

    pub fn get_volume(&self, volume_id: &str) -> Result<VolumeRecord, StorageError> {
        if !is_safe_id(volume_id) {
            return Err(StorageError::Conflict("volume_id is invalid".into()));
        }
        self.journal
            .load(volume_id)?
            .ok_or_else(|| StorageError::Conflict("storage-native volume does not exist".into()))
    }

    pub fn create_volume(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        virtual_size: u64,
        granted_size: Option<u64>,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.create_volume_locked(owner, operation_id, virtual_size, granted_size)
    }

    fn create_volume_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        virtual_size: u64,
        granted_size: Option<u64>,
    ) -> Result<VolumeRecord, StorageError> {
        if virtual_size == 0 {
            return Err(StorageError::Conflict("virtual_size must be positive".into()));
        }
        let mut req = Map::new();
        req.insert("kind".into(), json!("CreateVolume"));
        req.insert("operation_id".into(), json!(operation_id));
        req.insert("sandbox_generation".into(), json!(owner.sandbox_generation));
        req.insert("sandbox_id".into(), json!(owner.sandbox_id));
        req.insert("virtual_size".into(), json!(virtual_size));
        req.insert("volume_id".into(), json!(owner.volume_id));

        let eff_grant = match granted_size {
            Some(g) if g < virtual_size => {
                if g < MIN_WORKSPACE_GRANT_BYTES || g % (1024 * 1024) != 0 {
                    return Err(StorageError::Conflict(
                        "workspace grant must be whole MiB of at least 512 MiB".into(),
                    ));
                }
                req.insert("granted_size".into(), json!(g));
                g
            }
            _ => virtual_size,
        };

        let volume_root = self.volume_root(&owner.volume_id)?;
        let initial = VolumeRecord {
            volume_id: owner.volume_id.clone(),
            sandbox_id: owner.sandbox_id.clone(),
            sandbox_generation: owner.sandbox_generation,
            revision: 1,
            state: VolumeState::Creating,
            operation_id: operation_id.to_string(),
            virtual_size,
            runtime_dir: volume_root.join("runtime").to_string_lossy().into_owned(),
            mount_path: self.config.mount_root.join(&owner.volume_id).to_string_lossy().into_owned(),
            source_image_config: volume_root.join("source.json").to_string_lossy().into_owned(),
            device_owner_id: device_owner_id(&owner.volume_id, 1, operation_id),
            device_id: None,
            device_path: String::new(),
            runtime_image_config: String::new(),
            capture_id: String::new(),
            sealed_layer_bytes: 0,
            sealed_layer_paths: Vec::new(),
            cached_layer_paths: Vec::new(),
            published_manifest_digest: String::new(),
            published_tag: String::new(),
            published_repository: String::new(),
            published_repo_blob_url: String::new(),
            published_backend: String::new(),
            published_layers: Vec::new(),
            accounting_id: 0,
            error: String::new(),
            updated_ns: now_ns(),
            granted_size: eff_grant,
            local_layer_bytes: 0,
        };

        let existing = self.journal.load(&owner.volume_id)?;
        let mut slot = if existing.is_none() {
            self.acquire_device_slot()?
        } else {
            None
        };

        let mut record = match self.journal.reserve_create(
            Value::Object(req),
            initial,
            self.config.hard_capacity_bytes,
        )? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        let work = (|| -> Result<VolumeRecord, StorageError> {
            mkdir_700_new(&volume_root)?;
            let runtime_dir = PathBuf::from(&record.runtime_dir);
            let mount_path = PathBuf::from(&record.mount_path);
            mkdir_700_new(&mount_path)?;
            let source = PathBuf::from(&record.source_image_config);
            write_runtime_source_config(&source, &json!({"lowers": [], "resultFile": "", "upper": {}}))?;
            let device = self.acquire_runtime_device(
                &source,
                &runtime_dir,
                virtual_size,
                &record.device_owner_id,
                slot.as_mut(),
            )?;
            if device.virtual_size != virtual_size {
                return Err(StorageError::Terminal(
                    "block backend changed the requested virtual size".into(),
                ));
            }
            record.device_id = Some(device.device_id);
            record.device_path = device.device_path.to_string_lossy().into_owned();
            record.runtime_image_config = device.image_config_path.to_string_lossy().into_owned();
            record.updated_ns = now_ns();
            self.journal.update_pending(record.clone())?;
            if record.granted_size < record.virtual_size {
                self.host.format_xfs(&device.device_path, Some(record.granted_size))?;
            } else {
                self.host.format_xfs(&device.device_path, None)?;
            }
            self.host.mount(&device.device_path, &mount_path)?;
            record.state = VolumeState::Mounted;
            record.updated_ns = now_ns();
            self.journal.finish(record.clone())?;
            Ok(record.clone())
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                let _ = self.best_effort_release(&record, false);
                let _ = self.journal.fail(record, err.to_string());
                Err(err)
            }
        }
    }

    fn recover_interrupted_create_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
        granted_size: Option<u64>,
    ) -> Result<VolumeRecord, StorageError> {
        let mut slot = self.acquire_device_slot()?;
        static ERROR_ONLY: &[VolumeState] = &[VolumeState::Error];
        let mut record = match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            "RecoverInterruptedCreate",
            ERROR_ONLY,
            VolumeState::Creating,
            true,
            false,
        )? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        let volume_root = self.volume_root(&owner.volume_id)?;
        let mount_path = PathBuf::from(&record.mount_path);
        let runtime_dir = volume_root.join(format!("runtime-{}", record.revision));
        let source = volume_root.join(format!("source-{}.json", record.revision));
        if let Some(g) = granted_size {
            if g < record.virtual_size && g >= MIN_WORKSPACE_GRANT_BYTES && g % (1024 * 1024) == 0 {
                record.granted_size = g;
            }
        }
        record.runtime_dir = runtime_dir.to_string_lossy().into_owned();
        record.source_image_config = source.to_string_lossy().into_owned();
        record.device_owner_id = device_owner_id(&owner.volume_id, record.revision, operation_id);
        record.device_id = None;
        record.device_path.clear();
        record.runtime_image_config.clear();
        record.updated_ns = now_ns();

        let work = (|| -> Result<VolumeRecord, StorageError> {
            self.journal.update_pending(record.clone())?;
            if volume_root.exists() {
                let _ = fs::remove_dir_all(&volume_root);
            }
            if mount_path.exists() {
                let _ = fs::remove_dir(&mount_path);
            }
            mkdir_700_new(&volume_root)?;
            mkdir_700_new(&mount_path)?;
            write_runtime_source_config(&source, &json!({"lowers": [], "resultFile": "", "upper": {}}))?;
            let device = self.acquire_runtime_device(
                &source,
                &runtime_dir,
                record.virtual_size,
                &record.device_owner_id,
                slot.as_mut(),
            )?;
            if device.virtual_size != record.virtual_size {
                return Err(StorageError::Terminal(
                    "block backend changed the requested virtual size".into(),
                ));
            }
            record.device_id = Some(device.device_id);
            record.device_path = device.device_path.to_string_lossy().into_owned();
            record.runtime_image_config = device.image_config_path.to_string_lossy().into_owned();
            record.updated_ns = now_ns();
            self.journal.update_pending(record.clone())?;
            if record.granted_size < record.virtual_size {
                self.host.format_xfs(&device.device_path, Some(record.granted_size))?;
            } else {
                self.host.format_xfs(&device.device_path, None)?;
            }
            self.host.mount(&device.device_path, &mount_path)?;
            record.state = VolumeState::Mounted;
            record.updated_ns = now_ns();
            self.journal.finish(record.clone())?;
            Ok(record.clone())
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                let _ = self.best_effort_release(&record, false);
                let _ = self.journal.fail(record, err.to_string());
                Err(err)
            }
        }
    }

    pub fn acquire_snapshot(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        publication_raw: &Value,
        capture_id: &str,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.acquire_snapshot_locked(owner, operation_id, publication_raw, capture_id)
    }

    fn acquire_snapshot_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        publication_raw: &Value,
        capture_id: &str,
    ) -> Result<VolumeRecord, StorageError> {
        let Some(publisher) = &self.publisher else {
            return Err(StorageError::Conflict("durable snapshot acquisition is not configured".into()));
        };
        let publication = SnapshotPublication::from_value(publication_raw)?;
        let publication = publisher.verify(&publication)?;
        let mut req = Map::new();
        req.insert("kind".into(), json!("AcquireSnapshot"));
        req.insert("operation_id".into(), json!(operation_id));
        req.insert("publication".into(), publication.to_value());
        req.insert("sandbox_generation".into(), json!(owner.sandbox_generation));
        req.insert("sandbox_id".into(), json!(owner.sandbox_id));
        req.insert("volume_id".into(), json!(owner.volume_id));
        if !capture_id.is_empty() {
            req.insert("capture_id".into(), json!(capture_id));
        }

        let volume_root = self.volume_root(&owner.volume_id)?;
        let initial = VolumeRecord {
            volume_id: owner.volume_id.clone(),
            sandbox_id: owner.sandbox_id.clone(),
            sandbox_generation: owner.sandbox_generation,
            revision: 1,
            state: VolumeState::Importing,
            operation_id: operation_id.to_string(),
            virtual_size: publication.virtual_size,
            runtime_dir: volume_root.join("runtime").to_string_lossy().into_owned(),
            mount_path: self.config.mount_root.join(&owner.volume_id).to_string_lossy().into_owned(),
            source_image_config: volume_root.join("source.json").to_string_lossy().into_owned(),
            device_owner_id: String::new(),
            device_id: None,
            device_path: String::new(),
            runtime_image_config: String::new(),
            capture_id: capture_id.to_string(),
            sealed_layer_bytes: publication.layers.iter().map(|l| l.size).sum(),
            sealed_layer_paths: Vec::new(),
            cached_layer_paths: Vec::new(),
            published_manifest_digest: publication.manifest_digest.clone(),
            published_tag: publication.tag.clone(),
            published_repository: publication.repository.clone(),
            published_repo_blob_url: publication.repo_blob_url.clone(),
            published_backend: publication.backend.clone(),
            published_layers: publication.layers.clone(),
            accounting_id: 0,
            error: String::new(),
            updated_ns: now_ns(),
            granted_size: publication.virtual_size,
            local_layer_bytes: 0,
        };

        let mut record = match self.journal.reserve_import(Value::Object(req), initial)? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        let work = (|| -> Result<VolumeRecord, StorageError> {
            mkdir_700_new(&volume_root)?;
            mkdir_700_new(Path::new(&record.mount_path))?;
            let lowers: Vec<Value> = publication
                .layers
                .iter()
                .map(|l| json!({"digest": l.digest, "size": l.size}))
                .collect();
            write_runtime_source_config(
                Path::new(&record.source_image_config),
                &json!({
                    "repoBlobUrl": publication.repo_blob_url,
                    "lowers": lowers,
                    "resultFile": "",
                    "upper": {},
                }),
            )?;
            record.state = VolumeState::Published;
            record.updated_ns = now_ns();
            self.journal.finish(record.clone())?;
            Ok(record.clone())
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                if volume_root.is_dir() {
                    let _ = fs::remove_dir_all(&volume_root);
                }
                let _ = fs::remove_dir(&record.mount_path);
                let _ = self.journal.fail(record, err.to_string());
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn begin_transition(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
        kind: &str,
        allowed_states: &'static [VolumeState],
        next_state: VolumeState,
        reserve_capacity: bool,
        complete: bool,
    ) -> Result<ReserveOutcome, StorageError> {
        let req = json!({
            "expected_revision": expected_revision,
            "kind": kind,
            "operation_id": operation_id,
            "sandbox_generation": owner.sandbox_generation,
            "sandbox_id": owner.sandbox_id,
            "volume_id": owner.volume_id,
        });
        self.journal.begin_transition(
            req,
            operation_id.to_string(),
            kind.to_string(),
            owner.clone(),
            expected_revision,
            allowed_states,
            next_state,
            reserve_capacity,
            if reserve_capacity { self.config.hard_capacity_bytes } else { 0 },
            complete,
        )
    }

    pub fn freeze_and_seal(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.snapshot_mounted_locked(owner, operation_id, expected_revision, false)
    }

    pub fn prepare_capture(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _adm = self.lifecycle_admission.acquire();
        let _gate = self.ops_gate.read().unwrap();
        self.snapshot_mounted_locked(owner, operation_id, expected_revision, true)
    }

    fn snapshot_mounted_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
        capture: bool,
    ) -> Result<VolumeRecord, StorageError> {
        static MOUNTED_ONLY: &[VolumeState] = &[VolumeState::Mounted];
        let pending = match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            if capture { "PrepareCapture" } else { "FreezeAndSeal" },
            MOUNTED_ONLY,
            if capture { VolumeState::PreparingCapture } else { VolumeState::Sealing },
            false,
            false,
        )? {
            ReserveOutcome::Replayed(rec) => {
                if capture && rec.operation_id != operation_id {
                    return Err(StorageError::Conflict("capture preparation was superseded".into()));
                }
                return Ok(rec);
            }
            ReserveOutcome::Reserved(rec) => rec,
        };

        let Some(device_id) = pending.device_id else {
            let _ = self.journal.fail(pending, "mounted volume has no block device".into());
            return Err(StorageError::Terminal("mounted volume has no block device".into()));
        };

        let mount_path = PathBuf::from(&pending.mount_path);
        let layer_dir = PathBuf::from(&pending.runtime_dir).join("layers");
        let layer_path = layer_dir.join(format!("revision-{}.commit", pending.revision));
        let mut frozen = false;

        let work = (|| -> Result<VolumeRecord, StorageError> {
            fs::create_dir_all(&layer_dir)
                .map_err(|e| StorageError::Node(format!("create layers dir: {e}")))?;
            let _ = fs::set_permissions(&layer_dir, fs::Permissions::from_mode(0o700));
            self.trim_before_seal(&pending);
            self.host.sync(&mount_path)?;
            self.host.freeze(&mount_path)?;
            frozen = true;
            let desc = self.backend.restack_snapshot(device_id, &layer_path)?;
            let meta = fs::metadata(&layer_path)
                .map_err(|e| StorageError::Node(format!("stat sealed layer: {e}")))?;
            if let Some(d) = desc {
                if d.size != meta.len() {
                    return Err(StorageError::Terminal(
                        "sealed layer descriptor size does not match the file".into(),
                    ));
                }
            }
            let mut record = pending.clone();
            record.state = if capture { VolumeState::CapturePrepared } else { VolumeState::Sealed };
            record.capture_id = if capture {
                request_sha256(&json!({
                    "volume_id": pending.volume_id,
                    "sandbox_id": pending.sandbox_id,
                    "generation": pending.sandbox_generation,
                    "revision": pending.revision,
                    "operation_id": pending.operation_id,
                }))
            } else {
                String::new()
            };
            record.sealed_layer_bytes = meta.len();
            record.sealed_layer_paths.push(layer_path.to_string_lossy().into_owned());
            record.updated_ns = now_ns();
            self.host.unfreeze(&mount_path)?;
            frozen = false;
            record.local_layer_bytes = compute_local_layer_bytes(&record);
            self.journal.finish(record.clone())?;
            Ok(record)
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                if frozen {
                    let _ = self.host.unfreeze(&mount_path);
                }
                let _ = self.journal.fail(pending, err.to_string());
                Err(err)
            }
        }
    }

    pub fn commit_capture(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _adm = self.lifecycle_admission.acquire();
        let _gate = self.ops_gate.read().unwrap();
        self.finish_capture_locked(owner, operation_id, expected_revision, true)
    }

    pub fn abort_capture(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _adm = self.lifecycle_admission.acquire();
        let _gate = self.ops_gate.read().unwrap();
        self.finish_capture_locked(owner, operation_id, expected_revision, false)
    }

    fn finish_capture_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
        commit: bool,
    ) -> Result<VolumeRecord, StorageError> {
        static CAPTURE_ONLY: &[VolumeState] = &[VolumeState::CapturePrepared];
        match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            if commit { "CommitCapture" } else { "AbortCapture" },
            CAPTURE_ONLY,
            if commit { VolumeState::Sealed } else { VolumeState::Mounted },
            false,
            true,
        )? {
            ReserveOutcome::Replayed(rec) => {
                if rec.operation_id != operation_id {
                    return Err(StorageError::Conflict("capture decision was superseded".into()));
                }
                Ok(rec)
            }
            ReserveOutcome::Reserved(rec) => Ok(rec),
        }
    }

    pub fn grow_volume(
        &self,
        owner: &VolumeOwner,
        granted_size: u64,
    ) -> Result<VolumeRecord, StorageError> {
        let _adm = self.lifecycle_admission.acquire();
        let _gate = self.ops_gate.read().unwrap();
        if granted_size % (1024 * 1024) != 0 {
            return Err(StorageError::Conflict("workspace grant must be whole MiB".into()));
        }
        let (record, _grown) = self.journal.grow_granted(
            owner.clone(),
            granted_size,
            self.config.hard_capacity_bytes,
        )?;
        let mount_path = Path::new(&record.mount_path);
        if self.host.filesystem_bytes(mount_path)? < record.granted_size {
            self.host.grow_xfs(mount_path, record.granted_size)?;
        }
        Ok(record)
    }

    pub fn mount_snapshot_cow(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.mount_snapshot_cow_locked(owner, operation_id, expected_revision)
    }

    fn mount_snapshot_cow_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let mut slot = self.acquire_device_slot()?;
        static ALLOWED: &[VolumeState] = &[VolumeState::Released, VolumeState::Published];
        let mut pending = match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            "MountSnapshotCow",
            ALLOWED,
            VolumeState::Acquiring,
            true,
            false,
        )? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        if pending.sealed_layer_paths.is_empty() && pending.published_layers.is_empty() {
            let _ = self.journal.fail(pending, "released volume has no sealed layers".into());
            return Err(StorageError::Terminal("released volume has no sealed layers".into()));
        }

        let volume_root = self.volume_root(&owner.volume_id)?;
        let runtime_dir = volume_root.join(format!("runtime-{}", pending.revision));
        let source = volume_root.join(format!("source-{}.json", pending.revision));
        pending.runtime_dir = runtime_dir.to_string_lossy().into_owned();
        pending.source_image_config = source.to_string_lossy().into_owned();
        pending.device_owner_id = device_owner_id(&owner.volume_id, pending.revision, operation_id);
        pending.updated_ns = now_ns();

        let work = (|| -> Result<VolumeRecord, StorageError> {
            if let Some(compactor) = &self.compactor {
                pending = compactor.adopt(pending.clone(), |r| self.journal.update_pending(r));
            }
            let mut local_lowers: Vec<Value> = Vec::new();
            let mut cached_paths = pending.cached_layer_paths.clone();
            for layer in &pending.published_layers {
                if let Some(pinned) = self.local_cache.pin(
                    &pending.published_repo_blob_url,
                    &layer.digest,
                    &volume_root,
                    pending.revision,
                ) {
                    let s = pinned.to_string_lossy().into_owned();
                    cached_paths.push(s.clone());
                    local_lowers.push(json!({"file": s}));
                } else {
                    local_lowers.push(json!({"digest": layer.digest, "size": layer.size}));
                }
            }
            cached_paths.retain(|p| Path::new(p).exists());
            pending.cached_layer_paths = cached_paths;
            self.journal.update_pending(pending.clone())?;

            for p in &pending.sealed_layer_paths {
                local_lowers.push(json!({"file": p}));
            }
            let mut source_cfg = Map::new();
            source_cfg.insert("lowers".into(), Value::Array(local_lowers));
            source_cfg.insert("resultFile".into(), json!(""));
            source_cfg.insert("upper".into(), json!({}));
            if !pending.published_layers.is_empty() {
                source_cfg.insert("repoBlobUrl".into(), json!(pending.published_repo_blob_url));
            }
            write_runtime_source_config(&source, &Value::Object(source_cfg))?;

            let device = self.acquire_runtime_device(
                &source,
                &runtime_dir,
                pending.virtual_size,
                &pending.device_owner_id,
                slot.as_mut(),
            )?;
            if device.virtual_size != pending.virtual_size {
                return Err(StorageError::Terminal(
                    "block backend changed the requested virtual size".into(),
                ));
            }
            pending.device_id = Some(device.device_id);
            pending.device_path = device.device_path.to_string_lossy().into_owned();
            pending.runtime_image_config = device.image_config_path.to_string_lossy().into_owned();
            pending.updated_ns = now_ns();
            self.journal.update_pending(pending.clone())?;

            let mount_path = Path::new(&pending.mount_path);
            self.host.mount(&device.device_path, mount_path)?;
            let granted = match self.host.filesystem_bytes(mount_path) {
                Ok(b) => b,
                Err(_) => pending.granted_size,
            };
            if granted > pending.virtual_size {
                return Err(StorageError::Terminal(
                    "workspace filesystem exceeds its device".into(),
                ));
            }
            pending.state = VolumeState::Mounted;
            pending.granted_size = granted;
            pending.local_layer_bytes = compute_local_layer_bytes(&pending);
            pending.updated_ns = now_ns();
            self.journal.finish(pending.clone())?;
            Ok(pending.clone())
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                let _ = self.best_effort_release(&pending, false);
                let _ = self.journal.fail(pending, err.to_string());
                Err(err)
            }
        }
    }

    pub fn discard_mounted_cow(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.discard_mounted_cow_locked(owner, operation_id, expected_revision)
    }

    fn discard_mounted_cow_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let original = self.journal.load(&owner.volume_id)?;
        let recover_mount = match &original {
            Some(rec)
                if rec.state == VolumeState::Error
                    && (!rec.sealed_layer_paths.is_empty() || !rec.published_layers.is_empty()) =>
            {
                self.journal.is_failed_snapshot_mount(rec)?
            }
            _ => false,
        };
        static MOUNTED_ONLY: &[VolumeState] = &[VolumeState::Mounted];
        static MOUNTED_OR_ERROR: &[VolumeState] = &[VolumeState::Mounted, VolumeState::Error];
        let allowed = if recover_mount { MOUNTED_OR_ERROR } else { MOUNTED_ONLY };

        let mut pending = match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            "DiscardMountedCow",
            allowed,
            VolumeState::Releasing,
            false,
            false,
        )? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        if pending.published_layers.is_empty() && pending.sealed_layer_paths.is_empty() {
            let _ = self.journal.fail(pending, "mounted volume has no snapshot parent authority".into());
            return Err(StorageError::Terminal(
                "mounted volume has no snapshot parent authority".into(),
            ));
        }

        let work = (|| -> Result<VolumeRecord, StorageError> {
            let mount_path = Path::new(&pending.mount_path);
            if self.host.is_mounted(mount_path) {
                self.host.unmount(mount_path)?;
            }
            if recover_mount {
                self.best_effort_release(&pending, true)
                    .map_err(|e| StorageError::Pending(e.0))?;
            } else if let Some(dev_id) = pending.device_id {
                self.release_backend_device(dev_id)?;
            }
            pending.state = if !pending.published_layers.is_empty() {
                VolumeState::Published
            } else {
                VolumeState::Released
            };
            pending.device_owner_id.clear();
            pending.device_id = None;
            pending.device_path.clear();
            pending.runtime_image_config.clear();
            pending.updated_ns = now_ns();
            self.journal.finish(pending.clone())?;
            Ok(pending.clone())
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                let _ = self.journal.fail(pending, err.to_string());
                Err(err)
            }
        }
    }

    pub fn release_runtime(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.release_runtime_locked(owner, operation_id, expected_revision)
    }

    fn release_runtime_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        static SEALED_ONLY: &[VolumeState] = &[VolumeState::Sealed];
        let mut pending = match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            "ReleaseRuntime",
            SEALED_ONLY,
            VolumeState::Releasing,
            false,
            false,
        )? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        let work = (|| -> Result<VolumeRecord, StorageError> {
            let mount_path = Path::new(&pending.mount_path);
            if self.host.is_mounted(mount_path) {
                self.host.unmount(mount_path)?;
            }
            if let Some(dev_id) = pending.device_id {
                self.release_backend_device(dev_id)?;
            }
            pending.state = VolumeState::Released;
            pending.device_owner_id.clear();
            pending.device_id = None;
            pending.device_path.clear();
            pending.runtime_image_config.clear();
            pending.updated_ns = now_ns();
            self.journal.finish(pending.clone())?;
            if let Some(compactor) = &self.compactor {
                compactor.submit(pending.clone());
            }
            let to_remove: Vec<PathBuf> = pending
                .cached_layer_paths
                .iter()
                .filter(|p| !pending.sealed_layer_paths.contains(p))
                .map(PathBuf::from)
                .collect();
            self.remove_local_layers(&to_remove);
            Ok(pending.clone())
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                let _ = self.journal.fail(pending, err.to_string());
                Err(err)
            }
        }
    }

    pub fn publish_snapshot(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.publish_snapshot_locked(owner, operation_id, expected_revision)
    }

    fn publish_snapshot_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let Some(publisher) = &self.publisher else {
            return Err(StorageError::Conflict("durable snapshot publication is not configured".into()));
        };
        static RELEASED_ONLY: &[VolumeState] = &[VolumeState::Released];
        let mut pending = match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            "PublishSnapshot",
            RELEASED_ONLY,
            VolumeState::Publishing,
            false,
            false,
        )? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        if pending.sealed_layer_paths.is_empty() {
            let _ = self.journal.fail_transition(
                pending,
                VolumeState::Released,
                "released volume has no unpublished sealed layer".into(),
            );
            return Err(StorageError::Conflict(
                "released volume has no unpublished sealed layer".into(),
            ));
        }

        let existing_layers: Vec<PublishedLayer> = pending.published_layers.clone();
        let vol_id = owner.volume_id.clone();
        let expected_rev = pending.revision;
        let expected_op = pending.operation_id.clone();
        let journal_for_check = self.journal.clone();
        let check_current = move || -> Result<(), StorageError> {
            let cur = journal_for_check.load(&vol_id)?;
            let still_current = cur.as_ref().is_some_and(|c| {
                c.revision == expected_rev
                    && c.operation_id == expected_op
                    && c.state == VolumeState::Publishing
            });
            if !still_current {
                return Err(StorageError::Conflict(
                    "publication superseded by local lifecycle operation".into(),
                ));
            }
            Ok(())
        };

        let work = (|| -> Result<VolumeRecord, StorageError> {
            if let Some(compactor) = &self.compactor {
                pending = compactor.adopt(pending.clone(), |r| self.journal.update_pending(r));
            }
            let local_paths: Vec<PathBuf> = pending.sealed_layer_paths.iter().map(PathBuf::from).collect();
            let publication = publisher.publish(
                self.backend.clone(),
                &local_paths,
                pending.virtual_size,
                &existing_layers,
                &pending.published_repo_blob_url,
                Some(&self.config.global_config_path),
                &check_current,
            )?;
            let mut record = pending.clone();
            record.state = VolumeState::Published;
            record.sealed_layer_paths.clear();
            record.local_layer_bytes = 0;
            for p in &local_paths {
                record.cached_layer_paths.push(p.to_string_lossy().into_owned());
            }
            record.sealed_layer_bytes = publication.layers.iter().map(|l| l.size).sum();
            record.published_manifest_digest = publication.manifest_digest.clone();
            record.published_tag = publication.tag.clone();
            record.published_repository = publication.repository.clone();
            record.published_repo_blob_url = publication.repo_blob_url.clone();
            record.published_backend = publication.backend.clone();
            record.published_layers = publication.layers.clone();
            record.updated_ns = now_ns();
            self.journal.finish(record.clone())?;

            let published_digests: HashSet<&str> =
                publication.layers.iter().map(|l| l.digest.as_str()).collect();
            for (digest, path) in publisher.local_layer_sources(&local_paths) {
                if published_digests.contains(digest.as_str()) && local_paths.contains(&path) {
                    self.local_cache.remember(&publication.repo_blob_url, &digest, &path);
                }
            }
            self.remove_local_layers(&local_paths);
            Ok(record)
        })();

        match work {
            Ok(rec) => Ok(rec),
            Err(err) => {
                // A local wake/delete may have superseded this immutable upload.
                // Swallow fence conflict so the new authority survives.
                let _ = self.journal.fail_transition(
                    pending,
                    VolumeState::Released,
                    err.to_string(),
                );
                Err(err)
            }
        }
    }

    pub fn delete_volume(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        let _gate = self.ops_gate.read().unwrap();
        self.delete_volume_locked(owner, operation_id, expected_revision)
    }

    fn delete_volume_locked(
        &self,
        owner: &VolumeOwner,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<VolumeRecord, StorageError> {
        static ALLOWED: &[VolumeState] = &[
            VolumeState::Mounted,
            VolumeState::CapturePrepared,
            VolumeState::Sealed,
            VolumeState::Released,
            VolumeState::Published,
            VolumeState::Error,
        ];
        let pending = match self.begin_transition(
            owner,
            operation_id,
            expected_revision,
            "DeleteVolume",
            ALLOWED,
            VolumeState::Deleting,
            false,
            false,
        )? {
            ReserveOutcome::Replayed(rec) => return Ok(rec),
            ReserveOutcome::Reserved(rec) => rec,
        };

        match self.complete_delete(pending.clone()) {
            Ok(deleted) => Ok(deleted),
            Err(DeleteFailure::Pending(reason)) => {
                let mut waiting = pending;
                waiting.error = reason.chars().take(4096).collect();
                waiting.updated_ns = now_ns();
                let _ = self.journal.update_pending(waiting);
                Err(StorageError::Pending(
                    "delete is waiting for backend device release".into(),
                ))
            }
            Err(DeleteFailure::Other(err)) => {
                let current = self.journal.load(&owner.volume_id).ok().flatten().unwrap_or(pending);
                let _ = self.journal.fail(current, err.to_string());
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn converge_volume(
        &self,
        owner: &VolumeOwner,
        action: &str,
        operation_id: &str,
        publication: Option<&Value>,
        virtual_size: Option<u64>,
        expected_accounting_id: Option<i64>,
        capture_id: &str,
        expected_revision: Option<i64>,
        granted_size: Option<u64>,
    ) -> Result<VolumeRecord, StorageError> {
        let is_new_prepare = action == "prepare"
            && self.journal.load(&owner.volume_id).ok().flatten().is_none();
        let _adm = if is_new_prepare {
            self.prepare_admission.acquire()
        } else {
            self.lifecycle_admission.acquire()
        };
        let _gate = self.ops_gate.read().unwrap();

        let attempts = if expected_revision.is_none()
            && matches!(action, "delete" | "discard" | "mount" | "release")
        {
            CONVERGE_REVISION_ATTEMPTS
        } else {
            1
        };

        for attempt in 0..attempts {
            match self.converge_volume_once_locked(
                owner,
                action,
                operation_id,
                publication,
                virtual_size,
                expected_accounting_id,
                capture_id,
                expected_revision,
                granted_size,
            ) {
                Ok(rec) => return Ok(rec),
                Err(StorageError::RevisionConflict(_)) if attempt + 1 < attempts => continue,
                Err(err) => return Err(err),
            }
        }
        unreachable!()
    }

    #[allow(clippy::too_many_arguments)]
    fn converge_volume_once_locked(
        &self,
        owner: &VolumeOwner,
        action: &str,
        operation_id: &str,
        publication_raw: Option<&Value>,
        virtual_size: Option<u64>,
        expected_accounting_id: Option<i64>,
        capture_id: &str,
        expected_revision: Option<i64>,
        granted_size: Option<u64>,
    ) -> Result<VolumeRecord, StorageError> {
        if !matches!(action, "delete" | "discard" | "import" | "mount" | "prepare" | "publish" | "release") {
            return Err(StorageError::Conflict("unknown storage-native convergence action".into()));
        }
        let parsed_pub = match publication_raw {
            Some(v) => Some(SnapshotPublication::from_value(v)?),
            None => None,
        };

        let mut record = self.journal.load(&owner.volume_id)?;
        if action == "prepare" && record.is_none() {
            let vsize = virtual_size.ok_or_else(|| StorageError::Conflict("prepared storage requires a virtual size".into()))?;
            let op_id = storage_operation_id(owner, operation_id, "prepare-create");
            record = Some(self.create_volume_locked(owner, &op_id, vsize, granted_size)?);
        }
        if action == "import"
            && (record.is_none() || record.as_ref().is_some_and(|r| r.state == VolumeState::Deleted))
        {
            let pub_raw = publication_raw.ok_or_else(|| StorageError::Conflict("imported storage requires a publication".into()))?;
            let op_id = storage_operation_id(owner, operation_id, "import-acquire");
            record = Some(self.acquire_snapshot_locked(owner, &op_id, pub_raw, capture_id)?);
        }
        let mut record = record.ok_or_else(|| StorageError::Conflict("storage-native volume does not exist".into()))?;

        let expected_vsize = parsed_pub.as_ref().map(|p| p.virtual_size).or(virtual_size);
        if record.owner() != *owner
            || expected_accounting_id.is_some_and(|a| record.accounting_id != a)
            || expected_vsize.is_some_and(|v| record.virtual_size != v)
        {
            return Err(StorageError::Conflict("storage-native volume belongs to another owner".into()));
        }
        if let Some(exp_rev) = expected_revision {
            if record.revision != exp_rev
                || (action == "publish" && !matches!(record.state, VolumeState::Released | VolumeState::Published))
            {
                return Err(StorageError::Conflict(
                    "storage-native snapshot changed before publication".into(),
                ));
            }
        }
        if matches!(action, "mount" | "discard" | "delete") && record.state == VolumeState::Publishing {
            record = self.journal.supersede_publication(owner.clone())?;
        }
        if let Some(ref pub_meta) = parsed_pub {
            if record.published_manifest_digest != pub_meta.manifest_digest {
                return Err(StorageError::Conflict(
                    "storage-native import owns another snapshot manifest".into(),
                ));
            }
        }
        if action == "delete" {
            if record.state != VolumeState::Deleted {
                let op_id = storage_operation_id(owner, operation_id, "delete");
                record = self.delete_volume_locked(owner, &op_id, record.revision)?;
            }
            return Ok(record);
        }
        if matches!(action, "release" | "publish") && record.state == VolumeState::Mounted {
            let op_id = storage_operation_id(owner, operation_id, "seal");
            record = self.snapshot_mounted_locked(owner, &op_id, record.revision, false)?;
        }
        if record.state == VolumeState::Sealed {
            let op_id = storage_operation_id(owner, operation_id, "release");
            record = self.release_runtime_locked(owner, &op_id, record.revision)?;
        }
        if action == "prepare"
            && record.state == VolumeState::Error
            && record.sealed_layer_paths.is_empty()
            && record.published_layers.is_empty()
            && record.error.contains("create was interrupted")
        {
            let op_id = storage_operation_id(owner, operation_id, "prepare-recover-create");
            record = self.recover_interrupted_create_locked(owner, &op_id, record.revision, granted_size)?;
        }
        if matches!(action, "import" | "mount" | "prepare")
            && matches!(record.state, VolumeState::Released | VolumeState::Published)
        {
            let op_id = storage_operation_id(owner, operation_id, "mount");
            record = self.mount_snapshot_cow_locked(owner, &op_id, record.revision)?;
        }
        if action == "publish" && record.state == VolumeState::Released {
            let op_id = storage_operation_id(owner, operation_id, "publish");
            record = self.publish_snapshot_locked(owner, &op_id, record.revision)?;
        }
        if action == "discard" && matches!(record.state, VolumeState::Mounted | VolumeState::Error) {
            let op_id = storage_operation_id(owner, operation_id, "discard");
            record = self.discard_mounted_cow_locked(owner, &op_id, record.revision)?;
        }
        let ok = match action {
            "discard" | "release" => matches!(record.state, VolumeState::Released | VolumeState::Published),
            "import" | "mount" | "prepare" => record.state == VolumeState::Mounted,
            "publish" => record.state == VolumeState::Published,
            _ => false,
        };
        if !ok {
            return Err(StorageError::Conflict(format!(
                "storage-native volume is {}; cannot {action}",
                record.state.as_str()
            )));
        }
        Ok(record)
    }

    pub fn reconcile(&self) -> Result<Map<String, Value>, StorageError> {
        let _exclusive = self.ops_gate.write().unwrap();
        let _ = self.reap_retired_devices(None, None);
        let mut records = self.journal.list()?;

        for record in &records {
            let retained: HashSet<&str> = record
                .cached_layer_paths
                .iter()
                .chain(record.sealed_layer_paths.iter())
                .map(String::as_str)
                .collect();
            if let Ok(vol_root) = self.volume_root(&record.volume_id) {
                if let Ok(entries) = fs::read_dir(&vol_root) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let s = name.to_string_lossy();
                        if s.starts_with("published-local-") && s.ends_with(".commit") {
                            let path_str = entry.path().to_string_lossy().into_owned();
                            if !retained.contains(path_str.as_str()) {
                                let _ = fs::remove_file(entry.path());
                            }
                        }
                    }
                }
            }
        }

        if let Some(compactor) = &self.compactor {
            for record in &records {
                compactor.cleanup_abandoned(record);
            }
        }

        let live_devices = self.host.ublk_device_ids();
        let backend_owners = self.backend_ownership()?;
        let mut expected_owner_ids: HashSet<String> = records
            .iter()
            .filter(|r| !r.device_owner_id.is_empty())
            .map(|r| r.device_owner_id.clone())
            .collect();
        for retired in self.journal.retired_devices()? {
            expected_owner_ids.insert(retired.owner_id);
        }

        let mut orphan_devices: Vec<i64> = backend_owners
            .iter()
            .filter(|(oid, _)| !expected_owner_ids.contains(*oid))
            .map(|(_, o)| o.device_id)
            .collect();
        orphan_devices.sort_unstable();
        let mut deleted_orphans = Vec::new();
        for device_id in orphan_devices {
            self.discard_backend_device(device_id)?;
            deleted_orphans.push(device_id);
        }

        let mut errors: Vec<Value> = Vec::new();
        for idx in 0..records.len() {
            let mut record = records[idx].clone();
            let owner = if !record.device_owner_id.is_empty() {
                backend_owners.get(&record.device_owner_id)
            } else {
                None
            };
            if record.device_id.is_none() {
                if let Some(o) = owner {
                    record.device_id = Some(o.device_id);
                    record.device_path = o.device_path.to_string_lossy().into_owned();
                    record.runtime_image_config = o.image_config_path.to_string_lossy().into_owned();
                    record.updated_ns = now_ns();
                    self.journal.update_pending(record.clone())?;
                    records[idx] = record.clone();
                }
            }
            let owner_matches = owner.is_some_and(|o| {
                record.device_id == Some(o.device_id) && live_devices.contains(&o.device_id)
            });

            if matches!(
                record.state,
                VolumeState::Mounted
                    | VolumeState::Acquiring
                    | VolumeState::Sealing
                    | VolumeState::PreparingCapture
                    | VolumeState::CapturePrepared
                    | VolumeState::Sealed
            ) && !owner_matches
            {
                let updated = self.journal.mark_reconcile_error(
                    record,
                    "journaled block device ownership is missing or mismatched",
                )?;
                errors.push(json!({"record": updated.to_json_value()}));
                continue;
            }

            match record.state {
                VolumeState::Creating => {
                    let _ = self.best_effort_release(&record, false);
                    let updated = self.journal.mark_reconcile_error(
                        record,
                        "create was interrupted before the volume became authoritative",
                    )?;
                    errors.push(json!({"record": updated.to_json_value()}));
                }
                VolumeState::Importing => {
                    if let Ok(vr) = self.volume_root(&record.volume_id) {
                        if vr.is_dir() {
                            let _ = fs::remove_dir_all(&vr);
                        }
                    }
                    let _ = fs::remove_dir(&record.mount_path);
                    let updated = self.journal.mark_reconcile_error(
                        record,
                        "snapshot import was interrupted before registration",
                    )?;
                    errors.push(json!({"record": updated.to_json_value()}));
                }
                VolumeState::Acquiring => {
                    let _ = self.best_effort_release(&record, false);
                    let updated = self.journal.mark_reconcile_error(
                        record,
                        "snapshot acquire was interrupted before mount became authoritative",
                    )?;
                    errors.push(json!({"record": updated.to_json_value()}));
                }
                VolumeState::Sealing | VolumeState::PreparingCapture => {
                    let updated = self.journal.mark_reconcile_error(
                        record,
                        "seal was interrupted and cannot be replayed safely",
                    )?;
                    errors.push(json!({"record": updated.to_json_value()}));
                }
                VolumeState::Releasing => {
                    let _ = self.best_effort_release(&record, false);
                    let mut updated = record;
                    updated.state = VolumeState::Released;
                    updated.device_owner_id.clear();
                    updated.device_id = None;
                    updated.device_path.clear();
                    updated.runtime_image_config.clear();
                    updated.updated_ns = now_ns();
                    self.journal.finish(updated)?;
                }
                VolumeState::Publishing => {
                    let updated = self.journal.fail_transition(
                        record,
                        VolumeState::Released,
                        "snapshot publication was interrupted; retry with a new operation id".into(),
                    )?;
                    errors.push(json!({"record": updated.to_json_value()}));
                }
                VolumeState::Published => {
                    let cached: Vec<PathBuf> = record.cached_layer_paths.iter().map(PathBuf::from).collect();
                    self.remove_local_layers(&cached);
                }
                VolumeState::Deleting => {
                    match self.complete_delete(record.clone()) {
                        Ok(_) => {}
                        Err(DeleteFailure::Pending(reason)) => {
                            let mut waiting = record;
                            waiting.error = reason.chars().take(4096).collect();
                            waiting.updated_ns = now_ns();
                            self.journal.update_pending(waiting.clone())?;
                            errors.push(json!({"record": waiting.to_json_value()}));
                        }
                        Err(DeleteFailure::Other(err)) => {
                            let cur = self.journal.load(&record.volume_id).ok().flatten().unwrap_or(record);
                            let updated = self.journal.mark_reconcile_error(
                                cur,
                                &format!("delete reconciliation failed: {err}"),
                            )?;
                            errors.push(json!({"record": updated.to_json_value()}));
                        }
                    }
                }
                _ => {}
            }
        }

        let mut res = Map::new();
        res.insert("deleted_orphan_device_ids".into(), json!(deleted_orphans));
        res.insert("terminal_records".into(), Value::Array(errors));
        res.insert("volume_count".into(), Value::from(records.len() as u64));
        Ok(res)
    }

    fn complete_delete(&self, record: VolumeRecord) -> Result<VolumeRecord, DeleteFailure> {
        if let Some(compactor) = &self.compactor {
            compactor.cancel(&record.volume_id);
        }
        self.best_effort_release(&record, true)
            .map_err(|e| DeleteFailure::Pending(e.0))?;
        let mut released = record.clone();
        released.device_owner_id.clear();
        released.device_id = None;
        released.device_path.clear();
        released.runtime_image_config.clear();
        released.error.clear();
        released.updated_ns = now_ns();
        if released.device_id != record.device_id
            || released.device_owner_id != record.device_owner_id
            || released.device_path != record.device_path
            || released.runtime_image_config != record.runtime_image_config
        {
            self.journal.update_pending(released.clone()).map_err(DeleteFailure::Other)?;
        }

        let volume_root = self.volume_root(&record.volume_id).map_err(DeleteFailure::Other)?;
        let has_retired = self.journal.has_retired_devices(&record.volume_id).map_err(DeleteFailure::Other)?;
        if volume_root.exists() && !has_retired {
            let meta = fs::symlink_metadata(&volume_root)
                .map_err(|e| DeleteFailure::Other(StorageError::Node(e.to_string())))?;
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(DeleteFailure::Other(StorageError::Terminal(
                    "volume root is not a real directory".into(),
                )));
            }
            if let Err(err) = fs::remove_dir_all(&volume_root) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    return Err(DeleteFailure::Other(StorageError::Node(err.to_string())));
                }
            }
        }
        let mount_path = Path::new(&record.mount_path);
        if mount_path.exists() {
            if let Err(err) = fs::remove_dir(mount_path) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    return Err(DeleteFailure::Other(StorageError::Node(err.to_string())));
                }
            }
        }

        let mut deleted = released;
        deleted.state = VolumeState::Deleted;
        deleted.sealed_layer_bytes = 0;
        deleted.sealed_layer_paths.clear();
        deleted.cached_layer_paths.clear();
        deleted.published_manifest_digest.clear();
        deleted.published_tag.clear();
        deleted.published_repository.clear();
        deleted.published_repo_blob_url.clear();
        deleted.published_backend.clear();
        deleted.published_layers.clear();
        deleted.local_layer_bytes = 0;
        deleted.updated_ns = now_ns();
        self.journal.finish(deleted.clone()).map_err(DeleteFailure::Other)?;
        Ok(deleted)
    }

    fn best_effort_release(
        &self,
        record: &VolumeRecord,
        require_backend: bool,
    ) -> Result<(), BackendReleasePending> {
        let mount_path = Path::new(&record.mount_path);
        let mut safe_to_pool = true;
        let mut device_id = record.device_id;

        if device_id.is_none() && !record.device_owner_id.is_empty() {
            match self.backend_ownership() {
                Ok(owners) => {
                    if let Some(o) = owners.get(&record.device_owner_id) {
                        device_id = Some(o.device_id);
                    }
                }
                Err(_) if require_backend => {
                    return Err(BackendReleasePending("cannot inspect backend device ownership".into()));
                }
                Err(_) => {}
            }
        }

        if self.host.is_mounted(mount_path) {
            if self.host.unmount(mount_path).is_err() {
                safe_to_pool = false;
                let _ = self.host.detach(mount_path);
            }
        }

        if let Some(dev_id) = device_id {
            if require_backend {
                match self.backend_ownership() {
                    Ok(owners) => match owners.get(&record.device_owner_id) {
                        None => return Ok(()),
                        Some(o) if o.device_id != dev_id => {
                            return Err(BackendReleasePending(
                                "backend owner identity points to another device".into(),
                            ));
                        }
                        Some(_) => {}
                    },
                    Err(err) => {
                        return Err(BackendReleasePending(format!(
                            "cannot inspect backend device {dev_id}: {err}"
                        )));
                    }
                }
            }
            let rel_res = if !safe_to_pool {
                self.discard_backend_device(dev_id)
            } else {
                self.release_backend_device(dev_id)
            };
            if let Err(err) = rel_res {
                if require_backend {
                    return Err(BackendReleasePending(format!(
                        "cannot release backend device {dev_id}: {err}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn acquire_runtime_device(
        &self,
        source_image_config: &Path,
        runtime_dir: &Path,
        virtual_size: u64,
        owner_id: &str,
        allocation_slot: Option<&mut DeviceSlotGuard<'_>>,
    ) -> Result<UblkDevice, StorageError> {
        let live_before = if self.config.device_pool_enabled {
            self.host.ublk_device_ids()
        } else {
            HashSet::new()
        };
        let capped = self.config.max_ublk_devices > 0;
        let device = if capped {
            let mut pending_count = self.device_slot_guard.lock().unwrap();
            let owners = self.backend_ownership()?;
            let existing = owners.contains_key(owner_id);
            let mut demand = owners.len() + *pending_count;
            if allocation_slot.as_ref().is_some_and(|s| s.pending) {
                demand = demand.saturating_sub(1);
            }
            if !existing && demand >= self.config.max_ublk_devices {
                return Err(StorageError::Capacity(
                    "storage-native ublk device capacity is exhausted".into(),
                ));
            }
            let dev = self.backend.create_runtime_device(
                source_image_config,
                &self.config.global_config_path,
                runtime_dir,
                virtual_size,
                owner_id,
                &self.config.upper_mode,
            )?;
            if let Some(slot) = allocation_slot {
                if slot.pending {
                    *pending_count = pending_count.saturating_sub(1);
                    slot.pending = false;
                }
            }
            dev
        } else {
            self.backend.create_runtime_device(
                source_image_config,
                &self.config.global_config_path,
                runtime_dir,
                virtual_size,
                owner_id,
                &self.config.upper_mode,
            )?
        };

        if !self.host.device_is_unused(&device.device_path) {
            let _ = self.discard_backend_device(device.device_id);
            return Err(StorageError::Node(
                "block backend supplied a device still in use by the kernel".into(),
            ));
        }

        if self.config.device_pool_enabled {
            let mut pm = self.pool_metrics.lock().unwrap();
            let reused = live_before.contains(&device.device_id)
                || pm.released_device_ids.remove(&device.device_id);
            pm.acquires += 1;
            if reused {
                pm.reused_acquires += 1;
            } else {
                pm.new_acquires += 1;
            }
        }
        Ok(device)
    }

    fn acquire_device_slot(&self) -> Result<Option<DeviceSlotGuard<'_>>, StorageError> {
        let maximum = self.config.max_ublk_devices;
        if maximum == 0 {
            return Ok(None);
        }
        let deadline = Instant::now() + Duration::from_millis(self.config.device_reclaim_wait_ms);
        loop {
            {
                let mut pending = self.device_slot_guard.lock().unwrap();
                let active = self.backend_ownership()?.len();
                if active + *pending < maximum {
                    *pending += 1;
                    return Ok(Some(DeviceSlotGuard {
                        guard: &self.device_slot_guard,
                        pending: true,
                    }));
                }
            }
            let now = Instant::now();
            if now >= deadline || self.journal.retired_devices()?.is_empty() {
                let mut pending = self.device_slot_guard.lock().unwrap();
                let active = self.backend_ownership()?.len();
                if active + *pending < maximum {
                    *pending += 1;
                    return Ok(Some(DeviceSlotGuard {
                        guard: &self.device_slot_guard,
                        pending: true,
                    }));
                }
                return Err(StorageError::Capacity(
                    "storage-native ublk device capacity is exhausted".into(),
                ));
            }
            let reclaimed = self.reap_retired_devices(Some(deadline), Some(1))?;
            if reclaimed == 0 {
                std::thread::sleep(Duration::from_millis(10).min(deadline.saturating_duration_since(Instant::now())));
            }
        }
    }

    fn backend_ownership(&self) -> Result<HashMap<String, UblkDeviceOwner>, StorageError> {
        let owners = self.backend.list_runtime_device_owners()?;
        let mut by_owner = HashMap::with_capacity(owners.len());
        let mut device_ids = HashSet::with_capacity(owners.len());
        for o in owners {
            if !device_ids.insert(o.device_id) {
                return Err(StorageError::Node(
                    "block backend returned duplicate owned device ids".into(),
                ));
            }
            if by_owner.insert(o.owner_id.clone(), o).is_some() {
                return Err(StorageError::Node(
                    "block backend returned duplicate device owner identities".into(),
                ));
            }
        }
        Ok(by_owner)
    }

    fn release_backend_device(&self, device_id: i64) -> Result<(), StorageError> {
        let dev_path = PathBuf::from(format!("/dev/ublkb{device_id}"));
        let deadline = Instant::now() + Duration::from_millis(self.config.device_release_wait_ms);
        while !self.host.device_is_unused(&dev_path) {
            if Instant::now() >= deadline {
                self.quarantine_backend_device(device_id)?;
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        if !self.config.device_pool_enabled {
            return self.backend.delete(device_id);
        }
        self.backend.release(device_id)?;
        let mut pm = self.pool_metrics.lock().unwrap();
        pm.releases += 1;
        pm.released_device_ids.insert(device_id);
        Ok(())
    }

    fn discard_backend_device(&self, device_id: i64) -> Result<(), StorageError> {
        let dev_path = PathBuf::from(format!("/dev/ublkb{device_id}"));
        if !self.host.device_is_unused(&dev_path) {
            return self.quarantine_backend_device(device_id);
        }
        self.backend.delete(device_id)?;
        if self.config.device_pool_enabled {
            let mut pm = self.pool_metrics.lock().unwrap();
            pm.discards += 1;
            pm.released_device_ids.remove(&device_id);
        }
        Ok(())
    }

    fn quarantine_backend_device(&self, device_id: i64) -> Result<(), StorageError> {
        let owners = self.backend_ownership()?;
        let owner = owners
            .into_values()
            .find(|o| o.device_id == device_id)
            .ok_or_else(|| StorageError::Node("cannot quarantine a device without its owner".into()))?;
        let rel = owner
            .image_config_path
            .strip_prefix(&self.config.runtime_root)
            .map_err(|_| StorageError::Node("device image config outside runtime root".into()))?;
        let volume_id = rel
            .components()
            .next()
            .and_then(|c| c.as_os_str().to_str())
            .ok_or_else(|| StorageError::Node("cannot extract volume_id for quarantine".into()))?;
        let record = self
            .journal
            .load(volume_id)?
            .ok_or_else(|| StorageError::Node("cannot quarantine an unjournaled volume".into()))?;
        self.journal.retire_device(
            owner.owner_id,
            owner.device_id,
            record.volume_id,
            record.granted_size,
        )
    }

    fn reap_retired_devices(
        &self,
        deadline: Option<Instant>,
        max_releases: Option<usize>,
    ) -> Result<usize, StorageError> {
        let Ok(_guard) = self.retirement_lock.try_lock() else {
            return Ok(0);
        };
        let mut reclaimed = 0usize;
        for row in self.journal.retired_devices()? {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                break;
            }
            if max_releases.is_some_and(|m| reclaimed >= m) {
                break;
            }
            let owners = self.backend_ownership()?;
            if let Some(owner) = owners.get(&row.owner_id) {
                if owner.device_id != row.device_id || !self.host.device_is_unused(&owner.device_path) {
                    continue;
                }
                self.backend.delete(row.device_id)?;
            }
            self.journal.forget_retired_device(row.owner_id)?;
            reclaimed += 1;
            if let Some(record) = self.journal.load(&row.volume_id)? {
                if !self.journal.has_retired_devices(&row.volume_id)? {
                    if record.state == VolumeState::Deleted {
                        if let Ok(vr) = self.volume_root(&row.volume_id) {
                            let _ = fs::remove_dir_all(vr);
                        }
                    } else {
                        let to_remove: Vec<PathBuf> = record
                            .cached_layer_paths
                            .iter()
                            .filter(|p| !record.sealed_layer_paths.contains(p))
                            .map(PathBuf::from)
                            .collect();
                        self.remove_local_layers(&to_remove);
                    }
                }
            }
        }
        Ok(reclaimed)
    }

    fn remove_local_layers(&self, paths: &[PathBuf]) {
        if paths.is_empty() {
            return;
        }
        let mut retained_roots: HashSet<PathBuf> = HashSet::new();
        for path in paths {
            for parent in path.ancestors().skip(1) {
                if parent.parent() == Some(self.config.runtime_root.as_path()) {
                    if let Some(name) = parent.file_name().and_then(|n| n.to_str()) {
                        if self.journal.has_retired_devices(name).unwrap_or(true) {
                            retained_roots.insert(parent.to_path_buf());
                        }
                    }
                }
            }
        }
        for path in paths {
            if path.ancestors().skip(1).any(|p| retained_roots.contains(p)) {
                continue;
            }
            let fname = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if fname.starts_with("published-local-") {
                if let Some(vol_name) = path.parent().and_then(|p| p.file_name()).and_then(|n| n.to_str()) {
                    if let Ok(Some(cur)) = self.journal.load(vol_name) {
                        if matches!(
                            cur.state,
                            VolumeState::Acquiring
                                | VolumeState::Mounted
                                | VolumeState::Sealing
                                | VolumeState::Sealed
                                | VolumeState::PreparingCapture
                                | VolumeState::CapturePrepared
                                | VolumeState::Releasing
                        ) {
                            let stem = Path::new(&cur.source_image_config)
                                .file_stem()
                                .and_then(|s| s.to_str())
                                .unwrap_or("");
                            let mount_rev = stem.strip_prefix("source-").unwrap_or(stem);
                            if fname.starts_with(&format!("published-local-{mount_rev}-")) {
                                continue;
                            }
                        }
                    }
                }
            }
            let _ = fs::remove_file(path);
        }
    }

    fn trim_before_seal(&self, record: &VolumeRecord) {
        let threshold = self.config.trim_before_seal_bytes;
        if threshold == 0 {
            return;
        }
        let Ok(c_path) = std::ffi::CString::new(record.mount_path.as_bytes()) else {
            return;
        };
        let mut svfs: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(c_path.as_ptr(), &mut svfs) } != 0 {
            return;
        }
        let used = svfs.f_blocks.saturating_sub(svfs.f_bfree).saturating_mul(svfs.f_frsize as u64);
        let mut upper = 0u64;
        if let Ok(entries) = fs::read_dir(&record.runtime_dir) {
            for e in entries.flatten() {
                if let Ok(meta) = fs::symlink_metadata(e.path()) {
                    if meta.file_type().is_file() {
                        upper = upper.saturating_add(meta.blocks().saturating_mul(512));
                    }
                }
            }
        }
        if upper.saturating_sub(used) < threshold {
            return;
        }
        let _ = self.host.trim(Path::new(&record.mount_path));
    }

    fn volume_root(&self, volume_id: &str) -> Result<PathBuf, StorageError> {
        if !is_safe_id(volume_id) {
            return Err(StorageError::Conflict("volume_id is invalid".into()));
        }
        let res = self.config.runtime_root.join(volume_id);
        if res.parent() != Some(self.config.runtime_root.as_path()) {
            return Err(StorageError::Conflict("volume path escaped runtime root".into()));
        }
        Ok(res)
    }
}

enum DeleteFailure {
    Pending(String),
    Other(StorageError),
}

fn ensure_roots(runtime_root: &Path, mount_root: &Path) -> Result<(), StorageError> {
    for root in [runtime_root, mount_root] {
        fs::create_dir_all(root).map_err(|e| StorageError::Node(format!("create root {}: {e}", root.display())))?;
        let meta = fs::symlink_metadata(root)
            .map_err(|e| StorageError::Node(format!("stat root {}: {e}", root.display())))?;
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(StorageError::Node(format!(
                "storage-native root is not a real directory: {}",
                root.display()
            )));
        }
        if meta.permissions().mode() & 0o022 != 0 {
            let _ = fs::set_permissions(root, fs::Permissions::from_mode(0o700));
            let after = fs::symlink_metadata(root)
                .map_err(|e| StorageError::Node(format!("stat root {}: {e}", root.display())))?;
            if after.permissions().mode() & 0o022 != 0 {
                return Err(StorageError::Node(format!(
                    "storage-native root cannot be group/world writable: {}",
                    root.display()
                )));
            }
        }
    }
    let r_dev = fs::metadata(runtime_root).map_err(|e| StorageError::Node(e.to_string()))?.dev();
    let m_dev = fs::metadata(mount_root).map_err(|e| StorageError::Node(e.to_string()))?.dev();
    if r_dev != m_dev {
        return Err(StorageError::Node(
            "runtime and mount roots must be on one filesystem for atomic restack".into(),
        ));
    }
    Ok(())
}

fn mkdir_700_new(path: &Path) -> Result<(), StorageError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| StorageError::Node(format!("mkdir parent: {e}")))?;
    }
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|e| StorageError::Node(format!("mkdir {}: {e}", path.display())))?;
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    Ok(())
}

fn write_runtime_source_config(path: &Path, payload: &Value) -> Result<(), StorageError> {
    let bytes = canonical_json(payload);
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    let mut f = File::create(&tmp).map_err(|e| StorageError::Node(format!("create source config: {e}")))?;
    let _ = f.set_permissions(fs::Permissions::from_mode(0o600));
    f.write_all(&bytes).map_err(|e| StorageError::Node(format!("write source config: {e}")))?;
    f.sync_all().map_err(|e| StorageError::Node(format!("fsync source config: {e}")))?;
    drop(f);
    fs::rename(&tmp, path).map_err(|e| StorageError::Node(format!("rename source config: {e}")))?;
    Ok(())
}

fn compute_local_layer_bytes(record: &VolumeRecord) -> u64 {
    let mut total = 0u64;
    for path in &record.sealed_layer_paths {
        if let Ok(b) = local_layer_data_bytes(Path::new(path)) {
            total = total.saturating_add(b);
        }
    }
    total
}
