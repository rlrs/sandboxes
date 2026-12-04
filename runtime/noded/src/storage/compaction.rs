//! Pure-function snapshot compaction policy, published-layer hardlink LRU cache,
//! and background unpublished local checkpoint compactor.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::publisher::consume_export_stream;
use super::ublk::UblkBackend;
use super::{StorageError, VolumeRecord, VolumeState, random_hex32};

/// Estimate local sealed layer data bytes without counting sparse virtual holes.
pub fn local_layer_data_bytes(path: &Path) -> Result<u64, StorageError> {
    let meta = fs::metadata(path).map_err(|e| StorageError::Node(format!("stat layer {}: {e}", path.display())))?;
    let alloc = meta.blocks().saturating_mul(512);
    Ok(meta.len().min(alloc))
}

/// Content-change guard for immutable local sealed inputs (ignores ctime from hardlinks).
pub fn local_layer_identity(path: &Path) -> Result<(String, u64, u64, u64, i64), StorageError> {
    let meta = fs::symlink_metadata(path)
        .map_err(|e| StorageError::Node(format!("lstat {}: {e}", path.display())))?;
    if !meta.file_type().is_file() {
        return Err(StorageError::Node("publication input must be a regular file".into()));
    }
    Ok((
        path.to_string_lossy().into_owned(),
        meta.dev(),
        meta.ino(),
        meta.len(),
        meta.mtime_nsec() + meta.mtime().saturating_mul(1_000_000_000),
    ))
}

pub fn snapshot_chain_needs_compaction(
    layer_sizes: &[u64],
    max_layers: usize,
    max_delta_bytes: u64,
) -> bool {
    let delta_sum: u64 = layer_sizes.iter().skip(1).copied().fold(0u64, u64::saturating_add);
    layer_sizes.len() > max_layers || delta_sum > max_delta_bytes
}

/// Pure decision function: first layer index to merge, or `None` when append suffices.
/// Matches `sandboxes.storage_native_publication.snapshot_compaction_start` identically.
pub fn snapshot_compaction_start(
    layer_sizes: &[u64],
    max_layers: usize,
    max_delta_bytes: u64,
    reusable_base: bool,
    origin_changed: bool,
) -> Option<usize> {
    if origin_changed {
        return Some(0);
    }
    if !snapshot_chain_needs_compaction(layer_sizes, max_layers, max_delta_bytes) {
        return None;
    }
    if !reusable_base || max_layers < 2 {
        return Some(0);
    }
    let mut start = layer_sizes.len() - 1;
    let mut selected_bytes = layer_sizes[start];
    while start > 0 && (layer_sizes[start - 1] <= selected_bytes || start >= max_layers) {
        start -= 1;
        selected_bytes = selected_bytes.saturating_add(layer_sizes[start]);
    }
    if start < layer_sizes.len() - 1 {
        Some(start)
    } else {
        None
    }
}

fn disk_usage(path: &Path) -> std::io::Result<(u64, u64)> {
    let c_path = std::ffi::CString::new(path.to_string_lossy().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid path"))?;
    let mut svfs: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut svfs) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let fr = svfs.f_frsize as u64;
    Ok((svfs.f_blocks.saturating_mul(fr), svfs.f_bavail.saturating_mul(fr)))
}

/// Disposable hardlink LRU cache of published layers for zero-copy same-worker wake reuse.
pub struct PublishedLocalCache {
    root: PathBuf,
    inner: Mutex<LocalCacheInner>,
}

struct LocalCacheInner {
    capacity_bytes: u64,
    order: VecDeque<(String, String)>,
    entries: HashMap<(String, String), (PathBuf, u64)>,
    bytes: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl PublishedLocalCache {
    pub fn open(root: PathBuf, capacity_bytes: u64) -> Self {
        let mut effective = capacity_bytes;
        if let Err(_) = fs::create_dir_all(&root) {
            effective = 0;
        } else if fs::symlink_metadata(&root).map(|m| m.file_type().is_symlink()).unwrap_or(true) {
            effective = 0;
        } else if let Ok(entries) = fs::read_dir(&root) {
            for e in entries.flatten() {
                let name = e.file_name();
                let s = name.to_string_lossy();
                if s.starts_with("layer-") && s.ends_with(".commit") {
                    let _ = fs::remove_file(e.path());
                }
            }
        }
        Self {
            root,
            inner: Mutex::new(LocalCacheInner {
                capacity_bytes: effective,
                order: VecDeque::new(),
                entries: HashMap::new(),
                bytes: 0,
                hits: 0,
                misses: 0,
                evictions: 0,
            }),
        }
    }

    fn has_headroom(&self) -> bool {
        let Ok((total, free)) = disk_usage(&self.root) else {
            return false;
        };
        free > (1024u64 * 1024 * 1024).min(total / 20)
    }

    fn evict_one(st: &mut LocalCacheInner) {
        if let Some(k) = st.order.pop_front() {
            if let Some((path, size)) = st.entries.remove(&k) {
                let _ = fs::remove_file(path);
                st.bytes = st.bytes.saturating_sub(size);
                st.evictions += 1;
            }
        }
    }

    fn touch(st: &mut LocalCacheInner, key: &(String, String)) {
        if let Some(pos) = st.order.iter().position(|k| k == key) {
            if let Some(k) = st.order.remove(pos) {
                st.order.push_back(k);
            }
        }
    }

    pub fn maintain(&self) {
        let mut st = self.inner.lock().unwrap();
        while !st.entries.is_empty() && (st.bytes > st.capacity_bytes || !self.has_headroom()) {
            Self::evict_one(&mut st);
        }
    }

    pub fn remember(&self, origin: &str, digest: &str, source: &Path) {
        let Ok(size) = local_layer_data_bytes(source) else {
            return;
        };
        let mut st = self.inner.lock().unwrap();
        if st.capacity_bytes == 0 || size > st.capacity_bytes {
            return;
        }
        let key = (origin.to_string(), digest.to_string());
        if st.entries.contains_key(&key) {
            Self::touch(&mut st, &key);
            return;
        }
        while !st.entries.is_empty() && (st.bytes + size > st.capacity_bytes || !self.has_headroom()) {
            Self::evict_one(&mut st);
        }
        if !self.has_headroom() {
            return;
        }
        let target = self.root.join(format!("layer-{}.commit", random_hex32()));
        if fs::hard_link(source, &target).is_ok() {
            st.order.push_back(key.clone());
            st.entries.insert(key, (target, size));
            st.bytes += size;
        }
    }

    pub fn pin(&self, origin: &str, digest: &str, volume_root: &Path, mount_revision: i64) -> Option<PathBuf> {
        let mut st = self.inner.lock().unwrap();
        let key = (origin.to_string(), digest.to_string());
        let src = match st.entries.get(&key) {
            Some((p, _)) if self.has_headroom() => p.clone(),
            _ => {
                st.misses += 1;
                return None;
            }
        };
        let target = volume_root.join(format!("published-local-{mount_revision}-{}.commit", random_hex32()));
        if fs::hard_link(&src, &target).is_ok() {
            Self::touch(&mut st, &key);
            st.hits += 1;
            Some(target)
        } else {
            st.misses += 1;
            None
        }
    }

    pub fn paths(&self) -> Vec<PathBuf> {
        let st = self.inner.lock().unwrap();
        st.entries.values().map(|(p, _)| p.clone()).collect()
    }

    pub fn metrics(&self) -> Map<String, Value> {
        let st = self.inner.lock().unwrap();
        let mut m = Map::new();
        m.insert("published_local_cache_bytes".into(), Value::from(st.bytes));
        m.insert("published_local_cache_entries".into(), Value::from(st.entries.len() as u64));
        m.insert("published_local_cache_hits".into(), Value::from(st.hits));
        m.insert("published_local_cache_misses".into(), Value::from(st.misses));
        m.insert("published_local_cache_evictions".into(), Value::from(st.evictions));
        m
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LocalCompactionManifest {
    version: u32,
    owner: Value,
    sources: Vec<String>,
    start: usize,
    output: String,
    size: u64,
    digest: String,
}

type LoadFn = Arc<dyn Fn(&str) -> Result<Option<VolumeRecord>, StorageError> + Send + Sync>;
type RemoveFn = Arc<dyn Fn(&[PathBuf]) + Send + Sync>;

struct CompactorState {
    pending: HashMap<String, VolumeRecord>,
    running: bool,
    active_cancel: Option<(String, Arc<AtomicBool>)>,
    completed: u64,
    adopted: u64,
    failed: u64,
    deferred: u64,
    input_bytes: u64,
    output_bytes: u64,
    cancelled: u64,
    discarded_bytes: u64,
    volume_locks: HashMap<String, Arc<Mutex<()>>>,
}

/// Background unpublished local checkpoint compactor (1 stream per node,
/// adopted inside journaled mount/publish transitions, cancelled on delete).
pub struct LocalCheckpointCompactor {
    root: PathBuf,
    global_config: PathBuf,
    backend: Arc<dyn UblkBackend>,
    load: LoadFn,
    remove_layers: RemoveFn,
    max_layers: usize,
    max_delta_bytes: u64,
    timeout: Duration,
    state: Mutex<CompactorState>,
}

impl LocalCheckpointCompactor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        root: PathBuf,
        global_config: PathBuf,
        backend: Arc<dyn UblkBackend>,
        load: LoadFn,
        remove_layers: RemoveFn,
        max_layers: usize,
        max_delta_bytes: u64,
        timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            root,
            global_config,
            backend,
            load,
            remove_layers,
            max_layers,
            max_delta_bytes,
            timeout,
            state: Mutex::new(CompactorState {
                pending: HashMap::new(),
                running: false,
                active_cancel: None,
                completed: 0,
                adopted: 0,
                failed: 0,
                deferred: 0,
                input_bytes: 0,
                output_bytes: 0,
                cancelled: 0,
                discarded_bytes: 0,
                volume_locks: HashMap::new(),
            }),
        })
    }

    pub fn metrics(&self) -> Map<String, Value> {
        let st = self.state.lock().unwrap();
        let mut m = Map::new();
        m.insert("local_compaction_active".into(), Value::from(u64::from(st.active_cancel.is_some())));
        m.insert("local_compaction_paced_ms".into(), Value::from(0u64));
        m.insert("local_compaction_waiting".into(), Value::from(st.pending.len() as u64));
        m.insert("local_compaction_completed".into(), Value::from(st.completed));
        m.insert("local_compaction_adopted".into(), Value::from(st.adopted));
        m.insert("local_compaction_failed".into(), Value::from(st.failed));
        m.insert("local_compaction_deferred".into(), Value::from(st.deferred));
        m.insert("local_compaction_input_bytes".into(), Value::from(st.input_bytes));
        m.insert("local_compaction_output_bytes".into(), Value::from(st.output_bytes));
        m.insert("local_compaction_cancelled".into(), Value::from(st.cancelled));
        m.insert("local_compaction_discarded_bytes".into(), Value::from(st.discarded_bytes));
        m
    }

    pub fn submit(self: &Arc<Self>, record: VolumeRecord) {
        if record.sealed_layer_paths.len() < 2 || !self.backend.supports_compacted_export() {
            return;
        }
        let Ok(mut st) = self.state.try_lock() else {
            return;
        };
        st.pending.insert(record.volume_id.clone(), record);
        if !st.running {
            st.running = true;
            let this = self.clone();
            let _ = thread::Builder::new()
                .name("local-checkpoint-compaction".into())
                .spawn(move || this.run_loop());
        }
    }

    pub fn cancel(&self, volume_id: &str) {
        let mut st = self.state.lock().unwrap();
        st.pending.remove(volume_id);
        if let Some((active_id, flag)) = &st.active_cancel {
            if active_id == volume_id {
                flag.store(true, Ordering::SeqCst);
            }
        }
    }

    fn volume_lock(&self, volume_id: &str) -> Arc<Mutex<()>> {
        let mut st = self.state.lock().unwrap();
        st.volume_locks
            .entry(volume_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn manifest_path(&self, volume_id: &str) -> PathBuf {
        self.root.join(volume_id).join("local-compaction.json")
    }

    fn read_manifest(&self, volume_id: &str) -> Option<LocalCompactionManifest> {
        let raw = fs::read_to_string(self.manifest_path(volume_id)).ok()?;
        let m: LocalCompactionManifest = serde_json::from_str(&raw).ok()?;
        let out = Path::new(&m.output);
        if m.version != 1
            || out.parent() != Some(self.root.join(volume_id).as_path())
            || !out.file_name().and_then(|n| n.to_str()).unwrap_or("").starts_with("local-compact-")
            || out.extension().and_then(|e| e.to_str()) != Some("commit")
            || m.sources.is_empty()
            || m.start >= m.sources.len()
            || m.size == 0
        {
            return None;
        }
        Some(m)
    }

    fn matches_prefix(record: &VolumeRecord, owner: &Value, sources: &[String]) -> bool {
        record.owner().to_json_value() == *owner
            && !matches!(record.state, VolumeState::Deleted | VolumeState::Deleting | VolumeState::Error)
            && record.sealed_layer_paths.len() >= sources.len()
            && record.sealed_layer_paths[..sources.len()] == sources[..]
    }

    pub fn cleanup_abandoned(&self, record: &VolumeRecord) {
        let vol_root = self.root.join(&record.volume_id);
        let Ok(entries) = fs::read_dir(&vol_root) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name();
            if !name.to_string_lossy().starts_with(".local-compact-") || !path.is_dir() {
                continue;
            }
            let Ok(lock_file) = OpenOptions::new().create(true).append(true).open(path.join(".lock")) else {
                continue;
            };
            if unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                continue;
            }
            if let Ok(Some(current)) = (self.load)(&record.volume_id) {
                if let Ok(out_name) = fs::read_to_string(path.join("output-name")) {
                    let output = vol_root.join(out_name.trim());
                    let ready = self.read_manifest(&record.volume_id);
                    let out_str = output.to_string_lossy().into_owned();
                    let tracked = current.sealed_layer_paths.contains(&out_str)
                        || current.cached_layer_paths.contains(&out_str)
                        || ready.as_ref().is_some_and(|m| m.output == out_str);
                    if !tracked && out_name.trim().starts_with("local-compact-") && out_name.trim().ends_with(".commit") {
                        let _ = fs::remove_file(&output);
                    }
                }
            }
            let _ = fs::remove_dir_all(&path);
        }
    }

    pub fn adopt<F>(&self, record: VolumeRecord, persist: F) -> VolumeRecord
    where
        F: FnOnce(VolumeRecord) -> Result<(), StorageError>,
    {
        if !matches!(record.state, VolumeState::Acquiring | VolumeState::Publishing) {
            return record;
        }
        let vlock = self.volume_lock(&record.volume_id);
        let Ok(_guard) = vlock.try_lock() else {
            return record;
        };
        let Some(cand) = self.read_manifest(&record.volume_id) else {
            return record;
        };
        if !Self::matches_prefix(&record, &cand.owner, &cand.sources) {
            return record;
        }
        let Ok(meta) = fs::metadata(&cand.output) else {
            return record;
        };
        if meta.len() != cand.size {
            return record;
        }
        let end = cand.sources.len();
        let start = cand.start;
        let obsolete: Vec<String> = record.sealed_layer_paths[start..end].to_vec();
        let mut updated = record.clone();
        let mut new_sealed = Vec::with_capacity(record.sealed_layer_paths.len() - obsolete.len() + 1);
        new_sealed.extend_from_slice(&record.sealed_layer_paths[..start]);
        new_sealed.push(cand.output);
        new_sealed.extend_from_slice(&record.sealed_layer_paths[end..]);
        updated.sealed_layer_paths = new_sealed;
        let mut seen: HashSet<String> = updated.cached_layer_paths.iter().cloned().collect();
        for p in &obsolete {
            if seen.insert(p.clone()) {
                updated.cached_layer_paths.push(p.clone());
            }
        }
        if persist(updated.clone()).is_err() {
            return record;
        }
        self.state.lock().unwrap().adopted += 1;
        let _ = fs::remove_file(self.manifest_path(&record.volume_id));
        let obsolete_paths: Vec<PathBuf> = obsolete.into_iter().map(PathBuf::from).collect();
        (self.remove_layers)(&obsolete_paths);
        updated
    }

    fn run_loop(&self) {
        loop {
            let (volume_id, record, cancel_flag) = {
                let mut st = self.state.lock().unwrap();
                let Some(vol_id) = st.pending.keys().next().cloned() else {
                    st.running = false;
                    st.active_cancel = None;
                    return;
                };
                let rec = st.pending.remove(&vol_id).unwrap();
                let flag = Arc::new(AtomicBool::new(false));
                st.active_cancel = Some((vol_id.clone(), flag.clone()));
                (vol_id, rec, flag)
            };
            let current = (self.load)(&volume_id).ok().flatten();
            if let Some(cur) = current {
                if Self::matches_prefix(&cur, &record.owner().to_json_value(), &record.sealed_layer_paths)
                    && cur.state != VolumeState::Publishing
                {
                    self.compact_one(&cur, &cancel_flag);
                }
            }
            self.state.lock().unwrap().active_cancel = None;
        }
    }

    fn compact_one(&self, record: &VolumeRecord, cancel_flag: &Arc<AtomicBool>) {
        let paths = record.sealed_layer_paths.clone();
        if paths.len() < 2 {
            return;
        }
        let manifest_path = self.manifest_path(&record.volume_id);
        let vol_root = self.root.join(&record.volume_id);
        let vlock = self.volume_lock(&record.volume_id);
        {
            let _g = vlock.lock().unwrap();
            if let Some(ready) = self.read_manifest(&record.volume_id) {
                let intact = fs::metadata(&ready.output).map(|m| m.len() == ready.size).unwrap_or(false);
                if Self::matches_prefix(record, &ready.owner, &ready.sources) && intact {
                    return;
                }
                if !record.sealed_layer_paths.contains(&ready.output)
                    && !record.cached_layer_paths.contains(&ready.output)
                {
                    (self.remove_layers)(&[PathBuf::from(&ready.output)]);
                }
                let _ = fs::remove_file(&manifest_path);
            }
        }
        let sizes: Vec<u64> = match paths.iter().map(|p| local_layer_data_bytes(Path::new(p))).collect() {
            Ok(s) => s,
            Err(_) => {
                self.state.lock().unwrap().failed += 1;
                return;
            }
        };
        let Some(start) = snapshot_compaction_start(
            &sizes,
            self.max_layers,
            self.max_delta_bytes,
            record.published_layers.is_empty(),
            false,
        ) else {
            return;
        };
        let estimate: u64 = sizes[start..].iter().copied().sum();
        let reserve: u64 = 256 * 1024 * 1024;
        let Ok((_, free)) = disk_usage(&vol_root) else {
            self.state.lock().unwrap().deferred += 1;
            return;
        };
        let budget = (estimate.saturating_mul(2).saturating_add(64 * 1024 * 1024)).min(free.saturating_sub(reserve));
        if budget < estimate {
            self.state.lock().unwrap().deferred += 1;
            return;
        }

        let output = vol_root.join(format!("local-compact-{}.commit", random_hex32()));
        let work = vol_root.join(format!(".local-compact-{}", random_hex32()));
        if fs::create_dir_all(&work).is_err() {
            return;
        }
        let _lock_file = OpenOptions::new().create_new(true).write(true).open(work.join(".lock")).ok();
        if let Some(ref lf) = _lock_file {
            let _ = unsafe { libc::flock(lf.as_raw_fd(), libc::LOCK_EX) };
        }
        let _ = fs::write(work.join("output-name"), output.file_name().unwrap().to_string_lossy().as_bytes());
        let mut inputs = Vec::new();
        for (idx, p) in paths[start..].iter().enumerate() {
            let pinned = work.join(format!("input-{idx}.commit"));
            if fs::hard_link(p, &pinned).is_err() {
                let _ = fs::remove_dir_all(&work);
                return;
            }
            inputs.push(json!({"file": pinned.to_string_lossy()}));
        }
        let source_cfg = work.join("source.json");
        let _ = fs::write(
            &source_cfg,
            serde_json::to_vec(&json!({"lowers": inputs, "upper": {}, "resultFile": "", "repoBlobUrl": ""})).unwrap(),
        );

        let owner_val = record.owner().to_json_value();
        let vol_id = record.volume_id.clone();
        let load = self.load.clone();
        let paths_check = paths.clone();
        let cf = cancel_flag.clone();
        let check_current = move || -> Result<(), StorageError> {
            if cf.load(Ordering::SeqCst) {
                return Err(StorageError::Conflict("local compaction cancelled by deletion".into()));
            }
            let cur = (load)(&vol_id)?;
            let valid = cur.as_ref().is_some_and(|c| {
                Self::matches_prefix(c, &owner_val, &paths_check) && c.state != VolumeState::Publishing
            });
            if !valid {
                return Err(StorageError::Conflict("local compaction inputs superseded".into()));
            }
            Ok(())
        };

        let out_file = match OpenOptions::new().create_new(true).write(true).open(&output) {
            Ok(f) => f,
            Err(_) => {
                let _ = fs::remove_dir_all(&work);
                return;
            }
        };
        let out_writer = Mutex::new((out_file, 0u64));
        let backend = self.backend.clone();
        let global_cfg = self.global_config.clone();
        let src_cfg_clone = source_cfg.clone();
        let cf_prog = cancel_flag.clone();
        let last_prog = Arc::new(Mutex::new(Instant::now()));
        let last_prog_cb = last_prog.clone();

        let export_res = consume_export_stream(
            &self.root,
            1024 * 1024,
            self.timeout,
            move |sock| {
                let progress = || -> Result<Instant, StorageError> {
                    if cf_prog.load(Ordering::SeqCst) {
                        return Err(StorageError::Conflict("local compaction cancelled".into()));
                    }
                    Ok(*last_prog_cb.lock().unwrap())
                };
                backend.export_compacted_image(&src_cfg_clone, &global_cfg, sock, Some(&progress))
            },
            &check_current,
            |chunk| {
                *last_prog.lock().unwrap() = Instant::now();
                let mut guard = out_writer.lock().unwrap();
                let next_written = guard.1 + chunk.len() as u64;
                let free_now = disk_usage(&vol_root).map(|(_, f)| f).unwrap_or(0);
                if next_written > budget || free_now.saturating_sub(chunk.len() as u64) < reserve {
                    return Err(StorageError::Node("local compaction output exceeds available maintenance space".into()));
                }
                guard.0.write_all(chunk).map_err(|e| StorageError::Node(e.to_string()))?;
                guard.1 = next_written;
                Ok(())
            },
        );

        let (file, written) = out_writer.into_inner().unwrap();
        let mut committed = false;
        if let Ok(desc) = export_res {
            if file.sync_all().is_ok() {
                drop(file);
                let payload = LocalCompactionManifest {
                    version: 1,
                    owner: record.owner().to_json_value(),
                    sources: paths,
                    start,
                    output: output.to_string_lossy().into_owned(),
                    size: desc.size,
                    digest: desc.digest,
                };
                let staged = work.join("ready.json");
                if let Ok(mut f) = File::create(&staged) {
                    if serde_json::to_writer(&mut f, &payload).is_ok() && f.sync_all().is_ok() {
                        drop(f);
                        let _g = vlock.lock().unwrap();
                        if check_current().is_ok() && fs::rename(&staged, &manifest_path).is_ok() {
                            committed = true;
                            let mut st = self.state.lock().unwrap();
                            st.completed += 1;
                            st.input_bytes += estimate;
                            st.output_bytes += desc.size;
                        }
                    }
                }
            }
        } else {
            let mut st = self.state.lock().unwrap();
            if cancel_flag.load(Ordering::SeqCst) {
                st.cancelled += 1;
                st.deferred += 1;
            } else {
                st.failed += 1;
            }
        }
        if !committed {
            let _ = fs::remove_file(&output);
            self.state.lock().unwrap().discarded_bytes += written;
        }
        let _ = fs::remove_dir_all(&work);
    }
}
