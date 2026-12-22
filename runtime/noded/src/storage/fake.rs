//! Directory-backed fake ublk backend & host filesystem operations for
//! `LocalFleet` scenario tests (replaces Python `tests/harness/storage.py`).
//!
//! Models hardlink COW snapshots, inode preservation across park/wake,
//! exclusive device ownership, and an optional file-based hold gate
//! for mount and release crash tests.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::host::StorageHost;
use super::ublk::{SealedLayerDescriptor, UblkBackend, UblkDevice, UblkDeviceOwner};
use super::{StorageError, random_hex32};
use crate::memory_backing::{MemoryQuota, Result as QuotaResult};

/// LocalFleet keeps real allocation journals and directories on a non-XFS host.
pub(crate) struct FakeMemoryQuota;

impl MemoryQuota for FakeMemoryQuota {
    fn validate_root(&mut self, _: &Path) -> QuotaResult<()> { Ok(()) }
    fn validate_active_root(&self, _: &Path, _: bool) -> QuotaResult<()> { Ok(()) }
    fn provision(&self, _: &Path, _: i64, _: i64) -> QuotaResult<()> { Ok(()) }
    fn validate_project(&self, _: &Path, _: i64) -> QuotaResult<()> { Ok(()) }
}

const LAYER_FORMAT: &str = "fake-storage-layer-v1";
const SEALED: &str = ".fake-sealed";

#[derive(Clone, Serialize, Deserialize)]
struct FakeDevice {
    device_id: i64,
    owner_id: String,
    volume_root: PathBuf,
    image_config_path: PathBuf,
    virtual_size: u64,
    filesystem_bytes: u64,
}

impl FakeDevice {
    fn path(&self) -> PathBuf {
        PathBuf::from(format!("/dev/ublkb{}", self.device_id))
    }

    fn content(&self) -> PathBuf {
        self.volume_root.join(format!(".fake-device-{}", self.device_id))
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct FakeState {
    next_device_id: i64,
    devices: HashMap<i64, FakeDevice>,
    mounts: HashMap<PathBuf, PathBuf>, // mount_target -> device_path
}

#[derive(Clone)]
pub struct FakeDirectoryStorage {
    runtime_root: PathBuf,
    hold_dir: Option<PathBuf>,
    state: Arc<Mutex<FakeState>>,
}

impl FakeDirectoryStorage {
    pub fn new(runtime_root: PathBuf, hold_dir: Option<PathBuf>) -> Self {
        let state_path = runtime_root.join(".fake-state.json");
        let loaded = fs::read(&state_path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<FakeState>(&raw).ok())
            .unwrap_or_else(|| FakeState {
                next_device_id: 1,
                devices: HashMap::new(),
                mounts: HashMap::new(),
            });
        Self {
            runtime_root,
            hold_dir,
            state: Arc::new(Mutex::new(loaded)),
        }
    }

    fn persist_state(&self, st: &FakeState) {
        if fs::create_dir_all(&self.runtime_root).is_err() {
            return;
        }
        let target = self.runtime_root.join(".fake-state.json");
        let tmp = self.runtime_root.join(format!(".fake-state.json.tmp.{}", std::process::id()));
        if let Ok(bytes) = serde_json::to_vec(st) {
            if fs::write(&tmp, &bytes).is_ok() {
                let _ = fs::rename(&tmp, &target);
            }
        }
    }

    fn wait_hold(&self, op: &str) {
        let Some(dir) = &self.hold_dir else {
            return;
        };
        let hold_file = dir.join(format!("{op}.hold"));
        if !hold_file.exists() {
            return;
        }
        let _ = fs::write(dir.join(format!("{op}.reached")), b"1");
        let deadline = Instant::now() + Duration::from_secs(30);
        while hold_file.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn hardlink_tree(source: &Path, target: &Path) -> Result<(), StorageError> {
    let src_meta = fs::symlink_metadata(source)
        .map_err(|e| StorageError::Node(format!("lstat {}: {e}", source.display())))?;
    fs::create_dir(target)
        .map_err(|e| StorageError::Node(format!("mkdir {}: {e}", target.display())))?;
    let _ = fs::set_permissions(target, fs::Permissions::from_mode(src_meta.permissions().mode() & 0o7777));
    for entry in fs::read_dir(source).map_err(|e| StorageError::Node(e.to_string()))? {
        let entry = entry.map_err(|e| StorageError::Node(e.to_string()))?;
        let child = entry.path();
        let dst = target.join(entry.file_name());
        let info = fs::symlink_metadata(&child).map_err(|e| StorageError::Node(e.to_string()))?;
        if info.file_type().is_dir() {
            hardlink_tree(&child, &dst)?;
        } else if info.file_type().is_symlink() {
            let link = fs::read_link(&child).map_err(|e| StorageError::Node(e.to_string()))?;
            std::os::unix::fs::symlink(link, &dst).map_err(|e| StorageError::Node(e.to_string()))?;
        } else {
            fs::hard_link(&child, &dst).map_err(|e| StorageError::Node(e.to_string()))?;
        }
    }
    Ok(())
}

impl UblkBackend for FakeDirectoryStorage {
    fn get_features(&self) -> Result<i64, StorageError> {
        Ok(0)
    }

    fn create_runtime_device(
        &self,
        source_image_config: &Path,
        _global_config: &Path,
        runtime_dir: &Path,
        virtual_size: u64,
        owner_id: &str,
        _upper_mode: &str,
    ) -> Result<UblkDevice, StorageError> {
        let mut st = self.state.lock().unwrap();
        if let Some(existing) = st.devices.values_mut().find(|d| d.owner_id == owner_id) {
            existing.virtual_size = virtual_size;
            return Ok(UblkDevice {
                device_id: existing.device_id,
                device_path: existing.path(),
                virtual_size: existing.virtual_size,
                image_config_path: existing.image_config_path.clone(),
            });
        }
        let volume_root = runtime_dir
            .parent()
            .ok_or_else(|| StorageError::Node("invalid runtime_dir".into()))?
            .to_path_buf();
        if volume_root.parent() != Some(self.runtime_root.as_path()) {
            return Err(StorageError::Node("runtime device escaped the storage runtime root".into()));
        }
        let device_id = st.next_device_id;
        st.next_device_id += 1;
        let image_config_path = runtime_dir.join("image.json");
        let dev = FakeDevice {
            device_id,
            owner_id: owner_id.to_string(),
            volume_root: volume_root.clone(),
            image_config_path: image_config_path.clone(),
            virtual_size,
            filesystem_bytes: virtual_size,
        };
        let raw_cfg = fs::read_to_string(source_image_config)
            .map_err(|e| StorageError::Node(format!("read source config: {e}")))?;
        let parsed: Value = serde_json::from_str(&raw_cfg)
            .map_err(|e| StorageError::Node(format!("parse source config: {e}")))?;
        let lowers = parsed.get("lowers").and_then(Value::as_array).cloned().unwrap_or_default();
        fs::create_dir_all(runtime_dir).map_err(|e| StorageError::Node(e.to_string()))?;
        fs::write(&image_config_path, serde_json::to_vec(&json!({"fake_device": device_id, "lowers": lowers})).unwrap())
            .map_err(|e| StorageError::Node(e.to_string()))?;
        if let Some(last_lower) = lowers.last() {
            let file_path = last_lower
                .get("file")
                .and_then(Value::as_str)
                .ok_or_else(|| StorageError::Node("published storage layers are not modeled in fake backend".into()))?;
            let layer: Value = serde_json::from_str(
                &fs::read_to_string(file_path).map_err(|e| StorageError::Node(e.to_string()))?,
            )
            .map_err(|e| StorageError::Node(e.to_string()))?;
            let marker = fs::read_to_string(volume_root.join(format!("{SEALED}.id")))
                .map_err(|e| StorageError::Node(e.to_string()))?;
            if layer.get("format").and_then(Value::as_str) != Some(LAYER_FORMAT)
                || layer.get("seal").and_then(Value::as_str) != Some(marker.trim())
            {
                return Err(StorageError::Node("only the newest sealed layer can be mounted".into()));
            }
            hardlink_tree(&volume_root.join(SEALED), &dev.content())?;
        } else {
            fs::create_dir_all(dev.content()).map_err(|e| StorageError::Node(e.to_string()))?;
        }
        let desc = UblkDevice {
            device_id: dev.device_id,
            device_path: dev.path(),
            virtual_size: dev.virtual_size,
            image_config_path: dev.image_config_path.clone(),
        };
        st.devices.insert(device_id, dev);
        self.persist_state(&st);
        Ok(desc)
    }

    fn list_runtime_device_owners(&self) -> Result<Vec<UblkDeviceOwner>, StorageError> {
        let st = self.state.lock().unwrap();
        Ok(st
            .devices
            .values()
            .map(|d| UblkDeviceOwner {
                owner_id: d.owner_id.clone(),
                device_id: d.device_id,
                device_path: d.path(),
                image_config_path: d.image_config_path.clone(),
            })
            .collect())
    }

    fn restack_snapshot(
        &self,
        device_id: i64,
        output_layer_path: &Path,
    ) -> Result<Option<SealedLayerDescriptor>, StorageError> {
        let (live, volume_root) = {
            let st = self.state.lock().unwrap();
            let dev = st
                .devices
                .get(&device_id)
                .ok_or_else(|| StorageError::Node(format!("fake block device {device_id} is missing")))?;
            let dev_path = dev.path();
            let live = st
                .mounts
                .iter()
                .find(|(_, d)| **d == dev_path)
                .map(|(t, _)| t.clone())
                .unwrap_or_else(|| dev.content());
            (live, dev.volume_root.clone())
        };
        let seal = random_hex32();
        let staging = volume_root.join(format!("{SEALED}.new-{seal}"));
        hardlink_tree(&live, &staging)?;
        let retired = volume_root.join(format!("{SEALED}.old-{seal}"));
        let target = volume_root.join(SEALED);
        if target.exists() {
            let _ = fs::rename(&target, &retired);
        }
        fs::rename(&staging, &target).map_err(|e| StorageError::Node(e.to_string()))?;
        fs::write(volume_root.join(format!("{SEALED}.id")), format!("{seal}\n"))
            .map_err(|e| StorageError::Node(e.to_string()))?;
        let _ = fs::remove_dir_all(&retired);
        let payload = serde_json::to_vec(&json!({"format": LAYER_FORMAT, "seal": seal})).unwrap();
        fs::write(output_layer_path, payload).map_err(|e| StorageError::Node(e.to_string()))?;
        Ok(None)
    }

    fn export_dense_layer(&self, _: &Path, _: &Path) -> Result<SealedLayerDescriptor, StorageError> {
        Err(StorageError::Node("fake backend does not implement dense export".into()))
    }

    fn export_compacted_image(
        &self,
        _: &Path,
        _: &Path,
        _: &Path,
        _: Option<&(dyn Fn() -> Result<Instant, StorageError> + Send + Sync)>,
    ) -> Result<SealedLayerDescriptor, StorageError> {
        Err(StorageError::Node("fake backend does not implement compacted export".into()))
    }

    fn delete(&self, device_id: i64) -> Result<(), StorageError> {
        self.release(device_id)
    }

    fn release(&self, device_id: i64) -> Result<(), StorageError> {
        self.wait_hold("release");
        let content = {
            let mut st = self.state.lock().unwrap();
            let dev = st
                .devices
                .get(&device_id)
                .ok_or_else(|| StorageError::Node(format!("fake block device {device_id} is missing")))?;
            let dev_path = dev.path();
            if st.mounts.values().any(|d| *d == dev_path) {
                return Err(StorageError::Node("cannot release a mounted fake device".into()));
            }
            let content = dev.content();
            st.devices.remove(&device_id);
            self.persist_state(&st);
            content
        };
        let _ = fs::remove_dir_all(content);
        Ok(())
    }

    fn supports_compacted_export(&self) -> bool {
        false
    }
}

impl StorageHost for FakeDirectoryStorage {
    fn device_is_unused(&self, device: &Path) -> bool {
        let st = self.state.lock().unwrap();
        !st.mounts.values().any(|d| d.as_path() == device)
    }

    fn format_xfs(&self, device: &Path, size_bytes: Option<u64>) -> Result<(), StorageError> {
        let mut st = self.state.lock().unwrap();
        if st.mounts.values().any(|d| d.as_path() == device) {
            return Err(StorageError::Node("cannot format a mounted fake device".into()));
        }
        let dev = st
            .devices
            .values_mut()
            .find(|d| d.path() == device)
            .ok_or_else(|| StorageError::Node(format!("unknown fake block device: {}", device.display())))?;
        let _ = fs::remove_dir_all(dev.content());
        fs::create_dir_all(dev.content()).map_err(|e| StorageError::Node(e.to_string()))?;
        dev.filesystem_bytes = size_bytes.unwrap_or(dev.virtual_size);
        self.persist_state(&st);
        Ok(())
    }

    fn grow_xfs(&self, target: &Path, size_bytes: u64) -> Result<(), StorageError> {
        let mut st = self.state.lock().unwrap();
        let dev_path = st
            .mounts
            .get(target)
            .cloned()
            .ok_or_else(|| StorageError::Node("target not mounted".into()))?;
        let dev = st
            .devices
            .values_mut()
            .find(|d| d.path() == dev_path)
            .ok_or_else(|| StorageError::Node("unknown fake block device".into()))?;
        dev.filesystem_bytes = size_bytes;
        self.persist_state(&st);
        Ok(())
    }

    fn trim(&self, target: &Path) -> Result<(), StorageError> {
        self.sync(target)
    }

    fn filesystem_bytes(&self, target: &Path) -> Result<u64, StorageError> {
        let st = self.state.lock().unwrap();
        let dev_path = st
            .mounts
            .get(target)
            .ok_or_else(|| StorageError::Node("target not mounted".into()))?;
        let dev = st
            .devices
            .values()
            .find(|d| d.path() == *dev_path)
            .ok_or_else(|| StorageError::Node("unknown fake block device".into()))?;
        Ok(dev.filesystem_bytes)
    }

    fn mount(&self, device: &Path, target: &Path) -> Result<(), StorageError> {
        self.wait_hold("mount");
        let mut st = self.state.lock().unwrap();
        if st.mounts.contains_key(target) || st.mounts.values().any(|d| d.as_path() == device) {
            return Err(StorageError::Node("fake device or mountpoint is already mounted".into()));
        }
        let content = st
            .devices
            .values()
            .find(|d| d.path() == device)
            .ok_or_else(|| StorageError::Node(format!("unknown fake block device: {}", device.display())))?
            .content();
        if !target.is_dir() || fs::read_dir(target).map(|mut it| it.next().is_some()).unwrap_or(true) {
            return Err(StorageError::Node(format!("fake mountpoint must be an empty directory: {}", target.display())));
        }
        for entry in fs::read_dir(&content).map_err(|e| StorageError::Node(e.to_string()))? {
            let entry = entry.map_err(|e| StorageError::Node(e.to_string()))?;
            fs::rename(entry.path(), target.join(entry.file_name()))
                .map_err(|e| StorageError::Node(e.to_string()))?;
        }
        st.mounts.insert(target.to_path_buf(), device.to_path_buf());
        self.persist_state(&st);
        Ok(())
    }

    fn sync(&self, target: &Path) -> Result<(), StorageError> {
        if !self.is_mounted(target) {
            return Err(StorageError::Node(format!("cannot sync an unmounted fake filesystem: {}", target.display())));
        }
        Ok(())
    }

    fn freeze(&self, target: &Path) -> Result<(), StorageError> {
        self.sync(target)
    }

    fn unfreeze(&self, target: &Path) -> Result<(), StorageError> {
        self.sync(target)
    }

    fn unmount(&self, target: &Path) -> Result<(), StorageError> {
        let mut st = self.state.lock().unwrap();
        let dev_path = st
            .mounts
            .remove(target)
            .ok_or_else(|| StorageError::Node(format!("fake mountpoint is not mounted: {}", target.display())))?;
        let content = st
            .devices
            .values()
            .find(|d| d.path() == dev_path)
            .ok_or_else(|| StorageError::Node("unknown fake block device".into()))?
            .content();
        for entry in fs::read_dir(target).map_err(|e| StorageError::Node(e.to_string()))? {
            let entry = entry.map_err(|e| StorageError::Node(e.to_string()))?;
            fs::rename(entry.path(), content.join(entry.file_name()))
                .map_err(|e| StorageError::Node(e.to_string()))?;
        }
        self.persist_state(&st);
        Ok(())
    }

    fn detach(&self, target: &Path) -> Result<(), StorageError> {
        self.unmount(target)
    }

    fn is_mounted(&self, target: &Path) -> bool {
        self.state.lock().unwrap().mounts.contains_key(target)
    }

    fn ublk_device_ids(&self) -> HashSet<i64> {
        self.state.lock().unwrap().devices.keys().copied().collect()
    }
}
