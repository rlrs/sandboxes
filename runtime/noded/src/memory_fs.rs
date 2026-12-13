//! Provision one owned, direct-I/O XFS memory filesystem (and optional bounded
//! tmpfs application-memory mount) on a fresh sandbox worker.
//!
//! Existing worker data is never moved, covered, or formatted. The durable
//! receipt names an exact newly-created image inode; an ambiguous interrupted
//! format stops bootstrap. Ordinary restarts reattach that inode without
//! formatting it again.

use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryFsError(pub String);

impl std::fmt::Display for MemoryFsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MemoryFsError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountInfo {
    pub target: String,
    pub source: String,
    pub fstype: String,
    pub options: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FsStats {
    pub blocks: u64,
    pub bavail: u64,
    pub frsize: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryFsReceipt {
    pub schema: u32,
    pub phase: String,
    pub image: String,
    pub mount_root: String,
    pub capacity_bytes: u64,
    pub image_bytes: u64,
    pub device: u64,
    pub inode: u64,
    pub uuid: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProvisionResult {
    External { mount_root: String },
    Managed(MemoryFsReceipt),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RamFsReceipt {
    pub schema: u32,
    pub mount_root: String,
    pub capacity_bytes: u64,
    pub noswap: bool,
}

/// System operations boundary so unit tests can exercise every failure path
/// without root privileges or real loop/XFS devices.
pub trait SystemOps {
    fn euid(&self) -> u32;
    fn run(&self, argv: &[&str]) -> Result<String, MemoryFsError>;
    fn statvfs(&self, path: &Path) -> Result<FsStats, MemoryFsError>;
    fn read_meminfo(&self) -> Result<String, MemoryFsError>;
    fn check_private(&self, path: &Path, directory: bool) -> Result<fs::Metadata, MemoryFsError>;
    fn validate_xfs_quota_root(&self, root: &Path) -> Result<(), MemoryFsError>;
}

pub struct RealSystem;

impl SystemOps for RealSystem {
    fn euid(&self) -> u32 {
        unsafe { libc::geteuid() }
    }

    fn run(&self, argv: &[&str]) -> Result<String, MemoryFsError> {
        let (prog, args) = argv
            .split_first()
            .ok_or_else(|| MemoryFsError("empty command".into()))?;
        let out = Command::new(prog)
            .args(args)
            .output()
            .map_err(|e| MemoryFsError(format!("{prog} failed to start: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(MemoryFsError(format!(
                "{prog} exited with {}: {stderr}",
                out.status
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    fn statvfs(&self, path: &Path) -> Result<FsStats, MemoryFsError> {
        let cpath = CString::new(path.as_os_str().as_encoded_bytes())
            .map_err(|_| MemoryFsError(format!("invalid path: {}", path.display())))?;
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statvfs(cpath.as_ptr(), &mut st) };
        if rc != 0 {
            return Err(MemoryFsError(format!(
                "statvfs({}) failed: {}",
                path.display(),
                std::io::Error::last_os_error()
            )));
        }
        Ok(FsStats {
            blocks: st.f_blocks as u64,
            bavail: st.f_bavail as u64,
            frsize: st.f_frsize as u64,
        })
    }

    fn read_meminfo(&self) -> Result<String, MemoryFsError> {
        fs::read_to_string("/proc/meminfo")
            .map_err(|e| MemoryFsError(format!("cannot read /proc/meminfo: {e}")))
    }

    fn check_private(&self, path: &Path, directory: bool) -> Result<fs::Metadata, MemoryFsError> {
        let meta = fs::symlink_metadata(path)
            .map_err(|e| MemoryFsError(format!("lstat({}) failed: {e}", path.display())))?;
        let ft = meta.file_type();
        let correct_type = if directory { ft.is_dir() } else { ft.is_file() };
        if !correct_type || meta.uid() != self.euid() || (meta.mode() & 0o077) != 0 {
            return Err(MemoryFsError(format!(
                "memory filesystem ownership is invalid: {}",
                path.display()
            )));
        }
        Ok(meta)
    }

    fn validate_xfs_quota_root(&self, root: &Path) -> Result<(), MemoryFsError> {
        let root_str = path_str(root)?;
        let out = self.run(&["findmnt", "-n", "-o", "FSTYPE,OPTIONS", "--target", root_str])?;
        let parts: Vec<&str> = out.split_whitespace().collect();
        if parts.len() != 2
            || parts[0] != "xfs"
            || !has_option(parts[1], &["prjquota", "pquota"])
        {
            return Err(MemoryFsError(
                "memory backing requires an XFS project-quota filesystem".into(),
            ));
        }
        let target = self.run(&["findmnt", "-n", "-o", "TARGET", "--target", root_str])?;
        if !Path::new(&target).is_absolute() {
            return Err(MemoryFsError("memory backing mountpoint is invalid".into()));
        }
        Ok(())
    }
}

fn path_str(path: &Path) -> Result<&str, MemoryFsError> {
    path.to_str()
        .ok_or_else(|| MemoryFsError(format!("non-UTF-8 path: {}", path.display())))
}

fn has_option(options: &str, wanted: &[&str]) -> bool {
    options.split(',').any(|opt| wanted.contains(&opt))
}

fn is_valid_uuid_v4_or_standard(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (i, &b) in bytes.iter().enumerate() {
        if matches!(i, 8 | 13 | 18 | 23) {
            if b != b'-' {
                return false;
            }
        } else if !matches!(b, b'0'..=b'9' | b'a'..=b'f') {
            return false;
        }
    }
    true
}

pub fn random_uuid_v4() -> Result<String, MemoryFsError> {
    let mut b = [0u8; 16];
    let mut f = File::open("/dev/urandom")
        .map_err(|e| MemoryFsError(format!("cannot open /dev/urandom: {e}")))?;
    f.read_exact(&mut b)
        .map_err(|e| MemoryFsError(format!("cannot read /dev/urandom: {e}")))?;
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    ))
}

fn sync_directory(path: &Path) -> Result<(), MemoryFsError> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|e| MemoryFsError(format!("open dir {}: {e}", path.display())))?;
    file.sync_all()
        .map_err(|e| MemoryFsError(format!("fsync dir {}: {e}", path.display())))
}

fn save_receipt(path: &Path, receipt: &MemoryFsReceipt) -> Result<(), MemoryFsError> {
    let parent = path
        .parent()
        .ok_or_else(|| MemoryFsError("receipt has no parent directory".into()))?;
    let suffix = random_uuid_v4()?;
    let tmp = parent.join(format!(".memory-filesystem-{suffix}"));
    let write_res = (|| -> Result<(), MemoryFsError> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(|e| MemoryFsError(format!("create temp receipt: {e}")))?;
        let val = serde_json::to_value(receipt)
            .map_err(|e| MemoryFsError(format!("serialize receipt: {e}")))?;
        let body = format!("{}\n", crate::pyjson::dumps(&val));
        f.write_all(body.as_bytes())
            .map_err(|e| MemoryFsError(format!("write receipt: {e}")))?;
        f.sync_all()
            .map_err(|e| MemoryFsError(format!("fsync receipt: {e}")))?;
        drop(f);
        fs::rename(&tmp, path)
            .map_err(|e| MemoryFsError(format!("rename receipt: {e}")))?;
        sync_directory(parent)?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    write_res
}

fn query_mount(sys: &dyn SystemOps, path: &Path) -> Result<MountInfo, MemoryFsError> {
    let raw = sys.run(&[
        "findmnt",
        "-J",
        "-o",
        "TARGET,SOURCE,FSTYPE,OPTIONS",
        "--target",
        path_str(path)?,
    ])?;
    let parsed: Value =
        serde_json::from_str(&raw).map_err(|e| MemoryFsError(format!("invalid findmnt JSON: {e}")))?;
    let first = parsed
        .get("filesystems")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .ok_or_else(|| MemoryFsError("findmnt returned no filesystem entry".into()))?;
    serde_json::from_value(first.clone())
        .map_err(|e| MemoryFsError(format!("invalid findmnt entry: {e}")))
}

fn dir_has_entries(path: &Path) -> Result<bool, MemoryFsError> {
    let mut rd = fs::read_dir(path)
        .map_err(|e| MemoryFsError(format!("read_dir({}): {e}", path.display())))?;
    Ok(rd.next().transpose().map_err(|e| MemoryFsError(e.to_string()))?.is_some())
}

struct FileLock(File);

impl FileLock {
    fn acquire(path: &Path) -> Result<Self, MemoryFsError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .custom_flags(libc::O_NOFOLLOW)
            .mode(0o600)
            .open(path)
            .map_err(|e| MemoryFsError(format!("open lock {}: {e}", path.display())))?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc != 0 {
            return Err(MemoryFsError(format!(
                "flock({}) failed: {}",
                path.display(),
                std::io::Error::last_os_error()
            )));
        }
        Ok(Self(file))
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

pub fn provision_memory_filesystem(
    mount_root: &Path,
    hard_capacity_bytes: u64,
) -> Result<ProvisionResult, MemoryFsError> {
    provision_memory_filesystem_with(&RealSystem, mount_root, hard_capacity_bytes)
}

pub fn provision_memory_filesystem_with(
    sys: &dyn SystemOps,
    mount_root: &Path,
    hard_capacity_bytes: u64,
) -> Result<ProvisionResult, MemoryFsError> {
    let root_str = path_str(mount_root)?;
    if sys.euid() != 0 || !mount_root.is_absolute() || hard_capacity_bytes == 0 {
        return Err(MemoryFsError(
            "memory filesystem requires root, an absolute mount root and positive capacity".into(),
        ));
    }
    if root_str.chars().any(char::is_whitespace) {
        return Err(MemoryFsError(
            "memory filesystem mount path cannot contain whitespace".into(),
        ));
    }
    let parent = mount_root
        .parent()
        .ok_or_else(|| MemoryFsError("mount root has no parent".into()))?;
    sys.check_private(parent, true)?;
    if !mount_root.exists() {
        fs::create_dir(mount_root)
            .map_err(|e| MemoryFsError(format!("mkdir {}: {e}", mount_root.display())))?;
        fs::set_permissions(mount_root, fs::Permissions::from_mode(0o700))
            .map_err(|e| MemoryFsError(format!("chmod {}: {e}", mount_root.display())))?;
    }
    sys.check_private(mount_root, true)?;
    let _lock = FileLock::acquire(&parent.join("memory-filesystem.lock"))?;
    provision_locked(sys, mount_root, hard_capacity_bytes)
}

fn provision_locked(
    sys: &dyn SystemOps,
    mount_root: &Path,
    capacity: u64,
) -> Result<ProvisionResult, MemoryFsError> {
    let root_str = path_str(mount_root)?;
    let parent = mount_root
        .parent()
        .ok_or_else(|| MemoryFsError("mount root has no parent".into()))?;
    let image = parent.join("memory-backing.xfs");
    let image_str = path_str(&image)?;
    let receipt_path = parent.join("memory-filesystem.json");
    let overhead = (512 * 1024 * 1024u64).max(capacity.saturating_add(19) / 20);
    let image_size = capacity
        .saturating_add(overhead)
        .saturating_add(4095)
        / 4096
        * 4096;

    let mut mounted = query_mount(sys, mount_root)?;
    let mut record = if !receipt_path.exists() {
        if mounted.fstype == "xfs" && has_option(&mounted.options, &["pquota", "prjquota"]) {
            sys.validate_xfs_quota_root(mount_root)?;
            let space = sys.statvfs(mount_root)?;
            if space.blocks.saturating_mul(space.frsize) < capacity {
                return Err(MemoryFsError(
                    "preprovisioned memory filesystem is smaller than its budget".into(),
                ));
            }
            return Ok(ProvisionResult::External {
                mount_root: root_str.to_string(),
            });
        }
        let nested = sys.run(&["findmnt", "-rn", "-o", "TARGET"])?;
        let prefix = format!("{root_str}/");
        if dir_has_entries(mount_root)?
            || nested
                .lines()
                .any(|p| p == root_str || p.starts_with(&prefix))
        {
            return Err(MemoryFsError(
                "split memory layout requires an empty fresh-worker mount root".into(),
            ));
        }
        let runtime = parent.join("runtime");
        if runtime.exists() && dir_has_entries(&runtime)? {
            return Err(MemoryFsError(
                "cannot enable split memory layout on an existing worker".into(),
            ));
        }
        if parent.join("journal.sqlite").exists() || image.exists() {
            return Err(MemoryFsError(
                "unrecorded storage artifacts require explicit recovery".into(),
            ));
        }
        let avail = sys.statvfs(parent)?;
        if avail.bavail.saturating_mul(avail.frsize) < image_size {
            return Err(MemoryFsError(
                "physical disk lacks shared capacity plus memory-filesystem metadata headroom"
                    .into(),
            ));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .custom_flags(libc::O_NOFOLLOW)
            .mode(0o600)
            .open(&image)
            .map_err(|e| MemoryFsError(format!("create {}: {e}", image.display())))?;
        file.set_len(image_size)
            .map_err(|e| MemoryFsError(format!("truncate {}: {e}", image.display())))?;
        file.sync_all()
            .map_err(|e| MemoryFsError(format!("fsync {}: {e}", image.display())))?;
        let meta = file
            .metadata()
            .map_err(|e| MemoryFsError(format!("fstat {}: {e}", image.display())))?;
        drop(file);
        sync_directory(parent)?;
        let rec = MemoryFsReceipt {
            schema: 1,
            phase: "created".into(),
            image: image_str.to_string(),
            mount_root: root_str.to_string(),
            capacity_bytes: capacity,
            image_bytes: image_size,
            device: meta.dev(),
            inode: meta.ino(),
            uuid: random_uuid_v4()?,
        };
        save_receipt(&receipt_path, &rec)?;
        rec
    } else {
        sys.check_private(&receipt_path, false)?;
        let raw = fs::read_to_string(&receipt_path)
            .map_err(|e| MemoryFsError(format!("read receipt: {e}")))?;
        let val: Value = serde_json::from_str(&raw)
            .map_err(|_| MemoryFsError("memory filesystem record schema is invalid".into()))?;
        let obj = val
            .as_object()
            .ok_or_else(|| MemoryFsError("memory filesystem record schema is invalid".into()))?;
        const EXPECTED_KEYS: &[&str] = &[
            "schema",
            "phase",
            "image",
            "mount_root",
            "capacity_bytes",
            "image_bytes",
            "device",
            "inode",
            "uuid",
        ];
        if obj.len() != EXPECTED_KEYS.len() || !EXPECTED_KEYS.iter().all(|k| obj.contains_key(*k)) {
            return Err(MemoryFsError(
                "memory filesystem record schema is invalid".into(),
            ));
        }
        let rec: MemoryFsReceipt = serde_json::from_value(val)
            .map_err(|_| MemoryFsError("memory filesystem record schema is invalid".into()))?;
        if rec.schema != 1 || !matches!(rec.phase.as_str(), "created" | "formatted") {
            return Err(MemoryFsError(
                "memory filesystem record schema is invalid".into(),
            ));
        }
        if rec.image != image_str
            || rec.mount_root != root_str
            || rec.capacity_bytes != capacity
            || rec.image_bytes != image_size
        {
            return Err(MemoryFsError(
                "memory filesystem configuration differs from its durable owner".into(),
            ));
        }
        if !is_valid_uuid_v4_or_standard(&rec.uuid) {
            return Err(MemoryFsError("memory filesystem UUID is invalid".into()));
        }
        rec
    };

    let info = sys.check_private(&image, false)?;
    if info.dev() != record.device || info.ino() != record.inode || info.len() != image_size {
        return Err(MemoryFsError(
            "memory filesystem image identity changed".into(),
        ));
    }
    let parent_meta = fs::metadata(parent)
        .map_err(|e| MemoryFsError(format!("stat {}: {e}", parent.display())))?;
    if info.dev() != parent_meta.dev() {
        return Err(MemoryFsError(
            "memory and workspace backing must share the physical disk budget".into(),
        ));
    }
    if record.phase == "created" {
        if info.blocks() != 0 {
            return Err(MemoryFsError(
                "interrupted memory filesystem format needs explicit recovery".into(),
            ));
        }
        let mkfs_opt = format!("reflink=1,uuid={}", record.uuid);
        sys.run(&["mkfs.xfs", "-m", &mkfs_opt, "-n", "ftype=1", image_str])?;
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&image)
            .map_err(|e| MemoryFsError(format!("reopen {}: {e}", image.display())))?;
        file.sync_all()
            .map_err(|e| MemoryFsError(format!("fsync {}: {e}", image.display())))?;
        drop(file);
        record.phase = "formatted".into();
        save_receipt(&receipt_path, &record)?;
    }

    if sys.run(&["blkid", "-p", "-s", "UUID", "-o", "value", image_str])? != record.uuid
        || sys.run(&["blkid", "-p", "-s", "TYPE", "-o", "value", image_str])? != "xfs"
    {
        return Err(MemoryFsError(
            "recorded memory filesystem has another identity".into(),
        ));
    }

    let loop_dev = if mounted.target == root_str {
        mounted.source.clone()
    } else {
        if dir_has_entries(mount_root)? {
            return Err(MemoryFsError(
                "refusing to cover files below memory mount root".into(),
            ));
        }
        sys.run(&[
            "losetup",
            "--find",
            "--show",
            "--nooverlap",
            "--direct-io=on",
            image_str,
        ])?
    };

    let losetup_raw = sys.run(&[
        "losetup",
        "--json",
        "--output",
        "NAME,BACK-FILE,DIO",
        "--associated",
        image_str,
    ])?;
    let losetup_val: Value = serde_json::from_str(&losetup_raw)
        .map_err(|e| MemoryFsError(format!("invalid losetup JSON: {e}")))?;
    let devices = losetup_val
        .get("loopdevices")
        .and_then(Value::as_array)
        .ok_or_else(|| MemoryFsError("losetup output missing loopdevices".into()))?;
    let image_canon = fs::canonicalize(&image).unwrap_or_else(|_| image.clone());
    if devices.len() != 1 {
        return Err(MemoryFsError(
            "memory loop device does not own the recorded image".into(),
        ));
    }
    let dev = &devices[0];
    let dev_name = dev.get("name").and_then(Value::as_str).unwrap_or("");
    let back_file = dev.get("back-file").and_then(Value::as_str).unwrap_or("");
    let back_canon = fs::canonicalize(back_file).unwrap_or_else(|_| PathBuf::from(back_file));
    if dev_name != loop_dev || back_canon != image_canon {
        return Err(MemoryFsError(
            "memory loop device does not own the recorded image".into(),
        ));
    }
    if !dev.get("dio").and_then(Value::as_bool).unwrap_or(false) {
        return Err(MemoryFsError(
            "memory backing requires direct loop I/O".into(),
        ));
    }

    if mounted.target != root_str {
        sys.run(&[
            "mount",
            "-t",
            "xfs",
            "-o",
            "noatime,prjquota,discard",
            &loop_dev,
            root_str,
        ])?;
        fs::set_permissions(mount_root, fs::Permissions::from_mode(0o700))
            .map_err(|e| MemoryFsError(format!("chmod {}: {e}", mount_root.display())))?;
    }

    sys.validate_xfs_quota_root(mount_root)?;
    mounted = query_mount(sys, mount_root)?;
    if mounted.target != root_str || mounted.source != loop_dev {
        return Err(MemoryFsError(
            "memory filesystem did not mount at its owned root".into(),
        ));
    }
    let space = sys.statvfs(mount_root)?;
    if space.blocks.saturating_mul(space.frsize) < capacity {
        return Err(MemoryFsError(
            "memory filesystem usable capacity is below its guarantee".into(),
        ));
    }
    Ok(ProvisionResult::Managed(record))
}

fn parse_meminfo_kb(meminfo: &str, key: &str) -> Result<u64, MemoryFsError> {
    for line in meminfo.lines() {
        if let Some((k, rest)) = line.split_once(':') {
            if k.trim() == key {
                let first = rest
                    .split_whitespace()
                    .next()
                    .ok_or_else(|| MemoryFsError(format!("invalid /proc/meminfo {key}")))?;
                return first
                    .parse::<u64>()
                    .map_err(|_| MemoryFsError(format!("invalid /proc/meminfo {key}")));
            }
        }
    }
    Err(MemoryFsError(format!("missing {key} in /proc/meminfo")))
}

pub fn provision_ram_filesystem(
    root: &Path,
    capacity_bytes: u64,
    swappable: bool,
) -> Result<RamFsReceipt, MemoryFsError> {
    provision_ram_filesystem_with(&RealSystem, root, capacity_bytes, swappable)
}

pub fn provision_ram_filesystem_with(
    sys: &dyn SystemOps,
    root: &Path,
    capacity_bytes: u64,
    swappable: bool,
) -> Result<RamFsReceipt, MemoryFsError> {
    let root_str = path_str(root)?;
    let is_canonical = if root.exists() {
        fs::canonicalize(root).map(|c| c == root).unwrap_or(false)
    } else if let Some(parent) = root.parent() {
        if parent.exists() {
            fs::canonicalize(parent)
                .map(|c| root.file_name().map(|f| c.join(f) == root).unwrap_or(false))
                .unwrap_or(false)
        } else {
            !root_str.contains("..")
        }
    } else {
        false
    };
    if sys.euid() != 0 || !root.is_absolute() || !is_canonical || capacity_bytes == 0 {
        return Err(MemoryFsError(
            "RAM backing requires root, a canonical path and positive capacity".into(),
        ));
    }
    let meminfo = sys.read_meminfo()?;
    let total = parse_meminfo_kb(&meminfo, "MemTotal")?.saturating_mul(1024);
    let swap = if swappable {
        parse_meminfo_kb(&meminfo, "SwapTotal")?.saturating_mul(1024)
    } else {
        0
    };
    let size = (capacity_bytes.min(total).saturating_mul(95) / 100)
        .saturating_add(swap)
        / 4096
        * 4096;
    if size < 4096 {
        return Err(MemoryFsError("RAM backing capacity is too small".into()));
    }
    let parent = root
        .parent()
        .ok_or_else(|| MemoryFsError("RAM root has no parent".into()))?;
    if !parent.exists() {
        fs::create_dir_all(parent)
            .map_err(|e| MemoryFsError(format!("mkdir {}: {e}", parent.display())))?;
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
            .map_err(|e| MemoryFsError(format!("chmod {}: {e}", parent.display())))?;
    }
    sys.check_private(parent, true)?;
    if !root.exists() {
        fs::create_dir(root)
            .map_err(|e| MemoryFsError(format!("mkdir {}: {e}", root.display())))?;
        fs::set_permissions(root, fs::Permissions::from_mode(0o700))
            .map_err(|e| MemoryFsError(format!("chmod {}: {e}", root.display())))?;
    }
    sys.check_private(root, true)?;
    let _lock = FileLock::acquire(&parent.join("ram-filesystem.lock"))?;
    let mut mounted = query_mount(sys, root)?;
    if mounted.target != root_str {
        if dir_has_entries(root)? {
            return Err(MemoryFsError(
                "refusing to cover existing application-memory files".into(),
            ));
        }
        let noswap = if swappable { "" } else { "noswap," };
        let opts = format!("size={size},{noswap}nodev,nosuid,mode=0700");
        sys.run(&[
            "mount",
            "-t",
            "tmpfs",
            "-o",
            &opts,
            "ucloud-application-memory",
            root_str,
        ])?;
        mounted = query_mount(sys, root)?;
    }
    let space = sys.statvfs(root)?;
    let has_noswap = has_option(&mounted.options, &["noswap"]);
    if mounted.target != root_str
        || mounted.fstype != "tmpfs"
        || mounted.source != "ucloud-application-memory"
        || has_noswap == swappable
        || space.blocks.saturating_mul(space.frsize) != size
    {
        return Err(MemoryFsError(
            "RAM backing mount differs from its swap and capacity contract".into(),
        ));
    }
    sys.check_private(root, true)?;
    Ok(RamFsReceipt {
        schema: 1,
        mount_root: root_str.to_string(),
        capacity_bytes: size,
        noswap: !swappable,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct FakeDir {
        path: PathBuf,
    }

    impl FakeDir {
        fn new(label: &str) -> Self {
            let p = std::env::temp_dir().join(format!(
                "ucloud-memfs-test-{label}-{}",
                random_uuid_v4().unwrap()
            ));
            fs::create_dir_all(&p).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o700)).unwrap();
            Self { path: fs::canonicalize(&p).unwrap() }
        }
    }

    impl Drop for FakeDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    struct FakeSysState {
        mount_info: MountInfo,
        commands: Vec<Vec<String>>,
        meminfo: String,
        statvfs_blocks: u64,
        statvfs_bavail: u64,
        uuid: String,
        direct: bool,
        fail_format: bool,
        partial_format: bool,
        image_path: PathBuf,
        mount_target: PathBuf,
        ram_swappable_mounted: bool,
    }

    struct FakeSys(Mutex<FakeSysState>);

    impl FakeSys {
        fn new_xfs(parent: &Path, mount: &Path) -> Self {
            Self(Mutex::new(FakeSysState {
                mount_info: MountInfo {
                    target: "/".into(),
                    source: "/dev/root".into(),
                    fstype: "ext4".into(),
                    options: "rw".into(),
                },
                commands: Vec::new(),
                meminfo: "MemTotal: 1048576 kB\nSwapTotal: 0 kB\n".into(),
                statvfs_blocks: 1024 * 1024,
                statvfs_bavail: 1024 * 1024,
                uuid: String::new(),
                direct: true,
                fail_format: false,
                partial_format: false,
                image_path: parent.join("memory-backing.xfs"),
                mount_target: mount.to_path_buf(),
                ram_swappable_mounted: false,
            }))
        }

        fn new_ram(root: &Path, meminfo: &str, size_bytes: u64, swappable: bool) -> Self {
            Self(Mutex::new(FakeSysState {
                mount_info: MountInfo {
                    target: "/".into(),
                    source: "/dev/root".into(),
                    fstype: "ext4".into(),
                    options: "rw".into(),
                },
                commands: Vec::new(),
                meminfo: meminfo.into(),
                statvfs_blocks: size_bytes / 4096,
                statvfs_bavail: size_bytes / 4096,
                uuid: String::new(),
                direct: true,
                fail_format: false,
                partial_format: false,
                image_path: PathBuf::new(),
                mount_target: root.to_path_buf(),
                ram_swappable_mounted: swappable,
            }))
        }
    }

    impl SystemOps for FakeSys {
        fn euid(&self) -> u32 {
            0
        }

        fn run(&self, argv: &[&str]) -> Result<String, MemoryFsError> {
            let mut s = self.0.lock().unwrap();
            let owned: Vec<String> = argv.iter().map(|a| (*a).to_string()).collect();
            if argv[0] == "findmnt" && argv.contains(&"-J") {
                return Ok(serde_json::json!({ "filesystems": [s.mount_info] }).to_string());
            }
            s.commands.push(owned);
            match argv[0] {
                "findmnt" => Ok("/".into()),
                "mkfs.xfs" => {
                    let uuid = argv[2].split("uuid=").nth(1).unwrap().to_string();
                    s.uuid = uuid;
                    if s.partial_format {
                        let mut f = OpenOptions::new().write(true).open(&s.image_path).unwrap();
                        f.write_all(b"partially formatted").unwrap();
                        f.sync_all().unwrap();
                    }
                    if s.fail_format {
                        return Err(MemoryFsError("injected mkfs failure".into()));
                    }
                    Ok(String::new())
                }
                "blkid" => Ok(if argv.contains(&"UUID") {
                    s.uuid.clone()
                } else {
                    "xfs".into()
                }),
                "losetup" => {
                    if argv.contains(&"--json") {
                        Ok(serde_json::json!({
                            "loopdevices": [{
                                "name": "/dev/loop99",
                                "back-file": s.image_path.to_string_lossy(),
                                "dio": s.direct,
                            }]
                        })
                        .to_string())
                    } else {
                        Ok("/dev/loop99".into())
                    }
                }
                "mount" if argv.contains(&"xfs") => {
                    s.mount_info = MountInfo {
                        target: s.mount_target.to_string_lossy().into(),
                        source: "/dev/loop99".into(),
                        fstype: "xfs".into(),
                        options: "rw,prjquota".into(),
                    };
                    Ok(String::new())
                }
                "mount" if argv.contains(&"tmpfs") => {
                    s.mount_info = MountInfo {
                        target: s.mount_target.to_string_lossy().into(),
                        source: "ucloud-application-memory".into(),
                        fstype: "tmpfs".into(),
                        options: if s.ram_swappable_mounted {
                            "rw,nodev,nosuid".into()
                        } else {
                            "rw,noswap,nodev,nosuid".into()
                        },
                    };
                    Ok(String::new())
                }
                _ => Err(MemoryFsError(format!("unexpected command: {argv:?}"))),
            }
        }

        fn statvfs(&self, _path: &Path) -> Result<FsStats, MemoryFsError> {
            let s = self.0.lock().unwrap();
            Ok(FsStats {
                blocks: s.statvfs_blocks,
                bavail: s.statvfs_bavail,
                frsize: 4096,
            })
        }

        fn read_meminfo(&self) -> Result<String, MemoryFsError> {
            Ok(self.0.lock().unwrap().meminfo.clone())
        }

        fn check_private(&self, path: &Path, _directory: bool) -> Result<fs::Metadata, MemoryFsError> {
            fs::symlink_metadata(path).map_err(|e| MemoryFsError(e.to_string()))
        }

        fn validate_xfs_quota_root(&self, _root: &Path) -> Result<(), MemoryFsError> {
            Ok(())
        }
    }

    #[test]
    fn ram_capacity_clamps_to_guest_and_live_mount_is_reused() {
        let dir = FakeDir::new("ram-clamp");
        let root = dir.path.join("active");
        let size = (1024u64.pow(3) * 95 / 100) / 4096 * 4096;
        let sys = FakeSys::new_ram(&root, "MemTotal: 1048576 kB\n", size, false);
        let first = provision_ram_filesystem_with(&sys, &root, 2 * 1024u64.pow(3), false).unwrap();
        fs::write(root.join("live"), b"owned memory").unwrap();
        let second = provision_ram_filesystem_with(&sys, &root, 2 * 1024u64.pow(3), false).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.capacity_bytes, size);
        let cmds = &sys.0.lock().unwrap().commands;
        assert_eq!(cmds.len(), 1);
        assert!(cmds[0][4].contains("noswap"));
        assert_eq!(fs::read(root.join("live")).unwrap(), b"owned memory");
    }

    #[test]
    fn ram_pause_tier_mount_is_swappable_and_sized_with_swap() {
        let dir = FakeDir::new("ram-swap");
        let root = dir.path.join("active");
        let swap = 2 * 1024u64.pow(3);
        let size = (1024u64.pow(3) * 95 / 100 + swap) / 4096 * 4096;
        let meminfo = format!("MemTotal: 1048576 kB\nSwapTotal: {} kB\n", swap / 1024);
        let sys = FakeSys::new_ram(&root, &meminfo, size, true);
        let rec = provision_ram_filesystem_with(&sys, &root, 2 * 1024u64.pow(3), true).unwrap();
        assert_eq!((rec.capacity_bytes, rec.noswap), (size, false));
        assert!(!sys.0.lock().unwrap().commands[0][4].contains("noswap"));
        let err = provision_ram_filesystem_with(&sys, &root, 2 * 1024u64.pow(3), false).unwrap_err();
        assert!(err.0.contains("swap and capacity contract"), "{err}");
    }

    #[test]
    fn ram_unmounted_files_are_never_covered() {
        let dir = FakeDir::new("ram-cover");
        let root = dir.path.join("active");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("orphan"), b"").unwrap();
        let size = (1024u64.pow(3) * 95 / 100) / 4096 * 4096;
        let sys = FakeSys::new_ram(&root, "MemTotal: 1048576 kB\n", size, false);
        let err = provision_ram_filesystem_with(&sys, &root, 1024u64.pow(3), false).unwrap_err();
        assert!(err.0.contains("cover existing"), "{err}");
        assert!(sys.0.lock().unwrap().commands.is_empty());
    }

    #[test]
    fn xfs_fresh_image_record_and_reboot_never_reformat() {
        let dir = FakeDir::new("xfs-reboot");
        let mount = dir.path.join("mounts");
        fs::create_dir(&mount).unwrap();
        let sys = FakeSys::new_xfs(&dir.path, &mount);
        let first = provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap();
        assert!(matches!(first, ProvisionResult::Managed(ref r) if r.phase == "formatted"));
        assert_eq!(
            sys.0.lock().unwrap().commands.iter().filter(|c| c[0] == "mkfs.xfs").count(),
            1
        );
        // Simulate reboot: mount disappears, image + receipt remain.
        sys.0.lock().unwrap().mount_info = MountInfo {
            target: "/".into(),
            source: "/dev/root".into(),
            fstype: "ext4".into(),
            options: "rw".into(),
        };
        let second = provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap();
        assert_eq!(second, first);
        assert_eq!(
            sys.0.lock().unwrap().commands.iter().filter(|c| c[0] == "mkfs.xfs").count(),
            1
        );
    }

    #[test]
    fn xfs_legacy_worker_and_unrecorded_image_are_never_formatted() {
        let dir = FakeDir::new("xfs-legacy");
        let mount = dir.path.join("mounts");
        fs::create_dir(&mount).unwrap();
        fs::create_dir(mount.join("old-sandbox")).unwrap();
        let sys = FakeSys::new_xfs(&dir.path, &mount);
        let err = provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap_err();
        assert!(err.0.contains("fresh-worker"), "{err}");
        fs::remove_dir(mount.join("old-sandbox")).unwrap();
        fs::write(dir.path.join("memory-backing.xfs"), b"").unwrap();
        let err = provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap_err();
        assert!(err.0.contains("unrecorded"), "{err}");
        assert_eq!(
            sys.0.lock().unwrap().commands.iter().filter(|c| c[0] == "mkfs.xfs").count(),
            0
        );
    }

    #[test]
    fn xfs_partial_format_is_ambiguous_and_requires_recovery() {
        let dir = FakeDir::new("xfs-partial");
        let mount = dir.path.join("mounts");
        fs::create_dir(&mount).unwrap();
        let sys = FakeSys::new_xfs(&dir.path, &mount);
        {
            let mut s = sys.0.lock().unwrap();
            s.fail_format = true;
            s.partial_format = true;
        }
        assert!(provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).is_err());
        sys.0.lock().unwrap().fail_format = false;
        let err = provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap_err();
        assert!(err.0.contains("interrupted"), "{err}");
        assert_eq!(
            sys.0.lock().unwrap().commands.iter().filter(|c| c[0] == "mkfs.xfs").count(),
            1
        );
    }

    #[test]
    fn xfs_changed_inode_capacity_and_buffered_loop_fail_closed() {
        let dir = FakeDir::new("xfs-failclosed");
        let mount = dir.path.join("mounts");
        fs::create_dir(&mount).unwrap();
        let sys = FakeSys::new_xfs(&dir.path, &mount);
        provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap();
        let err = provision_memory_filesystem_with(&sys, &mount, 2 * 1024 * 1024).unwrap_err();
        assert!(err.0.contains("configuration differs"), "{err}");
        sys.0.lock().unwrap().direct = false;
        let err = provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap_err();
        assert!(err.0.contains("direct loop"), "{err}");
        sys.0.lock().unwrap().direct = true;
        let img = dir.path.join("memory-backing.xfs");
        let orig = dir.path.join("original");
        let orig_len = fs::metadata(&img).unwrap().len();
        fs::rename(&img, &orig).unwrap();
        let f = File::create(&img).unwrap();
        f.set_len(orig_len).unwrap();
        fs::set_permissions(&img, fs::Permissions::from_mode(0o600)).unwrap();
        let err = provision_memory_filesystem_with(&sys, &mount, 1024 * 1024).unwrap_err();
        assert!(err.0.contains("identity changed"), "{err}");
    }
}
