//! Linux host filesystem & block-device operations for storage-native workspaces.
//!
//! Uses direct syscalls (`mount(2)`, `ioctl(BLKRASET)`, `ioctl(XFS_IOC_FSGEOMETRY_V1)`,
//! `open(O_EXCL)`) on hot paths and standard xfsprogs/util-linux tools where needed.

use std::collections::HashSet;
use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::Path;
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use super::StorageError;

const BLKRASET: libc::c_ulong = 0x1262;
const XFS_IOC_FSGEOMETRY_V1: libc::c_ulong = 0x8070_5864;

pub trait StorageHost: Send + Sync {
    fn device_is_unused(&self, device: &Path) -> bool;
    fn format_xfs(&self, device: &Path, size_bytes: Option<u64>) -> Result<(), StorageError>;
    fn grow_xfs(&self, target: &Path, size_bytes: u64) -> Result<(), StorageError>;
    fn trim(&self, target: &Path) -> Result<(), StorageError>;
    fn filesystem_bytes(&self, target: &Path) -> Result<u64, StorageError>;
    fn mount(&self, device: &Path, target: &Path) -> Result<(), StorageError>;
    fn sync(&self, target: &Path) -> Result<(), StorageError>;
    fn freeze(&self, target: &Path) -> Result<(), StorageError>;
    fn unfreeze(&self, target: &Path) -> Result<(), StorageError>;
    fn unmount(&self, target: &Path) -> Result<(), StorageError>;
    fn detach(&self, target: &Path) -> Result<(), StorageError>;
    fn is_mounted(&self, target: &Path) -> bool;
    fn ublk_device_ids(&self) -> HashSet<i64>;
    fn set_dir_quota(&self, _mount_root: &Path, _dir: &Path, _project_id: i64, _limit_bytes: u64) -> Result<(), StorageError> {
        Ok(())
    }
    fn clear_dir_quota(&self, _mount_root: &Path, _project_id: i64) -> Result<(), StorageError> {
        Ok(())
    }
    fn copy_dir_contents(&self, src: &Path, dst: &Path) -> Result<(), StorageError> {
        copy_tree_recursive(src, dst)
    }
}

fn copy_tree_recursive(src: &Path, dst: &Path) -> Result<(), StorageError> {
    for entry in fs::read_dir(src).map_err(|e| StorageError::Node(format!("read_dir {}: {e}", src.display())))? {
        let entry = entry.map_err(|e| StorageError::Node(format!("dir entry: {e}")))?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        let meta = fs::symlink_metadata(&from).map_err(|e| StorageError::Node(format!("stat {}: {e}", from.display())))?;
        if meta.file_type().is_symlink() {
            let target = fs::read_link(&from).map_err(|e| StorageError::Node(format!("read_link: {e}")))?;
            std::os::unix::fs::symlink(target, &to).map_err(|e| StorageError::Node(format!("symlink: {e}")))?;
        } else if meta.file_type().is_dir() {
            fs::create_dir_all(&to).map_err(|e| StorageError::Node(format!("create_dir {}: {e}", to.display())))?;
            copy_tree_recursive(&from, &to)?;
        } else if meta.file_type().is_file() {
            fs::copy(&from, &to).map_err(|e| StorageError::Node(format!("copy {}: {e}", from.display())))?;
        }
    }
    Ok(())
}

pub struct LinuxHost {
    timeout: Duration,
    log_concurrency_supported: OnceLock<bool>,
    quota_fs: OnceLock<Option<(u64, CString)>>,
}

impl LinuxHost {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            log_concurrency_supported: OnceLock::new(),
            quota_fs: OnceLock::new(),
        }
    }

    fn resolve_quota_fs(&self, mount_root: &Path) -> Option<&(u64, CString)> {
        self.quota_fs
            .get_or_init(|| {
                let dev_id = fs::metadata(mount_root).ok()?.dev();
                let device = crate::memory_backing::block_device(mount_root, dev_id)?;
                Some((dev_id, device))
            })
            .as_ref()
    }

    fn supports_log_concurrency(&self) -> bool {
        *self.log_concurrency_supported.get_or_init(|| {
            let Ok(output) = Command::new("mkfs.xfs")
                .args(["-l", "help"])
                .env("LC_ALL", "C")
                .output()
            else {
                return false;
            };
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            if let Some(rest) = text.split("/* log subvol */").nth(1) {
                let section = rest.split("/*").next().unwrap_or(rest);
                return section.contains("concurrency=");
            }
            false
        })
    }

    fn run(&self, program: &str, args: &[&str]) -> Result<(), StorageError> {
        let mut child = Command::new(program)
            .args(args)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| StorageError::Node(format!("{program} spawn failed: {e}")))?;

        let deadline = std::time::Instant::now() + self.timeout;
        loop {
            match child.try_wait() {
                Ok(Some(_)) => {
                    let output = child.wait_with_output()
                        .map_err(|e| StorageError::Node(format!("{program} wait failed: {e}")))?;
                    if output.status.success() {
                        return Ok(());
                    }
                    let detail = String::from_utf8_lossy(&output.stderr).trim().to_string();
                    let detail = if detail.is_empty() {
                        String::from_utf8_lossy(&output.stdout).trim().to_string()
                    } else {
                        detail
                    };
                    return Err(StorageError::Node(format!(
                        "{program} failed with {:?}: {detail}",
                        output.status.code()
                    )));
                }
                Ok(None) => {
                    if std::time::Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(StorageError::Node(format!("{program} timed out")));
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(StorageError::Node(format!("{program} wait failed: {e}"))),
            }
        }
    }

    fn set_readahead(device: &Path, sectors: libc::c_ulong) -> Result<(), StorageError> {
        let c_dev = CString::new(device.as_os_str().as_bytes())
            .map_err(|_| StorageError::Node("invalid device path".into()))?;
        let fd = unsafe { libc::open(c_dev.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            return Err(StorageError::Node(format!("blockdev open failed: {err}")));
        }
        let rc = unsafe { libc::ioctl(fd, BLKRASET as _, sectors) };
        let err = std::io::Error::last_os_error();
        unsafe { libc::close(fd) };
        if rc != 0 {
            return Err(StorageError::Node(format!("blockdev BLKRASET failed: {err}")));
        }
        Ok(())
    }

    fn mount_xfs(device: &Path, target: &Path) -> Result<(), StorageError> {
        let c_dev = CString::new(device.as_os_str().as_bytes())
            .map_err(|_| StorageError::Node("invalid device path".into()))?;
        let c_tgt = CString::new(target.as_os_str().as_bytes())
            .map_err(|_| StorageError::Node("invalid target path".into()))?;
        let c_fs = CString::new("xfs").unwrap();
        let c_opts = CString::new("nouuid").unwrap();
        let rc = unsafe {
            libc::mount(
                c_dev.as_ptr(),
                c_tgt.as_ptr(),
                c_fs.as_ptr(),
                libc::MS_NOATIME,
                c_opts.as_ptr() as *const libc::c_void,
            )
        };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            return Err(StorageError::Node(format!("mount failed: {err}")));
        }
        Ok(())
    }
}

impl StorageHost for LinuxHost {
    fn device_is_unused(&self, device: &Path) -> bool {
        let Ok(c_dev) = CString::new(device.as_os_str().as_bytes()) else {
            return false;
        };
        let fd = unsafe { libc::open(c_dev.as_ptr(), libc::O_RDONLY | libc::O_EXCL | libc::O_CLOEXEC) };
        if fd < 0 {
            return false;
        }
        let is_blk = fs::metadata(device).map(|m| m.file_type().is_block_device()).unwrap_or(false);
        unsafe { libc::close(fd) };
        is_blk
    }

    fn format_xfs(&self, device: &Path, size_bytes: Option<u64>) -> Result<(), StorageError> {
        let mut owned = vec![
            "-f".to_string(),
            "-K".to_string(),
            "-m".to_string(),
            "reflink=1".to_string(),
            "-n".to_string(),
            "ftype=1".to_string(),
        ];
        if let Some(sz) = size_bytes {
            owned.push("-d".to_string());
            owned.push(format!("size={sz}"));
        }
        if self.supports_log_concurrency() {
            owned.push("-l".to_string());
            owned.push("concurrency=0".to_string());
        }
        owned.push(device.to_string_lossy().into_owned());
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        self.run("mkfs.xfs", &refs)
    }

    fn grow_xfs(&self, target: &Path, size_bytes: u64) -> Result<(), StorageError> {
        let c_tgt = CString::new(target.as_os_str().as_bytes())
            .map_err(|_| StorageError::Node("invalid target path".into()))?;
        let mut svfs: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(c_tgt.as_ptr(), &mut svfs) } != 0 {
            return Err(StorageError::Node(format!("statvfs failed: {}", std::io::Error::last_os_error())));
        }
        let block_size = svfs.f_frsize as u64;
        if block_size == 0 || size_bytes % block_size != 0 {
            return Err(StorageError::Node("grant is not a whole number of filesystem blocks".into()));
        }
        let blocks = (size_bytes / block_size).to_string();
        let tgt = target.to_string_lossy().into_owned();
        self.run("xfs_growfs", &["-D", &blocks, &tgt])
    }

    fn trim(&self, target: &Path) -> Result<(), StorageError> {
        let tgt = target.to_string_lossy().into_owned();
        self.run("fstrim", &["-m", "1048576", &tgt])
    }

    fn filesystem_bytes(&self, target: &Path) -> Result<u64, StorageError> {
        let c_tgt = CString::new(target.as_os_str().as_bytes())
            .map_err(|_| StorageError::Node("invalid target path".into()))?;
        let fd = unsafe { libc::open(c_tgt.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC) };
        if fd < 0 {
            return Err(StorageError::Node(format!("open mountpoint failed: {}", std::io::Error::last_os_error())));
        }
        let mut geom = [0u8; 112];
        let rc = unsafe { libc::ioctl(fd, XFS_IOC_FSGEOMETRY_V1 as _, geom.as_mut_ptr()) };
        let err = std::io::Error::last_os_error();
        unsafe { libc::close(fd) };
        if rc != 0 {
            return Err(StorageError::Node(format!("XFS_IOC_FSGEOMETRY_V1 failed: {err}")));
        }
        let block_size = u32::from_ne_bytes(geom[0..4].try_into().unwrap()) as u64;
        let data_blocks = u64::from_ne_bytes(geom[32..40].try_into().unwrap());
        if block_size == 0 || data_blocks == 0 {
            return Err(StorageError::Node("workspace filesystem geometry is invalid".into()));
        }
        Ok(block_size.saturating_mul(data_blocks))
    }

    fn mount(&self, device: &Path, target: &Path) -> Result<(), StorageError> {
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(512) as u64;
        let sectors = (page_size / 512).max(1) as libc::c_ulong;
        Self::set_readahead(device, sectors)?;
        Self::mount_xfs(device, target)
    }

    fn sync(&self, target: &Path) -> Result<(), StorageError> {
        let tgt = target.to_string_lossy().into_owned();
        self.run("sync", &["-f", &tgt])
    }

    fn freeze(&self, target: &Path) -> Result<(), StorageError> {
        let tgt = target.to_string_lossy().into_owned();
        self.run("fsfreeze", &["--freeze", &tgt])
    }

    fn unfreeze(&self, target: &Path) -> Result<(), StorageError> {
        let tgt = target.to_string_lossy().into_owned();
        self.run("fsfreeze", &["--unfreeze", &tgt])
    }

    fn unmount(&self, target: &Path) -> Result<(), StorageError> {
        let tgt = target.to_string_lossy().into_owned();
        self.run("umount", &[&tgt])
    }

    fn detach(&self, target: &Path) -> Result<(), StorageError> {
        let tgt = target.to_string_lossy().into_owned();
        self.run("umount", &["--lazy", &tgt])
    }

    fn is_mounted(&self, target: &Path) -> bool {
        let expected = target.as_os_str().as_bytes();
        let Ok(raw) = fs::read("/proc/self/mountinfo") else {
            return false;
        };
        raw.split(|&b| b == b'\n').any(|line| {
            let mut fields = line.split(|&b| b == b' ');
            fields.nth(4) == Some(expected)
        })
    }

    fn ublk_device_ids(&self) -> HashSet<i64> {
        let mut out = HashSet::new();
        let Ok(entries) = fs::read_dir("/sys/class/ublk-char") else {
            return out;
        };
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                if let Some(suffix) = name.strip_prefix("ublkc") {
                    if let Ok(id) = suffix.parse::<i64>() {
                        out.insert(id);
                    }
                }
            }
        }
        out
    }

    fn set_dir_quota(&self, mount_root: &Path, dir: &Path, project_id: i64, limit_bytes: u64) -> Result<(), StorageError> {
        let project = u32::try_from(project_id)
            .map_err(|_| StorageError::Terminal("workspace project id out of range".into()))?;
        if let Some((fs_dev, device)) = self.resolve_quota_fs(mount_root) {
            let res = crate::memory_backing::assign_project_tree(dir, *fs_dev, project)
                .and_then(|()| crate::memory_backing::set_project_limit(device, project, limit_bytes));
            match res {
                Ok(()) => return Ok(()),
                Err(err) if !crate::memory_backing::syscall_unsupported(&err) => {
                    return Err(StorageError::Node(format!("workspace project quota failed: {err}")));
                }
                Err(_) => {}
            }
        }
        let dir_s = dir.to_string_lossy().into_owned();
        let root_s = mount_root.to_string_lossy().into_owned();
        self.run("xfs_quota", &["-x", "-c", &format!("project -s -p {dir_s} {project}"), &root_s])?;
        self.run("xfs_quota", &["-x", "-c", &format!("limit -p bsoft={limit_bytes} bhard={limit_bytes} {project}"), &root_s])
    }

    fn clear_dir_quota(&self, mount_root: &Path, project_id: i64) -> Result<(), StorageError> {
        let project = u32::try_from(project_id)
            .map_err(|_| StorageError::Terminal("workspace project id out of range".into()))?;
        if let Some((_, device)) = self.resolve_quota_fs(mount_root) {
            match crate::memory_backing::set_project_limit(device, project, 0) {
                Ok(()) => return Ok(()),
                Err(err) if !crate::memory_backing::syscall_unsupported(&err) => {
                    return Err(StorageError::Node(format!("clear workspace project quota failed: {err}")));
                }
                Err(_) => {}
            }
        }
        let root_s = mount_root.to_string_lossy().into_owned();
        self.run("xfs_quota", &["-x", "-c", &format!("limit -p bsoft=0 bhard=0 {project}"), &root_s])
    }

    fn copy_dir_contents(&self, src: &Path, dst: &Path) -> Result<(), StorageError> {
        let src_dot = format!("{}/.", src.display());
        let dst_s = dst.to_string_lossy().into_owned();
        self.run("cp", &["-a", "--", &src_dot, &dst_s])
    }
}
