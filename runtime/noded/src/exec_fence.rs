//! Per-sandbox locks in the warden directory.
//!
//! - `.<id>.transition` (T) is exclusive during lifecycle changes. Guest
//!   commands take it shared and non-blocking only while acquiring A.
//! - `.<id>.activity` (A) is shared for the lifetime of the guest command.
//!   Park and pause need it exclusively and fail fast. Delete and wake
//!   never take it.
//!
//! Lock order is T, then A. A's mtime is the activity clock. Delete unlinks A,
//! then T, under T, so every locker checks after locking that the path still
//! names its descriptor's inode and opens again otherwise.

use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

/// A held shared A lock; dropping it releases the fence.
#[derive(Debug)]
pub struct ActivityLease {
    file: File,
}

impl ActivityLease {
    /// Advance the activity clock (mtime := now). Never fails the exec.
    pub fn touch(&self) {
        // SAFETY: futimens with a NULL times array sets both stamps to now.
        unsafe { libc::futimens(self.file.as_raw_fd(), std::ptr::null()) };
    }
}

#[derive(Debug)]
pub enum Fenced {
    Held(ActivityLease),
    /// A transition or a holder of A is in the way.
    Busy,
}

#[derive(Clone, Debug)]
pub struct ExecFence {
    directory: PathBuf,
}

/// T and A held exclusively; dropping releases A first, then T.
#[derive(Debug)]
pub struct ExclusiveHold {
    activity: Option<File>,
    transition: File,
}

impl ExclusiveHold {
    pub fn release(self) {
        let ExclusiveHold { activity, transition } = self;
        drop(activity);
        drop(transition);
    }
}

/// Open and flock, returning `None` on nonblocking contention. Retry if the lock
/// landed on an inode the path no longer names.
fn locked_with(path: &Path, operation: libc::c_int, create: bool) -> std::io::Result<Option<File>> {
    loop {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
            .open(path)?;
        // SAFETY: a valid descriptor.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } != 0 {
            let error = std::io::Error::last_os_error();
            return match error.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EWOULDBLOCK) if operation & libc::LOCK_NB != 0 => Ok(None),
                _ => Err(error),
            };
        }
        let held = file.metadata()?;
        match std::fs::symlink_metadata(path) {
            Ok(current) if (current.dev(), current.ino()) == (held.dev(), held.ino()) => return Ok(Some(file)),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
}

pub(crate) fn locked(path: &Path, operation: libc::c_int) -> std::io::Result<Option<File>> {
    locked_with(path, operation | libc::LOCK_NB, true)
}

/// A held exclusive T lock for a lifecycle transition (e.g. delete).
#[derive(Debug)]
pub struct TransitionGuard {
    _transition: File,
    activity_path: PathBuf,
    transition_path: PathBuf,
}

impl TransitionGuard {
    /// Unlink A then T while still holding exclusive T (`ExecFence.discard`).
    pub fn discard(self) {
        let _ = std::fs::remove_file(&self.activity_path);
        let _ = std::fs::remove_file(&self.transition_path);
    }
}

impl ExecFence {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        ExecFence { directory: directory.into() }
    }

    fn path(&self, sandbox_id: &str, kind: &str) -> Option<PathBuf> {
        crate::registry::is_sandbox_id(sandbox_id).then(|| self.directory.join(format!(".{sandbox_id}.{kind}")))
    }

    /// T shared, then A shared, then release T. Non-blocking throughout.
    pub fn acquire(&self, sandbox_id: &str) -> std::io::Result<Fenced> {
        let (Some(transition), Some(activity)) = (self.path(sandbox_id, "transition"), self.path(sandbox_id, "activity"))
        else {
            return Ok(Fenced::Busy);
        };
        let Some(_transition) = locked(&transition, libc::LOCK_SH)? else { return Ok(Fenced::Busy) };
        let Some(file) = locked(&activity, libc::LOCK_SH)? else { return Ok(Fenced::Busy) };
        Ok(Fenced::Held(ActivityLease { file }))
    }

    /// T, then A, both exclusive and non-blocking: `None` when a transition
    /// or any activity holds either (or the id cannot name the files).
    pub fn try_exclusive(&self, sandbox_id: &str) -> std::io::Result<Option<ExclusiveHold>> {
        let (Some(transition), Some(activity)) = (self.path(sandbox_id, "transition"), self.path(sandbox_id, "activity")) else {
            return Ok(None);
        };
        let transition = match locked(&transition, libc::LOCK_EX) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                crate::fsutil::ensure_private_dir(&self.directory)?;
                locked(&transition, libc::LOCK_EX)?
            }
            other => other?,
        };
        let Some(transition) = transition else { return Ok(None) };
        let activity = match locked_with(&activity, libc::LOCK_EX | libc::LOCK_NB, false) {
            Ok(Some(activity)) => Some(activity),
            Ok(None) => return Ok(None),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        Ok(Some(ExclusiveHold { activity, transition }))
    }

    /// A's last touch in wall-clock seconds; `None` without the file.
    pub fn activity_mtime(&self, sandbox_id: &str) -> Option<f64> {
        let meta = std::fs::symlink_metadata(self.path(sandbox_id, "activity")?).ok()?;
        Some(meta.mtime() as f64 + meta.mtime_nsec() as f64 / 1e9)
    }

    /// Exclusive T lock (allow_shared=true, for delete): blocks until any
    /// competing transition finishes while tolerating active execs holding A.
    pub fn acquire_transition(&self, sandbox_id: &str) -> std::io::Result<TransitionGuard> {
        let (Some(transition_path), Some(activity_path)) =
            (self.path(sandbox_id, "transition"), self.path(sandbox_id, "activity"))
        else {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "sandbox id is invalid"));
        };
        std::fs::create_dir_all(&self.directory)?;
        let transition = locked_with(&transition_path, libc::LOCK_EX, true)?.expect("blocking flock");
        Ok(TransitionGuard { _transition: transition, activity_path, transition_path })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp() -> PathBuf {
        let path = std::env::temp_dir().join(format!("noded-fence-{}-{:?}", std::process::id(), std::thread::current().id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn transitions_and_activity_exclude_each_other() {
        let dir = temp();
        let fence = ExecFence::new(&dir);
        let Fenced::Held(lease) = fence.acquire("box-1").unwrap() else { panic!("free fence is busy") };
        // A second exec shares A.
        assert!(matches!(fence.acquire("box-1").unwrap(), Fenced::Held(_)));
        // Park (A exclusive) fails while an exec holds A.
        assert!(locked(&dir.join(".box-1.activity"), libc::LOCK_EX).unwrap().is_none());
        lease.touch();
        drop(lease);
        // A transition holding T exclusively sends execs away.
        let transition = locked(&dir.join(".box-1.transition"), libc::LOCK_EX).unwrap().unwrap();
        assert!(matches!(fence.acquire("box-1").unwrap(), Fenced::Busy));
        drop(transition);
        assert!(matches!(fence.acquire("box-1").unwrap(), Fenced::Held(_)));
        assert!(matches!(fence.acquire("../x").unwrap(), Fenced::Busy));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lock_on_an_unlinked_inode_is_retaken() {
        let dir = temp();
        let fence = ExecFence::new(&dir);
        let Fenced::Held(old) = fence.acquire("box-2").unwrap() else { panic!() };
        // Delete unlinks A while an old exec still holds the orphan.
        std::fs::remove_file(dir.join(".box-2.activity")).unwrap();
        let Fenced::Held(new) = fence.acquire("box-2").unwrap() else { panic!() };
        assert_ne!(old.file.metadata().unwrap().ino(), new.file.metadata().unwrap().ino());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
