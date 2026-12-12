//! Re-export of the unified sandbox exec/pause fence from [`crate::exec_fence`].

pub use crate::exec_fence::{ExclusiveHold, ExecFence as PauseFence};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec_fence::{ExecFence, Fenced, locked};
    use crate::pause::tests::{TempDir, eventually};
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn a_pause_excludes_execs_and_any_activity_excludes_a_pause() {
        let dir = TempDir::new("fence");
        let (pauses, execs) = (PauseFence::new(&dir.0), ExecFence::new(&dir.0));
        let Fenced::Held(lease) = execs.acquire("box-1").unwrap() else { panic!("free fence is busy") };
        assert!(pauses.try_exclusive("box-1").unwrap().is_none());
        lease.touch();
        let touched = pauses.activity_mtime("box-1").unwrap();
        assert!((touched - std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64()).abs() < 5.0);
        drop(lease);
        let hold = std::cell::RefCell::new(None);
        assert!(eventually(|| {
            let mut slot = hold.borrow_mut();
            if slot.is_none() {
                *slot = pauses.try_exclusive("box-1").unwrap();
            }
            slot.is_some()
        }));
        let hold = hold.into_inner().unwrap();
        assert!(matches!(execs.acquire("box-1").unwrap(), Fenced::Busy));
        assert!(pauses.try_exclusive("box-1").unwrap().is_none());
        hold.release();
        assert!(eventually(|| matches!(execs.acquire("box-1").unwrap(), Fenced::Held(_))));
        let transition = locked(&dir.0.join(".box-1.transition"), libc::LOCK_EX).unwrap().unwrap();
        assert!(pauses.try_exclusive("box-1").unwrap().is_none());
        drop(transition);
        assert!(pauses.try_exclusive("../x").unwrap().is_none());
        let hold = pauses.try_exclusive("box-2").unwrap().expect("a free fence");
        assert_eq!(pauses.activity_mtime("box-2"), None);
        assert!(matches!(execs.acquire("box-2").unwrap(), Fenced::Busy));
        hold.release();
        let fresh = PauseFence::new(dir.0.join("made/locks"));
        assert!(fresh.try_exclusive("box-3").unwrap().is_some());
        let mode = std::fs::metadata(dir.0.join(".box-1.activity")).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}
