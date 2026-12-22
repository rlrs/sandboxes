//! Resolve a request once. Only entering the guest acquires locks and thaws.
//! An upload, admission wait, or lock wait may outlive its registration.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::StartTimings;
use crate::exec_fence::{ActivityLease, ExecFence, Fenced};
use crate::fsutil::FileLock;
use crate::journal::Transition;
use crate::node_pipeline::NodePipeline;
use crate::registry::{Phase, Registration};
use crate::runtime_metrics::available_mib;
use crate::warden::{Sandbox, Warden};

#[derive(Debug)]
pub enum AccessError {
    Missing,
    Phase(Phase),
    Changed,
    State(String),
    Deferred(&'static str, &'static str),
    Unavailable,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    Environment,
    File,
    Job,
}

pub(crate) enum Entry<'a> {
    Session(&'a mut StartTimings),
    Helper,
}

impl StartTimings {
    pub(crate) fn record(&mut self, key: &str, duration: Duration) {
        let ms = (duration.as_secs_f64() * 100_000.0).round() / 100.0;
        self.manager.insert(key.into(), ms.into());
    }
}

impl NodePipeline {
    pub(crate) fn owned(&self, id: &str) -> Result<Arc<Registration>, AccessError> {
        let reg = self.registry().get(id).ok().flatten().ok_or(AccessError::Missing)?;
        match reg.phase {
            Phase::Owned => Ok(reg),
            phase => Err(AccessError::Phase(phase)),
        }
    }

    pub(crate) fn check_drain(&self) -> Result<(), AccessError> {
        if self.registry().load_drain().is_ok_and(|d| d.admission_open) {
            return Ok(());
        }
        Err(AccessError::Deferred("node is draining and not accepting new work", "node_admission_closed"))
    }

    fn check_headroom(&self) -> Result<(), AccessError> {
        let config = self.config();
        if config.exec.active_capacity_configured
            && available_mib(config.metrics_override_file.as_deref()).is_none_or(|mib| mib < config.exec.memory_floor_mib)
        {
            return Err(AccessError::Deferred("node memory headroom is below active admission floor", "node_active_exec_deferred"));
        }
        Ok(())
    }

    // Read-only probes must never quarantine or wake a sandbox.
    pub(super) fn lookup_guest(&self, id: &str, kind: Lookup) -> Result<Arc<Registration>, AccessError> {
        let reg = self.owned(id)?;
        match kind {
            Lookup::Environment => return Ok(reg),
            Lookup::Job if !reg.spec.managed_process() => return Err(AccessError::Missing),
            Lookup::Job => {}
            Lookup::File => {
                self.check_drain()?;
                self.check_headroom()?;
            }
        }
        self.check_running(&reg, false)?;
        Ok(reg)
    }

    fn check_running(&self, reg: &Registration, quarantine: bool) -> Result<(), AccessError> {
        let journal = self.warden().journal();
        let unavailable = || AccessError::State("unavailable".into());
        let Some(record) = journal.load(reg.sandbox_id(), reg.sandbox_generation as u64).ok().flatten() else {
            return Err(unavailable());
        };
        if record.running_and_alive(&self.warden().config().proc_root) {
            return Ok(());
        }
        if quarantine && record.state == "running" && record.authority == "live" {
            let step = Transition::Quarantine("sandbox sentry exited unexpectedly".into());
            let updated = journal.transition(&record, step).map_err(|_| unavailable())?;
            return Err(AccessError::State(updated.state));
        }
        Err(AccessError::State(record.state))
    }

    fn check_owner(&self, target: &Registration) -> Result<(), AccessError> {
        let current = self.owned(target.sandbox_id()).map_err(|_| AccessError::Changed)?;
        if current.sandbox_generation != target.sandbox_generation || current.container_id != target.container_id
            || current.created_ns != target.created_ns
        {
            return Err(AccessError::Changed);
        }
        Ok(())
    }

    /// The activity lease excludes pause and park. Delete may proceed under
    /// that lease, so recheck ownership and the sentry under the warden lock.
    pub(crate) async fn enter(
        self: &Arc<Self>, target: Arc<Registration>, entry: Entry<'_>,
    ) -> Result<(ActivityLease, FileLock), AccessError> {
        let node = self.clone();
        let session = matches!(entry, Entry::Session(_));
        let started = Instant::now();
        let (sandbox, lease, lock, fenced, locked) = tokio::task::spawn_blocking(move || {
            // A stale buffered upload should report lost ownership even
            // when the replacement already has a transition in progress.
            if !session {
                node.check_owner(&target)?;
            }
            let fence = ExecFence::new(&node.config().exec.warden_locks_dir);
            let Ok(Fenced::Held(lease)) = fence.acquire(target.sandbox_id()) else {
                return Err(AccessError::Unavailable);
            };
            let fenced = Instant::now();
            let sandbox = Sandbox::from(target.as_ref());
            let path = node.warden().lock_path(&sandbox);
            let lock = Warden::lock_blocking(&path).map_err(|_| AccessError::Unavailable)?;
            let locked = Instant::now();
            node.check_owner(&target)?;
            node.check_running(&target, session)?;
            if session {
                node.check_headroom()?;
            }
            Ok((sandbox, lease, lock, fenced, locked))
        }).await.map_err(|_| AccessError::Unavailable)??;
        let checked = Instant::now();
        let thaw = self.pause_tier().thaw_locked(&sandbox, &lock, true).await.map_err(|_| AccessError::Unavailable)?;
        if let Entry::Session(timings) = entry {
            timings.record("fence_ms", fenced - started);
            timings.record("warden_lock_ms", locked - fenced);
            timings.record("running_ms", checked - locked);
            if let Some(elapsed) = thaw {
                timings.manager.insert("thaw".into(), (elapsed.as_secs_f64() * 1000.0).into());
            }
        }
        Ok((lease, lock))
    }
}
