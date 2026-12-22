//! Park, wake and recovery for the standalone sandbox worker.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper::StatusCode;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::admission::growth::Step;
use crate::exec_fence::ExecFence;
use crate::fsutil::{FileLock, atomic_write, ensure_private_dir, fsync_dir, read_owned_file};
use crate::heartbeat::HeartbeatFront;
use crate::journal::{JournalRecord, Transition};
use crate::lifecycle_front::{BoxFuture, LifecycleError, LifecycleNode};
use crate::node_pipeline::NodePipeline;
use crate::pause_policy::{Escalated, Escalator};
use crate::pause_runtime::WakeHook;
use crate::registry::{GrowthAction, Phase, Registration};
use crate::sandbox_record::sandbox_record_json;
use crate::storage::{VolumeAction, VolumeOwner, VolumeState, canonical_json, storage_operation_id};
use crate::warden::{PidFd, Sandbox};

const COMPLETE_MARKER: &str = "COMPLETE";
const MANIFEST_NAME: &str = "manifest.json";
const PARKED_MANAGED_PROCESS_FILE: &str = "managed-process.parked.json";
const CAPTURE_TIMEOUT: Duration = Duration::from_secs(600);

pub fn load_parked_managed_process(bundle: &std::path::Path) -> Option<Value> {
    let bytes = std::fs::read(bundle.join(PARKED_MANAGED_PROCESS_FILE)).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    value.is_object().then_some(value)
}

fn save_parked_managed_process(bundle: &std::path::Path, record: Option<&Value>) -> std::io::Result<()> {
    let path = bundle.join(PARKED_MANAGED_PROCESS_FILE);
    match record {
        Some(value) => atomic_write(&path, &canonical_json(value)),
        None => match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err),
        },
    }
}

fn read_overlay_lowerdir(bundle: &std::path::Path) -> Option<PathBuf> {
    let bytes = std::fs::read(bundle.join(crate::rootfs::OVERLAY_METADATA)).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    let raw = value.get("lowerdir").and_then(Value::as_str)?;
    (!raw.is_empty()).then(|| PathBuf::from(raw))
}

fn parked_sandbox_record(reg: &Registration) -> Value {
    let mut record = sandbox_record_json(reg, "parked");
    if reg.spec.managed_process() && let Some(mp) = load_parked_managed_process(std::path::Path::new(&reg.bundle)) {
        record["managed_process"] = mp;
    }
    record
}

#[derive(Clone)]
pub struct NodeLifecycle {
    node: Arc<NodePipeline>,
    heartbeat: Option<Arc<HeartbeatFront>>,
    published_snapshots: Arc<Mutex<HashMap<(String, i64), Value>>>,
}

impl NodeLifecycle {
    pub fn new(
        node: Arc<NodePipeline>,
        heartbeat: Option<Arc<HeartbeatFront>>,
    ) -> Arc<Self> {
        Arc::new(NodeLifecycle {
            node,
            heartbeat,
            published_snapshots: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn published_snapshot(&self, sandbox_id: &str, generation: i64) -> Option<Value> {
        self.published_snapshots
            .lock()
            .expect("not poisoned")
            .get(&(sandbox_id.to_string(), generation))
            .cloned()
    }

    /// Build an in-process `Escalator` for `PauseRuntime` (no Python RPC).
    pub fn escalator(self: &Arc<Self>) -> Arc<dyn Escalator> {
        Arc::new(InProcessEscalator { lifecycle: self.clone() })
    }

    /// Build an in-process `WakeHook` for `PauseRuntime` local model waits.
    pub fn wake_hook(self: &Arc<Self>) -> WakeHook {
        let lifecycle = self.clone();
        Arc::new(move |sandbox_id, generation, operation_id| {
            let lifecycle = lifecycle.clone();
            Box::pin(async move {
                lifecycle
                    .wake(&sandbox_id, generation as i64, &operation_id)
                    .await
                    .map(|_| ())
                    .map_err(|err| format!("{err:?}"))
            })
        })
    }

    fn registration(&self, id: &str) -> LifecycleResult<Arc<Registration>> {
        self.node.registry().get(id).map_err(failed)?
            .ok_or_else(|| LifecycleError::NotFound(format!("sandbox {id} not found")))
    }

    async fn transition(&self, id: &str, request: Request<'_>) -> LifecycleResult<Value> {
        let locks = self.node.config().exec.warden_locks_dir.clone();
        let sid = id.to_string();
        let _fence = tokio::task::spawn_blocking(move || ExecFence::new(locks).acquire_transition(&sid))
            .await.map_err(failed)?.map_err(|e| LifecycleError::Busy(format!("sandbox is busy: {e}")))?;
        let reg = self.registration(id)?;
        if matches!(request, Request::Park(_)) && reg.phase != Phase::Owned {
            return Err(LifecycleError::Conflict(format!("sandbox is in phase {}", reg.phase.as_str())));
        }
        if let Request::Wake(generation, _) = request && reg.sandbox_generation != generation {
            return Err(LifecycleError::Conflict("wake generation does not own direct sandbox".into()));
        }
        let mut op = Operation::open(&self.node, &reg).await?;
        let initial_revision = op.record.revision;
        if matches!(op.record.state.as_str(), "hibernating" | "restoring") {
            op.recover().await?;
        }
        match (request, op.record.state.as_str()) {
            (Request::Park(id), "running") => op.park(id).await?,
            (Request::Wake(_, id), "parked") => op.wake(id).await?,
            (Request::Park(_), "parked") | (Request::Wake(_, _), "running") => {}
            (_, state) => return Err(LifecycleError::Conflict(format!("sandbox is in state {state}"))),
        }
        let changed = op.record.revision != initial_revision;
        let parked = op.record.state == "parked";
        drop(op);
        if changed && let Some(admission) = self.node.admission() {
            let action = if parked { GrowthAction::Park } else { GrowthAction::Activate };
            let _ = admission.transition(Step::new(&(id.into(), reg.sandbox_generation as u64), action)).await;
        }
        let sandbox = if parked { parked_sandbox_record(&reg) } else { sandbox_record_json(&reg, "running") };
        let mut body = json!({"sandbox": sandbox, "node_epoch": self.node.config().node_epoch});
        if let Some(hb) = &self.heartbeat {
            body["activity_epoch"] = json!(hb.advance_activity_epoch());
        }
        Ok(body)
    }

    async fn publish(&self, reg: &Registration, operation: &str) -> LifecycleResult<Value> {
        let owner = VolumeOwner::from(reg);
        let action = VolumeAction::Publish { expected_revision: None };
        let published = self.node.storage().converge(&owner, operation, action).await
            .map_err(|e| LifecycleError::SnapshotPublicationPending(e.to_string()))?.to_json_value();
        self.published_snapshots.lock().expect("not poisoned")
            .insert((owner.sandbox_id, reg.sandbox_generation), published.clone());
        Ok(published)
    }
}

enum Request<'a> {
    Park(&'a str),
    Wake(i64, &'a str),
}

type LifecycleResult<T> = std::result::Result<T, LifecycleError>;

fn failed(error: impl std::fmt::Display) -> LifecycleError {
    unavailable(error.to_string())
}

async fn blocking<T: Send + 'static, E: std::fmt::Display + Send + 'static>(
    work: impl FnOnce() -> std::result::Result<T, E> + Send + 'static,
) -> LifecycleResult<T> {
    tokio::task::spawn_blocking(work).await.map_err(failed)?.map_err(failed)
}

/// A single sandbox generation under its warden lock. Both requests and
/// startup recovery advance the same durable record, one fenced step at a time.
struct Operation<'a> {
    node: &'a NodePipeline,
    reg: &'a Registration,
    sandbox: Sandbox,
    owner: VolumeOwner,
    record: JournalRecord,
    lock: FileLock,
}

impl<'a> Operation<'a> {
    async fn open(node: &'a NodePipeline, reg: &'a Registration) -> LifecycleResult<Self> {
        let sandbox = Sandbox::from(reg);
        let lock = node.warden().lock(&sandbox).await.map_err(failed)?;
        let journal = node.warden().journal().clone();
        let id = sandbox.sandbox_id.clone();
        let generation = sandbox.generation;
        let record = blocking(move || journal.load(&id, generation)).await?
            .ok_or_else(|| LifecycleError::Conflict("sandbox has no lifecycle journal".into()))?;
        if record.spec_sha256 != sandbox.spec_sha256 {
            return Err(LifecycleError::Conflict("sandbox journal identity mismatch".into()));
        }
        Ok(Self { node, reg, sandbox, owner: VolumeOwner::from(reg), record, lock })
    }

    async fn advance(&mut self, step: Transition) -> LifecycleResult<()> {
        let journal = self.node.warden().journal().clone();
        let expected = self.record.clone();
        let starting = matches!(step, Transition::BeginHibernate(_) | Transition::BeginRestore(_));
        self.record = tokio::task::spawn_blocking(move || journal.transition(&expected, step))
            .await.map_err(failed)?
            .map_err(|e| if starting { LifecycleError::Conflict(e.to_string()) } else { failed(e) })?;
        Ok(())
    }

    fn checkpoint_dir(&self) -> PathBuf {
        self.node.config().volume_mount_root.join(&self.sandbox.memory_directory)
            .join("hibernation").join(self.record.hibernation_generation.to_string())
    }

    fn split(&self) -> bool {
        !self.reg.memory_allocation_id.is_empty()
    }

    async fn detach(&self) -> LifecycleResult<()> {
        self.node.overlays().park_sandbox(
            self.reg.sandbox_id(), self.sandbox.generation, &self.sandbox.bundle, &self.owner.volume_id,
        ).await.map_err(failed)
    }

    async fn park(&mut self, op: &str) -> LifecycleResult<()> {
        let warden = self.node.warden();
        let (pid, ticks) = self.record.sentry().ok_or_else(|| unavailable("running journal lacks sentry"))?;
        let fence = warden.open_sentry_fence(&self.sandbox, pid, ticks).await.map_err(failed)?;
        self.node.pause_tier().thaw_locked(&self.sandbox, &self.lock, false).await.map_err(failed)?;
        self.advance(Transition::BeginHibernate(op.into())).await?;
        let sha = match self.capture().await {
            Ok(sha) => sha,
            Err(error) => {
                // Even a failed directory fsync can leave COMPLETE visible.
                self.recover_park().await?;
                if self.record.state != "parked" {
                    return Err(error);
                }
                return Ok(());
            }
        };
        self.finish_park(sha, Some(fence)).await
    }

    async fn capture(&self) -> LifecycleResult<String> {
        let dir = self.checkpoint_dir();
        let prepare = dir.clone();
        blocking(move || ensure_private_dir(&prepare)).await?;
        let mode = self.node.memory_mode_for(self.reg);
        self.node.warden().checkpoint(&self.sandbox, mode, &dir, CAPTURE_TIMEOUT).await.map_err(failed)?;
        if self.split() {
            self.node.storage().converge(&self.owner, &self.record.operation_id, VolumeAction::PreparePark)
                .await.map_err(failed)?;
        }
        let manifest = self.manifest();
        blocking(move || {
            let sha = format!("{:x}", Sha256::digest(&manifest));
            atomic_write(&dir.join(MANIFEST_NAME), &manifest)?;
            atomic_write(&dir.join(COMPLETE_MARKER), format!("{sha}\n").as_bytes())?;
            Ok::<_, std::io::Error>(sha)
        }).await
    }

    fn manifest(&self) -> Vec<u8> {
        canonical_json(&json!({
            "version": 3,
            "sandbox_id": self.sandbox.sandbox_id,
            "sandbox_generation": self.sandbox.generation,
            "hibernation_generation": self.record.hibernation_generation,
            "operation_id": self.record.operation_id,
            "spec_sha256": self.sandbox.spec_sha256,
            "container_id": self.sandbox.container_id,
        }))
    }

    async fn finish_park(&mut self, sha: String, fence: Option<PidFd>) -> LifecycleResult<()> {
        let warden = self.node.warden();
        if self.record.authority == "live" {
            if let Some(handle) = fence {
                let timeout = warden.config().stop_timeout;
                blocking(move || handle.terminate(timeout)).await?;
            }
            self.advance(Transition::SentryReaped).await?;
        }
        warden.delete_runtime(&self.sandbox, true).await.map_err(failed)?;
        if self.reg.spec.managed_process() {
            self.snapshot_managed_process().await?;
        }
        self.detach().await?;
        let op = &self.record.operation_id;
        if self.split() {
            self.node.storage().converge(&self.owner, op, VolumeAction::CommitPark).await.map_err(failed)?;
        } else {
            self.node.storage().converge(&self.owner, &format!("{op}:storage-release"), VolumeAction::Release)
                .await.map_err(failed)?;
        }
        self.advance(Transition::Park(sha)).await
    }

    async fn snapshot_managed_process(&self) -> LifecycleResult<()> {
        let bundle = self.sandbox.bundle.clone();
        let sid = self.sandbox.sandbox_id.clone();
        let generation = self.sandbox.generation;
        // A crash after detach must not erase the already captured ledger.
        if !crate::image::mount_present(&bundle.join("rootfs"), &self.node.overlays().probe).await.map_err(failed)? {
            return Ok(());
        }
        blocking(move || {
            let record = match crate::jobs::files::StateDir::open(&bundle).and_then(|dir| dir.record(&sid, generation)) {
                Ok(rec) => Some(rec.to_json()),
                Err(crate::jobs::files::ReadError::Missing) => None,
                Err(err) => return Err(err.to_string()),
            };
            save_parked_managed_process(&bundle, record.as_ref()).map_err(|e| e.to_string())
        }).await
    }

    async fn recover_park(&mut self) -> LifecycleResult<()> {
        let dir = self.checkpoint_dir();
        let complete = blocking(move || {
            let marker = read_owned_file(&dir.join(COMPLETE_MARKER), 128)?;
            // The writer may have stopped between rename and directory fsync.
            if marker.is_some() {
                fsync_dir(&dir)?;
            }
            Ok::<_, std::io::Error>(marker)
        }).await?;
        if complete.is_none() && !self.split() && self.record.authority == "pending" {
            // Legacy volumes contain COMPLETE itself. Only a durable release
            // for this exact park proves the marker went away with the mount.
            let volume = self.node.storage().get_volume(&self.owner.volume_id).await.map_err(failed)?;
            let op = format!("{}:storage-release", self.record.operation_id);
            if volume.owner() != self.owner || volume.state != VolumeState::Released
                || volume.operation_id != storage_operation_id(&self.owner, &op, "release")
            {
                return Err(unavailable("cannot verify released checkpoint volume"));
            }
            let sha = format!("{:x}", Sha256::digest(self.manifest()));
            return self.advance(Transition::Park(sha)).await;
        }
        let warden = self.node.warden();
        let live = self.record.sentry().filter(|&(pid, ticks)| {
            crate::runsc::start_time_ticks(&warden.config().proc_root, pid).is_ok_and(|now| now == ticks)
        });
        if let Some(bytes) = complete {
            let sha = std::str::from_utf8(&bytes).map_err(failed)?.trim();
            if sha != format!("{:x}", Sha256::digest(self.manifest())) {
                return Err(unavailable("invalid COMPLETE marker"));
            }
            let fence = match live {
                Some((pid, ticks)) => Some(warden.open_sentry_fence(&self.sandbox, pid, ticks).await.map_err(failed)?),
                None => None,
            };
            return self.finish_park(sha.into(), fence).await;
        }

        // Without COMPLETE the original runtime is still authoritative.
        let Some((pid, ticks)) = live else {
            return self.advance(Transition::Quarantine("hibernation interrupted and sentry lost".into())).await;
        };
        if self.split() {
            self.node.storage().converge(&self.owner, &self.record.operation_id, VolumeAction::AbortPark)
                .await.map_err(failed)?;
        }
        let dir = self.checkpoint_dir();
        blocking(move || match std::fs::remove_dir_all(dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => result,
        }).await?;
        let (found, status, start) = warden.inspect_live_sentry(&self.sandbox).await
            .ok_or_else(|| unavailable("cannot verify original sentry"))?;
        if (found, start) != (pid, ticks) {
            return Err(unavailable("original sentry changed"));
        }
        match status.as_str() {
            "paused" => warden.resume_and_verify(&self.sandbox, pid, ticks).await.map_err(failed)?,
            "running" => {}
            _ => return Err(unavailable("original sentry cannot resume")),
        }
        self.advance(Transition::RollbackHibernate).await
    }

    async fn wake(&mut self, op: &str) -> LifecycleResult<()> {
        // A crash during mount must roll back the temporary workspace too.
        self.advance(Transition::BeginRestore(op.into())).await?;
        if let Err(error) = self.prepare_restore().await {
            self.rollback_restore().await?;
            return Err(error);
        }
        let mode = self.node.memory_mode_for(self.reg);
        match self.node.warden().restore_paused(&self.sandbox, mode, &self.checkpoint_dir(), CAPTURE_TIMEOUT).await {
            Ok((pid, ticks)) => self.finish_restore(pid, ticks, true).await,
            Err(err) => self.restore_failed(format!("restore failed: {err}")).await,
        }
    }

    async fn prepare_restore(&self) -> LifecycleResult<()> {
        let reg = self.reg;
        let sb = &self.sandbox;
        let mount = format!("{}:storage-mount", self.record.operation_id);
        self.node.storage().converge(&self.owner, &mount, VolumeAction::Mount)
            .await.map_err(|e| LifecycleError::RestoreBusy {
                message: e.to_string(), sandbox: Some(parked_sandbox_record(reg)),
            })?;
        let lower = match read_overlay_lowerdir(&sb.bundle) {
            Some(lower) => lower,
            None => self.node.images().lease(reg.spec.image(), reg.spec.environment_root()).await
                .map(|lease| lease.image.rootfs)
                .unwrap_or_else(|_| {
                    let digest = reg.image_id.strip_prefix("sha256:").unwrap_or(&reg.image_id);
                    self.node.config().image_cache_root.join("images").join(digest).join("rootfs")
                }),
        };
        self.node.overlays().resume_sandbox(
            reg.sandbox_id(), sb.generation, &sb.bundle, &self.owner.volume_id, &lower,
        ).await.map_err(failed)?;
        let policy = crate::network::RelayPolicy::from_parts(reg.spec.network_egress(), reg.spec.network_relay());
        self.node.ensure_network_for(reg.sandbox_id(), sb.generation, policy).await.map_err(unavailable)?;
        let filestore = sb.bundle.join("rootfs").join(format!(".gvisor.filestore.{}", sb.container_id));
        blocking(move || remove_captured_filestore(&filestore)).await
    }

    async fn finish_restore(&mut self, pid: u32, ticks: u64, paused: bool) -> LifecycleResult<()> {
        if self.record.authority != "candidate" {
            self.advance(Transition::Candidate(pid, ticks)).await?;
        } else if self.record.candidate_pid.zip(self.record.candidate_start_time_ticks) != Some((pid, ticks)) {
            return Err(unavailable("restore candidate identity changed"));
        }
        if paused && let Err(err) = self.node.warden().resume_and_verify(&self.sandbox, pid, ticks).await {
            return self.restore_failed(format!("resume verification failed: {err}")).await;
        }
        self.advance(Transition::Running(pid, ticks)).await?;
        if self.reg.spec.managed_process() {
            let bundle = self.sandbox.bundle.clone();
            let _ = blocking(move || save_parked_managed_process(&bundle, None)).await;
        }
        Ok(())
    }

    async fn rollback_restore(&mut self) -> LifecycleResult<()> {
        self.node.warden().delete_runtime(&self.sandbox, true).await.map_err(failed)?;
        self.detach().await?;
        let rollback = format!("{}:rollback", self.record.operation_id);
        self.node.storage().converge(&self.owner, &rollback, VolumeAction::Discard).await.map_err(failed)?;
        self.advance(Transition::RollbackRestore).await
    }

    async fn restore_failed(&mut self, message: String) -> LifecycleResult<()> {
        self.rollback_restore().await?;
        Err(LifecycleError::Unavailable {
            message, lifecycle_state: Some("parked".into()), sandbox: Some(parked_sandbox_record(self.reg)),
        })
    }

    async fn recover(&mut self) -> LifecycleResult<()> {
        let warden = self.node.warden();
        match self.record.state.as_str() {
            "running" if self.record.authority == "live" && !self.record.running_and_alive(&warden.config().proc_root) => {
                self.advance(Transition::Quarantine("sandbox sentry exited unexpectedly".into())).await
            }
            "hibernating" => self.recover_park().await,
            "restoring" => match warden.inspect_live_sentry(&self.sandbox).await {
                Some((pid, status, ticks)) if matches!(status.as_str(), "paused" | "running") => {
                    self.finish_restore(pid, ticks, status == "paused").await
                }
                _ => self.rollback_restore().await,
            },
            _ => Ok(()),
        }
    }
}

pub(crate) async fn reconcile_owned(node: &NodePipeline, reg: &Registration) -> LifecycleResult<bool> {
    let mut op = Operation::open(node, reg).await?;
    let revision = op.record.revision;
    op.recover().await?;
    Ok(op.record.revision != revision)
}

impl LifecycleNode for NodeLifecycle {
    fn node_epoch(&self) -> Option<String> {
        Some(self.node.config().node_epoch.clone())
    }

    fn park(
        &self,
        sandbox_id: &str,
        operation_id: &str,
        _background: bool,
    ) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        Box::pin(async move { this.transition(&sid, Request::Park(&op)).await.map(|body| (StatusCode::OK, body)) })
    }

    fn wake(&self, sandbox_id: &str, generation: i64, operation_id: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        Box::pin(async move { this.transition(&sid, Request::Wake(generation, &op)).await })
    }

    fn request_snapshot_publication(&self, sandbox_id: &str, generation: i64) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            let reg = this.registration(&sid)?;
            if reg.sandbox_generation != generation {
                return Err(LifecycleError::Conflict("publication generation does not own sandbox".into()));
            }
            let snapshot_val = this.publish(&reg, &format!("publish:{sid}:{generation}")).await?;
            Ok(json!({
                "sandbox_id": sid,
                "generation": generation,
                "published": snapshot_val,
            }))
        })
    }

    fn publish_parked(
        &self,
        sandbox_id: &str,
        generation: i64,
        create_operation_id: &str,
        spec_hash: &str,
    ) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        let create_op = create_operation_id.to_string();
        let spec_hash = spec_hash.to_string();
        Box::pin(async move {
            let reg = this.registration(&sid)?;
            if reg.sandbox_generation != generation || reg.spec_sha256() != spec_hash {
                return Err(LifecycleError::Conflict("parked sandbox identity mismatch".into()));
            }
            let snapshot_val = this.publish(&reg, &format!("publish-parked:{create_op}")).await?;
            Ok(json!({
                "sandbox": sandbox_record_json(&reg, "parked"),
                "node_epoch": this.node.config().node_epoch,
                "snapshot_manifest_digest": snapshot_val["published_manifest_digest"],
                "published": snapshot_val,
            }))
        })
    }

    fn evict_published(&self, sandbox_id: &str, generation: i64, _digest: &str) -> BoxFuture<Result<(), LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            let node = &this.node;
            this.published_snapshots
                .lock()
                .expect("not poisoned")
                .remove(&(sid.clone(), generation));
            node.delete_sandbox(&sid, generation)
                .await
                .map(|_| ())
                .map_err(|e| unavailable(format!("{e:?}")))
        })
    }

    fn import_migration(&self, raw: Value) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        Box::pin(async move {
            let node = &this.node;
            let obj = raw
                .as_object()
                .ok_or_else(|| LifecycleError::BadRequest("migration import payload must be a JSON object".into()))?;
            let sid = obj
                .get("sandbox_id")
                .and_then(Value::as_str)
                .ok_or_else(|| LifecycleError::BadRequest("sandbox_id is required".into()))?;
            let generation = obj
                .get("sandbox_generation")
                .and_then(Value::as_u64)
                .filter(|&g| g >= 1)
                .ok_or_else(|| LifecycleError::BadRequest("sandbox_generation must be positive".into()))?;
            let mid = obj
                .get("migration_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| LifecycleError::BadRequest("migration_id is required".into()))?;
            let snapshot = obj
                .get("snapshot")
                .cloned()
                .ok_or_else(|| LifecycleError::BadRequest("snapshot is required".into()))?;
            let volume_id = obj
                .get("volume_id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("workspace-{sid}.sandbox-{generation}"));
            let owner = VolumeOwner {
                volume_id,
                sandbox_id: sid.to_string(),
                sandbox_generation: generation,
            };
            let imported = node
                .storage()
                .converge(&owner, &format!("migration-import:{mid}"), VolumeAction::Import {
                    publication: snapshot, capture_id: String::new(),
                })
                .await
                .map_err(|e| unavailable(e.to_string()))?;
            Ok(json!({
                "sandbox_id": sid,
                "sandbox_generation": generation,
                "migration_id": mid,
                "imported": imported.to_json_value(),
            }))
        })
    }
}

struct InProcessEscalator {
    lifecycle: Arc<NodeLifecycle>,
}

impl Escalator for InProcessEscalator {
    fn escalate(&self, sandbox: &Sandbox) -> crate::pause_policy::BoxFuture<Result<Escalated, String>> {
        let lifecycle = self.lifecycle.clone();
        let sid = sandbox.sandbox_id.clone();
        let op = format!("escalate:{}:{}", sandbox.sandbox_id, sandbox.generation);
        Box::pin(async move {
            match lifecycle.park(&sid, &op, false).await {
                Ok((_, body)) => {
                    let state = body
                        .pointer("/sandbox/lifecycle_state")
                        .and_then(Value::as_str)
                        .unwrap_or("parked");
                    if state == "running" {
                        Ok(Escalated::Running)
                    } else {
                        Ok(Escalated::Parked)
                    }
                }
                Err(err) => Err(format!("in-process park escalation failed: {err:?}")),
            }
        })
    }
}

fn remove_captured_filestore(path: &std::path::Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("could not stat captured filestore: {e}")),
    };
    if !meta.file_type().is_file() || meta.uid() != crate::fsutil::euid() {
        return Err("captured runtime filestore is not an owned regular file".into());
    }
    std::fs::remove_file(path).map_err(|e| format!("could not unlink captured filestore: {e}"))?;
    if let Some(parent) = path.parent() {
        crate::fsutil::fsync_dir(parent).map_err(|e| format!("could not fsync rootfs after filestore unlink: {e}"))?;
    }
    Ok(())
}

fn unavailable(message: impl Into<String>) -> LifecycleError {
    LifecycleError::Unavailable {
        message: message.into(),
        lifecycle_state: None,
        sandbox: None,
    }
}
