//! Standalone Rust `LifecycleNode` implementation backed by `NodePipeline`,
//! `CommitExports`, `HeartbeatFront`, and `RegistryHttpClient` (Wave B5).
//!
//! Also provides `InProcessEscalator` and `wake_hook` so `PauseRuntime`
//! escalates paused sandboxes to RAM-only park and wakes parked sandboxes
//! completely in-process without calling the Python node agent.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use hyper::StatusCode;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::admission::growth::Step;
use crate::commit_export::{CommitExports, CommitRefused};
use crate::exec_fence::ExecFence;
use crate::fsutil::{atomic_write, ensure_private_dir};
use crate::heartbeat::HeartbeatFront;
use crate::lifecycle_front::{BoxFuture, LifecycleError, LifecycleNode};
use crate::node_pipeline::NodePipeline;
use crate::pause_policy::{Escalated, Escalator};
use crate::pause_runtime::WakeHook;
use crate::registry::{GrowthAction, Phase, Registration};
use crate::registry_client::RegistryHttpClient;
use crate::sandbox_record::sandbox_record_json;
use crate::storage::{VolumeOwner, canonical_json};
use crate::warden::Sandbox;

const COMPLETE_MARKER: &str = "COMPLETE";
const MANIFEST_NAME: &str = "manifest.json";
const PARKED_MANAGED_PROCESS_FILE: &str = "managed-process.parked.json";
const CAPTURE_TIMEOUT: Duration = Duration::from_secs(600);

pub fn clear_parked_managed_process(bundle: &std::path::Path) -> std::io::Result<()> {
    save_parked_managed_process(bundle, None)
}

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
    if let Some(mp) = load_parked_managed_process(std::path::Path::new(&reg.bundle)) {
        if let Some(obj) = record.as_object_mut() {
            obj.insert("managed_process".into(), mp);
        }
    }
    record
}

#[derive(Clone)]
pub struct NodeLifecycle {
    node: Arc<OnceLock<Arc<NodePipeline>>>,
    heartbeat: Option<Arc<HeartbeatFront>>,
    commits: Arc<CommitExports>,
    checkpoint_registry: Option<(RegistryHttpClient, String)>,
    published_snapshots: Arc<Mutex<HashMap<(String, i64), Value>>>,
}

impl NodeLifecycle {
    pub fn new(
        node: Arc<OnceLock<Arc<NodePipeline>>>,
        heartbeat: Option<Arc<HeartbeatFront>>,
        commits: Arc<CommitExports>,
        checkpoint_registry: Option<(RegistryHttpClient, String)>,
    ) -> Arc<Self> {
        Arc::new(NodeLifecycle {
            node,
            heartbeat,
            commits,
            checkpoint_registry,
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

    fn require_node(&self) -> Result<Arc<NodePipeline>, LifecycleError> {
        self.node
            .get()
            .cloned()
            .ok_or_else(|| LifecycleError::Unavailable {
                message: "node pipeline is not ready".into(),
                lifecycle_state: None,
                sandbox: None,
            })
    }

    fn advance_activity_epoch(&self) -> Option<i64> {
        self.heartbeat.as_ref().map(|hb| hb.advance_activity_epoch())
    }

    fn sandbox_of(reg: &Registration) -> Sandbox {
        Sandbox {
            sandbox_id: reg.sandbox_id().to_string(),
            generation: reg.sandbox_generation as u64,
            container_id: reg.container_id.clone(),
            bundle: PathBuf::from(&reg.bundle),
            memory_directory: reg.memory_directory.clone(),
            spec_sha256: reg.spec_sha256(),
        }
    }

    fn artifact_generation_dir(node: &NodePipeline, reg: &Registration, hib_gen: u64) -> PathBuf {
        node.config()
            .volume_mount_root
            .join(&reg.memory_directory)
            .join("hibernation")
            .join(hib_gen.to_string())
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

    async fn park_inner(
        &self,
        sandbox_id: &str,
        operation_id: &str,
        _background: bool,
    ) -> Result<(StatusCode, Value), LifecycleError> {
        let node = self.require_node()?;
        let locks_dir = node.config().exec.warden_locks_dir.clone();
        let sid = sandbox_id.to_string();
        let _fence = tokio::task::spawn_blocking(move || ExecFence::new(locks_dir).acquire_transition(&sid))
            .await
            .map_err(|e| unavailable(format!("park fence worker failed: {e}")))?
            .map_err(|e| LifecycleError::Busy(format!("sandbox is busy: {e}")))?;

        let reg_store = node.registry().clone();
        let sid = sandbox_id.to_string();
        let reg = tokio::task::spawn_blocking(move || reg_store.get(&sid))
            .await
            .map_err(|e| unavailable(format!("registry worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?
            .ok_or_else(|| LifecycleError::NotFound(format!("sandbox {sandbox_id} not found")))?;

        if reg.phase != Phase::Owned {
            return Err(LifecycleError::Conflict(format!("sandbox is in phase {}", reg.phase.as_str())));
        }
        let sandbox = Self::sandbox_of(&reg);
        let warden = node.warden().clone();
        let warden_lock = warden.lock(&sandbox).await.map_err(|e| unavailable(e.to_string()))?;

        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let gen_u64 = sandbox.generation;
        let current = tokio::task::spawn_blocking(move || journal.load(&sid, gen_u64))
            .await
            .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?
            .ok_or_else(|| LifecycleError::Conflict("sandbox has no lifecycle journal".into()))?;

        let state = current.get("state").and_then(Value::as_str).unwrap_or("");
        if state == "parked" {
            let mut body = json!({
                "sandbox": parked_sandbox_record(&reg),
                "node_epoch": node.config().node_epoch,
            });
            if let Some(epoch) = self.advance_activity_epoch() {
                body["activity_epoch"] = json!(epoch);
            }
            return Ok((StatusCode::OK, body));
        }
        if state != "running" {
            return Err(LifecycleError::Conflict(format!("cannot park sandbox in state {state}")));
        }
        let revision = current.get("revision").and_then(Value::as_i64).unwrap_or(0);
        let sentry_pid = current
            .get("sentry_pid")
            .and_then(Value::as_u64)
            .ok_or_else(|| unavailable("running journal lacks sentry_pid"))? as u32;
        let sentry_ticks = current
            .get("sentry_start_time_ticks")
            .and_then(Value::as_u64)
            .ok_or_else(|| unavailable("running journal lacks sentry_start_time_ticks"))?;

        // Open verified pidfd fence before thawing or checkpointing.
        let pidfd = warden
            .open_sentry_fence(&sandbox, sentry_pid, sentry_ticks)
            .await
            .map_err(|e| unavailable(e.to_string()))?;

        // Thaw paused sandbox without prefetching pages into RAM.
        node.pause_tier()
            .thaw_locked(&sandbox, &warden_lock, false)
            .await
            .map_err(|e| unavailable(e.to_string()))?;

        // Begin hibernate in journal (running -> hibernating).
        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        let hibernating = tokio::task::spawn_blocking(move || journal.begin_hibernate(&sid, gen_u64, &op, revision))
            .await
            .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
            .map_err(|e| LifecycleError::Conflict(e.to_string()))?;
        let hib_rev = hibernating.get("revision").and_then(Value::as_i64).unwrap_or(revision + 1);
        let hib_gen = hibernating.get("hibernation_generation").and_then(Value::as_u64).unwrap_or(1);

        let gen_dir = Self::artifact_generation_dir(&node, &reg, hib_gen);
        let gen_dir_prep = gen_dir.clone();
        tokio::task::spawn_blocking(move || ensure_private_dir(&gen_dir_prep))
            .await
            .map_err(|e| unavailable(format!("artifact dir worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?;

        let mode = node.memory_mode_for(&reg);
        if let Err(err) = warden.checkpoint(&sandbox, mode, &gen_dir, CAPTURE_TIMEOUT).await {
            let journal = warden.journal().clone();
            let sid = sandbox_id.to_string();
            let op = operation_id.to_string();
            let _ = tokio::task::spawn_blocking(move || journal.rollback_hibernate(&sid, gen_u64, &op, hib_rev)).await;
            return Err(unavailable(format!("checkpoint failed: {err}")));
        }

        // Prepare storage capture if split-backed.
        let owner = VolumeOwner {
            volume_id: reg.workspace_volume_id(),
            sandbox_id: sandbox_id.to_string(),
            sandbox_generation: gen_u64,
        };
        let storage_rev = if reg.memory_reference().is_some() {
            let vol = node
                .storage()
                .get_volume(&owner.volume_id, Map::new())
                .await
                .map_err(|e| unavailable(e.to_string()))?;
            let rev = vol.get("revision").and_then(Value::as_i64).unwrap_or(0);
            let prepared = node
                .storage()
                .prepare_capture(&owner, &format!("{operation_id}:workspace-prepare"), rev, Map::new())
                .await
                .map_err(|e| unavailable(e.to_string()))?;
            prepared.get("revision").and_then(Value::as_i64).unwrap_or(rev + 1)
        } else {
            0
        };

        // Write checkpoint manifest and atomic COMPLETE marker.
        let manifest = json!({
            "version": 3,
            "sandbox_id": sandbox_id,
            "sandbox_generation": gen_u64,
            "hibernation_generation": hib_gen,
            "operation_id": operation_id,
            "spec_sha256": reg.spec_sha256(),
            "container_id": reg.container_id,
        });
        let manifest_bytes = canonical_json(&manifest);
        let manifest_sha256: String = Sha256::digest(&manifest_bytes).iter().map(|b| format!("{b:02x}")).collect();
        let gen_dir_write = gen_dir.clone();
        let m_bytes = manifest_bytes.clone();
        let m_sha = manifest_sha256.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            atomic_write(&gen_dir_write.join(MANIFEST_NAME), &m_bytes)?;
            atomic_write(&gen_dir_write.join(COMPLETE_MARKER), format!("{m_sha}\n").as_bytes())?;
            Ok(())
        })
        .await
        .map_err(|e| unavailable(format!("manifest worker failed: {e}")))?
        .map_err(|e| unavailable(e.to_string()))?;

        // COMPLETE is durable: terminate old sentry and reap runtime.
        let stop_timeout = warden.config().stop_timeout;
        tokio::task::spawn_blocking(move || pidfd.terminate(stop_timeout))
            .await
            .map_err(|e| unavailable(format!("terminate worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?;

        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        let pending = tokio::task::spawn_blocking(move || journal.mark_sentry_reaped(&sid, gen_u64, &op, hib_rev))
            .await
            .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?;
        let pending_rev = pending.get("revision").and_then(Value::as_i64).unwrap_or(hib_rev + 1);

        warden
            .delete_runtime(&sandbox, true)
            .await
            .map_err(|e| unavailable(e.to_string()))?;

        // Snapshot managed-process ledger before unmounting rootfs so parked reads
        // and heartbeats expose it even across daemon restarts.
        let parked_managed = if reg.spec.managed_process() {
            let bundle = sandbox.bundle.clone();
            let sid = sandbox_id.to_string();
            tokio::task::spawn_blocking(move || -> Result<Option<Value>, String> {
                let record = match crate::jobs::files::StateDir::open(&bundle)
                    .and_then(|dir| dir.record(&sid, gen_u64))
                {
                    Ok(rec) => Some(rec.to_json()),
                    Err(crate::jobs::files::ReadError::Missing) => None,
                    Err(err) => return Err(err.to_string()),
                };
                save_parked_managed_process(&bundle, record.as_ref()).map_err(|e| e.to_string())?;
                Ok(record)
            })
            .await
            .map_err(|e| unavailable(format!("managed-process snapshot worker failed: {e}")))?
            .map_err(unavailable)?
        } else {
            None
        };

        // Detach overlay, commit workspace capture, and release the volume.
        node.overlays()
            .park_sandbox(sandbox_id, gen_u64, &sandbox.bundle, &reg.workspace_volume_id())
            .await
            .map_err(|e| unavailable(e.to_string()))?;
        if reg.memory_reference().is_some() {
            node.storage()
                .commit_capture(&owner, &format!("{operation_id}:workspace-commit"), storage_rev, Map::new())
                .await
                .map_err(|e| unavailable(e.to_string()))?;
        }
        node.storage()
            .ensure_released(&owner, &format!("{operation_id}:storage-release"), Map::new())
            .await
            .map_err(|e| unavailable(e.to_string()))?;

        // Commit parked in journal.
        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        let sha = manifest_sha256.clone();
        tokio::task::spawn_blocking(move || journal.commit_parked(&sid, gen_u64, &sha, &op, pending_rev))
            .await
            .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?;

        drop(warden_lock);

        // Notify admission ledger of park transition.
        if let Some(admission) = node.admission() {
            let _ = admission
                .transition(Step {
                    key: (sandbox_id.to_string(), gen_u64),
                    action: GrowthAction::Park,
                    request_id: String::new(),
                    job_id: String::new(),
                    launch_sha256: String::new(),
                })
                .await;
        }

        let mut sandbox_payload = sandbox_record_json(&reg, "parked");
        if let Some(mp) = parked_managed {
            if let Some(obj) = sandbox_payload.as_object_mut() {
                obj.insert("managed_process".into(), mp);
            }
        }
        let mut body = json!({
            "sandbox": sandbox_payload,
            "node_epoch": node.config().node_epoch,
        });
        if let Some(epoch) = self.advance_activity_epoch() {
            body["activity_epoch"] = json!(epoch);
        }
        Ok((StatusCode::OK, body))
    }

    async fn wake_inner(
        &self,
        sandbox_id: &str,
        generation: i64,
        operation_id: &str,
    ) -> Result<Value, LifecycleError> {
        let node = self.require_node()?;
        let locks_dir = node.config().exec.warden_locks_dir.clone();
        let sid = sandbox_id.to_string();
        let _fence = tokio::task::spawn_blocking(move || ExecFence::new(locks_dir).acquire_transition(&sid))
            .await
            .map_err(|e| unavailable(format!("wake fence worker failed: {e}")))?
            .map_err(|e| LifecycleError::Busy(format!("sandbox is busy: {e}")))?;

        let reg_store = node.registry().clone();
        let sid = sandbox_id.to_string();
        let reg = tokio::task::spawn_blocking(move || reg_store.get(&sid))
            .await
            .map_err(|e| unavailable(format!("registry worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?
            .ok_or_else(|| LifecycleError::NotFound(format!("sandbox {sandbox_id} not found")))?;

        if reg.sandbox_generation != generation {
            return Err(LifecycleError::Conflict("wake generation does not own direct sandbox".into()));
        }
        let sandbox = Self::sandbox_of(&reg);
        let warden = node.warden().clone();
        let _warden_lock = warden.lock(&sandbox).await.map_err(|e| unavailable(e.to_string()))?;

        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let gen_u64 = generation as u64;
        let current = tokio::task::spawn_blocking(move || journal.load(&sid, gen_u64))
            .await
            .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
            .map_err(|e| unavailable(e.to_string()))?
            .ok_or_else(|| LifecycleError::Conflict("sandbox has no lifecycle journal".into()))?;

        let state = current.get("state").and_then(Value::as_str).unwrap_or("");
        if state == "running" {
            let mut body = json!({
                "sandbox": sandbox_record_json(&reg, "running"),
                "node_epoch": node.config().node_epoch,
            });
            if let Some(epoch) = self.advance_activity_epoch() {
                body["activity_epoch"] = json!(epoch);
            }
            return Ok(body);
        }
        if state != "parked" {
            return Err(LifecycleError::Conflict(format!("cannot wake sandbox in state {state}")));
        }

        let revision = current.get("revision").and_then(Value::as_i64).unwrap_or(0);
        let hib_gen = current.get("hibernation_generation").and_then(Value::as_u64).unwrap_or(1);
        let gen_dir = Self::artifact_generation_dir(&node, &reg, hib_gen);

        let owner = VolumeOwner {
            volume_id: reg.workspace_volume_id(),
            sandbox_id: sandbox_id.to_string(),
            sandbox_generation: gen_u64,
        };
        node.storage()
            .ensure_mounted(&owner, &format!("{operation_id}:storage-mount"), Map::new())
            .await
            .map_err(|e| LifecycleError::RestoreBusy {
                message: e.to_string(),
                sandbox: Some(parked_sandbox_record(&reg)),
            })?;
        let lower_rootfs = if let Some(lower) = read_overlay_lowerdir(&sandbox.bundle) {
            lower
        } else {
            node.images()
                .lease(reg.spec.image(), reg.spec.environment_root())
                .await
                .map(|lease| lease.image.rootfs)
                .unwrap_or_else(|_| {
                    let digest = reg.image_id.strip_prefix("sha256:").unwrap_or(&reg.image_id);
                    node.config().image_cache_root.join("images").join(digest).join("rootfs")
                })
        };
        if let Err(err) = node
            .overlays()
            .resume_sandbox(sandbox_id, gen_u64, &sandbox.bundle, &reg.workspace_volume_id(), &lower_rootfs)
            .await
        {
            if reg.memory_reference().is_some() {
                let _ = node
                    .storage()
                    .discard_resume(&owner, &format!("{operation_id}:rollback"), Map::new())
                    .await;
            }
            return Err(unavailable(err.to_string()));
        }
        if let Err(err) = node.ensure_network_for(sandbox_id, gen_u64).await {
            return Err(unavailable(err));
        }

        // Remove stale gVisor filestore left in the merged rootfs from the parked
        // capture before invoking `runsc restore` (DirectWarden._remove_captured_filestore).
        let filestore_path = sandbox
            .bundle
            .join("rootfs")
            .join(format!(".gvisor.filestore.{}", sandbox.container_id));
        let filestore_remove = tokio::task::spawn_blocking(move || remove_captured_filestore(&filestore_path))
            .await
            .map_err(|e| unavailable(format!("filestore cleanup worker failed: {e}")))?;
        if let Err(err) = filestore_remove {
            let _ = node
                .overlays()
                .park_sandbox(sandbox_id, gen_u64, &sandbox.bundle, &reg.workspace_volume_id())
                .await;
            let _ = node
                .storage()
                .discard_resume(&owner, &format!("{operation_id}:rollback"), Map::new())
                .await;
            return Err(unavailable(err));
        }

        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        let restoring = tokio::task::spawn_blocking(move || journal.begin_restore(&sid, gen_u64, &op, revision))
            .await
            .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
            .map_err(|e| LifecycleError::Conflict(e.to_string()))?;
        let restore_rev = restoring.get("revision").and_then(Value::as_i64).unwrap_or(revision + 1);

        let mode = node.memory_mode_for(&reg);
        let (pid, ticks) = match warden.restore_paused(&sandbox, mode, &gen_dir, CAPTURE_TIMEOUT).await {
            Ok(pair) => pair,
            Err(err) => {
                let _ = warden.delete_runtime(&sandbox, true).await;
                let _ = node
                    .overlays()
                    .park_sandbox(sandbox_id, gen_u64, &sandbox.bundle, &reg.workspace_volume_id())
                    .await;
                let _ = node
                    .storage()
                    .discard_resume(&owner, &format!("{operation_id}:rollback"), Map::new())
                    .await;
                let journal = warden.journal().clone();
                let sid = sandbox_id.to_string();
                let op = operation_id.to_string();
                let _ = tokio::task::spawn_blocking(move || journal.rollback_restore(&sid, gen_u64, &op, restore_rev)).await;
                return Err(LifecycleError::Unavailable {
                    message: format!("restore failed: {err}"),
                    lifecycle_state: Some("parked".into()),
                    sandbox: Some(parked_sandbox_record(&reg)),
                });
            }
        };

        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        let candidate = tokio::task::spawn_blocking(move || {
            journal.mark_candidate(&sid, gen_u64, &op, restore_rev, pid as u64, ticks)
        })
        .await
        .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
        .map_err(|e| unavailable(e.to_string()))?;
        let cand_rev = candidate.get("revision").and_then(Value::as_i64).unwrap_or(restore_rev + 1);

        if let Err(err) = warden.resume_and_verify(&sandbox, pid, ticks).await {
            let _ = warden.delete_runtime(&sandbox, true).await;
            let _ = node
                .overlays()
                .park_sandbox(sandbox_id, gen_u64, &sandbox.bundle, &reg.workspace_volume_id())
                .await;
            let _ = node
                .storage()
                .discard_resume(&owner, &format!("{operation_id}:rollback"), Map::new())
                .await;
            let journal = warden.journal().clone();
            let sid = sandbox_id.to_string();
            let op = operation_id.to_string();
            let _ = tokio::task::spawn_blocking(move || journal.rollback_restore(&sid, gen_u64, &op, cand_rev)).await;
            return Err(LifecycleError::Unavailable {
                message: format!("resume verification failed: {err}"),
                lifecycle_state: Some("parked".into()),
                sandbox: Some(parked_sandbox_record(&reg)),
            });
        }

        let journal = warden.journal().clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        let bundle_clear = sandbox.bundle.clone();
        tokio::task::spawn_blocking(move || {
            journal.commit_running(&sid, gen_u64, &op, cand_rev, pid as u64, ticks)?;
            let _ = save_parked_managed_process(&bundle_clear, None);
            Ok::<_, crate::journal::JournalError>(())
        })
        .await
        .map_err(|e| unavailable(format!("journal worker failed: {e}")))?
        .map_err(|e| unavailable(e.to_string()))?;

        if let Some(admission) = node.admission() {
            let _ = admission
                .transition(Step {
                    key: (sandbox_id.to_string(), gen_u64),
                    action: GrowthAction::Activate,
                    request_id: String::new(),
                    job_id: String::new(),
                    launch_sha256: String::new(),
                })
                .await;
        }

        let mut body = json!({
            "sandbox": sandbox_record_json(&reg, "running"),
            "node_epoch": node.config().node_epoch,
        });
        if let Some(epoch) = self.advance_activity_epoch() {
            body["activity_epoch"] = json!(epoch);
        }
        Ok(body)
    }
}

impl LifecycleNode for NodeLifecycle {
    fn node_epoch(&self) -> Option<String> {
        self.require_node().ok().map(|n| n.config().node_epoch.clone())
    }

    fn ssh(&self, sandbox_id: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            let node = this.require_node()?;
            let reg_store = node.registry().clone();
            let exists = tokio::task::spawn_blocking(move || reg_store.get(&sid))
                .await
                .map_err(|e| unavailable(format!("registry worker failed: {e}")))?
                .map_err(|e| unavailable(e.to_string()))?;
            if exists.is_none() {
                return Err(LifecycleError::NotFound("sandbox not found".into()));
            }
            Err(LifecycleError::Conflict("direct runsc sandboxes do not expose ssh access".into()))
        })
    }

    fn park(
        &self,
        sandbox_id: &str,
        operation_id: &str,
        background: bool,
    ) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        Box::pin(async move { this.park_inner(&sid, &op, background).await })
    }

    fn wake(&self, sandbox_id: &str, generation: i64, operation_id: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        let op = operation_id.to_string();
        Box::pin(async move { this.wake_inner(&sid, generation, &op).await })
    }

    fn request_snapshot_publication(&self, sandbox_id: &str, generation: i64) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            let node = this.require_node()?;
            let reg_store = node.registry().clone();
            let sid_q = sid.clone();
            let reg = tokio::task::spawn_blocking(move || reg_store.get(&sid_q))
                .await
                .map_err(|e| unavailable(e.to_string()))?
                .map_err(|e| unavailable(e.to_string()))?
                .ok_or_else(|| LifecycleError::NotFound(format!("sandbox {sid} not found")))?;
            if reg.sandbox_generation != generation {
                return Err(LifecycleError::Conflict("publication generation does not own sandbox".into()));
            }
            let owner = VolumeOwner {
                volume_id: reg.workspace_volume_id(),
                sandbox_id: sid.clone(),
                sandbox_generation: generation as u64,
            };
            let published = node
                .storage()
                .ensure_published(&owner, &format!("publish:{sid}:{generation}"), None, Map::new())
                .await
                .map_err(|e| LifecycleError::SnapshotPublicationPending(e.to_string()))?;
            let snapshot_val = Value::Object(published);
            this.published_snapshots
                .lock()
                .expect("not poisoned")
                .insert((sid.clone(), generation), snapshot_val.clone());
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
            let node = this.require_node()?;
            let reg_store = node.registry().clone();
            let sid_q = sid.clone();
            let reg = tokio::task::spawn_blocking(move || reg_store.get(&sid_q))
                .await
                .map_err(|e| unavailable(e.to_string()))?
                .map_err(|e| unavailable(e.to_string()))?
                .ok_or_else(|| LifecycleError::NotFound(format!("sandbox {sid} not found")))?;
            if reg.sandbox_generation != generation || reg.spec_sha256() != spec_hash {
                return Err(LifecycleError::Conflict("parked sandbox identity mismatch".into()));
            }
            let owner = VolumeOwner {
                volume_id: reg.workspace_volume_id(),
                sandbox_id: sid.clone(),
                sandbox_generation: generation as u64,
            };
            let published = node
                .storage()
                .ensure_published(&owner, &format!("publish-parked:{create_op}"), None, Map::new())
                .await
                .map_err(|e| LifecycleError::SnapshotPublicationPending(e.to_string()))?;
            let digest = published
                .get("published_manifest_digest")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let snapshot_val = Value::Object(published);
            this.published_snapshots
                .lock()
                .expect("not poisoned")
                .insert((sid.clone(), generation), snapshot_val.clone());
            Ok(json!({
                "sandbox": sandbox_record_json(&reg, "parked"),
                "node_epoch": node.config().node_epoch,
                "snapshot_manifest_digest": digest,
                "published": snapshot_val,
            }))
        })
    }

    fn evict_published(&self, sandbox_id: &str, generation: i64, _digest: &str) -> BoxFuture<Result<(), LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            let node = this.require_node()?;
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

    fn commit_export(&self, sandbox_id: &str, raw: Value) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            let node = this.require_node()?;
            let commits = this.commits.clone();
            let node_for_hook = node.clone();
            let exporter: crate::commit_export::ExportHook = Arc::new(move |sb_id, generation, tar_path, resume| {
                let reg = node_for_hook
                    .registry()
                    .get(sb_id)
                    .map_err(|e| CommitRefused::new("commit_export_failed", e.to_string(), StatusCode::SERVICE_UNAVAILABLE, true))?
                    .ok_or_else(|| CommitRefused::new("sandbox_not_found", "sandbox not found", StatusCode::NOT_FOUND, false))?;
                if reg.sandbox_generation != generation {
                    return Err(CommitRefused::new(
                        "commit_generation_mismatch",
                        "sandbox generation changed",
                        StatusCode::CONFLICT,
                        false,
                    ));
                }
                if !reg.migration_id.is_empty() {
                    return Err(CommitRefused::new(
                        "commit_source_busy",
                        "sandbox is migrating",
                        StatusCode::CONFLICT,
                        true,
                    ));
                }
                let sandbox = Self::sandbox_of(&reg);
                let journal_rec = node_for_hook
                    .warden()
                    .journal()
                    .load(sb_id, generation as u64)
                    .map_err(|e| CommitRefused::new("commit_export_failed", e.to_string(), StatusCode::SERVICE_UNAVAILABLE, true))?;
                let state = journal_rec
                    .as_ref()
                    .and_then(|j| j.get("state"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if state != "running" {
                    return Err(CommitRefused::new(
                        "commit_source_not_running",
                        format!("sandbox is in state {state}"),
                        StatusCode::CONFLICT,
                        true,
                    ));
                }
                let journal_rec = journal_rec.expect("state checked above");
                let handle = tokio::runtime::Handle::current();
                let tar_dest = tar_path.to_path_buf();
                let (was_paused, size) = handle.block_on(async {
                    let Some(lock) = node_for_hook
                        .warden()
                        .try_lock(&sandbox)
                        .await
                        .map_err(|e| CommitRefused::new("commit_export_failed", e.to_string(), StatusCode::SERVICE_UNAVAILABLE, true))?
                    else {
                        return Err(CommitRefused::new(
                            "commit_source_busy",
                            "sandbox is busy with another lifecycle operation",
                            StatusCode::CONFLICT,
                            true,
                        ));
                    };
                    let was_paused = node_for_hook
                        .warden()
                        .inspect_live_sentry(&sandbox)
                        .await
                        .is_some_and(|(_, status, _)| status == "paused");
                    if !was_paused {
                        node_for_hook
                            .pause_tier()
                            .pause_locked(&sandbox, &lock, &journal_rec)
                            .await
                            .map_err(|e| CommitRefused::new("commit_export_failed", e.to_string(), StatusCode::SERVICE_UNAVAILABLE, true))?;
                    }
                    let export_res = node_for_hook.warden().tar_rootfs_upper(&sandbox, &tar_dest).await;
                    if resume && !was_paused {
                        let _ = node_for_hook.pause_tier().thaw_locked(&sandbox, &lock, false).await;
                    }
                    let size = export_res
                        .map_err(|e| CommitRefused::new("commit_export_failed", e.to_string(), StatusCode::SERVICE_UNAVAILABLE, true))?;
                    Ok((was_paused, size))
                })?;
                Ok((was_paused, Vec::new(), size))
            });
            let result = tokio::task::spawn_blocking(move || commits.request(&sid, &raw, exporter))
                .await
                .map_err(|e| unavailable(format!("commit export worker failed: {e}")))?;
            result.map_err(LifecycleError::CommitRefused)
        })
    }

    fn prepare_migration(
        &self,
        sandbox_id: &str,
        migration_id: &str,
        format: &str,
    ) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        let mid = migration_id.to_string();
        let fmt = format.to_string();
        Box::pin(async move {
            let node = this.require_node()?;
            let reg_store = node.registry().clone();
            let sid_q = sid.clone();
            let reg = tokio::task::spawn_blocking(move || reg_store.get(&sid_q))
                .await
                .map_err(|e| unavailable(e.to_string()))?
                .map_err(|e| unavailable(e.to_string()))?
                .ok_or_else(|| LifecycleError::NotFound(format!("sandbox {sid} not found")))?;
            let owner = VolumeOwner {
                volume_id: reg.workspace_volume_id(),
                sandbox_id: sid.clone(),
                sandbox_generation: reg.sandbox_generation as u64,
            };
            let published = node
                .storage()
                .ensure_published(&owner, &format!("migration-prepare:{mid}"), None, Map::new())
                .await
                .map_err(|e| unavailable(e.to_string()))?;
            let snapshot_val = Value::Object(published);
            let digest: String = Sha256::digest(canonical_json(&snapshot_val))
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            Ok(json!({
                "migration_id": mid,
                "format": fmt,
                "sandbox_id": sid,
                "sandbox_generation": reg.sandbox_generation,
                "snapshot_sha256": digest,
                "snapshot": snapshot_val,
                "checkpoint_registry_repository": this.checkpoint_registry.as_ref().map(|(_, repo)| repo.as_str()).unwrap_or(""),
            }))
        })
    }

    fn import_migration(&self, raw: Value) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        Box::pin(async move {
            let node = this.require_node()?;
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
                .prepare_import(&owner, &format!("migration-import:{mid}"), snapshot, None, Map::new())
                .await
                .map_err(|e| unavailable(e.to_string()))?;
            Ok(json!({
                "sandbox_id": sid,
                "sandbox_generation": generation,
                "migration_id": mid,
                "imported": imported,
            }))
        })
    }

    fn complete_migration(
        &self,
        sandbox_id: &str,
        action: &str,
        migration_id: &str,
        _snapshot_sha256: &str,
    ) -> BoxFuture<Result<Value, LifecycleError>> {
        let this = self.clone();
        let sid = sandbox_id.to_string();
        let action = action.to_string();
        let mid = migration_id.to_string();
        Box::pin(async move {
            let node = this.require_node()?;
            let reg_store = node.registry().clone();
            let sid_q = sid.clone();
            let reg = tokio::task::spawn_blocking(move || reg_store.get(&sid_q))
                .await
                .map_err(|e| unavailable(e.to_string()))?
                .map_err(|e| unavailable(e.to_string()))?;
            match action.as_str() {
                "activate" => {
                    let reg = reg.ok_or_else(|| LifecycleError::NotFound(format!("sandbox {sid} not found")))?;
                    this.wake_inner(&sid, reg.sandbox_generation, &format!("migration-activate:{mid}")).await
                }
                "finalize" | "abort-import" => {
                    if let Some(reg) = reg {
                        node.delete_sandbox(&sid, reg.sandbox_generation)
                            .await
                            .map_err(|e| unavailable(format!("{e:?}")))?;
                    }
                    Ok(json!({"ok": true, "sandbox_id": sid, "action": action, "migration_id": mid}))
                }
                "abort" => Ok(json!({"ok": true, "sandbox_id": sid, "action": "abort", "migration_id": mid})),
                other => Err(LifecycleError::BadRequest(format!("unknown migration action {other}"))),
            }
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
