//! Standalone Rust sandbox worker node daemon (`ucloud-noded --standalone-config PATH`).
//!
//! Runs every sandbox worker route, background heartbeat push loop, pause tier,
//! in-process Rust admission ledger, and boot-time/periodic orphan & TTL
//! reconciler with zero Python node agent dependency.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use serde::Deserialize;
use tokio::sync::watch;

use crate::admission::port::LocalAdmission;
use crate::commit_export::CommitExports;
use crate::control_front::ControlFront;
use crate::create::CreateFront;
use crate::ed25519::load_trusted_keys;
use crate::exec_front::ExecFront;
use crate::files_front::FilesFront;
use crate::heartbeat::{HeartbeatConfig, HeartbeatFront, HeartbeatPusher};
use crate::image::EnvironmentResolver;
use crate::images_front::{EnvironmentPuller, ImageCatalog, ImagesFront, PullMetrics};
use crate::jobs::{JobFront, JobLimits, NodeJobs};
use crate::lifecycle_front::{LifecycleFront, LifecycleNode};
use crate::node_lifecycle::NodeLifecycle;
use crate::node_pipeline::NodePipeline;
use crate::pause_policy::{BoxFuture, Escalated, Escalator};
use crate::pause_runtime::WakeHook;
use crate::pipeline::CreateConfig;
use crate::registry::Phase;
use crate::registry_client::RegistryHttpClient;
use crate::sandbox_record::{is_expired_at, now_utc_ns};
use crate::warden::Sandbox;
use crate::Fronts;

fn default_max_concurrent_image_pulls() -> usize {
    8
}

fn default_reconcile_interval_secs() -> f64 {
    15.0
}

#[derive(Clone, Debug, Deserialize)]
pub struct StandaloneConfig {
    pub create: CreateConfig,
    pub heartbeat: HeartbeatConfig,
    #[serde(default)]
    pub trusted_keys_file: Option<PathBuf>,
    #[serde(default)]
    pub image_catalog_path: Option<PathBuf>,
    #[serde(default = "default_max_concurrent_image_pulls")]
    pub max_concurrent_image_pulls: usize,
    #[serde(default)]
    pub checkpoint_registry_url: Option<String>,
    #[serde(default)]
    pub checkpoint_registry_repository: Option<String>,
    #[serde(default = "default_reconcile_interval_secs")]
    pub reconcile_interval_secs: f64,
}

impl StandaloneConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        serde_json::from_slice(&bytes).map_err(|e| format!("invalid standalone config {}: {e}", path.display()))
    }
}

struct DeferredEscalator {
    lifecycle: Arc<OnceLock<Arc<NodeLifecycle>>>,
}

impl Escalator for DeferredEscalator {
    fn escalate(&self, sandbox: &Sandbox) -> BoxFuture<Result<Escalated, String>> {
        let cell = self.lifecycle.clone();
        let sb = sandbox.clone();
        Box::pin(async move {
            let Some(lifecycle) = cell.get().cloned() else {
                return Err("lifecycle not yet initialized".into());
            };
            lifecycle.escalator().escalate(&sb).await
        })
    }
}

fn deferred_wake_hook(lifecycle: Arc<OnceLock<Arc<NodeLifecycle>>>) -> WakeHook {
    Arc::new(move |sandbox_id, generation, operation_id| {
        let cell = lifecycle.clone();
        Box::pin(async move {
            let Some(lc) = cell.get().cloned() else {
                return Err("lifecycle not yet initialized".into());
            };
            lc.wake(&sandbox_id, generation as i64, &operation_id)
                .await
                .map(|_| ())
                .map_err(|e| format!("{e:?}"))
        })
    })
}

pub struct StandaloneRuntime {
    pub fronts: Fronts,
    pub node: Arc<NodePipeline>,
    pub heartbeat: Arc<HeartbeatFront>,
    pusher: Option<HeartbeatPusher>,
    reconciler_stop: watch::Sender<bool>,
    reconciler_task: Option<tokio::task::JoinHandle<()>>,
}

impl StandaloneRuntime {
    pub async fn shutdown(mut self) {
        let _ = self.reconciler_stop.send(true);
        if let Some(pusher) = self.pusher.take() {
            pusher.stop().await;
        }
        if let Some(task) = self.reconciler_task.take() {
            let _ = task.await;
        }
        self.node.shutdown().await;
    }
}

/// Boot the entire sandbox worker node daemon in pure Rust (no Python agent).
pub async fn start_standalone(config: StandaloneConfig, token: &str) -> Result<StandaloneRuntime, String> {
    let trusted_keys = match &config.trusted_keys_file {
        Some(path) => load_trusted_keys(path).map_err(|e| format!("trusted keys: {e}"))?,
        None => std::collections::HashMap::new(),
    };
    let resolver = match &config.create.environment {
        Some(env_cfg) => {
            let res = EnvironmentResolver::new(
                &env_cfg.registry_url,
                env_cfg.registry_repository.clone(),
                trusted_keys,
            )
            .map_err(|e| format!("environment resolver: {e}"))?;
            Some(Arc::new(res))
        }
        None => None,
    };

    let catalog_path = config
        .image_catalog_path
        .unwrap_or_else(|| config.create.state_root.join("images.json"));
    let catalog = Arc::new(ImageCatalog::open(&catalog_path));

    let lifecycle_cell: Arc<OnceLock<Arc<NodeLifecycle>>> = Arc::new(OnceLock::new());
    let escalator: Arc<dyn Escalator> = Arc::new(DeferredEscalator {
        lifecycle: lifecycle_cell.clone(),
    });
    let wake_hook = deferred_wake_hook(lifecycle_cell.clone());

    let node = Arc::new(NodePipeline::open_standalone(
        config.create.clone(),
        resolver.clone(),
        Some(escalator),
        Some(wake_hook),
    )?);
    let node_cell = Arc::new(OnceLock::new());
    let _ = node_cell.set(node.clone());

    let (images_front, pull_metrics_fn): (Option<Arc<ImagesFront>>, Arc<dyn Fn() -> PullMetrics + Send + Sync>) =
        if let Some(res) = resolver {
            let reg_for_open = node.registry().clone();
            let admission_open = Arc::new(move || {
                reg_for_open
                    .load_drain()
                    .map(|d| d.admission_open)
                    .unwrap_or(false)
            });
            let puller = Arc::new(EnvironmentPuller::new(
                node.images().clone(),
                (*res).clone(),
                admission_open,
            ));
            let front = ImagesFront::new(
                catalog.clone(),
                puller,
                token,
                config.max_concurrent_image_pulls.max(1),
            );
            let front_metrics = front.clone();
            (Some(front), Arc::new(move || front_metrics.pull_metrics()))
        } else {
            (None, Arc::new(PullMetrics::default))
        };

    let heartbeat = HeartbeatFront::new(
        config.heartbeat.clone(),
        node_cell.clone(),
        Some(catalog),
        pull_metrics_fn,
        token,
    );

    let checkpoint_reg = match (&config.checkpoint_registry_url, &config.checkpoint_registry_repository) {
        (Some(url), Some(repo)) if !url.is_empty() && !repo.is_empty() => {
            let client = RegistryHttpClient::new(url)
                .map_err(|e| format!("checkpoint registry client: {e}"))?;
            Some((client, repo.clone()))
        }
        _ => None,
    };
    let commit_reg = checkpoint_reg.as_ref().map(|(c, _)| c.clone());
    let commits = CommitExports::open(&config.create.state_root, commit_reg)
        .map_err(|e| format!("commit exports: {e}"))?;
    let lifecycle = NodeLifecycle::new(node_cell.clone(), Some(heartbeat.clone()), commits);
    let _ = lifecycle_cell.set(lifecycle.clone());

    let admission = node
        .admission()
        .cloned()
        .ok_or("standalone node requires Rust admission service")?;
    let job_node = Arc::new(NodeJobs { node: node_cell.clone() });
    let jobs = JobFront::with_admission(
        job_node,
        Arc::new(LocalAdmission::new(admission)),
        token,
        JobLimits::default(),
    );

    let sess = &config.create.exec.sessions;
    let exec_limits = crate::exec::ExecLimits {
        max_sessions: sess.max_sessions.max(1),
        max_events_per_session: sess.max_events_per_session.max(1),
        completed_retention: Duration::from_secs_f64(sess.completed_retention_seconds.max(1.0)),
        delivered_grace: Duration::from_secs_f64(sess.delivered_grace_seconds.max(0.1)),
        output_idle_timeout: Duration::from_secs_f64(sess.output_idle_timeout_seconds.max(1.0)),
        ..crate::exec::ExecLimits::default()
    };

    let fronts = Fronts {
        control: Some(ControlFront::standalone(node_cell.clone(), heartbeat.clone(), lifecycle.clone(), token)),
        create: Some(CreateFront::standalone(node.clone(), heartbeat.clone(), token)),
        exec: Some(ExecFront::standalone(node_cell.clone(), token, exec_limits)),
        files: Some(FilesFront::standalone(node_cell.clone(), token)),
        heartbeat: Some(heartbeat.clone()),
        images: images_front,
        jobs: Some(jobs),
        lifecycle: Some(LifecycleFront::new(lifecycle, token)),
        node: Some(node_cell),
        internal: None,
        standalone_token: Some(Bytes::copy_from_slice(token.as_bytes())),
    };

    // Reconcile host network rules & nftables relay tables BEFORE heartbeats or
    // HTTP traffic, so relay capabilities are only advertised when nft works
    // and existing relay-only sandboxes keep their firewall rules across restarts.
    if let Some(network) = node.network().cloned() {
        if network.has_relays() {
            tokio::task::spawn_blocking(move || network.reconcile())
                .await
                .map_err(|e| format!("network reconcile worker failed: {e}"))?
                .map_err(|e| format!("network reconcile failed: {e}"))?;
        }
    }

    // Settle crashed creates, deletes, parks, wakes, and dead sentries BEFORE
    // announcing via heartbeats or accepting HTTP traffic.
    reconcile_startup(&node, &heartbeat).await;

    let pusher = HeartbeatPusher::start(heartbeat.clone());

    // Periodic TTL / Deleting reconciler.
    let (reconciler_stop, mut stop_rx) = watch::channel(false);
    let reconcile_node = node.clone();
    let reconcile_hb = heartbeat.clone();
    let interval = Duration::from_secs_f64(config.reconcile_interval_secs.clamp(0.25, 300.0));
    let reconciler_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(interval) => {
                    reconcile_once(&reconcile_node, &reconcile_hb).await;
                }
            }
        }
    });

    Ok(StandaloneRuntime {
        fronts,
        node,
        heartbeat,
        pusher,
        reconciler_stop,
        reconciler_task: Some(reconciler_task),
    })
}

/// Full startup reconciliation after daemon restart or host reboot.
pub async fn reconcile_startup(node: &Arc<NodePipeline>, heartbeat: &Arc<HeartbeatFront>) {
    reconcile_once(node, heartbeat).await;

    let reg_store = node.registry().clone();
    let records = tokio::task::spawn_blocking(move || {
        reg_store
            .snapshot()
            .map(|s| s.records.clone())
            .unwrap_or_default()
    })
    .await
    .unwrap_or_default();

    for reg in records {
        let sid = reg.sandbox_id().to_string();
        let gen_i64 = reg.sandbox_generation;
        let gen_u64 = gen_i64 as u64;
        match reg.phase {
            Phase::Planned | Phase::QuotaReady | Phase::RootfsReady => {
                match node.replay_registration(&reg).await {
                    Ok(_) => {
                        heartbeat.advance_activity_epoch();
                    }
                    Err(err) => {
                        eprintln!(
                            "ucloud-noded: startup replay failed for {sid} (gen {gen_i64}, phase {}): {err:?}",
                            reg.phase.as_str()
                        );
                    }
                }
            }
            Phase::Owned => {
                reconcile_owned(node, heartbeat, &reg, &sid, gen_u64).await;
            }
            Phase::Deleting
            | Phase::ImportPlanned
            | Phase::Importing
            | Phase::ImportReady
            | Phase::MovingOut => {}
        }
    }
}

async fn reconcile_owned(
    node: &Arc<NodePipeline>,
    heartbeat: &Arc<HeartbeatFront>,
    reg: &crate::registry::Registration,
    sid: &str,
    gen_u64: u64,
) {
    let sandbox = Sandbox {
        sandbox_id: sid.to_string(),
        generation: gen_u64,
        container_id: reg.container_id.clone(),
        bundle: PathBuf::from(&reg.bundle),
        memory_directory: reg.memory_directory.clone(),
        spec_sha256: reg.spec_sha256(),
    };
    let warden = node.warden().clone();
    let journal = warden.journal().clone();
    let sid_owned = sid.to_string();
    let Ok(Ok(Some(rec))) = tokio::task::spawn_blocking(move || journal.load(&sid_owned, gen_u64)).await else {
        return;
    };
    let state = rec.get("state").and_then(serde_json::Value::as_str).unwrap_or("");
    let auth = rec.get("authority").and_then(serde_json::Value::as_str).unwrap_or("");
    let rev = rec.get("revision").and_then(serde_json::Value::as_i64).unwrap_or(0);
    let op_id = rec.get("operation_id").and_then(serde_json::Value::as_str).unwrap_or("").to_string();
    let hib_gen = rec.get("hibernation_generation").and_then(serde_json::Value::as_u64).unwrap_or(1);

    match state {
        "running" if auth == "live" => {
            if !crate::exec_front::running(node, &sandbox) {
                let journal = warden.journal().clone();
                let sid_q = sid.to_string();
                let _ = tokio::task::spawn_blocking(move || {
                    journal.quarantine(&sid_q, gen_u64, "sandbox sentry exited unexpectedly", rev)
                })
                .await;
                heartbeat.advance_activity_epoch();
            }
        }
        "hibernating" => {
            let gen_dir = node
                .config()
                .volume_mount_root
                .join(&reg.memory_directory)
                .join("hibernation")
                .join(hib_gen.to_string());
            let complete_path = gen_dir.join("COMPLETE");
            let complete_sha = std::fs::read_to_string(&complete_path)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| s.len() == 64);

            if let Some(sha) = complete_sha {
                // COMPLETE is durable: finish parking.
                if let (Some(pid), Some(ticks)) = (
                    rec.get("sentry_pid").and_then(serde_json::Value::as_u64),
                    rec.get("sentry_start_time_ticks").and_then(serde_json::Value::as_u64),
                ) {
                    if let Ok(pidfd) = warden.open_sentry_fence(&sandbox, pid as u32, ticks).await {
                        let stop_timeout = warden.config().stop_timeout;
                        let _ = tokio::task::spawn_blocking(move || pidfd.terminate(stop_timeout)).await;
                    }
                }
                let journal = warden.journal().clone();
                let sid_m = sid.to_string();
                let op_m = op_id.clone();
                let pending_rev = tokio::task::spawn_blocking(move || {
                    journal.mark_sentry_reaped(&sid_m, gen_u64, &op_m, rev)
                })
                .await
                .ok()
                .and_then(Result::ok)
                .and_then(|m| m.get("revision").and_then(serde_json::Value::as_i64))
                .unwrap_or(rev + 1);
                finish_park_reconcile(node, heartbeat, reg, &sandbox, &op_id, &sha, pending_rev).await;
            } else {
                // No COMPLETE marker: discard partial checkpoint and resume live sentry if still alive.
                let _ = std::fs::remove_dir_all(&gen_dir);
                let sentry_pid = rec.get("sentry_pid").and_then(serde_json::Value::as_u64);
                let sentry_ticks = rec.get("sentry_start_time_ticks").and_then(serde_json::Value::as_u64);
                let alive = match (sentry_pid, sentry_ticks) {
                    (Some(pid), Some(ticks)) => {
                        crate::runsc::start_time_ticks(&warden.config().proc_root, pid as u32)
                            .is_ok_and(|now| now == ticks)
                    }
                    _ => false,
                };
                if alive {
                    let (pid, ticks) = (sentry_pid.unwrap() as u32, sentry_ticks.unwrap());
                    if let Some((_, status, _)) = warden.inspect_live_sentry(&sandbox).await {
                        if status == "paused" {
                            let _ = warden.resume_and_verify(&sandbox, pid, ticks).await;
                        }
                    }
                    let journal = warden.journal().clone();
                    let sid_r = sid.to_string();
                    let op_r = op_id.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        journal.rollback_hibernate(&sid_r, gen_u64, &op_r, rev)
                    })
                    .await;
                } else {
                    let journal = warden.journal().clone();
                    let sid_q = sid.to_string();
                    let _ = tokio::task::spawn_blocking(move || {
                        journal.quarantine(&sid_q, gen_u64, "hibernation interrupted and sentry lost", rev)
                    })
                    .await;
                }
                heartbeat.advance_activity_epoch();
            }
        }
        "hibernating_pending_park" => {
            let gen_dir = node
                .config()
                .volume_mount_root
                .join(&reg.memory_directory)
                .join("hibernation")
                .join(hib_gen.to_string());
            let sha = std::fs::read_to_string(gen_dir.join("COMPLETE"))
                .ok()
                .map(|s| s.trim().to_string())
                .unwrap_or_default();
            if sha.len() == 64 {
                finish_park_reconcile(node, heartbeat, reg, &sandbox, &op_id, &sha, rev).await;
            }
        }
        "restoring" => {
            if let Some((pid, status, ticks)) = warden.inspect_live_sentry(&sandbox).await {
                if matches!(status.as_str(), "paused" | "running") {
                    let cand_rev = if auth != "candidate" {
                        let journal = warden.journal().clone();
                        let sid_c = sid.to_string();
                        let op_c = op_id.clone();
                        match tokio::task::spawn_blocking(move || {
                            journal.mark_candidate(&sid_c, gen_u64, &op_c, rev, pid as u64, ticks)
                        })
                        .await
                        {
                            Ok(Ok(m)) => m.get("revision").and_then(serde_json::Value::as_i64).unwrap_or(rev + 1),
                            _ => rev,
                        }
                    } else {
                        rev
                    };
                    let ok = if status == "paused" {
                        warden.resume_and_verify(&sandbox, pid, ticks).await.is_ok()
                    } else {
                        true
                    };
                    if ok {
                        let journal = warden.journal().clone();
                        let sid_k = sid.to_string();
                        let op_k = op_id.clone();
                        let bundle_k = sandbox.bundle.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            if journal.commit_running(&sid_k, gen_u64, &op_k, cand_rev, pid as u64, ticks).is_ok() {
                                let _ = crate::node_lifecycle::clear_parked_managed_process(&bundle_k);
                            }
                        })
                        .await;
                        heartbeat.advance_activity_epoch();
                        return;
                    }
                }
            }
            // No adoptable sentry: roll back to parked.
            let _ = warden.delete_runtime(&sandbox, true).await;
            let _ = node
                .overlays()
                .park_sandbox(sid, gen_u64, &sandbox.bundle, &reg.workspace_volume_id())
                .await;
            let owner = crate::storage::VolumeOwner {
                volume_id: reg.workspace_volume_id(),
                sandbox_id: sid.to_string(),
                sandbox_generation: gen_u64,
            };
            let _ = node
                .storage()
                .discard_resume(&owner, &format!("{op_id}:reconcile-rollback"), serde_json::Map::new())
                .await;
            let _ = node
                .storage()
                .ensure_released(&owner, &format!("{op_id}:reconcile-release"), serde_json::Map::new())
                .await;
            let journal = warden.journal().clone();
            let sid_r = sid.to_string();
            let op_r = op_id.clone();
            let _ = tokio::task::spawn_blocking(move || {
                journal.rollback_restore(&sid_r, gen_u64, &op_r, rev)
            })
            .await;
            heartbeat.advance_activity_epoch();
        }
        _ => {}
    }
}

async fn finish_park_reconcile(
    node: &Arc<NodePipeline>,
    heartbeat: &Arc<HeartbeatFront>,
    reg: &crate::registry::Registration,
    sandbox: &Sandbox,
    op_id: &str,
    sha: &str,
    pending_rev: i64,
) {
    let _ = node.warden().delete_runtime(sandbox, true).await;
    let _ = node
        .overlays()
        .park_sandbox(&sandbox.sandbox_id, sandbox.generation, &sandbox.bundle, &reg.workspace_volume_id())
        .await;
    let owner = crate::storage::VolumeOwner {
        volume_id: reg.workspace_volume_id(),
        sandbox_id: sandbox.sandbox_id.clone(),
        sandbox_generation: sandbox.generation,
    };
    let _ = node
        .storage()
        .ensure_released(&owner, &format!("{op_id}:reconcile-release"), serde_json::Map::new())
        .await;
    let journal = node.warden().journal().clone();
    let sid = sandbox.sandbox_id.clone();
    let gen_u64 = sandbox.generation;
    let op = op_id.to_string();
    let sha_s = sha.to_string();
    let _ = tokio::task::spawn_blocking(move || journal.commit_parked(&sid, gen_u64, &sha_s, &op, pending_rev)).await;
    heartbeat.advance_activity_epoch();
}

/// Reconcile any crashed `Phase::Deleting` registrations, TTL-expired
/// sandboxes, and DNS-backed relay nftables rules.
pub async fn reconcile_once(node: &Arc<NodePipeline>, heartbeat: &Arc<HeartbeatFront>) {
    if let Some(network) = node.network().cloned() {
        if network.has_relays() {
            if let Ok(Err(err)) = tokio::task::spawn_blocking(move || network.refresh_relays()).await {
                eprintln!("ucloud-noded: relay firewall refresh failed: {err}");
            }
        }
    }
    let reg_store = node.registry().clone();
    let targets: Vec<(String, i64)> = tokio::task::spawn_blocking(move || {
        let Ok(snapshot) = reg_store.snapshot() else {
            return Vec::new();
        };
        let now = now_utc_ns();
        snapshot
            .records
            .iter()
            .filter(|reg| reg.phase == Phase::Deleting || is_expired_at(reg, now))
            .map(|reg| (reg.sandbox_id().to_string(), reg.sandbox_generation))
            .collect()
    })
    .await
    .unwrap_or_default();

    for (sandbox_id, generation) in targets {
        match node.delete_sandbox(&sandbox_id, generation).await {
            Ok(_) => {
                heartbeat.advance_activity_epoch();
            }
            Err(err) => {
                eprintln!("ucloud-noded: reconciler could not delete {sandbox_id} (gen {generation}): {err:?}");
            }
        }
    }
}
