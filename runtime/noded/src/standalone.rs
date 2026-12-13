//! Standalone Rust sandbox worker node daemon (`ucloud-noded --standalone-config PATH`).
//!
//! Runs every sandbox worker route, background heartbeat push loop, pause tier,
//! in-process Rust admission ledger, and boot-time/periodic orphan & TTL
//! reconciler with zero Python node agent dependency.

use std::collections::BTreeSet;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::admission::port::LocalAdmission;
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
    /// Optional pinned gVisor commit; when `create.runtime_compatibility_sha256`
    /// is omitted, `StandaloneConfig::load` computes host-local runsc/sidecar
    /// and `/proc/cpuinfo` fingerprints on startup.
    #[serde(default)]
    pub runsc_commit: Option<String>,
}

const GVISOR_COMMIT: &str = "45c1d7d9be43d6c6f93656c5abe3b507d6073f59";
const GVISOR_SIDECARS: &[&str] = &[
    "checkpointgofer",
    "gvisor-proc-umounter",
    "gvisor-sentry-prewarmer",
    "gvisor_sentry",
    "runsc-fd-parking",
    "runsc-metric-server",
    "runsc-netgofer",
];

fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file =
        std::fs::File::open(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

fn cpu_features_sha256_from(cpuinfo_path: &Path) -> Result<String, String> {
    let raw = std::fs::read_to_string(cpuinfo_path)
        .map_err(|_| "direct runtime requires a stable /proc/cpuinfo feature set".to_string())?;
    let line = raw
        .lines()
        .find(|line| line.starts_with("flags") || line.starts_with("Features"))
        .ok_or_else(|| "direct runtime requires a stable /proc/cpuinfo feature set".to_string())?;
    Ok(crate::pyjson::sha256_hex(line))
}

fn installed_sidecar_fingerprints(runsc: &Path, commit: &str) -> Result<Map<String, Value>, String> {
    if commit != GVISOR_COMMIT {
        return Err(format!(
            "gVisor runtime commit {commit} is not the pinned {GVISOR_COMMIT}"
        ));
    }
    let directory = runsc
        .parent()
        .ok_or_else(|| "runsc path has no parent directory".to_string())?
        .join("gvisor-bin");
    let meta = std::fs::symlink_metadata(&directory)
        .map_err(|_| "installed gVisor companion directory is missing or linked".to_string())?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err("installed gVisor companion directory is missing or linked".into());
    }
    let actual: BTreeSet<String> = std::fs::read_dir(&directory)
        .map_err(|e| format!("read {}: {e}", directory.display()))?
        .filter_map(|e| e.ok().and_then(|d| d.file_name().into_string().ok()))
        .collect();
    let expected: BTreeSet<String> = GVISOR_SIDECARS.iter().map(|s| (*s).to_string()).collect();
    if actual != expected {
        return Err("installed gVisor companion executable set mismatch".into());
    }
    let mut out = Map::new();
    for name in GVISOR_SIDECARS {
        let path = directory.join(name);
        let info = std::fs::symlink_metadata(&path)
            .map_err(|_| format!("invalid installed gVisor companion: {name}"))?;
        if !info.file_type().is_file() || (info.permissions().mode() & 0o111) == 0 {
            return Err(format!("invalid installed gVisor companion: {name}"));
        }
        out.insert((*name).to_string(), Value::String(sha256_file(&path)?));
    }
    Ok(out)
}

pub fn boot_config_sha256(
    runsc: &Path,
    runsc_commit: &str,
    network: &str,
    ram_backing: bool,
) -> Result<String, String> {
    let companions = installed_sidecar_fingerprints(runsc, runsc_commit)?;
    let mut settings = Map::new();
    settings.insert("network".into(), Value::String(network.into()));
    settings.insert("platform".into(), Value::String("systrap".into()));
    settings.insert(
        "rootfs_format".into(),
        Value::String("ucloud-host-erofs-environment-v1".into()),
    );
    settings.insert("quota_layout".into(), Value::String("split-memory-v3".into()));
    if ram_backing {
        settings.insert(
            "application_memory_backend".into(),
            Value::String("ram-sparse-capture-v1".into()),
        );
    }
    settings.insert("gvisor_companions".into(), Value::Object(companions));
    Ok(crate::pyjson::sha256_hex(&crate::pyjson::dumps(
        &Value::Object(settings),
    )))
}

fn host_boot_epoch(boot_id_path: &Path) -> String {
    if let Ok(raw) = std::fs::read_to_string(boot_id_path) {
        let trimmed = raw.trim();
        let hex: String = trimmed
            .bytes()
            .filter(|b| *b != b'-')
            .map(|b| (b as char).to_ascii_lowercase())
            .collect();
        if hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return hex;
        }
    }
    crate::memory_fs::random_uuid_v4()
        .map(|u| u.replace('-', ""))
        .unwrap_or_else(|_| "0".repeat(32))
}

impl StandaloneConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let mut cfg: Self = serde_json::from_slice(&bytes)
            .map_err(|e| format!("invalid standalone config {}: {e}", path.display()))?;
        cfg.resolve_host_defaults(
            Path::new("/proc/sys/kernel/random/boot_id"),
            Path::new("/proc/cpuinfo"),
        )?;
        Ok(cfg)
    }

    pub fn resolve_host_defaults(
        &mut self,
        boot_id_path: &Path,
        cpuinfo_path: &Path,
    ) -> Result<(), String> {
        if self.heartbeat.push_bearer_token.is_none() {
            if let Some(token_path) = &self.heartbeat.push_bearer_token_file {
                let raw = std::fs::read_to_string(token_path).map_err(|e| {
                    format!("cannot read heartbeat bearer token {}: {e}", token_path.display())
                })?;
                let trimmed = raw.trim().to_string();
                if !trimmed.is_empty() {
                    self.heartbeat.push_bearer_token = Some(trimmed);
                }
            }
        }

        let existing_epoch = if !self.create.node_epoch.trim().is_empty() {
            Some(self.create.node_epoch.trim().to_string())
        } else if !self.heartbeat.node_epoch.trim().is_empty() {
            Some(self.heartbeat.node_epoch.trim().to_string())
        } else {
            None
        };
        let resolved_epoch = existing_epoch.unwrap_or_else(|| host_boot_epoch(boot_id_path));
        if self.create.node_epoch.trim().is_empty() {
            self.create.node_epoch = resolved_epoch.clone();
        }
        if self.heartbeat.node_epoch.trim().is_empty() {
            self.heartbeat.node_epoch = resolved_epoch;
        }

        if !self.create.init_binary.is_file() {
            for candidate in ["/usr/libexec/docker/docker-init", "/usr/bin/docker-init"] {
                let p = Path::new(candidate);
                if p.is_file() {
                    self.create.init_binary = p.to_path_buf();
                    break;
                }
            }
        }

        if self.create.runtime_compatibility_sha256.trim().is_empty() {
            let commit = self.runsc_commit.as_deref().unwrap_or("").trim();
            let (compat, cpu) = if !commit.is_empty() && self.create.runsc.is_file() {
                let runsc_sha = sha256_file(&self.create.runsc)?;
                let cpu_sha = cpu_features_sha256_from(cpuinfo_path)?;
                let boot_sha = boot_config_sha256(
                    &self.create.runsc,
                    commit,
                    &self.create.network,
                    self.create.application_memory_root.is_some(),
                )?;
                let compat_val = json!({
                    "boot_config_sha256": boot_sha,
                    "runsc_commit": commit,
                    "runsc_sha256": runsc_sha,
                });
                let compat_sha = crate::pyjson::sha256_hex(&crate::pyjson::dumps(&compat_val));
                (compat_sha, Some(cpu_sha))
            } else {
                let fallback = crate::pyjson::sha256_hex(&format!(
                    "{}:{}",
                    self.create.runsc.display(),
                    self.heartbeat.agent_version
                ));
                (fallback, None)
            };
            self.create.runtime_compatibility_sha256 = compat.clone();
            if !self
                .heartbeat
                .capabilities
                .iter()
                .any(|c| c.starts_with("runtime-compat:"))
            {
                self.heartbeat
                    .capabilities
                    .push(format!("runtime-compat:{compat}"));
            }
            if let Some(cpu_sha) = cpu {
                if !self
                    .heartbeat
                    .capabilities
                    .iter()
                    .any(|c| c.starts_with("runtime-cpu:"))
                {
                    self.heartbeat
                        .capabilities
                        .push(format!("runtime-cpu:{cpu_sha}"));
                }
            }
        }
        Ok(())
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
        Some(node.clone()),
        Some(catalog),
        pull_metrics_fn,
        token,
    );

    let lifecycle = NodeLifecycle::new(node.clone(), Some(heartbeat.clone()));
    let _ = lifecycle_cell.set(lifecycle.clone());

    let admission = node
        .admission()
        .cloned()
        .ok_or("standalone node requires Rust admission service")?;
    let job_node = Arc::new(NodeJobs { node: node.clone() });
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
        control: Some(ControlFront::standalone(node.clone(), heartbeat.clone(), lifecycle.clone(), token)),
        create: Some(CreateFront::standalone(node.clone(), heartbeat.clone(), token)),
        exec: Some(ExecFront::standalone(node.clone(), token, exec_limits)),
        files: Some(FilesFront::standalone(node.clone(), token)),
        heartbeat: Some(heartbeat.clone()),
        images: images_front,
        jobs: Some(jobs),
        lifecycle: Some(LifecycleFront::new(lifecycle, token)),
        node: Some(node.clone()),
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::fs;

    #[test]
    fn resolve_host_defaults_reads_boot_id_token_file_and_runsc_fingerprints() {
        let dir = std::env::temp_dir().join(format!(
            "ucloud-standalone-defaults-{}",
            crate::memory_fs::random_uuid_v4().unwrap()
        ));
        let bin_dir = dir.join("bin");
        let sidecar_dir = bin_dir.join("gvisor-bin");
        fs::create_dir_all(&sidecar_dir).unwrap();
        let runsc = bin_dir.join("runsc");
        fs::write(&runsc, b"fake-runsc").unwrap();
        for name in GVISOR_SIDECARS {
            let p = sidecar_dir.join(name);
            fs::write(&p, format!("sidecar-{name}")).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let boot_id = dir.join("boot_id");
        fs::write(&boot_id, "12345678-9abc-def0-1234-56789abcdef0\n").unwrap();
        let cpuinfo = dir.join("cpuinfo");
        fs::write(&cpuinfo, "processor\t: 0\nflags\t\t: fpu vme avx2\n").unwrap();
        let token_file = dir.join("hb.token");
        fs::write(&token_file, "  secret-hb-token \n").unwrap();

        let create_json = json!({
            "state_root": dir.join("state"),
            "image_cache_root": dir.join("images"),
            "volume_mount_root": dir.join("mounts"),
            "storage": {
                "mode": "real",
                "backend_socket": dir.join("b.sock"),
                "global_config_path": dir.join("b.json"),
                "journal_path": dir.join("j.sqlite"),
                "runtime_root": dir.join("r"),
                "mount_root": dir.join("mounts"),
                "hard_capacity_bytes": 1024
            },
            "runsc": runsc,
            "runtime_root": dir.join("runsc-root"),
            "bundle_root": dir.join("bundles"),
            "journal_root": dir.join("journals"),
            "network": "bridge",
            "network_mtu": 1420,
            "network_pool_size": 16,
            "direct_network_allow_tcp": [],
            "dns_named_egress": false,
            "relays_configured": false,
            "network_relays": {},
            "relay_hosts": {},
            "split_memory_backing": true,
            "memory_backing_hard_capacity_bytes": 1024,
            "application_memory_root": "/run/ucloud-sandboxes/application-memory",
            "workspace_initial_grant_mb": 512,
            "demonstrated_memory": true,
            "init_binary": "/usr/libexec/docker-init",
            "managed_init_binary": "/usr/local/libexec/ucloud-sandbox-init",
            "runtime_compatibility_sha256": "",
            "node_epoch": "",
            "exec": {
                "runsc": runsc,
                "runtime_root": dir.join("runsc-root"),
                "warden_locks_dir": dir.join("locks"),
                "warden_paused_dir": dir.join("paused"),
                "active_capacity_configured": true,
                "memory_floor_mib": 512,
                "sessions": {
                    "max_sessions": 64,
                    "max_events_per_session": 64,
                    "completed_retention_seconds": 30.0,
                    "delivered_grace_seconds": 2.0,
                    "output_idle_timeout_seconds": 300.0
                },
                "admission_wait_seconds": 30.0
            },
            "pause": {
                "idle_park_seconds": 0.0,
                "local_waits": {"enabled": false, "endpoints": []}
            },
            "admission": {
                "rust_admission_enabled": true,
                "max_concurrent_startups": 8,
                "max_concurrent_restores": 8,
                "admission_wait_seconds": 30.0,
                "physical_memory_floor_mb": 512,
                "growth_observation_max_age_seconds": 30.0,
                "prefetch_max_bytes": 1073741824,
                "publication_lanes": 16,
                "retry_seconds": 0.21
            },
            "max_file_body_bytes": 268435456,
            "config_sha256": ""
        });
        let create: CreateConfig = serde_json::from_value(create_json).unwrap();
        let mut cfg = StandaloneConfig {
            create,
            heartbeat: HeartbeatConfig {
                job_id: "job-1".into(),
                node_id: "node-1".into(),
                node_url: "http://127.0.0.1:8090".into(),
                agent_version: "0.11.11".into(),
                deployment_id: "dep-1".into(),
                init_version: "init-1".into(),
                node_epoch: String::new(),
                capabilities: vec!["sandbox".into()],
                total_vcpu: 4.0,
                total_memory_mb: 8192,
                total_disk_mb: 32768,
                physical_disk_path: dir.join("mounts"),
                labels: BTreeMap::new(),
                push_url: Some("http://127.0.0.1:8080/v1/heartbeats".into()),
                push_bearer_token: None,
                push_bearer_token_file: Some(token_file),
                push_interval_secs: 20.0,
            },
            trusted_keys_file: None,
            image_catalog_path: None,
            max_concurrent_image_pulls: 8,
            checkpoint_registry_url: None,
            checkpoint_registry_repository: None,
            reconcile_interval_secs: 15.0,
            runsc_commit: Some(GVISOR_COMMIT.into()),
        };
        cfg.resolve_host_defaults(&boot_id, &cpuinfo).unwrap();
        assert_eq!(cfg.create.node_epoch, "123456789abcdef0123456789abcdef0");
        assert_eq!(cfg.heartbeat.node_epoch, "123456789abcdef0123456789abcdef0");
        assert_eq!(cfg.heartbeat.push_bearer_token.as_deref(), Some("secret-hb-token"));
        assert_eq!(cfg.create.runtime_compatibility_sha256.len(), 64);
        assert!(cfg
            .heartbeat
            .capabilities
            .contains(&format!("runtime-compat:{}", cfg.create.runtime_compatibility_sha256)));
        let expected_cpu = crate::pyjson::sha256_hex("flags\t\t: fpu vme avx2");
        assert!(cfg
            .heartbeat
            .capabilities
            .contains(&format!("runtime-cpu:{expected_cpu}")));
        let _ = fs::remove_dir_all(&dir);
    }
}
