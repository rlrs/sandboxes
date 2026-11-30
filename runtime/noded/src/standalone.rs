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
pub fn start_standalone(config: StandaloneConfig, token: &str) -> Result<StandaloneRuntime, String> {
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
    let lifecycle = NodeLifecycle::new(node_cell.clone(), Some(heartbeat.clone()), commits, checkpoint_reg);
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
        exec: Some(ExecFront::with_limits(node_cell.clone(), token, exec_limits)),
        files: Some(FilesFront::new(node_cell.clone(), token)),
        heartbeat: Some(heartbeat.clone()),
        images: images_front,
        jobs: Some(jobs),
        lifecycle: Some(LifecycleFront::new(lifecycle, token)),
        node: Some(node_cell),
        internal: None,
        standalone_token: Some(Bytes::copy_from_slice(token.as_bytes())),
    };

    let pusher = HeartbeatPusher::start(heartbeat.clone());

    // Boot-time orphan & periodic TTL / Deleting reconciler.
    let (reconciler_stop, mut stop_rx) = watch::channel(false);
    let reconcile_node = node.clone();
    let reconcile_hb = heartbeat.clone();
    let interval = Duration::from_secs_f64(config.reconcile_interval_secs.clamp(0.25, 300.0));
    let reconciler_task = tokio::spawn(async move {
        reconcile_once(&reconcile_node, &reconcile_hb).await;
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

/// Reconcile any crashed `Phase::Deleting` registrations or TTL-expired sandboxes.
pub async fn reconcile_once(node: &Arc<NodePipeline>, heartbeat: &Arc<HeartbeatFront>) {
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
