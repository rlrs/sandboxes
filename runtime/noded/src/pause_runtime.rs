//! Standalone pause tier runtime: pause policy (idle pause, reclaim,
//! escalation decisions, status.json) and local model waits.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde_json::Value;
use tokio::sync::mpsc;

use crate::admission::service::AdmissionService;
use crate::admission::sources::{LedgerDemandSource, apply_local_growth};
use crate::local_wait::{
    GrowthEvent, LocalWaitConfig, LocalWaitEvents, LocalWaits, RegistryCandidates, WaitFence,
};
use crate::pause::PauseTier;
use crate::pause_policy::resident::ResidentSampler;
use crate::pause_policy::{
    BoxFuture, DemandSource, Escalated, Escalator, Inventory, PauseFence, PausePolicy,
    PausePolicyHandle, PolicyConfig,
};
use crate::registry::Registry;
use crate::warden::Sandbox;

struct StandaloneEvents {
    wake_hook: Option<WakeHook>,
    growth: mpsc::UnboundedSender<GrowthEvent>,
    policy: Arc<OnceLock<Weak<PausePolicyHandle>>>,
}

impl LocalWaitEvents for StandaloneEvents {
    fn growth(&self, event: GrowthEvent) {
        let _ = self.growth.send(event);
    }

    fn wake(
        &self,
        sandbox_id: String,
        generation: u64,
        operation_id: String,
    ) -> crate::local_wait::BoxFuture<Result<(), String>> {
        if let Some(hook) = &self.wake_hook {
            return hook(sandbox_id, generation, operation_id);
        }
        Box::pin(async { Err("no wake backend configured".into()) })
    }

    fn paused(&self, sandbox_id: &str, generation: u64, request_id: &str) {
        if let Some(policy) = self.policy.get().and_then(Weak::upgrade) {
            policy.record_pause(sandbox_id, generation, request_id);
        }
    }
}

/// The running pause tier. `stop` ends local waits (removing the nft table)
/// and the policy's loops; the daemon calls it on shutdown.
pub struct PauseRuntime {
    policy: Mutex<Option<Arc<PausePolicyHandle>>>,
    waits: Mutex<Option<Arc<LocalWaits>>>,
}

pub type WakeHook =
    Arc<dyn Fn(String, u64, String) -> crate::local_wait::BoxFuture<Result<(), String>> + Send + Sync>;

pub struct PauseInputs {
    pub session: String,
    pub escalator: Option<Arc<dyn Escalator>>,
    pub wake_hook: Option<WakeHook>,
    pub tier: Arc<PauseTier>,
    pub registry: Arc<Registry>,
    pub state_root: PathBuf,
    pub warden_locks_dir: PathBuf,
    pub cgroup_root: PathBuf,
    pub settings: serde_json::Map<String, Value>,
    pub resident_sampling: bool,
    pub admission: Option<Arc<AdmissionService>>,
}

struct NoopEscalator;

impl Escalator for NoopEscalator {
    fn escalate(&self, _sandbox: &Sandbox) -> BoxFuture<Result<Escalated, String>> {
        Box::pin(async { Err("no park escalator configured".into()) })
    }
}

impl PauseRuntime {
    pub fn start(inputs: PauseInputs) -> PauseRuntime {
        let PauseInputs {
            session,
            escalator,
            wake_hook,
            tier,
            registry,
            state_root,
            warden_locks_dir,
            cgroup_root,
            settings,
            resident_sampling,
            admission,
        } = inputs;
        let idle = settings.get("idle_park_seconds").and_then(Value::as_f64).unwrap_or(0.0);
        let mut config = PolicyConfig::new(state_root.clone(), session, idle, tier.config());
        config.resident_sampling = resident_sampling;
        let demand = admission.as_ref().map(|service| {
            let inventory = registry.clone();
            Arc::new(LedgerDemandSource {
                service: service.clone(),
                admission_open: Box::new(move || Inventory::admission_open(&*inventory).unwrap_or(false)),
            }) as Arc<dyn DemandSource>
        });
        let escalator: Arc<dyn Escalator> = escalator.unwrap_or_else(|| Arc::new(NoopEscalator));
        let policy = Arc::new(PausePolicy::start(
            config,
            tier.clone(),
            PauseFence::new(&warden_locks_dir),
            registry.clone(),
            escalator,
            demand,
        ));
        if let Some(service) = &admission {
            let service = service.clone();
            policy.set_resident_pass(Arc::new(move || service.after_resident_pass()));
        }
        let local = settings.get("local_waits").and_then(Value::as_object);
        let waits = local
            .filter(|local| local.get("enabled").and_then(Value::as_bool).unwrap_or(false))
            .and_then(|local| {
                let relays: Vec<(String, u16)> = local
                    .get("endpoints")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|endpoint| {
                        let ip = endpoint.get("ip")?.as_str()?.to_string();
                        let port = u16::try_from(endpoint.get("port")?.as_u64()?).ok()?;
                        Some((ip, port))
                    })
                    .collect();
                let candidates = Arc::new(RegistryCandidates::new(
                    registry.clone(),
                    state_root.join("network-slots.json"),
                    crate::local_wait::NETWORK_CIDR,
                    cgroup_root.clone(),
                ));
                let (growth, queue) = mpsc::unbounded_channel();
                if let Some(service) = &admission {
                    tokio::spawn(apply_local_growth(service.clone(), queue));
                }
                let cell = Arc::new(OnceLock::new());
                let _ = cell.set(Arc::downgrade(&policy));
                let events = Arc::new(StandaloneEvents {
                    wake_hook,
                    growth,
                    policy: cell,
                });
                match LocalWaits::start(
                    LocalWaitConfig::new(relays, candidates),
                    (*tier).clone(),
                    WaitFence::new(&warden_locks_dir),
                    events,
                ) {
                    Ok(waits) => Some(Arc::new(waits)),
                    Err(error) => {
                        eprintln!("ucloud-noded: local model waits are off: {error:?}");
                        None
                    }
                }
            });
        if let Some(waits) = waits.as_ref().map(Arc::downgrade) {
            policy.set_answered(Arc::new(move |sandbox_id: &str, generation: u64| {
                waits.upgrade().is_some_and(|waits| waits.answered(sandbox_id, generation))
            }));
        }
        eprintln!(
            "ucloud-noded: pause tier running (local waits {}, managed resident sampling {})",
            if waits.is_some() { "on" } else { "off" },
            if resident_sampling { "on" } else { "off" }
        );
        PauseRuntime {
            policy: Mutex::new(Some(policy)),
            waits: Mutex::new(waits),
        }
    }

    pub fn sampler(&self) -> Option<Arc<ResidentSampler>> {
        let policy = self.policy.lock().expect("not poisoned");
        policy.as_ref().map(|policy| policy.engine().sampler().clone())
    }

    pub async fn stop(&self) {
        let waits = self.waits.lock().expect("not poisoned").take();
        if let Some(waits) = waits {
            tokio::task::spawn_blocking(move || waits.stop()).await.ok();
        }
        let policy = self.policy.lock().expect("not poisoned").take();
        if let Some(policy) = policy {
            match Arc::try_unwrap(policy) {
                Ok(policy) => policy.stop().await,
                Err(_) => eprintln!("ucloud-noded: the pause policy is still referenced at shutdown"),
            }
        }
    }
}
