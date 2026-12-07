//! The create pipeline the daemon runs between the agent's admit and finish:
//! direct_provisioner.py `create` and `_advance` (create-pipeline spec S2 to
//! S13), resumable from every registry phase so a gateway replay of a crashed
//! create continues where it stopped.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use hyper::{Method, StatusCode};
use serde_json::{Map, Value, json};

use crate::admission::service::{AdmissionService, ServiceConfig, Sources};
use crate::admission::sources::{AgentSocketProbe, CachedMetrics, NodeObservations};
use crate::agent_rpc::AgentClient;
use crate::create::{Admitted, CreateError, Pipeline};
use crate::dedicated::{DedicatedError, DedicatedPool};
use crate::pause_policy::PressureSampler;
use crate::guest;
use crate::image::{EnvironmentBackendClient, ImageError, ImageLease, ImageStore, MountProbe};
use crate::memory_backing::{ActiveMode, MemoryBackingConfig, MemoryBackingError, MemoryBackingRef, MemoryBackingStore, XfsMemoryQuota};
use crate::network::{NetworkError, NetworkManager, RelayPolicy, TcpEgress};
use crate::oci::{self, NetworkMode, OciBuilder, OciError};
use crate::pause::{PauseConfig, PauseTier};
use crate::pipeline::{CreateConfig, spec_supported};
use crate::registry::{self, DiskClaim, MIB, Phase, PlanRequest, Quota, Registration, Registry, RegistryError, Rootfs};
use crate::rootfs::{OverlayManager, RootfsError};
use crate::storage::{StorageClient, StorageError, VolumeOwner};
use crate::timings::Timings;
use crate::warden::{MemoryMode, Sandbox, Warden, WardenConfig, WardenError};

impl From<RegistryError> for CreateError {
    fn from(error: RegistryError) -> Self {
        match error {
            RegistryError::RegistrationOwned(message) => CreateError::RegistrationOwned(message),
            RegistryError::CapacityUnavailable(message) => CreateError::Capacity(message),
            RegistryError::Invalid(message) => CreateError::Invalid(message),
            other => CreateError::Unavailable(other.message().to_string()),
        }
    }
}

impl From<MemoryBackingError> for CreateError {
    fn from(error: MemoryBackingError) -> Self {
        match error {
            MemoryBackingError::Busy(message) => CreateError::MemoryDraining(message),
            MemoryBackingError::Invalid(message) => CreateError::Invalid(message),
            // OS, SQLite and xfs_quota failures are the node's: ambiguous.
            other => CreateError::Unavailable(other.to_string()),
        }
    }
}

impl From<StorageError> for CreateError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Capacity(message) => CreateError::Capacity(message),
            other => CreateError::Unavailable(other.to_string()),
        }
    }
}

impl From<ImageError> for CreateError {
    fn from(error: ImageError) -> Self {
        match error {
            ImageError::DeviceCapacity(message) => CreateError::Capacity(message),
            ImageError::Invalid(message) => CreateError::Invalid(message),
            other => CreateError::Unavailable(other.to_string()),
        }
    }
}

impl From<OciError> for CreateError {
    fn from(error: OciError) -> Self {
        match error {
            OciError::Config(message) | OciError::Unsupported(message) => CreateError::Invalid(message),
            other => CreateError::Unavailable(other.to_string()),
        }
    }
}

impl From<RootfsError> for CreateError {
    fn from(error: RootfsError) -> Self {
        CreateError::Unavailable(error.to_string())
    }
}

impl From<NetworkError> for CreateError {
    fn from(error: NetworkError) -> Self {
        match error {
            NetworkError::Config(message) => CreateError::Invalid(message),
            other => CreateError::Unavailable(other.to_string()),
        }
    }
}

impl From<crate::journal::JournalError> for CreateError {
    fn from(error: crate::journal::JournalError) -> Self {
        CreateError::Unavailable(error.to_string())
    }
}

impl From<DedicatedError> for CreateError {
    fn from(error: DedicatedError) -> Self {
        match error {
            DedicatedError::Capacity(message) => CreateError::Capacity(message),
            DedicatedError::Invalid(message) => CreateError::Invalid(message),
            DedicatedError::Io(message) => CreateError::Unavailable(message),
        }
    }
}

impl From<WardenError> for CreateError {
    fn from(error: WardenError) -> Self {
        CreateError::Unavailable(error.to_string())
    }
}

fn unavailable(message: impl Into<String>) -> CreateError {
    CreateError::Unavailable(message.into())
}

#[derive(Debug)]
pub enum DeleteError {
    Invalid(String),
    Conflict(String),
    Busy(String),
    Failed(String),
}

/// Run blocking work (SQLite, flocks, netlink) off the reactor.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, CreateError> + Send + 'static,
) -> Result<T, CreateError> {
    tokio::task::spawn_blocking(work).await.map_err(|error| unavailable(format!("create worker failed: {error}")))?
}

pub struct NodePipeline {
    /// One materialization in flight per (image, root).
    materializing: std::sync::Mutex<std::collections::HashMap<(String, Option<String>), Arc<tokio::sync::Mutex<()>>>>,
    pause: Arc<PauseTier>,
    /// The pause policy and local waits, while the daemon owns the pause tier.
    pause_runtime: crate::pause_runtime::PauseRuntime,
    /// The node's own admission (`--rust-admission`, step 3c.2; mandatory in standalone).
    admission: Option<Arc<AdmissionService>>,
    /// Dedicated whole-physical-core & hard-RAM pool (enabled via `config.dedicated.enabled`).
    dedicated: Option<Arc<DedicatedPool>>,
    config: CreateConfig,
    agent: Option<Arc<AgentClient>>,
    resolver: Option<Arc<crate::image::EnvironmentResolver>>,
    registry: Arc<Registry>,
    memory: Option<Arc<MemoryBackingStore>>,
    storage: StorageClient,
    network: Option<Arc<NetworkManager>>,
    images: Arc<ImageStore>,
    overlays: OverlayManager,
    oci: OciBuilder,
    warden: Arc<Warden>,
}

impl NodePipeline {
    /// Open everything the node's configuration names behind a Python agent.
    pub fn open(config: CreateConfig, agent: Arc<AgentClient>) -> Result<NodePipeline, String> {
        Self::open_inner(config, Some(agent), None, None, None)
    }

    /// Open the full sandbox worker pipeline in standalone Rust mode (no Python agent).
    pub fn open_standalone(
        mut config: CreateConfig,
        resolver: Option<Arc<crate::image::EnvironmentResolver>>,
        escalator: Option<Arc<dyn crate::pause_policy::Escalator>>,
        wake_hook: Option<crate::pause_runtime::WakeHook>,
    ) -> Result<NodePipeline, String> {
        config.admission.rust_admission_enabled = true;
        Self::open_inner(config, None, resolver, escalator, wake_hook)
    }

    fn open_inner(
        config: CreateConfig,
        agent: Option<Arc<AgentClient>>,
        resolver: Option<Arc<crate::image::EnvironmentResolver>>,
        escalator: Option<Arc<dyn crate::pause_policy::Escalator>>,
        wake_hook: Option<crate::pause_runtime::WakeHook>,
    ) -> Result<NodePipeline, String> {
        let environment = config.environment.clone().ok_or("no environment image store")?;
        let hard_capacity_mb = if config.split_memory_backing {
            (config.memory_backing_hard_capacity_bytes / MIB as u64) as i64
        } else {
            0
        };
        let registry = Registry::owner(config.state_root.join(registry::REGISTRY_FILE_NAME), hard_capacity_mb)
            .map_err(|error| format!("registry: {error}"))?;
        let bound = registry
            .bind_runtime_compatibility(&config.runtime_compatibility_sha256)
            .map_err(|error| format!("registry compatibility: {error}"))?;
        if bound != config.runtime_compatibility_sha256 {
            return Err("the registry belongs to another runtime compatibility".into());
        }
        let memory = if config.split_memory_backing {
            let store = MemoryBackingStore::open(
                MemoryBackingConfig {
                    root: config.volume_mount_root.clone(),
                    journal: config.state_root.join("memory-backing.sqlite"),
                    hard_capacity_bytes: config.memory_backing_hard_capacity_bytes,
                    active_root: config.application_memory_root.clone(),
                    // The agent validated the tmpfs at assembly; accept either swap policy.
                    ram_swappable: !tmpfs_noswap(config.application_memory_root.as_deref()),
                },
                Box::new(XfsMemoryQuota::new()),
            )
            .map_err(|error| format!("memory backing: {error}"))?;
            Some(Arc::new(store))
        } else {
            None
        };
        let network_mode = if config.network == "none" { NetworkMode::None } else { NetworkMode::Sandbox };
        let network = match network_mode {
            NetworkMode::None => None,
            NetworkMode::Sandbox => {
                let egress = config
                    .direct_network_allow_tcp
                    .iter()
                    .map(|allowed| {
                        allowed
                            .ip
                            .parse()
                            .map(|address| TcpEgress { address, port: allowed.port })
                            .map_err(|_| format!("egress address {} is not IPv4", allowed.ip))
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                let manager = NetworkManager::new(
                    config.state_root.join("network-slots.json"),
                    PathBuf::from("/run/netns"),
                    egress,
                    config.relays_configured,
                )
                .with_relays(config.network_relays.clone())
                .with_pool_size(config.network_pool_size)
                .map_err(|error| format!("network: {error}"))?;
                Some(Arc::new(manager))
            }
        };
        let proc_root = config.proc_root.clone().unwrap_or_else(|| PathBuf::from("/proc"));
        let probe = config
            .mountpoint_binary
            .clone()
            .map_or(MountProbe::Kernel, MountProbe::Command);
        let mut images = ImageStore::new(
            &config.image_cache_root,
            EnvironmentBackendClient::new(&environment.backend_socket),
            probe.clone(),
        )
        .map_err(|error| format!("image store: {error}"))?;
        if let Some(mount_bin) = &config.mount_binary {
            images = images.with_mount_binary(mount_bin.clone());
        }
        let mut overlays = OverlayManager::new(config.volume_mount_root.clone(), config.bundle_root.clone(), true)
            .map_err(|error| format!("overlays: {error}"))?;
        overlays.probe = probe;
        if let Some(mount_bin) = &config.mount_binary {
            overlays.mount_binary = mount_bin.clone();
        }
        if let Some(umount_bin) = &config.umount_binary {
            overlays.umount_binary = umount_bin.clone();
        }
        let oci = OciBuilder::new(Some(config.init_binary.clone()), Some(config.managed_init_binary.clone()), network_mode)
            .map_err(|error| format!("OCI: {error}"))?;
        let warden_config = WardenConfig {
            runsc: config.runsc.clone(),
            runtime_root: config.runtime_root.clone(),
            bundle_root: config.bundle_root.clone(),
            journal_root: config.journal_root.clone(),
            memory_root: config.volume_mount_root.clone(),
            application_memory_root: config.application_memory_root.clone(),
            network: config.network.clone(),
            proc_root: proc_root.clone(),
            command_timeout: Duration::from_secs(60),
            stop_timeout: Duration::from_secs(30),
        };
        // Phase 3a: the daemon owns the pause tier.
        let modes = memory.clone().map(|memory| memory as Arc<dyn crate::pause::ModeSource>);
        let pause = Arc::new(PauseTier::new(PauseConfig::new(warden_config.clone()), modes));
        let warden = Warden::new(warden_config);
        let registry = Arc::new(registry);
        // Step 3c.2: with --rust-admission and the agent's say-so, the node's
        // own admission service (the agent does not call it until 3c.3).
        let block = &config.admission;
        let wanted = block.rust_admission_enabled.then(|| ServiceConfig::from_block(block, config.application_memory_root.is_some()));
        let admission = match wanted {
            None => None,
            Some(Err(error)) => {
                eprintln!("ucloud-noded: node admission is off: {error}");
                None
            }
            Some(Ok(service_config)) => {
                let ram_configured = config.application_memory_root.is_some();
                let observations = Arc::new(NodeObservations::new(memory.clone(), ram_configured));
                let clock: Arc<dyn crate::pause_policy::Clock> = Arc::new(crate::pause_policy::SystemClock::new());
                let metrics_source: Arc<dyn crate::admission::service::MetricsSource> =
                    if let Some(path) = &config.metrics_override_file {
                        Arc::new(crate::admission::sources::FileMetrics(path.clone()))
                    } else {
                        let pressure =
                            PressureSampler::new(proc_root.clone(), config.application_memory_root.clone(), clock.clone());
                        Arc::new(CachedMetrics::new(Arc::new(pressure)))
                    };
                let drain = registry.load_drain().map_err(|error| format!("registry drain: {error}"))?;
                let sources = Sources {
                    store: registry.clone(),
                    owners: registry.clone(),
                    metrics: metrics_source,
                    observations: observations.clone(),
                    clock,
                };
                Some((AdmissionService::open(service_config, drain.admission_open, sources)?, observations))
            }
        };
        let session = agent
            .as_ref()
            .map(|a| a.session().to_string())
            .unwrap_or_else(|| "standalone".to_string());
        // Phase 3b: with --rust-admission and the agent's say-so (the
        // `admission` block), sample managed sandboxes and publish them.
        let pause_runtime = crate::pause_runtime::PauseRuntime::start(crate::pause_runtime::PauseInputs {
            resident_sampling: config.admission.rust_admission_enabled,
            admission: admission.as_ref().map(|(service, _)| service.clone()),
            session,
            agent: agent.clone(),
            escalator,
            wake_hook,
            tier: pause.clone(),
            registry: registry.clone(),
            state_root: config.state_root.clone(),
            warden_locks_dir: config.runtime_root.join("warden-locks"),
            cgroup_root: pause.config().cgroup_root.clone(),
            settings: config.pause.clone(),
        });
        let admission = admission.map(|(service, observations)| {
            if let Some(sampler) = pause_runtime.sampler() {
                observations.set_sampler(sampler);
            }
            if let Some(agent_client) = &agent {
                service.start_recovery(Some(Arc::new(AgentSocketProbe(agent_client.socket().to_path_buf()))));
            } else {
                // Standalone Rust mode: no Python agent to wait on; end recovery immediately.
                service.hello("standalone", Vec::new());
            }
            service
        });
        let storage = StorageClient::open(config.storage.clone())
            .map_err(|err| format!("open embedded storage engine: {err}"))?;
        let dedicated = if config.dedicated.enabled {
            let live_owners: std::collections::BTreeSet<(String, u64)> = registry
                .snapshot()
                .map_err(|err| format!("snapshot registry for dedicated pool: {err}"))?
                .records
                .iter()
                .filter(|r| r.phase != Phase::Deleting && r.spec.resource_class() == "dedicated")
                .map(|r| (r.sandbox_id().to_string(), r.sandbox_generation as u64))
                .collect();
            Some(Arc::new(
                DedicatedPool::open(&config.state_root, &proc_root, config.dedicated.clone(), &live_owners)
                    .map_err(|err| format!("open dedicated pool: {err}"))?,
            ))
        } else {
            None
        };
        // Last, once nothing can fail: a failed open is retried, and a pool
        // left running would hold the ownership flock against the next one.
        // The daemon owns the pool; the agent leaves state["pool"] alone.
        if let Some(network) = &network {
            network.start_pool();
        }
        Ok(NodePipeline {
            materializing: Default::default(),
            pause,
            pause_runtime,
            admission,
            dedicated,
            storage,
            config,
            agent,
            resolver,
            registry,
            memory,
            network,
            images: Arc::new(images),
            overlays,
            oci,
            warden: Arc::new(warden),
        })
    }

    pub fn config(&self) -> &CreateConfig {
        &self.config
    }

    pub fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }

    pub fn warden(&self) -> &Arc<Warden> {
        &self.warden
    }

    pub fn storage(&self) -> &StorageClient {
        &self.storage
    }

    pub fn overlays(&self) -> &OverlayManager {
        &self.overlays
    }

    pub fn memory(&self) -> Option<&Arc<MemoryBackingStore>> {
        self.memory.as_ref()
    }

    pub fn network(&self) -> Option<&Arc<NetworkManager>> {
        self.network.as_ref()
    }

    pub fn images(&self) -> &Arc<ImageStore> {
        &self.images
    }

    pub async fn ensure_network_for(
        &self,
        sandbox_id: &str,
        generation: u64,
        policy: RelayPolicy,
    ) -> Result<Option<PathBuf>, String> {
        let Some(network) = self.network.clone() else {
            return Ok(None);
        };
        let sid = sandbox_id.to_string();
        let lease = tokio::task::spawn_blocking(move || network.ensure(&sid, generation, &policy))
            .await
            .map_err(|e| format!("network worker failed: {e}"))?
            .map_err(|e| e.to_string())?;
        Ok(Some(lease.namespace_path))
    }

    pub fn memory_mode_for(&self, registration: &Registration) -> MemoryMode {
        let recorded = self
            .memory
            .as_ref()
            .and_then(|memory| memory.active_mode(registration.sandbox_id(), registration.sandbox_generation as u64));
        match recorded {
            Some(ActiveMode::Ram) => MemoryMode::Ram,
            Some(ActiveMode::File) => MemoryMode::File,
            None if self.config.application_memory_root.is_some() => MemoryMode::Ram,
            None => MemoryMode::File,
        }
    }

    /// Stop the daemon's loops (the pause tier, the network pool) before the process exits.
    pub async fn shutdown(&self) {
        self.pause_runtime.stop().await;
        if let Some(network) = self.network.clone() {
            let _ = tokio::task::spawn_blocking(move || network.stop_pool()).await;
        }
    }

    /// The node's pause tier (phase 3a).
    pub fn pause_tier(&self) -> &Arc<PauseTier> {
        &self.pause
    }

    /// The node's own admission, when it runs one (step 3c.2).
    pub fn admission(&self) -> Option<&Arc<AdmissionService>> {
        self.admission.as_ref()
    }

    pub fn dedicated_pool(&self) -> Option<&Arc<DedicatedPool>> {
        self.dedicated.as_ref()
    }

    /// Port of `DirectSandboxService.delete` + `DirectSandboxProvisioner.delete`:
    /// acquire the exclusive transition fence, transition to `deleting`, tear
    /// down warden/overlay/network/storage/memory, commit deleted, cancel
    /// admission, and discard the fence files.
    pub async fn delete_sandbox(&self, sandbox_id: &str, generation: i64) -> Result<Option<Value>, DeleteError> {
        if generation <= 0 {
            return Err(DeleteError::Invalid("delete generation must be positive".into()));
        }
        let reg_store = self.registry.clone();
        let sid = sandbox_id.to_string();
        let initial = tokio::task::spawn_blocking(move || reg_store.get(&sid))
            .await
            .map_err(|e| DeleteError::Failed(format!("delete worker failed: {e}")))?
            .map_err(|e| DeleteError::Failed(e.to_string()))?;
        let Some(initial) = initial else {
            return Ok(None);
        };
        if initial.sandbox_generation != generation {
            return Err(DeleteError::Conflict("delete generation does not own direct sandbox".into()));
        }

        // Snapshot pre-delete record for the response body.
        let pre_state = if initial.phase == Phase::Owned {
            let warden = self.warden.clone();
            let sid = sandbox_id.to_string();
            tokio::task::spawn_blocking(move || {
                warden
                    .journal()
                    .load(&sid, generation as u64)
                    .ok()
                    .flatten()
                    .and_then(|j| j.get("state").and_then(Value::as_str).map(str::to_string))
                    .unwrap_or_else(|| "unavailable".to_string())
            })
            .await
            .unwrap_or_else(|_| "unavailable".to_string())
        } else {
            initial.phase.as_str().to_string()
        };
        let deleted_record = crate::sandbox_record::sandbox_record_json(&initial, &pre_state);

        // Acquire exclusive T fence (tolerates running execs holding A).
        let locks_dir = self.config.exec.warden_locks_dir.clone();
        let sid = sandbox_id.to_string();
        let transition_guard = tokio::task::spawn_blocking(move || {
            crate::exec_fence::ExecFence::new(locks_dir).acquire_transition(&sid)
        })
        .await
        .map_err(|e| DeleteError::Failed(format!("fence worker failed: {e}")))?
        .map_err(|e| DeleteError::Failed(format!("cannot acquire delete fence: {e}")))?;

        let result = self.delete_sandbox_fenced(sandbox_id, generation).await;
        match result {
            Ok(Some(())) => {
                transition_guard.discard();
                Ok(Some(deleted_record))
            }
            Ok(None) => {
                transition_guard.discard();
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// Execute delete teardown while the caller already holds the sandbox's
    /// exclusive transition `ExecFence` (shared by `delete_sandbox` and
    /// deterministic HTTP 400 create rollback).
    async fn delete_sandbox_fenced(&self, sandbox_id: &str, generation: i64) -> Result<Option<()>, DeleteError> {
        // Re-read under fence and enter `deleting` phase if not already there.
        let reg_store = self.registry.clone();
        let sid = sandbox_id.to_string();
        let deleting = tokio::task::spawn_blocking(move || {
            let Some(reg) = reg_store.get(&sid).map_err(|e| DeleteError::Failed(e.to_string()))? else {
                return Ok(None);
            };
            if reg.sandbox_generation != generation {
                return Err(DeleteError::Conflict("delete generation does not own direct sandbox".into()));
            }
            if reg.phase != Phase::Deleting {
                if !reg.migration_id.is_empty() && reg.phase != Phase::Owned {
                    return Err(DeleteError::Failed(
                        "migration registration requires its fenced deletion path".into(),
                    ));
                }
                let updated = reg_store
                    .begin_delete(&sid, reg.revision, Some(generation))
                    .map_err(|e| DeleteError::Failed(e.to_string()))?;
                if updated.phase != Phase::Deleting {
                    return Err(DeleteError::Failed("direct sandbox could not enter deletion".into()));
                }
                return Ok(Some(updated));
            }
            Ok(Some(reg))
        })
        .await
        .map_err(|e| DeleteError::Failed(format!("delete registry worker failed: {e}")))??;

        let Some(reg) = deleting else {
            return Ok(None);
        };

        // 1. Warden + overlay teardown.
        if reg.has_direct_sandbox() {
            let sandbox = Sandbox {
                sandbox_id: reg.sandbox_id().to_string(),
                generation: generation as u64,
                container_id: reg.container_id.clone(),
                bundle: PathBuf::from(&reg.bundle),
                memory_directory: reg.memory_directory.clone(),
                spec_sha256: reg.spec_sha256(),
            };
            self.warden
                .delete(&sandbox)
                .await
                .map_err(|e| DeleteError::Failed(e.to_string()))?;
            self.overlays
                .release_sandbox(sandbox_id, generation as u64, &sandbox.bundle, &reg.workspace_volume_id())
                .await
                .map_err(|e| DeleteError::Failed(e.to_string()))?;
        } else {
            self.overlays
                .discard_unregistered(sandbox_id, generation as u64, &reg.workspace_directory)
                .await
                .map_err(|e| DeleteError::Failed(e.to_string()))?;
        }

        // 2. Network teardown.
        if let Some(network) = self.network.clone() {
            let sid = sandbox_id.to_string();
            tokio::task::spawn_blocking(move || network.release(&sid, generation as u64))
                .await
                .map_err(|e| DeleteError::Failed(format!("network release worker failed: {e}")))?
                .map_err(|e| DeleteError::Failed(e.to_string()))?;
        }

        // 3. Storage volume teardown.
        let volume_id = reg.workspace_volume_id();
        let owner = VolumeOwner {
            sandbox_id: sandbox_id.to_string(),
            sandbox_generation: generation as u64,
            volume_id: volume_id.clone(),
        };
        match self.storage.get_volume(&volume_id, Map::new()).await {
            Ok(vol_record) => {
                let accounting_id = vol_record
                    .get("accounting_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| DeleteError::Failed("storage volume record lacks accounting_id".into()))?;
                let mut delete_op_id = format!("quota-delete:{accounting_id}");
                if !reg.migration_id.is_empty() {
                    delete_op_id.push(':');
                    delete_op_id.push_str(&reg.migration_id);
                }
                let split = !reg.memory_allocation_id.is_empty();
                let expected_virtual = if split {
                    reg.spec.disk_mb()
                } else {
                    reg.spec.requested_disk_mb().ok().or_else(|| reg.spec.disk_mb())
                }
                .map(|mb| (mb as u64) * (MIB as u64));
                self.storage
                    .delete_volume(&owner, &delete_op_id, reg.quota_project_id, expected_virtual, Map::new())
                    .await
                    .map_err(|e| DeleteError::Failed(e.to_string()))?;
            }
            Err(StorageError::Conflict(_)) if reg.quota_project_id.is_none() => {}
            Err(StorageError::Conflict(_)) => {
                return Err(DeleteError::Failed("storage-native quota owner is absent".into()));
            }
            Err(e) => return Err(DeleteError::Failed(e.to_string())),
        }

        // 4. Split memory backing teardown.
        if let Some((alloc_id, quota_bytes)) = reg.memory_reference().filter(|(_, q)| *q > 0) {
            let memory = self
                .memory
                .clone()
                .ok_or_else(|| DeleteError::Failed("split memory allocator is unavailable".into()))?;
            let reference = MemoryBackingRef::new(alloc_id, quota_bytes as u64)
                .map_err(|e| DeleteError::Failed(e.to_string()))?;
            let sid = sandbox_id.to_string();
            let result = tokio::task::spawn_blocking(move || memory.delete(&reference, &sid, generation as u64))
                .await
                .map_err(|e| DeleteError::Failed(format!("memory delete worker failed: {e}")))?;
            match result {
                Ok(()) => {}
                Err(MemoryBackingError::Busy(msg)) => return Err(DeleteError::Busy(msg)),
                Err(e) => return Err(DeleteError::Failed(e.to_string())),
            }
        }

        // 5. Commit durable deletion in registry.
        let reg_store = self.registry.clone();
        let sid = sandbox_id.to_string();
        let rev = reg.revision;
        tokio::task::spawn_blocking(move || reg_store.commit_deleted(&sid, generation, rev))
            .await
            .map_err(|e| DeleteError::Failed(format!("commit deleted worker failed: {e}")))?
            .map_err(|e| DeleteError::Failed(e.to_string()))?;

        // 6. Release dedicated CPUs/RAM, admission ledger claims, and discard exec fence files.
        if let Some(pool) = &self.dedicated {
            let _ = pool.release(sandbox_id, generation as u64);
        }
        if let Some(admission) = &self.admission {
            admission.cancel(&(sandbox_id.to_string(), generation as u64));
        }
        Ok(Some(()))
    }

    /// S2.2: a warm lease from the store's receipts, else the agent mounts
    /// the image once and hands over its resolution.
    async fn lease_image(&self, image: &str, root: Option<&str>, timings: &mut Timings) -> Result<ImageLease, CreateError> {
        let started = timings.start();
        let warm = self.images.lease(image, root).await;
        timings.add("image_lease", started);
        match warm {
            Ok(lease) => return Ok(lease),
            Err(ImageError::NotMaterialized(_) | ImageError::MutableReference(_)) => {}
            Err(error) => return Err(error.into()),
        }
        // Single flight per image: a burst of first creates of one image asks
        // the agent once; the rest lease the resolution it handed over.
        let flight = {
            let mut flights = self.materializing.lock().expect("not poisoned");
            flights.entry((image.to_string(), root.map(str::to_string))).or_default().clone()
        };
        let _turn = flight.lock().await;
        let started = timings.start();
        let leased = self.images.lease(image, root).await;
        timings.add("image_lease", started);
        match leased {
            Ok(lease) => return Ok(lease),
            Err(ImageError::NotMaterialized(_) | ImageError::MutableReference(_)) => {}
            Err(error) => return Err(error.into()),
        }
        // Standalone mode: materialize directly via pure-Rust EnvironmentResolver + ImageStore.
        if let Some(resolver) = &self.resolver {
            let started = timings.start();
            let resolution = self.images.materialize(resolver, image, root).await?;
            timings.add("image_materialize", started);
            let started = timings.start();
            let lease = self.images.lease_resolved(image, root, &resolution).await?;
            timings.add("image_lease", started);
            return Ok(lease);
        }
        let Some(agent) = &self.agent else {
            return Err(unavailable("image materialization requires an environment resolver"));
        };
        let started = timings.start();
        let request = json!({"image": image, "environment_root": root});
        let reply = agent
            // A cold materialization pulls the image: the gateway's create budget.
            .call_within(Duration::from_secs(600), Method::POST, "/internal/v1/images/materialize", Some(&request))
            .await
            .map_err(|error| unavailable(error.to_string()))?;
        timings.add("image_materialize", started);
        let body = reply.json().map_err(|error| unavailable(error.to_string()))?;
        if reply.status != StatusCode::OK {
            let message = body.get("error").and_then(Value::as_str).unwrap_or("image materialization failed").to_string();
            return Err(match (reply.status, body.get("error_code").and_then(Value::as_str)) {
                (_, Some("node_active_admission_deferred")) => CreateError::Capacity(message),
                (StatusCode::BAD_REQUEST, _) => CreateError::Invalid(message),
                _ => CreateError::Unavailable(message),
            });
        }
        let resolution = body.get("resolution").ok_or_else(|| unavailable("image materialization has no resolution"))?;
        let started = timings.start();
        let lease = self.images.lease_resolved(image, root, resolution).await;
        timings.add("image_lease", started);
        Ok(lease?)
    }

    /// Replay an incomplete registration (`Planned`, `QuotaReady`, or `RootfsReady`)
    /// during boot/restart reconciliation.
    pub async fn replay_registration(&self, reg: &Registration) -> Result<bool, CreateError> {
        let admitted = Admitted {
            token: String::new(),
            sandbox_id: reg.sandbox_id().to_string(),
            generation: reg.sandbox_generation as u64,
            operation_id: reg.operation_id.clone(),
            spec: reg.spec.to_dict().clone(),
            spec_hash: reg.spec_sha256(),
            requested_resources: Value::Null,
            split: !reg.memory_allocation_id.is_empty(),
            initial_claim: None,
            config_sha256: self.config.config_sha256.clone(),
        };
        let mut timings = Timings::default();
        self.run(&admitted, &mut timings).await
    }

    async fn run(&self, admitted: &Admitted, timings: &mut Timings) -> Result<bool, CreateError> {
        // The agent validated this spec. If Rust reads it differently, or would
        // store a row whose fingerprint Python does not reproduce, the agent
        // creates it instead: a row Python cannot re-encode breaks its index.
        let spec = registry::SandboxSpec::from_dict(&admitted.spec)
            .map_err(|error| CreateError::Unsupported(format!("spec: {error}")))?;
        if spec.sha256() != admitted.spec_hash {
            return Err(CreateError::Unsupported("the daemon's spec fingerprint differs from the agent's".into()));
        }
        let oci_spec = oci::SandboxSpec::from_value(&admitted.spec)
            .map_err(|error| CreateError::Unsupported(format!("spec: {error}")))?;
        // Validate network policy BEFORE allocating dedicated resources or
        // committing `Planned` so invalid relay requests fail fast with HTTP 400
        // and leave zero side effects on the worker.
        if oci_spec.network_mode() != NetworkMode::None {
            if let Some(network) = &self.network {
                let policy = RelayPolicy::from_parts(
                    &oci_spec.network_policy.egress,
                    oci_spec.network_policy.relay.as_deref(),
                );
                network.validate_policy(&policy)?;
                if policy.is_relay() {
                    let _ = network.hosts_for_policy(&policy)?;
                }
            }
        }
        let generation = admitted.generation;
        let is_dedicated = spec.resource_class() == "dedicated";
        if is_dedicated {
            let Some(pool) = &self.dedicated else {
                return Err(CreateError::Capacity("node does not support dedicated sandboxes".into()));
            };
            let req_vcpus = oci_spec.cpus.unwrap_or(0.0).round() as u32;
            let req_mem = oci_spec.memory_mb.unwrap_or(0).max(0) as u64;
            pool.allocate(&admitted.sandbox_id, generation, req_vcpus, req_mem)?;
        } else if self.config.dedicated.dedicated_only {
            return Err(CreateError::Capacity("node is reserved for dedicated sandboxes".into()));
        }
        let started = timings.start();
        let image = match self.lease_image(&oci_spec.image, oci_spec.environment_root.as_deref(), timings).await {
            Ok(lease) => lease,
            Err(err) => {
                if is_dedicated {
                    if let Some(pool) = &self.dedicated {
                        let _ = pool.release(&admitted.sandbox_id, generation);
                    }
                }
                return Err(err);
            }
        };
        timings.add("image_resolve", started);

        let started = timings.start();
        let initial_claim = match &admitted.initial_claim {
            Some(claim) => Some(DiskClaim::new(
                claim["workspace_mb"].as_i64().ok_or_else(|| unavailable("initial claim workspace_mb"))?,
                claim["memory_mb"].as_i64().ok_or_else(|| unavailable("initial claim memory_mb"))?,
            )?),
            None => None,
        };
        let request = PlanRequest {
            spec,
            sandbox_generation: generation as i64,
            operation_id: admitted.operation_id.clone(),
            runtime_compatibility_sha256: self.config.runtime_compatibility_sha256.clone(),
            split_memory_backing: admitted.split,
            initial_claim,
        };
        let registry = self.registry.clone();
        let mut registration = match blocking(move || Ok(registry.plan(request)?)).await {
            Ok(reg) => reg,
            Err(err) => {
                if is_dedicated {
                    if let Some(pool) = &self.dedicated {
                        let _ = pool.release(&admitted.sandbox_id, generation);
                    }
                }
                return Err(err);
            }
        };
        timings.add("registry_commit", started);
        if registration.runtime_compatibility_sha256 != self.config.runtime_compatibility_sha256 {
            return Err(unavailable("direct registration belongs to another runtime compatibility"));
        }

        // Python ensures the network once per _advance, on every phase.
        let outcome: Result<bool, CreateError> = async {
            let mut networked = false;
            if matches!(registration.phase, Phase::Planned | Phase::QuotaReady) {
                registration = self.root(&registration, &oci_spec, &image, timings).await?;
                networked = true;
            }
            if !networked {
                self.ensure_network(&registration, &oci_spec, timings).await?;
            }
            match registration.phase {
                Phase::RootfsReady => self.own(&registration, &oci_spec, timings).await,
                Phase::Owned => {
                    let sandbox = self.sandbox(&registration);
                    let journal = self.warden.journal().load(&sandbox.sandbox_id, generation)?;
                    match journal.as_ref().and_then(|record| record.get("state")).and_then(Value::as_str) {
                        Some("running" | "parked" | "recovery-required") => Ok(false),
                        _ => Err(unavailable("owned sandbox has no settled lifecycle journal")),
                    }
                }
                phase => Err(unavailable(format!("direct registration is {}", phase.as_str()))),
            }
        }
        .await;
        // On a deterministic client/config rejection (HTTP 400), the gateway
        // drops its route and will never replay this generation. Clean up any
        // partial pre-owned registration immediately so it cannot strand a
        // `rootfs_ready` entry and cause a generation-mismatch 409 deadlock.
        if let Err(CreateError::Invalid(_)) = &outcome {
            if registration.phase != Phase::Owned {
                if let Err(cleanup_err) = self
                    .delete_sandbox_fenced(registration.sandbox_id(), generation as i64)
                    .await
                {
                    eprintln!(
                        "ucloud-noded: rollback after invalid create for {} gen {} failed: {cleanup_err:?}",
                        registration.sandbox_id(),
                        generation
                    );
                }
            }
        }
        outcome
    }

    fn sandbox(&self, registration: &Registration) -> Sandbox {
        Sandbox {
            sandbox_id: registration.sandbox_id().to_string(),
            generation: registration.sandbox_generation as u64,
            container_id: registration.container_id.clone(),
            bundle: PathBuf::from(&registration.bundle),
            memory_directory: registration.memory_directory.clone(),
            spec_sha256: registration.spec_sha256(),
        }
    }

    async fn ensure_network(
        &self,
        registration: &Registration,
        spec: &oci::SandboxSpec,
        timings: &mut Timings,
    ) -> Result<Option<PathBuf>, CreateError> {
        let Some(network) = self.network.clone() else { return Ok(None) };
        let started = timings.start();
        let (id, generation) = (registration.sandbox_id().to_string(), registration.sandbox_generation as u64);
        let policy = RelayPolicy::from_parts(&spec.network_policy.egress, spec.network_policy.relay.as_deref());
        let lease = blocking(move || Ok(network.ensure(&id, generation, &policy)?)).await?;
        timings.add("network_ensure", started);
        Ok(Some(lease.namespace_path))
    }

    /// S3 to S8: storage, network, OCI config and rootfs, then `rootfs_ready`.
    async fn root(
        &self,
        registration: &Registration,
        spec: &oci::SandboxSpec,
        image: &ImageLease,
        timings: &mut Timings,
    ) -> Result<Arc<Registration>, CreateError> {
        let id = registration.sandbox_id().to_string();
        let generation = registration.sandbox_generation as u64;
        let split = !registration.memory_allocation_id.is_empty();
        let quota = if registration.phase == Phase::Planned {
            // Encloses disk_claim, memory_prepare and volume_prepare: their sum.
            let started = timings.start();
            let quota = self.prepare_storage(registration, split, timings).await?;
            timings.add("storage_prepare", started);
            Some(quota)
        } else {
            None
        };
        let namespace = self.ensure_network(registration, spec, timings).await?;

        let started = timings.start();
        let bundle = self.overlays.bundle(&id, generation);
        let dedicated_cpus = self
            .dedicated
            .as_ref()
            .and_then(|pool| pool.get(&id, generation))
            .map(|alloc| alloc.cpus);
        let mut config = self.oci.build_with_dedicated(
            spec,
            &image.image,
            namespace.as_deref(),
            Some(&bundle),
            dedicated_cpus.as_deref(),
        )?;
        if split {
            config["annotations"][oci::MEMORY_DIRECTORY_ANNOTATION] = json!(registration.memory_allocation_id);
        }
        timings.add("oci_build", started);

        let started = timings.start();
        self.overlays.discard_unregistered(&id, generation, &registration.workspace_directory).await?;
        let allocation = split.then_some(registration.memory_allocation_id.as_str());
        let lease = self
            .overlays
            .prepare(&id, generation, &image.image, &config, &registration.workspace_directory, allocation)
            .await?;
        timings.add("rootfs_prepare", started);
        if lease.bundle != bundle {
            return Err(unavailable("rootfs bundle does not match its OCI config"));
        }
        let quota_path = quota.as_ref().map(|quota| quota.path.clone()).unwrap_or_else(|| registration.quota_path.clone());
        if lease.writable != PathBuf::from(&quota_path) {
            return Err(unavailable("rootfs writable directory does not match its storage quota"));
        }

        let started = timings.start();
        let rootfs = Rootfs {
            rootfs_sha256: image.image.rootfs_identity_sha256.clone(),
            container_id: lease.container_id.clone(),
            bundle: lease.bundle.display().to_string(),
            memory_directory: lease.memory_directory.clone(),
        };
        let (registry, revision, image_id) = (self.registry.clone(), registration.revision, image.image.image_id.clone());
        let committed = blocking(move || Ok(registry.commit_rootfs(&id, revision, &image_id, &rootfs, quota.as_ref())?)).await?;
        timings.add("registry_commit", started);
        Ok(committed)
    }

    /// S3 and S4: the split memory allocation and the workspace volume.
    async fn prepare_storage(&self, registration: &Registration, split: bool, timings: &mut Timings) -> Result<Quota, CreateError> {
        let id = registration.sandbox_id().to_string();
        let generation = registration.sandbox_generation;
        let requested_mb = registration.spec.requested_disk_mb().map_err(|error| CreateError::Invalid(error.to_string()))?;
        let disk_mb = registration.spec.disk_mb().ok_or_else(|| CreateError::Invalid("disk_mb is required".into()))?;
        let claim = if split {
            let registry = self.registry.clone();
            let claim_id = id.clone();
            let started = timings.start();
            let claim = blocking(move || Ok(registry.disk_claim(&claim_id, generation)?)).await?;
            timings.add("disk_claim", started);
            let memory = self.memory.clone().ok_or_else(|| unavailable("split layout without memory backing"))?;
            let (allocation, quota_bytes) =
                registration.memory_reference().ok_or_else(|| unavailable("split registration has no memory reference"))?;
            let reference = MemoryBackingRef::new(allocation, quota_bytes as u64)?;
            let limit = claim.map(|claim| ((claim.memory_mb as u64) * MIB as u64).min(quota_bytes as u64));
            let memory_id = id.clone();
            let started = timings.start();
            blocking(move || Ok(memory.prepare(&reference, &memory_id, generation as u64, limit).map(|_| ())?)).await?;
            timings.add("memory_prepare", started);
            claim
        } else {
            None
        };
        let volume_id = registration.workspace_volume_id();
        let owner = VolumeOwner { volume_id: volume_id.clone(), sandbox_id: id.clone(), sandbox_generation: generation as u64 };
        let virtual_size = (if split { disk_mb } else { requested_mb }) as u64 * MIB as u64;
        let granted = claim.map(|claim| claim.workspace_mb as u64 * MIB as u64).filter(|granted| *granted < virtual_size);
        let started = timings.start();
        let record = self.storage.prepare_volume(&owner, &registration.operation_id, virtual_size, granted, Map::new()).await?;
        timings.add("volume_prepare", started);
        let owner = (volume_id.as_str(), id.as_str(), generation as u64);
        workspace_quota(&record, owner, virtual_size, &self.config.volume_mount_root, requested_mb)
    }

    /// S5 and S9 to S13: guest files, the runtime, then `owned`.
    async fn own(&self, registration: &Registration, spec: &oci::SandboxSpec, timings: &mut Timings) -> Result<bool, CreateError> {
        let sandbox = self.sandbox(registration);
        let generation = sandbox.generation;
        let journaled = self.warden.journal().load(&sandbox.sandbox_id, generation)?;
        let started_runtime = journaled.is_none();
        match journaled.as_ref().and_then(|record| record.get("state")).and_then(Value::as_str) {
            None => {
                let rootfs = sandbox.bundle.join("rootfs");
                // A replay after a reboot finds the overlay unmounted (spec §7).
                if !crate::image::mount_present(&rootfs, &self.overlays.probe).await? {
                    return Err(unavailable("rootfs_ready overlay is not mounted; the agent must recover it"));
                }
                let started = timings.start();
                let (guest_spec, guest_root, bundle) = (spec.clone(), rootfs.clone(), sandbox.bundle.clone());
                let relay_policy = RelayPolicy::from_parts(&spec.network_policy.egress, spec.network_policy.relay.as_deref());
                let relay_hosts = if guest_spec.network_mode() != NetworkMode::None {
                    if let Some(network) = &self.network {
                        if !self.config.network_relays.is_empty() || relay_policy.is_relay() {
                            network.hosts_for_policy(&relay_policy)?
                        } else {
                            self.config.relay_hosts.clone()
                        }
                    } else {
                        self.config.relay_hosts.clone()
                    }
                } else {
                    Default::default()
                };
                blocking(move || {
                    guest::prepare_workspace(&guest_root, &guest_spec)?;
                    let config: Value = serde_json::from_slice(&std::fs::read(bundle.join("config.json")).map_err(|e| unavailable(e.to_string()))?)
                        .map_err(|e| unavailable(e.to_string()))?;
                    if let Some(cwd) = config.pointer("/process/cwd").and_then(Value::as_str) {
                        guest::prepare_working_directory(&guest_root, cwd)?;
                    }
                    if guest_spec.network_mode() != NetworkMode::None {
                        guest::prepare_network_files(&guest_root, &guest_spec, &relay_hosts)?;
                    }
                    Ok(())
                })
                .await?;
                timings.add("guest_files", started);
                let started = timings.start();
                let (init, managed) = (self.config.init_binary.clone(), self.config.managed_init_binary.clone());
                let (init_enabled, managed_enabled, managed_state) = (
                    spec.security.init && !spec.managed_process,
                    spec.managed_process || spec.filesystem.management_helper == "static",
                    spec.managed_process,
                );
                blocking(move || {
                    guest::install_init(&rootfs, Some(&init), init_enabled)?;
                    guest::install_managed_init(&rootfs, Some(&managed), managed_enabled)?;
                    guest::prepare_managed_state(&rootfs, managed_state)?;
                    Ok(())
                })
                .await?;
                timings.add("init_install", started);

                let warden = self.warden.clone();
                let discard = sandbox.clone();
                warden.discard_unjournaled(&discard).await?;
                let started = timings.start();
                let mode = self.memory_mode(registration)?;
                let memory = self.memory.clone();
                let reference = registration.memory_reference();
                let (id, operation) = (sandbox.sandbox_id.clone(), registration.operation_id.clone());
                let require = move || -> Result<(), WardenError> {
                    if let (Some(memory), Some((allocation, quota))) = (memory, reference) {
                        let reference = MemoryBackingRef::new(allocation, quota as u64)
                            .map_err(|error| WardenError::Warden(error.to_string()))?;
                        memory.require(&reference, &id, generation).map_err(|error| WardenError::Warden(error.to_string()))?;
                    }
                    Ok(())
                };
                let record = self.warden.create(&sandbox, &operation, mode, require, timings).await?;
                timings.add("runtime_create", started);
                if record.get("state").and_then(Value::as_str) != Some("running") {
                    return Err(unavailable("direct sandbox did not settle running"));
                }
            }
            Some("running" | "parked" | "recovery-required") => {}
            Some(state) => return Err(unavailable(format!("direct sandbox lifecycle is {state}"))),
        }
        let started = timings.start();
        let (registry, id, revision) = (self.registry.clone(), sandbox.sandbox_id.clone(), registration.revision);
        blocking(move || Ok(registry.commit_owned(&id, revision).map(|_| ())?)).await?;
        timings.add("registry_commit", started);
        Ok(started_runtime)
    }

    /// S12.3: the allocation's recorded mode, else RAM when the node has a RAM root.
    fn memory_mode(&self, registration: &Registration) -> Result<MemoryMode, CreateError> {
        let recorded = self
            .memory
            .as_ref()
            .and_then(|memory| memory.active_mode(registration.sandbox_id(), registration.sandbox_generation as u64));
        Ok(match recorded {
            Some(ActiveMode::Ram) => MemoryMode::Ram,
            Some(ActiveMode::File) => MemoryMode::File,
            None if self.config.application_memory_root.is_some() => MemoryMode::Ram,
            None => MemoryMode::File,
        })
    }
}

/// `_require_storage_record`: the daemon's record (StorageVolumeRecord.to_json,
/// flat) must be this workspace's, at its size and mount path, with a project.
fn workspace_quota(
    record: &Map<String, Value>,
    (volume_id, sandbox_id, generation): (&str, &str, u64),
    virtual_size: u64,
    mount_root: &std::path::Path,
    total_mb: i64,
) -> Result<Quota, CreateError> {
    let text = |name: &str| record.get(name).and_then(Value::as_str);
    let owned = text("volume_id") == Some(volume_id)
        && text("sandbox_id") == Some(sandbox_id)
        && record.get("sandbox_generation").and_then(Value::as_u64) == Some(generation);
    if !owned || record.get("virtual_size").and_then(Value::as_u64) != Some(virtual_size) {
        return Err(unavailable("storage-native volume belongs to another quota owner"));
    }
    let expected = mount_root.join(volume_id);
    if text("mount_path").map(std::path::Path::new) != Some(expected.as_path()) {
        return Err(unavailable("storage-native service returned an unexpected mount path"));
    }
    let accounting_id = record.get("accounting_id").and_then(Value::as_i64).unwrap_or(0);
    if accounting_id <= 0 {
        return Err(unavailable("storage-native service returned an invalid accounting ID"));
    }
    Ok(Quota { project_id: accounting_id, total_mb, path: expected.display().to_string() })
}

/// Whether the RAM root is mounted `noswap` (the pause tier mounts it swappable).
fn tmpfs_noswap(root: Option<&std::path::Path>) -> bool {
    let Some(root) = root else { return true };
    let Ok(mounts) = std::fs::read_to_string("/proc/self/mounts") else { return true };
    mounts
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split(' ').collect();
            (fields.len() > 3 && std::path::Path::new(fields[1]) == root).then(|| fields[3].to_string())
        })
        .last()
        .is_none_or(|options| options.split(',').any(|option| option == "noswap"))
}

impl Pipeline for NodePipeline {
    fn create<'a>(
        &'a self,
        admitted: &'a Admitted,
        timings: &'a mut Timings,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, CreateError>> + Send + 'a>> {
        Box::pin(self.run(admitted, timings))
    }

    fn supports(&self, spec: &Map<String, Value>) -> bool {
        spec_supported(spec)
    }

    fn admission(&self) -> Option<Arc<AdmissionService>> {
        self.admission.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// StorageVolumeRecord(...).to_json() from the repo's Python.
    const RECORD: &str = r#"{"accounting_id": 1234, "cached_layer_paths": [], "device_id": null, "device_owner_id": "o", "device_path": "", "error": "", "granted_size": 536870912, "local_layer_bytes": 0, "mount_path": "/var/lib/ucloud-sandboxes/storage-native/mounts/workspace-box.sandbox-1", "operation_id": "create-1", "published_backend": "", "published_layers": [], "published_manifest_digest": "", "published_repo_blob_url": "", "published_repository": "", "published_tag": "", "revision": 3, "runtime_dir": "/run/x", "runtime_image_config": "", "sandbox_generation": 1, "sandbox_id": "box", "sealed_layer_bytes": 0, "sealed_layer_paths": [], "source_image_config": "/etc/x.json", "state": "mounted", "updated_ns": 0, "virtual_size": 5368709120, "volume_id": "workspace-box.sandbox-1"}"#;

    #[test]
    fn the_storage_daemons_record_is_checked_like_python() {
        let record: Map<String, Value> = serde_json::from_str(RECORD).unwrap();
        let root = std::path::Path::new("/var/lib/ucloud-sandboxes/storage-native/mounts");
        let owner = ("workspace-box.sandbox-1", "box", 1);
        let quota = workspace_quota(&record, owner, 5120 * MIB as u64, root, 7232).unwrap();
        assert_eq!(quota, Quota { project_id: 1234, total_mb: 7232, path: format!("{}/workspace-box.sandbox-1", root.display()) });
        let message = |result: Result<Quota, CreateError>| match result {
            Err(CreateError::Unavailable(message)) => message,
            other => panic!("{other:?}"),
        };
        assert_eq!(message(workspace_quota(&record, ("workspace-box.sandbox-1", "box", 2), 5120 * MIB as u64, root, 1)),
                   "storage-native volume belongs to another quota owner");
        assert_eq!(message(workspace_quota(&record, owner, 1, root, 1)), "storage-native volume belongs to another quota owner");
        assert_eq!(message(workspace_quota(&record, owner, 5120 * MIB as u64, std::path::Path::new("/elsewhere"), 1)),
                   "storage-native service returned an unexpected mount path");
    }
}
