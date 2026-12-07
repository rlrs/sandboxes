//! Node health, drain control, heartbeat snapshot assembly, and background
//! heartbeat push loop for standalone `ucloud-noded` (Wave B6).
//!
//! Serves:
//! - `GET  /healthz`
//! - `GET  /v1/heartbeat`
//! - `POST /v1/drain`

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper::header::{self, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::Notify;

use crate::Body;
use crate::exec_front::Outcome;
use crate::images_front::{ImageCatalog, PullMetrics};
use crate::node_pipeline::NodePipeline;
use crate::registry::{DrainState, Phase, is_operation_id};
use crate::runtime_metrics::{CpuDeltaSampler, physical_disk_usage_mb, sample_node_runtime_metrics};
use crate::sandbox_record::{format_utc_timestamp, now_utc_ns};

const MAX_BODY_BYTES: usize = 64 * 1024;
const HEARTBEAT_POST_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HeartbeatConfig {
    pub job_id: String,
    pub node_id: String,
    pub node_url: String,
    pub agent_version: String,
    pub deployment_id: String,
    pub init_version: String,
    pub node_epoch: String,
    pub capabilities: Vec<String>,
    pub total_vcpu: f64,
    pub total_memory_mb: i64,
    pub total_disk_mb: i64,
    pub physical_disk_path: PathBuf,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub push_url: Option<String>,
    #[serde(default)]
    pub push_bearer_token: Option<String>,
    #[serde(default = "default_push_interval_secs")]
    pub push_interval_secs: f64,
}

fn default_push_interval_secs() -> f64 {
    20.0
}

#[derive(Clone, Debug)]
pub struct DrainSnapshot {
    pub drain: DrainState,
    pub activity_epoch: i64,
    pub active_sandboxes: usize,
    pub active_creates: usize,
    pub reserved_vcpu: f64,
    pub reserved_memory_mb: i64,
    pub reserved_disk_mb: i64,
    pub ready: bool,
}

pub struct HeartbeatFront {
    config: HeartbeatConfig,
    node: Arc<OnceLock<Arc<NodePipeline>>>,
    catalog: Option<Arc<ImageCatalog>>,
    pull_metrics_fn: Arc<dyn Fn() -> PullMetrics + Send + Sync>,
    token: Bytes,
    cpu_sampler: CpuDeltaSampler,
    drain_guard: Mutex<()>,
    activity_epoch_base: AtomicI64,
    /// Optional fallback drain state when no `NodePipeline` is loaded (tests).
    fallback_drain: Mutex<DrainState>,
}

impl HeartbeatFront {
    pub fn new(
        config: HeartbeatConfig,
        node: Arc<OnceLock<Arc<NodePipeline>>>,
        catalog: Option<Arc<ImageCatalog>>,
        pull_metrics_fn: Arc<dyn Fn() -> PullMetrics + Send + Sync>,
        token: &str,
    ) -> Arc<Self> {
        // Initialize monotonic-domain floor matching Python's `time.monotonic_ns()`.
        let boot_ns = monotonic_ns();
        Arc::new(HeartbeatFront {
            config,
            node,
            catalog,
            pull_metrics_fn,
            token: Bytes::copy_from_slice(token.as_bytes()),
            cpu_sampler: CpuDeltaSampler::new(),
            drain_guard: Mutex::new(()),
            activity_epoch_base: AtomicI64::new(boot_ns),
            fallback_drain: Mutex::new(DrainState {
                draining: false,
                token: String::new(),
                drain_activity_epoch: 0,
                admission_open: true,
            }),
        })
    }

    pub fn config(&self) -> &HeartbeatConfig {
        &self.config
    }

    pub fn advance_activity_epoch(&self) -> i64 {
        let transient = self.activity_epoch_base.fetch_add(1, Ordering::SeqCst) + 1;
        let durable = self
            .node
            .get()
            .and_then(|n| n.registry().activity_revision().ok())
            .unwrap_or(0);
        durable.saturating_add(transient)
    }

    fn authorized<B>(&self, request: &Request<B>) -> bool {
        let supplied = request
            .headers()
            .get(header::AUTHORIZATION)
            .map(|v| v.as_bytes())
            .and_then(|v| v.strip_prefix(b"Bearer "));
        supplied.is_some_and(|s| !s.is_empty() && constant_time_eq(s, &self.token))
    }

    pub fn intercepts<B>(&self, request: &Request<B>) -> bool {
        match (request.method(), request.uri().path()) {
            (&Method::GET, "/healthz") => true,
            (&Method::GET, "/v1/heartbeat") | (&Method::POST, "/v1/drain") => true,
            _ => false,
        }
    }

    pub async fn handle(&self, request: Request<Body>) -> Outcome {
        match (request.method(), request.uri().path()) {
            (&Method::GET, "/healthz") => Outcome::Response(json_response(
                StatusCode::OK,
                json!({
                    "ok": true,
                    "service": "node-agent",
                    "version": self.config.agent_version,
                }),
            )),
            (&Method::GET, "/v1/heartbeat") => {
                if !self.authorized(&request) {
                    return Outcome::Response(unauthorized());
                }
                let hb = self.sample_heartbeat_json().await;
                Outcome::Response(json_response(StatusCode::OK, json!({"heartbeat": hb})))
            }
            (&Method::POST, "/v1/drain") => {
                if !self.authorized(&request) {
                    return Outcome::Response(unauthorized());
                }
                self.handle_drain(request).await
            }
            _ => Outcome::Forward(request),
        }
    }

    async fn handle_drain(&self, request: Request<Body>) -> Outcome {
        let bytes = match Limited::new(request.into_body(), MAX_BODY_BYTES).collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                return Outcome::Response(json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error": "invalid drain payload"}),
                ));
            }
        };
        let raw: Value = match serde_json::from_slice::<Value>(&bytes) {
            Ok(v) if v.is_object() => v,
            _ => {
                return Outcome::Response(json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error": "drain payload must be a JSON object"}),
                ));
            }
        };
        let obj = raw.as_object().unwrap();
        if obj.len() != 2 || !obj.contains_key("draining") || !obj.contains_key("token") {
            return Outcome::Response(json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "drain payload has an invalid schema"}),
            ));
        }
        let Some(token) = obj.get("token").and_then(Value::as_str).map(str::trim) else {
            return Outcome::Response(json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "drain token must be a string"}),
            ));
        };
        let Some(draining) = obj.get("draining").and_then(Value::as_bool) else {
            return Outcome::Response(json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "draining must be a boolean"}),
            ));
        };
        if token.is_empty() || !is_operation_id(token) {
            return Outcome::Response(json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "drain token contains unsupported characters"}),
            ));
        }
        match self.configure_drain(token, draining) {
            Ok(snap) => Outcome::Response(json_response(
                StatusCode::OK,
                json!({
                    "drain": {
                        "token": snap.drain.token,
                        "draining": snap.drain.draining,
                        "admission_open": snap.drain.admission_open,
                        "drain_activity_epoch": snap.drain.drain_activity_epoch,
                        "activity_epoch": snap.activity_epoch,
                        "active_sandboxes": snap.active_sandboxes,
                        "reserved_resources": {
                            "vcpu": snap.reserved_vcpu,
                            "memory_mb": snap.reserved_memory_mb,
                            "disk_mb": snap.reserved_disk_mb,
                        },
                        "active_image_builds": 0,
                        "ready": snap.ready,
                    }
                }),
            )),
            Err((status, msg)) => Outcome::Response(json_response(status, json!({"error": msg}))),
        }
    }

    pub fn configure_drain(&self, token: &str, draining: bool) -> Result<DrainSnapshot, (StatusCode, String)> {
        let _guard = self.drain_guard.lock().expect("not poisoned");
        let current = self.load_drain();
        let next = if draining {
            if current.draining && current.token != token {
                return Err((StatusCode::CONFLICT, "node is draining with another token".into()));
            }
            if !current.draining {
                if let Some(admission) = self.node.get().and_then(|n| n.admission()) {
                    admission.close();
                }
                let state = DrainState {
                    draining: true,
                    token: token.to_string(),
                    drain_activity_epoch: 0,
                    admission_open: false,
                };
                self.save_drain(&state)?;
                state
            } else {
                current
            }
        } else {
            if current.token != token {
                return Err((StatusCode::CONFLICT, "node is not draining with this token".into()));
            }
            if current.draining {
                if let Some(admission) = self.node.get().and_then(|n| n.admission()) {
                    admission.open_admission();
                }
                let state = DrainState {
                    draining: false,
                    token: token.to_string(),
                    drain_activity_epoch: 0,
                    admission_open: true,
                };
                self.save_drain(&state)?;
                state
            } else {
                current
            }
        };
        Ok(self.drain_snapshot_locked(next))
    }

    fn load_drain(&self) -> DrainState {
        if let Some(node) = self.node.get() {
            if let Ok(state) = node.registry().load_drain() {
                return state;
            }
        }
        self.fallback_drain.lock().expect("not poisoned").clone()
    }

    fn save_drain(&self, state: &DrainState) -> Result<(), (StatusCode, String)> {
        if let Some(node) = self.node.get() {
            node.registry()
                .save_drain(state)
                .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
        } else {
            *self.fallback_drain.lock().expect("not poisoned") = state.clone();
        }
        Ok(())
    }

    fn drain_snapshot_locked(&self, mut drain: DrainState) -> DrainSnapshot {
        let (inventory_count, active_sandboxes, creating_count, reserved_vcpu, reserved_memory_mb, reserved_disk_mb, durable_rev) =
            if let Some(node) = self.node.get() {
                let snap = node.registry().snapshot().ok();
                let durable_rev = snap.as_ref().map_or(0, |s| s.activity_revision);
                let mut count = 0usize;
                let mut active = 0usize;
                let mut creating = 0usize;
                let mut rv = 0.0f64;
                let mut rm = 0i64;
                let mut rd = 0i64;
                if let Some(snap) = snap {
                    for reg in snap.records.iter().filter(|r| r.phase != Phase::Deleting) {
                        count += 1;
                        let state = if reg.phase == Phase::Owned {
                            node.warden()
                                .journal()
                                .load(reg.sandbox_id(), reg.sandbox_generation as u64)
                                .ok()
                                .flatten()
                                .and_then(|j| j.get("state").and_then(Value::as_str).map(str::to_string))
                                .unwrap_or_else(|| "unavailable".to_string())
                        } else {
                            creating += 1;
                            reg.phase.as_str().to_string()
                        };
                        if state == "running" {
                            active += 1;
                        } else if state != "parked" {
                            rv += reg.spec.to_dict().get("cpus").and_then(Value::as_f64).unwrap_or(0.0);
                            rm += reg.spec.memory_mb().unwrap_or(0);
                            rd += reg.quota_total_mb.or_else(|| reg.spec.disk_mb()).unwrap_or(0);
                        }
                    }
                }
                (count, active, creating, rv, rm, rd, durable_rev)
            } else {
                (0, 0, 0, 0.0, 0, 0, 0)
            };

        let active_ops = self
            .node
            .get()
            .and_then(|n| n.admission())
            .map_or(0, |a| a.held());
        let active_creates = active_ops.max(creating_count);
        let transient = self.activity_epoch_base.load(Ordering::SeqCst);
        let activity_epoch = durable_rev.saturating_add(transient);
        if drain.draining && inventory_count == 0 && active_ops == 0 && drain.drain_activity_epoch != activity_epoch {
            drain.drain_activity_epoch = activity_epoch;
            let _ = self.save_drain(&drain);
        }
        let ready = drain.draining && inventory_count == 0 && active_ops == 0;
        DrainSnapshot {
            drain,
            activity_epoch,
            active_sandboxes,
            active_creates,
            reserved_vcpu,
            reserved_memory_mb,
            reserved_disk_mb,
            ready,
        }
    }

    /// Assemble the full `NodeHeartbeat` JSON matching `sandboxes/registry.py::heartbeat_to_dict`.
    pub async fn sample_heartbeat_json(&self) -> Value {
        let (drain_snap, inventory, used_disk_mb, mem_root, workspace_grant_mb, demonstrated_memory, extra_reserved) = {
            let _guard = self.drain_guard.lock().expect("not poisoned");
            let drain_state = self.load_drain();
            let drain_snap = self.drain_snapshot_locked(drain_state);

            let mut inventory = Vec::new();
            let mut used_disk_mb = 0i64;
            let mut extra_reserved: u64 = 0;
            if let Some(node) = self.node.get() {
                if let Some(mem) = node.memory() {
                    if let Ok(bytes) = mem.hard_reserved_bytes() {
                        extra_reserved = extra_reserved.saturating_add(bytes);
                    }
                }
                if let Ok(overlap) = node.registry().reflink_overlap_bytes() {
                    extra_reserved = extra_reserved.saturating_add(overlap.max(0) as u64);
                }
                if let Ok(snap) = node.registry().snapshot() {
                    let claims = node.registry().disk_claims_mb().unwrap_or_default();
                    for reg in snap.records.iter().filter(|r| r.phase != Phase::Deleting) {
                        let state = if reg.phase == Phase::Owned {
                            node.warden()
                                .journal()
                                .load(reg.sandbox_id(), reg.sandbox_generation as u64)
                                .ok()
                                .flatten()
                                .and_then(|j| j.get("state").and_then(Value::as_str).map(str::to_string))
                                .unwrap_or_else(|| "unavailable".to_string())
                        } else {
                            reg.phase.as_str().to_string()
                        };
                        let key = (reg.sandbox_id().to_string(), reg.sandbox_generation);
                        let disk_mb = claims
                            .get(&key)
                            .copied()
                            .or(reg.quota_total_mb)
                            .or_else(|| reg.spec.disk_mb())
                            .unwrap_or(0);
                        if state == "running" || state == "parked" {
                            used_disk_mb += disk_mb;
                        }
                        let req_vcpu = reg.spec.to_dict().get("cpus").and_then(Value::as_f64).unwrap_or(0.0);
                        let req_mem = reg.spec.memory_mb().unwrap_or(0);
                        let req_disk = reg.spec.requested_disk_mb().unwrap_or(disk_mb);
                        let managed_process = if state == "parked" {
                            crate::node_lifecycle::load_parked_managed_process(std::path::Path::new(&reg.bundle))
                                .unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        };
                        inventory.push(json!({
                            "sandbox_id": reg.sandbox_id(),
                            "generation": reg.sandbox_generation,
                            "operation_id": reg.operation_id,
                            "spec_hash": reg.spec_sha256(),
                            "state": state,
                            "resources": {"vcpu": req_vcpu, "memory_mb": req_mem, "disk_mb": req_disk},
                            "storage_schema": "",
                            "snapshot_manifest_digest": "",
                            "snapshot_repository": "",
                            "snapshot_tag": "",
                            "storage_snapshot": {},
                            "storage_dependency": null,
                            "memory_observation": null,
                            "managed_process": managed_process,
                        }));
                    }
                }
            }
            let mem_root = self
                .node
                .get()
                .and_then(|n| n.config().application_memory_root.clone());
            let workspace_grant_mb = self
                .node
                .get()
                .map_or(0, |n| n.config().workspace_initial_grant_mb.max(0) as u64);
            let demonstrated_memory = self
                .node
                .get()
                .is_some_and(|n| n.config().demonstrated_memory);
            (
                drain_snap,
                inventory,
                used_disk_mb,
                mem_root,
                workspace_grant_mb,
                demonstrated_memory,
                extra_reserved,
            )
        };

        let storage_metrics = if let Some(node) = self.node.get() {
            match tokio::time::timeout(
                Duration::from_secs(5),
                node.storage().get_metrics(serde_json::Map::new()),
            )
            .await
            {
                Ok(Ok(metrics)) => Some(metrics),
                Ok(Err(err)) => {
                    eprintln!("ucloud-noded: storage-native GetMetrics failed: {err}");
                    None
                }
                Err(_) => {
                    eprintln!("ucloud-noded: storage-native GetMetrics timed out");
                    None
                }
            }
        } else {
            None
        };

        let (phys_total_mb, phys_free_mb) = physical_disk_usage_mb(&self.config.physical_disk_path);
        let pull_metrics = (self.pull_metrics_fn)();
        let mut runtime_metrics = sample_node_runtime_metrics(
            std::path::Path::new("/proc"),
            mem_root.as_deref(),
            &self.cpu_sampler,
            &pull_metrics,
            None,
            storage_metrics.as_ref(),
            extra_reserved,
            workspace_grant_mb,
            demonstrated_memory,
        );
        if let Some(override_path) = self.node.get().and_then(|n| n.config().metrics_override_file.as_deref()) {
            if let Ok(bytes) = std::fs::read(override_path) {
                if let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) {
                    if parsed.is_null() {
                        runtime_metrics = Value::Null;
                    } else if let (Some(dst), Some(src)) = (runtime_metrics.as_object_mut(), parsed.as_object()) {
                        for (k, v) in src {
                            dst.insert(k.clone(), v.clone());
                        }
                    }
                }
            }
        }
        let cached_images = self
            .catalog
            .as_ref()
            .map_or_else(Vec::new, |c| c.cached_refs());
        let now = format_utc_timestamp(now_utc_ns());
        let (total_vcpu, total_memory_mb, used_vcpu, used_memory_mb) =
            if let Some(usage) = self.node.get().and_then(|n| n.dedicated_pool()).map(|p| p.snapshot()) {
                (
                    usage.total_vcpus as f64,
                    usage.total_memory_mb as i64,
                    usage.used_vcpus as f64,
                    usage.used_memory_mb as i64,
                )
            } else {
                (self.config.total_vcpu, self.config.total_memory_mb, 0.0, 0)
            };

        json!({
            "node_id": self.config.node_id,
            "job_id": self.config.job_id,
            "updated_at": now,
            "reported_at": now,
            "received_at": null,
            "active_sandboxes": drain_snap.active_sandboxes,
            "active_image_builds": 0,
            "active_sandbox_creates": drain_snap.active_creates,
            "idle_since": null,
            "draining": drain_snap.drain.draining,
            "node_url": self.config.node_url,
            "agent_version": self.config.agent_version,
            "deployment_id": self.config.deployment_id,
            "init_version": self.config.init_version,
            "capabilities": self.config.capabilities,
            "total_resources": {
                "vcpu": total_vcpu,
                "memory_mb": total_memory_mb,
                "disk_mb": self.config.total_disk_mb,
            },
            "resources_known": true,
            "used_resources": {"vcpu": used_vcpu, "memory_mb": used_memory_mb, "disk_mb": used_disk_mb},
            "reserved_resources": {
                "vcpu": drain_snap.reserved_vcpu,
                "memory_mb": drain_snap.reserved_memory_mb,
                "disk_mb": drain_snap.reserved_disk_mb,
            },
            "build_reserved_resources": {"vcpu": 0.0, "memory_mb": 0, "disk_mb": 0},
            "labels": self.config.labels,
            "cached_images": cached_images,
            "cached_images_known": true,
            "runtime_metrics": runtime_metrics,
            "node_epoch": self.config.node_epoch,
            "retired_node_epochs": [],
            "activity_epoch": drain_snap.activity_epoch,
            "inventory": inventory,
            "inventory_complete": true,
            "physical_disk_total_mb": phys_total_mb,
            "physical_disk_free_mb": phys_free_mb,
            "drain_token": if drain_snap.drain.draining { drain_snap.drain.token } else { String::new() },
            "drain_activity_epoch": drain_snap.drain.drain_activity_epoch,
            "admission_open": drain_snap.drain.admission_open,
        })
    }
}

/// Background heartbeat pusher (`sandboxes/heartbeat_sender.py::NodeHeartbeatSender`).
pub struct HeartbeatPusher {
    stop: Arc<Notify>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl HeartbeatPusher {
    pub fn start(front: Arc<HeartbeatFront>) -> Option<Self> {
        let url = front.config().push_url.clone()?;
        let bearer = front.config().push_bearer_token.clone()?;
        let interval = Duration::from_secs_f64(front.config().push_interval_secs.max(0.1));
        let stop = Arc::new(Notify::new());
        let stop_task = stop.clone();
        let handle = tokio::spawn(async move {
            let mut failures: u32 = 0;
            loop {
                let payload = front.sample_heartbeat_json().await;
                let delay = match post_heartbeat(&url, &bearer, &payload).await {
                    Ok(status) if status.is_success() => {
                        failures = 0;
                        interval
                    }
                    Ok(status) if matches!(status.as_u16(), 408 | 429 | 500..=599) => {
                        failures = failures.saturating_add(1);
                        let backoff = Duration::from_secs_f64((1.0 * 2f64.powi((failures - 1).min(6) as i32)).min(interval.as_secs_f64()));
                        backoff
                    }
                    Ok(_) => {
                        failures = 0;
                        interval
                    }
                    Err(err) => {
                        eprintln!("ucloud-noded: heartbeat push failed: {err}");
                        failures = failures.saturating_add(1);
                        Duration::from_secs_f64((1.0 * 2f64.powi((failures - 1).min(6) as i32)).min(interval.as_secs_f64()))
                    }
                };
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    () = stop_task.notified() => break,
                }
            }
        });
        Some(HeartbeatPusher { stop, handle: Some(handle) })
    }

    pub async fn stop(mut self) {
        self.stop.notify_waiters();
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

pub async fn post_heartbeat(url: &str, bearer_token: &str, heartbeat: &Value) -> Result<StatusCode, String> {
    let uri: Uri = url.parse().map_err(|_| format!("invalid heartbeat url: {url}"))?;
    let authority = uri.authority().ok_or_else(|| "heartbeat url missing authority".to_string())?;
    let host = authority.host();
    let port = authority.port_u16().unwrap_or(80);
    let addr = if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") };
    let path = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/v1/nodes/heartbeat");

    let stream = tokio::time::timeout(HEARTBEAT_POST_TIMEOUT, TcpStream::connect(&addr))
        .await
        .map_err(|_| "heartbeat connect timed out".to_string())?
        .map_err(|e| format!("heartbeat connect failed: {e}"))?;
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let body = serde_json::to_vec(heartbeat).map_err(|e| e.to_string())?;
    let req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(header::HOST, authority.as_str())
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, body.len().to_string())
        .header(header::AUTHORIZATION, format!("Bearer {bearer_token}"))
        .body(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed())
        .map_err(|e| e.to_string())?;
    let resp = tokio::time::timeout(HEARTBEAT_POST_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| "heartbeat POST timed out".to_string())?
        .map_err(|e| e.to_string())?;
    let status = resp.status();
    let resp_bytes = resp.into_body().collect().await.map(|c| c.to_bytes()).unwrap_or_default();
    if !status.is_success() {
        eprintln!(
            "ucloud-noded: heartbeat push to {url} answered {status}: {}",
            String::from_utf8_lossy(&resp_bytes)
        );
    }
    Ok(status)
}

fn monotonic_ns() -> i64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: valid mutable pointer.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) } == 0 {
        (ts.tv_sec as i64).saturating_mul(1_000_000_000).saturating_add(ts.tv_nsec as i64)
    } else {
        Instant::now().elapsed().as_nanos() as i64
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && left.iter().zip(right).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
}

fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into()).map_err(|never| match never {}).boxed()
}

fn json_response(status: StatusCode, payload: Value) -> Response<Body> {
    let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(full(body));
    *response.status_mut() = status;
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn unauthorized() -> Response<Body> {
    let mut response = json_response(StatusCode::UNAUTHORIZED, json!({"error": "unauthorized"}));
    response.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    response
}
