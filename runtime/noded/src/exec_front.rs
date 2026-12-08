//! Exec routes in the daemon (phase 2a, exec spec §6.1). The daemon starts
//! execs on owned, running, unpaused sandboxes and serves the sessions it
//! started. Everything else goes to the agent unchanged: paused, parked or
//! transitioning sandboxes, `tty`, drain, memory pressure, unknown sessions,
//! and any request it cannot parse exactly.
//!
//! The lifecycle fence is shared with the agent through the kernel
//! ([`crate::exec_fence`]); there is no per-exec RPC.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::header::{self, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use serde_json::Value;

use crate::Body;
use crate::exec::{ExecError, ExecLimits, ExecManager, ExecRequest, Reply, StartTimings, runsc_exec_argv};
use crate::exec_fence::{ActivityLease, ExecFence, Fenced};
use crate::node_pipeline::NodePipeline;
use crate::registry::Phase;
use crate::warden::Sandbox;

const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const SESSION_PREFIX_HEADER: &str = "x-ucloud-exec-session-prefix";

pub enum Outcome {
    Response(Response<Body>),
    Forward(Request<Body>),
}

pub struct ExecFront {
    node: Arc<OnceLock<Arc<NodePipeline>>>,
    manager: Arc<ExecManager>,
    token: Bytes,
    standalone: bool,
}

fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into()).map_err(|never| match never {}).boxed()
}

fn respond(reply: Reply) -> Response<Body> {
    let mut response = Response::new(full(reply.body_bytes()));
    *response.status_mut() = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    for (name, value) in reply.headers {
        if let (Ok(name), Ok(value)) = (header::HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(value)) {
            headers.insert(name, value);
        }
    }
    response
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && left.iter().zip(right).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
}

fn is_octet_stream(headers: &hyper::HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("application/octet-stream"))
}

/// `/v1/exec/{sid}` and its sub-routes: (sid, sub-route).
fn session_route(path: &str) -> Option<(&str, &str)> {
    let rest = path.strip_prefix("/v1/exec/")?;
    let (sid, sub) = rest.split_once('/').unwrap_or((rest, ""));
    (!sid.is_empty()).then_some((sid, sub))
}

/// `MemAvailable` in MiB (or `memory_available_mb` from `metrics_override_file` in test harnesses).
fn available_mib(override_file: Option<&std::path::Path>) -> Option<u64> {
    if let Some(path) = override_file {
        let bytes = std::fs::read(path).ok()?;
        let parsed: Value = serde_json::from_slice(&bytes).ok()?;
        return parsed.get("memory_available_mb").and_then(Value::as_u64);
    }
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = text.lines().find(|line| line.starts_with("MemAvailable:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib / 1024)
}

/// Why the daemon does not start this exec itself.
enum Decline {
    /// The agent answers it (exactly as it always has).
    Forward(&'static str),
    Reply(Reply),
}

/// Counts forwards per reason; logs the first of each and every 1,000th.
fn forwarded(reason: &'static str) {
    static COUNTS: std::sync::Mutex<Vec<(&'static str, u64)>> = std::sync::Mutex::new(Vec::new());
    let mut counts = COUNTS.lock().expect("not poisoned");
    let count = match counts.iter_mut().find(|(name, _)| *name == reason) {
        Some((_, count)) => {
            *count += 1;
            *count
        }
        None => {
            counts.push((reason, 1));
            1
        }
    };
    if count == 1 || count % 1000 == 0 {
        eprintln!("ucloud-noded: exec forwarded to the agent ({reason}): {count}");
    }
}

impl ExecFront {
    pub fn new(node: Arc<OnceLock<Arc<NodePipeline>>>, token: &str) -> Arc<Self> {
        Self::with_limits(node, token, ExecLimits::default())
    }

    pub fn with_limits(node: Arc<OnceLock<Arc<NodePipeline>>>, token: &str, limits: ExecLimits) -> Arc<Self> {
        Self::build(node, token, limits, false)
    }

    pub fn standalone(node: Arc<OnceLock<Arc<NodePipeline>>>, token: &str, limits: ExecLimits) -> Arc<Self> {
        Self::build(node, token, limits, true)
    }

    fn build(node: Arc<OnceLock<Arc<NodePipeline>>>, token: &str, limits: ExecLimits, standalone: bool) -> Arc<Self> {
        let hook: crate::exec::ActivityHook = Arc::new(|_, guard| {
            if let Some(lease) = guard.downcast_ref::<ActivityLease>() {
                lease.touch();
            }
        });
        Arc::new(ExecFront {
            node,
            manager: ExecManager::new(limits, Some(hook)),
            token: Bytes::copy_from_slice(token.as_bytes()),
            standalone,
        })
    }

    fn authorized<B>(&self, request: &Request<B>) -> bool {
        let supplied = request.headers().get(header::AUTHORIZATION).map(|v| v.as_bytes()).and_then(|v| v.strip_prefix(b"Bearer "));
        supplied.is_some_and(|supplied| !supplied.is_empty() && constant_time_eq(supplied, &self.token))
    }

    /// The node, when it serves execs: the session limits are the ones this
    /// manager is configured with.
    fn node(&self) -> Option<&Arc<NodePipeline>> {
        let node = self.node.get()?;
        let exec = &node.config().exec;
        let limits = self.manager.limits();
        let same = exec.sessions.max_sessions == limits.max_sessions
            && exec.sessions.max_events_per_session == limits.max_events_per_session;
        same.then_some(node)
    }

    pub fn intercepts<B>(&self, request: &Request<B>) -> bool {
        let path = request.uri().path();
        let start = request.method() == Method::POST && path.starts_with("/v1/sandboxes/") && path.ends_with("/exec");
        let session = session_route(path).is_some_and(|(sid, _)| self.standalone || self.manager.owns(sid));
        if !(start || session) {
            return false;
        }
        if !self.authorized(request) {
            forwarded("not authorized");
            return false;
        }
        if request.headers().contains_key(header::TRANSFER_ENCODING) {
            forwarded("transfer-encoding");
            return false;
        }
        if start && self.node().is_none() {
            forwarded("node not configured for execs");
            return false;
        }
        true
    }

    pub async fn handle(&self, request: Request<Body>) -> Outcome {
        let path = request.uri().path().to_string();
        let query = request.uri().query().unwrap_or("").to_string();
        let method = request.method().clone();
        if let Some((sid, sub)) = session_route(&path) {
            let sid = sid.to_string();
            if !self.manager.owns(&sid) {
                if self.standalone {
                    return Outcome::Response(respond(Reply::new(404, serde_json::json!({"error": "exec session not found"}))));
                }
                return Outcome::Forward(request);
            }
            let reply = match (method, sub) {
                (Method::GET, "") => self.manager.get(&sid),
                (Method::GET, "events") => self.manager.events(&sid, &query).await,
                (Method::POST, "close-stdin") => self.manager.close_stdin(&sid).await,
                (Method::POST, "stdin" | "signal") => {
                    let (parts, body) = request.into_parts();
                    let bytes = match Limited::new(body, MAX_BODY_BYTES).collect().await {
                        Ok(collected) => collected.to_bytes(),
                        Err(_) => return Outcome::Forward(Request::from_parts(parts, full(Bytes::new()))),
                    };
                    if sub == "stdin" {
                        if is_octet_stream(&parts.headers) {
                            self.manager.stdin_raw(&sid, &bytes, crate::exec::query_bool(&query, "eof")).await
                        } else {
                            self.manager.stdin(&sid, &bytes).await
                        }
                    } else {
                        self.manager.signal(&sid, &bytes).await
                    }
                }
                _ => return Outcome::Forward(request),
            };
            return Outcome::Response(respond(reply));
        }
        self.start(request, &path, &query).await
    }

    async fn start(&self, request: Request<Body>, path: &str, query: &str) -> Outcome {
        let timings = StartTimings::now();
        let (parts, body) = request.into_parts();
        let bytes = match Limited::new(body, MAX_BODY_BYTES).collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                let reply = Reply::new(400, serde_json::json!({"error": "request body ended before Content-Length bytes were read"}));
                return Outcome::Response(respond(reply));
            }
        };
        let forward = |bytes: Bytes| Outcome::Forward(Request::from_parts(parts.clone(), full(bytes)));
        // Sandbox ids are plain; an escaped or nested path is the agent's.
        let sandbox_id = path.trim_start_matches("/v1/sandboxes/").trim_end_matches("/exec").to_string();
        if sandbox_id.contains(['%', '/']) {
            return forward(bytes);
        }
        let prefix = parts.headers.get(SESSION_PREFIX_HEADER).and_then(|value| value.to_str().ok());
        // Python's own answer for anything malformed, tty and post-fence checks.
        let exec = match ExecRequest::parse(&sandbox_id, &bytes, query, prefix) {
            Ok(exec) => exec,
            Err(err) if self.standalone => return Outcome::Response(respond(err.reply())),
            Err(_) => {
                forwarded("request");
                return forward(bytes);
            }
        };
        if let Err(err) = exec.check_direct() {
            if self.standalone {
                return Outcome::Response(respond(err.reply()));
            }
            forwarded("tty or post-fence checks");
            return forward(bytes);
        }
        if exec.tty {
            if self.standalone {
                return Outcome::Response(respond(Reply::new(
                    400,
                    serde_json::json!({"error": "interactive tty exec is not supported"}),
                )));
            }
            forwarded("tty or post-fence checks");
            return forward(bytes);
        }
        let Some(node) = self.node().cloned() else {
            forwarded("node not configured");
            return forward(bytes);
        };
        match self.launch(&node, exec, timings).await {
            Ok(reply) => Outcome::Response(respond(reply)),
            Err(Decline::Reply(reply)) => Outcome::Response(respond(reply)),
            Err(Decline::Forward(reason)) => {
                forwarded(reason);
                forward(bytes)
            }
        }
    }

    async fn launch(&self, node: &Arc<NodePipeline>, exec: ExecRequest, mut timings: StartTimings) -> Result<Reply, Decline> {
        let config = node.config().exec.clone();
        let registry = node.registry().clone();
        let id = exec.sandbox_id.clone();
        // Each check's milliseconds, in the start reply's `timings.manager`.
        let mut step = Instant::now();
        let mut mark = |timings: &mut StartTimings, name: &str| {
            let now = Instant::now();
            timings.manager.insert(format!("{name}_ms"), serde_json::json!(millis(now - step)));
            step = now;
        };
        let since = Instant::now();
        let (registration, drain) = tokio::task::spawn_blocking(move || (registry.get(&id), registry.drain_since(since)))
            .await
            .map_err(|_| Decline::Forward("registry worker"))?;
        mark(&mut timings, "registry");
        let registration = match registration.ok().flatten() {
            Some(r) if r.phase == Phase::Owned => r,
            Some(r) if self.standalone => {
                return Err(Decline::Reply(Reply::new(
                    503,
                    serde_json::json!({"error": format!("direct sandbox is in phase {}", r.phase.as_str())}),
                )));
            }
            None if self.standalone => {
                return Err(Decline::Reply(Reply::new(404, serde_json::json!({"error": "sandbox not found"}))));
            }
            _ => return Err(Decline::Forward("not an owned registration")),
        };
        // A drain committed before its answer closes admission for execs too.
        if !drain.map(|drain| drain.admission_open).unwrap_or(false) {
            if self.standalone {
                return Err(Decline::Reply(Reply {
                    status: 503,
                    body: serde_json::json!({
                        "error": "node is draining and not accepting new work",
                        "error_code": "node_admission_closed",
                        "retryable": true,
                    }),
                    headers: vec![("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
                }));
            }
            return Err(Decline::Forward("admission closed or unreadable"));
        }
        let fence = ExecFence::new(&config.warden_locks_dir);
        let lease = match fence.acquire(&exec.sandbox_id) {
            Ok(Fenced::Held(lease)) => lease,
            Ok(Fenced::Busy) => return Err(Decline::Forward("lifecycle fence busy")),
            Err(_) => return Err(Decline::Forward("lifecycle fence unreadable")),
        };
        mark(&mut timings, "fence");
        // With A held no pause or park can start; check that the runtime runs.
        let sandbox = Sandbox {
            sandbox_id: exec.sandbox_id.clone(),
            generation: registration.sandbox_generation as u64,
            container_id: registration.container_id.clone(),
            bundle: PathBuf::from(&registration.bundle),
            memory_directory: registration.memory_directory.clone(),
            spec_sha256: registration.spec_sha256(),
        };
        let marker = config.warden_paused_dir.join(format!("{}.sandbox-{}", sandbox.sandbox_id, sandbox.generation));
        if !running(node, &sandbox) {
            if self.standalone {
                let warden = node.warden().clone();
                let sb = sandbox.clone();
                let quarantined = tokio::task::spawn_blocking(move || {
                    let journal = warden.journal();
                    if let Ok(Some(rec)) = journal.load(&sb.sandbox_id, sb.generation) {
                        let st = rec.get("state").and_then(Value::as_str).unwrap_or("");
                        let auth = rec.get("authority").and_then(Value::as_str).unwrap_or("");
                        let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(0);
                        if st == "running" && auth == "live" {
                            let _ = journal.quarantine(&sb.sandbox_id, sb.generation, "sandbox sentry exited unexpectedly", rev);
                            return "recovery-required".to_string();
                        }
                        return st.to_string();
                    }
                    "unavailable".to_string()
                })
                .await
                .unwrap_or_else(|_| "unavailable".to_string());
                let status = if quarantined == "parked" { 409 } else { 503 };
                return Err(Decline::Reply(Reply::new(
                    status,
                    serde_json::json!({"error": format!("direct sandbox is in state {quarantined}")}),
                )));
            }
            return Err(Decline::Forward("not running"));
        }
        mark(&mut timings, "running");
        if config.active_capacity_configured
            && available_mib(node.config().metrics_override_file.as_deref()).is_none_or(|mib| mib < config.memory_floor_mib)
        {
            if self.standalone {
                return Err(Decline::Reply(Reply {
                    status: 503,
                    body: serde_json::json!({
                        "error": "node memory headroom is below active admission floor",
                        "error_code": "node_active_exec_deferred",
                        "retryable": true,
                    }),
                    headers: vec![("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
                }));
            }
            return Err(Decline::Forward("memory floor"));
        }
        // Python's start fence: the warden flock across the spawn only.
        let lock = node.warden().lock(&sandbox).await.map_err(|_| Decline::Forward("warden lock"))?;
        mark(&mut timings, "warden_lock");
        if marker.exists() {
            // Thaw-on-exec (Python's exec_lease: `_thaw_locked(prefetch=True)`
            // under the warden flock). The exec's A lock already keeps a new
            // pause out until the session ends.
            match node.pause_tier().thaw_locked(&sandbox, &lock, true).await {
                Ok(thawed) => {
                    let ms = thawed.map_or(0.0, |elapsed| elapsed.as_secs_f64() * 1000.0);
                    timings.manager.insert("thaw".into(), serde_json::json!(ms));
                }
                Err(_) => return Err(Decline::Forward("thaw failed")),
            }
        }
        let argv = runsc_exec_argv(
            &config.runsc.to_string_lossy(),
            &config.runtime_root.to_string_lossy(),
            &sandbox.container_id,
            &exec,
        );
        timings.manager.insert("daemon".into(), Value::Bool(true));
        match self.manager.start(exec, argv, Box::new(lease), Some(Box::new(lock)), timings).await {
            Ok(reply) => Ok(reply),
            Err(ExecError::Forward(_)) => Err(Decline::Forward("exec manager")),
            Err(error) => Err(Decline::Reply(error.reply())),
        }
    }
}

/// The journal says RUNNING with live authority and its sentry is the
/// process it names (`running_snapshot`: pid and start ticks).
pub(crate) fn running(node: &NodePipeline, sandbox: &Sandbox) -> bool {
    let Ok(Some(journal)) = node.warden().journal().load(&sandbox.sandbox_id, sandbox.generation) else { return false };
    let field = |name: &str| journal.get(name);
    if field("state").and_then(Value::as_str) != Some("running") || field("authority").and_then(Value::as_str) != Some("live") {
        return false;
    }
    let (Some(pid), Some(ticks)) = (
        field("sentry_pid").and_then(Value::as_u64),
        field("sentry_start_time_ticks").and_then(Value::as_u64),
    ) else {
        return false;
    };
    crate::runsc::start_time_ticks(&node.warden().config().proc_root, pid as u32).is_ok_and(|now| now == ticks)
}

fn millis(elapsed: Duration) -> f64 {
    (elapsed.as_secs_f64() * 100_000.0).round() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn octet_stream_content_type_detection() {
        let mut headers = hyper::HeaderMap::new();
        assert!(!is_octet_stream(&headers));
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        assert!(!is_octet_stream(&headers));
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
        assert!(is_octet_stream(&headers));
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("Application/Octet-Stream; charset=binary"));
        assert!(is_octet_stream(&headers));
    }
}
