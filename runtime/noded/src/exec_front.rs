//! Exec routes in the daemon (phase 2a, exec spec §6.1). The daemon starts
//! execs on owned, running, unpaused sandboxes and serves the sessions it
//! started. Everything else goes to the agent unchanged: paused, parked or
//! transitioning sandboxes, `tty`, drain, memory pressure, unknown sessions,
//! and any request it cannot parse exactly.
//!
//! The lifecycle fence is shared with the agent through the kernel
//! ([`crate::exec_fence`]); there is no per-exec RPC.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Path, State};
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Response, StatusCode, Uri};
use axum::routing::{get, post};
use axum::{Router, middleware};
use bytes::Bytes;
use http_body_util::{BodyExt, Limited};
use serde_json::Value;

use crate::Body;
use crate::exec::{ExecError, ExecLimits, ExecManager, ExecRequest, Reply, StartTimings, runsc_exec_argv};
use crate::exec_fence::{ActivityLease, ExecFence, Fenced};
use crate::http_util::{full, not_found, require_bearer};
use crate::node_pipeline::NodePipeline;
use crate::registry::Phase;
use crate::warden::Sandbox;

const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const SESSION_PREFIX_HEADER: &str = "x-ucloud-exec-session-prefix";

pub struct ExecFront {
    node: Arc<NodePipeline>,
    manager: Arc<ExecManager>,
    token: Bytes,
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

fn is_octet_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("application/octet-stream"))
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
    pub fn standalone(node: Arc<NodePipeline>, token: &str, limits: ExecLimits) -> Arc<Self> {
        let hook: crate::exec::ActivityHook = Arc::new(|_, guard| {
            if let Some(lease) = guard.downcast_ref::<ActivityLease>() {
                lease.touch();
            }
        });
        Arc::new(ExecFront {
            node,
            manager: ExecManager::new(limits, Some(hook)),
            token: Bytes::copy_from_slice(token.as_bytes()),
        })
    }

    fn node(&self) -> Option<&Arc<NodePipeline>> {
        let exec = &self.node.config().exec;
        let limits = self.manager.limits();
        let same = exec.sessions.max_sessions == limits.max_sessions
            && exec.sessions.max_events_per_session == limits.max_events_per_session;
        same.then_some(&self.node)
    }

    pub fn router(self: Arc<Self>) -> Router {
        let token = self.token.clone();
        Router::new()
            .route(
                "/v1/sandboxes/{sandbox_id}/exec",
                post(
                    |State(f): State<Arc<Self>>,
                     uri: Uri,
                     Path(sandbox_id): Path<String>,
                     headers: HeaderMap,
                     body: Body| async move {
                        if headers.contains_key(header::TRANSFER_ENCODING)
                            || uri.path().contains('%')
                            || sandbox_id.contains('/')
                        {
                            return not_found();
                        }
                        let query = uri.query().unwrap_or("");
                        f.start(sandbox_id, headers, query, body).await
                    },
                ),
            )
            .route(
                "/v1/exec/{sid}",
                get(|State(f): State<Arc<Self>>, Path(sid): Path<String>, headers: HeaderMap| async move {
                    if headers.contains_key(header::TRANSFER_ENCODING) {
                        return not_found();
                    }
                    if !f.manager.owns(&sid) {
                        return respond(Reply::new(404, serde_json::json!({"error": "exec session not found"})));
                    }
                    respond(f.manager.get(&sid))
                }),
            )
            .route(
                "/v1/exec/{sid}/events",
                get(
                    |State(f): State<Arc<Self>>,
                     uri: Uri,
                     Path(sid): Path<String>,
                     headers: HeaderMap| async move {
                        if headers.contains_key(header::TRANSFER_ENCODING) {
                            return not_found();
                        }
                        if !f.manager.owns(&sid) {
                            return respond(Reply::new(404, serde_json::json!({"error": "exec session not found"})));
                        }
                        let query = uri.query().unwrap_or("");
                        respond(f.manager.events(&sid, query).await)
                    },
                ),
            )
            .route(
                "/v1/exec/{sid}/close-stdin",
                post(|State(f): State<Arc<Self>>, Path(sid): Path<String>, headers: HeaderMap| async move {
                    if headers.contains_key(header::TRANSFER_ENCODING) {
                        return not_found();
                    }
                    if !f.manager.owns(&sid) {
                        return respond(Reply::new(404, serde_json::json!({"error": "exec session not found"})));
                    }
                    respond(f.manager.close_stdin(&sid).await)
                }),
            )
            .route(
                "/v1/exec/{sid}/stdin",
                post(
                    |State(f): State<Arc<Self>>,
                     uri: Uri,
                     Path(sid): Path<String>,
                     headers: HeaderMap,
                     body: Body| async move {
                        f.session_post(&sid, "stdin", headers, uri.query().unwrap_or(""), body).await
                    },
                ),
            )
            .route(
                "/v1/exec/{sid}/signal",
                post(
                    |State(f): State<Arc<Self>>,
                     uri: Uri,
                     Path(sid): Path<String>,
                     headers: HeaderMap,
                     body: Body| async move {
                        f.session_post(&sid, "signal", headers, uri.query().unwrap_or(""), body).await
                    },
                ),
            )
            .route_layer(middleware::from_fn_with_state(token, require_bearer))
            .with_state(self)
    }

    async fn session_post(&self, sid: &str, sub: &str, headers: HeaderMap, query: &str, body: Body) -> Response<Body> {
        if headers.contains_key(header::TRANSFER_ENCODING) {
            return not_found();
        }
        if !self.manager.owns(sid) {
            return respond(Reply::new(404, serde_json::json!({"error": "exec session not found"})));
        }
        let bytes = match Limited::new(body, MAX_BODY_BYTES).collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => return not_found(),
        };
        let reply = if sub == "stdin" {
            if is_octet_stream(&headers) {
                self.manager.stdin_raw(sid, &bytes, crate::exec::query_bool(query, "eof")).await
            } else {
                self.manager.stdin(sid, &bytes).await
            }
        } else {
            self.manager.signal(sid, &bytes).await
        };
        respond(reply)
    }

    async fn start(&self, sandbox_id: String, headers: HeaderMap, query: &str, body: Body) -> Response<Body> {
        let Some(node) = self.node().cloned() else {
            return not_found();
        };
        let timings = StartTimings::now();
        let bytes = match Limited::new(body, MAX_BODY_BYTES).collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                let reply = Reply::new(400, serde_json::json!({"error": "request body ended before Content-Length bytes were read"}));
                return respond(reply);
            }
        };
        let prefix = headers.get(SESSION_PREFIX_HEADER).and_then(|value| value.to_str().ok());
        let exec = match ExecRequest::parse(&sandbox_id, &bytes, query, prefix) {
            Ok(exec) => exec,
            Err(err) => return respond(err.reply()),
        };
        if let Err(err) = exec.check_direct() {
            return respond(err.reply());
        }
        if exec.tty {
            return respond(Reply::new(
                400,
                serde_json::json!({"error": "interactive tty exec is not supported"}),
            ));
        }
        match self.launch(&node, exec, timings).await {
            Ok(reply) => respond(reply),
            Err(Decline::Reply(reply)) => respond(reply),
            Err(Decline::Forward(reason)) => {
                forwarded(reason);
                not_found()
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
            Some(r) => {
                return Err(Decline::Reply(Reply::new(
                    503,
                    serde_json::json!({"error": format!("direct sandbox is in phase {}", r.phase.as_str())}),
                )));
            }
            None => {
                return Err(Decline::Reply(Reply::new(404, serde_json::json!({"error": "sandbox not found"}))));
            }
        };
        // A drain committed before its answer closes admission for execs too.
        if !drain.map(|drain| drain.admission_open).unwrap_or(false) {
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
        mark(&mut timings, "running");
        if config.active_capacity_configured
            && available_mib(node.config().metrics_override_file.as_deref()).is_none_or(|mib| mib < config.memory_floor_mib)
        {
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
