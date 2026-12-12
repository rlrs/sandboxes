//! File I/O, archive upload, and environment description routes in the daemon:
//!
//! - `GET  /v1/sandboxes/{id}/environment`
//! - `GET  /v1/sandboxes/{id}/files?path=...`
//! - `PUT  /v1/sandboxes/{id}/files?path=...`
//! - `PUT  /v1/sandboxes/{id}/archive?path=...`
//!
//! Owned, running sandboxes (including paused sandboxes that thaw in-process)
//! execute directly via fenced `runsc exec`, without touching the Python agent.
//! Parked, unknown, draining, or memory-constrained sandboxes forward untouched
//! to the Python agent.

use std::fs::File;
use std::future::Future;
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::http::{Response, StatusCode};
use axum::routing::{get, put};
use axum::{Router, middleware};
use bytes::Bytes;
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;

use crate::Body;
use crate::environment::describe_environment;
use crate::exec_fence::{ExecFence, Fenced};
use crate::exec_front::running;
use crate::http_util::{full, json_response, not_found, require_bearer, retryable_503};
use crate::node_pipeline::NodePipeline;
use crate::registry::{Phase, SandboxSpec, validate_guest_path};
use crate::upload_archive::{
    ArchiveError, ArchiveSource, NormalizedArchive, TRANSFER_CHUNK_BYTES, UploadSpool, archive_helper_unsupported,
    normalized_archive, plan_archive, sandbox_archive_extract_script, sandbox_file_write_script,
};
use crate::warden::Sandbox;

const SANDBOX_GENERATION_HEADER: &str = "x-ucloud-sandbox-generation";
const MANAGED_PROCESS_BINARY: &str = "/.ucloud-job-init";
const MAX_HELPER_OUTPUT_BYTES: usize = 64 * 1024;

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[derive(Clone, Debug)]
pub struct FileTarget {
    pub sandbox_id: String,
    pub generation: i64,
    pub container_id: String,
    pub bundle: PathBuf,
    pub memory_directory: String,
    pub spec_sha256: String,
    pub spec: SandboxSpec,
    pub static_helper: bool,
    pub running: bool,
    pub admission_open: bool,
    pub memory_floor_ok: bool,
}

#[derive(Debug)]
pub enum FileLookup {
    Owned(FileTarget),
    NotFound,
    Forward(&'static str),
}

pub enum ExecStdin {
    None,
    Bytes(Bytes),
    File(File),
}

#[derive(Debug)]
pub struct FileExecResult {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

#[derive(Debug)]
pub enum FileExecError {
    Conflict(String),
    OutputTooLarge(String),
    Forward(&'static str),
    Failed(String),
}

pub trait FileNode: Send + Sync {
    fn ready(&self) -> bool;
    fn max_file_body_bytes(&self) -> u64;
    fn max_read_concurrency(&self) -> usize;
    fn admission_wait(&self) -> Duration;
    fn upload_spool(&self) -> Option<Arc<UploadSpool>>;
    fn lookup(&self, sandbox_id: &str) -> BoxFuture<FileLookup>;
    fn exec_file(
        &self,
        target: &FileTarget,
        expected_generation: i64,
        argv: Vec<String>,
        stdin: ExecStdin,
        max_stdout: usize,
        max_stderr: usize,
    ) -> BoxFuture<Result<FileExecResult, FileExecError>>;
}

pub struct NodeFiles {
    node: Arc<NodePipeline>,
    spool: OnceLock<Arc<UploadSpool>>,
}

impl NodeFiles {
    pub fn new(node: Arc<NodePipeline>) -> Self {
        NodeFiles { node, spool: OnceLock::new() }
    }
}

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

impl FileNode for NodeFiles {
    fn ready(&self) -> bool {
        true
    }

    fn max_file_body_bytes(&self) -> u64 {
        self.node.config().max_file_body_bytes
    }

    fn max_read_concurrency(&self) -> usize {
        self.node.config().admission.max_concurrent_startups.max(1)
    }

    fn admission_wait(&self) -> Duration {
        let secs = self.node.config().exec.admission_wait_seconds;
        Duration::from_secs_f64(if secs.is_finite() && secs >= 0.0 { secs } else { 30.0 })
    }

    fn upload_spool(&self) -> Option<Arc<UploadSpool>> {
        Some(
            self.spool
                .get_or_init(|| Arc::new(UploadSpool::new(self.node.config().state_root.join("upload-staging"))))
                .clone(),
        )
    }

    fn lookup(&self, sandbox_id: &str) -> BoxFuture<FileLookup> {
        let node = self.node.clone();
        let id = sandbox_id.to_string();
        Box::pin(async move {
            let since = Instant::now();
            let result = tokio::task::spawn_blocking(move || {
                let reg = node.registry().get(&id);
                let drain = node.registry().drain_since(since);
                let Ok(reg) = reg else { return FileLookup::Forward("registry error") };
                let Some(reg) = reg else { return FileLookup::NotFound };
                if reg.phase != Phase::Owned {
                    return FileLookup::Forward("not owned");
                }
                let sandbox = Sandbox {
                    sandbox_id: reg.sandbox_id().to_string(),
                    generation: reg.sandbox_generation as u64,
                    container_id: reg.container_id.clone(),
                    bundle: PathBuf::from(&reg.bundle),
                    memory_directory: reg.memory_directory.clone(),
                    spec_sha256: reg.spec_sha256(),
                };
                let is_running = running(&node, &sandbox);
                let admission_open = drain.map(|d| d.admission_open).unwrap_or(false);
                let exec_cfg = &node.config().exec;
                let memory_floor_ok = !exec_cfg.active_capacity_configured
                    || available_mib(node.config().metrics_override_file.as_deref()).is_some_and(|mib| mib >= exec_cfg.memory_floor_mib);
                let static_helper = reg.spec.managed_process() || reg.spec.management_helper() == "static";
                FileLookup::Owned(FileTarget {
                    sandbox_id: reg.sandbox_id().to_string(),
                    generation: reg.sandbox_generation,
                    container_id: reg.container_id.clone(),
                    bundle: sandbox.bundle,
                    memory_directory: reg.memory_directory.clone(),
                    spec_sha256: sandbox.spec_sha256,
                    spec: reg.spec.clone(),
                    static_helper,
                    running: is_running,
                    admission_open,
                    memory_floor_ok,
                })
            })
            .await;
            result.unwrap_or(FileLookup::Forward("lookup worker failed"))
        })
    }

    fn exec_file(
        &self,
        target: &FileTarget,
        expected_generation: i64,
        argv: Vec<String>,
        stdin: ExecStdin,
        max_stdout: usize,
        max_stderr: usize,
    ) -> BoxFuture<Result<FileExecResult, FileExecError>> {
        let node = self.node.clone();
        let target = target.clone();
        Box::pin(async move {
            let config = node.config().exec.clone();
            // Generation check BEFORE taking the shared fence (matches Python `_file_fence`).
            let check_node = node.clone();
            let sid = target.sandbox_id.clone();
            let current = tokio::task::spawn_blocking(move || check_node.registry().get(&sid))
                .await
                .map_err(|_| FileExecError::Forward("registry worker"))?;
            match current {
                Ok(Some(reg)) if reg.phase == Phase::Owned && reg.sandbox_generation == expected_generation => {}
                Ok(_) => {
                    return Err(FileExecError::Conflict(
                        "file operation no longer owns direct sandbox generation".into(),
                    ));
                }
                Err(_) => return Err(FileExecError::Forward("registry unreadable")),
            }

            let fence = ExecFence::new(&config.warden_locks_dir);
            let lease = match fence.acquire(&target.sandbox_id) {
                Ok(Fenced::Held(lease)) => lease,
                Ok(Fenced::Busy) => return Err(FileExecError::Forward("lifecycle fence busy")),
                Err(_) => return Err(FileExecError::Forward("lifecycle fence unreadable")),
            };

            let sandbox = Sandbox {
                sandbox_id: target.sandbox_id.clone(),
                generation: target.generation as u64,
                container_id: target.container_id.clone(),
                bundle: target.bundle.clone(),
                memory_directory: target.memory_directory.clone(),
                spec_sha256: target.spec_sha256.clone(),
            };
            // Re-verify running & generation under A held.
            let check_node = node.clone();
            let check_sandbox = sandbox.clone();
            let ok = tokio::task::spawn_blocking(move || {
                let reg = check_node.registry().get(&check_sandbox.sandbox_id).ok().flatten()?;
                if reg.phase != Phase::Owned || reg.sandbox_generation != expected_generation {
                    return Some(false);
                }
                Some(running(&check_node, &check_sandbox))
            })
            .await
            .map_err(|_| FileExecError::Forward("check worker"))?;
            match ok {
                None => {
                    return Err(FileExecError::Conflict(
                        "file operation no longer owns direct sandbox generation".into(),
                    ));
                }
                Some(false) => return Err(FileExecError::Forward("not running")),
                Some(true) => {}
            }

            let lock = node.warden().lock(&sandbox).await.map_err(|_| FileExecError::Forward("warden lock"))?;
            let marker = config.warden_paused_dir.join(format!("{}.sandbox-{}", sandbox.sandbox_id, sandbox.generation));
            if marker.exists() {
                node.pause_tier()
                    .thaw_locked(&sandbox, &lock, true)
                    .await
                    .map_err(|_| FileExecError::Forward("thaw failed"))?;
            }

            let mut full_argv = Vec::with_capacity(4 + argv.len());
            full_argv.push(config.runsc.to_string_lossy().into_owned());
            full_argv.push(format!("--root={}", config.runtime_root.display()));
            full_argv.push("exec".to_string());
            full_argv.push(sandbox.container_id.clone());
            full_argv.extend(argv);

            lease.touch();
            let result = run_bounded_exec(&full_argv, stdin, max_stdout, max_stderr).await;
            lease.touch();
            drop(lock);
            drop(lease);
            result
        })
    }
}

struct ProcessGroupKill {
    pid: Option<u32>,
}

impl Drop for ProcessGroupKill {
    fn drop(&mut self) {
        if let Some(pid) = self.pid {
            // SAFETY: kill the session/process group we created with `process_group(0)`.
            unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
        }
    }
}

async fn read_bounded(
    stream: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> Result<Vec<u8>, FileExecError> {
    let mut out = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = stream.read(&mut buf).await.map_err(|e| FileExecError::Failed(e.to_string()))?;
        if n == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(n) > limit {
            return Err(FileExecError::OutputTooLarge(
                "direct sandbox exec exceeded its bounded output allowance".into(),
            ));
        }
        out.extend_from_slice(&buf[..n]);
    }
}

/// Spawn `argv` in its own process group, feed `stdin`, and collect bounded stdout/stderr.
pub async fn run_bounded_exec(
    argv: &[String],
    stdin: ExecStdin,
    max_stdout: usize,
    max_stderr: usize,
) -> Result<FileExecResult, FileExecError> {
    let mut command = tokio::process::Command::new(&argv[0]);
    command.args(&argv[1..]).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true);
    // Start a fresh process group so cleanup kills any descendants holding pipes open.
    command.process_group(0);

    let bytes_to_write = match stdin {
        ExecStdin::None => {
            command.stdin(Stdio::null());
            None
        }
        ExecStdin::Bytes(bytes) => {
            command.stdin(Stdio::piped());
            Some(bytes)
        }
        ExecStdin::File(file) => {
            command.stdin(Stdio::from(file));
            None
        }
    };

    let mut child = command.spawn().map_err(|error| FileExecError::Failed(format!("file exec failed to start: {error}")))?;
    let mut pgrp_guard = ProcessGroupKill { pid: child.id() };
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let child_stdin = child.stdin.take();

    let write_task = async move {
        if let (Some(mut pipe), Some(bytes)) = (child_stdin, bytes_to_write) {
            if !bytes.is_empty() {
                let _ = pipe.write_all(&bytes).await;
            }
            drop(pipe);
        }
    };

    let (stdout_res, stderr_res, ()) = tokio::join!(
        read_bounded(&mut stdout, max_stdout),
        read_bounded(&mut stderr, max_stderr),
        write_task
    );

    let (out, err) = match (stdout_res, stderr_res) {
        (Ok(out), Ok(err)) => (out, err),
        (Err(e), _) | (_, Err(e)) => {
            drop(pgrp_guard);
            let _ = child.wait().await;
            return Err(e);
        }
    };

    let status = child.wait().await.map_err(|error| FileExecError::Failed(error.to_string()))?;
    pgrp_guard.pid = None;
    use std::os::unix::process::ExitStatusExt;
    let exit_code = status.code().unwrap_or_else(|| -status.signal().unwrap_or(1));
    Ok(FileExecResult { exit_code, stdout: out, stderr: err })
}

// --- Route parsing, query decoding, and HTTP front ---

#[derive(Debug, Default, Deserialize)]
struct FilePathQuery {
    path: Option<String>,
}

impl FilePathQuery {
    fn trimmed(self) -> Option<String> {
        self.path.and_then(|raw| {
            let trimmed = raw.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        })
    }
}

pub struct FilesFront {
    node: Arc<dyn FileNode>,
    token: Bytes,
    read_slots: OnceLock<Arc<Semaphore>>,
}

impl FilesFront {
    pub fn standalone(node: Arc<NodePipeline>, token: &str) -> Arc<Self> {
        Self::with_node(Arc::new(NodeFiles::new(node)), token)
    }

    pub fn with_node(node: Arc<dyn FileNode>, token: &str) -> Arc<Self> {
        Arc::new(FilesFront {
            node,
            token: Bytes::copy_from_slice(token.as_bytes()),
            read_slots: OnceLock::new(),
        })
    }

    fn require_live_target(&self, lookup: FileLookup) -> Result<FileTarget, Option<Response<Body>>> {
        match lookup {
            FileLookup::Owned(target) if target.running && target.admission_open && target.memory_floor_ok => Ok(target),
            FileLookup::Owned(target) => {
                if !target.admission_open {
                    Err(Some(retryable_503(
                        "node is draining and not accepting new work",
                        "node_admission_closed",
                    )))
                } else if !target.memory_floor_ok {
                    Err(Some(retryable_503(
                        "node memory headroom is below active admission floor",
                        "node_active_exec_deferred",
                    )))
                } else {
                    Err(Some(json_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error": "direct sandbox is not running"}),
                        &[],
                    )))
                }
            }
            FileLookup::NotFound => Err(Some(json_response(
                StatusCode::NOT_FOUND,
                json!({"error": "sandbox not found"}),
                &[],
            ))),
            FileLookup::Forward(_) => Err(None),
        }
    }

    fn read_slots(&self) -> Arc<Semaphore> {
        self.read_slots
            .get_or_init(|| Arc::new(Semaphore::new(self.node.max_read_concurrency().max(1))))
            .clone()
    }

    pub fn router(self: Arc<Self>) -> Router {
        let token = self.token.clone();
        Router::new()
            .route(
                "/v1/sandboxes/{sandbox_id}/environment",
                get(|State(f): State<Arc<Self>>, Path(sid): Path<String>, headers: HeaderMap| async move {
                    if !f.accepts(&sid, &headers) {
                        return not_found();
                    }
                    f.handle_environment(&sid).await
                }),
            )
            .route(
                "/v1/sandboxes/{sandbox_id}/files",
                get(
                    |State(f): State<Arc<Self>>,
                     Path(sid): Path<String>,
                     headers: HeaderMap,
                     query: Result<Query<FilePathQuery>, QueryRejection>| async move {
                        if !f.accepts(&sid, &headers) {
                            return not_found();
                        }
                        f.handle_download(&sid, query.ok().and_then(|Query(q)| q.trimmed())).await
                    },
                )
                .put(
                    |State(f): State<Arc<Self>>,
                     Path(sid): Path<String>,
                     headers: HeaderMap,
                     query: Result<Query<FilePathQuery>, QueryRejection>,
                     body: Body| async move {
                        if !f.accepts(&sid, &headers) {
                            return not_found();
                        }
                        f.handle_upload(&sid, headers, query.ok().and_then(|Query(q)| q.trimmed()), body, false)
                            .await
                    },
                ),
            )
            .route(
                "/v1/sandboxes/{sandbox_id}/archive",
                put(
                    |State(f): State<Arc<Self>>,
                     Path(sid): Path<String>,
                     headers: HeaderMap,
                     query: Result<Query<FilePathQuery>, QueryRejection>,
                     body: Body| async move {
                        if !f.accepts(&sid, &headers) {
                            return not_found();
                        }
                        f.handle_upload(&sid, headers, query.ok().and_then(|Query(q)| q.trimmed()), body, true)
                            .await
                    },
                ),
            )
            .route_layer(middleware::from_fn_with_state(token, require_bearer))
            .with_state(self)
    }

    fn accepts(&self, sandbox_id: &str, headers: &HeaderMap) -> bool {
        !sandbox_id.is_empty()
            && !sandbox_id.contains('/')
            && !headers.contains_key(header::TRANSFER_ENCODING)
            && self.node.ready()
    }

    async fn handle_environment(&self, sandbox_id: &str) -> Response<Body> {
        match self.node.lookup(sandbox_id).await {
            FileLookup::Owned(target) => {
                json_response(StatusCode::OK, json!({"environment": describe_environment(&target.spec)}), &[])
            }
            FileLookup::NotFound => json_response(StatusCode::NOT_FOUND, json!({"error": "sandbox not found"}), &[]),
            FileLookup::Forward(_) => not_found(),
        }
    }

    async fn handle_download(&self, sandbox_id: &str, container_path: Option<String>) -> Response<Body> {
        let Some(container_path) = container_path else {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "path query parameter is required"}),
                &[],
            );
        };
        if let Err(error) = validate_guest_path("sandbox file path", &container_path) {
            return json_response(StatusCode::BAD_REQUEST, json!({"error": error}), &[]);
        }
        let target = match self.require_live_target(self.node.lookup(sandbox_id).await) {
            Ok(target) => target,
            Err(Some(resp)) => return resp,
            Err(None) => return not_found(),
        };
        let max_bytes = self.node.max_file_body_bytes();
        let argv = if target.static_helper {
            vec![
                MANAGED_PROCESS_BINARY.to_string(),
                "files".to_string(),
                "read".to_string(),
                container_path.clone(),
                max_bytes.to_string(),
            ]
        } else {
            vec!["/bin/cat".to_string(), "--".to_string(), container_path.clone()]
        };

        let slots = self.read_slots();
        let permit = match tokio::time::timeout(self.node.admission_wait(), slots.acquire_owned()).await {
            Ok(Ok(permit)) => permit,
            _ => {
                return retryable_503(
                    "node file read admission wait deadline exceeded",
                    "node_startup_busy",
                );
            }
        };
        let result = self
            .node
            .exec_file(&target, target.generation, argv, ExecStdin::None, max_bytes as usize, MAX_HELPER_OUTPUT_BYTES)
            .await;
        drop(permit);

        match result {
            Ok(res) if res.exit_code == 0 => {
                let mut response = Response::new(full(res.stdout));
                *response.status_mut() = StatusCode::OK;
                let headers = response.headers_mut();
                headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
                if let Ok(val) = HeaderValue::from_str(sandbox_id) {
                    headers.insert(HeaderName::from_static("x-sandbox-id"), val);
                }
                if let Ok(val) = HeaderValue::from_str(&container_path) {
                    headers.insert(HeaderName::from_static("x-sandbox-path"), val);
                }
                response
            }
            Ok(res) => json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": format!("sandbox file read failed with exit {}", res.exit_code)}),
                &[],
            ),
            Err(FileExecError::Forward(_)) => not_found(),
            Err(FileExecError::Conflict(msg)) => json_response(StatusCode::CONFLICT, json!({"error": msg}), &[]),
            Err(FileExecError::OutputTooLarge(msg)) => {
                json_response(StatusCode::PAYLOAD_TOO_LARGE, json!({"error": msg}), &[])
            }
            Err(FileExecError::Failed(msg)) => json_response(StatusCode::SERVICE_UNAVAILABLE, json!({"error": msg}), &[]),
        }
    }

    async fn handle_upload(
        &self,
        sandbox_id: &str,
        headers: HeaderMap,
        container_path: Option<String>,
        mut body: Body,
        archive: bool,
    ) -> Response<Body> {
        let Some(container_path) = container_path else {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "path query parameter is required"}),
                &[],
            );
        };
        let max_bytes = self.node.max_file_body_bytes();
        let size = match parse_content_length(&headers, max_bytes) {
            Ok(size) => size,
            Err((status, msg)) => return json_response(status, json!({"error": msg}), &[]),
        };
        let target = match self.require_live_target(self.node.lookup(sandbox_id).await) {
            Ok(target) => target,
            Err(Some(resp)) => return resp,
            Err(None) => return not_found(),
        };
        if let Some(raw_gen) = headers.get(SANDBOX_GENERATION_HEADER) {
            let parsed_gen = raw_gen.to_str().ok().and_then(|s| s.trim().parse::<i64>().ok());
            match parsed_gen {
                None => {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        json!({"error": "invalid sandbox generation header"}),
                        &[],
                    );
                }
                Some(supplied) if supplied != target.generation => {
                    return json_response(
                        StatusCode::CONFLICT,
                        json!({"error": "file operation no longer owns direct sandbox generation"}),
                        &[],
                    );
                }
                Some(_) => {}
            }
        }

        let small_bytes: Option<Bytes>;
        let staged_input;

        if size <= TRANSFER_CHUNK_BYTES as u64 {
            let mut collected = Vec::with_capacity(size as usize);
            while let Some(frame) = body.frame().await {
                let Ok(frame) = frame else {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        json!({"error": "request body ended before Content-Length bytes were read"}),
                        &[],
                    );
                };
                if let Ok(data) = frame.into_data() {
                    if collected.len() + data.len() > size as usize {
                        return json_response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            json!({"error": "request body exceeds maximum allowed size"}),
                            &[],
                        );
                    }
                    collected.extend_from_slice(&data);
                }
            }
            if collected.len() as u64 != size {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error": "request body ended before Content-Length bytes were read"}),
                    &[],
                );
            }
            small_bytes = Some(Bytes::from(collected));
            staged_input = None;
        } else {
            let Some(spool) = self.node.upload_spool() else {
                return retryable_503("upload staging is unavailable", "node_startup_busy");
            };
            let mut staged = match spool.staging(size) {
                Ok(staged) => staged,
                Err(ArchiveError::SpoolSpace(msg)) => {
                    // Drain bounded body before answering 503 so clients do not see a reset.
                    while let Some(Ok(_)) = body.frame().await {}
                    return retryable_503(&msg, "node_startup_busy");
                }
                Err(err) => {
                    return json_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error": err.to_string()}),
                        &[],
                    );
                }
            };
            let mut written_total: u64 = 0;
            while let Some(frame) = body.frame().await {
                let Ok(frame) = frame else {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        json!({"error": "request body ended before Content-Length bytes were read"}),
                        &[],
                    );
                };
                if let Ok(data) = frame.into_data() {
                    if written_total + data.len() as u64 > size {
                        return json_response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            json!({"error": "request body exceeds maximum allowed size"}),
                            &[],
                        );
                    }
                    if let Err(err) = staged.file.write_all(&data) {
                        if matches!(err.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) {
                            while let Some(Ok(_)) = body.frame().await {}
                            return retryable_503(
                                "node upload staging is waiting for disk space",
                                "node_startup_busy",
                            );
                        }
                        return json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": err.to_string()}),
                            &[],
                        );
                    }
                    staged.consume_reservation(data.len() as u64);
                    written_total += data.len() as u64;
                }
            }
            if written_total != size {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error": "request body ended before Content-Length bytes were read"}),
                    &[],
                );
            }
            if let Err(err) = staged.file.seek(SeekFrom::Start(0)) {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": err.to_string()}),
                    &[],
                );
            }
            small_bytes = None;
            staged_input = Some(staged);
        }

        if archive {
            self.finish_archive_upload(&target, &container_path, size, max_bytes, small_bytes, staged_input)
                .await
        } else {
            self.finish_file_upload(&target, &container_path, size, small_bytes, staged_input)
                .await
        }
    }

    async fn finish_file_upload(
        &self,
        target: &FileTarget,
        container_path: &str,
        size: u64,
        small_bytes: Option<Bytes>,
        staged_input: Option<crate::upload_archive::ManagedStagedFile>,
    ) -> Response<Body> {
        if let Err(error) = validate_guest_path("sandbox file path", container_path) {
            return json_response(StatusCode::BAD_REQUEST, json!({"error": error}), &[]);
        }
        let argv = if target.static_helper {
            vec![
                MANAGED_PROCESS_BINARY.to_string(),
                "files".to_string(),
                "write".to_string(),
                container_path.to_string(),
                size.max(1).to_string(),
            ]
        } else {
            vec![
                "/bin/sh".to_string(),
                "-c".to_string(),
                sandbox_file_write_script().to_string(),
                "ucloud-write".to_string(),
                container_path.to_string(),
            ]
        };
        let has_small = small_bytes.is_some();
        let stdin = match (small_bytes, staged_input) {
            (Some(bytes), None) => ExecStdin::Bytes(bytes),
            (None, Some(staged)) => match staged.file.try_clone() {
                Ok(file) => ExecStdin::File(file),
                Err(err) => {
                    return json_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error": err.to_string()}),
                        &[],
                    );
                }
            },
            _ => unreachable!(),
        };
        match self
            .node
            .exec_file(target, target.generation, argv, stdin, MAX_HELPER_OUTPUT_BYTES, MAX_HELPER_OUTPUT_BYTES)
            .await
        {
            Ok(res) if res.exit_code == 0 => json_response(
                StatusCode::OK,
                json!({"ok": true, "sandbox_id": target.sandbox_id, "path": container_path, "size": size}),
                &[],
            ),
            Ok(res) => json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": format!("sandbox file write failed with exit {}", res.exit_code)}),
                &[],
            ),
            Err(FileExecError::Forward(_)) => {
                if has_small {
                    not_found()
                } else {
                    retryable_503("direct sandbox is unavailable", "node_active_exec_deferred")
                }
            }
            Err(FileExecError::Conflict(msg)) => json_response(StatusCode::CONFLICT, json!({"error": msg}), &[]),
            Err(FileExecError::OutputTooLarge(msg)) => {
                json_response(StatusCode::PAYLOAD_TOO_LARGE, json!({"error": msg}), &[])
            }
            Err(FileExecError::Failed(msg)) => json_response(StatusCode::SERVICE_UNAVAILABLE, json!({"error": msg}), &[]),
        }
    }

    async fn finish_archive_upload(
        &self,
        target: &FileTarget,
        container_path: &str,
        size: u64,
        max_bytes: u64,
        small_bytes: Option<Bytes>,
        staged_input: Option<crate::upload_archive::ManagedStagedFile>,
    ) -> Response<Body> {
        if let Err(error) = validate_guest_path("sandbox archive directory", container_path) {
            return json_response(StatusCode::BAD_REQUEST, json!({"error": error}), &[]);
        }
        let has_small = small_bytes.is_some();
        let spool = self.node.upload_spool();
        let planned = tokio::task::spawn_blocking(move || {
            let source = match (&small_bytes, &staged_input) {
                (Some(bytes), None) => ArchiveSource::Bytes(bytes.as_ref()),
                (None, Some(staged)) => ArchiveSource::File(&staged.file),
                _ => unreachable!(),
            };
            let plan = plan_archive(source, max_bytes)?;
            let source2 = match (&small_bytes, &staged_input) {
                (Some(bytes), None) => ArchiveSource::Bytes(bytes.as_ref()),
                (None, Some(staged)) => ArchiveSource::File(&staged.file),
                _ => unreachable!(),
            };
            let normalized = normalized_archive(source2, &plan, spool.as_ref(), max_bytes)?;
            Ok::<_, ArchiveError>((plan, normalized))
        })
        .await;

        let (plan, normalized) = match planned {
            Ok(Ok(pair)) => pair,
            Ok(Err(ArchiveError::Invalid(msg))) => {
                return json_response(StatusCode::BAD_REQUEST, json!({"error": msg}), &[]);
            }
            Ok(Err(ArchiveError::TooLarge(msg))) => {
                return json_response(StatusCode::PAYLOAD_TOO_LARGE, json!({"error": msg}), &[]);
            }
            Ok(Err(ArchiveError::SpoolSpace(msg))) => {
                return retryable_503(&msg, "node_startup_busy");
            }
            Ok(Err(ArchiveError::Io(err))) => {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": err.to_string()}),
                    &[],
                );
            }
            Err(err) => {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": err.to_string()}),
                    &[],
                );
            }
        };

        let mut argv = if target.static_helper {
            vec![
                MANAGED_PROCESS_BINARY.to_string(),
                "files".to_string(),
                "extract".to_string(),
                container_path.to_string(),
                plan.total_bytes.max(1).to_string(),
            ]
        } else {
            vec![
                "/bin/sh".to_string(),
                "-c".to_string(),
                sandbox_archive_extract_script().to_string(),
                "ucloud-extract".to_string(),
                container_path.to_string(),
            ]
        };
        argv.extend(plan.empty_directories.iter().cloned());

        let _staged_guard;
        let stdin = match normalized {
            NormalizedArchive::Bytes(bytes) => {
                _staged_guard = None;
                ExecStdin::Bytes(Bytes::from(bytes))
            }
            NormalizedArchive::File(staged) => {
                let cloned = match staged.file.try_clone() {
                    Ok(file) => file,
                    Err(err) => {
                        return json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": err.to_string()}),
                            &[],
                        );
                    }
                };
                _staged_guard = Some(staged);
                ExecStdin::File(cloned)
            }
        };

        match self
            .node
            .exec_file(target, target.generation, argv, stdin, MAX_HELPER_OUTPUT_BYTES, MAX_HELPER_OUTPUT_BYTES)
            .await
        {
            Ok(res) if res.exit_code == 0 => json_response(
                StatusCode::OK,
                json!({
                    "ok": true,
                    "sandbox_id": target.sandbox_id,
                    "path": container_path,
                    "size": size,
                    "files": plan.files,
                    "directories": plan.directory_members,
                    "bytes": plan.total_bytes,
                }),
                &[],
            ),
            Ok(res) => {
                if !target.static_helper && archive_helper_unsupported(res.exit_code, &res.stderr) {
                    return json_response(
                        StatusCode::NOT_IMPLEMENTED,
                        json!({
                            "error": "this sandbox cannot extract archives; upload files one by one",
                            "error_code": "archive_upload_unsupported",
                            "retryable": false,
                        }),
                        &[],
                    );
                }
                let stderr_text = String::from_utf8_lossy(&res.stderr);
                let trimmed = stderr_text.trim();
                let tail: String = trimmed.chars().rev().take(300).collect::<Vec<_>>().into_iter().rev().collect();
                json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": format!("sandbox archive extraction failed with exit {}: {}", res.exit_code, tail)}),
                    &[],
                )
            }
            Err(FileExecError::Forward(_)) => {
                if has_small {
                    not_found()
                } else {
                    retryable_503("direct sandbox is unavailable", "node_active_exec_deferred")
                }
            }
            Err(FileExecError::Conflict(msg)) => json_response(StatusCode::CONFLICT, json!({"error": msg}), &[]),
            Err(FileExecError::OutputTooLarge(msg)) => {
                json_response(StatusCode::PAYLOAD_TOO_LARGE, json!({"error": msg}), &[])
            }
            Err(FileExecError::Failed(msg)) => json_response(StatusCode::SERVICE_UNAVAILABLE, json!({"error": msg}), &[]),
        }
    }
}

fn parse_content_length(headers: &HeaderMap, max_bytes: u64) -> Result<u64, (StatusCode, &'static str)> {
    let raw = match headers.get(header::CONTENT_LENGTH) {
        None => return Ok(0),
        Some(value) => value.to_str().map_err(|_| (StatusCode::BAD_REQUEST, "invalid Content-Length header"))?,
    };
    let parsed: u64 = raw.trim().parse().map_err(|_| (StatusCode::BAD_REQUEST, "invalid Content-Length header"))?;
    if parsed > max_bytes {
        return Err((StatusCode::PAYLOAD_TOO_LARGE, "request body exceeds maximum allowed size"));
    }
    Ok(parsed)
}
