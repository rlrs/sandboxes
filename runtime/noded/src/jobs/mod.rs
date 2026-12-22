//! Status and logs read the managed state mount without guest access.
//! Starts and signals use a fenced supervisor exchange.

pub mod files;
pub mod start;
pub mod watch;

use std::collections::HashSet;
use std::io;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::{Path, State};
use axum::http::Uri;
use axum::routing::{get, post};
use axum::{Router, middleware};
use bytes::Bytes;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use crate::Body;
use crate::admission::port::AdmissionPort;
use crate::admission::service::Refusal;
use crate::exec::access::Lookup;
use crate::exec::helper::{Failure, GuestNode, Helper};
use crate::http_util::{HttpResult, Reply, read_guest_body, require_bearer, require_fixed_body};
use crate::registry::Registration;
use files::{ControlAnswerError, JobRecord, ReadError, StateDir};
use start::ManagedStart;
use watch::{Change, WatchError, Waiter, Watcher};

const MAX_CONFIG_BYTES: u64 = 4 * 1024 * 1024;
const TERMINAL_SEEN_ENTRIES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct JobLimits {
    /// Held reads at once; past it a waiting read is a retryable 503.
    pub max_waiters: usize,
    pub max_wait: Duration,
    /// Python's `_MANAGED_CONTROL_DEADLINE_SECONDS`.
    pub control_deadline: Duration,
}

impl Default for JobLimits {
    fn default() -> Self {
        JobLimits { max_waiters: 16 * 1024, max_wait: Duration::from_millis(25_000), control_deadline: Duration::from_secs(15) }
    }
}

/// `parse_qs(query, keep_blank_values=True)[key][0]`, undecoded.
fn query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').filter_map(|field| field.split_once('=')).find(|(name, _)| *name == key).map(|(_, value)| value)
}

fn query_int(value: &str) -> Option<i64> {
    if value.contains(['%', '+']) || value.bytes().filter(u8::is_ascii_digit).count() > 18 {
        return None;
    }
    crate::exec::py_int(value)
}

fn read_unavailable(message: &str) -> Reply {
    Reply::retryable(message, "managed_process_read_unavailable")
}

fn startup_busy(message: &str) -> Reply {
    Reply::retryable(message, "node_startup_busy")
}

fn primary_owned(job_id: String) -> Reply {
    let message = Refusal::PrimaryOwned(job_id.clone()).message();
    Reply::new(409, json!({"error": message, "error_code": "primary_already_owned", "job_id": job_id}))
}

fn read_error(error: ReadError) -> Reply {
    match error {
        ReadError::Invalid(message) => {
            Reply::new(409, json!({"error": message, "error_code": "managed_process_state_invalid", "retryable": false}))
        }
        other => read_unavailable(&other.to_string()),
    }
}

fn read_config(bundle: &std::path::Path) -> io::Result<Option<Value>> {
    let Some(bytes) = crate::fsutil::read_owned_file(&bundle.join("config.json"), MAX_CONFIG_BYTES)? else { return Ok(None) };
    Ok(serde_json::from_slice(&bytes).ok())
}

/// The growth bookkeeping for terminal records: once per (sandbox,
/// generation, job), sent in order off the request path.
struct TerminalQueue {
    seen: Mutex<HashSet<(String, u64, String)>>,
    sender: mpsc::UnboundedSender<(String, u64, String)>,
}

impl TerminalQueue {
    fn start(admission: Arc<dyn AdmissionPort>) -> TerminalQueue {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(String, u64, String)>();
        tokio::spawn(async move {
            let mut failures = 0u64;
            while let Some((sandbox_id, generation, job_id)) = receiver.recv().await {
                if let Err(problem) = admission.clone().terminal((sandbox_id, generation), job_id).await {
                    failures += 1;
                    if failures == 1 || failures.is_multiple_of(1000) {
                        eprintln!("ucloud-noded: terminal job observation not recorded ({failures}): {problem:?}");
                    }
                }
            }
        });
        TerminalQueue { seen: Mutex::new(HashSet::new()), sender }
    }

    /// Python's `_observe_managed_terminal`, once per job. A repeat after the
    /// set is cleared is harmless because admission is idempotent.
    fn observe(&self, record: &JobRecord) {
        if !record.terminal() {
            return;
        }
        let key = (record.sandbox_id.clone(), record.sandbox_generation, record.state.job_id.clone());
        {
            let mut seen = self.seen.lock().expect("not poisoned");
            if seen.contains(&key) {
                return;
            }
            if seen.len() >= TERMINAL_SEEN_ENTRIES {
                seen.clear();
            }
            seen.insert(key.clone());
        }
        let _ = self.sender.send(key);
    }
}

/// What one read pass found.
struct Pass {
    record: JobRecord,
    /// Logs: (offset, data, retained size, whether the log exists).
    chunk: Option<(u64, Vec<u8>, u64, bool)>,
}

enum PassError {
    Read(ReadError),
    /// Another job owns this generation (the supervisor's answer).
    NotFound,
    OffsetBeyond,
}

#[derive(Clone)]
enum ReadKind {
    Status { after: Option<String> },
    Logs { stream: &'static str, offset: u64, limit: u64 },
}

/// One pass: open the state directory, register the waiter first when asked
/// (so no change after the read is missed), then read.
fn read_pass(
    incarnation: &Registration,
    job_id: &str,
    kind: &ReadKind,
    watcher: Option<&Watcher>,
) -> (Result<Pass, PassError>, Option<Result<Waiter, WatchError>>) {
    let dir = match StateDir::open(incarnation.bundle.as_ref()) {
        Ok(dir) => dir,
        Err(error) => return (Err(PassError::Read(error)), None),
    };
    let waiter = watcher.map(|watcher| watcher.watch(dir.fd()));
    let pass = (|| {
        let record = dir.record(incarnation.sandbox_id(), incarnation.sandbox_generation as u64).map_err(PassError::Read)?;
        if record.state.job_id != job_id {
            return Err(PassError::NotFound);
        }
        let ReadKind::Logs { stream, offset, limit } = kind else { return Ok(Pass { record, chunk: None }) };
        let (record, chunk) = match dir.log(stream).map_err(PassError::Read)? {
            // The supervisor's answer for a log it never opened.
            None => (record, (*offset, Vec::new(), *offset, false)),
            Some(log) if *offset > log.size => return Err(PassError::OffsetBeyond),
            Some(log) => {
                let data = log.read(*offset, *limit).map_err(|error| PassError::Read(ReadError::Io(error)))?;
                (record.read_against(stream, log.size), (*offset, data, log.size, true))
            }
        };
        Ok(Pass { record, chunk: Some(chunk) })
    })();
    (pass, waiter)
}

fn pass_reply(pass: &Pass, stream: Option<&str>) -> Reply {
    let Some((offset, data, size, exists)) = &pass.chunk else { return Reply::new(200, json!({"job": pass.record.to_json()})) };
    let next = offset + data.len() as u64;
    let mut body = Map::new();
    body.insert("stream".into(), json!(stream.unwrap_or("stdout")));
    body.insert("offset".into(), json!(offset));
    body.insert("next_offset".into(), json!(next));
    body.insert("data".into(), json!(files::base64(data)));
    // The node's definition, which the gateway's cached chunks share.
    body.insert("eof".into(), json!(!exists || next >= *size));
    body.insert("job".into(), pass.record.to_json());
    Reply::new(200, Value::Object(body))
}

pub struct JobFront {
    node: Arc<dyn GuestNode>,
    admission: Arc<dyn AdmissionPort>,
    terminal: TerminalQueue,
    watcher: OnceLock<Option<Arc<Watcher>>>,
    token: Bytes,
    limits: JobLimits,
}

/// Run blocking work off the reactor.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    tokio::task::spawn_blocking(work).await.ok()
}

impl JobFront {
    pub fn with_admission(node: Arc<dyn GuestNode>, admission: Arc<dyn AdmissionPort>, token: &str, limits: JobLimits) -> Arc<JobFront> {
        Arc::new(JobFront {
            node,
            terminal: TerminalQueue::start(admission.clone()),
            admission,
            watcher: OnceLock::new(),
            token: Bytes::copy_from_slice(token.as_bytes()),
            limits,
        })
    }

    /// Held reads now (for tests and status).
    pub fn waiters(&self) -> usize {
        self.watcher.get().and_then(Option::as_ref).map_or(0, |watcher| watcher.waiters())
    }

    fn watcher(&self) -> Option<Arc<Watcher>> {
        self.watcher
            .get_or_init(|| match Watcher::new(self.limits.max_waiters) {
                Ok(watcher) => Some(Arc::new(watcher)),
                Err(error) => {
                    eprintln!("ucloud-noded: job reads answer without waiting (no inotify: {error})");
                    None
                }
            })
            .clone()
    }

    pub fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/v1/sandboxes/{sandbox_id}/jobs", post(Self::start))
            .route("/v1/sandboxes/{sandbox_id}/jobs/{job_id}", get(Self::status))
            .route("/v1/sandboxes/{sandbox_id}/jobs/{job_id}/logs/{stream}", get(Self::logs))
            .route("/v1/sandboxes/{sandbox_id}/jobs/{job_id}/signal", post(Self::signal))
            .route_layer(middleware::from_fn(require_fixed_body))
            .route_layer(middleware::from_fn_with_state(self.token.clone(), require_bearer))
            .with_state(self)
    }

    async fn lookup(&self, uri: &Uri, id: String, job: Option<&str>) -> HttpResult<Arc<Registration>> {
        if uri.path().contains('%') || !files::is_job_id(&id) || job.is_some_and(|job| !files::is_job_id(job)) {
            return Err(Reply::not_found());
        }
        self.node.resolve(id, Lookup::Job).await.map_err(|_| Reply::not_found())
    }

    /// `wait_ms`, clamped to 0..=max_wait; `Err` is the 400 for a malformed one.
    fn wait(&self, query: &str) -> HttpResult<Option<Duration>> {
        let Some(raw) = query_value(query, "wait_ms") else { return Ok(None) };
        let Some(ms) = query_int(raw) else { return Err(Reply::error(400, "wait_ms must be an integer")) };
        Ok(Some(Duration::from_millis(ms.max(0) as u64).min(self.limits.max_wait)))
    }

    async fn status(
        State(front): State<Arc<Self>>, Path((id, job)): Path<(String, String)>, uri: Uri,
    ) -> HttpResult {
        let target = front.lookup(&uri, id, Some(&job)).await?;
        let query = uri.query().unwrap_or("");
        let after = query_value(query, "after").map(str::to_string);
        Ok(front.read(target, &job, ReadKind::Status { after }, front.wait(query)?).await)
    }

    async fn logs(
        State(front): State<Arc<Self>>, Path((id, job, stream)): Path<(String, String, String)>, uri: Uri,
    ) -> HttpResult {
        let stream = match stream.as_str() {
            "stdout" => "stdout",
            "stderr" => "stderr",
            _ => return Err(Reply::not_found()),
        };
        let target = front.lookup(&uri, id, Some(&job)).await?;
        let query = uri.query().unwrap_or("");
        let parse = |key: &str, default| query_value(query, key).map_or(Some(default), query_int).ok_or_else(Reply::not_found);
        let offset = parse("offset", 0)?;
        let limit = parse("limit", files::MAX_LOG_READ_BYTES as i64)?;
        if offset < 0 {
            return Err(Reply::error(400, "managed process log offset cannot be negative"));
        }
        if !(1..=files::MAX_LOG_READ_BYTES as i64).contains(&limit) {
            return Err(Reply::error(400, format!("managed process log limit must be in [1, {}]", files::MAX_LOG_READ_BYTES)));
        }
        let kind = ReadKind::Logs { stream, offset: offset as u64, limit: limit as u64 };
        Ok(front.read(target, &job, kind, front.wait(query)?).await)
    }

    /// Answer at once without `wait`; with it, when the record's cursor
    /// differs from `after` (status), the stream has bytes past the offset
    /// (logs), the job is terminal, or the wait ends (the current answer).
    async fn read(&self, incarnation: Arc<Registration>, job_id: &str, kind: ReadKind, wait: Option<Duration>) -> Reply {
        let deadline = wait.map(|wait| tokio::time::Instant::now() + wait);
        let watcher = deadline.and_then(|_| self.watcher());
        let stream = match &kind {
            ReadKind::Logs { stream, .. } => Some(*stream),
            ReadKind::Status { .. } => None,
        };
        let mut waiter: Option<Waiter> = None;
        let mut last: Option<Pass> = None;
        let mut final_pass = false;
        loop {
            let register = (waiter.is_none() && !final_pass).then(|| watcher.clone()).flatten();
            let (inc, job, pass_kind) = (incarnation.clone(), job_id.to_string(), kind.clone());
            let Some((pass, registered)) = blocking(move || read_pass(&inc, &job, &pass_kind, register.as_deref())).await else {
                return read_unavailable("managed process read worker failed");
            };
            match registered {
                Some(Ok(registered)) => waiter = Some(registered),
                Some(Err(WatchError::Full)) => {
                    return Reply::retryable("node holds too many waiting job reads", "node_job_reads_busy");
                }
                Some(Err(WatchError::Io(error))) => eprintln!("ucloud-noded: job read answers without waiting: {error}"),
                None => {}
            }
            let pass = match pass {
                Ok(pass) => pass,
                Err(PassError::Read(ReadError::Missing)) => {
                    // Parked or deleted mid-wait: the last record read stands.
                    return match last {
                        Some(last) => pass_reply(&last, stream),
                        None => Reply::not_found(),
                    };
                }
                Err(PassError::Read(error)) => return read_error(error),
                Err(PassError::NotFound) => return Reply::error(409, "primary process not found"),
                Err(PassError::OffsetBeyond) => return Reply::error(409, "log offset exceeds retained data"),
            };
            self.terminal.observe(&pass.record);
            let changed = match &kind {
                ReadKind::Status { after } => after.as_deref() != Some(pass.record.cursor().as_str()),
                ReadKind::Logs { .. } => pass.chunk.as_ref().is_some_and(|chunk| !chunk.1.is_empty()),
            };
            let Some(deadline) = deadline else { return pass_reply(&pass, stream) };
            if changed || final_pass || pass.record.terminal() {
                return pass_reply(&pass, stream);
            }
            let Some(registered) = waiter.as_mut() else { return pass_reply(&pass, stream) };
            tokio::select! {
                change = registered.changed() => if change == Change::Gone {
                    return pass_reply(&pass, stream);
                },
                () = tokio::time::sleep_until(deadline) => final_pass = true,
            }
            last = Some(pass);
        }
    }

    async fn read_body(body: Body) -> HttpResult<Value> {
        let bytes = read_guest_body(body).await.map_err(|msg| Reply::error(400, msg))?;
        serde_json::from_slice(&bytes).map_err(|_| Reply::not_found())
    }

    async fn start(State(front): State<Arc<Self>>, Path(id): Path<String>, uri: Uri, body: Body) -> HttpResult {
        let target = front.lookup(&uri, id, None).await?;
        let raw = Self::read_body(body).await?;
        let spec = ManagedStart::from_value(&raw).map_err(|msg| Reply::error(400, msg))?;
        let reg = target.clone();
        let config = blocking(move || read_config(reg.bundle.as_ref())).await
            .and_then(|config| config.ok().flatten()).unwrap_or(Value::Null);
        let (uid, gid) = start::workload_credentials(&config).map_err(|msg| Reply::error(409, msg))?;
        let cwd = match spec.cwd {
            Some(_) => None,
            None => Some(start::default_cwd(&config).map_err(|msg| Reply::error(409, msg))?),
        };
        let payload = spec.control_payload(uid, gid, cwd).map_err(|msg| Reply::error(400, msg))?;
        let (request, digest) = start::launch_request(&payload);
        let owner = (target.sandbox_id().to_owned(), target.sandbox_generation as u64);

        // Commit the intent before dispatch. Bind a supervisor-assigned job
        // before reporting any terminal observation.
        let intent_job = front.admission.clone().launch(owner.clone(), spec.job_id, digest.clone()).await
            .map_err(|refusal| match refusal {
                Refusal::Busy(msg) | Refusal::Capacity(msg) => startup_busy(&msg),
                Refusal::PrimaryOwned(job) => primary_owned(job),
                _ => Reply::not_found(),
            })?;
        let record = front.control(target, request, true).await?;
        if intent_job.is_empty() {
            front.admission.clone().bind(owner, record.state.job_id.clone(), digest).await
                .map_err(|refusal| match refusal {
                    Refusal::PrimaryOwned(job) => primary_owned(job),
                    other => Reply::error(503, other.message()),
                })?;
        }
        front.terminal.observe(&record);
        Ok(Reply::new(201, json!({"job": record.to_json()})))
    }

    async fn signal(
        State(front): State<Arc<Self>>, Path((id, job)): Path<(String, String)>, uri: Uri, body: Body,
    ) -> HttpResult {
        let target = front.lookup(&uri, id, Some(&job)).await?;
        let Value::Object(raw) = Self::read_body(body).await? else {
            return Err(Reply::error(400, "signal payload must be a JSON object"));
        };
        let signal = match raw.get("signal") {
            Some(value) if start::truthy(value) => value.as_i64().ok_or_else(Reply::not_found)?,
            _ => 15,
        };
        if !(1..=64).contains(&signal) || signal == i64::from(libc::SIGKILL) || signal == i64::from(libc::SIGSTOP) {
            return Err(Reply::error(409, "signal is not supported"));
        }
        let payload = json!({"version": 1, "action": "signal", "job_id": job, "signal": signal});
        let record = front.control(target, crate::pyjson::dumps(&payload).into(), false).await?;
        front.terminal.observe(&record);
        Ok(Reply::new(200, json!({"job": record.to_json()})))
    }

    async fn control(&self, target: Arc<Registration>, request: Bytes, retry_not_ready: bool) -> HttpResult<JobRecord> {
        let deadline = Instant::now() + self.limits.control_deadline;
        loop {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(startup_busy("managed process control admission deadline exceeded"));
            }
            let guest_timeout_ms = (timeout.as_millis() as i64 - 100).clamp(1, 10_000) as u64;
            let helper = Helper::Control { request: request.clone(), guest_timeout_ms, timeout };
            let output = self.node.clone().run(target.clone(), helper).await.map_err(|failure| match failure {
                Failure::Access(_) => Reply::not_found(),
                Failure::TimedOut => Reply::error(503, "direct sandbox exec timed out"),
                Failure::OutputTooLarge => Reply::error(503, "managed process control response exceeds its limit"),
                Failure::Failed(msg) => Reply::error(503, msg),
            })?;
            let parsed = serde_json::from_slice::<Value>(&output.stdout);
            if output.exit_code == 0 {
                let raw = parsed.map_err(|_| Reply::error(409, "managed process returned invalid JSON"))?;
                if !raw.is_object() {
                    return Err(Reply::error(409, "managed process returned a non-object response"));
                }
                return JobRecord::from_control(&raw, target.sandbox_id(), target.sandbox_generation as u64)
                    .map_err(|problem| match problem {
                        ControlAnswerError::Conflict(msg) => Reply::error(409, msg),
                        ControlAnswerError::Invalid(msg) => Reply::error(400, msg),
                    });
            }
            let failed = parsed.ok().filter(Value::is_object);
            let disconnected = failed.as_ref().is_some_and(|v| v["error_code"] == "control_not_connected");
            // Only this helper answer proves no bytes reached the supervisor.
            if retry_not_ready && disconnected {
                let remaining = deadline.saturating_duration_since(Instant::now());
                tokio::time::sleep(remaining.min(Duration::from_millis(20))).await;
                continue;
            }
            let mut message = failed.as_ref().and_then(|v| v.get("error")).map(error_text).unwrap_or_default();
            if message.trim().is_empty() {
                message = String::from_utf8_lossy(&output.stderr).into_owned();
            }
            return Err(Reply::error(409, match message.trim() {
                "" if failed.is_some() && !disconnected => "managed process control request failed",
                "" => "managed process control exchange failed",
                msg => msg,
            }));
        }
    }
}

/// `str(value or "")` for a JSON error field.
fn error_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other if start::truthy(other) => other.to_string(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_values_and_supported_integers() {
        assert_eq!(query_value("offset=5&limit=&offset=7", "offset"), Some("5"));
        assert_eq!(query_value("offset=5&limit=", "limit"), Some(""));
        assert_eq!(query_value("x=1", "offset"), None);
        assert_eq!(query_int("12"), Some(12));
        assert_eq!(query_int("-3"), Some(-3));
        for raw in ["", "1.5", "%31", "+1", "1234567890123456789", "x"] {
            assert_eq!(query_int(raw), None, "{raw}");
        }
    }
}
