//! Environment, file and archive routes. Resolve ownership before buffering,
//! then submit one guest command against that exact registration.

use std::io::{Seek, Write};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Response, StatusCode};
use axum::routing::{get, put};
use axum::{Router, middleware};
use bytes::Bytes;
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Semaphore;

use crate::Body;
use crate::environment::describe_environment;
use crate::exec::access::{AccessError, Lookup};
use crate::exec::helper::{Failure, GuestNode, Helper, MAX_HELPER_OUTPUT, Output};
use crate::http_util::{HttpResult, Reply, full, json_response, require_bearer, require_fixed_body};
use crate::node_pipeline::NodePipeline;
use crate::registry::{Registration, validate_guest_path};
use crate::upload_archive::{
    ArchiveError, TRANSFER_CHUNK_BYTES, Upload, UploadSpool, archive_helper_unsupported, normalized_archive,
    plan_archive, sandbox_archive_extract_script, sandbox_file_write_script,
};

const GENERATION_HEADER: &str = "x-ucloud-sandbox-generation";
const CHANGED: &str = "file operation no longer owns direct sandbox generation";
const TOO_LARGE: &str = "request body exceeds maximum allowed size";
const INCOMPLETE: &str = "request body ended before Content-Length bytes were read";

fn unavailable(message: impl ToString) -> Reply {
    Reply::error(503, message)
}

fn archive_error(err: ArchiveError) -> Reply {
    match err {
        ArchiveError::Invalid(msg) => Reply::error(400, msg),
        ArchiveError::TooLarge(msg) => Reply::error(413, msg),
        ArchiveError::SpoolSpace(msg) => Reply::retryable(&msg, "node_startup_busy"),
        ArchiveError::Io(err) => unavailable(err),
    }
}

fn lookup_error(err: AccessError) -> Reply {
    match err {
        AccessError::Missing => Reply::error(404, "sandbox not found"),
        AccessError::Deferred(message, code) => Reply::retryable(message, code),
        AccessError::State(_) => unavailable("direct sandbox is not running"),
        _ => Reply::not_found(),
    }
}

fn helper_error(err: Failure, staged: bool) -> Reply {
    match err {
        Failure::Access(AccessError::Changed) => Reply::error(409, CHANGED),
        Failure::Access(_) if staged => Reply::retryable("direct sandbox is unavailable", "node_active_exec_deferred"),
        Failure::Access(_) => Reply::not_found(),
        Failure::OutputTooLarge => Reply::error(413, "direct sandbox exec exceeded its bounded output allowance"),
        Failure::Failed(msg) => unavailable(msg),
        Failure::TimedOut => unavailable("direct sandbox exec timed out"),
    }
}

#[derive(Deserialize)]
struct FilePath {
    path: String,
}

type PathQuery = Result<Query<FilePath>, QueryRejection>;

fn guest_path(id: &str, query: PathQuery) -> HttpResult<String> {
    if id.is_empty() || id.contains('/') {
        return Err(Reply::not_found());
    }
    query.ok().map(|Query(q)| q.path.trim().to_owned()).filter(|p| !p.is_empty())
        .ok_or_else(|| Reply::error(400, "path query parameter is required"))
}

fn content_length(headers: &HeaderMap, max_bytes: u64) -> HttpResult<u64> {
    let Some(raw) = headers.get(header::CONTENT_LENGTH) else { return Ok(0) };
    let size = raw.to_str().ok().and_then(|s| s.trim().parse().ok())
        .ok_or_else(|| Reply::error(400, "invalid Content-Length header"))?;
    if size > max_bytes {
        return Err(Reply::error(413, TOO_LARGE));
    }
    Ok(size)
}

fn static_helper(target: &Registration) -> bool {
    target.spec.managed_process() || target.spec.management_helper() == "static"
}

enum FileOperation {
    Read(u64),
    Write(u64),
    Extract(u64),
}

fn file_command(target: &Registration, path: &str, operation: FileOperation) -> Vec<String> {
    let (action, limit, script) = match operation {
        FileOperation::Read(limit) => ("read", limit, None),
        FileOperation::Write(size) => ("write", size.max(1), Some(sandbox_file_write_script())),
        FileOperation::Extract(size) => ("extract", size.max(1), Some(sandbox_archive_extract_script())),
    };
    if static_helper(target) {
        return vec!["/.ucloud-job-init".into(), "files".into(), action.into(), path.into(), limit.to_string()];
    }
    match script {
        None => vec!["/bin/cat".into(), "--".into(), path.into()],
        Some(script) => vec!["/bin/sh".into(), "-c".into(), script.into(), format!("ucloud-{action}"), path.into()],
    }
}

pub struct FilesFront {
    node: Arc<dyn GuestNode>,
    token: Bytes,
    spool: Arc<UploadSpool>,
    max_bytes: u64,
    read_slots: Semaphore,
    wait: Duration,
}

impl FilesFront {
    pub fn standalone(node: Arc<NodePipeline>, token: &str) -> Arc<Self> {
        let config = node.config();
        let secs = config.exec.admission_wait_seconds;
        let wait = Duration::try_from_secs_f64(secs).unwrap_or(Duration::from_secs(30));
        let spool = Arc::new(UploadSpool::new(config.state_root.join("upload-staging")));
        Self::with_node(node.clone(), token, spool, config.max_file_body_bytes, config.admission.max_concurrent_startups, wait)
    }

    pub fn with_node(
        node: Arc<dyn GuestNode>, token: &str, spool: Arc<UploadSpool>, max_bytes: u64, concurrency: usize, wait: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            node, token: Bytes::copy_from_slice(token.as_bytes()), spool, max_bytes, wait,
            read_slots: Semaphore::new(concurrency.max(1)),
        })
    }

    pub fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/v1/sandboxes/{sandbox_id}/environment", get(Self::environment))
            .route("/v1/sandboxes/{sandbox_id}/files", get(Self::download).put(Self::upload::<false>))
            .route("/v1/sandboxes/{sandbox_id}/archive", put(Self::upload::<true>))
            .route_layer(middleware::from_fn(require_fixed_body))
            .route_layer(middleware::from_fn_with_state(self.token.clone(), require_bearer))
            .with_state(self)
    }

    async fn environment(State(front): State<Arc<Self>>, Path(id): Path<String>) -> HttpResult<Response<Body>> {
        if id.is_empty() || id.contains('/') {
            return Err(Reply::not_found());
        }
        let target = front.node.resolve(id, Lookup::Environment).await.map_err(lookup_error)?;
        Ok(json_response(StatusCode::OK, json!({"environment": describe_environment(&target.spec)}), &[]))
    }

    async fn download(State(front): State<Arc<Self>>, Path(id): Path<String>, query: PathQuery) -> HttpResult<Response<Body>> {
        let path = guest_path(&id, query)?;
        validate_guest_path("sandbox file path", &path).map_err(|e| Reply::error(400, e))?;
        let target = front.node.resolve(id, Lookup::File).await.map_err(lookup_error)?;
        let argv = file_command(&target, &path, FileOperation::Read(front.max_bytes));
        let helper = Helper::File { argv, input: None, max_stdout: front.max_bytes as usize };
        let Ok(Ok(permit)) = tokio::time::timeout(front.wait, front.read_slots.acquire()).await else {
            return Err(Reply::retryable("node file read admission wait deadline exceeded", "node_startup_busy"));
        };
        let result = front.node.clone().run(target.clone(), helper).await;
        drop(permit);
        let output = result.map_err(|err| helper_error(err, false))?;
        if output.exit_code != 0 {
            return Err(unavailable(format!("sandbox file read failed with exit {}", output.exit_code)));
        }
        let mut response = Response::new(full(output.stdout));
        let headers = response.headers_mut();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
        for (name, value) in [("x-sandbox-id", target.sandbox_id()), ("x-sandbox-path", path.as_str())] {
            if let Ok(value) = HeaderValue::from_str(value) {
                headers.insert(name, value);
            }
        }
        Ok(response)
    }

    async fn upload<const ARCHIVE: bool>(
        State(front): State<Arc<Self>>, Path(id): Path<String>, headers: HeaderMap, query: PathQuery, body: Body,
    ) -> HttpResult<Response<Body>> {
        let path = guest_path(&id, query)?;
        let max_bytes = front.max_bytes;
        let size = content_length(&headers, max_bytes)?;
        let target = front.node.resolve(id, Lookup::File).await.map_err(lookup_error)?;
        if let Some(raw) = headers.get(GENERATION_HEADER) {
            let generation = raw.to_str().ok().and_then(|v| v.trim().parse::<i64>().ok())
                .ok_or_else(|| Reply::error(400, "invalid sandbox generation header"))?;
            if generation != target.sandbox_generation {
                return Err(Reply::error(409, CHANGED));
            }
        }

        let input = front.read_upload(body, size).await?;
        let staged = matches!(input, Upload::File(_));
        let label = if ARCHIVE { "sandbox archive directory" } else { "sandbox file path" };
        validate_guest_path(label, &path).map_err(|e| Reply::error(400, e))?;
        let mut reply = json!({"ok": true, "sandbox_id": target.sandbox_id(), "path": path, "size": size});
        let (argv, input) = if ARCHIVE {
            let spool = front.spool.clone();
            let (plan, normalized) = tokio::task::spawn_blocking(move || {
                let plan = plan_archive(input.source(), max_bytes)?;
                let normalized = normalized_archive(input.source(), &plan, Some(&spool), max_bytes)?;
                Ok::<_, ArchiveError>((plan, normalized))
            }).await.map_err(unavailable)?.map_err(archive_error)?;
            reply["files"] = json!(plan.files);
            reply["directories"] = json!(plan.directory_members);
            reply["bytes"] = json!(plan.total_bytes);
            let mut argv = file_command(&target, &path, FileOperation::Extract(plan.total_bytes));
            argv.extend(plan.empty_directories);
            (argv, normalized)
        } else {
            (file_command(&target, &path, FileOperation::Write(size)), input)
        };
        let helper = Helper::File { argv, input: Some(input), max_stdout: MAX_HELPER_OUTPUT };
        let output = front.node.clone().run(target.clone(), helper).await.map_err(|err| helper_error(err, staged))?;
        match output.exit_code {
            0 => Ok(json_response(StatusCode::OK, reply, &[])),
            _ if ARCHIVE => Err(extraction_error(&target, output)),
            code => Err(unavailable(format!("sandbox file write failed with exit {code}"))),
        }
    }

    async fn read_upload(&self, mut body: Body, size: u64) -> HttpResult<Upload> {
        let mut bytes = Vec::new();
        let mut staged = if size <= TRANSFER_CHUNK_BYTES as u64 {
            bytes.reserve_exact(size as usize);
            None
        } else {
            match self.spool.staging(size) {
                Ok(file) => Some(file),
                Err(err) => return Err(staging_error(body, err).await),
            }
        };
        let mut remaining = size;
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|_| Reply::error(400, INCOMPLETE))?;
            let Ok(data) = frame.into_data() else { continue };
            remaining = remaining.checked_sub(data.len() as u64)
                .ok_or_else(|| Reply::error(413, TOO_LARGE))?;
            if let Some(staged) = &mut staged {
                if let Err(err) = staged.file.write_all(&data) {
                    return Err(staging_error(body, err.into()).await);
                }
                staged.consume_reservation(data.len() as u64);
            } else {
                bytes.extend_from_slice(&data);
            }
        }
        if remaining != 0 {
            return Err(Reply::error(400, INCOMPLETE));
        }
        match staged {
            Some(mut staged) => {
                staged.file.rewind().map_err(unavailable)?;
                Ok(Upload::File(staged))
            }
            None => Ok(Upload::Bytes(bytes.into())),
        }
    }
}

async fn staging_error(mut body: Body, err: ArchiveError) -> Reply {
    if matches!(err, ArchiveError::SpoolSpace(_)) {
        while let Some(Ok(_)) = body.frame().await {}
    }
    archive_error(err)
}

fn extraction_error(target: &Registration, output: Output) -> Reply {
    if !static_helper(target) && archive_helper_unsupported(output.exit_code, &output.stderr) {
        return Reply::new(501, json!({
            "error": "this sandbox cannot extract archives; upload files one by one",
            "error_code": "archive_upload_unsupported",
            "retryable": false,
        }));
    }
    let text = String::from_utf8_lossy(&output.stderr);
    let trimmed = text.trim();
    let start = trimmed.char_indices().rev().nth(299).map_or(0, |(index, _)| index);
    unavailable(format!("sandbox archive extraction failed with exit {}: {}", output.exit_code, &trimmed[start..]))
}
