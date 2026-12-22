//! Streaming exec routes. The session manager takes ownership of both
//! locks so cancellation of the HTTP request cannot shorten their lifetime.

use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Path, State};
use axum::http::header::{self, HeaderMap};
use axum::http::{Request, Response, Uri};
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Router, middleware};
use bytes::Bytes;

use crate::Body;
use crate::exec::access::{AccessError, Entry};
use crate::exec::{ExecError, ExecLimits, ExecManager, ExecRequest, Reply, StartTimings, runsc_exec_argv};
use crate::http_util::{HttpResult, read_guest_body, require_bearer, require_fixed_body};
use crate::node_pipeline::NodePipeline;

const SESSION_PREFIX_HEADER: &str = "x-ucloud-exec-session-prefix";

pub struct ExecFront {
    node: Arc<NodePipeline>,
    manager: Arc<ExecManager>,
    token: Bytes,
}

fn is_octet_stream(headers: &HeaderMap) -> bool {
    headers.get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("application/octet-stream"))
}

fn access_error(err: AccessError) -> Reply {
    match err {
        AccessError::Missing => Reply::error(404, "sandbox not found"),
        AccessError::Phase(phase) => Reply::error(503, format!("direct sandbox is in phase {}", phase.as_str())),
        AccessError::State(state) => Reply::error(
            if state == "parked" { 409 } else { 503 }, format!("direct sandbox is in state {state}"),
        ),
        AccessError::Deferred(message, code) => Reply::retryable(message, code),
        AccessError::Changed | AccessError::Unavailable => Reply::not_found(),
    }
}

impl ExecFront {
    pub fn standalone(node: Arc<NodePipeline>, token: &str, limits: ExecLimits) -> Arc<Self> {
        Arc::new(Self { node, manager: ExecManager::new(limits), token: Bytes::copy_from_slice(token.as_bytes()) })
    }

    pub fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/v1/exec/{sid}", get(Self::get))
            .route("/v1/exec/{sid}/events", get(Self::events))
            .route("/v1/exec/{sid}/close-stdin", post(Self::close_stdin))
            .route("/v1/exec/{sid}/stdin", post(Self::stdin))
            .route("/v1/exec/{sid}/signal", post(Self::signal))
            .route_layer(middleware::from_fn_with_state(self.clone(), Self::require_session))
            .route("/v1/sandboxes/{sandbox_id}/exec", post(Self::start))
            .route_layer(middleware::from_fn(require_fixed_body))
            .route_layer(middleware::from_fn_with_state(self.token.clone(), require_bearer))
            .with_state(self)
    }

    async fn require_session(
        State(front): State<Arc<Self>>, Path(id): Path<String>, request: Request<Body>, next: Next,
    ) -> Response<Body> {
        if !front.manager.owns(&id) {
            return ExecError::NotFound("exec session not found".into()).reply().into_response();
        }
        next.run(request).await
    }

    async fn get(State(front): State<Arc<Self>>, Path(id): Path<String>) -> Reply {
        front.manager.get(&id)
    }

    async fn events(State(front): State<Arc<Self>>, Path(id): Path<String>, uri: Uri) -> Reply {
        front.manager.events(&id, uri.query().unwrap_or("")).await
    }

    async fn close_stdin(State(front): State<Arc<Self>>, Path(id): Path<String>) -> Reply {
        front.manager.close_stdin(&id).await
    }

    async fn stdin(
        State(front): State<Arc<Self>>, Path(id): Path<String>, uri: Uri, headers: HeaderMap, body: Body,
    ) -> HttpResult {
        let bytes = read_guest_body(body).await.map_err(|_| Reply::not_found())?;
        if is_octet_stream(&headers) {
            let eof = crate::exec::query_bool(uri.query().unwrap_or(""), "eof");
            Ok(front.manager.stdin_raw(&id, &bytes, eof).await)
        } else {
            Ok(front.manager.stdin(&id, &bytes).await)
        }
    }

    async fn signal(State(front): State<Arc<Self>>, Path(id): Path<String>, body: Body) -> HttpResult {
        let bytes = read_guest_body(body).await.map_err(|_| Reply::not_found())?;
        Ok(front.manager.signal(&id, &bytes).await)
    }

    async fn start(
        State(front): State<Arc<Self>>, Path(id): Path<String>, uri: Uri, headers: HeaderMap, body: Body,
    ) -> HttpResult {
        let node = &front.node;
        let config = &node.config().exec;
        if uri.path().contains('%') || id.contains('/') || config.sessions.max_sessions == 0 || config.sessions.max_events_per_session == 0 {
            return Err(Reply::not_found());
        }
        let mut timings = StartTimings::now();
        let bytes = read_guest_body(body).await.map_err(|msg| Reply::error(400, msg))?;
        let prefix = headers.get(SESSION_PREFIX_HEADER).and_then(|v| v.to_str().ok());
        let exec = ExecRequest::parse(&id, &bytes, uri.query().unwrap_or(""), prefix).map_err(|err| err.reply())?;
        exec.check_direct().map_err(|err| err.reply())?;
        if exec.tty {
            return Err(Reply::error(400, "interactive tty exec is not supported"));
        }

        let started = Instant::now();
        let target = node.owned(&id).map_err(access_error)?;
        node.check_drain().map_err(access_error)?;
        timings.record("registry_ms", started.elapsed());
        let (lease, lock) = node.enter(target.clone(), Entry::Session(&mut timings)).await.map_err(access_error)?;
        let argv = runsc_exec_argv(
            &config.runsc.to_string_lossy(), &config.runtime_root.to_string_lossy(), &target.container_id, &exec,
        );
        timings.manager.insert("daemon".into(), true.into());
        front.manager.start(exec, argv, lease, lock, timings).await.map_err(|err| err.reply())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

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
