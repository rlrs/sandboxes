//! Remaining sandbox lifecycle HTTP routes in standalone `ucloud-noded` (Wave B5):
//!
//! - `GET  /v1/sandboxes/{id}/ssh`
//! - `POST /v1/sandboxes/{id}/park`
//! - `POST /v1/sandboxes/{id}/wake`
//! - `POST /v1/sandboxes/{id}/snapshot/publish`
//! - `POST /v1/sandboxes/{id}/publish-parked`
//! - `POST /v1/sandboxes/{id}/evict-published`
//! - `POST /v1/sandboxes/{id}/commit-export`
//! - `POST /v1/sandboxes/{id}/migration/{prepare,activate,finalize,abort,abort-import}`
//! - `POST /v1/migrations/import`

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use serde_json::{Value, json};

use crate::Body;
use crate::commit_export::CommitRefused;
use crate::exec_front::Outcome;
use crate::registry::is_operation_id;

const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const SUPPORTED_MIGRATION_SCHEMAS: &[&str] = &["storage-native-migration-v1", "storage-native-split-migration-v1"];

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[derive(Debug)]
pub enum LifecycleError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    NodeEpochMismatch { expected: String, current: String },
    Busy(String),
    ParkDeferred { message: String, retry_after_secs: u64 },
    SnapshotPublicationPending(String),
    RestoreBusy { message: String, sandbox: Option<Value> },
    CommitRefused(CommitRefused),
    Unavailable { message: String, lifecycle_state: Option<String>, sandbox: Option<Value> },
}

pub trait LifecycleNode: Send + Sync {
    /// Current worker boot epoch (`None` in unit fakes that do not model boot epochs).
    fn node_epoch(&self) -> Option<String> {
        None
    }
    fn ssh(&self, sandbox_id: &str) -> BoxFuture<Result<Value, LifecycleError>>;
    fn park(&self, sandbox_id: &str, operation_id: &str, background: bool) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>>;
    fn wake(&self, sandbox_id: &str, generation: i64, operation_id: &str) -> BoxFuture<Result<Value, LifecycleError>>;
    fn request_snapshot_publication(&self, sandbox_id: &str, generation: i64) -> BoxFuture<Result<Value, LifecycleError>>;
    fn publish_parked(&self, sandbox_id: &str, generation: i64, create_operation_id: &str, spec_hash: &str) -> BoxFuture<Result<Value, LifecycleError>>;
    fn evict_published(&self, sandbox_id: &str, generation: i64, digest: &str) -> BoxFuture<Result<(), LifecycleError>>;
    fn commit_export(&self, sandbox_id: &str, raw: Value) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>>;
    fn prepare_migration(&self, sandbox_id: &str, migration_id: &str, format: &str) -> BoxFuture<Result<Value, LifecycleError>>;
    fn import_migration(&self, raw: Value) -> BoxFuture<Result<Value, LifecycleError>>;
    fn complete_migration(&self, sandbox_id: &str, action: &str, migration_id: &str, snapshot_sha256: &str) -> BoxFuture<Result<Value, LifecycleError>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LifecycleRoute {
    Ssh(String),
    Park(String),
    Wake(String),
    SnapshotPublish(String),
    PublishParked(String),
    EvictPublished(String),
    CommitExport(String),
    MigrationPrepare(String),
    MigrationAction { sandbox_id: String, action: &'static str },
    MigrationImport,
}

fn parse_route(method: &Method, path: &str) -> Option<LifecycleRoute> {
    if method == Method::POST && path == "/v1/migrations/import" {
        return Some(LifecycleRoute::MigrationImport);
    }
    let rest = path.strip_prefix("/v1/sandboxes/")?;
    let (id, suffix) = rest.split_once('/')?;
    if id.is_empty() || id.contains('%') {
        return None;
    }
    let sid = id.to_string();
    match (method, suffix) {
        (&Method::GET, "ssh") => Some(LifecycleRoute::Ssh(sid)),
        (&Method::POST, "park") => Some(LifecycleRoute::Park(sid)),
        (&Method::POST, "wake") => Some(LifecycleRoute::Wake(sid)),
        (&Method::POST, "snapshot/publish") => Some(LifecycleRoute::SnapshotPublish(sid)),
        (&Method::POST, "publish-parked") => Some(LifecycleRoute::PublishParked(sid)),
        (&Method::POST, "evict-published") => Some(LifecycleRoute::EvictPublished(sid)),
        (&Method::POST, "commit-export") => Some(LifecycleRoute::CommitExport(sid)),
        (&Method::POST, "migration/prepare") => Some(LifecycleRoute::MigrationPrepare(sid)),
        (&Method::POST, "migration/activate") => Some(LifecycleRoute::MigrationAction { sandbox_id: sid, action: "activate" }),
        (&Method::POST, "migration/finalize") => Some(LifecycleRoute::MigrationAction { sandbox_id: sid, action: "finalize" }),
        (&Method::POST, "migration/abort") => Some(LifecycleRoute::MigrationAction { sandbox_id: sid, action: "abort" }),
        (&Method::POST, "migration/abort-import") => Some(LifecycleRoute::MigrationAction { sandbox_id: sid, action: "abort-import" }),
        _ => None,
    }
}

pub struct LifecycleFront {
    node: Arc<dyn LifecycleNode>,
    token: Bytes,
}

impl LifecycleFront {
    pub fn new(node: Arc<dyn LifecycleNode>, token: &str) -> Arc<Self> {
        Arc::new(LifecycleFront {
            node,
            token: Bytes::copy_from_slice(token.as_bytes()),
        })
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
        parse_route(request.method(), request.uri().path()).is_some() && self.authorized(request)
    }

    fn check_expected_node_epoch<B>(&self, request: &Request<B>) -> Result<(), LifecycleError> {
        let Some(expected) = request
            .headers()
            .get("x-ucloud-expected-node-epoch")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Ok(());
        };
        if let Some(current) = self.node.node_epoch() {
            if !current.is_empty() && expected != current {
                return Err(LifecycleError::NodeEpochMismatch {
                    expected: expected.to_string(),
                    current,
                });
            }
        }
        Ok(())
    }

    pub async fn handle(&self, request: Request<Body>) -> Outcome {
        let Some(route) = parse_route(request.method(), request.uri().path()) else {
            return Outcome::Forward(request);
        };
        if let Err(err) = self.check_expected_node_epoch(&request) {
            return Outcome::Response(error_response(err));
        }
        let result = match route {
            LifecycleRoute::Ssh(sid) => self.node.ssh(&sid).await.map(|v| (StatusCode::OK, v)),
            LifecycleRoute::Park(sid) => self.handle_park(&sid, request).await,
            LifecycleRoute::Wake(sid) => self.handle_wake(&sid, request).await,
            LifecycleRoute::SnapshotPublish(sid) => self.handle_snapshot_publish(&sid, request).await,
            LifecycleRoute::PublishParked(sid) => self.handle_publish_parked(&sid, request).await,
            LifecycleRoute::EvictPublished(sid) => self.handle_evict_published(&sid, request).await,
            LifecycleRoute::CommitExport(sid) => match read_json(request).await {
                Ok(raw) => self.node.commit_export(&sid, raw).await,
                Err(e) => Err(e),
            },
            LifecycleRoute::MigrationPrepare(sid) => self.handle_migration_prepare(&sid, request).await,
            LifecycleRoute::MigrationImport => match read_json(request).await {
                Ok(raw) => self.node.import_migration(raw).await.map(|v| (StatusCode::CREATED, v)),
                Err(e) => Err(e),
            },
            LifecycleRoute::MigrationAction { sandbox_id, action } => {
                self.handle_migration_action(&sandbox_id, action, request).await
            }
        };
        Outcome::Response(match result {
            Ok((status, payload)) => json_response(status, payload, &[]),
            Err(err) => error_response(err),
        })
    }

    async fn handle_park(&self, sid: &str, req: Request<Body>) -> Result<(StatusCode, Value), LifecycleError> {
        let raw = read_json(req).await?;
        let obj = raw.as_object().ok_or_else(|| LifecycleError::BadRequest("park payload must be a JSON object".into()))?;
        let op = obj
            .get("operation_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && is_operation_id(s))
            .ok_or_else(|| LifecycleError::BadRequest("operation_id must be a nonempty string".into()))?;
        let background = match obj.get("background") {
            None => false,
            Some(v) => v.as_bool().ok_or_else(|| LifecycleError::BadRequest("background must be a boolean".into()))?,
        };
        self.node.park(sid, op, background).await
    }

    async fn handle_wake(&self, sid: &str, req: Request<Body>) -> Result<(StatusCode, Value), LifecycleError> {
        let raw = read_json(req).await?;
        let obj = raw.as_object().ok_or_else(|| LifecycleError::BadRequest("wake payload must be a JSON object".into()))?;
        let generation = obj
            .get("generation")
            .and_then(Value::as_i64)
            .filter(|&g| g >= 1)
            .ok_or_else(|| LifecycleError::BadRequest("generation must be a positive integer".into()))?;
        let op = obj
            .get("operation_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && is_operation_id(s))
            .ok_or_else(|| LifecycleError::BadRequest("operation_id must be a nonempty string".into()))?;
        self.node.wake(sid, generation, op).await.map(|v| (StatusCode::OK, v))
    }

    async fn handle_snapshot_publish(&self, sid: &str, req: Request<Body>) -> Result<(StatusCode, Value), LifecycleError> {
        let raw = read_json(req).await?;
        let obj = raw.as_object().ok_or_else(|| LifecycleError::BadRequest("publication requires a generation".into()))?;
        let generation = obj
            .get("generation")
            .and_then(Value::as_i64)
            .filter(|&g| g >= 1)
            .ok_or_else(|| LifecycleError::BadRequest("publication generation must be a positive integer".into()))?;
        self.node.request_snapshot_publication(sid, generation).await.map(|v| (StatusCode::ACCEPTED, v))
    }

    async fn handle_publish_parked(&self, sid: &str, req: Request<Body>) -> Result<(StatusCode, Value), LifecycleError> {
        let raw = read_json(req).await?;
        let obj = raw.as_object().ok_or_else(|| LifecycleError::BadRequest("parked publication payload must be a JSON object".into()))?;
        if obj.len() != 3 {
            return Err(LifecycleError::BadRequest("parked publication payload has an invalid schema".into()));
        }
        let generation = obj.get("generation").and_then(Value::as_i64).filter(|&g| g >= 1)
            .ok_or_else(|| LifecycleError::BadRequest("generation must be an integer".into()))?;
        let create_op = obj.get("create_operation_id").and_then(Value::as_str)
            .ok_or_else(|| LifecycleError::BadRequest("create_operation_id must be a string".into()))?;
        let spec_hash = obj.get("spec_hash").and_then(Value::as_str)
            .ok_or_else(|| LifecycleError::BadRequest("spec_hash must be a string".into()))?;
        self.node.publish_parked(sid, generation, create_op, spec_hash).await.map(|v| (StatusCode::OK, v))
    }

    async fn handle_evict_published(&self, sid: &str, req: Request<Body>) -> Result<(StatusCode, Value), LifecycleError> {
        let raw = read_json(req).await?;
        let obj = raw.as_object().ok_or_else(|| LifecycleError::BadRequest("published eviction payload must be a JSON object".into()))?;
        if obj.len() != 2 {
            return Err(LifecycleError::BadRequest("published eviction payload has an invalid schema".into()));
        }
        let generation = obj.get("generation").and_then(Value::as_i64).filter(|&g| g >= 1)
            .ok_or_else(|| LifecycleError::BadRequest("generation must be an integer".into()))?;
        let digest = obj.get("snapshot_manifest_digest").and_then(Value::as_str)
            .ok_or_else(|| LifecycleError::BadRequest("snapshot_manifest_digest must be a string".into()))?;
        self.node.evict_published(sid, generation, digest).await?;
        Ok((StatusCode::OK, json!({"ok": true})))
    }

    async fn handle_migration_prepare(&self, sid: &str, req: Request<Body>) -> Result<(StatusCode, Value), LifecycleError> {
        let raw = read_json(req).await?;
        let obj = raw.as_object().ok_or_else(|| LifecycleError::BadRequest("migration payload must be a JSON object".into()))?;
        let migration_id = obj.get("migration_id").and_then(Value::as_str).map(str::trim).unwrap_or("");
        let format = obj.get("format").and_then(Value::as_str).map(str::trim).unwrap_or("");
        if !SUPPORTED_MIGRATION_SCHEMAS.contains(&format) {
            return Err(LifecycleError::BadRequest("unsupported migration storage schema".into()));
        }
        self.node.prepare_migration(sid, migration_id, format).await.map(|v| (StatusCode::OK, v))
    }

    async fn handle_migration_action(&self, sid: &str, action: &str, req: Request<Body>) -> Result<(StatusCode, Value), LifecycleError> {
        let raw = read_json(req).await?;
        let obj = raw.as_object().ok_or_else(|| LifecycleError::BadRequest("migration payload must be a JSON object".into()))?;
        let migration_id = obj.get("migration_id").and_then(Value::as_str).map(str::trim).unwrap_or("");
        let sha256 = obj.get("snapshot_sha256").and_then(Value::as_str).map(str::trim).unwrap_or("");
        self.node.complete_migration(sid, action, migration_id, sha256).await.map(|v| (StatusCode::OK, v))
    }
}

async fn read_json(request: Request<Body>) -> Result<Value, LifecycleError> {
    let bytes = Limited::new(request.into_body(), MAX_BODY_BYTES)
        .collect()
        .await
        .map_err(|_| LifecycleError::BadRequest("invalid request body".into()))?
        .to_bytes();
    if bytes.is_empty() {
        return Err(LifecycleError::BadRequest("empty request body".into()));
    }
    serde_json::from_slice(&bytes).map_err(|e| LifecycleError::BadRequest(format!("invalid JSON: {e}")))
}

fn error_response(err: LifecycleError) -> Response<Body> {
    match err {
        LifecycleError::BadRequest(msg) => json_response(StatusCode::BAD_REQUEST, json!({"error": msg}), &[]),
        LifecycleError::NotFound(msg) => json_response(StatusCode::NOT_FOUND, json!({"error": msg}), &[]),
        LifecycleError::Conflict(msg) => json_response(StatusCode::CONFLICT, json!({"error": msg}), &[]),
        LifecycleError::NodeEpochMismatch { expected, current } => json_response(
            StatusCode::CONFLICT,
            json!({
                "error": format!("node_epoch mismatch: expected {expected}, current {current}"),
                "error_code": "node_epoch_mismatch",
                "node_epoch": current,
                "retryable": true,
            }),
            &[("X-UCloud-Sandbox-Retryable", "true")],
        ),
        LifecycleError::Busy(msg) => json_response(StatusCode::CONFLICT, json!({"error": msg, "retryable": true}), &[]),
        LifecycleError::ParkDeferred { message, retry_after_secs } => {
            let ra = retry_after_secs.to_string();
            json_response(
                StatusCode::CONFLICT,
                json!({
                    "error": message,
                    "error_code": "park_deferred",
                    "retryable": true,
                    "retry_after_seconds": retry_after_secs,
                }),
                &[("Retry-After", &ra)],
            )
        }
        LifecycleError::SnapshotPublicationPending(msg) => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({
                "error": msg,
                "error_code": "snapshot_publication_pending",
                "lifecycle_state": "parked",
                "retryable": true,
            }),
            &[("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
        ),
        LifecycleError::RestoreBusy { message, sandbox } => {
            let mut body = json!({
                "error": message,
                "error_code": "node_restore_busy",
                "retryable": true,
                "lifecycle_state": "parked",
            });
            if let Some(sb) = sandbox {
                body["sandbox"] = sb;
            }
            json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                body,
                &[("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
            )
        }
        LifecycleError::CommitRefused(refused) => {
            let hdrs: &[(&str, &str)] = if refused.retryable { &[("Retry-After", "1")] } else { &[] };
            json_response(refused.status, refused.payload(), hdrs)
        }
        LifecycleError::Unavailable { message, lifecycle_state, sandbox } => {
            let mut body = json!({"error": message});
            if let Some(state) = lifecycle_state {
                body["lifecycle_state"] = Value::String(state);
            }
            if let Some(sb) = sandbox {
                body["sandbox"] = sb;
            }
            json_response(StatusCode::SERVICE_UNAVAILABLE, body, &[])
        }
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && left.iter().zip(right).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
}

fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into()).map_err(|never| match never {}).boxed()
}

fn json_response(status: StatusCode, payload: Value, extra_headers: &[(&str, &str)]) -> Response<Body> {
    let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(full(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    for (name, value) in extra_headers {
        if let (Ok(name), Ok(value)) = (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(value)) {
            headers.insert(name, value);
        }
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    struct BootFencedFakeNode {
        epoch: String,
    }

    impl LifecycleNode for BootFencedFakeNode {
        fn node_epoch(&self) -> Option<String> {
            Some(self.epoch.clone())
        }
        fn ssh(&self, _: &str) -> BoxFuture<Result<Value, LifecycleError>> {
            Box::pin(async { Ok(json!({"ok": true})) })
        }
        fn park(&self, _: &str, _: &str, _: bool) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>> {
            Box::pin(async { Ok((StatusCode::OK, json!({"ok": true}))) })
        }
        fn wake(&self, _: &str, _: i64, _: &str) -> BoxFuture<Result<Value, LifecycleError>> {
            Box::pin(async { Ok(json!({"ok": true})) })
        }
        fn request_snapshot_publication(&self, _: &str, _: i64) -> BoxFuture<Result<Value, LifecycleError>> {
            Box::pin(async { Ok(json!({"ok": true})) })
        }
        fn publish_parked(&self, _: &str, _: i64, _: &str, _: &str) -> BoxFuture<Result<Value, LifecycleError>> {
            Box::pin(async { Ok(json!({"ok": true})) })
        }
        fn evict_published(&self, _: &str, _: i64, _: &str) -> BoxFuture<Result<(), LifecycleError>> {
            Box::pin(async { Ok(()) })
        }
        fn commit_export(&self, _: &str, _: Value) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>> {
            Box::pin(async { Ok((StatusCode::OK, json!({"ok": true}))) })
        }
        fn prepare_migration(&self, _: &str, _: &str, _: &str) -> BoxFuture<Result<Value, LifecycleError>> {
            Box::pin(async { Ok(json!({"ok": true})) })
        }
        fn import_migration(&self, _: Value) -> BoxFuture<Result<Value, LifecycleError>> {
            Box::pin(async { Ok(json!({"ok": true})) })
        }
        fn complete_migration(&self, _: &str, _: &str, _: &str, _: &str) -> BoxFuture<Result<Value, LifecycleError>> {
            Box::pin(async { Ok(json!({"ok": true})) })
        }
    }

    #[tokio::test]
    async fn expected_node_epoch_header_rejects_stale_boot_and_accepts_matching_or_omitted() {
        let front = LifecycleFront::new(
            Arc::new(BootFencedFakeNode { epoch: "boot-2".into() }),
            "secret",
        );

        let make_wake = |expected: Option<&str>| {
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri("/v1/sandboxes/sbx-1/wake")
                .header(header::AUTHORIZATION, "Bearer secret");
            if let Some(ep) = expected {
                builder = builder.header("X-UCloud-Expected-Node-Epoch", ep);
            }
            builder
                .body(full(br#"{"generation":1,"operation_id":"wake-op-1"}"#.to_vec()))
                .unwrap()
        };

        // Mismatched boot epoch -> 409 Conflict with node_epoch_mismatch before executing wake!
        let Outcome::Response(resp) = front.handle(make_wake(Some("boot-1"))).await else {
            panic!("expected response");
        };
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let body: Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["error_code"], "node_epoch_mismatch");
        assert_eq!(body["node_epoch"], "boot-2");
        assert_eq!(body["retryable"], true);

        // Matching boot epoch -> 200 OK
        let Outcome::Response(resp) = front.handle(make_wake(Some("boot-2"))).await else {
            panic!("expected response");
        };
        assert_eq!(resp.status(), StatusCode::OK);

        // Omitted header (rolling upgrade from older gateway) -> 200 OK
        let Outcome::Response(resp) = front.handle(make_wake(None)).await else {
            panic!("expected response");
        };
        assert_eq!(resp.status(), StatusCode::OK);
    }
}
