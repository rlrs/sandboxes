//! Sandbox inspection and deletion routes in the daemon (Wave B2):
//!
//! - `GET    /v1/sandboxes` (all non-deleting sandboxes)
//! - `GET    /v1/sandboxes?sandbox_id=<id>` (single-sandbox snapshot)
//! - `DELETE /v1/sandboxes/{id}` (fenced generation-checked deletion)
//!
//! While the Python agent still owns parked-snapshot publication caches and
//! legacy (non-`--rust-admission`) admission ledgers, parked records, expired
//! TTL lists, `?sandbox_id=<id>` recovery confirms (whose `activity_epoch`
//! shares Python's heartbeat clock), and non-`--rust-admission` deletes
//! cleanly forward to the agent.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Response, StatusCode};
use axum::routing::delete;
use axum::{Router, middleware};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::Body;
use crate::http_util::{has_bearer_headers, json_response, not_found, require_bearer, unauthorized};
use crate::node_pipeline::{DeleteError, NodePipeline};
use crate::registry::{Phase, is_operation_id};
use crate::sandbox_record::{is_expired_at, now_utc_ns, sandbox_record_json};

const SANDBOX_GENERATION_HEADER: &str = "x-ucloud-sandbox-generation";
const SANDBOX_OPERATION_ID_HEADER: &str = "x-ucloud-sandbox-operation-id";

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[derive(Debug)]
pub enum ListOutcome {
    Sandboxes(Vec<Value>),
    Single { sandboxes: Vec<Value>, node_epoch: String, activity_epoch: i64 },
    Forward(&'static str),
}

#[derive(Debug)]
pub enum DeleteOutcome {
    Deleted(Option<Value>),
    Conflict(String),
    Busy(String),
    Invalid(String),
    Failed(String),
    Forward(&'static str),
}

pub trait ControlNode: Send + Sync {
    fn ready(&self) -> bool;
    fn list_sandboxes(&self) -> BoxFuture<ListOutcome>;
    fn get_sandbox(&self, sandbox_id: &str) -> BoxFuture<ListOutcome>;
    fn delete_sandbox(&self, sandbox_id: &str, generation: i64) -> BoxFuture<DeleteOutcome>;
}

#[derive(Clone)]
struct StandaloneControl {
    heartbeat: Arc<crate::heartbeat::HeartbeatFront>,
    lifecycle: Arc<crate::node_lifecycle::NodeLifecycle>,
}

pub struct NodeControl {
    node: Arc<NodePipeline>,
    standalone: StandaloneControl,
}

impl NodeControl {
    pub fn standalone(
        node: Arc<NodePipeline>,
        heartbeat: Arc<crate::heartbeat::HeartbeatFront>,
        lifecycle: Arc<crate::node_lifecycle::NodeLifecycle>,
    ) -> Self {
        NodeControl {
            node,
            standalone: StandaloneControl { heartbeat, lifecycle },
        }
    }
}

fn registration_state(node: &NodePipeline, reg: &crate::registry::Registration) -> String {
    if reg.phase != Phase::Owned {
        return reg.phase.as_str().to_string();
    }
    match node.warden().journal().load(reg.sandbox_id(), reg.sandbox_generation as u64) {
        Ok(Some(record)) => record
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("unavailable")
            .to_string(),
        _ => "unavailable".to_string(),
    }
}

impl ControlNode for NodeControl {
    fn ready(&self) -> bool {
        true
    }

    fn list_sandboxes(&self) -> BoxFuture<ListOutcome> {
        let node = self.node.clone();
        let standalone = self.standalone.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let Ok(snapshot) = node.registry().snapshot() else {
                    return ListOutcome::Forward("registry unreadable");
                };
                let now = now_utc_ns();
                let mut active: Vec<_> = snapshot
                    .records
                    .iter()
                    .filter(|reg| reg.phase != Phase::Deleting)
                    .collect();
                active.sort_by(|a, b| a.sandbox_id().cmp(b.sandbox_id()));
                let mut out = Vec::with_capacity(active.len());
                for reg in active {
                    if is_expired_at(reg, now) {
                        continue;
                    }
                    let state = registration_state(&node, reg);
                    let mut record = sandbox_record_json(reg, &state);
                    if let Some(dedicated) = node
                        .dedicated_pool()
                        .and_then(|pool| pool.allocation_json(reg.sandbox_id(), reg.sandbox_generation as u64))
                    {
                        if let Some(obj) = record.as_object_mut() {
                            obj.insert("dedicated".into(), dedicated);
                        }
                    }
                    if state == "parked" {
                        if let Some(mp) = crate::node_lifecycle::load_parked_managed_process(std::path::Path::new(&reg.bundle)) {
                            if let Some(obj) = record.as_object_mut() {
                                obj.insert("managed_process".into(), mp);
                            }
                        }
                        if let Some(pub_snap) = standalone.lifecycle.published_snapshot(reg.sandbox_id(), reg.sandbox_generation) {
                            if let Some(obj) = record.as_object_mut() {
                                obj.insert("published_snapshot".into(), pub_snap);
                            }
                        }
                    }
                    out.push(record);
                }
                ListOutcome::Sandboxes(out)
            })
            .await
            .unwrap_or(ListOutcome::Forward("list worker failed"))
        })
    }

    fn get_sandbox(&self, sandbox_id: &str) -> BoxFuture<ListOutcome> {
        let st = self.standalone.clone();
        let node = self.node.clone();
        let id = sandbox_id.to_string();
        Box::pin(async move {
            let node_epoch = st.heartbeat.config().node_epoch.clone();
            let activity_epoch = st.heartbeat.advance_activity_epoch();
            let sandboxes = tokio::task::spawn_blocking(move || {
                let Ok(Some(reg)) = node.registry().get(&id) else {
                    return Vec::new();
                };
                if reg.phase == Phase::Deleting {
                    return Vec::new();
                }
                let state = registration_state(&node, &reg);
                let mut record = sandbox_record_json(&reg, &state);
                if let Some(dedicated) = node
                    .dedicated_pool()
                    .and_then(|pool| pool.allocation_json(reg.sandbox_id(), reg.sandbox_generation as u64))
                {
                    if let Some(obj) = record.as_object_mut() {
                        obj.insert("dedicated".into(), dedicated);
                    }
                }
                if state == "parked" {
                    if let Some(mp) = crate::node_lifecycle::load_parked_managed_process(std::path::Path::new(&reg.bundle)) {
                        if let Some(obj) = record.as_object_mut() {
                            obj.insert("managed_process".into(), mp);
                        }
                    }
                    if let Some(pub_snap) = st.lifecycle.published_snapshot(reg.sandbox_id(), reg.sandbox_generation) {
                        if let Some(obj) = record.as_object_mut() {
                            obj.insert("published_snapshot".into(), pub_snap);
                        }
                    }
                }
                vec![record]
            })
            .await
            .unwrap_or_default();
            ListOutcome::Single {
                sandboxes,
                node_epoch,
                activity_epoch,
            }
        })
    }

    fn delete_sandbox(&self, sandbox_id: &str, generation: i64) -> BoxFuture<DeleteOutcome> {
        let node = self.node.clone();
        let standalone = self.standalone.clone();
        let id = sandbox_id.to_string();
        Box::pin(async move {
            match node.delete_sandbox(&id, generation).await {
                Ok(deleted) => {
                    standalone.heartbeat.advance_activity_epoch();
                    DeleteOutcome::Deleted(deleted)
                }
                Err(DeleteError::Conflict(msg)) => DeleteOutcome::Conflict(msg),
                Err(DeleteError::Busy(msg)) => DeleteOutcome::Busy(msg),
                Err(DeleteError::Invalid(msg)) => DeleteOutcome::Invalid(msg),
                Err(DeleteError::Failed(msg)) => DeleteOutcome::Failed(msg),
            }
        })
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct SandboxListQuery {
    pub sandbox_id: Option<String>,
}

fn parse_delete_headers(headers: &HeaderMap) -> Result<(i64, String), String> {
    let Some(gen_raw) = headers.get(SANDBOX_GENERATION_HEADER) else {
        return Err(
            "X-UCloud-Sandbox-Generation and X-UCloud-Sandbox-Operation-Id must be supplied together".into(),
        );
    };
    let Some(op_raw) = headers.get(SANDBOX_OPERATION_ID_HEADER) else {
        return Err(
            "X-UCloud-Sandbox-Generation and X-UCloud-Sandbox-Operation-Id must be supplied together".into(),
        );
    };
    let gen_str = gen_raw
        .to_str()
        .map_err(|_| "X-UCloud-Sandbox-Generation must be an integer".to_string())?;
    let generation: i64 = gen_str
        .trim()
        .parse()
        .map_err(|_| "X-UCloud-Sandbox-Generation must be an integer".to_string())?;
    if generation < 1 {
        return Err("X-UCloud-Sandbox-Generation must be positive".into());
    }
    let op_str = op_raw
        .to_str()
        .map_err(|_| "X-UCloud-Sandbox-Operation-Id cannot be empty".to_string())?
        .trim();
    if op_str.is_empty() {
        return Err("X-UCloud-Sandbox-Operation-Id cannot be empty".into());
    }
    if !is_operation_id(op_str) {
        return Err("delete operation id is invalid".into());
    }
    Ok((generation, op_str.to_string()))
}

pub struct ControlFront {
    node: Arc<dyn ControlNode>,
    token: Bytes,
}

impl ControlFront {
    pub fn standalone(
        node: Arc<NodePipeline>,
        heartbeat: Arc<crate::heartbeat::HeartbeatFront>,
        lifecycle: Arc<crate::node_lifecycle::NodeLifecycle>,
        token: &str,
    ) -> Arc<Self> {
        Self::with_node(Arc::new(NodeControl::standalone(node, heartbeat, lifecycle)), token)
    }

    pub fn with_node(node: Arc<dyn ControlNode>, token: &str) -> Arc<Self> {
        Arc::new(ControlFront {
            node,
            token: Bytes::copy_from_slice(token.as_bytes()),
        })
    }

    /// Registers `DELETE /v1/sandboxes/` and `DELETE /v1/sandboxes/{sandbox_id}`.
    /// `GET /v1/sandboxes` is combined with `CreateFront`'s `POST /v1/sandboxes`
    /// in `Fronts::router` so both share one Axum path entry.
    pub fn delete_router(self: Arc<Self>) -> Router {
        let token = self.token.clone();
        Router::new()
            .route(
                "/v1/sandboxes/",
                delete(|State(front): State<Arc<Self>>, headers: HeaderMap| async move {
                    front.handle_delete(String::new(), headers).await
                }),
            )
            .route(
                "/v1/sandboxes/{sandbox_id}",
                delete(
                    |State(front): State<Arc<Self>>, Path(sandbox_id): Path<String>, headers: HeaderMap| async move {
                        front.handle_delete(sandbox_id, headers).await
                    },
                ),
            )
            .route_layer(middleware::from_fn_with_state(token, require_bearer))
            .with_state(self)
    }

    pub async fn handle_list(
        &self,
        headers: HeaderMap,
        query: Result<Query<SandboxListQuery>, QueryRejection>,
    ) -> Response<Body> {
        if !has_bearer_headers(&headers, &self.token) {
            return unauthorized();
        }
        if !self.node.ready() {
            return not_found();
        }
        let sandbox_id = query
            .ok()
            .and_then(|Query(q)| q.sandbox_id)
            .filter(|id| !id.is_empty());
        let outcome = match sandbox_id {
            Some(id) => self.node.get_sandbox(&id).await,
            None => self.node.list_sandboxes().await,
        };
        match outcome {
            ListOutcome::Sandboxes(sandboxes) => json_response(StatusCode::OK, json!({"sandboxes": sandboxes}), &[]),
            ListOutcome::Single {
                sandboxes,
                node_epoch,
                activity_epoch,
            } => json_response(
                StatusCode::OK,
                json!({
                    "sandboxes": sandboxes,
                    "node_epoch": node_epoch,
                    "activity_epoch": activity_epoch,
                }),
                &[],
            ),
            ListOutcome::Forward(_) => not_found(),
        }
    }

    async fn handle_delete(&self, sandbox_id: String, headers: HeaderMap) -> Response<Body> {
        if !self.node.ready() {
            return not_found();
        }
        if sandbox_id.is_empty() {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "sandbox id is required"}),
                &[],
            );
        }
        let (generation, _op_id) = match parse_delete_headers(&headers) {
            Ok(pair) => pair,
            Err(msg) => {
                return json_response(StatusCode::BAD_REQUEST, json!({"error": msg}), &[]);
            }
        };
        match self.node.delete_sandbox(&sandbox_id, generation).await {
            DeleteOutcome::Deleted(record) => json_response(StatusCode::OK, json!({"deleted": record}), &[]),
            DeleteOutcome::Conflict(msg) => json_response(StatusCode::CONFLICT, json!({"error": msg}), &[]),
            DeleteOutcome::Busy(msg) => json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": msg, "error_code": "memory_publication_draining", "retryable": true}),
                &[("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
            ),
            DeleteOutcome::Invalid(msg) => json_response(StatusCode::BAD_REQUEST, json!({"error": msg}), &[]),
            DeleteOutcome::Failed(msg) => json_response(StatusCode::SERVICE_UNAVAILABLE, json!({"error": msg}), &[]),
            DeleteOutcome::Forward(_) => not_found(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::HeaderValue;

    #[test]
    fn parses_delete_headers() {
        let mut hdrs = HeaderMap::new();
        assert!(parse_delete_headers(&hdrs).is_err());
        hdrs.insert(SANDBOX_GENERATION_HEADER, HeaderValue::from_static("2"));
        hdrs.insert(SANDBOX_OPERATION_ID_HEADER, HeaderValue::from_static("op-del-1"));
        assert_eq!(parse_delete_headers(&hdrs).unwrap(), (2, "op-del-1".into()));

        hdrs.insert(SANDBOX_GENERATION_HEADER, HeaderValue::from_static("0"));
        assert!(parse_delete_headers(&hdrs).is_err());
    }
}
