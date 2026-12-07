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
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use serde_json::{Value, json};

use crate::Body;
use crate::exec_front::Outcome;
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
    node: Arc<OnceLock<Arc<NodePipeline>>>,
    standalone: Option<StandaloneControl>,
}

impl NodeControl {
    pub fn new(node: Arc<OnceLock<Arc<NodePipeline>>>) -> Self {
        NodeControl { node, standalone: None }
    }

    pub fn standalone(
        node: Arc<OnceLock<Arc<NodePipeline>>>,
        heartbeat: Arc<crate::heartbeat::HeartbeatFront>,
        lifecycle: Arc<crate::node_lifecycle::NodeLifecycle>,
    ) -> Self {
        NodeControl {
            node,
            standalone: Some(StandaloneControl { heartbeat, lifecycle }),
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
        self.node.get().is_some()
    }

    fn list_sandboxes(&self) -> BoxFuture<ListOutcome> {
        let cell = self.node.clone();
        let standalone = self.standalone.clone();
        Box::pin(async move {
            let Some(node) = cell.get().cloned() else {
                return ListOutcome::Forward("node not ready");
            };
            let is_standalone = standalone.is_some();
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
                        if !is_standalone {
                            // Let Python run its non-blocking expired cleanup loop until standalone.
                            return ListOutcome::Forward("expired sandbox needs cleanup");
                        }
                        continue;
                    }
                    let state = registration_state(&node, reg);
                    if state == "parked" && !is_standalone {
                        // Parked records attach Python's cached published snapshot in proxy mode.
                        return ListOutcome::Forward("parked sandbox snapshot cache");
                    }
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
                        if let Some(st) = &standalone {
                            if let Some(pub_snap) = st.lifecycle.published_snapshot(reg.sandbox_id(), reg.sandbox_generation) {
                                if let Some(obj) = record.as_object_mut() {
                                    obj.insert("published_snapshot".into(), pub_snap);
                                }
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
        let Some(st) = self.standalone.clone() else {
            return Box::pin(async { ListOutcome::Forward("recovery confirmation uses heartbeat clock") });
        };
        let cell = self.node.clone();
        let id = sandbox_id.to_string();
        Box::pin(async move {
            let Some(node) = cell.get().cloned() else {
                return ListOutcome::Forward("node not ready");
            };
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
        let cell = self.node.clone();
        let standalone = self.standalone.clone();
        let id = sandbox_id.to_string();
        Box::pin(async move {
            let Some(node) = cell.get().cloned() else {
                return DeleteOutcome::Forward("node not ready");
            };
            // In proxy mode only intercept DELETE live when noded owns the admission ledger.
            if standalone.is_none() && node.admission().is_none() {
                return DeleteOutcome::Forward("python owns admission ledger");
            }
            if standalone.is_none() {
                let check_node = node.clone();
                let check_id = id.clone();
                let preflight = tokio::task::spawn_blocking(move || {
                    let reg = check_node.registry().get(&check_id).ok().flatten();
                    match reg {
                        None => Ok(None),
                        Some(reg) => {
                            if reg.sandbox_generation != generation {
                                return Err("delete generation does not own direct sandbox");
                            }
                            let state = registration_state(&check_node, &reg);
                            if state == "parked" {
                                return Ok(Some(true));
                            }
                            Ok(Some(false))
                        }
                    }
                })
                .await;
                match preflight {
                    Ok(Err(msg)) => return DeleteOutcome::Conflict(msg.into()),
                    Ok(Ok(Some(true))) => return DeleteOutcome::Forward("parked sandbox publication"),
                    Err(_) => return DeleteOutcome::Forward("preflight worker failed"),
                    Ok(Ok(None)) | Ok(Ok(Some(false))) => {}
                }
            }
            let res = match node.delete_sandbox(&id, generation).await {
                Ok(deleted) => {
                    if let Some(st) = &standalone {
                        st.heartbeat.advance_activity_epoch();
                    }
                    DeleteOutcome::Deleted(deleted)
                }
                Err(DeleteError::Conflict(msg)) => DeleteOutcome::Conflict(msg),
                Err(DeleteError::Busy(msg)) => DeleteOutcome::Busy(msg),
                Err(DeleteError::Invalid(msg)) => DeleteOutcome::Invalid(msg),
                Err(DeleteError::Failed(msg)) => DeleteOutcome::Failed(msg),
            };
            res
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ControlRoute {
    List,
    Delete(String),
}

fn percent_decode(raw: &str, plus_as_space: bool) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' if plus_as_space => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hi = hex_val(bytes[i + 1])?;
                let lo = hex_val(bytes[i + 2])?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b'%' => return None,
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn parse_route(method: &Method, path: &str) -> Option<ControlRoute> {
    match method {
        &Method::GET if path == "/v1/sandboxes" => Some(ControlRoute::List),
        &Method::DELETE if path.starts_with("/v1/sandboxes/") => {
            let raw_id = path.strip_prefix("/v1/sandboxes/")?;
            if raw_id.contains('/') {
                return None;
            }
            let id = percent_decode(raw_id, false)?;
            Some(ControlRoute::Delete(id))
        }
        _ => None,
    }
}

fn sandbox_id_query(query: &str) -> Option<String> {
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if percent_decode(k, true).as_deref() == Some("sandbox_id") {
            let decoded = percent_decode(v, true)?;
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
    }
    None
}

fn parse_delete_headers(headers: &hyper::HeaderMap) -> Result<(i64, String), String> {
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

pub struct ControlFront {
    node: Arc<dyn ControlNode>,
    token: Bytes,
}

impl ControlFront {
    pub fn new(node: Arc<OnceLock<Arc<NodePipeline>>>, token: &str) -> Arc<Self> {
        Self::with_node(Arc::new(NodeControl::new(node)), token)
    }

    pub fn standalone(
        node: Arc<OnceLock<Arc<NodePipeline>>>,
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

    fn authorized<B>(&self, request: &Request<B>) -> bool {
        let supplied = request
            .headers()
            .get(header::AUTHORIZATION)
            .map(|v| v.as_bytes())
            .and_then(|v| v.strip_prefix(b"Bearer "));
        supplied.is_some_and(|supplied| !supplied.is_empty() && constant_time_eq(supplied, &self.token))
    }

    pub fn intercepts<B>(&self, request: &Request<B>) -> bool {
        if parse_route(request.method(), request.uri().path()).is_none() {
            return false;
        }
        if !self.authorized(request) {
            return false;
        }
        self.node.ready()
    }

    pub async fn handle(&self, request: Request<Body>) -> Outcome {
        let Some(route) = parse_route(request.method(), request.uri().path()) else {
            return Outcome::Forward(request);
        };
        match route {
            ControlRoute::List => {
                let outcome = match sandbox_id_query(request.uri().query().unwrap_or("")) {
                    Some(id) => self.node.get_sandbox(&id).await,
                    None => self.node.list_sandboxes().await,
                };
                match outcome {
                    ListOutcome::Sandboxes(sandboxes) => {
                        Outcome::Response(json_response(StatusCode::OK, json!({"sandboxes": sandboxes}), &[]))
                    }
                    ListOutcome::Single {
                        sandboxes,
                        node_epoch,
                        activity_epoch,
                    } => Outcome::Response(json_response(
                        StatusCode::OK,
                        json!({
                            "sandboxes": sandboxes,
                            "node_epoch": node_epoch,
                            "activity_epoch": activity_epoch,
                        }),
                        &[],
                    )),
                    ListOutcome::Forward(_) => Outcome::Forward(request),
                }
            }
            ControlRoute::Delete(sandbox_id) => {
                if sandbox_id.is_empty() {
                    return Outcome::Response(json_response(
                        StatusCode::BAD_REQUEST,
                        json!({"error": "sandbox id is required"}),
                        &[],
                    ));
                }
                let (generation, _op_id) = match parse_delete_headers(request.headers()) {
                    Ok(pair) => pair,
                    Err(msg) => {
                        return Outcome::Response(json_response(StatusCode::BAD_REQUEST, json!({"error": msg}), &[]));
                    }
                };
                match self.node.delete_sandbox(&sandbox_id, generation).await {
                    DeleteOutcome::Deleted(record) => {
                        Outcome::Response(json_response(StatusCode::OK, json!({"deleted": record}), &[]))
                    }
                    DeleteOutcome::Conflict(msg) => {
                        Outcome::Response(json_response(StatusCode::CONFLICT, json!({"error": msg}), &[]))
                    }
                    DeleteOutcome::Busy(msg) => Outcome::Response(json_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error": msg, "error_code": "memory_publication_draining", "retryable": true}),
                        &[("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
                    )),
                    DeleteOutcome::Invalid(msg) => {
                        Outcome::Response(json_response(StatusCode::BAD_REQUEST, json!({"error": msg}), &[]))
                    }
                    DeleteOutcome::Failed(msg) => {
                        Outcome::Response(json_response(StatusCode::SERVICE_UNAVAILABLE, json!({"error": msg}), &[]))
                    }
                    DeleteOutcome::Forward(_) => Outcome::Forward(request),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_control_routes_and_delete_headers() {
        assert_eq!(parse_route(&Method::GET, "/v1/sandboxes"), Some(ControlRoute::List));
        assert_eq!(parse_route(&Method::DELETE, "/v1/sandboxes/sb-1"), Some(ControlRoute::Delete("sb-1".into())));
        assert_eq!(parse_route(&Method::DELETE, "/v1/sandboxes/"), Some(ControlRoute::Delete(String::new())));
        assert_eq!(parse_route(&Method::DELETE, "/v1/sandboxes/sb-1/extra"), None);
        assert_eq!(parse_route(&Method::POST, "/v1/sandboxes"), None);
        assert_eq!(sandbox_id_query("sandbox_id=sb-1"), Some("sb-1".into()));
        assert_eq!(sandbox_id_query(""), None);

        let mut hdrs = hyper::HeaderMap::new();
        assert!(parse_delete_headers(&hdrs).is_err());
        hdrs.insert(SANDBOX_GENERATION_HEADER, HeaderValue::from_static("2"));
        hdrs.insert(SANDBOX_OPERATION_ID_HEADER, HeaderValue::from_static("op-del-1"));
        assert_eq!(parse_delete_headers(&hdrs).unwrap(), (2, "op-del-1".into()));

        hdrs.insert(SANDBOX_GENERATION_HEADER, HeaderValue::from_static("0"));
        assert!(parse_delete_headers(&hdrs).is_err());
    }
}
