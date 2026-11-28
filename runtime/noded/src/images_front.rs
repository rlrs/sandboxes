//! Worker image routes in `ucloud-noded` (Wave B3):
//!
//! - `GET  /v1/images`
//! - `POST /v1/images/pull`
//!
//! Tracks pulled immutable environment records in a local durable catalog,
//! enforces bounded concurrent pulls with queue timing, and respects node drain
//! admission.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use crate::Body;
use crate::exec_front::Outcome;
use crate::image::{EnvironmentResolver, ImageError, ImageStore, manifest_digest_from_image_ref};
use crate::sandbox_record::{format_utc_timestamp, now_utc_ns};

const MAX_BODY_BYTES: usize = 1024 * 1024;

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImageRecord {
    pub id: String,
    pub tag: String,
    pub source: String,
    pub state: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub pushed: bool,
    #[serde(default)]
    pub manifest_digest: String,
}

impl ImageRecord {
    pub fn to_dict(&self) -> Value {
        json!({
            "id": self.id,
            "tag": self.tag,
            "source": self.source,
            "state": self.state,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "labels": self.labels,
            "pushed": self.pushed,
            "manifest_digest": self.manifest_digest,
            "available_to_sandboxes": self.pushed || self.source == "registry",
        })
    }
}

/// Port of `sandboxes/images.py::image_id_from_tag`.
pub fn image_id_from_tag(tag: &str) -> String {
    let hex: String = Sha256::digest(tag.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();
    format!("img-{}", &hex[..12])
}

/// Durable local image catalog backing `GET /v1/images` and `cached_images` in heartbeats.
pub struct ImageCatalog {
    path: PathBuf,
    records: Mutex<BTreeMap<String, ImageRecord>>,
}

impl ImageCatalog {
    pub fn open(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let records = load_catalog(&path).unwrap_or_default();
        ImageCatalog { path, records: Mutex::new(records) }
    }

    pub fn list(&self) -> Vec<ImageRecord> {
        self.records.lock().expect("not poisoned").values().cloned().collect()
    }

    pub fn cached_refs(&self) -> Vec<String> {
        let mut refs = Vec::new();
        for rec in self.records.lock().expect("not poisoned").values() {
            if rec.state == "available" {
                refs.push(rec.tag.clone());
            }
        }
        refs.sort();
        refs.dedup();
        refs
    }

    pub fn upsert(&self, record: ImageRecord) -> std::io::Result<()> {
        let mut guard = self.records.lock().expect("not poisoned");
        guard.insert(record.id.clone(), record);
        let serialized = serde_json::to_vec_pretty(&json!({"images": guard.values().collect::<Vec<_>>()}))
            .map_err(std::io::Error::other)?;
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        crate::fsutil::atomic_write(&self.path, &serialized)?;
        Ok(())
    }
}

fn load_catalog(path: &Path) -> Option<BTreeMap<String, ImageRecord>> {
    let bytes = std::fs::read(path).ok()?;
    let parsed: Value = serde_json::from_slice(&bytes).ok()?;
    let list = parsed.get("images")?.as_array()?;
    let mut map = BTreeMap::new();
    for item in list {
        if let Ok(rec) = serde_json::from_value::<ImageRecord>(item.clone()) {
            map.insert(rec.id.clone(), rec);
        }
    }
    Some(map)
}

#[derive(Clone, Debug, Default)]
pub struct PullMetrics {
    pub active_operations: usize,
    pub waiting_operations: usize,
    pub max_concurrent_operations: usize,
}

#[derive(Debug)]
pub enum PullError {
    AdmissionClosed(String),
    Invalid(String),
    Failed(String),
}

pub trait ImagePuller: Send + Sync {
    fn admission_open(&self) -> bool;
    fn pull(&self, image: &str, environment_root: Option<&str>) -> BoxFuture<Result<(), PullError>>;
}

/// Real production image puller backed by `ImageStore` + `EnvironmentResolver`.
pub struct EnvironmentPuller {
    store: Arc<ImageStore>,
    resolver: EnvironmentResolver,
    admission_open: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl EnvironmentPuller {
    pub fn new(
        store: Arc<ImageStore>,
        resolver: EnvironmentResolver,
        admission_open: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        EnvironmentPuller { store, resolver, admission_open }
    }
}

impl ImagePuller for EnvironmentPuller {
    fn admission_open(&self) -> bool {
        (self.admission_open)()
    }

    fn pull(&self, image: &str, environment_root: Option<&str>) -> BoxFuture<Result<(), PullError>> {
        let store = self.store.clone();
        let resolver = self.resolver.clone();
        let image = image.to_string();
        let root = environment_root.map(str::to_string);
        Box::pin(async move {
            match store.materialize(&resolver, &image, root.as_deref()).await {
                Ok(_) => Ok(()),
                Err(ImageError::Invalid(msg)) => Err(PullError::Invalid(msg)),
                Err(err) => Err(PullError::Failed(err.to_string())),
            }
        })
    }
}

pub struct ImagesFront {
    catalog: Arc<ImageCatalog>,
    puller: Arc<dyn ImagePuller>,
    token: Bytes,
    slots: Arc<Semaphore>,
    max_concurrent: usize,
    active: Arc<AtomicUsize>,
    waiting: Arc<AtomicUsize>,
}

impl ImagesFront {
    pub fn new(
        catalog: Arc<ImageCatalog>,
        puller: Arc<dyn ImagePuller>,
        token: &str,
        max_concurrent_pulls: usize,
    ) -> Arc<Self> {
        let max = max_concurrent_pulls.max(1);
        Arc::new(ImagesFront {
            catalog,
            puller,
            token: Bytes::copy_from_slice(token.as_bytes()),
            slots: Arc::new(Semaphore::new(max)),
            max_concurrent: max,
            active: Arc::new(AtomicUsize::new(0)),
            waiting: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn catalog(&self) -> &Arc<ImageCatalog> {
        &self.catalog
    }

    pub fn pull_metrics(&self) -> PullMetrics {
        PullMetrics {
            active_operations: self.active.load(Ordering::Relaxed),
            waiting_operations: self.waiting.load(Ordering::Relaxed),
            max_concurrent_operations: self.max_concurrent,
        }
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
        let matched = matches!(
            (request.method(), request.uri().path()),
            (&Method::GET, "/v1/images") | (&Method::POST, "/v1/images/pull")
        );
        matched && self.authorized(request)
    }

    pub async fn handle(&self, request: Request<Body>) -> Outcome {
        match (request.method(), request.uri().path()) {
            (&Method::GET, "/v1/images") => {
                let images: Vec<Value> = self.catalog.list().iter().map(ImageRecord::to_dict).collect();
                Outcome::Response(json_response(StatusCode::OK, json!({"images": images}), &[]))
            }
            (&Method::POST, "/v1/images/pull") => self.handle_pull(request).await,
            _ => Outcome::Forward(request),
        }
    }

    async fn handle_pull(&self, request: Request<Body>) -> Outcome {
        let started = Instant::now();
        let bytes = match Limited::new(request.into_body(), MAX_BODY_BYTES).collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                return Outcome::Response(json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error": "invalid image pull request body"}),
                    &[],
                ));
            }
        };
        let raw: Value = match serde_json::from_slice::<Value>(&bytes) {
            Ok(v) if v.is_object() => v,
            _ => {
                return Outcome::Response(json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error": "image pull payload must be a JSON object"}),
                    &[],
                ));
            }
        };
        let image = raw.get("image").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if image.is_empty() {
            return Outcome::Response(json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": "image is required"}),
                &[],
            ));
        }
        let image_id = raw
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| image_id_from_tag(&image));
        let environment_root = raw
            .get("environment_root")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        if !self.puller.admission_open() {
            return Outcome::Response(json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({
                    "error": "direct node admission is closed",
                    "error_code": "node_admission_closed",
                    "retryable": true,
                }),
                &[("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
            ));
        }

        let wait_started = Instant::now();
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let permit = self.slots.clone().acquire_owned().await.expect("semaphore never closed");
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        self.active.fetch_add(1, Ordering::Relaxed);
        let pull_queue_ms = wait_started.elapsed().as_millis() as u64;

        let pull_started = Instant::now();
        let pull_result = self.puller.pull(&image, environment_root.as_deref()).await;
        let docker_pull_ms = pull_started.elapsed().as_millis() as u64;
        self.active.fetch_sub(1, Ordering::Relaxed);
        drop(permit);

        match pull_result {
            Ok(()) => {
                let now = format_utc_timestamp(now_utc_ns());
                let record = ImageRecord {
                    id: image_id,
                    tag: image.clone(),
                    source: "registry".into(),
                    state: "available".into(),
                    created_at: now.clone(),
                    updated_at: now,
                    labels: BTreeMap::new(),
                    pushed: true,
                    manifest_digest: manifest_digest_from_image_ref(&image).unwrap_or_default(),
                };
                if let Err(err) = self.catalog.upsert(record.clone()) {
                    return Outcome::Response(json_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({
                            "error": err.to_string(),
                            "error_code": "image_pull_failed",
                            "retryable": true,
                        }),
                        &[],
                    ));
                }
                Outcome::Response(json_response(
                    StatusCode::CREATED,
                    json!({
                        "image": record.to_dict(),
                        "command": ["immutable-environment", "resolve", image],
                        "exit_code": 0,
                        "timings": {
                            "pull_queue_ms": pull_queue_ms,
                            "docker_pull_ms": docker_pull_ms,
                        },
                    }),
                    &[],
                ))
            }
            Err(PullError::AdmissionClosed(msg)) => Outcome::Response(json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": msg, "error_code": "node_admission_closed", "retryable": true}),
                &[("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
            )),
            Err(PullError::Invalid(msg)) => Outcome::Response(json_response(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": msg,
                    "timings": {
                        "total_ms": started.elapsed().as_millis() as u64,
                        "failed_phase": "environment_resolve",
                    },
                }),
                &[],
            )),
            Err(PullError::Failed(msg)) => Outcome::Response(json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({
                    "error": msg,
                    "error_code": "image_pull_failed",
                    "retryable": true,
                    "timings": {
                        "total_ms": started.elapsed().as_millis() as u64,
                        "pull_queue_ms": pull_queue_ms,
                        "failed_phase": "environment_resolve",
                    },
                }),
                &[],
            )),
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
