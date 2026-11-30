//! Wave B5 integration tests: lifecycle HTTP routes, CommitExports idempotency
//! & registry upload, and the full HibernationJournal state machine.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header::{self, HeaderValue};
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::{TcpListener, TcpStream};

use ucloud_noded::commit_export::{CommitExports, ExportHook};
use ucloud_noded::journal::JournalStore;
use ucloud_noded::lifecycle_front::{BoxFuture, LifecycleError, LifecycleFront, LifecycleNode};
use ucloud_noded::registry_client::RegistryHttpClient;
use ucloud_noded::{Body, Config, Fronts, serve_with};

const TOKEN: &str = "lifecycle-secret";

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "noded-lifecycle-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

struct FakeLifecycle {
    calls: Mutex<Vec<String>>,
    commits: Arc<CommitExports>,
}

impl LifecycleNode for FakeLifecycle {
    fn ssh(&self, sandbox_id: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push(format!("ssh:{sandbox_id}"));
        Box::pin(async { Err(LifecycleError::Conflict("direct runsc sandboxes do not expose ssh access".into())) })
    }

    fn park(&self, sandbox_id: &str, operation_id: &str, background: bool) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>> {
        self.calls.lock().unwrap().push(format!("park:{sandbox_id}:{operation_id}:{background}"));
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            Ok((StatusCode::OK, json!({"sandbox": {"sandbox_id": sid, "lifecycle_state": "parked"}})))
        })
    }

    fn wake(&self, sandbox_id: &str, generation: i64, operation_id: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push(format!("wake:{sandbox_id}:{generation}:{operation_id}"));
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            Ok(json!({"sandbox": {"sandbox_id": sid, "generation": generation, "lifecycle_state": "running"}}))
        })
    }

    fn request_snapshot_publication(&self, sandbox_id: &str, generation: i64) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push(format!("pub:{sandbox_id}:{generation}"));
        Box::pin(async move { Ok(json!({"accepted": true, "generation": generation})) })
    }

    fn publish_parked(&self, sandbox_id: &str, generation: i64, create_op: &str, spec_hash: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push(format!("publish_parked:{sandbox_id}:{generation}:{create_op}:{spec_hash}"));
        Box::pin(async move { Ok(json!({"snapshot_manifest_digest": "sha256:abc"})) })
    }

    fn evict_published(&self, sandbox_id: &str, generation: i64, digest: &str) -> BoxFuture<Result<(), LifecycleError>> {
        self.calls.lock().unwrap().push(format!("evict:{sandbox_id}:{generation}:{digest}"));
        Box::pin(async { Ok(()) })
    }

    fn commit_export(&self, sandbox_id: &str, raw: Value) -> BoxFuture<Result<(StatusCode, Value), LifecycleError>> {
        let commits = self.commits.clone();
        let sid = sandbox_id.to_string();
        Box::pin(async move {
            let exporter: ExportHook = Arc::new(|_sb, _gen, path, _resume| {
                let data = b"fake-upper-tar-layer-bytes";
                std::fs::write(path, data).unwrap();
                Ok((false, vec!["img:v1".into()], data.len() as u64))
            });
            commits.request(&sid, &raw, exporter).map_err(LifecycleError::CommitRefused)
        })
    }

    fn prepare_migration(&self, sandbox_id: &str, migration_id: &str, format: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push(format!("mig_prepare:{sandbox_id}:{migration_id}:{format}"));
        Box::pin(async move { Ok(json!({"prepared": true})) })
    }

    fn import_migration(&self, raw: Value) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push("mig_import".into());
        Box::pin(async move { Ok(json!({"imported": raw["sandbox_id"]})) })
    }

    fn complete_migration(&self, sandbox_id: &str, action: &str, migration_id: &str, sha: &str) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push(format!("mig_{action}:{sandbox_id}:{migration_id}:{sha}"));
        Box::pin(async move { Ok(json!({"ok": true})) })
    }
}

async fn start_mock_registry() -> (SocketAddr, Arc<Mutex<HashMap<String, Vec<u8>>>>) {
    let blobs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let blobs_srv = blobs.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { break };
            let blobs = blobs_srv.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let blobs = blobs.clone();
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let query = req.uri().query().unwrap_or("").to_string();
                        if method == Method::POST && path.ends_with("/blobs/uploads/") {
                            let mut resp = Response::new(Full::new(Bytes::new()).map_err(|n| match n {}).boxed());
                            *resp.status_mut() = StatusCode::ACCEPTED;
                            resp.headers_mut().insert(
                                header::LOCATION,
                                HeaderValue::from_str(&format!("{path}upload-1")).unwrap(),
                            );
                            return Ok::<Response<Body>, hyper::Error>(resp);
                        }
                        if method == Method::PUT && path.contains("/blobs/uploads/") {
                            let digest = query.strip_prefix("digest=").unwrap_or("").to_string();
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            blobs.lock().unwrap().insert(digest, body.to_vec());
                            let mut resp = Response::new(Full::new(Bytes::new()).map_err(|n| match n {}).boxed());
                            *resp.status_mut() = StatusCode::CREATED;
                            return Ok(resp);
                        }
                        let mut resp = Response::new(Full::new(Bytes::new()).map_err(|n| match n {}).boxed());
                        *resp.status_mut() = StatusCode::NOT_FOUND;
                        Ok(resp)
                    }
                });
                let _ = server_http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    (addr, blobs)
}

async fn send(addr: SocketAddr, method: Method, path: &str, body: Option<Value>) -> (StatusCode, Value) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move { let _ = conn.await; });
    let bytes = body.map(|v| serde_json::to_vec(&v).unwrap()).unwrap_or_default();
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(bytes)).map_err(|n| match n {}).boxed())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let raw = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&raw).unwrap())
}

#[tokio::test]
async fn lifecycle_routes_and_commit_export_work_end_to_end() {
    let root = temp_dir("routes");
    let (reg_addr, uploaded_blobs) = start_mock_registry().await;
    let registry_client = RegistryHttpClient::new(&format!("http://{reg_addr}")).unwrap();
    let commits = CommitExports::open_with_min_free(&root, Some(registry_client), 0).unwrap();

    let fake = Arc::new(FakeLifecycle { calls: Mutex::new(Vec::new()), commits });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fronts = Fronts {
        lifecycle: Some(LifecycleFront::new(fake.clone(), TOKEN)),
        ..Default::default()
    };
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(serve_with(
        listener,
        Config::new(root.join("unused.sock")),
        fronts,
        async move { let _ = stop_rx.await; },
    ));

    // SSH returns 409 conflict
    let (st, _) = send(addr, Method::GET, "/v1/sandboxes/sb-1/ssh", None).await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Park & Wake
    let (st, body) = send(addr, Method::POST, "/v1/sandboxes/sb-1/park", Some(json!({"operation_id": "op-park-1"}))).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["sandbox"]["lifecycle_state"], "parked");

    let (st, body) = send(addr, Method::POST, "/v1/sandboxes/sb-1/wake", Some(json!({"generation": 2, "operation_id": "op-wake-1"}))).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["sandbox"]["lifecycle_state"], "running");

    // Snapshot publish, publish-parked, evict-published
    let (st, _) = send(addr, Method::POST, "/v1/sandboxes/sb-1/snapshot/publish", Some(json!({"generation": 2}))).await;
    assert_eq!(st, StatusCode::ACCEPTED);

    let (st, body) = send(
        addr,
        Method::POST,
        "/v1/sandboxes/sb-1/publish-parked",
        Some(json!({"generation": 2, "create_operation_id": "op-c1", "spec_hash": "abc"})),
    ).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["snapshot_manifest_digest"], "sha256:abc");

    let (st, body) = send(
        addr,
        Method::POST,
        "/v1/sandboxes/sb-1/evict-published",
        Some(json!({"generation": 2, "snapshot_manifest_digest": "sha256:abc"})),
    ).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["ok"], true);

    // Migration prepare, import, activate, finalize, abort, abort-import
    let (st, _) = send(
        addr,
        Method::POST,
        "/v1/sandboxes/sb-1/migration/prepare",
        Some(json!({"migration_id": "m-1", "format": "storage-native-split-migration-v1"})),
    ).await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = send(
        addr,
        Method::POST,
        "/v1/sandboxes/sb-1/migration/prepare",
        Some(json!({"migration_id": "m-1", "format": "unsupported-format"})),
    ).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, body) = send(addr, Method::POST, "/v1/migrations/import", Some(json!({"sandbox_id": "sb-1"}))).await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(body["imported"], "sb-1");

    for action in ["activate", "finalize", "abort", "abort-import"] {
        let (st, _) = send(
            addr,
            Method::POST,
            &format!("/v1/sandboxes/sb-1/migration/{action}"),
            Some(json!({"migration_id": "m-1", "snapshot_sha256": "deadbeef"})),
        ).await;
        assert_eq!(st, StatusCode::OK);
    }

    // Commit export: returns 202 exporting, uploads to mock registry, then poll returns 200 staged
    let req_payload = json!({
        "operation_id": "op-commit-1",
        "generation": 2,
        "image_id": "img-commit-1",
        "resume": true,
        "max_bytes": 1048576,
    });
    let (st, body) = send(addr, Method::POST, "/v1/sandboxes/sb-1/commit-export", Some(req_payload.clone())).await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(body["export"]["state"], "exporting");

    // Poll until background upload finishes
    let expected_hex: String = Sha256::digest(b"fake-upper-tar-layer-bytes").iter().map(|b| format!("{b:02x}")).collect();
    let expected_digest = format!("sha256:{expected_hex}");
    let mut staged = false;
    for _ in 0..50 {
        let (st, body) = send(addr, Method::POST, "/v1/sandboxes/sb-1/commit-export", Some(req_payload.clone())).await;
        if st == StatusCode::OK && body["export"]["state"] == "staged" {
            assert_eq!(body["export"]["blob_digest"], expected_digest);
            assert_eq!(body["export"]["size"], 26);
            staged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(staged, "commit export never reached staged state");
    assert_eq!(uploaded_blobs.lock().unwrap().get(&expected_digest).unwrap(), b"fake-upper-tar-layer-bytes");

    // Reusing operation_id for a different image_id conflicts with 409
    let (st, _) = send(
        addr,
        Method::POST,
        "/v1/sandboxes/sb-1/commit-export",
        Some(json!({
            "operation_id": "op-commit-1",
            "generation": 2,
            "image_id": "img-different",
            "resume": true,
            "max_bytes": 1048576,
        })),
    ).await;
    assert_eq!(st, StatusCode::CONFLICT);

    let _ = stop_tx.send(());
    let _ = srv.await;
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn journal_full_hibernate_and_restore_state_machine() {
    let root = temp_dir("journal-sm");
    let store = JournalStore::new(root.join("journals"));
    let spec = "a".repeat(64);
    let manifest = "b".repeat(64);

    let r0 = store.initialize_running("sb-1", 1, &spec, "op-create", 1000, 5000).unwrap();
    assert_eq!(r0["state"], "running");
    assert_eq!(r0["revision"], 0);

    // Running -> Hibernating -> Rollback -> Running
    let h1 = store.begin_hibernate("sb-1", 1, "op-park-fail", 0).unwrap();
    assert_eq!(h1["state"], "hibernating");
    assert_eq!(h1["hibernation_generation"], 1);
    let rolled = store.rollback_hibernate("sb-1", 1, "op-park-fail", 1).unwrap();
    assert_eq!(rolled["state"], "running");
    assert_eq!(rolled["revision"], 2);

    // Running -> Hibernating -> Reaped -> Parked
    let h2 = store.begin_hibernate("sb-1", 1, "op-park-ok", 2).unwrap();
    assert_eq!(h2["hibernation_generation"], 2);
    let reaped = store.mark_sentry_reaped("sb-1", 1, "op-park-ok", 3).unwrap();
    assert_eq!(reaped["authority"], "pending");
    assert!(reaped["sentry_pid"].is_null());
    let parked = store.commit_parked("sb-1", 1, &manifest, "op-park-ok", 4).unwrap();
    assert_eq!(parked["state"], "parked");
    assert_eq!(parked["authority"], "parked");
    assert_eq!(parked["manifest_sha256"], manifest);

    // Parked -> Restoring -> Candidate -> Running
    let restoring = store.begin_restore("sb-1", 1, "op-wake-1", 5).unwrap();
    assert_eq!(restoring["state"], "restoring");
    let cand = store.mark_candidate("sb-1", 1, "op-wake-1", 6, 2000, 9000).unwrap();
    assert_eq!(cand["authority"], "candidate");
    assert_eq!(cand["candidate_pid"], 2000);
    let running = store.commit_running("sb-1", 1, "op-wake-1", 7, 2000, 9000).unwrap();
    assert_eq!(running["state"], "running");
    assert_eq!(running["authority"], "live");
    assert_eq!(running["sentry_pid"], 2000);
    assert!(running["candidate_pid"].is_null());

    // Quarantine
    let q = store.quarantine("sb-1", 1, "test reason", 8).unwrap();
    assert_eq!(q["state"], "recovery-required");
    assert_eq!(q["recovery_reason"], "test reason");

    store.remove("sb-1", 1, 9).unwrap();
    assert!(store.load("sb-1", 1).unwrap().is_none());
    let _ = std::fs::remove_dir_all(root);
}
