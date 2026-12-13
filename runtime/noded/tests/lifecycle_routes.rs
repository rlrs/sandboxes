//! Wave B5 integration tests: lifecycle HTTP routes and the full
//! HibernationJournal state machine.

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header;
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};

use ucloud_noded::journal::JournalStore;
use ucloud_noded::lifecycle_front::{BoxFuture, LifecycleError, LifecycleFront, LifecycleNode};
use ucloud_noded::{Config, Fronts, serve_with};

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
}

impl LifecycleNode for FakeLifecycle {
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

    fn import_migration(&self, raw: Value) -> BoxFuture<Result<Value, LifecycleError>> {
        self.calls.lock().unwrap().push("mig_import".into());
        Box::pin(async move { Ok(json!({"imported": raw["sandbox_id"]})) })
    }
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
async fn lifecycle_routes_work_end_to_end() {
    let fake = Arc::new(FakeLifecycle { calls: Mutex::new(Vec::new()) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fronts = Fronts {
        lifecycle: Some(LifecycleFront::new(fake.clone(), TOKEN)),
        ..Default::default()
    };
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(serve_with(
        listener,
        Config::standalone(),
        fronts,
        async move { let _ = stop_rx.await; },
    ));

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

    // Migration import (source detach uses publish-parked + evict-published; wake uses /wake)
    let (st, body) = send(addr, Method::POST, "/v1/migrations/import", Some(json!({"sandbox_id": "sb-1"}))).await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(body["imported"], "sb-1");

    let _ = stop_tx.send(());
    let _ = srv.await;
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
