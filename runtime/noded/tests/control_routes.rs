//! HTTP integration tests for `ControlFront` (`GET /v1/sandboxes` and
//! `DELETE /v1/sandboxes/{id}`) and Rust teardown primitives (`ExecFence`,
//! `JournalStore::remove`, `MemoryBackingStore::delete`).

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream, UnixListener};
use tokio::sync::oneshot;

use ucloud_noded::control_front::{BoxFuture, ControlFront, ControlNode, DeleteOutcome, ListOutcome};
use ucloud_noded::exec_fence::{ExecFence, Fenced};
use ucloud_noded::journal::JournalStore;
use ucloud_noded::memory_backing::{MemoryBackingConfig, MemoryBackingError, MemoryBackingRef, MemoryBackingStore, MemoryQuota};
use ucloud_noded::{Config, Fronts, serve_with};

const TOKEN: &str = "test-control-token";

struct FakeControlNode {
    sandboxes: Mutex<HashMap<String, (i64, Value)>>,
    force_busy: Mutex<bool>,
    force_forward_list: Mutex<bool>,
}

impl FakeControlNode {
    fn new() -> Arc<Self> {
        Arc::new(FakeControlNode {
            sandboxes: Mutex::new(HashMap::new()),
            force_busy: Mutex::new(false),
            force_forward_list: Mutex::new(false),
        })
    }

    fn insert(&self, id: &str, generation: i64, state: &str) {
        self.sandboxes.lock().unwrap().insert(
            id.to_string(),
            (
                generation,
                json!({
                    "id": id,
                    "generation": generation,
                    "state": state,
                }),
            ),
        );
    }
}

impl ControlNode for FakeControlNode {
    fn ready(&self) -> bool {
        true
    }

    fn list_sandboxes(&self) -> BoxFuture<ListOutcome> {
        if *self.force_forward_list.lock().unwrap() {
            return Box::pin(async { ListOutcome::Forward("parked") });
        }
        let mut items: Vec<(String, Value)> = self
            .sandboxes
            .lock()
            .unwrap()
            .iter()
            .map(|(k, (_, v))| (k.clone(), v.clone()))
            .collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        let values = items.into_iter().map(|(_, v)| v).collect();
        Box::pin(async move { ListOutcome::Sandboxes(values) })
    }

    fn get_sandbox(&self, _sandbox_id: &str) -> BoxFuture<ListOutcome> {
        Box::pin(async { ListOutcome::Forward("recovery confirmation") })
    }

    fn delete_sandbox(&self, sandbox_id: &str, generation: i64) -> BoxFuture<DeleteOutcome> {
        if *self.force_busy.lock().unwrap() {
            return Box::pin(async {
                DeleteOutcome::Busy("sandbox memory publication is still draining; retry the delete".into())
            });
        }
        let mut map = self.sandboxes.lock().unwrap();
        let outcome = match map.get(sandbox_id) {
            None => DeleteOutcome::Deleted(None),
            Some((current_gen, _)) if *current_gen != generation => {
                DeleteOutcome::Conflict("delete generation does not own direct sandbox".into())
            }
            Some(_) => {
                let (_, val) = map.remove(sandbox_id).unwrap();
                DeleteOutcome::Deleted(Some(val))
            }
        };
        Box::pin(async move { outcome })
    }
}

fn temp_dir(label: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!(
        "noded-control-routes-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

async fn start_upstream(sock: PathBuf) -> (Arc<Mutex<Vec<(String, String)>>>, oneshot::Sender<()>) {
    let _ = std::fs::remove_file(&sock);
    let listener = UnixListener::bind(&sock).unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            let stream = tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => stream,
                    Err(_) => break,
                },
                _ = &mut stop_rx => break,
            };
            let seen = seen_clone.clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                    let seen = seen.clone();
                    async move {
                        seen.lock().unwrap().push((req.method().to_string(), req.uri().to_string()));
                        let mut resp = Response::new(
                            Full::new(Bytes::from_static(b"{\"forwarded\":true}"))
                                .map_err(|never| match never {})
                                .boxed(),
                        );
                        *resp.status_mut() = StatusCode::OK;
                        resp.headers_mut()
                            .insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
                        Ok::<_, hyper::Error>(resp)
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    (seen, stop_tx)
}

async fn send(
    addr: std::net::SocketAddr,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder().method(method).uri(uri).header(header::HOST, "127.0.0.1");
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder.body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed()).unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

#[tokio::test]
async fn list_and_delete_routes_match_node_agent_contract() {
    let dir = temp_dir("http");
    let sock = dir.join("agent.sock");
    let (forwarded, stop_up) = start_upstream(sock.clone()).await;
    let node = FakeControlNode::new();
    node.insert("b-box", 1, "running");
    node.insert("a-box", 2, "running");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fronts = Fronts {
        control: Some(ControlFront::with_node(node.clone(), TOKEN)),
        ..Fronts::default()
    };
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        serve_with(listener, Config::new(sock), fronts, async move {
            let _ = stop_rx.await;
        })
        .await;
    });

    let auth = format!("Bearer {TOKEN}");
    let hdrs = [("authorization", auth.as_str())];

    // 1. GET /v1/sandboxes returns sorted list directly without forwarding.
    let (status, body) = send(addr, Method::GET, "/v1/sandboxes", &hdrs).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<&str> = body["sandboxes"].as_array().unwrap().iter().map(|s| s["id"].as_str().unwrap()).collect();
    assert_eq!(ids, vec!["a-box", "b-box"]);
    assert!(forwarded.lock().unwrap().is_empty());

    // 2. GET /v1/sandboxes?sandbox_id=a-box forwards to upstream (recovery confirmation).
    let (status, body) = send(addr, Method::GET, "/v1/sandboxes?sandbox_id=a-box", &hdrs).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["forwarded"], true);
    assert_eq!(forwarded.lock().unwrap().len(), 1);

    // 3. DELETE missing headers -> 400
    let (status, _) = send(addr, Method::DELETE, "/v1/sandboxes/a-box", &hdrs).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 4. DELETE wrong generation -> 409
    let (status, _) = send(
        addr,
        Method::DELETE,
        "/v1/sandboxes/a-box",
        &[
            ("authorization", auth.as_str()),
            ("x-ucloud-sandbox-generation", "9"),
            ("x-ucloud-sandbox-operation-id", "del-op-1"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 5. DELETE matching generation -> 200 with deleted record, second call -> 200 {"deleted": null}
    let del_hdrs = [
        ("authorization", auth.as_str()),
        ("x-ucloud-sandbox-generation", "2"),
        ("x-ucloud-sandbox-operation-id", "del-op-1"),
    ];
    let (status, body) = send(addr, Method::DELETE, "/v1/sandboxes/a-box", &del_hdrs).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["deleted"]["id"], "a-box");

    let (status, body) = send(addr, Method::DELETE, "/v1/sandboxes/a-box", &del_hdrs).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["deleted"].is_null());

    // 6. Memory publication draining -> 503 memory_publication_draining
    *node.force_busy.lock().unwrap() = true;
    let (status, body) = send(
        addr,
        Method::DELETE,
        "/v1/sandboxes/b-box",
        &[
            ("authorization", auth.as_str()),
            ("x-ucloud-sandbox-generation", "1"),
            ("x-ucloud-sandbox-operation-id", "del-op-2"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error_code"], "memory_publication_draining");
    assert_eq!(body["retryable"], true);

    let _ = stop_tx.send(());
    let _ = stop_up.send(());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn exec_fence_transition_excludes_execs_and_discard_cleans_files() {
    let dir = temp_dir("fence");
    let fence = ExecFence::new(&dir);
    let guard = fence.acquire_transition("sb-del").unwrap();
    assert!(matches!(fence.acquire("sb-del").unwrap(), Fenced::Busy));
    guard.discard();
    assert!(!dir.join(".sb-del.transition").exists());
    assert!(!dir.join(".sb-del.activity").exists());
    assert!(matches!(fence.acquire("sb-del").unwrap(), Fenced::Held(_)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn journal_remove_checks_revision_and_deletes_file() {
    let dir = temp_dir("journal");
    let store = JournalStore::new(&dir);
    let sha = "a".repeat(64);
    store.initialize_running("sb-1", 1, &sha, "op-1", 1234, 5678).unwrap();
    assert!(store.remove("sb-1", 1, 99).is_err());
    assert!(store.load("sb-1", 1).unwrap().is_some());
    store.remove("sb-1", 1, 0).unwrap();
    assert!(store.load("sb-1", 1).unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

struct TestQuota {
    released: Arc<Mutex<Vec<i64>>>,
}

impl MemoryQuota for TestQuota {
    fn validate_root(&mut self, _root: &Path) -> ucloud_noded::memory_backing::Result<()> {
        Ok(())
    }
    fn validate_active_root(&self, _active_root: &Path, _ram_swappable: bool) -> ucloud_noded::memory_backing::Result<()> {
        Ok(())
    }
    fn provision(&self, _path: &Path, _project_id: i64, _limit_bytes: i64) -> ucloud_noded::memory_backing::Result<()> {
        Ok(())
    }
    fn validate_project(&self, _path: &Path, _project_id: i64) -> ucloud_noded::memory_backing::Result<()> {
        Ok(())
    }
    fn release(&self, _root: &Path, project_id: i64) -> ucloud_noded::memory_backing::Result<()> {
        self.released.lock().unwrap().push(project_id);
        Ok(())
    }
}

#[test]
fn memory_backing_delete_respects_publication_flock_and_reclaims_storage() {
    let dir = temp_dir("memdel");
    let root = dir.join("disk");
    let ram = dir.join("ram");
    std::fs::create_dir_all(&ram).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&ram, std::fs::Permissions::from_mode(0o700)).unwrap();

    let released = Arc::new(Mutex::new(Vec::new()));
    let store = MemoryBackingStore::open(
        MemoryBackingConfig {
            root: root.clone(),
            journal: dir.join("memory.sqlite"),
            hard_capacity_bytes: 16 * 1024 * 1024,
            active_root: Some(ram.clone()),
            ram_swappable: true,
        },
        Box::new(TestQuota { released: released.clone() }),
    )
    .unwrap();

    let reference = MemoryBackingRef::new("sb-1.sandbox-1", 4 * 1024 * 1024).unwrap();
    let lease = store.prepare(&reference, "sb-1", 1, None).unwrap();
    assert!(root.join("sb-1.sandbox-1").exists());
    assert!(ram.join("sb-1.sandbox-1").exists());

    // Simulate an active publisher holding a shared flock on the allocation lease file.
    let lease_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(store.lease_root().join("sb-1.sandbox-1"))
        .unwrap();
    assert_eq!(unsafe { libc::flock(lease_file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) }, 0);

    let err = store.delete(&reference, "sb-1", 1).unwrap_err();
    assert!(matches!(err, MemoryBackingError::Busy(_)));
    drop(lease_file);

    // Retry after publisher finishes succeeds, removes both dirs, and releases project quota.
    store.delete(&reference, "sb-1", 1).unwrap();
    assert!(!root.join("sb-1.sandbox-1").exists());
    assert!(!ram.join("sb-1.sandbox-1").exists());
    assert_eq!(*released.lock().unwrap(), vec![lease.project_id]);
    assert!(store.active_mode("sb-1", 1).is_none());

    // Idempotent second delete succeeds.
    store.delete(&reference, "sb-1", 1).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
