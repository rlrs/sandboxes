//! HTTP integration tests for `ImagesFront` (`GET /v1/images`, `POST /v1/images/pull`),
//! `ImageCatalog`, and `RegistryHttpClient` / `EnvironmentResolver`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

use ucloud_noded::image::{EnvironmentResolver, parse_image_ref};
use ucloud_noded::images_front::{BoxFuture, ImageCatalog, ImagePuller, ImagesFront, PullError};
use ucloud_noded::registry_client::RegistryHttpClient;
use ucloud_noded::{Config, Fronts, serve_with};

const TOKEN: &str = "test-images-token";

struct FakePuller {
    open: AtomicBool,
    calls: Mutex<Vec<(String, Option<String>)>>,
    fail_with: Mutex<Option<PullError>>,
}

impl FakePuller {
    fn new() -> Arc<Self> {
        Arc::new(FakePuller {
            open: AtomicBool::new(true),
            calls: Mutex::new(Vec::new()),
            fail_with: Mutex::new(None),
        })
    }
}

impl ImagePuller for FakePuller {
    fn admission_open(&self) -> bool {
        self.open.load(Ordering::Relaxed)
    }

    fn pull(&self, image: &str, environment_root: Option<&str>) -> BoxFuture<Result<(), PullError>> {
        self.calls.lock().unwrap().push((image.to_string(), environment_root.map(str::to_string)));
        let err = self.fail_with.lock().unwrap().take();
        Box::pin(async move {
            match err {
                Some(e) => Err(e),
                None => Ok(()),
            }
        })
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "noded-image-routes-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn send(
    addr: std::net::SocketAddr,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, Value) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder().method(method).uri(uri).header(header::HOST, "127.0.0.1");
    builder = builder.header(header::CONTENT_LENGTH, body.len().to_string());
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder
        .body(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed = serde_json::from_slice(&bytes).unwrap();
    (status, parsed)
}

#[tokio::test]
async fn images_list_pull_persistence_and_drain_rejection() {
    let dir = temp_dir("front");
    let catalog_path = dir.join("images.json");
    let catalog = Arc::new(ImageCatalog::open(&catalog_path));
    let puller = FakePuller::new();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fronts = Fronts {
        images: Some(ImagesFront::new(catalog.clone(), puller.clone(), TOKEN, 4)),
        ..Fronts::default()
    };
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let unused_sock = dir.join("unused.sock");
    tokio::spawn(async move {
        serve_with(listener, Config::new(unused_sock), fronts, async move {
            let _ = stop_rx.await;
        })
        .await;
    });

    let auth = format!("Bearer {TOKEN}");
    let hdrs = [("authorization", auth.as_str())];

    // Initially empty
    let (status, body) = send(addr, Method::GET, "/v1/images", &hdrs, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["images"], json!([]));

    // Pull image with dispatched environment_root
    let root = format!("sha256:{}", "a".repeat(64));
    let image_ref = format!("registry:5000/sandboxes/app@sha256:{}", "b".repeat(64));
    let payload = serde_json::to_vec(&json!({
        "image": image_ref,
        "id": "img-app-1",
        "environment_root": root,
    }))
    .unwrap();
    let (status, body) = send(addr, Method::POST, "/v1/images/pull", &hdrs, payload).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["image"]["id"], "img-app-1");
    assert_eq!(body["image"]["state"], "available");
    assert_eq!(body["image"]["available_to_sandboxes"], true);
    assert_eq!(body["exit_code"], 0);
    assert_eq!(puller.calls.lock().unwrap().len(), 1);
    assert_eq!(puller.calls.lock().unwrap()[0], (image_ref.clone(), Some(root)));

    // GET /v1/images returns persisted entry & survives reload
    let (status, body) = send(addr, Method::GET, "/v1/images", &hdrs, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["images"].as_array().unwrap().len(), 1);
    let reloaded = ImageCatalog::open(&catalog_path);
    assert_eq!(reloaded.cached_refs(), vec![image_ref.clone()]);

    // Closed admission -> 503 node_admission_closed
    puller.open.store(false, Ordering::Relaxed);
    let payload = serde_json::to_vec(&json!({"image": image_ref})).unwrap();
    let (status, body) = send(addr, Method::POST, "/v1/images/pull", &hdrs, payload).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error_code"], "node_admission_closed");
    assert_eq!(body["retryable"], true);

    // Failed pull -> 503 image_pull_failed
    puller.open.store(true, Ordering::Relaxed);
    *puller.fail_with.lock().unwrap() = Some(PullError::Failed("registry timeout".into()));
    let payload = serde_json::to_vec(&json!({"image": image_ref})).unwrap();
    let (status, body) = send(addr, Method::POST, "/v1/images/pull", &hdrs, payload).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error_code"], "image_pull_failed");

    let _ = stop_tx.send(());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn registry_http_client_handles_manifests_blobs_and_uploads() {
    let blobs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let manifests: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let blobs_srv = blobs.clone();
    let manifests_srv = manifests.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            let stream = tokio::select! {
                acc = listener.accept() => match acc {
                    Ok((s, _)) => s,
                    Err(_) => break,
                },
                _ = &mut stop_rx => break,
            };
            let blobs = blobs_srv.clone();
            let manifests = manifests_srv.clone();
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                    let blobs = blobs.clone();
                    let manifests = manifests.clone();
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let query = req.uri().query().unwrap_or("").to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                        let resp = if method == Method::HEAD && path.contains("/blobs/") {
                            let d = path.rsplit('/').next().unwrap();
                            let st = if blobs.lock().unwrap().contains_key(d) {
                                StatusCode::OK
                            } else {
                                StatusCode::NOT_FOUND
                            };
                            Response::builder()
                                .status(st)
                                .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                .unwrap()
                        } else if method == Method::POST && path.ends_with("/blobs/uploads/") {
                            Response::builder()
                                .status(StatusCode::ACCEPTED)
                                .header(header::LOCATION, "/v2/repo/blobs/uploads/u1")
                                .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                .unwrap()
                        } else if method == Method::PUT && path.contains("/blobs/uploads/") {
                            let d = query.strip_prefix("digest=").unwrap().to_string();
                            blobs.lock().unwrap().insert(d, body);
                            Response::builder()
                                .status(StatusCode::CREATED)
                                .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                .unwrap()
                        } else if method == Method::GET && path.contains("/blobs/") {
                            let d = path.rsplit('/').next().unwrap();
                            match blobs.lock().unwrap().get(d).cloned() {
                                Some(data) => Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(data)).map_err(|never| match never {}).boxed())
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                    .unwrap(),
                            }
                        } else if method == Method::PUT && path.contains("/manifests/") {
                            let r = path.rsplit('/').next().unwrap().to_string();
                            manifests.lock().unwrap().insert(r, body);
                            Response::builder()
                                .status(StatusCode::CREATED)
                                .header("docker-content-digest", format!("sha256:{}", "c".repeat(64)))
                                .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                .unwrap()
                        } else if method == Method::GET && path.contains("/manifests/") {
                            let r = path.rsplit('/').next().unwrap();
                            match manifests.lock().unwrap().get(r).cloned() {
                                Some(data) => Response::builder()
                                    .status(StatusCode::OK)
                                    .header("docker-content-digest", format!("sha256:{}", "c".repeat(64)))
                                    .body(Full::new(Bytes::from(data)).map_err(|never| match never {}).boxed())
                                    .unwrap(),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                    .unwrap(),
                            }
                        } else {
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                .unwrap()
                        };
                        Ok::<_, hyper::Error>(resp)
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });

    let client = RegistryHttpClient::new(&format!("http://{addr}")).unwrap();
    let digest = format!("sha256:{}", "d".repeat(64));
    client.put_blob("repo", &digest, Bytes::from_static(b"blob-data")).await.unwrap();
    assert_eq!(client.blob_bytes("repo", &digest, 1024).await.unwrap(), Bytes::from_static(b"blob-data"));

    let manifest_bytes = Bytes::from_static(br#"{"schemaVersion":2}"#);
    let returned = client.put_manifest("repo", "v1", manifest_bytes, "application/vnd.oci.image.manifest.v1+json").await.unwrap();
    assert!(returned.starts_with("sha256:"));
    let (doc, _) = client.manifest_document("repo", "v1").await.unwrap();
    assert_eq!(doc["schemaVersion"], 2);

    // Image ref parser check
    assert_eq!(
        parse_image_ref("registry:5000/ns/img:v1"),
        Some(("registry:5000".into(), "ns/img".into(), "v1".into()))
    );
    let _resolver = EnvironmentResolver::new(&format!("http://{addr}"), "env", HashMap::new()).unwrap();

    let _ = stop_tx.send(());
}
