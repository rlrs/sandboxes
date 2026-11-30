//! The agent's internal socket (`--internal-unix`, docs/architecture.md
//! §3.3, step 3c.0): the handshake, its refusals, the socket's permissions,
//! and the agent's own client (sandboxes/noded_client.py) against it.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::SendRequest;
use hyper::{Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::UnixStream;
use ucloud_noded::internal::{self, Internal, NodeView};

const TOKEN: &str = "node-secret";
const NODED_SESSION: &str = "0123456789abcdef0123456789abcdef";
const AGENT_SESSION: &str = "6f1c1a52-7d6e-4a43-9a1b-1f0c1e2d3c4b";

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir() -> TempDir {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!("noded-internal-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    std::fs::create_dir_all(&path).unwrap();
    TempDir(path)
}

struct FixedNode(Option<bool>, Option<String>);

impl NodeView for FixedNode {
    fn admission_open(&self) -> Option<bool> {
        self.0
    }

    fn config_sha256(&self) -> Option<String> {
        self.1.clone()
    }
}

fn serve(socket: &Path, peer_uid: u32, node: FixedNode) -> Arc<Internal> {
    let internal = Internal::new(NODED_SESSION, TOKEN, peer_uid, Arc::new(node)).unwrap();
    let listener = internal::bind(socket).unwrap();
    tokio::spawn(internal::serve(listener, internal.clone(), Duration::from_secs(1), std::future::pending()));
    internal
}

async fn connect(socket: &Path) -> SendRequest<Full<Bytes>> {
    let stream = UnixStream::connect(socket).await.unwrap();
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(connection);
    sender
}

async fn call(
    sender: &mut SendRequest<Full<Bytes>>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, hyper::HeaderMap, Value) {
    let mut request = Request::builder().method(method).uri(path).header("host", "localhost");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let bytes = body.map(|body| Bytes::from(body.to_string())).unwrap_or_default();
    let response = sender.send_request(request.body(Full::new(bytes)).unwrap()).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, headers, serde_json::from_slice(&bytes).unwrap())
}

const AUTHORIZED: [(&str, &str); 2] = [("authorization", "Bearer node-secret"), ("x-ucloud-agent-session", AGENT_SESSION)];

#[tokio::test]
async fn hello_and_ping_share_one_kept_alive_connection() {
    let dir = temp_dir();
    let socket = dir.0.join("noded").join("noded.sock");
    let internal = serve(&socket, internal::own_uid(), FixedNode(Some(false), Some("c".repeat(64))));
    let mut sender = connect(&socket).await;

    let (status, headers, body) = call(&mut sender, "GET", "/internal/v1/admission/ping", &AUTHORIZED, None).await;
    assert_eq!((status, &body), (StatusCode::OK, &json!({"noded_session": NODED_SESSION, "hello": false})));
    assert_eq!(headers["x-ucloud-noded-session"], NODED_SESSION);
    assert_eq!(internal.agent_session(), None);

    let hello = json!({"agent_session": AGENT_SESSION});
    let (status, headers, body) = call(&mut sender, "POST", "/internal/v1/admission/hello", &AUTHORIZED, Some(hello)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"noded_session": NODED_SESSION, "admission_open": false, "config_sha256": "c".repeat(64)}));
    assert_eq!(headers["x-ucloud-noded-session"], NODED_SESSION);
    assert_eq!(internal.agent_session().as_deref(), Some(AGENT_SESSION));

    let (_, _, body) = call(&mut sender, "GET", "/internal/v1/admission/ping", &AUTHORIZED, None).await;
    assert_eq!(body["hello"], true);
    // Another agent start says hello under its own session.
    let other = [("authorization", "Bearer node-secret"), ("x-ucloud-agent-session", "second")];
    let (_, _, body) = call(&mut sender, "GET", "/internal/v1/admission/ping", &other, None).await;
    assert_eq!(body["hello"], false);
    let (status, _, _) = call(&mut sender, "POST", "/internal/v1/admission/hello", &other, Some(json!({"agent_session": "second"}))).await;
    assert_eq!((status, internal.agent_session().as_deref()), (StatusCode::OK, Some("second")));
}

#[tokio::test]
async fn an_unloaded_node_reports_unknowns() {
    let dir = temp_dir();
    let socket = dir.0.join("noded.sock");
    serve(&socket, internal::own_uid(), FixedNode(None, None));
    let mut sender = connect(&socket).await;
    let (status, _, body) =
        call(&mut sender, "POST", "/internal/v1/admission/hello", &AUTHORIZED, Some(json!({"agent_session": AGENT_SESSION}))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"noded_session": NODED_SESSION, "admission_open": null, "config_sha256": null}));
}

#[tokio::test]
async fn refusals_are_typed_and_carry_the_session() {
    let dir = temp_dir();
    let socket = dir.0.join("noded.sock");
    let internal = serve(&socket, internal::own_uid(), FixedNode(Some(true), None));
    let mut sender = connect(&socket).await;
    let hello = Some(json!({"agent_session": AGENT_SESSION}));
    let cases: Vec<(&str, &str, Vec<(&str, &str)>, Option<Value>, StatusCode, &str)> = vec![
        ("POST", "/internal/v1/admission/hello", vec![("x-ucloud-agent-session", AGENT_SESSION)], hello.clone(), StatusCode::UNAUTHORIZED, "unauthorized"),
        ("POST", "/internal/v1/admission/hello", vec![("authorization", "Bearer wrong"), ("x-ucloud-agent-session", AGENT_SESSION)], hello.clone(), StatusCode::UNAUTHORIZED, "unauthorized"),
        ("POST", "/internal/v1/admission/hello", vec![("authorization", "Bearer node-secret")], hello.clone(), StatusCode::BAD_REQUEST, "invalid_request"),
        ("POST", "/internal/v1/admission/hello", vec![("authorization", "Bearer node-secret"), ("x-ucloud-agent-session", "a b")], hello.clone(), StatusCode::BAD_REQUEST, "invalid_request"),
        ("POST", "/internal/v1/admission/hello", AUTHORIZED.to_vec(), Some(json!({"agent_session": "other"})), StatusCode::BAD_REQUEST, "invalid_request"),
        ("POST", "/internal/v1/admission/hello", AUTHORIZED.to_vec(), Some(json!({"agent_session": AGENT_SESSION, "extra": 1})), StatusCode::BAD_REQUEST, "invalid_request"),
        ("POST", "/internal/v1/admission/hello", AUTHORIZED.to_vec(), None, StatusCode::BAD_REQUEST, "invalid_request"),
        ("GET", "/internal/v1/admission/hello", AUTHORIZED.to_vec(), None, StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed"),
        ("POST", "/internal/v1/admission/ping", AUTHORIZED.to_vec(), None, StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed"),
        // Later steps add these; until then they are unknown, not the agent's.
        ("POST", "/internal/v1/admission/startup", AUTHORIZED.to_vec(), Some(json!({})), StatusCode::NOT_FOUND, "admission_route_unknown"),
        ("GET", "/internal/v1/admission/snapshot", AUTHORIZED.to_vec(), None, StatusCode::NOT_FOUND, "admission_route_unknown"),
        ("GET", "/internal/v1/admission/", AUTHORIZED.to_vec(), None, StatusCode::NOT_FOUND, "admission_route_unknown"),
        ("GET", "/internal/v1/creates/config", AUTHORIZED.to_vec(), None, StatusCode::NOT_FOUND, "not_found"),
        ("GET", "/v1/sandboxes", AUTHORIZED.to_vec(), None, StatusCode::NOT_FOUND, "not_found"),
    ];
    for (method, path, headers, body, expected, code) in cases {
        let (status, response_headers, answer) = call(&mut sender, method, path, &headers, body).await;
        assert_eq!((status, answer["error_code"].as_str()), (expected, Some(code)), "{method} {path} {headers:?}");
        assert_eq!(answer["retryable"], false);
        assert_eq!(response_headers["x-ucloud-noded-session"], NODED_SESSION);
    }
    // None of them was a hello.
    assert_eq!(internal.agent_session(), None);
}

#[tokio::test]
async fn another_uid_is_closed_unread() {
    let dir = temp_dir();
    let socket = dir.0.join("noded.sock");
    serve(&socket, internal::own_uid().wrapping_add(1), FixedNode(Some(true), None));
    let stream = UnixStream::connect(&socket).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake::<_, Full<Bytes>>(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(connection);
    let request = Request::get("/internal/v1/admission/ping")
        .header("host", "localhost")
        .header("authorization", "Bearer node-secret")
        .header("x-ucloud-agent-session", AGENT_SESSION)
        .body(Full::new(Bytes::new()))
        .unwrap();
    assert!(sender.send_request(request).await.is_err());
}

#[tokio::test]
async fn the_socket_is_private_and_only_a_stale_socket_is_replaced() {
    let dir = temp_dir();
    let socket = dir.0.join("state").join("noded").join("noded.sock");
    let first = internal::bind(&socket).unwrap();
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!((mode(&socket), mode(socket.parent().unwrap())), (0o600, 0o700));
    drop(first); // A crashed daemon leaves its socket file behind.
    assert!(socket.exists());
    let second = internal::bind(&socket).unwrap();
    assert_eq!(mode(&socket), 0o600);
    drop(second);
    let file = dir.0.join("file");
    std::fs::write(&file, b"keep").unwrap();
    assert_eq!(internal::bind(&file).unwrap_err().kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&file).unwrap(), b"keep");
}
