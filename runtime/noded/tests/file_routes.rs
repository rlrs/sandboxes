//! HTTP integration tests for `FilesFront`: file upload/download, archive
//! upload/validation/spooling, and environment description through `serve_with`.

use std::collections::HashMap;
use std::io::Read;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream, UnixListener};
use tokio::sync::oneshot;

use ucloud_noded::files_front::{
    BoxFuture, ExecStdin, FileExecError, FileExecResult, FileLookup, FileNode, FileTarget, FilesFront, run_bounded_exec,
};
use ucloud_noded::registry::SandboxSpec;
use ucloud_noded::upload_archive::{TRANSFER_CHUNK_BYTES, UploadSpool};
use ucloud_noded::{Config, Fronts, serve_with};

const TOKEN: &str = "test-file-token";

#[derive(Clone)]
struct RecordedCall {
    sandbox_id: String,
    expected_generation: i64,
    argv: Vec<String>,
    stdin: Vec<u8>,
    from_file: bool,
}

struct FakeFileNode {
    targets: Mutex<HashMap<String, FileTarget>>,
    calls: Mutex<Vec<RecordedCall>>,
    next_result: Mutex<Option<Result<FileExecResult, FileExecError>>>,
    max_file_body_bytes: u64,
    spool: Arc<UploadSpool>,
}

impl FakeFileNode {
    fn new(spool_dir: PathBuf, max_file_body_bytes: u64) -> Arc<Self> {
        Arc::new(FakeFileNode {
            targets: Mutex::new(HashMap::new()),
            calls: Mutex::new(Vec::new()),
            next_result: Mutex::new(None),
            max_file_body_bytes,
            spool: Arc::new(UploadSpool::with_min_free(spool_dir, 0)),
        })
    }

    fn insert(&self, id: &str, generation: i64, static_helper: bool, running: bool) {
        let mut raw = json!({
            "id": id,
            "image": "alpine:latest",
            "cpus": 1.0,
            "memory_mb": 512,
            "disk_mb": 1024,
            "network": "bridge",
        });
        if static_helper {
            raw["filesystem"] = json!({"management_helper": "static"});
        }
        let spec = SandboxSpec::from_dict(&raw).unwrap();
        let target = FileTarget {
            sandbox_id: id.to_string(),
            generation,
            container_id: format!("ctr-{id}-{generation}"),
            bundle: PathBuf::from(format!("/tmp/bundle-{id}")),
            memory_directory: String::new(),
            spec_sha256: spec.sha256(),
            spec,
            static_helper,
            running,
            admission_open: true,
            memory_floor_ok: true,
        };
        self.targets.lock().unwrap().insert(id.to_string(), target);
    }

    fn set_next(&self, res: Result<FileExecResult, FileExecError>) {
        *self.next_result.lock().unwrap() = Some(res);
    }

    fn calls(&self) -> Vec<RecordedCall> {
        self.calls.lock().unwrap().clone()
    }
}

impl FileNode for FakeFileNode {
    fn ready(&self) -> bool {
        true
    }

    fn max_file_body_bytes(&self) -> u64 {
        self.max_file_body_bytes
    }

    fn max_read_concurrency(&self) -> usize {
        4
    }

    fn admission_wait(&self) -> Duration {
        Duration::from_secs(5)
    }

    fn upload_spool(&self) -> Option<Arc<UploadSpool>> {
        Some(self.spool.clone())
    }

    fn lookup(&self, sandbox_id: &str) -> BoxFuture<FileLookup> {
        let found = self.targets.lock().unwrap().get(sandbox_id).cloned();
        Box::pin(async move {
            match found {
                Some(target) => FileLookup::Owned(target),
                None => FileLookup::NotFound,
            }
        })
    }

    fn exec_file(
        &self,
        target: &FileTarget,
        expected_generation: i64,
        argv: Vec<String>,
        stdin: ExecStdin,
        _max_stdout: usize,
        _max_stderr: usize,
    ) -> BoxFuture<Result<FileExecResult, FileExecError>> {
        let (bytes, from_file) = match stdin {
            ExecStdin::None => (Vec::new(), false),
            ExecStdin::Bytes(b) => (b.to_vec(), false),
            ExecStdin::File(mut f) => {
                let mut buf = Vec::new();
                f.read_to_end(&mut buf).unwrap();
                (buf, true)
            }
        };
        self.calls.lock().unwrap().push(RecordedCall {
            sandbox_id: target.sandbox_id.clone(),
            expected_generation,
            argv,
            stdin: bytes,
            from_file,
        });
        let outcome = self
            .next_result
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| Ok(FileExecResult { exit_code: 0, stdout: b"ok-content".to_vec(), stderr: Vec::new() }));
        Box::pin(async move { outcome })
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "noded-file-routes-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Starts a fake Python upstream Unix socket that records forwarded requests.
async fn start_upstream(sock: PathBuf) -> (Arc<Mutex<Vec<(String, String, Vec<u8>)>>>, oneshot::Sender<()>) {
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
                        let method = req.method().to_string();
                        let uri = req.uri().to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                        seen.lock().unwrap().push((method, uri, body));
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

async fn start_server(
    node: Arc<FakeFileNode>,
) -> (
    std::net::SocketAddr,
    Arc<Mutex<Vec<(String, String, Vec<u8>)>>>,
    oneshot::Sender<()>,
    oneshot::Sender<()>,
    PathBuf,
) {
    let dir = temp_dir("srv");
    let sock = dir.join("agent.sock");
    let (forwarded, stop_up) = start_upstream(sock.clone()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fronts = Fronts {
        files: Some(FilesFront::with_node(node, TOKEN)),
        ..Fronts::default()
    };
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let cfg = Config::new(sock);
    tokio::spawn(async move {
        serve_with(listener, cfg, fronts, async move {
            let _ = stop_rx.await;
        })
        .await;
    });
    (addr, forwarded, stop_tx, stop_up, dir)
}

async fn send(
    addr: std::net::SocketAddr,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, hyper::HeaderMap, Vec<u8>) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder().method(method).uri(uri);
    builder = builder.header(header::HOST, "127.0.0.1");
    builder = builder.header(header::CONTENT_LENGTH, body.len().to_string());
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder
        .body(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let resp_headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
    (status, resp_headers, bytes)
}

fn auth() -> (&'static str, String) {
    ("authorization", format!("Bearer {TOKEN}"))
}

fn make_simple_tar(entries: &[(&str, &[u8], u8, u32)]) -> Vec<u8> {
    let mut out = Vec::new();
    for &(name, data, typeflag, mode) in entries {
        let mut hdr = [0u8; 512];
        hdr[..name.len()].copy_from_slice(name.as_bytes());
        let write_oct = |slot: &mut [u8], val: u64| {
            let w = slot.len() - 1;
            let s = format!("{val:0w$o}");
            slot[..w].copy_from_slice(s.as_bytes());
        };
        let size = if typeflag == b'0' { data.len() as u64 } else { 0 };
        write_oct(&mut hdr[100..108], u64::from(mode));
        write_oct(&mut hdr[108..116], 0);
        write_oct(&mut hdr[116..124], 0);
        write_oct(&mut hdr[124..136], size);
        write_oct(&mut hdr[136..148], 0);
        hdr[148..156].fill(b' ');
        hdr[156] = typeflag;
        hdr[257..263].copy_from_slice(b"ustar\0");
        hdr[263..265].copy_from_slice(b"00");
        let sum: u64 = hdr.iter().map(|&b| u64::from(b)).sum();
        hdr[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        out.extend_from_slice(&hdr);
        if size > 0 {
            out.extend_from_slice(data);
            let pad = (512 - (data.len() % 512)) % 512;
            out.extend(std::iter::repeat_n(0u8, pad));
        }
    }
    out.extend_from_slice(&[0u8; 1024]);
    out
}

#[tokio::test]
async fn environment_download_and_upload_routes_match_contract() {
    let spool_dir = temp_dir("spool");
    let node = FakeFileNode::new(spool_dir.clone(), 4 * 1024 * 1024);
    node.insert("shell-1", 1, false, true);
    node.insert("static-1", 3, true, true);
    node.insert("parked-1", 2, false, false);
    let (addr, forwarded, stop_srv, stop_up, srv_dir) = start_server(node.clone()).await;
    let (_, auth_val) = auth();
    let hdrs = [("authorization", auth_val.as_str())];

    // 1. GET /environment (owned + not found)
    let (status, _, body) = send(addr, Method::GET, "/v1/sandboxes/static-1/environment", &hdrs, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["environment"]["configured"]["management_helper"], "static");
    assert_eq!(parsed["environment"]["backend"], "gvisor");

    let (status, _, _) = send(addr, Method::GET, "/v1/sandboxes/missing/environment", &hdrs, vec![]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 2. PUT /files small (in-memory) on shell and static helpers
    let (status, _, body) = send(
        addr,
        Method::PUT,
        "/v1/sandboxes/shell-1/files?path=%2Fwork%2Fa.txt",
        &hdrs,
        b"hello".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed, json!({"ok": true, "sandbox_id": "shell-1", "path": "/work/a.txt", "size": 5}));
    let call = node.calls().pop().unwrap();
    assert_eq!(call.sandbox_id, "shell-1");
    assert_eq!(call.expected_generation, 1);
    assert_eq!(call.argv[0], "/bin/sh");
    assert_eq!(call.argv.last().unwrap(), "/work/a.txt");
    assert_eq!(call.stdin, b"hello");
    assert!(!call.from_file);

    let (status, _, _) = send(
        addr,
        Method::PUT,
        "/v1/sandboxes/static-1/files?path=/work/b.txt",
        &[("authorization", auth_val.as_str()), ("x-ucloud-sandbox-generation", "3")],
        b"data".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let call = node.calls().pop().unwrap();
    assert_eq!(call.argv, vec!["/.ucloud-job-init", "files", "write", "/work/b.txt", "4"]);

    // Generation mismatch -> 409 without calling exec_file
    let before = node.calls().len();
    let (status, _, _) = send(
        addr,
        Method::PUT,
        "/v1/sandboxes/static-1/files?path=/work/b.txt",
        &[("authorization", auth_val.as_str()), ("x-ucloud-sandbox-generation", "99")],
        b"data".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(node.calls().len(), before);

    // 3. PUT /files large (> 64 KiB) spools to unlinked disk file and cleans up reservation
    let large = vec![0x42u8; TRANSFER_CHUNK_BYTES + 1234];
    let (status, _, body) = send(
        addr,
        Method::PUT,
        "/v1/sandboxes/shell-1/files?path=/work/big.bin",
        &hdrs,
        large.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["size"], large.len());
    let call = node.calls().pop().unwrap();
    assert!(call.from_file);
    assert_eq!(call.stdin, large);
    assert_eq!(node.spool.unwritten_bytes(), 0);
    assert_eq!(std::fs::read_dir(&spool_dir).unwrap().count(), 0);

    // 4. GET /files returns raw bytes + headers
    node.set_next(Ok(FileExecResult { exit_code: 0, stdout: b"file-payload".to_vec(), stderr: vec![] }));
    let (status, resp_hdrs, body) =
        send(addr, Method::GET, "/v1/sandboxes/static-1/files?path=%2Fwork%2Fb.txt", &hdrs, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"file-payload");
    assert_eq!(resp_hdrs.get("x-sandbox-id").unwrap(), "static-1");
    assert_eq!(resp_hdrs.get("x-sandbox-path").unwrap(), "/work/b.txt");
    let call = node.calls().pop().unwrap();
    assert_eq!(call.argv, vec!["/.ucloud-job-init", "files", "read", "/work/b.txt", "4194304"]);

    // 5. Parked sandbox forwards untouched to upstream agent (including upload body!)
    let (status, _, body) = send(
        addr,
        Method::PUT,
        "/v1/sandboxes/parked-1/files?path=/work/p.txt",
        &hdrs,
        b"wake-me".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"{\"forwarded\":true}");
    let fwd = forwarded.lock().unwrap();
    assert_eq!(fwd.len(), 1);
    assert_eq!(fwd[0].0, "PUT");
    assert_eq!(fwd[0].2, b"wake-me");
    drop(fwd);

    // 6. PUT /archive validates, normalizes, and reports counts; rejects unsafe and unsupported tar
    let tar = make_simple_tar(&[
        ("a.py", b"a", b'0', 0o644),
        ("empty/", b"", b'5', 0o755),
        ("bin/x", b"#!", b'0', 0o755),
    ]);
    let (status, _, body) =
        send(addr, Method::PUT, "/v1/sandboxes/shell-1/archive?path=/work", &hdrs, tar.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        parsed,
        json!({
            "ok": true,
            "sandbox_id": "shell-1",
            "path": "/work",
            "size": tar.len(),
            "files": 2,
            "directories": 1,
            "bytes": 3,
        })
    );
    let call = node.calls().pop().unwrap();
    assert_eq!(call.argv.last().unwrap(), "empty");

    // Unsafe archive (symlink) -> 400 without calling exec_file
    let before = node.calls().len();
    let bad = make_simple_tar(&[("link", b"", b'2', 0o777)]);
    let (status, _, _) = send(addr, Method::PUT, "/v1/sandboxes/shell-1/archive?path=/work", &hdrs, bad).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(node.calls().len(), before);

    // Shell helper missing tar (exit 69) -> 501 archive_upload_unsupported
    node.set_next(Ok(FileExecResult { exit_code: 69, stdout: vec![], stderr: b"tar is unavailable\n".to_vec() }));
    let (status, _, body) = send(addr, Method::PUT, "/v1/sandboxes/shell-1/archive?path=/work", &hdrs, tar).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["error_code"], "archive_upload_unsupported");

    let _ = stop_srv.send(());
    let _ = stop_up.send(());
    let _ = std::fs::remove_dir_all(&spool_dir);
    let _ = std::fs::remove_dir_all(&srv_dir);
}

#[tokio::test]
async fn run_bounded_exec_streams_stdin_and_enforces_output_limits() {
    let ok = run_bounded_exec(
        &["/bin/cat".into()],
        ExecStdin::Bytes(Bytes::from_static(b"hello bounded world")),
        1024,
        1024,
    )
    .await
    .unwrap();
    assert_eq!(ok.exit_code, 0);
    assert_eq!(ok.stdout, b"hello bounded world");

    let too_big = run_bounded_exec(
        &["/bin/sh".into(), "-c".into(), "head -c 4096 /dev/zero".into()],
        ExecStdin::None,
        512,
        1024,
    )
    .await;
    assert!(matches!(too_big, Err(FileExecError::OutputTooLarge(_))));
}
