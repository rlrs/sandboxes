//! HTTP integration tests for `HeartbeatFront` (`/healthz`, `/v1/heartbeat`,
//! `/v1/drain`) and `HeartbeatPusher`.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

use ucloud_noded::heartbeat::{HeartbeatConfig, HeartbeatFront, HeartbeatPusher};
use ucloud_noded::images_front::PullMetrics;
use ucloud_noded::{Config, Fronts, serve_with};

const TOKEN: &str = "test-hb-token";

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
async fn healthz_heartbeat_drain_and_background_pusher_match_contract() {
    // Mock gateway receiver for background heartbeat pusher
    let gw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = gw_listener.local_addr().unwrap();
    let received: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let received_srv = received.clone();
    let (gw_stop_tx, mut gw_stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            let stream = tokio::select! {
                acc = gw_listener.accept() => match acc {
                    Ok((s, _)) => s,
                    Err(_) => break,
                },
                _ = &mut gw_stop_rx => break,
            };
            let received = received_srv.clone();
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                    let received = received.clone();
                    async move {
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        if let Ok(val) = serde_json::from_slice::<Value>(&body) {
                            received.lock().unwrap().push(val);
                        }
                        Ok::<_, hyper::Error>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from_static(b"{\"ok\":true}")).map_err(|never| match never {}).boxed())
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });

    let cfg = HeartbeatConfig {
        job_id: "job-1".into(),
        node_id: "node-1".into(),
        node_url: "http://127.0.0.1:8091".into(),
        agent_version: "0.10.12".into(),
        deployment_id: "test-dep".into(),
        init_version: "v1".into(),
        node_epoch: "epoch-abc".into(),
        capabilities: vec!["sandbox".into(), "image-cache".into()],
        total_vcpu: 16.0,
        total_memory_mb: 32768,
        total_disk_mb: 100000,
        physical_disk_path: PathBuf::from("/tmp"),
        labels: BTreeMap::from([("role".into(), "sandbox".into())]),
        push_url: Some(format!("http://{gw_addr}/v1/nodes/heartbeat")),
        push_bearer_token: Some("push-secret".into()),
        push_interval_secs: 0.2,
    };

    let hb_front = HeartbeatFront::new(
        cfg,
        Arc::new(OnceLock::new()),
        None,
        Arc::new(PullMetrics::default),
        TOKEN,
    );
    let pusher = HeartbeatPusher::start(hb_front.clone()).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fronts = Fronts {
        heartbeat: Some(hb_front),
        ..Fronts::default()
    };
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        serve_with(listener, Config::new(PathBuf::from("/tmp/unused.sock")), fronts, async move {
            let _ = stop_rx.await;
        })
        .await;
    });

    // 1. /healthz works without auth
    let (status, body) = send(addr, Method::GET, "/healthz", &[], vec![]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ok"], true);
    assert_eq!(body["service"], "node-agent");

    // 2. /v1/heartbeat requires auth, returns full NodeHeartbeat JSON
    let (status, _) = send(addr, Method::GET, "/v1/heartbeat", &[], vec![]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let auth = format!("Bearer {TOKEN}");
    let hdrs = [("authorization", auth.as_str())];
    let (status, body) = send(addr, Method::GET, "/v1/heartbeat", &hdrs, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["heartbeat"]["node_id"], "node-1");
    assert_eq!(body["heartbeat"]["deployment_id"], "test-dep");
    assert_eq!(body["heartbeat"]["inventory_complete"], true);
    assert_eq!(body["heartbeat"]["admission_open"], true);
    assert!(body["heartbeat"]["runtime_metrics"]["memory_total_mb"].as_u64().unwrap() > 0);

    // 3. POST /v1/drain -> draining + ready (empty node) -> conflict on wrong token -> undrain
    let (status, body) = send(
        addr,
        Method::POST,
        "/v1/drain",
        &hdrs,
        serde_json::to_vec(&json!({"draining": true, "token": "drain-1"})).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["drain"]["draining"], true);
    assert_eq!(body["drain"]["admission_open"], false);
    assert_eq!(body["drain"]["ready"], true);

    let (status, _) = send(
        addr,
        Method::POST,
        "/v1/drain",
        &hdrs,
        serde_json::to_vec(&json!({"draining": true, "token": "drain-other"})).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, body) = send(
        addr,
        Method::POST,
        "/v1/drain",
        &hdrs,
        serde_json::to_vec(&json!({"draining": false, "token": "drain-1"})).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["drain"]["draining"], false);
    assert_eq!(body["drain"]["admission_open"], true);

    // 4. Verify background pusher delivered at least one heartbeat to mock gateway
    for _ in 0..50 {
        if !received.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!received.lock().unwrap().is_empty());
    assert_eq!(received.lock().unwrap()[0]["node_id"], "node-1");

    pusher.stop().await;
    let _ = stop_tx.send(());
    let _ = gw_stop_tx.send(());
}
