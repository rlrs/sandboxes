//! End-to-end integration test of standalone Rust `ucloud-noded` (NO Python agent).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Map, Value, json};
use tokio::net::{TcpListener, TcpStream};

use ucloud_noded::heartbeat::HeartbeatConfig;
use ucloud_noded::pipeline::{AdmissionConfig, CreateConfig, EnvironmentConfig, ExecConfig, ExecSessionLimits};
use ucloud_noded::standalone::{StandaloneConfig, start_standalone};
use ucloud_noded::{Body, Config, serve_with};

const TOKEN: &str = "standalone-token-secret";

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "noded-standalone-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

async fn start_mock_gateway() -> (SocketAddr, Arc<Mutex<Vec<Value>>>) {
    let heartbeats: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hbs = heartbeats.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { break };
            let hbs = hbs.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let hbs = hbs.clone();
                    async move {
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        if let Ok(val) = serde_json::from_slice::<Value>(&body) {
                            hbs.lock().unwrap().push(val);
                        }
                        let mut resp = Response::new(Full::new(Bytes::from_static(b"{\"ok\":true}")).map_err(|n| match n {}).boxed());
                        *resp.status_mut() = StatusCode::OK;
                        Ok::<Response<Body>, hyper::Error>(resp)
                    }
                });
                let _ = server_http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });
    (addr, heartbeats)
}

async fn send(
    addr: SocketAddr,
    method: Method,
    path: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, Value) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move { let _ = conn.await; });
    let bytes = body.map(|v| serde_json::to_vec(&v).unwrap()).unwrap_or_default();
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_LENGTH, bytes.len());
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if !bytes.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    for (k, v) in extra_headers {
        builder = builder.header(*k, *v);
    }
    let req = builder
        .body(Full::new(Bytes::from(bytes)).map_err(|n| match n {}).boxed())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let raw = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&raw).unwrap())
}

#[tokio::test]
async fn standalone_noded_serves_all_worker_routes_without_python() {
    let root = temp_dir("full");
    let state_root = root.join("state");
    let image_cache_root = root.join("images");
    let volume_mount_root = root.join("volumes");
    let runtime_root = root.join("runsc-root");
    let bundle_root = root.join("bundles");
    let journal_root = root.join("journals");
    let init_bin = root.join("init");
    let managed_init_bin = root.join("managed-init");
    for d in [&state_root, &image_cache_root, &volume_mount_root, &runtime_root, &bundle_root, &journal_root] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    std::fs::write(&init_bin, b"#!/bin/sh\n").unwrap();
    std::fs::write(&managed_init_bin, b"#!/bin/sh\n").unwrap();

    let (gw_addr, pushed_hbs) = start_mock_gateway().await;

    let mut storage_cfg = ucloud_noded::storage::EmbeddedStorageConfig::fake_in(&root.join("storage"));
    storage_cfg.mount_root = volume_mount_root.clone();

    let create_cfg = CreateConfig {
        state_root: state_root.clone(),
        image_cache_root,
        volume_mount_root: volume_mount_root.clone(),
        storage: storage_cfg,
        runsc: PathBuf::from("/usr/bin/true"),
        runtime_root: runtime_root.clone(),
        bundle_root,
        journal_root,
        network: "none".into(),
        network_mtu: 1500,
        network_pool_size: 0,
        direct_network_allow_tcp: Vec::new(),
        dns_named_egress: false,
        relays_configured: false,
        network_relays: BTreeMap::new(),
        relay_hosts: BTreeMap::new(),
        split_memory_backing: false,
        memory_backing_hard_capacity_bytes: 0,
        application_memory_root: None,
        workspace_initial_grant_mb: 512,
        demonstrated_memory: true,
        init_binary: init_bin,
        managed_init_binary: managed_init_bin,
        environment: Some(EnvironmentConfig {
            registry_url: format!("http://{gw_addr}"),
            registry_repository: "envs".into(),
            backend_socket: root.join("env.sock"),
            rafs: false,
        }),
        runtime_compatibility_sha256: "a".repeat(64),
        node_epoch: "epoch-standalone-1".into(),
        exec: ExecConfig {
            runsc: PathBuf::from("/usr/bin/true"),
            runtime_root: runtime_root.clone(),
            warden_locks_dir: runtime_root.join("warden-locks"),
            warden_paused_dir: runtime_root.join("warden-paused"),
            active_capacity_configured: false,
            memory_floor_mib: 2048,
            sessions: ExecSessionLimits {
                max_sessions: 64,
                max_events_per_session: 1024,
                completed_retention_seconds: 60.0,
                delivered_grace_seconds: 5.0,
                output_idle_timeout_seconds: 300.0,
            },
            admission_wait_seconds: 5.0,
        },
        pause: Map::new(),
        admission: AdmissionConfig {
            rust_admission_enabled: true,
            max_concurrent_startups: 4,
            max_concurrent_restores: 4,
            admission_wait_seconds: 5.0,
            active_capacity: None,
            physical_memory_floor_mb: 2048,
            growth_observation_max_age_seconds: 30.0,
            prefetch_max_bytes: 1024 * 1024 * 1024,
            publication_lanes: 16,
            retry_seconds: 0.21,
        },
        max_file_body_bytes: 16 * 1024 * 1024,
        config_sha256: "b".repeat(64),
        proc_root: None,
        mount_binary: None,
        umount_binary: None,
        mountpoint_binary: None,
        metrics_override_file: None,
        dedicated: Default::default(),
    };

    let hb_cfg = HeartbeatConfig {
        job_id: "job-standalone".into(),
        node_id: "node-rust-1".into(),
        node_url: "http://127.0.0.1:8090".into(),
        agent_version: "0.9.0-rust".into(),
        deployment_id: "dep-1".into(),
        init_version: "init-1".into(),
        node_epoch: "epoch-standalone-1".into(),
        capabilities: vec!["sandbox".into(), "direct-runsc-v1".into()],
        total_vcpu: 16.0,
        total_memory_mb: 32768,
        total_disk_mb: 100000,
        physical_disk_path: volume_mount_root,
        labels: BTreeMap::new(),
        push_url: Some(format!("http://{gw_addr}/v1/heartbeats")),
        push_bearer_token: Some("gw-secret".into()),
        push_interval_secs: 0.05,
    };

    let standalone_cfg = StandaloneConfig {
        create: create_cfg,
        heartbeat: hb_cfg,
        trusted_keys_file: None,
        image_catalog_path: None,
        max_concurrent_image_pulls: 4,
        checkpoint_registry_url: None,
        checkpoint_registry_repository: None,
        reconcile_interval_secs: 1.0,
    };

    let rt = start_standalone(standalone_cfg, TOKEN).await.expect("standalone startup");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let fronts = rt.fronts.clone();
    let srv = tokio::spawn(serve_with(
        listener,
        Config::standalone(),
        fronts,
        async move { let _ = stop_rx.await; },
    ));

    // 1. /healthz works without auth
    let (st, body) = send(addr, Method::GET, "/healthz", None, &[], None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["ok"], true);
    assert_eq!(body["version"], "0.9.0-rust");

    // 2. Unauthenticated /v1/* returns 401
    let (st, _) = send(addr, Method::GET, "/v1/heartbeat", None, &[], None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _) = send(addr, Method::GET, "/v1/sandboxes", None, &[], None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // 3. Authenticated /v1/heartbeat returns full snapshot
    let (st, body) = send(addr, Method::GET, "/v1/heartbeat", Some(TOKEN), &[], None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["heartbeat"]["node_id"], "node-rust-1");
    assert_eq!(body["heartbeat"]["node_epoch"], "epoch-standalone-1");
    assert_eq!(body["heartbeat"]["admission_open"], true);

    // 4. GET /v1/images
    let (st, body) = send(addr, Method::GET, "/v1/images", Some(TOKEN), &[], None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["images"], json!([]));

    // 5. GET /v1/sandboxes & ?sandbox_id=sb-1
    let (st, body) = send(addr, Method::GET, "/v1/sandboxes", Some(TOKEN), &[], None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["sandboxes"], json!([]));

    let (st, body) = send(addr, Method::GET, "/v1/sandboxes?sandbox_id=sb-1", Some(TOKEN), &[], None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["sandboxes"], json!([]));
    assert_eq!(body["node_epoch"], "epoch-standalone-1");
    assert!(body["activity_epoch"].as_i64().unwrap() > 0);

    // 6. Invalid POST /v1/sandboxes returns 400 (handled natively, never proxies)
    let (st, _) = send(addr, Method::POST, "/v1/sandboxes", Some(TOKEN), &[], Some(json!({"id": "sb-1"}))).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 7. DELETE /v1/sandboxes/sb-missing returns 200 {"deleted": null}
    let (st, body) = send(
        addr,
        Method::DELETE,
        "/v1/sandboxes/sb-missing",
        Some(TOKEN),
        &[
            ("X-UCloud-Sandbox-Generation", "1"),
            ("X-UCloud-Sandbox-Operation-Id", "op-del-1"),
        ],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(body["deleted"].is_null());

    // 8. GET /v1/sandboxes/sb-missing/ssh returns 404
    let (st, _) = send(addr, Method::GET, "/v1/sandboxes/sb-missing/ssh", Some(TOKEN), &[], None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // 9. Drain closes admission -> valid create returns 503 node_admission_closed
    let (st, body) = send(
        addr,
        Method::POST,
        "/v1/drain",
        Some(TOKEN),
        &[],
        Some(json!({"draining": true, "token": "drain-op-1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["drain"]["draining"], true);
    assert_eq!(body["drain"]["admission_open"], false);

    let spec = ucloud_noded::registry::SandboxSpec::from_dict(&json!({
        "id": "sb-drained",
        "image": "alpine:3.20",
    }))
    .unwrap();
    let mut payload = spec.to_dict().as_object().unwrap().clone();
    payload.insert(
        "_ucloud_operation".into(),
        json!({
            "generation": 1,
            "kind": "create",
            "operation_id": "op-create-drained",
            "spec_hash": spec.sha256(),
        }),
    );
    let (st, body) = send(addr, Method::POST, "/v1/sandboxes", Some(TOKEN), &[], Some(Value::Object(payload))).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error_code"], "node_admission_closed");

    // 10. Unknown authenticated route returns 404 JSON
    let (st, _) = send(addr, Method::GET, "/v1/does-not-exist", Some(TOKEN), &[], None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // 11. Background heartbeat pusher delivered at least one heartbeat to mock gateway
    for _ in 0..40 {
        if !pushed_hbs.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let received = pushed_hbs.lock().unwrap().clone();
    assert!(!received.is_empty(), "heartbeat pusher did not deliver a heartbeat");
    assert_eq!(received[0]["node_id"], "node-rust-1");

    let _ = stop_tx.send(());
    let _ = srv.await;
    rt.shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}
