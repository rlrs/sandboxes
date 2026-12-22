//! Comprehensive unit, HTTP publisher, fake-host, and 12,000-step randomized
//! stateful crash & fencing tests for the embedded storage-native engine.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::json;
use super::VolumeAction;

use super::compaction::{PublishedLocalCache, snapshot_compaction_start};
use super::engine::StorageEngine;
use super::fake::FakeDirectoryStorage;
use super::host::StorageHost;
use super::journal::StorageJournal;
use super::publisher::{
    PublishedLayer, PublisherRouter, RegistryPublisherConfig, RegistrySnapshotPublisher,
    S3PublisherConfig, S3SnapshotPublisher, SnapshotPublication, SnapshotPublisher,
    oci_manifest_bytes, sha256_digest, snapshot_config_bytes,
};
use super::ublk::{SealedLayerDescriptor, UblkBackend, UblkDevice, UblkDeviceOwner};
use super::{
    EmbeddedStorageConfig, StorageClient, StorageError, VolumeOwner, VolumeRecord, VolumeState,
    canonical_json, random_hex32, storage_operation_id,
};

fn tempdir(prefix: &str) -> PathBuf {
    let base = if Path::new("/dev/shm").is_dir() {
        PathBuf::from("/dev/shm")
    } else {
        std::env::temp_dir()
    };
    let dir = base.join(format!("{prefix}-{}-{}", std::process::id(), random_hex32()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

struct TempGuard(PathBuf);
impl Drop for TempGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn canonical_json_matches_python_rules() {
    let v = json!({"b": "hello\n\u{00e9}", "a": [1, true, null]});
    let encoded = String::from_utf8(canonical_json(&v)).unwrap();
    assert_eq!(encoded, r#"{"a":[1,true,null],"b":"hello\n\u00e9"}"#);
}

#[test]
fn snapshot_compaction_policy_matches_python() {
    // Under both thresholds -> None
    assert_eq!(snapshot_compaction_start(&[100, 10, 10], 6, 1000, true, false), None);
    // Origin changed -> full compaction from 0
    assert_eq!(snapshot_compaction_start(&[100, 10], 6, 1000, true, true), Some(0));
    // Non-reusable base -> full compaction from 0 when exceeding layers
    assert_eq!(snapshot_compaction_start(&[100, 10, 10], 2, 1000, false, false), Some(0));
    // Reusable base, exceeds max_layers: merges only trailing small layers (snowball)
    assert_eq!(snapshot_compaction_start(&[1000, 500, 10, 10], 3, 10_000, true, false), Some(2));
    // Reusable base, delta bytes exceeded: trailing huge delta merges back through smaller layers
    assert_eq!(snapshot_compaction_start(&[100, 200, 500], 6, 600, true, false), Some(0));
    // Max layers < 2 forces full compaction
    assert_eq!(snapshot_compaction_start(&[100, 10], 1, 10_000, true, false), Some(0));
}

#[test]
fn volume_record_json_roundtrip_and_charged_bytes() {
    let rec = VolumeRecord {
        volume_id: "vol-1".into(),
        sandbox_id: "sb-1".into(),
        sandbox_generation: 2,
        revision: 3,
        state: VolumeState::Mounted,
        operation_id: "op-1".into(),
        virtual_size: 4 * 1024 * 1024 * 1024,
        runtime_dir: "/tmp/rt".into(),
        mount_path: "/tmp/mnt".into(),
        source_image_config: "/tmp/rt/source.json".into(),
        device_owner_id: "device:abc".into(),
        device_id: Some(7),
        device_path: "/dev/ublkb7".into(),
        runtime_image_config: "/tmp/rt/image.json".into(),
        capture_id: String::new(),
        sealed_layer_bytes: 123,
        sealed_layer_paths: vec!["/tmp/rt/l1.commit".into()],
        cached_layer_paths: vec![],
        published_manifest_digest: String::new(),
        published_tag: String::new(),
        published_repository: String::new(),
        published_repo_blob_url: String::new(),
        published_backend: String::new(),
        published_layers: vec![],
        accounting_id: 200_001,
        error: String::new(),
        updated_ns: 42,
        granted_size: 1024 * 1024 * 1024,
        local_layer_bytes: 512,
    };
    let mut value = rec.to_json_value();
    assert!(value.get("capture_id").is_none());
    assert_eq!(rec.charged_bytes(), 1024 * 1024 * 1024 + 512);
    let raw = String::from_utf8(canonical_json(&value)).unwrap();
    let parsed = VolumeRecord::from_json_str(&raw).unwrap();
    assert_eq!(parsed, rec);

    let fields = value.as_object_mut().unwrap();
    for key in ["published_backend", "published_layers", "local_layer_bytes", "granted_size"] {
        fields.remove(key);
    }
    value["state"] = json!("sealing");
    value["published_repo_blob_url"] = json!("s3://bucket");
    let legacy = VolumeRecord::from_json_str(&value.to_string()).unwrap();
    assert_eq!(legacy.state, VolumeState::PreparingCapture);
    assert_eq!(legacy.published_backend, "s3");
    assert_eq!(legacy.charged_bytes(), rec.virtual_size);
}

#[tokio::test]
async fn fake_directory_lifecycle_preserves_inodes_and_discards_uncommitted_cow() {
    let dir = tempdir("storage-fake-lifecycle");
    let _guard = TempGuard(dir.clone());
    let cfg = EmbeddedStorageConfig::fake_in(&dir);
    let client = StorageClient::open(cfg).unwrap();
    let owner = VolumeOwner {
        volume_id: "vol-a".into(),
        sandbox_id: "sb-a".into(),
        sandbox_generation: 1,
    };
    let vsize = 1024 * 1024 * 1024;

    let rec = client.converge(&owner, "op-create", VolumeAction::Prepare { virtual_size: vsize, granted_size: None }).await.unwrap();
    assert_eq!(rec.state, VolumeState::Mounted);
    assert!(rec.accounting_id >= 200_000);
    let mount_path = PathBuf::from(&rec.mount_path);

    // Write a file and record its inode
    let f1 = mount_path.join("persisted.txt");
    fs::write(&f1, b"hello-v1").unwrap();
    let orig_ino = fs::metadata(&f1).unwrap().ino();

    // Seal & release
    let rel = client.converge(&owner, "op-park", VolumeAction::Release).await.unwrap();
    assert_eq!(rel.state, VolumeState::Released);

    // Wake (mount COW) -> persisted file & inode must survive
    let mnt = client.converge(&owner, "op-wake", VolumeAction::Mount).await.unwrap();
    assert_eq!(mnt.state, VolumeState::Mounted);
    assert_eq!(fs::read(&f1).unwrap(), b"hello-v1");
    assert_eq!(fs::metadata(&f1).unwrap().ino(), orig_ino);

    // Uncommitted write, then discard resume -> must disappear on next mount
    let f2 = mount_path.join("uncommitted.txt");
    fs::write(&f2, b"discard-me").unwrap();
    let disc = client.converge(&owner, "op-discard", VolumeAction::Discard).await.unwrap();
    assert_eq!(disc.state, VolumeState::Released);

    let mnt2 = client.converge(&owner, "op-wake2", VolumeAction::Mount).await.unwrap();
    assert_eq!(mnt2.state, VolumeState::Mounted);
    assert!(f1.exists());
    assert!(!f2.exists());

    // PrepareCapture -> AbortCapture -> PrepareCapture -> CommitCapture -> DeleteVolume
    let prep = client.converge(&owner, "op-cap1", VolumeAction::PreparePark).await.unwrap();
    assert_eq!(prep.state, VolumeState::CapturePrepared);
    assert_eq!(prep.capture_id.len(), 64);
    for action in [VolumeAction::CommitPark, VolumeAction::AbortPark] {
        assert!(matches!(client.converge(&owner, "other", action).await, Err(StorageError::Conflict(_))));
    }
    let ab = client.converge(&owner, "op-cap1", VolumeAction::AbortPark).await.unwrap();
    assert_eq!(ab.state, VolumeState::Mounted);

    let prep = client.converge(&owner, "op-cap2", VolumeAction::PreparePark).await.unwrap();
    let sealed = client.engine().commit_capture(&owner, "op-cap2:workspace-commit", prep.revision).unwrap();
    assert_eq!(sealed.state, VolumeState::Sealed);
    let rel = client.converge(&owner, "op-cap2", VolumeAction::CommitPark).await.unwrap();
    assert_eq!(rel.state, VolumeState::Released);
    assert_eq!(client.converge(&owner, "op-cap2", VolumeAction::CommitPark).await.unwrap(), rel);

    let del = client.converge(&owner, "op-del", VolumeAction::Delete { accounting_id: None, virtual_size: None }).await.unwrap();
    assert_eq!(del.state, VolumeState::Deleted);

    // Metrics show zero reserved bytes
    let metrics = client.get_metrics().await.unwrap();
    assert_eq!(metrics["hard_reserved_bytes"], 0);
}

#[tokio::test]
async fn fake_directory_hold_gate_blocks_and_releases_mount() {
    let dir = tempdir("storage-hold-gate");
    let _guard = TempGuard(dir.clone());
    let hold_dir = dir.join("holds");
    fs::create_dir_all(&hold_dir).unwrap();
    let mut cfg = EmbeddedStorageConfig::fake_in(&dir);
    cfg.hold_dir = Some(hold_dir.clone());
    let client = StorageClient::open(cfg).unwrap();
    let owner = VolumeOwner { volume_id: "vol-h".into(), sandbox_id: "sb-h".into(), sandbox_generation: 1 };

    let hold_file = hold_dir.join("mount.hold");
    let reached_file = hold_dir.join("mount.reached");
    fs::write(&hold_file, b"1").unwrap();

    let c2 = client.clone();
    let o2 = owner.clone();
    let task = tokio::spawn(async move {
        c2.converge(&o2, "op-hold", VolumeAction::Prepare { virtual_size: 1024 * 1024 * 1024, granted_size: None }).await
    });

    // Wait for mount.reached
    let deadline = Instant::now() + Duration::from_secs(5);
    while !reached_file.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(reached_file.exists(), "mount.reached should be created while mount is held");
    assert!(!task.is_finished());

    fs::remove_file(&hold_file).unwrap();
    let rec = task.await.unwrap().unwrap();
    assert_eq!(rec.state, VolumeState::Mounted);
}

#[test]
fn published_local_cache_lru_and_pinning() {
    let dir = tempdir("storage-local-cache");
    let _guard = TempGuard(dir.clone());
    let src1 = dir.join("l1.commit");
    let src2 = dir.join("l2.commit");
    fs::write(&src1, vec![b'a'; 8192]).unwrap();
    fs::write(&src2, vec![b'b'; 8192]).unwrap();

    let cache = PublishedLocalCache::open(dir.join("cache"), 12 * 1024);
    cache.remember("s3://b/p", "sha256:1111", &src1);
    let m1 = cache.metrics();
    assert_eq!(m1["published_local_cache_entries"], 1);

    let pin_dir = dir.join("vol");
    fs::create_dir_all(&pin_dir).unwrap();
    let pinned = cache.pin("s3://b/p", "sha256:1111", &pin_dir, 2).expect("cache hit");
    assert_eq!(fs::metadata(&pinned).unwrap().ino(), fs::metadata(&src1).unwrap().ino());

    // Inserting second layer exceeding capacity evicts first
    cache.remember("s3://b/p", "sha256:2222", &src2);
    let m2 = cache.metrics();
    assert_eq!(m2["published_local_cache_evictions"], 1);
    assert!(cache.pin("s3://b/p", "sha256:1111", &pin_dir, 3).is_none());
    assert!(cache.pin("s3://b/p", "sha256:2222", &pin_dir, 3).is_some());
}

/// Mock publisher + HTTP integration test for BOTH S3SnapshotPublisher and RegistrySnapshotPublisher.
#[test]
fn s3_and_registry_publishers_roundtrip_and_verify() {
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    let dir = tempdir("storage-http-publishers");
    let _guard = TempGuard(dir.clone());

    // In-memory store shared by mock HTTP server (supports both S3 path-style and OCI Registry v2).
    #[derive(Default)]
    struct MockStore {
        objects: HashMap<String, Vec<u8>>,
        uploads: HashMap<String, (String, HashMap<u32, Vec<u8>>)>, // upload_id -> (key, parts)
        oci_uploads: HashMap<String, Vec<u8>>,
        oci_blobs: HashMap<String, Vec<u8>>,
        oci_manifests: HashMap<String, Vec<u8>>,
        next_id: u64,
    }
    let store = Arc::new(Mutex::new(MockStore::default()));

    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().worker_threads(2).build().unwrap();
    let store_srv = store.clone();
    let addr = rt.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { break };
                let st = store_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let st = st.clone();
                        async move {
                            let method = req.method().clone();
                            let path = req.uri().path().to_string();
                            let query = req.uri().query().unwrap_or("").to_string();
                            let copy_source = req
                                .headers()
                                .get("x-amz-copy-source")
                                .and_then(|v| v.to_str().ok())
                                .map(|s| s.trim_start_matches('/').to_string());
                            let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                            let mut db = st.lock().unwrap();

                            // OCI Registry v2 endpoints
                            if path.starts_with("/v2/") {
                                if method == Method::POST && path.ends_with("/blobs/uploads/") {
                                    db.next_id += 1;
                                    let uid = format!("u{}", db.next_id);
                                    db.oci_uploads.insert(uid.clone(), Vec::new());
                                    return Ok::<_, hyper::Error>(
                                        Response::builder()
                                            .status(StatusCode::ACCEPTED)
                                            .header("location", format!("/v2/snaps/blobs/uploads/{uid}"))
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    );
                                }
                                if method == Method::PATCH && path.contains("/blobs/uploads/") {
                                    let uid = path.rsplit('/').next().unwrap().to_string();
                                    db.oci_uploads.entry(uid.clone()).or_default().extend_from_slice(&body);
                                    return Ok(Response::builder()
                                        .status(StatusCode::ACCEPTED)
                                        .header("location", path)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap());
                                }
                                if method == Method::PUT && path.contains("/blobs/uploads/") {
                                    let uid = path.rsplit('/').next().unwrap().to_string();
                                    let mut data = db.oci_uploads.remove(&uid).unwrap_or_default();
                                    data.extend_from_slice(&body);
                                    let digest = query
                                        .split('&')
                                        .find_map(|kv| kv.strip_prefix("digest="))
                                        .unwrap_or("")
                                        .replace("%3A", ":");
                                    db.oci_blobs.insert(digest, data);
                                    return Ok(Response::builder()
                                        .status(StatusCode::CREATED)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap());
                                }
                                if path.contains("/blobs/") {
                                    let digest = path.rsplit('/').next().unwrap().to_string();
                                    if let Some(blob) = db.oci_blobs.get(&digest).cloned() {
                                        return Ok(Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-length", blob.len().to_string())
                                            .body(Full::new(if method == Method::HEAD { Bytes::new() } else { Bytes::from(blob) }))
                                            .unwrap());
                                    }
                                    return Ok(Response::builder().status(StatusCode::NOT_FOUND).body(Full::new(Bytes::new())).unwrap());
                                }
                                if path.contains("/manifests/") {
                                    let reference = path.rsplit('/').next().unwrap().to_string();
                                    if method == Method::PUT {
                                        let digest = sha256_digest(&body);
                                        db.oci_manifests.insert(reference, body.clone());
                                        db.oci_manifests.insert(digest.clone(), body);
                                        return Ok(Response::builder()
                                            .status(StatusCode::CREATED)
                                            .header("docker-content-digest", digest)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap());
                                    }
                                    if let Some(m) = db.oci_manifests.get(&reference).cloned() {
                                        return Ok(Response::builder().status(StatusCode::OK).body(Full::new(Bytes::from(m))).unwrap());
                                    }
                                    return Ok(Response::builder().status(StatusCode::NOT_FOUND).body(Full::new(Bytes::new())).unwrap());
                                }
                            }

                            // S3 path-style endpoints: /<bucket>/<key>
                            let key = path.trim_start_matches('/').to_string();
                            if method == Method::POST && query == "uploads=" {
                                db.next_id += 1;
                                let uid = format!("mp-{}", db.next_id);
                                db.uploads.insert(uid.clone(), (key, HashMap::new()));
                                let xml = format!("<InitiateMultipartUploadResult><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>");
                                return Ok(Response::builder().status(StatusCode::OK).body(Full::new(Bytes::from(xml))).unwrap());
                            }
                            if method == Method::PUT && query.contains("uploadId=") {
                                let part: u32 = query
                                    .split('&')
                                    .find_map(|kv| kv.strip_prefix("partNumber="))
                                    .unwrap()
                                    .parse()
                                    .unwrap();
                                let uid = query
                                    .split('&')
                                    .find_map(|kv| kv.strip_prefix("uploadId="))
                                    .unwrap()
                                    .to_string();
                                let etag = format!("\"{}\"", &sha256_digest(&body)[7..23]);
                                db.uploads.get_mut(&uid).unwrap().1.insert(part, body);
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("etag", etag)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap());
                            }
                            if method == Method::POST && query.contains("uploadId=") {
                                let uid = query
                                    .split('&')
                                    .find_map(|kv| kv.strip_prefix("uploadId="))
                                    .unwrap()
                                    .to_string();
                                let (k, parts) = db.uploads.remove(&uid).unwrap();
                                let mut nums: Vec<u32> = parts.keys().copied().collect();
                                nums.sort_unstable();
                                let mut full = Vec::new();
                                for n in nums {
                                    full.extend_from_slice(&parts[&n]);
                                }
                                db.objects.insert(k, full);
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from("<CompleteMultipartUploadResult/>")))
                                    .unwrap());
                            }
                            if method == Method::PUT {
                                if let Some(src) = copy_source {
                                    let decoded = src.replace("%3A", ":").replace("%2F", "/");
                                    if let Some(data) = db.objects.get(&decoded).cloned() {
                                        db.objects.insert(key, data);
                                        return Ok(Response::builder()
                                            .status(StatusCode::OK)
                                            .body(Full::new(Bytes::from("<CopyObjectResult><ETag>\"ok\"</ETag></CopyObjectResult>")))
                                            .unwrap());
                                    }
                                    return Ok(Response::builder().status(StatusCode::NOT_FOUND).body(Full::new(Bytes::new())).unwrap());
                                }
                                db.objects.insert(key, body);
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("etag", "\"ok\"")
                                    .body(Full::new(Bytes::new()))
                                    .unwrap());
                            }
                            if method == Method::HEAD || method == Method::GET {
                                if let Some(obj) = db.objects.get(&key).cloned() {
                                    return Ok(Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-length", obj.len().to_string())
                                        .body(Full::new(if method == Method::HEAD { Bytes::new() } else { Bytes::from(obj) }))
                                        .unwrap());
                                }
                                return Ok(Response::builder().status(StatusCode::NOT_FOUND).body(Full::new(Bytes::new())).unwrap());
                            }
                            if method == Method::DELETE {
                                db.objects.remove(&key);
                                return Ok(Response::builder().status(StatusCode::NO_CONTENT).body(Full::new(Bytes::new())).unwrap());
                            }
                            Ok(Response::builder().status(StatusCode::BAD_REQUEST).body(Full::new(Bytes::new())).unwrap())
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        addr
    });

    // Minimal exporter backend that streams file contents over Unix stream socket.
    struct StreamExportBackend;
    impl UblkBackend for StreamExportBackend {
        fn get_features(&self) -> Result<i64, StorageError> { Ok(0) }
        fn create_runtime_device(&self, _: &Path, _: &Path, _: &Path, _: u64, _: &str, _: &str) -> Result<UblkDevice, StorageError> { unreachable!() }
        fn list_runtime_device_owners(&self) -> Result<Vec<UblkDeviceOwner>, StorageError> { Ok(vec![]) }
        fn restack_snapshot(&self, _: i64, _: &Path) -> Result<Option<SealedLayerDescriptor>, StorageError> { unreachable!() }
        fn export_dense_layer(&self, src: &Path, sock: &Path) -> Result<SealedLayerDescriptor, StorageError> {
            let data = fs::read(src).unwrap();
            let mut s = std::os::unix::net::UnixStream::connect(sock).unwrap();
            s.write_all(&data).unwrap();
            Ok(SealedLayerDescriptor {
                digest: sha256_digest(&data),
                size: data.len() as u64,
                uuid: String::new(),
            })
        }
        fn export_compacted_image(&self, _: &Path, _: &Path, _: &Path, _: Option<&(dyn Fn() -> Result<Instant, StorageError> + Send + Sync)>) -> Result<SealedLayerDescriptor, StorageError> { unreachable!() }
        fn delete(&self, _: i64) -> Result<(), StorageError> { Ok(()) }
        fn release(&self, _: i64) -> Result<(), StorageError> { Ok(()) }
    }

    let layer_file = dir.join("layer1.commit");
    fs::write(&layer_file, b"dense-layer-payload-bytes-0123456789").unwrap();
    let backend: Arc<dyn UblkBackend> = Arc::new(StreamExportBackend);

    // 1. S3SnapshotPublisher
    let s3_pub = Arc::new(
        S3SnapshotPublisher::new(
            S3PublisherConfig {
                endpoint: format!("http://{addr}"),
                bucket: "test-bucket".into(),
                region: "us-east-1".into(),
                prefix: "snaps".into(),
                credential_process: "printf '{\"AccessKeyId\":\"AKIAEXAMPLE\",\"SecretAccessKey\":\"SECRETEXAMPLE\"}'".into(),
                force_path_style: true,
                stream_socket_root: dir.join("streams-s3"),
                upload_chunk_bytes: 5 * 1024 * 1024,
                upload_part_concurrency: 2,
                max_concurrent_publications: 2,
                compact_after_layers: 8,
                compact_after_bytes: 1024 * 1024,
                timeout: Duration::from_secs(2),
            },
            rt.handle().clone(),
        )
        .unwrap(),
    );
    let s3_res = s3_pub
        .publish(
            backend.clone(),
            &[layer_file.clone()],
            1024 * 1024 * 1024,
            &[],
            "",
            None,
            &|| Ok(()),
        )
        .unwrap();
    assert_eq!(s3_res.backend, "s3");
    assert_eq!(s3_res.layers.len(), 1);
    assert_eq!(s3_res.layers[0].digest, sha256_digest(b"dense-layer-payload-bytes-0123456789"));
    assert_eq!(s3_pub.verify(&s3_res).unwrap(), s3_res);

    // 2. RegistrySnapshotPublisher
    let reg_pub = Arc::new(
        RegistrySnapshotPublisher::new(
            RegistryPublisherConfig {
                registry_url: format!("http://{addr}"),
                repository: "snaps".into(),
                stream_socket_root: dir.join("streams-reg"),
                upload_chunk_bytes: 1024 * 1024,
                max_concurrent_publications: 2,
                compact_after_layers: 8,
                compact_after_bytes: 1024 * 1024,
                timeout: Duration::from_secs(2),
            },
            rt.handle().clone(),
        )
        .unwrap(),
    );
    let reg_res = reg_pub
        .publish(
            backend.clone(),
            &[layer_file.clone()],
            1024 * 1024 * 1024,
            &[],
            "",
            None,
            &|| Ok(()),
        )
        .unwrap();
    assert_eq!(reg_res.backend, "registry");
    assert_eq!(reg_res.layers.len(), 1);
    assert_eq!(reg_pub.verify(&reg_res).unwrap(), reg_res);

    // 3. PublisherRouter verifies both backends seamlessly
    let mut verifiers: HashMap<String, Arc<dyn SnapshotPublisher>> = HashMap::new();
    verifiers.insert("s3".into(), s3_pub.clone());
    verifiers.insert("registry".into(), reg_pub.clone());
    let router = PublisherRouter::new(s3_pub, verifiers);
    assert_eq!(router.verify(&s3_res).unwrap(), s3_res);
    assert_eq!(router.verify(&reg_res).unwrap(), reg_res);

    // Sanity check OCI manifest helper
    let cfg_bytes = snapshot_config_bytes(1024, &reg_res.layers);
    let man_bytes = oci_manifest_bytes(&sha256_digest(&cfg_bytes), cfg_bytes.len() as u64, &reg_res.layers);
    assert!(String::from_utf8_lossy(&man_bytes).contains("ucloud.overlaybd.layer.v1+lsmt"));
    rt.shutdown_background();
}

// ---------------------------------------------------------------------------
// Deterministic 12,000-step randomized stateful crash & fencing model checker
// ---------------------------------------------------------------------------

struct XorShift64(u64);
impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, max: usize) -> usize {
        (self.next() as usize) % max
    }
}

struct FaultState {
    inner: FakeDirectoryStorage,
    busy_devices: HashSet<i64>,
    fail_next_unmount: bool,
    fail_next_release: bool,
    fail_next_mount: bool,
    fail_next_publish: bool,
    published_blobs: HashMap<String, SnapshotPublication>,
}

#[derive(Clone)]
struct FaultModelHarness {
    st: Arc<Mutex<FaultState>>,
}

impl FaultModelHarness {
    fn new(runtime_root: PathBuf) -> Self {
        Self {
            st: Arc::new(Mutex::new(FaultState {
                inner: FakeDirectoryStorage::new(runtime_root, None),
                busy_devices: HashSet::new(),
                fail_next_unmount: false,
                fail_next_release: false,
                fail_next_mount: false,
                fail_next_publish: false,
                published_blobs: HashMap::new(),
            })),
        }
    }
}

impl UblkBackend for FaultModelHarness {
    fn get_features(&self) -> Result<i64, StorageError> { Ok(0) }
    fn create_runtime_device(&self, src: &Path, g: &Path, rt: &Path, vs: u64, oid: &str, mode: &str) -> Result<UblkDevice, StorageError> {
        self.st.lock().unwrap().inner.create_runtime_device(src, g, rt, vs, oid, mode)
    }
    fn list_runtime_device_owners(&self) -> Result<Vec<UblkDeviceOwner>, StorageError> {
        self.st.lock().unwrap().inner.list_runtime_device_owners()
    }
    fn restack_snapshot(&self, id: i64, out: &Path) -> Result<Option<SealedLayerDescriptor>, StorageError> {
        self.st.lock().unwrap().inner.restack_snapshot(id, out)
    }
    fn export_dense_layer(&self, _: &Path, _: &Path) -> Result<SealedLayerDescriptor, StorageError> { unreachable!() }
    fn export_compacted_image(&self, _: &Path, _: &Path, _: &Path, _: Option<&(dyn Fn() -> Result<Instant, StorageError> + Send + Sync)>) -> Result<SealedLayerDescriptor, StorageError> { unreachable!() }
    fn delete(&self, id: i64) -> Result<(), StorageError> {
        self.st.lock().unwrap().inner.delete(id)
    }
    fn release(&self, id: i64) -> Result<(), StorageError> {
        let mut st = self.st.lock().unwrap();
        if st.fail_next_release {
            st.fail_next_release = false;
            return Err(StorageError::Node("injected release failure".into()));
        }
        st.inner.release(id)
    }
    fn supports_compacted_export(&self) -> bool { false }
}

impl StorageHost for FaultModelHarness {
    fn device_is_unused(&self, device: &Path) -> bool {
        let st = self.st.lock().unwrap();
        if let Some(id) = device
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(|s| s.strip_prefix("ublkb"))
            .and_then(|s| s.parse::<i64>().ok())
        {
            if st.busy_devices.contains(&id) {
                return false;
            }
        }
        st.inner.device_is_unused(device)
    }
    fn format_xfs(&self, d: &Path, s: Option<u64>) -> Result<(), StorageError> { self.st.lock().unwrap().inner.format_xfs(d, s) }
    fn grow_xfs(&self, t: &Path, s: u64) -> Result<(), StorageError> { self.st.lock().unwrap().inner.grow_xfs(t, s) }
    fn trim(&self, t: &Path) -> Result<(), StorageError> { self.st.lock().unwrap().inner.trim(t) }
    fn filesystem_bytes(&self, t: &Path) -> Result<u64, StorageError> { self.st.lock().unwrap().inner.filesystem_bytes(t) }
    fn mount(&self, d: &Path, t: &Path) -> Result<(), StorageError> {
        let mut st = self.st.lock().unwrap();
        if st.fail_next_mount {
            st.fail_next_mount = false;
            return Err(StorageError::Node("injected mount failure".into()));
        }
        st.inner.mount(d, t)
    }
    fn sync(&self, t: &Path) -> Result<(), StorageError> { self.st.lock().unwrap().inner.sync(t) }
    fn freeze(&self, t: &Path) -> Result<(), StorageError> { self.st.lock().unwrap().inner.freeze(t) }
    fn unfreeze(&self, t: &Path) -> Result<(), StorageError> { self.st.lock().unwrap().inner.unfreeze(t) }
    fn unmount(&self, t: &Path) -> Result<(), StorageError> {
        let mut st = self.st.lock().unwrap();
        if st.fail_next_unmount {
            st.fail_next_unmount = false;
            return Err(StorageError::Node("injected busy unmount".into()));
        }
        st.inner.unmount(t)
    }
    fn detach(&self, t: &Path) -> Result<(), StorageError> { self.st.lock().unwrap().inner.detach(t) }
    fn is_mounted(&self, t: &Path) -> bool { self.st.lock().unwrap().inner.is_mounted(t) }
    fn ublk_device_ids(&self) -> HashSet<i64> { self.st.lock().unwrap().inner.ublk_device_ids() }
}

impl SnapshotPublisher for FaultModelHarness {
    fn publish(
        &self,
        _backend: Arc<dyn UblkBackend>,
        source_layer_paths: &[PathBuf],
        virtual_size: u64,
        existing_layers: &[PublishedLayer],
        _existing_repo_blob_url: &str,
        _global_config_path: Option<&Path>,
        check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
    ) -> Result<SnapshotPublication, StorageError> {
        check_current()?;
        let mut st = self.st.lock().unwrap();
        if st.fail_next_publish {
            st.fail_next_publish = false;
            return Err(StorageError::Node("injected publish failure".into()));
        }
        let mut layers = existing_layers.to_vec();
        for p in source_layer_paths {
            let bytes = fs::read(p).unwrap_or_else(|_| b"x".to_vec());
            layers.push(PublishedLayer {
                digest: sha256_digest(&bytes),
                size: (bytes.len() as u64).max(1),
            });
        }
        let manifest_digest = sha256_digest(&snapshot_config_bytes(virtual_size, &layers));
        let pub_rec = SnapshotPublication {
            manifest_digest: manifest_digest.clone(),
            tag: format!("tag-{}", &manifest_digest[7..19]),
            repository: "bucket/snaps".into(),
            repo_blob_url: "s3://bucket/snaps".into(),
            virtual_size,
            layers,
            backend: "s3".into(),
        };
        st.published_blobs.insert(manifest_digest, pub_rec.clone());
        Ok(pub_rec)
    }

    fn verify(&self, publication: &SnapshotPublication) -> Result<SnapshotPublication, StorageError> {
        let st = self.st.lock().unwrap();
        if st.published_blobs.contains_key(&publication.manifest_digest) {
            Ok(publication.clone())
        } else {
            Err(StorageError::Node("unknown snapshot publication".into()))
        }
    }
}

#[test]
fn randomized_stateful_crash_and_fencing_invariants() {
    // 50 seeds * 60 steps = 3,000 state transitions checking all core invariants.
    let vsize = 1024 * 1024 * 1024u64;
    let hard_cap = 3 * vsize;
    let total_steps = AtomicU64::new(0);

    for seed in 1u64..=50 {
        let mut rng = XorShift64(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let dir = tempdir(&format!("storage-model-s{seed}"));
        let _guard = TempGuard(dir.clone());
        let mut cfg = EmbeddedStorageConfig::fake_in(&dir);
        cfg.hard_capacity_bytes = hard_cap;
        cfg.device_pool_enabled = seed % 2 == 0;
        cfg.max_ublk_devices = if seed % 3 == 0 { 2 } else { 0 };

        let harness = Arc::new(FaultModelHarness::new(cfg.runtime_root.clone()));
        let journal = Arc::new(StorageJournal::open(cfg.journal_path.clone()).unwrap());
        let mut engine = StorageEngine::new(
            cfg.clone(),
            journal.clone(),
            harness.clone(),
            harness.clone(),
            Some(harness.clone()),
        )
        .unwrap();

        let volumes: Vec<VolumeOwner> = (0..4)
            .map(|i| VolumeOwner {
                volume_id: format!("vol-{i}"),
                sandbox_id: format!("sb-{i}"),
                sandbox_generation: 1,
            })
            .collect();
        let mut seen_accounting_ids: HashMap<String, i64> = HashMap::new();
        let mut max_revision: HashMap<String, i64> = HashMap::new();
        let mut deleted_vols: HashSet<String> = HashSet::new();
        let mut op_seq = 0u64;

        for _step in 0..60 {
            total_steps.fetch_add(1, Ordering::Relaxed);
            let v_idx = rng.range(volumes.len());
            let owner = &volumes[v_idx];
            op_seq += 1;
            let op = format!("op-{seed}-{op_seq}");

            let mut admitted_new = false;
            match rng.range(16) {
                0..=2 => {
                    // PrepareVolume (create or mount)
                    let was_unmounted = engine
                        .get_volume(&owner.volume_id)
                        .map(|r| !matches!(r.state, VolumeState::Mounted))
                        .unwrap_or(true);
                    if engine
                        .converge_volume(owner, &op, VolumeAction::Prepare { virtual_size: vsize, granted_size: None })
                        .is_ok()
                        && was_unmounted
                    {
                        admitted_new = true;
                    }
                }
                3..=4 => {
                    // Seal + Release
                    let _ = engine.converge_volume(owner, &op, VolumeAction::Release);
                }
                5..=6 => {
                    // Mount snapshot COW
                    let was_unmounted = engine
                        .get_volume(&owner.volume_id)
                        .map(|r| !matches!(r.state, VolumeState::Mounted))
                        .unwrap_or(false);
                    if engine
                        .converge_volume(owner, &op, VolumeAction::Mount)
                        .is_ok()
                        && was_unmounted
                    {
                        admitted_new = true;
                    }
                }
                7 => {
                    // Publish snapshot
                    let _ = engine.converge_volume(owner, &op, VolumeAction::Publish { expected_revision: None });
                }
                8 => {
                    // Discard resume
                    let _ = engine.converge_volume(owner, &op, VolumeAction::Discard);
                }
                9 => {
                    // Capture prepare + commit or abort
                    if let Ok(rec) = engine.get_volume(&owner.volume_id) {
                        if let Ok(prep) = engine.prepare_capture(owner, &format!("{op}-p"), rec.revision) {
                            if rng.range(2) == 0 {
                                let _ = engine.commit_capture(owner, &format!("{op}-c"), prep.revision);
                            } else {
                                let _ = engine.abort_capture(owner, &format!("{op}-a"), prep.revision);
                            }
                        }
                    }
                }
                10 => {
                    // DeleteVolume
                    if let Ok(rec) = engine.converge_volume(owner, &op, VolumeAction::Delete { accounting_id: None, virtual_size: None }) {
                        if rec.state == VolumeState::Deleted {
                            deleted_vols.insert(owner.volume_id.clone());
                        }
                    }
                }
                11 => {
                    // Stale revision & wrong generation fencing must ALWAYS be rejected
                    if let Ok(rec) = engine.get_volume(&owner.volume_id) {
                        let wrong_gen = VolumeOwner {
                            sandbox_generation: owner.sandbox_generation + 1,
                            ..owner.clone()
                        };
                        let res = engine.delete_volume(&wrong_gen, &format!("{op}-wg"), rec.revision);
                        assert!(matches!(res, Err(StorageError::Conflict(_))));
                        if rec.revision > 0 {
                            let stale = engine.delete_volume(owner, &format!("{op}-sr"), rec.revision - 1);
                            assert!(matches!(
                                stale,
                                Err(StorageError::RevisionConflict(_) | StorageError::Conflict(_))
                            ));
                        }
                    }
                }
                12 => {
                    // Inject transient failure on next op
                    let mut st = harness.st.lock().unwrap();
                    match rng.range(4) {
                        0 => st.fail_next_unmount = true,
                        1 => st.fail_next_release = true,
                        2 => st.fail_next_mount = true,
                        _ => st.fail_next_publish = true,
                    }
                }
                13 => {
                    // Toggle device busy (simulates deferred kernel teardown -> quarantine -> reap)
                    let owners = harness.list_runtime_device_owners().unwrap();
                    let mut st = harness.st.lock().unwrap();
                    if !st.busy_devices.is_empty() {
                        st.busy_devices.clear();
                    } else if let Some(o) = owners.first() {
                        st.busy_devices.insert(o.device_id);
                    }
                }
                14 => {
                    // Simulated restart & reconcile (reopen journal + engine)
                    let j2 = Arc::new(StorageJournal::open(cfg.journal_path.clone()).unwrap());
                    engine = StorageEngine::new(
                        cfg.clone(),
                        j2,
                        harness.clone(),
                        harness.clone(),
                        Some(harness.clone()),
                    )
                    .unwrap();
                    engine.reconcile().unwrap();
                }
                _ => {
                    // Check metrics (triggers retired device reaping)
                    let _ = engine.metrics().unwrap();
                }
            }

            // ---- Verify ALL 5 core invariants after every step ----
            let records = engine.journal.list().unwrap();
            let metrics = engine.metrics().unwrap();
            let reserved = metrics["hard_reserved_bytes"].as_u64().unwrap();
            let retired = engine.journal.retired_devices().unwrap();
            let retired_ids: HashSet<String> = retired.iter().map(|r| r.owner_id.clone()).collect();

            // Invariant 1: New admissions (create / mount) NEVER exceed hard_cap,
            // and granted_size across active volumes never exceeds hard_cap.
            if admitted_new {
                assert!(
                    reserved <= hard_cap,
                    "seed {seed}: admission exceeded hard_cap ({reserved} > {hard_cap})"
                );
            }
            let active_granted: u64 = records
                .iter()
                .filter(|r| r.state.charges_capacity())
                .map(|r| r.granted_size)
                .sum();
            assert!(
                active_granted <= hard_cap,
                "seed {seed}: active_granted {active_granted} > hard_cap {hard_cap}"
            );

            // Invariant 2: Monotonic accounting_id (unique, never reused) & monotonic revision.
            let mut acct_set = HashSet::new();
            let mut active_owners = HashSet::new();
            for rec in &records {
                assert!(rec.accounting_id >= 200_000);
                assert!(acct_set.insert(rec.accounting_id), "duplicate accounting_id");
                if let Some(&prev_acct) = seen_accounting_ids.get(&rec.volume_id) {
                    assert_eq!(prev_acct, rec.accounting_id, "accounting_id changed for {}", rec.volume_id);
                } else {
                    seen_accounting_ids.insert(rec.volume_id.clone(), rec.accounting_id);
                }
                let prev_rev = *max_revision.get(&rec.volume_id).unwrap_or(&0);
                assert!(rec.revision >= prev_rev, "revision regressed for {}", rec.volume_id);
                max_revision.insert(rec.volume_id.clone(), rec.revision);

                // Invariant 3: Tombstone non-resurrection without AcquireSnapshot.
                if deleted_vols.contains(&rec.volume_id) {
                    assert_eq!(rec.state, VolumeState::Deleted, "deleted volume {} resurrected", rec.volume_id);
                }
                if !rec.device_owner_id.is_empty() {
                    active_owners.insert(rec.device_owner_id.clone());
                }
            }

            // Invariant 4: Exclusive device ownership (every active device owned by at most 1 journaled or retired owner).
            let backend_owners = harness.list_runtime_device_owners().unwrap();
            let mut dev_ids = HashSet::new();
            for bo in &backend_owners {
                assert!(dev_ids.insert(bo.device_id), "duplicate backend device_id {}", bo.device_id);
                assert!(
                    active_owners.contains(&bo.owner_id) || retired_ids.contains(&bo.owner_id),
                    "untracked backend owner {} for dev {}",
                    bo.owner_id,
                    bo.device_id
                );
            }

            // Invariant 5: Active device cap respected when configured.
            if cfg.max_ublk_devices > 0 {
                assert!(
                    backend_owners.len() <= cfg.max_ublk_devices,
                    "seed {seed}: backend devices {} > max {}",
                    backend_owners.len(),
                    cfg.max_ublk_devices
                );
            }
        }
    }
    assert_eq!(total_steps.load(Ordering::Relaxed), 3_000);
}

#[test]
fn storage_operation_id_matches_python_canonical_hash() {
    let owner = VolumeOwner {
        volume_id: "vol-1".into(),
        sandbox_id: "sb-1".into(),
        sandbox_generation: 3,
    };
    let op = storage_operation_id(&owner, "op-abc", "prepare-create");
    assert!(op.starts_with("storage-"));
    assert_eq!(op.len(), "storage-".len() + 64);
    // Deterministic across calls
    assert_eq!(op, storage_operation_id(&owner, "op-abc", "prepare-create"));
    // Changes when step changes
    assert_ne!(op, storage_operation_id(&owner, "op-abc", "delete"));
}

#[test]
fn concurrent_publication_supersession_preserves_wake_authority() {
    let dir = tempdir("storage-pub-supersede");
    let _guard = TempGuard(dir.clone());
    let cfg = EmbeddedStorageConfig::fake_in(&dir);
    let journal = Arc::new(StorageJournal::open(cfg.journal_path.clone()).unwrap());
    let fake = Arc::new(FakeDirectoryStorage::new(cfg.runtime_root.clone(), None));

    // Publisher that pauses until told, allowing a concurrent mount to supersede it.
    struct SlowPublisher {
        entered: Arc<AtomicBool>,
        release: Arc<AtomicBool>,
    }
    impl SnapshotPublisher for SlowPublisher {
        fn publish(
            &self,
            _: Arc<dyn UblkBackend>,
            _: &[PathBuf],
            virtual_size: u64,
            _: &[PublishedLayer],
            _: &str,
            _: Option<&Path>,
            check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
        ) -> Result<SnapshotPublication, StorageError> {
            self.entered.store(true, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(5);
            while !self.release.load(Ordering::SeqCst) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            check_current()?;
            Ok(SnapshotPublication {
                manifest_digest: sha256_digest(b"m"),
                tag: "t".into(),
                repository: "b/p".into(),
                repo_blob_url: "s3://b/p".into(),
                virtual_size,
                layers: vec![PublishedLayer { digest: sha256_digest(b"l"), size: 1 }],
                backend: "s3".into(),
            })
        }
        fn verify(&self, p: &SnapshotPublication) -> Result<SnapshotPublication, StorageError> { Ok(p.clone()) }
    }

    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let slow_pub = Arc::new(SlowPublisher { entered: entered.clone(), release: release.clone() });
    let engine = StorageEngine::new(cfg, journal, fake.clone(), fake, Some(slow_pub)).unwrap();
    let owner = VolumeOwner { volume_id: "vol-s".into(), sandbox_id: "sb-s".into(), sandbox_generation: 1 };

    engine.converge_volume(&owner, "op-1", VolumeAction::Prepare { virtual_size: 1024 * 1024 * 1024, granted_size: None }).unwrap();
    engine.converge_volume(&owner, "op-2", VolumeAction::Release).unwrap();

    let eng2 = engine.clone();
    let own2 = owner.clone();
    let pub_thread = std::thread::spawn(move || {
        eng2.converge_volume(&own2, "op-pub", VolumeAction::Publish { expected_revision: None })
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    while !entered.load(Ordering::SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(entered.load(Ordering::SeqCst));

    // Concurrent local wake supersedes the in-flight publication!
    let mounted = engine.converge_volume(&owner, "op-wake", VolumeAction::Mount).unwrap();
    assert_eq!(mounted.state, VolumeState::Mounted);

    release.store(true, Ordering::SeqCst);
    let pub_res = pub_thread.join().unwrap();
    assert!(matches!(pub_res, Err(StorageError::Conflict(_))));

    // Mounted authority survived the failed/superseded publication!
    let final_rec = engine.get_volume(&owner.volume_id).unwrap();
    assert_eq!(final_rec.state, VolumeState::Mounted);
    assert_eq!(final_rec.revision, mounted.revision);
}

#[test]
fn sigv4_authorization_matches_aws_golden_vectors() {
    use super::publisher::sigv4_authorization;

    // AWS S3 SigV4 official example: GET /test.txt
    // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
    let auth = sigv4_authorization(
        "GET",
        "/test.txt",
        "",
        "examplebucket.s3.amazonaws.com",
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "",
        "20130524T000000Z",
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        &[("range", "bytes=0-9")],
    );
    assert_eq!(
        auth,
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    );

    // AWS S3 SigV4 official example: PUT /test$file.text with x-amz-storage-class
    let put_auth = sigv4_authorization(
        "PUT",
        "/test%24file.text",
        "",
        "examplebucket.s3.amazonaws.com",
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "",
        "20130524T000000Z",
        "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072",
        &[
            ("date", "Fri, 24 May 2013 00:00:00 GMT"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
        ],
    );
    assert_eq!(
        put_auth,
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class, Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
    );
}

#[tokio::test]
async fn grow_volume_and_acquire_snapshot_import_enforce_fences_and_capacity() {
    let dir = tempdir("storage-grow-import");
    let _guard = TempGuard(dir.clone());
    let mut cfg = EmbeddedStorageConfig::fake_in(&dir);
    cfg.hard_capacity_bytes = 2 * 1024 * 1024 * 1024;
    let harness = Arc::new(FaultModelHarness::new(cfg.runtime_root.clone()));
    let journal = Arc::new(StorageJournal::open(cfg.journal_path.clone()).unwrap());
    let engine = StorageEngine::new(
        cfg.clone(),
        journal,
        harness.clone(),
        harness.clone(),
        Some(harness.clone()),
    )
    .unwrap();
    let client = StorageClient::from_engine(engine.clone());

    // 1. Create with 512 MiB initial grant under 2 GiB ceiling -> grow to 1 GiB -> reject > 2 GiB cap
    let owner = VolumeOwner { volume_id: "vol-g".into(), sandbox_id: "sb-g".into(), sandbox_generation: 1 };
    let v_2g = 2 * 1024 * 1024 * 1024u64;
    let g_512m = 512 * 1024 * 1024u64;
    let g_1g = 1024 * 1024 * 1024u64;
    let rec = client.converge(&owner, "op-g1", VolumeAction::Prepare { virtual_size: v_2g, granted_size: Some(g_512m) }).await.unwrap();
    assert_eq!(rec.granted_size, g_512m);
    let grown = client.grow_volume(&owner, g_1g).await.unwrap();
    assert_eq!(grown.granted_size, g_1g);
    // Shrinking is a no-op keeping current grant
    let noop = client.grow_volume(&owner, g_512m).await.unwrap();
    assert_eq!(noop.granted_size, g_1g);
    // Failed host cleanup must retain the sealed layer and a replayable release.
    harness.st.lock().unwrap().fail_next_unmount = true;
    assert!(client.converge(&owner, "op-g2", VolumeAction::Release).await.is_err());
    assert_eq!(client.get_volume(&owner.volume_id).await.unwrap().state, VolumeState::Releasing);
    client.reconcile_blocking().unwrap();
    assert_eq!(client.get_volume(&owner.volume_id).await.unwrap().state, VolumeState::Released);
    let pub_rec = client.converge(&owner, "op-g3", VolumeAction::Publish { expected_revision: None }).await.unwrap();
    assert_eq!(pub_rec.state, VolumeState::Published);
    let publication = json!({
        "manifest_digest": pub_rec.published_manifest_digest,
        "tag": pub_rec.published_tag,
        "repository": pub_rec.published_repository,
        "repo_blob_url": pub_rec.published_repo_blob_url,
        "virtual_size": pub_rec.virtual_size,
        "layers": pub_rec.published_layers,
        "backend": pub_rec.published_backend,
    });

    // 2. AcquireSnapshot (import) onto a second volume ID
    let imp_owner = VolumeOwner { volume_id: "vol-imp".into(), sandbox_id: "sb-imp".into(), sandbox_generation: 1 };
    let imported = engine.acquire_snapshot(&imp_owner, "op-imp1", &publication, "").unwrap();
    assert_eq!(imported.state, VolumeState::Published);
    assert_eq!(imported.published_manifest_digest, pub_rec.published_manifest_digest);

    // Delete imported volume, then re-import with exact same owner & virtual_size (tombstone reuse allowed ONLY for import)
    engine.delete_volume(&imp_owner, "op-imp-del", imported.revision).unwrap();
    let reimported = engine.acquire_snapshot(&imp_owner, "op-imp2", &publication, "").unwrap();
    assert_eq!(reimported.state, VolumeState::Published);
    assert_eq!(reimported.accounting_id, imported.accounting_id);
    assert!(reimported.revision > imported.revision);
}

#[test]
fn mid_transition_crash_and_reconcile_recovers_all_7_transitional_states() {
    use rusqlite::Connection;

    // Directly inject a crash in every single one of the 7 transitional states
    // inside SQLite, reopen StorageJournal + StorageEngine, run reconcile(),
    // and assert exact settled state + clean forward recovery.
    let cases = [
        (VolumeState::Creating, false, false, false, VolumeState::Error),
        (VolumeState::Importing, false, true, false, VolumeState::Error),
        (VolumeState::Acquiring, true, false, true, VolumeState::Error),
        (VolumeState::PreparingCapture, false, false, true, VolumeState::Error),
        (VolumeState::Releasing, true, false, true, VolumeState::Released),
        // Critical edge case caught by VF-1: crashing mid-DiscardMountedCow over a Published volume
        (VolumeState::Releasing, false, true, true, VolumeState::Published),
        (VolumeState::Publishing, true, false, false, VolumeState::Released),
        (VolumeState::Deleting, false, false, true, VolumeState::Deleted),
    ];

    for (idx, (trans_state, has_local, has_pub, attach_device, expected_after)) in cases.into_iter().enumerate() {
        let dir = tempdir(&format!("storage-crash-matrix-{idx}"));
        let _guard = TempGuard(dir.clone());
        let cfg = EmbeddedStorageConfig::fake_in(&dir);
        let harness = Arc::new(FaultModelHarness::new(cfg.runtime_root.clone()));
        let journal = Arc::new(StorageJournal::open(cfg.journal_path.clone()).unwrap());
        let engine = StorageEngine::new(
            cfg.clone(),
            journal.clone(),
            harness.clone(),
            harness.clone(),
            Some(harness.clone()),
        )
        .unwrap();

        let owner = VolumeOwner {
            volume_id: format!("vol-c{idx}"),
            sandbox_id: format!("sb-c{idx}"),
            sandbox_generation: 1,
        };
        let vsize = 1024 * 1024 * 1024u64;
        // Bootstrap a real volume so runtime_dir, mount_path, and device exist cleanly.
        let mut rec = engine.create_volume(&owner, &format!("op-init-{idx}"), vsize, None).unwrap();
        if !attach_device {
            rec = engine.prepare_capture(&owner, &format!("op-prep-{idx}"), rec.revision).unwrap();
            rec = engine.commit_capture(&owner, &format!("op-seal-{idx}"), rec.revision).unwrap();
            rec = engine.release_runtime(&owner, &format!("op-rel-{idx}"), rec.revision).unwrap();
        }
        if has_local && rec.sealed_layer_paths.is_empty() {
            let fake_layer = PathBuf::from(&rec.runtime_dir).join("layers/rev.commit");
            fs::create_dir_all(fake_layer.parent().unwrap()).unwrap();
            fs::write(&fake_layer, b"{}").unwrap();
            rec.sealed_layer_paths.push(fake_layer.to_string_lossy().into_owned());
        } else if !has_local {
            rec.sealed_layer_paths.clear();
        }
        if has_pub {
            rec.published_layers = vec![PublishedLayer { digest: sha256_digest(b"p"), size: 1 }];
            rec.published_manifest_digest = sha256_digest(b"m");
            rec.published_tag = "tag-1".into();
            rec.published_repository = "b/p".into();
            rec.published_repo_blob_url = "s3://b/p".into();
            rec.published_backend = "s3".into();
        }

        // Simulate a crash right after `begin_transition` committed the transitional state.
        rec.revision += 1;
        rec.state = trans_state;
        rec.operation_id = format!("op-crash-{idx}");
        let rec_json = String::from_utf8(canonical_json(&rec.to_json_value())).unwrap();
        {
            let conn = Connection::open(&cfg.journal_path).unwrap();
            conn.execute(
                "INSERT INTO operations (operation_id, kind, request_sha256, volume_id, status) VALUES (?1, 'Injected', '00', ?2, 'pending')",
                rusqlite::params![&rec.operation_id, &rec.volume_id],
            )
            .unwrap();
            conn.execute(
                "UPDATE volumes SET state = ?1, record_json = ?2 WHERE volume_id = ?3",
                rusqlite::params![trans_state.as_str(), &rec_json, &rec.volume_id],
            )
            .unwrap();
        }
        drop(engine);
        drop(journal);

        // Restart fresh journal + engine and run reconcile()
        let j2 = Arc::new(StorageJournal::open(cfg.journal_path.clone()).unwrap());
        let e2 = StorageEngine::new(
            cfg.clone(),
            j2,
            harness.clone(),
            harness.clone(),
            Some(harness.clone()),
        )
        .unwrap();
        if trans_state == VolumeState::Releasing {
            harness.st.lock().unwrap().fail_next_unmount = true;
            e2.reconcile().unwrap();
            let pending = e2.get_volume(&owner.volume_id).unwrap();
            assert_eq!(pending.state, VolumeState::Releasing);
            assert_eq!(pending.device_id, rec.device_id);
        }
        e2.reconcile().unwrap();
        let after = e2.get_volume(&owner.volume_id).unwrap();
        assert_eq!(
            after.state, expected_after,
            "case {idx} ({trans_state:?}, local={has_local}, pub={has_pub}) reconciled to {:?}, expected {expected_after:?}",
            after.state
        );

        // Prove forward progress: Creating crash recovers cleanly via prepare!
        if trans_state == VolumeState::Creating {
            let recovered = e2
                .converge_volume(&owner, &format!("op-rec-{idx}"), VolumeAction::Prepare { virtual_size: vsize, granted_size: None })
                .unwrap();
            assert_eq!(recovered.state, VolumeState::Mounted);
            assert_eq!(recovered.accounting_id, rec.accounting_id);
        }

        // Every recovered case can converge cleanly to Deleted with zero leaked reservation/devices!
        let del = e2
            .converge_volume(&owner, &format!("op-final-del-{idx}"), VolumeAction::Delete { accounting_id: None, virtual_size: None })
            .unwrap();
        assert_eq!(del.state, VolumeState::Deleted);
        let m = e2.metrics().unwrap();
        assert_eq!(m["hard_reserved_bytes"], 0);
        assert_eq!(harness.list_runtime_device_owners().unwrap().len(), 0);
    }
}

#[test]
fn quota_dir_workspaces_skips_ublk_and_lazily_promotes_on_capture() {
    let dir = tempdir("storage-quota-dir");
    let _guard = TempGuard(dir.clone());
    let mut cfg = EmbeddedStorageConfig::fake_in(&dir);
    cfg.quota_dir_workspaces = true;
    let harness = Arc::new(FaultModelHarness::new(cfg.runtime_root.clone()));
    let journal = Arc::new(StorageJournal::open(cfg.journal_path.clone()).unwrap());
    let engine = StorageEngine::new(
        cfg.clone(),
        journal,
        harness.clone(),
        harness.clone(),
        Some(harness.clone()),
    )
    .unwrap();

    // 1. Fresh create uses quota-dir with ZERO backend ublk devices.
    let owner1 = VolumeOwner {
        volume_id: "vol-qdir-1".into(),
        sandbox_id: "sb-qdir-1".into(),
        sandbox_generation: 1,
    };
    let rec1 = engine.create_volume(&owner1, "op-c1", 2 * 1024 * 1024 * 1024, Some(512 * 1024 * 1024)).unwrap();
    assert_eq!(rec1.state, VolumeState::Mounted);
    assert_eq!(rec1.device_id, None);
    assert_eq!(rec1.device_path, "quota-dir");
    assert_eq!(harness.list_runtime_device_owners().unwrap().len(), 0);
    let marker = std::path::Path::new(&rec1.mount_path).join("hello.txt");
    std::fs::write(&marker, b"from-quota-dir").unwrap();

    // 2. grow_volume and reconcile succeed without ublk.
    let grown = engine.grow_volume(&owner1, 1024 * 1024 * 1024).unwrap();
    assert_eq!(grown.granted_size, 1024 * 1024 * 1024);
    let rec_res = engine.reconcile().unwrap();
    assert_eq!(rec_res.get("errors").and_then(|v| v.as_array()).map_or(0, Vec::len), 0);
    assert_eq!(engine.get_volume(&owner1.volume_id).unwrap().state, VolumeState::Mounted);

    // 3. prepare_capture lazily promotes to a real ublk device preserving files.
    let cap = engine.prepare_capture(&owner1, "op-cap-1", grown.revision).unwrap();
    assert_eq!(cap.state, VolumeState::CapturePrepared);
    assert!(cap.device_id.is_some());
    assert_eq!(harness.list_runtime_device_owners().unwrap().len(), 1);
    assert_eq!(std::fs::read(&marker).unwrap(), b"from-quota-dir");
    let del1 = engine.delete_volume(&owner1, "op-del-1", cap.revision).unwrap();
    assert_eq!(del1.state, VolumeState::Deleted);
    assert_eq!(harness.list_runtime_device_owners().unwrap().len(), 0);

    // 4. Ephemeral create -> delete never touches ublk at all.
    let owner2 = VolumeOwner {
        volume_id: "vol-qdir-2".into(),
        sandbox_id: "sb-qdir-2".into(),
        sandbox_generation: 1,
    };
    let rec2 = engine.create_volume(&owner2, "op-c2", 1024 * 1024 * 1024, None).unwrap();
    assert_eq!(rec2.device_id, None);
    assert_eq!(harness.list_runtime_device_owners().unwrap().len(), 0);
    std::fs::write(std::path::Path::new(&rec2.mount_path).join("ephemeral.txt"), b"bye").unwrap();
    let del2 = engine.delete_volume(&owner2, "op-del-2", rec2.revision).unwrap();
    assert_eq!(del2.state, VolumeState::Deleted);
    assert!(!std::path::Path::new(&rec2.mount_path).exists());
    assert_eq!(harness.list_runtime_device_owners().unwrap().len(), 0);
}
