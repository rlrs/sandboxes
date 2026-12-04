//! Durable snapshot publishers: streaming Unix-socket export consumer,
//! S3 multipart publisher (pure-Rust SigV4 over `hyper` + `tokio-rustls`),
//! private OCI Registry publisher, and multi-backend `PublisherRouter`.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::Read;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Method, Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::compaction::{local_layer_data_bytes, local_layer_identity, snapshot_compaction_start};
use super::ublk::{SealedLayerDescriptor, UblkBackend};
use super::{StorageError, canonical_json, is_sha256_digest, random_hex32};

pub const OCI_MANIFEST_MEDIA_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";
pub const OCI_CONFIG_MEDIA_TYPE: &str = "application/vnd.ucloud.sandbox.snapshot.v1+json";
pub const OCI_OVERLAYBD_LAYER_MEDIA_TYPE: &str = "application/vnd.ucloud.overlaybd.layer.v1+lsmt";
pub const SNAPSHOT_SCHEMA: &str = "ucloud-storage-native-snapshot-v1";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedLayer {
    pub digest: String,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotPublication {
    pub manifest_digest: String,
    pub tag: String,
    pub repository: String,
    pub repo_blob_url: String,
    pub virtual_size: u64,
    pub layers: Vec<PublishedLayer>,
    #[serde(default)]
    pub backend: String,
}

impl SnapshotPublication {
    pub fn from_value(raw: &Value) -> Result<Self, StorageError> {
        let mut p: Self = serde_json::from_value(raw.clone())
            .map_err(|e| StorageError::Conflict(format!("invalid snapshot publication: {e}")))?;
        if p.backend.is_empty() {
            p.backend = if p.repo_blob_url.starts_with("s3://") { "s3".into() } else { "registry".into() };
        }
        if !is_sha256_digest(&p.manifest_digest)
            || p.tag.is_empty()
            || p.repository.is_empty()
            || p.virtual_size == 0
            || p.layers.is_empty()
            || (p.backend != "s3" && p.backend != "registry")
            || p.layers.iter().any(|l| !is_sha256_digest(&l.digest) || l.size == 0)
        {
            return Err(StorageError::Conflict("invalid snapshot publication".into()));
        }
        Ok(p)
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

pub fn snapshot_config_bytes(virtual_size: u64, layers: &[PublishedLayer]) -> Vec<u8> {
    let val = json!({
        "schema": SNAPSHOT_SCHEMA,
        "virtualSize": virtual_size,
        "layers": layers,
    });
    canonical_json(&val)
}

pub fn oci_manifest_bytes(config_digest: &str, config_size: u64, layers: &[PublishedLayer]) -> Vec<u8> {
    let layer_vals: Vec<Value> = layers
        .iter()
        .map(|l| {
            json!({
                "mediaType": OCI_OVERLAYBD_LAYER_MEDIA_TYPE,
                "digest": l.digest,
                "size": l.size,
                "annotations": {
                    "containerd.io/snapshot/overlaybd/blob-digest": l.digest,
                    "containerd.io/snapshot/overlaybd/blob-size": l.size.to_string(),
                }
            })
        })
        .collect();
    let val = json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": OCI_CONFIG_MEDIA_TYPE,
            "digest": config_digest,
            "size": config_size,
        },
        "layers": layer_vals,
    });
    canonical_json(&val)
}

pub fn sha256_digest(bytes: &[u8]) -> String {
    let sum = Sha256::digest(bytes);
    format!("sha256:{}", hex_encode(&sum))
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Bind a short Unix socket, spawn `export_fn`, stream chunks into `consume`,
/// verify SHA-256 and byte length against the backend descriptor.
pub fn consume_export_stream<E, C, F>(
    socket_root: &Path,
    chunk_bytes: usize,
    timeout: Duration,
    export_fn: E,
    check_current: &C,
    mut consume: F,
) -> Result<SealedLayerDescriptor, StorageError>
where
    E: FnOnce(&Path) -> Result<SealedLayerDescriptor, StorageError> + Send + 'static,
    C: Fn() -> Result<(), StorageError>,
    F: FnMut(&[u8]) -> Result<(), StorageError>,
{
    fs::create_dir_all(socket_root).map_err(|e| StorageError::Node(format!("create stream dir: {e}")))?;
    let sock_path = socket_root.join(format!("exp-{}.sock", &random_hex32()[..12]));
    let _ = fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path)
        .map_err(|e| StorageError::Node(format!("bind export socket: {e}")))?;
    listener.set_nonblocking(true).ok();

    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(sock_path.clone());

    let sock_for_thread = sock_path.clone();
    let handle = thread::spawn(move || export_fn(&sock_for_thread));

    let deadline = Instant::now() + timeout;
    let mut stream = loop {
        check_current()?;
        match listener.accept() {
            Ok((s, _)) => break s,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if handle.is_finished() {
                    let res = handle.join().map_err(|_| StorageError::Node("export thread panicked".into()))?;
                    return Err(res.err().unwrap_or_else(|| StorageError::Node("exporter exited without connecting".into())));
                }
                if Instant::now() >= deadline {
                    return Err(StorageError::Node("timed out waiting for export stream connection".into()));
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => return Err(StorageError::Node(format!("accept export socket: {e}"))),
        }
    };
    stream.set_nonblocking(false).ok();
    stream.set_read_timeout(Some(Duration::from_millis(250).min(timeout))).ok();

    let mut hasher = Sha256::new();
    let mut total: u64 = 0;
    let mut buf = vec![0u8; chunk_bytes.max(64 * 1024)];
    let mut pending = Vec::new();
    let mut last_activity = Instant::now();

    loop {
        check_current()?;
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                last_activity = Instant::now();
                hasher.update(&buf[..n]);
                total += n as u64;
                pending.extend_from_slice(&buf[..n]);
                while pending.len() >= chunk_bytes {
                    let rest = pending.split_off(chunk_bytes);
                    consume(&pending)?;
                    pending = rest;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut => {
                if last_activity.elapsed() >= timeout {
                    return Err(StorageError::Node("export stream timed out".into()));
                }
            }
            Err(e) => return Err(StorageError::Node(format!("read export stream: {e}"))),
        }
    }
    if !pending.is_empty() {
        check_current()?;
        consume(&pending)?;
    }
    drop(stream);

    let desc = handle
        .join()
        .map_err(|_| StorageError::Node("export thread panicked".into()))??;
    let digest = format!("sha256:{}", hex_encode(&hasher.finalize()));
    if total == 0 || total != desc.size || digest != desc.digest {
        return Err(StorageError::Node(format!(
            "export stream mismatch: observed ({digest}, {total}) != backend ({}, {})",
            desc.digest, desc.size
        )));
    }
    Ok(desc)
}

/// Bounded in-memory index of completed layer uploads (never partial uploads).
struct CompletedUploads {
    cap: usize,
    inner: Mutex<CompletedInner>,
}

struct CompletedInner {
    order: VecDeque<String>,
    entries: HashMap<String, PublishedLayer>,
    reused: u64,
    reused_bytes: u64,
}

impl CompletedUploads {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            inner: Mutex::new(CompletedInner {
                order: VecDeque::new(),
                entries: HashMap::new(),
                reused: 0,
                reused_bytes: 0,
            }),
        }
    }

    fn get(&self, key: &str) -> Option<PublishedLayer> {
        self.inner.lock().unwrap().entries.get(key).cloned()
    }

    fn note_reuse(&self, key: &str, size: u64) {
        let mut st = self.inner.lock().unwrap();
        if let Some(pos) = st.order.iter().position(|k| k == key) {
            if let Some(k) = st.order.remove(pos) {
                st.order.push_back(k);
            }
        }
        st.reused += 1;
        st.reused_bytes += size;
    }

    fn remove(&self, key: &str) {
        let mut st = self.inner.lock().unwrap();
        st.entries.remove(key);
        if let Some(pos) = st.order.iter().position(|k| k == key) {
            st.order.remove(pos);
        }
    }

    fn insert(&self, key: String, layer: PublishedLayer) {
        let mut st = self.inner.lock().unwrap();
        if !st.entries.contains_key(&key) {
            st.order.push_back(key.clone());
        }
        st.entries.insert(key, layer);
        while st.entries.len() > self.cap {
            if let Some(old) = st.order.pop_front() {
                st.entries.remove(&old);
            }
        }
    }

    fn completed_dense_sources(&self, paths: &[PathBuf]) -> HashMap<String, PathBuf> {
        let st = self.inner.lock().unwrap();
        let mut out = HashMap::new();
        for p in paths {
            if let Ok(id) = local_layer_identity(p) {
                let key = format!("dense:{id:?}");
                if let Some(layer) = st.entries.get(&key) {
                    out.insert(layer.digest.clone(), p.clone());
                }
            }
        }
        out
    }

    fn metrics(&self) -> Map<String, Value> {
        let st = self.inner.lock().unwrap();
        let mut m = Map::new();
        m.insert("snapshot_reused_layers".into(), Value::from(st.reused));
        m.insert("snapshot_reused_layer_bytes".into(), Value::from(st.reused_bytes));
        m
    }
}

pub trait SnapshotPublisher: Send + Sync {
    fn publish(
        &self,
        backend: Arc<dyn UblkBackend>,
        source_layer_paths: &[PathBuf],
        virtual_size: u64,
        existing_layers: &[PublishedLayer],
        existing_repo_blob_url: &str,
        global_config_path: Option<&Path>,
        check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
    ) -> Result<SnapshotPublication, StorageError>;

    fn verify(&self, publication: &SnapshotPublication) -> Result<SnapshotPublication, StorageError>;

    fn local_layer_sources(&self, paths: &[PathBuf]) -> HashMap<String, PathBuf> {
        let _ = paths;
        HashMap::new()
    }

    fn metrics(&self) -> Map<String, Value> {
        Map::new()
    }
}

// --- Pure-Rust SigV4 + HTTP/HTTPS client (hyper + tokio-rustls) ---

pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = Sha256::digest(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

pub fn aws_escape(s: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') || (keep_slash && b == b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

pub fn sigv4_authorization(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
    security_token: &str,
    amz_date: &str,
    payload_hash: &str,
    extra_headers: &[(&str, &str)],
) -> String {
    let date = &amz_date[..8];
    let scope = format!("{date}/{region}/s3/aws4_request");
    let mut hdrs: Vec<(String, String)> = vec![
        ("host".into(), host.to_string()),
        ("x-amz-content-sha256".into(), payload_hash.to_string()),
        ("x-amz-date".into(), amz_date.to_string()),
    ];
    if !security_token.is_empty() {
        hdrs.push(("x-amz-security-token".into(), security_token.to_string()));
    }
    for (k, v) in extra_headers {
        hdrs.push((k.to_ascii_lowercase(), v.trim().to_string()));
    }
    hdrs.sort_by(|a, b| a.0.cmp(&b.0));
    let canonical_headers: String = hdrs.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers: String = hdrs.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>().join(";");
    let canonical = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let canon_hash = hex_encode(&Sha256::digest(canonical.as_bytes()));
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canon_hash}");
    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let sig = hex_encode(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    format!("AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={sig}")
}

fn utc_amz_date() -> String {
    let now = unsafe { libc::time(std::ptr::null_mut()) };
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe { libc::gmtime_r(&now, &mut tm) };
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec
    )
}

fn build_tls_connector() -> TlsConnector {
    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = tokio_rustls::rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsConnector::from(Arc::new(cfg))
}

async fn http_send(
    tls: &TlsConnector,
    https: bool,
    connect_addr: &str,
    sni_host: &str,
    host_header: &str,
    method: Method,
    path_and_query: &str,
    headers: &[(String, String)],
    body: Bytes,
    timeout: Duration,
    max_resp: usize,
) -> Result<(StatusCode, HeaderMap, Bytes), StorageError> {
    let fut = async {
        let tcp = TcpStream::connect(connect_addr)
            .await
            .map_err(|e| StorageError::Node(format!("connect {connect_addr}: {e}")))?;
        let _ = tcp.set_nodelay(true);
        let mut req_builder = Request::builder()
            .method(method.clone())
            .uri(path_and_query)
            .header(header::HOST, host_header)
            .header(header::CONTENT_LENGTH, body.len().to_string());
        for (k, v) in headers {
            if let (Ok(name), Ok(val)) = (header::HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(v)) {
                req_builder = req_builder.header(name, val);
            }
        }
        let req = req_builder
            .body(Full::new(body))
            .map_err(|e| StorageError::Node(format!("build http request: {e}")))?;

        let resp = if https {
            let server_name = tokio_rustls::rustls::pki_types::ServerName::try_from(sni_host.to_string())
                .map_err(|e| StorageError::Node(format!("invalid TLS SNI {sni_host}: {e}")))?;
            let tls_stream = tls
                .connect(server_name, tcp)
                .await
                .map_err(|e| StorageError::Node(format!("TLS handshake {sni_host}: {e}")))?;
            let (mut sender, conn) = http1::handshake(TokioIo::new(tls_stream))
                .await
                .map_err(|e| StorageError::Node(format!("http1 handshake: {e}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.send_request(req).await.map_err(|e| StorageError::Node(format!("http send: {e}")))?
        } else {
            let (mut sender, conn) = http1::handshake(TokioIo::new(tcp))
                .await
                .map_err(|e| StorageError::Node(format!("http1 handshake: {e}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.send_request(req).await.map_err(|e| StorageError::Node(format!("http send: {e}")))?
        };

        let status = resp.status();
        let resp_headers = resp.headers().clone();
        if method == Method::HEAD {
            return Ok((status, resp_headers, Bytes::new()));
        }
        let bytes = Limited::new(resp.into_body(), max_resp)
            .collect()
            .await
            .map_err(|e| StorageError::Node(format!("read http body: {e}")))?
            .to_bytes();
        Ok((status, resp_headers, bytes))
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| StorageError::Node(format!("HTTP request to {host_header} timed out")))?
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)?;
    Some(xml[start..start + end].trim().to_string())
}

#[derive(Debug, Clone)]
struct S3Credentials {
    access_key: String,
    secret_key: String,
    security_token: String,
}

fn resolve_credential_process(cmd: &str) -> Result<S3Credentials, StorageError> {
    let argv = shlex::split(cmd).ok_or_else(|| StorageError::Node("invalid S3 credential process".into()))?;
    if argv.is_empty() {
        return Err(StorageError::Node("S3 credential process is empty".into()));
    }
    let output = Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(std::process::Stdio::null())
        .output()
        .map_err(|e| StorageError::Node(format!("S3 credential process failed: {e}")))?;
    if !output.status.success() {
        return Err(StorageError::Node(format!(
            "S3 credential process failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let raw: Value = serde_json::from_slice(&output.stdout)
        .map_err(|e| StorageError::Node(format!("S3 credential process invalid JSON: {e}")))?;
    let pick = |keys: &[&str]| -> String {
        keys.iter()
            .find_map(|k| raw.get(*k).and_then(Value::as_str))
            .unwrap_or("")
            .trim()
            .to_string()
    };
    let ak = pick(&["AccessKeyId", "accessKeyId", "access_key_id"]);
    let sk = pick(&["SecretAccessKey", "AccessKeySecret", "secretAccessKey", "secret_access_key"]);
    let st = pick(&["SecurityToken", "SessionToken", "securityToken", "security_token"]);
    if ak.is_empty() || sk.is_empty() {
        return Err(StorageError::Node("S3 credential process omitted access or secret key".into()));
    }
    Ok(S3Credentials { access_key: ak, secret_key: sk, security_token: st })
}

#[derive(Debug, Clone)]
pub struct S3PublisherConfig {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub prefix: String,
    pub credential_process: String,
    pub force_path_style: bool,
    pub stream_socket_root: PathBuf,
    pub upload_chunk_bytes: usize,
    pub upload_part_concurrency: usize,
    pub max_concurrent_publications: usize,
    pub compact_after_layers: usize,
    pub compact_after_bytes: u64,
    pub timeout: Duration,
}

pub struct S3SnapshotPublisher {
    cfg: S3PublisherConfig,
    https: bool,
    connect_addr: String,
    sni_host: String,
    host_header: String,
    path_style: bool,
    hetzner: bool,
    repository: String,
    repo_blob_url: String,
    tls: TlsConnector,
    rt: tokio::runtime::Handle,
    pub_sem: Arc<tokio::sync::Semaphore>,
    completed: CompletedUploads,
    metrics: Mutex<PublisherCounters>,
}

#[derive(Default)]
struct PublisherCounters {
    publications: u64,
    compactions: u64,
    uploaded_bytes: u64,
    duration_ms_total: u64,
    duration_ms_max: u64,
    active: u64,
    waiting: u64,
    queue_wait_ms_total: u64,
    queue_wait_ms_max: u64,
}

impl S3SnapshotPublisher {
    pub fn new(mut cfg: S3PublisherConfig, rt: tokio::runtime::Handle) -> Result<Self, StorageError> {
        cfg.prefix = cfg.prefix.trim_matches('/').to_string();
        let trimmed = cfg.endpoint.trim().trim_end_matches('/').to_string();
        let uri: Uri = trimmed.parse().map_err(|_| StorageError::Node(format!("invalid S3 endpoint: {}", cfg.endpoint)))?;
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err(StorageError::Node("S3 endpoint must be http(s)".into())),
        };
        let auth = uri.authority().ok_or_else(|| StorageError::Node("S3 endpoint missing host".into()))?;
        let raw_host = auth.host().to_string();
        let port = auth.port_u16().unwrap_or(if https { 443 } else { 80 });
        let is_ip = raw_host.parse::<std::net::IpAddr>().is_ok() || raw_host == "localhost";
        let path_style = cfg.force_path_style || is_ip;
        let effective_host = if path_style { raw_host.clone() } else { format!("{}.{raw_host}", cfg.bucket) };
        let host_header = if auth.port_u16().is_some() { format!("{effective_host}:{port}") } else { effective_host.clone() };
        let connect_addr = if effective_host.contains(':') { format!("[{effective_host}]:{port}") } else { format!("{effective_host}:{port}") };
        let hetzner = raw_host.ends_with(".your-objectstorage.com");
        let repository = format!("{}/{}", cfg.bucket, cfg.prefix);
        let repo_blob_url = format!("s3://{}/{}/managed-layers", cfg.bucket, cfg.prefix);
        let max_pub = cfg.max_concurrent_publications.max(1);

        Ok(Self {
            cfg,
            https,
            connect_addr,
            sni_host: effective_host,
            host_header,
            path_style,
            hetzner,
            repository,
            repo_blob_url,
            tls: build_tls_connector(),
            rt,
            pub_sem: Arc::new(tokio::sync::Semaphore::new(max_pub)),
            completed: CompletedUploads::new(1024),
            metrics: Mutex::new(PublisherCounters::default()),
        })
    }

    fn object_uri(&self, key: &str) -> String {
        if self.path_style {
            format!("/{}/{}", aws_escape(&self.cfg.bucket, false), aws_escape(key, true))
        } else {
            format!("/{}", aws_escape(key, true))
        }
    }

    fn layer_key(&self, digest: &str) -> String {
        format!("{}/managed-layers/{digest}", self.cfg.prefix)
    }

    fn metadata_key(&self, digest: &str) -> String {
        format!("{}/metadata/{digest}.json", self.cfg.prefix)
    }

    fn manifest_key(&self, digest: &str) -> String {
        format!("{}/manifests/{digest}.json", self.cfg.prefix)
    }

    fn s3_request(
        &self,
        creds: &S3Credentials,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: Bytes,
        timeout: Duration,
    ) -> Result<(StatusCode, HeaderMap, Bytes), StorageError> {
        let mut q = query.to_vec();
        q.sort_by(|a, b| a.0.cmp(b.0));
        let canonical_query: String = q
            .iter()
            .map(|(k, v)| format!("{}={}", aws_escape(k, false), aws_escape(v, false)))
            .collect::<Vec<_>>()
            .join("&");
        let canonical_uri = self.object_uri(key);
        let path_and_query = if canonical_query.is_empty() {
            canonical_uri.clone()
        } else {
            format!("{canonical_uri}?{canonical_query}")
        };
        let payload_hash = if body.is_empty() { EMPTY_SHA256.to_string() } else { "UNSIGNED-PAYLOAD".to_string() };

        let max_attempts = if self.hetzner { 8 } else { 5 };
        for attempt in 1..=max_attempts {
            let amz_date = utc_amz_date();
            let auth = sigv4_authorization(
                method.as_str(),
                &canonical_uri,
                &canonical_query,
                &self.host_header,
                &self.cfg.region,
                &creds.access_key,
                &creds.secret_key,
                &creds.security_token,
                &amz_date,
                &payload_hash,
                extra_headers,
            );
            let mut hdrs = vec![
                ("x-amz-date".into(), amz_date),
                ("x-amz-content-sha256".into(), payload_hash.clone()),
                ("authorization".into(), auth),
            ];
            if !creds.security_token.is_empty() {
                hdrs.push(("x-amz-security-token".into(), creds.security_token.clone()));
            }
            for (k, v) in extra_headers {
                hdrs.push((k.to_string(), v.to_string()));
            }
            let res = self.rt.block_on(http_send(
                &self.tls,
                self.https,
                &self.connect_addr,
                &self.sni_host,
                &self.host_header,
                method.clone(),
                &path_and_query,
                &hdrs,
                body.clone(),
                timeout,
                4 * 1024 * 1024,
            ));
            match res {
                Ok((st, h, b)) => {
                    let retryable_hetzner = self.hetzner && (st == StatusCode::FORBIDDEN || (st == StatusCode::NOT_FOUND && String::from_utf8_lossy(&b).contains("NoSuchBucket")));
                    let retryable = st.is_server_error() || st == StatusCode::TOO_MANY_REQUESTS || st == StatusCode::REQUEST_TIMEOUT || retryable_hetzner;
                    if retryable && attempt < max_attempts {
                        thread::sleep(Duration::from_millis((100u64 << (attempt - 1)).min(2000)));
                        continue;
                    }
                    return Ok((st, h, b));
                }
                Err(e) => {
                    if attempt < max_attempts {
                        thread::sleep(Duration::from_millis((100u64 << (attempt - 1)).min(2000)));
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    fn stat(&self, creds: &S3Credentials, key: &str) -> Result<Option<u64>, StorageError> {
        let (st, hdrs, _) = self.s3_request(creds, Method::HEAD, key, &[], &[], Bytes::new(), Duration::from_secs(10))?;
        if st == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !st.is_success() {
            return Err(StorageError::Node(format!("S3 HEAD {key} returned {st}")));
        }
        let len = hdrs
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        Ok(Some(len))
    }

    fn get_bytes(&self, creds: &S3Credentials, key: &str) -> Result<Bytes, StorageError> {
        let (st, _, b) = self.s3_request(creds, Method::GET, key, &[], &[], Bytes::new(), self.cfg.timeout)?;
        if !st.is_success() {
            return Err(StorageError::Node(format!("S3 GET {key} returned {st}")));
        }
        Ok(b)
    }

    fn put_bytes(&self, creds: &S3Credentials, key: &str, payload: &[u8]) -> Result<(), StorageError> {
        let (st, _, b) = self.s3_request(
            creds,
            Method::PUT,
            key,
            &[],
            &[("content-type", "application/json")],
            Bytes::copy_from_slice(payload),
            self.cfg.timeout,
        )?;
        if !st.is_success() {
            return Err(StorageError::Node(format!(
                "S3 PUT {key} returned {st}: {}",
                String::from_utf8_lossy(&b)
            )));
        }
        Ok(())
    }

    fn put_content_addressed(&self, creds: &S3Credentials, key: &str, payload: &[u8]) -> Result<(), StorageError> {
        let mut existing = self.stat(creds, key)?;
        if existing.is_none() {
            self.put_bytes(creds, key, payload)?;
            existing = self.stat(creds, key)?;
        }
        if existing != Some(payload.len() as u64) {
            return Err(StorageError::Node("S3 did not retain content-addressed snapshot metadata".into()));
        }
        if self.get_bytes(creds, key)?.as_ref() != payload {
            return Err(StorageError::Node("S3 content-addressed snapshot metadata is corrupt".into()));
        }
        Ok(())
    }

    fn create_multipart(&self, creds: &S3Credentials, key: &str) -> Result<String, StorageError> {
        let (st, _, b) = self.s3_request(
            creds,
            Method::POST,
            key,
            &[("uploads", "")],
            &[("x-amz-meta-ucloud-content", "streaming-snapshot-layer")],
            Bytes::new(),
            self.cfg.timeout,
        )?;
        if !st.is_success() {
            return Err(StorageError::Node(format!("S3 CreateMultipartUpload {key} returned {st}")));
        }
        let xml = String::from_utf8_lossy(&b);
        extract_xml_tag(&xml, "UploadId")
            .ok_or_else(|| StorageError::Node("S3 CreateMultipartUpload missing UploadId".into()))
    }

    fn upload_part(&self, creds: &S3Credentials, key: &str, upload_id: &str, part_num: usize, payload: Bytes) -> Result<String, StorageError> {
        let pn = part_num.to_string();
        let (st, hdrs, b) = self.s3_request(
            creds,
            Method::PUT,
            key,
            &[("partNumber", &pn), ("uploadId", upload_id)],
            &[],
            payload,
            self.cfg.timeout,
        )?;
        if !st.is_success() {
            return Err(StorageError::Node(format!(
                "S3 UploadPart {key} part {part_num} returned {st}: {}",
                String::from_utf8_lossy(&b)
            )));
        }
        hdrs.get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| StorageError::Node("S3 UploadPart missing ETag".into()))
    }

    fn complete_multipart(&self, creds: &S3Credentials, key: &str, upload_id: &str, parts: &[(usize, String)]) -> Result<(), StorageError> {
        let mut xml = String::from("<CompleteMultipartUpload>");
        for (num, etag) in parts {
            xml.push_str(&format!("<Part><PartNumber>{num}</PartNumber><ETag>{etag}</ETag></Part>"));
        }
        xml.push_str("</CompleteMultipartUpload>");
        let (st, _, b) = self.s3_request(
            creds,
            Method::POST,
            key,
            &[("uploadId", upload_id)],
            &[("content-type", "application/xml")],
            Bytes::from(xml),
            self.cfg.timeout,
        )?;
        if !st.is_success() {
            return Err(StorageError::Node(format!(
                "S3 CompleteMultipartUpload {key} returned {st}: {}",
                String::from_utf8_lossy(&b)
            )));
        }
        Ok(())
    }

    fn abort_multipart(&self, creds: &S3Credentials, key: &str, upload_id: &str) {
        let _ = self.s3_request(creds, Method::DELETE, key, &[("uploadId", upload_id)], &[], Bytes::new(), Duration::from_secs(30));
    }

    fn copy_object(&self, creds: &S3Credentials, src_key: &str, dst_key: &str, size: u64) -> Result<(), StorageError> {
        let copy_src = format!("/{}/{}", aws_escape(&self.cfg.bucket, false), aws_escape(src_key, true));
        if size <= 4 * 1024 * 1024 * 1024 {
            let (st, _, b) = self.s3_request(
                creds,
                Method::PUT,
                dst_key,
                &[],
                &[("x-amz-copy-source", &copy_src)],
                Bytes::new(),
                self.cfg.timeout,
            )?;
            if !st.is_success() {
                return Err(StorageError::Node(format!("S3 CopyObject returned {st}: {}", String::from_utf8_lossy(&b))));
            }
            return Ok(());
        }
        // Multipart server-side copy for >4 GiB layers.
        let upload_id = self.create_multipart(creds, dst_key)?;
        let chunk: u64 = 512 * 1024 * 1024;
        let mut parts = Vec::new();
        let mut offset = 0u64;
        let mut part_num = 1usize;
        while offset < size {
            let end = (offset + chunk - 1).min(size - 1);
            let range = format!("bytes={offset}-{end}");
            let pn = part_num.to_string();
            let res = self.s3_request(
                creds,
                Method::PUT,
                dst_key,
                &[("partNumber", &pn), ("uploadId", &upload_id)],
                &[("x-amz-copy-source", &copy_src), ("x-amz-copy-source-range", &range)],
                Bytes::new(),
                self.cfg.timeout,
            );
            match res {
                Ok((st, _, b)) if st.is_success() => {
                    let etag = extract_xml_tag(&String::from_utf8_lossy(&b), "ETag")
                        .ok_or_else(|| StorageError::Node("S3 UploadPartCopy missing ETag".into()))?;
                    parts.push((part_num, etag));
                }
                other => {
                    self.abort_multipart(creds, dst_key, &upload_id);
                    return Err(match other {
                        Err(e) => e,
                        Ok((st, _, _)) => StorageError::Node(format!("S3 UploadPartCopy returned {st}")),
                    });
                }
            }
            offset = end + 1;
            part_num += 1;
        }
        if let Err(e) = self.complete_multipart(creds, dst_key, &upload_id, &parts) {
            self.abort_multipart(creds, dst_key, &upload_id);
            return Err(e);
        }
        Ok(())
    }

    fn delete_object(&self, creds: &S3Credentials, key: &str) {
        let _ = self.s3_request(creds, Method::DELETE, key, &[], &[], Bytes::new(), Duration::from_secs(30));
    }

    fn publish_stream<E>(
        &self,
        creds: &S3Credentials,
        export_fn: E,
        check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
    ) -> Result<PublishedLayer, StorageError>
    where
        E: FnOnce(&Path) -> Result<SealedLayerDescriptor, StorageError> + Send + 'static,
    {
        check_current()?;
        let temp_key = format!("{}/.uploads/{}", self.cfg.prefix, random_hex32());
        let upload_id = self.create_multipart(creds, &temp_key)?;
        let mut parts: Vec<(usize, String)> = Vec::new();
        let mut next_part = 1usize;

        let stream_res = consume_export_stream(
            &self.cfg.stream_socket_root,
            self.cfg.upload_chunk_bytes.max(5 * 1024 * 1024),
            self.cfg.timeout,
            export_fn,
            &check_current,
            |chunk| {
                check_current()?;
                let etag = self.upload_part(creds, &temp_key, &upload_id, next_part, Bytes::copy_from_slice(chunk))?;
                parts.push((next_part, etag));
                next_part += 1;
                Ok(())
            },
        );
        let observed = match stream_res {
            Ok(d) => d,
            Err(e) => {
                self.abort_multipart(creds, &temp_key, &upload_id);
                return Err(e);
            }
        };
        if let Err(e) = check_current() {
            self.abort_multipart(creds, &temp_key, &upload_id);
            return Err(e);
        }
        if let Err(err) = self.complete_multipart(creds, &temp_key, &upload_id, &parts) {
            if self.stat(creds, &temp_key)? != Some(observed.size) {
                self.abort_multipart(creds, &temp_key, &upload_id);
                return Err(err);
            }
        }
        let dst_key = self.layer_key(&observed.digest);
        let res = (|| {
            if self.stat(creds, &temp_key)? != Some(observed.size) {
                return Err(StorageError::Node("S3 did not retain the complete streamed layer".into()));
            }
            check_current()?;
            let mut dst = self.stat(creds, &dst_key)?;
            if dst.is_none() {
                self.copy_object(creds, &temp_key, &dst_key, observed.size)?;
                dst = self.stat(creds, &dst_key)?;
            }
            if dst != Some(observed.size) {
                return Err(StorageError::Node("S3 did not retain the content-addressed layer".into()));
            }
            Ok(PublishedLayer { digest: observed.digest, size: observed.size })
        })();
        self.delete_object(creds, &temp_key);
        res
    }
}

impl SnapshotPublisher for S3SnapshotPublisher {
    fn publish(
        &self,
        backend: Arc<dyn UblkBackend>,
        source_layer_paths: &[PathBuf],
        virtual_size: u64,
        existing_layers: &[PublishedLayer],
        existing_repo_blob_url: &str,
        global_config_path: Option<&Path>,
        check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
    ) -> Result<SnapshotPublication, StorageError> {
        let started = Instant::now();
        {
            self.metrics.lock().unwrap().waiting += 1;
        }
        let permit = loop {
            check_current()?;
            if let Ok(p) = self.pub_sem.clone().try_acquire_owned() {
                break p;
            }
            thread::sleep(Duration::from_millis(50));
        };
        let wait_ms = started.elapsed().as_millis() as u64;
        {
            let mut m = self.metrics.lock().unwrap();
            m.waiting = m.waiting.saturating_sub(1);
            m.active += 1;
            m.queue_wait_ms_total += wait_ms;
            m.queue_wait_ms_max = m.queue_wait_ms_max.max(wait_ms);
        }
        struct ActiveGuard<'a>(&'a Mutex<PublisherCounters>, #[allow(dead_code)] tokio::sync::OwnedSemaphorePermit);
        impl Drop for ActiveGuard<'_> {
            fn drop(&mut self) {
                let mut m = self.0.lock().unwrap();
                m.active = m.active.saturating_sub(1);
            }
        }
        let _guard = ActiveGuard(&self.metrics, permit);

        let creds = resolve_credential_process(&self.cfg.credential_process)?;
        let mut layer_sizes: Vec<u64> = existing_layers.iter().map(|l| l.size).collect();
        for p in source_layer_paths {
            layer_sizes.push(local_layer_data_bytes(p)?);
        }
        let origin_changed = !existing_layers.is_empty()
            && !existing_repo_blob_url.is_empty()
            && existing_repo_blob_url.trim_end_matches('/') != self.repo_blob_url.trim_end_matches('/');
        let compact_start = snapshot_compaction_start(
            &layer_sizes,
            self.cfg.compact_after_layers,
            self.cfg.compact_after_bytes,
            !existing_layers.is_empty(),
            origin_changed,
        );
        let should_compact = compact_start.is_some();
        let mut uploaded_bytes = 0u64;

        let layers: Vec<PublishedLayer> = if let Some(cs) = compact_start {
            let cs = cs.min(existing_layers.len());
            let retained = &existing_layers[..cs];
            let gcfg = global_config_path.ok_or_else(|| StorageError::Node("compacted publication requires global config".into()))?;
            let id_key = format!(
                "compact:{existing_repo_blob_url}:{:?}:{:?}:{:?}",
                &existing_layers[cs..],
                local_layer_identity(gcfg)?,
                source_layer_paths.iter().map(|p| local_layer_identity(p)).collect::<Result<Vec<_>, _>>()?
            );
            let merged = if let Some(cached) = self.completed.get(&id_key) {
                if self.stat(&creds, &self.layer_key(&cached.digest))? == Some(cached.size) {
                    check_current()?;
                    self.completed.note_reuse(&id_key, cached.size);
                    cached
                } else {
                    self.completed.remove(&id_key);
                    let layer = publish_compacted_via(
                        &self.cfg.stream_socket_root,
                        &existing_layers[cs..],
                        if existing_repo_blob_url.is_empty() { &self.repo_blob_url } else { existing_repo_blob_url },
                        source_layer_paths,
                        gcfg,
                        backend.clone(),
                        |f| self.publish_stream(&creds, f, check_current),
                    )?;
                    uploaded_bytes += layer.size;
                    self.completed.insert(id_key, layer.clone());
                    layer
                }
            } else {
                let layer = publish_compacted_via(
                    &self.cfg.stream_socket_root,
                    &existing_layers[cs..],
                    if existing_repo_blob_url.is_empty() { &self.repo_blob_url } else { existing_repo_blob_url },
                    source_layer_paths,
                    gcfg,
                    backend.clone(),
                    |f| self.publish_stream(&creds, f, check_current),
                )?;
                uploaded_bytes += layer.size;
                self.completed.insert(id_key, layer.clone());
                layer
            };
            let mut out = retained.to_vec();
            out.push(merged);
            out
        } else {
            let mut out = existing_layers.to_vec();
            for p in source_layer_paths {
                let id_key = format!("dense:{:?}", local_layer_identity(p)?);
                let layer = if let Some(cached) = self.completed.get(&id_key) {
                    if self.stat(&creds, &self.layer_key(&cached.digest))? == Some(cached.size) {
                        check_current()?;
                        self.completed.note_reuse(&id_key, cached.size);
                        cached
                    } else {
                        self.completed.remove(&id_key);
                        let src = p.clone();
                        let b = backend.clone();
                        let l = self.publish_stream(&creds, move |sock| b.export_dense_layer(&src, sock), check_current)?;
                        uploaded_bytes += l.size;
                        self.completed.insert(id_key, l.clone());
                        l
                    }
                } else {
                    let src = p.clone();
                    let b = backend.clone();
                    let l = self.publish_stream(&creds, move |sock| b.export_dense_layer(&src, sock), check_current)?;
                    uploaded_bytes += l.size;
                    self.completed.insert(id_key, l.clone());
                    l
                };
                out.push(layer);
            }
            out
        };

        check_current()?;
        let config = snapshot_config_bytes(virtual_size, &layers);
        let config_digest = sha256_digest(&config);
        self.put_content_addressed(&creds, &self.metadata_key(&config_digest), &config)?;
        let tag = format!("ucloud-storage-v1-{}", config_digest.trim_start_matches("sha256:"));
        let manifest = oci_manifest_bytes(&config_digest, config.len() as u64, &layers);
        let manifest_digest = sha256_digest(&manifest);
        check_current()?;
        self.put_content_addressed(&creds, &self.manifest_key(&manifest_digest), &manifest)?;

        let elapsed_ms = started.elapsed().as_millis() as u64;
        {
            let mut m = self.metrics.lock().unwrap();
            m.publications += 1;
            m.compactions += u64::from(should_compact);
            m.uploaded_bytes += uploaded_bytes;
            m.duration_ms_total += elapsed_ms;
            m.duration_ms_max = m.duration_ms_max.max(elapsed_ms);
        }
        Ok(SnapshotPublication {
            manifest_digest,
            tag,
            repository: self.repository.clone(),
            repo_blob_url: self.repo_blob_url.clone(),
            virtual_size,
            layers,
            backend: "s3".into(),
        })
    }

    fn verify(&self, publication: &SnapshotPublication) -> Result<SnapshotPublication, StorageError> {
        if publication.backend != "s3" || publication.repository != self.repository || publication.repo_blob_url != self.repo_blob_url {
            return Err(StorageError::Conflict("snapshot publication does not match configured S3 repository".into()));
        }
        let creds = resolve_credential_process(&self.cfg.credential_process)?;
        let manifest_bytes = self.get_bytes(&creds, &self.manifest_key(&publication.manifest_digest))?;
        if sha256_digest(&manifest_bytes) != publication.manifest_digest {
            return Err(StorageError::Node("S3 snapshot manifest content is corrupt".into()));
        }
        let manifest: Value = serde_json::from_slice(&manifest_bytes)
            .map_err(|_| StorageError::Node("S3 snapshot manifest is invalid JSON".into()))?;
        let cfg_digest = manifest.pointer("/config/digest").and_then(Value::as_str).unwrap_or("");
        let cfg_size = manifest.pointer("/config/size").and_then(Value::as_u64).unwrap_or(0);
        if !is_sha256_digest(cfg_digest) || cfg_size == 0 {
            return Err(StorageError::Node("S3 snapshot config descriptor is invalid".into()));
        }
        let cfg_bytes = self.get_bytes(&creds, &self.metadata_key(cfg_digest))?;
        if cfg_bytes.len() as u64 != cfg_size || sha256_digest(&cfg_bytes) != cfg_digest {
            return Err(StorageError::Node("S3 snapshot config content is corrupt".into()));
        }
        if cfg_bytes.as_ref() != snapshot_config_bytes(publication.virtual_size, &publication.layers).as_slice() {
            return Err(StorageError::Node("S3 snapshot config does not match publication".into()));
        }
        for layer in &publication.layers {
            if self.stat(&creds, &self.layer_key(&layer.digest))? != Some(layer.size) {
                return Err(StorageError::Node("S3 snapshot layer is missing or has wrong size".into()));
            }
        }
        Ok(publication.clone())
    }

    fn local_layer_sources(&self, paths: &[PathBuf]) -> HashMap<String, PathBuf> {
        self.completed.completed_dense_sources(paths)
    }

    fn metrics(&self) -> Map<String, Value> {
        let m = self.metrics.lock().unwrap();
        let mut out = self.completed.metrics();
        out.insert("snapshot_publications".into(), Value::from(m.publications));
        out.insert("snapshot_compactions".into(), Value::from(m.compactions));
        out.insert("snapshot_uploaded_bytes".into(), Value::from(m.uploaded_bytes));
        out.insert("snapshot_publication_duration_ms_total".into(), Value::from(m.duration_ms_total));
        out.insert("snapshot_publication_duration_ms_max".into(), Value::from(m.duration_ms_max));
        out.insert("snapshot_compact_after_layers".into(), Value::from(self.cfg.compact_after_layers as u64));
        out.insert("snapshot_compact_after_bytes".into(), Value::from(self.cfg.compact_after_bytes));
        out.insert("snapshot_publication_limit".into(), Value::from(self.cfg.max_concurrent_publications as u64));
        out.insert("snapshot_publication_active".into(), Value::from(m.active));
        out.insert("snapshot_publication_waiting".into(), Value::from(m.waiting));
        out.insert("snapshot_publication_queue_wait_ms_total".into(), Value::from(m.queue_wait_ms_total));
        out.insert("snapshot_publication_queue_wait_ms_max".into(), Value::from(m.queue_wait_ms_max));
        out
    }
}

// --- Private OCI Registry Snapshot Publisher ---

#[derive(Debug, Clone)]
pub struct RegistryPublisherConfig {
    pub registry_url: String,
    pub repository: String,
    pub stream_socket_root: PathBuf,
    pub upload_chunk_bytes: usize,
    pub max_concurrent_publications: usize,
    pub compact_after_layers: usize,
    pub compact_after_bytes: u64,
    pub timeout: Duration,
}

pub struct RegistrySnapshotPublisher {
    cfg: RegistryPublisherConfig,
    https: bool,
    connect_addr: String,
    sni_host: String,
    host_header: String,
    repo_blob_url: String,
    tls: TlsConnector,
    rt: tokio::runtime::Handle,
    pub_sem: Arc<tokio::sync::Semaphore>,
    completed: CompletedUploads,
    metrics: Mutex<PublisherCounters>,
}

impl RegistrySnapshotPublisher {
    pub fn new(cfg: RegistryPublisherConfig, rt: tokio::runtime::Handle) -> Result<Self, StorageError> {
        let base = cfg.registry_url.trim().trim_end_matches('/');
        let uri: Uri = base.parse().map_err(|_| StorageError::Node(format!("invalid registry url: {base}")))?;
        let https = uri.scheme_str() == Some("https");
        let auth = uri.authority().ok_or_else(|| StorageError::Node("registry url missing host".into()))?;
        let host = auth.host().to_string();
        let port = auth.port_u16().unwrap_or(if https { 443 } else { 80 });
        let connect_addr = if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") };
        let repo_blob_url = format!("{base}/v2/{}/blobs", aws_escape(&cfg.repository, true));
        let max_pub = cfg.max_concurrent_publications.max(1);
        Ok(Self {
            cfg,
            https,
            connect_addr,
            sni_host: host,
            host_header: auth.as_str().to_string(),
            repo_blob_url,
            tls: build_tls_connector(),
            rt,
            pub_sem: Arc::new(tokio::sync::Semaphore::new(max_pub)),
            completed: CompletedUploads::new(1024),
            metrics: Mutex::new(PublisherCounters::default()),
        })
    }

    fn reg_req(&self, method: Method, path: &str, headers: &[(String, String)], body: Bytes) -> Result<(StatusCode, HeaderMap, Bytes), StorageError> {
        let p = if path.starts_with("http://") || path.starts_with("https://") {
            path.parse::<Uri>()
                .ok()
                .and_then(|u| u.path_and_query().map(|pq| pq.as_str().to_string()))
                .unwrap_or_else(|| path.to_string())
        } else {
            path.to_string()
        };
        self.rt.block_on(http_send(
            &self.tls,
            self.https,
            &self.connect_addr,
            &self.sni_host,
            &self.host_header,
            method,
            &p,
            headers,
            body,
            self.cfg.timeout,
            4 * 1024 * 1024,
        ))
    }

    fn blob_exists(&self, digest: &str) -> Result<bool, StorageError> {
        let (st, _, _) = self.reg_req(Method::HEAD, &format!("/v2/{}/blobs/{digest}", self.cfg.repository), &[], Bytes::new())?;
        Ok(st == StatusCode::OK)
    }

    fn start_upload(&self) -> Result<String, StorageError> {
        let (st, hdrs, _) = self.reg_req(Method::POST, &format!("/v2/{}/blobs/uploads/", self.cfg.repository), &[], Bytes::new())?;
        if st != StatusCode::ACCEPTED {
            return Err(StorageError::Node(format!("registry start upload returned {st}")));
        }
        hdrs.get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| StorageError::Node("registry upload missing Location".into()))
    }

    fn patch_chunk(&self, loc: &str, offset: u64, chunk: &[u8]) -> Result<String, StorageError> {
        let range = format!("{offset}-{}", offset + chunk.len() as u64 - 1);
        let hdrs = vec![
            ("content-type".into(), "application/octet-stream".into()),
            ("content-range".into(), range),
        ];
        let (st, rh, _) = self.reg_req(Method::PATCH, loc, &hdrs, Bytes::copy_from_slice(chunk))?;
        if !st.is_success() {
            return Err(StorageError::Node(format!("registry PATCH chunk returned {st}")));
        }
        Ok(rh.get(header::LOCATION).and_then(|v| v.to_str().ok()).map(str::to_string).unwrap_or_else(|| loc.to_string()))
    }

    fn finish_upload(&self, loc: &str, digest: &str) -> Result<(), StorageError> {
        let sep = if loc.contains('?') { '&' } else { '?' };
        let path = format!("{loc}{sep}digest={digest}");
        let (st, _, _) = self.reg_req(Method::PUT, &path, &[], Bytes::new())?;
        if st != StatusCode::CREATED && !st.is_success() {
            return Err(StorageError::Node(format!("registry finish upload returned {st}")));
        }
        Ok(())
    }

    fn upload_bytes(&self, payload: &[u8]) -> Result<String, StorageError> {
        let digest = sha256_digest(payload);
        if self.blob_exists(&digest)? {
            return Ok(digest);
        }
        let mut loc = self.start_upload()?;
        let mut off = 0u64;
        for chunk in payload.chunks(self.cfg.upload_chunk_bytes.max(1024 * 1024)) {
            loc = self.patch_chunk(&loc, off, chunk)?;
            off += chunk.len() as u64;
        }
        self.finish_upload(&loc, &digest)?;
        Ok(digest)
    }

    fn publish_stream<E>(
        &self,
        export_fn: E,
        check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
    ) -> Result<PublishedLayer, StorageError>
    where
        E: FnOnce(&Path) -> Result<SealedLayerDescriptor, StorageError> + Send + 'static,
    {
        check_current()?;
        let mut loc = self.start_upload()?;
        let mut off = 0u64;
        let res = consume_export_stream(
            &self.cfg.stream_socket_root,
            self.cfg.upload_chunk_bytes.max(1024 * 1024),
            self.cfg.timeout,
            export_fn,
            &check_current,
            |chunk| {
                check_current()?;
                loc = self.patch_chunk(&loc, off, chunk)?;
                off += chunk.len() as u64;
                Ok(())
            },
        );
        let desc = match res {
            Ok(d) => d,
            Err(e) => {
                let _ = self.reg_req(Method::DELETE, &loc, &[], Bytes::new());
                return Err(e);
            }
        };
        check_current()?;
        self.finish_upload(&loc, &desc.digest)?;
        if !self.blob_exists(&desc.digest)? {
            return Err(StorageError::Node("registry did not retain uploaded dense layer".into()));
        }
        Ok(PublishedLayer { digest: desc.digest, size: desc.size })
    }
}

impl SnapshotPublisher for RegistrySnapshotPublisher {
    fn publish(
        &self,
        backend: Arc<dyn UblkBackend>,
        source_layer_paths: &[PathBuf],
        virtual_size: u64,
        existing_layers: &[PublishedLayer],
        existing_repo_blob_url: &str,
        global_config_path: Option<&Path>,
        check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
    ) -> Result<SnapshotPublication, StorageError> {
        let started = Instant::now();
        let _permit = loop {
            check_current()?;
            if let Ok(p) = self.pub_sem.clone().try_acquire_owned() {
                break p;
            }
            thread::sleep(Duration::from_millis(50));
        };
        let mut sizes: Vec<u64> = existing_layers.iter().map(|l| l.size).collect();
        for p in source_layer_paths {
            sizes.push(local_layer_data_bytes(p)?);
        }
        let origin_changed = !existing_layers.is_empty()
            && !existing_repo_blob_url.is_empty()
            && existing_repo_blob_url.trim_end_matches('/') != self.repo_blob_url.trim_end_matches('/');
        let compact_start = snapshot_compaction_start(
            &sizes,
            self.cfg.compact_after_layers,
            self.cfg.compact_after_bytes,
            !existing_layers.is_empty(),
            origin_changed,
        );
        let should_compact = compact_start.is_some();
        let mut uploaded = 0u64;
        let layers = if let Some(cs) = compact_start {
            let cs = cs.min(existing_layers.len());
            let gcfg = global_config_path.ok_or_else(|| StorageError::Node("compacted publication requires global config".into()))?;
            let merged = publish_compacted_via(
                &self.cfg.stream_socket_root,
                &existing_layers[cs..],
                if existing_repo_blob_url.is_empty() { &self.repo_blob_url } else { existing_repo_blob_url },
                source_layer_paths,
                gcfg,
                backend.clone(),
                |f| self.publish_stream(f, check_current),
            )?;
            uploaded += merged.size;
            let mut out = existing_layers[..cs].to_vec();
            out.push(merged);
            out
        } else {
            let mut out = existing_layers.to_vec();
            for p in source_layer_paths {
                let id_key = format!("dense:{:?}", local_layer_identity(p)?);
                let l = if let Some(c) = self.completed.get(&id_key) {
                    if self.blob_exists(&c.digest)? {
                        self.completed.note_reuse(&id_key, c.size);
                        c
                    } else {
                        self.completed.remove(&id_key);
                        let src = p.clone();
                        let b = backend.clone();
                        let nl = self.publish_stream(move |sock| b.export_dense_layer(&src, sock), check_current)?;
                        uploaded += nl.size;
                        self.completed.insert(id_key, nl.clone());
                        nl
                    }
                } else {
                    let src = p.clone();
                    let b = backend.clone();
                    let nl = self.publish_stream(move |sock| b.export_dense_layer(&src, sock), check_current)?;
                    uploaded += nl.size;
                    self.completed.insert(id_key, nl.clone());
                    nl
                };
                out.push(l);
            }
            out
        };
        check_current()?;
        let config = snapshot_config_bytes(virtual_size, &layers);
        let cfg_digest = self.upload_bytes(&config)?;
        let tag = format!("ucloud-storage-v1-{}", cfg_digest.trim_start_matches("sha256:"));
        let manifest = oci_manifest_bytes(&cfg_digest, config.len() as u64, &layers);
        let expected_digest = sha256_digest(&manifest);
        check_current()?;
        let (st, hdrs, _) = self.reg_req(
            Method::PUT,
            &format!("/v2/{}/manifests/{tag}", self.cfg.repository),
            &[("content-type".into(), OCI_MANIFEST_MEDIA_TYPE.into())],
            Bytes::from(manifest),
        )?;
        if !st.is_success() {
            return Err(StorageError::Node(format!("registry PUT manifest returned {st}")));
        }
        let manifest_digest = hdrs
            .get("docker-content-digest")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .unwrap_or(expected_digest);
        let elapsed_ms = started.elapsed().as_millis() as u64;
        {
            let mut m = self.metrics.lock().unwrap();
            m.publications += 1;
            m.compactions += u64::from(should_compact);
            m.uploaded_bytes += uploaded;
            m.duration_ms_total += elapsed_ms;
            m.duration_ms_max = m.duration_ms_max.max(elapsed_ms);
        }
        Ok(SnapshotPublication {
            manifest_digest,
            tag,
            repository: self.cfg.repository.clone(),
            repo_blob_url: self.repo_blob_url.clone(),
            virtual_size,
            layers,
            backend: "registry".into(),
        })
    }

    fn verify(&self, publication: &SnapshotPublication) -> Result<SnapshotPublication, StorageError> {
        if publication.backend != "registry" || publication.repository != self.cfg.repository || publication.repo_blob_url != self.repo_blob_url {
            return Err(StorageError::Conflict("snapshot publication does not match configured registry".into()));
        }
        let (st, _, raw) = self.reg_req(
            Method::GET,
            &format!("/v2/{}/manifests/{}", publication.repository, publication.manifest_digest),
            &[("accept".into(), OCI_MANIFEST_MEDIA_TYPE.into())],
            Bytes::new(),
        )?;
        if !st.is_success() {
            return Err(StorageError::Node(format!("registry GET manifest returned {st}")));
        }
        let manifest: Value = serde_json::from_slice(&raw)
            .map_err(|_| StorageError::Node("snapshot OCI manifest is invalid JSON".into()))?;
        let cfg_digest = manifest.pointer("/config/digest").and_then(Value::as_str).unwrap_or("");
        let (cst, _, cbytes) = self.reg_req(
            Method::GET,
            &format!("/v2/{}/blobs/{cfg_digest}", publication.repository),
            &[],
            Bytes::new(),
        )?;
        if !cst.is_success() || sha256_digest(&cbytes) != cfg_digest {
            return Err(StorageError::Node("snapshot config blob mismatch".into()));
        }
        if cbytes.as_ref() != snapshot_config_bytes(publication.virtual_size, &publication.layers).as_slice() {
            return Err(StorageError::Node("snapshot config does not match publication".into()));
        }
        Ok(publication.clone())
    }

    fn local_layer_sources(&self, paths: &[PathBuf]) -> HashMap<String, PathBuf> {
        self.completed.completed_dense_sources(paths)
    }

    fn metrics(&self) -> Map<String, Value> {
        let m = self.metrics.lock().unwrap();
        let mut out = self.completed.metrics();
        out.insert("snapshot_publications".into(), Value::from(m.publications));
        out.insert("snapshot_compactions".into(), Value::from(m.compactions));
        out.insert("snapshot_uploaded_bytes".into(), Value::from(m.uploaded_bytes));
        out.insert("snapshot_publication_duration_ms_total".into(), Value::from(m.duration_ms_total));
        out.insert("snapshot_publication_duration_ms_max".into(), Value::from(m.duration_ms_max));
        out
    }
}

pub struct PublisherRouter {
    primary: Arc<dyn SnapshotPublisher>,
    verifiers: HashMap<String, Arc<dyn SnapshotPublisher>>,
}

impl PublisherRouter {
    pub fn new(primary: Arc<dyn SnapshotPublisher>, verifiers: HashMap<String, Arc<dyn SnapshotPublisher>>) -> Self {
        Self { primary, verifiers }
    }
}

impl SnapshotPublisher for PublisherRouter {
    fn publish(
        &self,
        backend: Arc<dyn UblkBackend>,
        source_layer_paths: &[PathBuf],
        virtual_size: u64,
        existing_layers: &[PublishedLayer],
        existing_repo_blob_url: &str,
        global_config_path: Option<&Path>,
        check_current: &(dyn Fn() -> Result<(), StorageError> + Send + Sync),
    ) -> Result<SnapshotPublication, StorageError> {
        self.primary.publish(backend, source_layer_paths, virtual_size, existing_layers, existing_repo_blob_url, global_config_path, check_current)
    }

    fn verify(&self, publication: &SnapshotPublication) -> Result<SnapshotPublication, StorageError> {
        let verifier = self
            .verifiers
            .get(&publication.backend)
            .ok_or_else(|| StorageError::Conflict(format!("snapshot backend {} is not configured", publication.backend)))?;
        verifier.verify(publication)
    }

    fn local_layer_sources(&self, paths: &[PathBuf]) -> HashMap<String, PathBuf> {
        self.primary.local_layer_sources(paths)
    }

    fn metrics(&self) -> Map<String, Value> {
        self.primary.metrics()
    }
}

fn publish_compacted_via<F>(
    stream_root: &Path,
    existing_layers: &[PublishedLayer],
    repo_blob_url: &str,
    source_layer_paths: &[PathBuf],
    global_config_path: &Path,
    backend: Arc<dyn UblkBackend>,
    run_stream: F,
) -> Result<PublishedLayer, StorageError>
where
    F: FnOnce(Box<dyn FnOnce(&Path) -> Result<SealedLayerDescriptor, StorageError> + Send + 'static>) -> Result<PublishedLayer, StorageError>,
{
    fs::create_dir_all(stream_root).map_err(|e| StorageError::Node(e.to_string()))?;
    let work = stream_root.join(format!("compact-config-{}", &random_hex32()[..12]));
    fs::create_dir_all(&work).map_err(|e| StorageError::Node(e.to_string()))?;
    let src_cfg = work.join("source.json");
    let mut lowers: Vec<Value> = existing_layers.iter().map(|l| json!({"digest": l.digest, "size": l.size})).collect();
    for p in source_layer_paths {
        lowers.push(json!({"file": p.to_string_lossy()}));
    }
    let cfg = json!({
        "lowers": lowers,
        "repoBlobUrl": if existing_layers.is_empty() { "" } else { repo_blob_url },
        "resultFile": "",
        "upper": {},
    });
    fs::write(&src_cfg, canonical_json(&cfg)).map_err(|e| StorageError::Node(e.to_string()))?;
    let gcfg = global_config_path.to_path_buf();
    let cfg_for_closure = src_cfg.clone();
    let res = run_stream(Box::new(move |sock| {
        backend.export_compacted_image(&cfg_for_closure, &gcfg, sock, None)
    }));
    let _ = fs::remove_dir_all(&work);
    res
}
