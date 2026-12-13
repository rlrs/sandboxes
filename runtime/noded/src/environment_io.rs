//! Nodewide privileged immutable environment I/O (`ucloud-noded serve-environment-io`).
//!
//! Replaces the former Python `environment_backend.py`, `environment_nydusd.py`,
//! and `environment_rafs.py` daemon so worker nodes run zero Python daemons while
//! keeping `ucloud-environment-io.service` independent of `ucloud-sandbox-noded.service`
//! restarts.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use hyper::Uri;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, watch};

use crate::ed25519::{content_digest, decode_base64_strict, load_trusted_keys, verify};
use crate::fsutil::ensure_private_dir;
use crate::http_util::{build_http_client, read_bounded};
use crate::image::{MAX_RPC_BYTES, NO_BLOCK_DEVICE, mountinfo_has_mount, statx_mount_root};
use crate::registry::is_prefixed_digest;
use crate::registry_client::RegistryHttpClient;
use crate::rootfs::json_canonical;

const OCI_IMAGE: &str = "application/vnd.oci.image.manifest.v1+json";
const COMPONENT_MEDIA_TYPE: &str = "application/vnd.ucloud.environment.erofs.v1+json";
const RAFS_SCHEMA: &str = "ucloud-environment-rafs-v1";
const RAFS_DOMAIN: &[u8] = b"ucloud.immutable-environment-rafs.v1\0";
const RAFS_CONVERTER: &str = "nydus-image v2.4.5";
const EMPTY_LAYER_DIFF_ID: &str =
    "sha256:5f70bf18a086007016e948b04aed3b82103a36bea41755b6cddfaf10ace3c6ef";
const MAX_INDEX_BYTES: usize = 16 * 1024 * 1024;
const MAX_SOURCE_LAYERS: usize = 128;
const CHUNK_BYTES: u32 = 256 * 1024;
const BLOCK: usize = 4096;
const MAX_BOOTSTRAP_BYTES: usize = 128 * 1024 * 1024;
const MAX_CHUNK_MAP_BYTES: usize = 48 * 1024 * 1024;
const MAX_MAP_ENTRIES: usize = 1 << 20;
const MAX_REGIONS: usize = 254;
const RAFS_SHA256: u64 = 0x8;
const RAFS_BLAKE3: u64 = 0x4;
const RAFS_ZSTD: u64 = 0x80;
const CHUNK_INFO_SIZE: usize = 80;
const MAP_MAGIC: &[u8; 8] = b"UCCMAP\x00\x01";
const MAP_HEADER_SIZE: usize = 32;
const MAP_REGION_SIZE: usize = 40;
const MAP_ENTRY_SIZE: usize = 44;

const RAFS_ATTACH_CONCURRENCY: usize = 8;
const BACKEND_TIMEOUT_SECS: u64 = 30;
const BACKEND_RETRIES: u64 = 8;
const NBD_TIMEOUT_SECS: libc::c_ulong = 600;
const NYDUSD_READY_TIMEOUT: Duration = Duration::from_secs(30);
const NYDUSD_THREADS: usize = 2;
const IDLE_COMPONENT_SOFT_LIMIT: usize = 32;
const IDLE_COMPONENT_TTL: Duration = Duration::from_secs(600);
const IDLE_REAP_INTERVAL: Duration = Duration::from_secs(60);

// Linux NBD ioctl numbers (_IO(0xab, ...)).
const NBD_CLEAR_SOCK: libc::c_ulong = 0xAB04;
const NBD_DISCONNECT: libc::c_ulong = 0xAB08;
const NBD_SET_TIMEOUT: libc::c_ulong = 0xAB09;

#[derive(Clone, Debug)]
pub struct EnvironmentIoConfig {
    pub root: PathBuf,
    pub socket: PathBuf,
    pub cache_bytes: u64,
    pub attach_concurrency: usize,
    pub registry_url: String,
    pub repository: String,
    pub trusted_keys_file: PathBuf,
    pub chunk_index_url: String,
    pub chunk_index_token_file: PathBuf,
    pub chunk_store_url: String,
    pub nydusd_path: PathBuf,
    pub nydusd_sha256: String,
}

// ---------------------------------------------------------------------------
// Mount table dependency inspection (/proc/self/mountinfo)

fn unescape_mountinfo(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let oct = &bytes[i + 1..i + 4];
            if oct.iter().all(|b| (b'0'..=b'7').contains(b)) {
                let val = ((oct[0] - b'0') << 6) | ((oct[1] - b'0') << 3) | (oct[2] - b'0');
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn with_ancestors<'a>(paths: impl IntoIterator<Item = &'a str>) -> HashSet<String> {
    let mut prefixes = HashSet::new();
    for raw in paths {
        let mut cur = raw;
        while !cur.is_empty() && cur != "/" && prefixes.insert(cur.to_string()) {
            cur = match cur.rsplit_once('/') {
                Some((parent, _)) => parent,
                None => "",
            };
        }
    }
    prefixes
}

pub struct MountTable {
    mountpoints: HashMap<String, HashSet<String>>,
    devices: HashMap<String, String>,
    held_absolute: HashSet<String>,
    relative: HashSet<String>,
    held_relative: HashMap<PathBuf, HashSet<String>>,
}

impl MountTable {
    pub fn read_system() -> io::Result<Self> {
        Ok(Self::parse(&fs::read_to_string("/proc/self/mountinfo")?))
    }

    pub fn parse(table: &str) -> Self {
        let mut mountpoints: HashMap<String, HashSet<String>> = HashMap::new();
        let mut devices: HashMap<String, String> = HashMap::new();
        let mut absolute = HashSet::new();
        let mut relative = HashSet::new();
        for line in table.lines() {
            let Some((before, after)) = line.split_once(" - ") else {
                continue;
            };
            let fields: Vec<&str> = before.split_whitespace().collect();
            let details: Vec<&str> = after.split_whitespace().collect();
            if fields.len() < 5 || details.len() < 3 {
                continue;
            }
            let dev = fields[2].to_string();
            let mountpoint = unescape_mountinfo(fields[4]);
            mountpoints.entry(dev.clone()).or_default().insert(mountpoint.clone());
            devices.insert(mountpoint, dev);
            if details[0] != "overlay" {
                continue;
            }
            for option in details[2].split(',') {
                let lowers = option
                    .strip_prefix("lowerdir=")
                    .or_else(|| option.strip_prefix("lowerdir+="));
                let Some(lowers) = lowers else {
                    continue;
                };
                for lower in lowers.split(':') {
                    let lower = unescape_mountinfo(lower);
                    if lower.starts_with('/') {
                        absolute.insert(lower);
                    } else if !lower.is_empty() {
                        relative.insert(lower);
                    }
                }
            }
        }
        let held_absolute = with_ancestors(absolute.iter().map(String::as_str));
        MountTable { mountpoints, devices, held_absolute, relative, held_relative: HashMap::new() }
    }

    fn bound_elsewhere(&self, device: &str, target: &str) -> bool {
        self.mountpoints
            .get(device)
            .is_some_and(|set| set.iter().any(|mp| mp != target))
    }

    fn is_lower(&mut self, path: &Path) -> bool {
        let target = path.to_string_lossy();
        if self.held_absolute.contains(target.as_ref()) {
            return true;
        }
        let Some(parent) = path.parent() else {
            return false;
        };
        let parent_buf = parent.to_path_buf();
        let held = self.held_relative.entry(parent_buf).or_insert_with(|| {
            let joined: Vec<String> = self
                .relative
                .iter()
                .map(|rel| parent.join(rel).to_string_lossy().into_owned())
                .collect();
            with_ancestors(joined.iter().map(String::as_str))
        });
        held.contains(target.as_ref())
    }

    pub fn has_dependents(&mut self, path: &Path, include_bind_mounts: bool) -> bool {
        if include_bind_mounts
            && let Ok(meta) = fs::metadata(path)
        {
            let dev = meta.dev();
            let key = format!("{}:{}", dev_major(dev), dev_minor(dev));
            if self.bound_elsewhere(&key, &path.to_string_lossy()) {
                return true;
            }
        }
        self.is_lower(path)
    }

    pub fn holds(&mut self, path: &Path) -> bool {
        let target = path.to_string_lossy().into_owned();
        let Some(device) = self.devices.get(&target).cloned() else {
            return false;
        };
        self.bound_elsewhere(&device, &target) || self.is_lower(path)
    }
}

/// Linux `dev_t` major/minor decoding (same bit layout as glibc/musl `sys/sysmacros.h`),
/// written in pure Rust so `build_pinned.sh`'s static `libc::*` symbol audit passes.
fn dev_major(dev: u64) -> u32 {
    (((dev >> 32) & 0xffff_f000) | ((dev >> 8) & 0x0000_0fff)) as u32
}

fn dev_minor(dev: u64) -> u32 {
    (((dev >> 12) & 0xffff_ff00) | (dev & 0x0000_00ff)) as u32
}

// ---------------------------------------------------------------------------
// Signed RAFS component + binary bootstrap / chunk-map verification

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub digest: String,
    pub size: usize,
}

#[derive(Clone, Debug)]
pub struct RafsComponent {
    pub bootstrap: ObjectRef,
    pub chunk_map: ObjectRef,
    pub device_size: u64,
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn parse_object_ref(raw: &Value, max_size: usize) -> Result<ObjectRef, String> {
    let obj = raw.as_object().ok_or("invalid RAFS object descriptor")?;
    let keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    if keys != BTreeSet::from(["digest", "size"]) {
        return Err("invalid RAFS object descriptor".into());
    }
    let digest = obj["digest"]
        .as_str()
        .filter(|d| is_prefixed_digest(d))
        .ok_or("immutable environment requires a SHA256 digest")?
        .to_string();
    let size = obj["size"]
        .as_u64()
        .filter(|&n| n > 0 && (n as usize) <= max_size)
        .ok_or("invalid RAFS object descriptor")? as usize;
    Ok(ObjectRef { digest, size })
}

pub fn authenticate_rafs_component(
    raw: &Value,
    trusted_keys: &HashMap<String, [u8; 32]>,
) -> Result<RafsComponent, String> {
    let obj = raw.as_object().ok_or("invalid environment component schema")?;
    let keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    if keys
        != BTreeSet::from([
            "schema",
            "source_image",
            "source_layers",
            "bootstrap",
            "chunk_map",
            "device_size",
            "format",
            "producer_key",
            "signature",
        ])
    {
        return Err("invalid environment component schema".into());
    }
    if obj["schema"].as_str() != Some(RAFS_SCHEMA) {
        return Err("unqualified immutable environment format/provenance".into());
    }
    let fmt = obj["format"]
        .as_object()
        .ok_or("unqualified immutable environment format/provenance")?;
    let layout = fmt
        .get("layout")
        .and_then(Value::as_str)
        .filter(|l| *l == "image" || *l == "layer")
        .ok_or("unqualified immutable environment format/provenance")?;
    let expected_fmt = json!({
        "rafs": 6,
        "converter": RAFS_CONVERTER,
        "chunk_bytes": CHUNK_BYTES,
        "digester": "sha256",
        "compressor": "zstd",
        "layout": layout,
    });
    if obj["format"] != expected_fmt {
        return Err("unqualified immutable environment format/provenance".into());
    }
    let layers = obj["source_layers"]
        .as_array()
        .ok_or("invalid environment component schema")?;
    let source_image = match &obj["source_image"] {
        Value::Null => None,
        Value::String(s) if is_prefixed_digest(s) => Some(s.as_str()),
        _ => return Err("immutable environment requires a SHA256 digest".into()),
    };
    if layers.is_empty()
        || layers.len() > MAX_SOURCE_LAYERS
        || (layout == "layer") != source_image.is_none()
        || (layout == "layer" && layers.len() != 1)
    {
        return Err("invalid RAFS environment source".into());
    }
    for layer in layers {
        let Some(d) = layer.as_str().filter(|d| is_prefixed_digest(d)) else {
            return Err("immutable environment requires a SHA256 digest".into());
        };
        if d == EMPTY_LAYER_DIFF_ID {
            return Err("invalid RAFS environment source".into());
        }
    }
    let producer_key = obj["producer_key"]
        .as_str()
        .filter(|d| is_prefixed_digest(d))
        .ok_or("immutable environment requires a SHA256 digest")?;
    let bootstrap = parse_object_ref(&obj["bootstrap"], MAX_BOOTSTRAP_BYTES)?;
    let chunk_map = parse_object_ref(&obj["chunk_map"], MAX_CHUNK_MAP_BYTES)?;
    let device_size = obj["device_size"]
        .as_u64()
        .filter(|&n| n > 0 && n < (1u64 << 44) && n % (BLOCK as u64) == 0)
        .ok_or("invalid RAFS device size")?;
    let sig_str = obj["signature"]
        .as_str()
        .ok_or("invalid environment producer signature")?;
    let sig_bytes = decode_base64_strict(sig_str).map_err(|_| "invalid environment producer signature")?;
    let sig: [u8; 64] = sig_bytes
        .try_into()
        .map_err(|_| "invalid environment producer signature")?;
    let Some(public_key) = trusted_keys.get(producer_key) else {
        return Err("environment producer is not trusted".into());
    };
    if content_digest(public_key) != producer_key {
        return Err("environment producer is not trusted".into());
    }
    let mut unsigned = obj.clone();
    unsigned.remove("signature");
    let canonical = json_canonical(&Value::Object(unsigned));
    let mut message = Vec::with_capacity(RAFS_DOMAIN.len() + canonical.len());
    message.extend_from_slice(RAFS_DOMAIN);
    message.extend_from_slice(canonical.as_bytes());
    if !verify(public_key, &message, &sig) {
        return Err("environment producer signature did not verify".into());
    }
    Ok(RafsComponent { bootstrap, chunk_map, device_size })
}

async fn load_rafs_component(
    registry: &RegistryHttpClient,
    repository: &str,
    digest: &str,
    trusted_keys: &HashMap<String, [u8; 32]>,
) -> Result<RafsComponent, String> {
    if !is_prefixed_digest(digest) {
        return Err("immutable environment requires a SHA256 digest".into());
    }
    let (doc, _) = registry
        .manifest_document(repository, digest)
        .await
        .map_err(|e| e.to_string())?;
    if content_digest(json_canonical(&doc).as_bytes()) != digest {
        return Err("environment manifest content identity mismatch".into());
    }
    let obj = doc.as_object().ok_or("invalid environment OCI metadata")?;
    let config = obj
        .get("config")
        .and_then(Value::as_object)
        .ok_or("invalid environment OCI metadata")?;
    let config_size = config
        .get("size")
        .and_then(Value::as_u64)
        .filter(|&n| n > 0 && (n as usize) <= MAX_INDEX_BYTES)
        .ok_or("invalid environment OCI metadata")? as usize;
    let config_digest = config
        .get("digest")
        .and_then(Value::as_str)
        .filter(|d| is_prefixed_digest(d))
        .ok_or("immutable environment requires a SHA256 digest")?;
    if obj.get("schemaVersion").and_then(Value::as_u64) != Some(2)
        || obj.get("mediaType").and_then(Value::as_str) != Some(OCI_IMAGE)
        || config.get("mediaType").and_then(Value::as_str) != Some(COMPONENT_MEDIA_TYPE)
    {
        return Err("invalid environment OCI metadata".into());
    }
    if obj.get("layers").and_then(Value::as_array).is_none_or(|a| !a.is_empty()) {
        return Err("environment OCI dependency closure differs from signed index".into());
    }
    let payload = registry
        .blob_bytes(repository, config_digest, config_size)
        .await
        .map_err(|e| e.to_string())?;
    if payload.len() != config_size || content_digest(&payload) != config_digest {
        return Err("environment index content identity mismatch".into());
    }
    let parsed: Value =
        serde_json::from_slice(&payload).map_err(|e| format!("invalid component JSON: {e}"))?;
    authenticate_rafs_component(&parsed, trusted_keys)
}

pub fn zstd_decompress_exact(payload: &[u8], expected_size: usize) -> Result<Vec<u8>, String> {
    let mut decoder = ruzstd::decoding::StreamingDecoder::new(payload)
        .map_err(|_| "zstd payload does not decode to its declared size".to_string())?;
    let mut out = Vec::with_capacity(expected_size);
    let mut limited = (&mut decoder).take((expected_size as u64) + 1);
    limited
        .read_to_end(&mut out)
        .map_err(|_| "zstd payload does not decode to its declared size".to_string())?;
    if out.len() != expected_size {
        return Err("zstd payload does not decode to its declared size".into());
    }
    // Reject trailing garbage after the zstd frame.
    let remaining = decoder.into_inner();
    if !remaining.is_empty() {
        return Err("zstd payload does not decode to its declared size".into());
    }
    Ok(out)
}

fn le_u16(data: &[u8], off: usize) -> u16 {
    u16::from_le_bytes(data[off..off + 2].try_into().unwrap())
}

fn le_u32(data: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(data[off..off + 4].try_into().unwrap())
}

fn le_u64(data: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(data[off..off + 8].try_into().unwrap())
}

fn round_up_block(value: u64) -> u64 {
    let b = BLOCK as u64;
    value.div_ceil(b) * b
}

/// Parse a RAFS v6 bootstrap's device table: `(blob_id_hex, blocks, mapped_blkaddr)`.
pub fn bootstrap_devices(data: &[u8]) -> Result<Vec<(String, u32, u32)>, String> {
    let size = data.len();
    if size < 1024 + 128 + 40 || size > MAX_BOOTSTRAP_BYTES || size % BLOCK != 0 {
        return Err("invalid RAFS bootstrap size".into());
    }
    let magic = le_u32(data, 1024);
    let blkszbits = data[1024 + 12];
    let extra_devices = le_u16(data, 1024 + 86) as usize;
    let devt_slotoff = le_u16(data, 1024 + 88) as usize;
    let flags = le_u64(data, 1024 + 128);
    let chunk_size = le_u32(data, 1024 + 128 + 20);
    let ct_off = le_u64(data, 1024 + 128 + 24) as usize;
    let ct_size = le_u64(data, 1024 + 128 + 32) as usize;
    if magic != 0xE0F5_E1E2 || blkszbits != 12 || chunk_size != CHUNK_BYTES {
        return Err("unsupported RAFS v6 bootstrap".into());
    }
    if (flags & RAFS_SHA256) == 0 || (flags & RAFS_BLAKE3) != 0 || (flags & RAFS_ZSTD) == 0 {
        return Err("RAFS bootstrap must use sha256 chunk digests and zstd".into());
    }
    let dev_end = devt_slotoff
        .checked_mul(128)
        .and_then(|o| extra_devices.checked_mul(128).and_then(|n| o.checked_add(n)));
    let ct_end = ct_off.checked_add(ct_size);
    if extra_devices > MAX_REGIONS
        || dev_end.is_none_or(|e| e > size)
        || ct_size % CHUNK_INFO_SIZE != 0
        || ct_end.is_none_or(|e| e > size)
        || ct_size / CHUNK_INFO_SIZE > MAX_MAP_ENTRIES
    {
        return Err("RAFS bootstrap tables exceed the bootstrap".into());
    }
    let mut devices = Vec::with_capacity(extra_devices);
    for i in 0..extra_devices {
        let base = devt_slotoff * 128 + i * 128;
        let tag_bytes = &data[base..base + 64];
        let trimmed = match tag_bytes.iter().rposition(|&b| b != 0) {
            Some(last) => &tag_bytes[..=last],
            None => &[],
        };
        let blob_id = String::from_utf8_lossy(trimmed).into_owned();
        let blocks = le_u32(data, base + 64);
        let mapped = le_u32(data, base + 68);
        if !is_hex64(&blob_id) || blocks == 0 || mapped == 0 {
            return Err("invalid RAFS device slot".into());
        }
        devices.push((blob_id, blocks, mapped));
    }
    Ok(devices)
}

/// Parse an encoded chunk map header and regions: `(bootstrap_size, device_size, [(blob_hex, mapped, blocks)])`.
pub fn chunk_map_regions(payload: &[u8]) -> Result<(u64, u64, Vec<(String, u32, u32)>), String> {
    if payload.len() < MAP_HEADER_SIZE {
        return Err("chunk map is truncated".into());
    }
    if &payload[..8] != MAP_MAGIC {
        return Err("invalid chunk map encoding".into());
    }
    let bootstrap_size = le_u64(payload, 8);
    let device_size = le_u64(payload, 16);
    let regions_count = le_u32(payload, 24) as usize;
    let entries_count = le_u32(payload, 28) as usize;
    let body = MAP_HEADER_SIZE + regions_count * MAP_REGION_SIZE;
    let expected_len = body
        .checked_add(entries_count.saturating_mul(MAP_ENTRY_SIZE))
        .unwrap_or(usize::MAX);
    if regions_count > MAX_REGIONS || entries_count > MAX_MAP_ENTRIES || payload.len() != expected_len {
        return Err("invalid chunk map encoding".into());
    }
    if bootstrap_size == 0 || bootstrap_size > MAX_BOOTSTRAP_BYTES as u64 {
        return Err("chunk map regions overlap".into());
    }
    let mut regions = Vec::with_capacity(regions_count);
    let mut end = round_up_block(bootstrap_size);
    for i in 0..regions_count {
        let base = MAP_HEADER_SIZE + i * MAP_REGION_SIZE;
        let blob_hex: String = payload[base..base + 32].iter().map(|b| format!("{b:02x}")).collect();
        let mapped = le_u32(payload, base + 32);
        let blocks = le_u32(payload, base + 36);
        if (mapped as u64) * (BLOCK as u64) < end || blocks == 0 {
            return Err("chunk map regions overlap".into());
        }
        end = ((mapped as u64) + (blocks as u64)) * (BLOCK as u64);
        regions.push((blob_hex, mapped, blocks));
    }
    if device_size != end {
        return Err("chunk map device size differs from its regions".into());
    }
    Ok((bootstrap_size, device_size, regions))
}

struct VerifiedImage {
    digest: String,
    bootstrap_path: PathBuf,
    device_size: u64,
    blobs: Vec<String>,
}

async fn fetch_store_object(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    let resp = client
        .get(url)
        .header("Authorization", format!("Bearer {token}"))
        .timeout(Duration::from_secs(60))
        .send()
        .await
        .map_err(|e| format!("chunk store request failed: {e}"))?;
    let status = resp.status();
    let bytes = read_bounded(resp, max_bytes).await?;
    if !status.is_success() {
        return Err(format!("chunk store returned HTTP {}", status.as_u16()));
    }
    Ok(bytes.to_vec())
}

async fn load_nydusd_image(
    digest: &str,
    component: &RafsComponent,
    http: &reqwest::Client,
    store_url: &str,
    token: &str,
    meta_root: &Path,
) -> Result<VerifiedImage, String> {
    let base = format!("{}/v1/objects/meta/", store_url.trim_end_matches('/'));
    let boot_url = format!("{base}{}.boot.zst", &component.bootstrap.digest[7..]);
    let map_url = format!("{base}{}.map", &component.chunk_map.digest[7..]);
    let boot_limit = component.bootstrap.size + component.bootstrap.size / 64 + (1 << 20);
    let (compressed, encoded) = tokio::try_join!(
        fetch_store_object(http, &boot_url, token, boot_limit),
        fetch_store_object(http, &map_url, token, component.chunk_map.size),
    )?;
    let boot_size = component.bootstrap.size;
    let boot_digest = component.bootstrap.digest.clone();
    let map_size = component.chunk_map.size;
    let map_digest = component.chunk_map.digest.clone();
    let expected_dev_size = component.device_size;
    let digest_owned = digest.to_string();
    let meta_root_owned = meta_root.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let bootstrap = zstd_decompress_exact(&compressed, boot_size)?;
        if content_digest(&bootstrap) != boot_digest {
            return Err("RAFS bootstrap identity mismatch".into());
        }
        if encoded.len() != map_size || content_digest(&encoded) != map_digest {
            return Err("RAFS chunk map identity mismatch".into());
        }
        let (bootstrap_size, device_size, mut regions) = chunk_map_regions(&encoded)?;
        let mut dev_regions: Vec<(String, u32, u32)> = bootstrap_devices(&bootstrap)?
            .into_iter()
            .map(|(blob, blocks, mapped)| (blob, mapped, blocks))
            .collect();
        regions.sort();
        dev_regions.sort();
        if bootstrap_size != bootstrap.len() as u64
            || device_size != expected_dev_size
            || regions != dev_regions
        {
            return Err("RAFS chunk map regions differ from the bootstrap's device table".into());
        }
        let blobs: Vec<String> = regions.into_iter().map(|(blob, _, _)| blob).collect();
        let target = meta_root_owned.join(format!("{}.boot", &digest_owned[7..]));
        let tmp = meta_root_owned.join(format!(
            "{}.boot.{}.{:?}",
            &digest_owned[7..],
            std::process::id(),
            std::thread::current().id()
        ));
        fs::write(&tmp, &bootstrap).map_err(|e| format!("write bootstrap: {e}"))?;
        fs::rename(&tmp, &target).map_err(|e| format!("publish bootstrap: {e}"))?;
        Ok(VerifiedImage {
            digest: digest_owned,
            bootstrap_path: target,
            device_size,
            blobs,
        })
    })
    .await
    .map_err(|e| format!("bootstrap task failed: {e}"))?
}

// ---------------------------------------------------------------------------
// nydusd NBD device manager

fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 1 << 16];
    loop {
        let n = file.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

struct NydusdState {
    users: HashMap<String, usize>,
    ready: HashSet<String>,
    preparing: HashMap<String, Arc<AsyncMutex<()>>>,
}

struct NydusdFactory {
    nydusd: PathBuf,
    scheme: String,
    host: String,
    token: String,
    root: PathBuf,
    cache: PathBuf,
    state: StdMutex<NydusdState>,
}

impl NydusdFactory {
    fn new(
        nydusd: PathBuf,
        expected_sha256: &str,
        store_url: &str,
        token: String,
        root: PathBuf,
    ) -> Result<Self, String> {
        if sha256_file(&nydusd)? != expected_sha256 {
            return Err("nydusd does not match its pinned sha256".into());
        }
        let uri: Uri = store_url
            .trim()
            .trim_end_matches('/')
            .parse()
            .map_err(|_| format!("invalid chunk store url: {store_url}"))?;
        let scheme = uri
            .scheme_str()
            .filter(|s| *s == "http" || *s == "https")
            .ok_or("invalid chunk store url scheme")?
            .to_string();
        let host = uri
            .authority()
            .ok_or("chunk store url missing authority")?
            .as_str()
            .to_string();
        let _ = fs::remove_dir_all(&root);
        ensure_private_dir(&root).map_err(|e| e.to_string())?;
        let cache = root.join("cache");
        ensure_private_dir(&cache).map_err(|e| e.to_string())?;
        Ok(NydusdFactory {
            nydusd,
            scheme,
            host,
            token,
            root,
            cache,
            state: StdMutex::new(NydusdState {
                users: HashMap::new(),
                ready: HashSet::new(),
                preparing: HashMap::new(),
            }),
        })
    }

    fn acquire(&self, blobs: &[String]) {
        let mut st = self.state.lock().unwrap();
        for blob in blobs {
            *st.users.entry(blob.clone()).or_insert(0) += 1;
        }
    }

    fn release(&self, blobs: &[String]) {
        let mut st = self.state.lock().unwrap();
        for blob in blobs {
            if let Some(count) = st.users.get_mut(blob) {
                *count -= 1;
                if *count == 0 {
                    st.users.remove(blob);
                    st.ready.remove(blob);
                    let prefix = format!("{blob}.");
                    if let Ok(entries) = fs::read_dir(&self.cache) {
                        for entry in entries.flatten() {
                            if entry.file_name().to_string_lossy().starts_with(&prefix) {
                                let _ = fs::remove_file(entry.path());
                            }
                        }
                    }
                }
            }
        }
    }

    fn blob_locks_to_prepare(&self, blobs: &[String]) -> Vec<Arc<AsyncMutex<()>>> {
        let mut st = self.state.lock().unwrap();
        let mut unready: Vec<String> = blobs
            .iter()
            .filter(|b| !st.ready.contains(*b))
            .cloned()
            .collect();
        unready.sort();
        unready.dedup();
        unready
            .into_iter()
            .map(|b| st.preparing.entry(b).or_insert_with(|| Arc::new(AsyncMutex::new(()))).clone())
            .collect()
    }

    fn mark_ready(&self, blobs: &[String]) {
        let mut st = self.state.lock().unwrap();
        for b in blobs {
            st.ready.insert(b.clone());
        }
    }

    fn cache_bytes(&self) -> u64 {
        let mut total = 0u64;
        if let Ok(entries) = fs::read_dir(&self.cache) {
            for entry in entries.flatten() {
                if let Ok(meta) = fs::symlink_metadata(entry.path()) {
                    total = total.saturating_add(meta.blocks().saturating_mul(512));
                }
            }
        }
        total
    }
}

struct NydusdDevice {
    path: PathBuf,
    sysfs: PathBuf,
    work: PathBuf,
    bootstrap_path: PathBuf,
    blobs: Vec<String>,
    factory: Arc<NydusdFactory>,
    fd: Option<File>,
    child: StdMutex<Option<Child>>,
}

impl NydusdDevice {
    fn owner_pid_at(sysfs: &Path) -> String {
        fs::read_to_string(sysfs.join("pid"))
            .unwrap_or_default()
            .trim()
            .to_string()
    }

    fn healthy(&self) -> bool {
        let mut guard = self.child.lock().unwrap();
        let running = guard
            .as_mut()
            .is_some_and(|child| matches!(child.try_wait(), Ok(None)));
        running && !Self::owner_pid_at(&self.sysfs).is_empty()
    }

    fn close(&self) {
        if let Some(mut child) = self.child.lock().unwrap().take()
            && matches!(child.try_wait(), Ok(None))
        {
            unsafe {
                libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if !matches!(child.try_wait(), Ok(None)) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            if matches!(child.try_wait(), Ok(None)) {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        if let Some(ref file) = self.fd
            && !Self::owner_pid_at(&self.sysfs).is_empty()
        {
            for cmd in [NBD_DISCONNECT, NBD_CLEAR_SOCK] {
                unsafe {
                    libc::ioctl(file.as_raw_fd(), cmd as _, 0 as libc::c_ulong);
                }
            }
        }
        let _ = fs::remove_dir_all(&self.work);
        let _ = fs::remove_file(&self.bootstrap_path);
        self.factory.release(&self.blobs);
    }
}

impl Drop for NydusdDevice {
    fn drop(&mut self) {
        // Ensure child/work/blobs are released if dropped on an error path.
        if self.child.lock().unwrap().is_some() {
            self.close();
        }
    }
}

enum BindError {
    Busy,
    Other(String),
}

async fn start_nydusd_device(
    device: PathBuf,
    image: VerifiedImage,
    factory: Arc<NydusdFactory>,
) -> Result<Arc<NydusdDevice>, BindError> {
    if !device.is_absolute() {
        return Err(BindError::Other("nydusd needs an absolute NBD device".into()));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&device)
        .map_err(|e| BindError::Other(format!("open {}: {e}", device.display())))?;
    let meta = file.metadata().map_err(|e| BindError::Other(e.to_string()))?;
    let rdev = meta.rdev();
    if (meta.mode() & libc::S_IFMT) != libc::S_IFBLK || dev_major(rdev) != 43 {
        return Err(BindError::Other("nydusd export requires a real Linux NBD device".into()));
    }
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) || err.raw_os_error() == Some(libc::EAGAIN) {
            return Err(BindError::Busy);
        }
        return Err(BindError::Other(format!("flock {}: {err}", device.display())));
    }
    let sysfs = PathBuf::from("/sys/dev/block").join(format!("{}:{}", dev_major(rdev), dev_minor(rdev)));
    if !NydusdDevice::owner_pid_at(&sysfs).is_empty() {
        return Err(BindError::Busy);
    }
    let hex = &image.digest[7..];
    let dev_name = device.file_name().unwrap_or_default().to_string_lossy();
    let work = factory.root.join(format!("{hex}-{dev_name}"));
    let _ = fs::remove_dir_all(&work);
    ensure_private_dir(&work).map_err(|e| BindError::Other(e.to_string()))?;

    factory.acquire(&image.blobs);
    let cfg = json!({
        "type": "bootstrap",
        "id": &hex[..16],
        "domain_id": "block-nbd",
        "config_v2": {
            "version": 2,
            "id": &hex[..16],
            "backend": {
                "type": "registry",
                "registry": {
                    "scheme": factory.scheme,
                    "host": factory.host,
                    "repo": format!("virtual/{hex}"),
                    "registry_token": factory.token,
                    "timeout": BACKEND_TIMEOUT_SECS,
                    "connect_timeout": 5,
                    "retry_limit": BACKEND_RETRIES,
                }
            },
            "cache": {
                "type": "filecache",
                "validate": true,
                "filecache": {"work_dir": factory.cache.to_string_lossy()},
            },
            "metadata_path": image.bootstrap_path.to_string_lossy(),
        }
    });
    let cfg_path = work.join("config.json");
    let write_res = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&cfg_path)
        .and_then(|mut f| f.write_all(cfg.to_string().as_bytes()));
    if let Err(err) = write_res {
        let _ = fs::remove_dir_all(&work);
        factory.release(&image.blobs);
        return Err(BindError::Other(format!("write nydusd config: {err}")));
    }

    let locks = factory.blob_locks_to_prepare(&image.blobs);
    let mut guards = Vec::with_capacity(locks.len());
    for lock in &locks {
        guards.push(lock.lock().await);
    }

    let log_path = work.join("nydusd.log");
    let log_file = match OpenOptions::new().create(true).append(true).open(&log_path) {
        Ok(f) => f,
        Err(e) => {
            let _ = fs::remove_dir_all(&work);
            factory.release(&image.blobs);
            return Err(BindError::Other(format!("open nydusd.log: {e}")));
        }
    };
    let log_err = match log_file.try_clone() {
        Ok(f) => f,
        Err(e) => {
            let _ = fs::remove_dir_all(&work);
            factory.release(&image.blobs);
            return Err(BindError::Other(e.to_string()));
        }
    };
    let mut cmd = Command::new(&factory.nydusd);
    cmd.arg("nbd")
        .arg(&device)
        .arg("--config")
        .arg(&cfg_path)
        .arg("--threads")
        .arg(NYDUSD_THREADS.to_string())
        .arg("--log-level")
        .arg("warn")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));
    unsafe {
        use std::os::unix::process::CommandExt;
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = fs::remove_dir_all(&work);
            factory.release(&image.blobs);
            return Err(BindError::Other(format!("spawn nydusd: {e}")));
        }
    };

    let dev = Arc::new(NydusdDevice {
        path: device,
        sysfs: sysfs.clone(),
        work: work.clone(),
        bootstrap_path: image.bootstrap_path,
        blobs: image.blobs.clone(),
        factory: factory.clone(),
        fd: Some(file),
        child: StdMutex::new(Some(child)),
    });

    // Wait for kernel NBD device readiness.
    let deadline = Instant::now() + NYDUSD_READY_TIMEOUT;
    let ready = loop {
        let size_ok = fs::read_to_string(sysfs.join("size"))
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .is_some_and(|sectors| sectors.saturating_mul(512) >= image.device_size);
        if size_ok && !NydusdDevice::owner_pid_at(&sysfs).is_empty() {
            break true;
        }
        let exited = dev
            .child
            .lock()
            .unwrap()
            .as_mut()
            .is_none_or(|c| !matches!(c.try_wait(), Ok(None)));
        if exited || Instant::now() >= deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    if !ready {
        let tail = fs::read(&log_path)
            .map(|b| {
                let start = b.len().saturating_sub(400);
                String::from_utf8_lossy(&b[start..]).into_owned()
            })
            .unwrap_or_default();
        dev.close();
        return Err(BindError::Other(format!("nydusd export did not become ready: {tail}")));
    }
    factory.mark_ready(&image.blobs);
    drop(guards);
    if let Some(ref f) = dev.fd {
        unsafe {
            libc::ioctl(f.as_raw_fd(), NBD_SET_TIMEOUT as _, NBD_TIMEOUT_SECS);
        }
    }
    Ok(dev)
}

// ---------------------------------------------------------------------------
// Backend core & Unix socket server

fn discover_nbd_devices() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if let Some(rest) = s.strip_prefix("nbd")
                && !rest.is_empty()
                && rest.bytes().all(|b| b.is_ascii_digit())
            {
                out.push(entry.path());
            }
        }
    }
    out.sort();
    out
}

fn is_mounted(path: &Path) -> bool {
    if let Some(mounted) = statx_mount_root(path) {
        return mounted;
    }
    if mountinfo_has_mount(path) {
        return true;
    }
    Command::new("mountpoint")
        .arg("-q")
        .arg(path)
        .status()
        .is_ok_and(|s| s.success())
}

struct BackendState {
    closed: bool,
    attaching: HashMap<String, watch::Receiver<Option<Result<String, String>>>>,
    reserved: HashSet<PathBuf>,
    active: HashMap<String, Arc<NydusdDevice>>,
    used: HashMap<String, Instant>,
}

struct EnvironmentBackend {
    root: PathBuf,
    mounts: PathBuf,
    meta: PathBuf,
    cache_bytes: u64,
    devices: Vec<PathBuf>,
    registry: RegistryHttpClient,
    repository: String,
    trusted_keys: HashMap<String, [u8; 32]>,
    http: reqwest::Client,
    store_url: String,
    chunk_token: String,
    factory: Arc<NydusdFactory>,
    attach_slots: Arc<Semaphore>,
    evicting: AtomicBool,
    state: StdMutex<BackendState>,
    _lock_file: File,
}

impl EnvironmentBackend {
    fn open(cfg: EnvironmentIoConfig) -> Result<Self, String> {
        if unsafe { libc::geteuid() } != 0 {
            return Err("the artifact I/O backend requires root and registry trust".into());
        }
        if !cfg.root.is_absolute() {
            return Err("environment backend root must be absolute".into());
        }
        ensure_private_dir(&cfg.root).map_err(|e| e.to_string())?;
        let mounts = cfg.root.join("components");
        ensure_private_dir(&mounts).map_err(|e| e.to_string())?;
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(cfg.root.join("owner.lock"))
            .map_err(|e| format!("open owner.lock: {e}"))?;
        if unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err("environment backend owner.lock is already held".into());
        }
        if let Ok(entries) = fs::read_dir(&mounts) {
            for entry in entries.flatten() {
                if is_mounted(&entry.path()) {
                    return Err(
                        "environment backend lost with retained mounts; fence and drain affected sandboxes".into(),
                    );
                }
            }
        }
        let trusted_keys = load_trusted_keys(&cfg.trusted_keys_file)?;
        let registry = RegistryHttpClient::new(&cfg.registry_url).map_err(|e| e.to_string())?;
        let chunk_token = fs::read_to_string(&cfg.chunk_index_token_file)
            .map_err(|e| format!("read chunk index token: {e}"))?
            .trim()
            .to_string();
        if chunk_token.is_empty() {
            return Err("chunk index token file is empty".into());
        }
        let meta = cfg.root.join("rafs");
        let _ = fs::remove_dir_all(&meta);
        ensure_private_dir(&meta).map_err(|e| e.to_string())?;
        let factory = Arc::new(NydusdFactory::new(
            cfg.nydusd_path,
            &cfg.nydusd_sha256,
            &cfg.chunk_store_url,
            chunk_token.clone(),
            cfg.root.join("nydusd"),
        )?);
        let http = build_http_client(reqwest::redirect::Policy::none(), Duration::from_secs(15))?;
        let concurrency = cfg.attach_concurrency.max(RAFS_ATTACH_CONCURRENCY);
        Ok(EnvironmentBackend {
            root: cfg.root,
            mounts,
            meta,
            cache_bytes: cfg.cache_bytes,
            devices: discover_nbd_devices(),
            registry,
            repository: cfg.repository,
            trusted_keys,
            http,
            store_url: cfg.chunk_store_url,
            chunk_token,
            factory,
            attach_slots: Arc::new(Semaphore::new(concurrency)),
            evicting: AtomicBool::new(false),
            state: StdMutex::new(BackendState {
                closed: false,
                attaching: HashMap::new(),
                reserved: HashSet::new(),
                active: HashMap::new(),
                used: HashMap::new(),
            }),
            _lock_file: lock_file,
        })
    }

    fn metrics(&self) -> Value {
        let active = self.state.lock().unwrap().active.len();
        json!({
            "active_components": active,
            "cache_hits": 0,
            "cache_misses": 0,
            "cache_bytes": 0,
            "cache_evictions": 0,
            "read_errors": 0,
            "prefetch_enabled": false,
            "prefetch_chunks": 0,
            "prefetch_bytes": 0,
            "prefetch_errors": 0,
            "prefetch_wait_seconds": 0.0,
            "read_wait_seconds": 0.0,
            "miss_fetch_seconds": 0.0,
        })
    }

    fn pressure(&self) -> Value {
        let active = self.state.lock().unwrap().active.len();
        let used = self.factory.cache_bytes();
        json!({
            "active_components": active,
            "over_cache_budget": used > self.cache_bytes,
        })
    }

    async fn ensure(&self, digest: &str) -> Result<String, String> {
        if !is_prefixed_digest(digest) {
            return Err("immutable environment requires a SHA256 digest".into());
        }
        let was_attached = {
            let st = self.state.lock().unwrap();
            st.active.contains_key(digest) && !st.attaching.contains_key(digest)
        };
        let target = self.attach(digest).await?;
        {
            let mut st = self.state.lock().unwrap();
            st.used.insert(digest.to_string(), Instant::now());
        }
        if !was_attached {
            self.enforce_cache_budget(digest);
        }
        Ok(target)
    }

    async fn attach(&self, digest: &str) -> Result<String, String> {
        let (owner_tx, mut rx) = {
            let mut st = self.state.lock().unwrap();
            if st.closed {
                return Err("environment backend is closed".into());
            }
            if let Some(existing) = st.attaching.get(digest) {
                (None, existing.clone())
            } else if let Some(dev) = st.active.get(digest) {
                if !dev.healthy() {
                    return Err("environment block export failed; fence and drain affected sandboxes".into());
                }
                return Ok(self.mounts.join(&digest[7..]).to_string_lossy().into_owned());
            } else {
                let (tx, rx) = watch::channel(None);
                st.attaching.insert(digest.to_string(), rx.clone());
                (Some(tx), rx)
            }
        };
        let Some(tx) = owner_tx else {
            loop {
                if let Some(res) = rx.borrow().clone() {
                    return res;
                }
                if rx.changed().await.is_err() {
                    return Err("environment attach canceled".into());
                }
            }
        };
        let outcome = self.attach_owned(digest).await;
        {
            let mut st = self.state.lock().unwrap();
            st.attaching.remove(digest);
        }
        let _ = tx.send(Some(outcome.clone()));
        outcome
    }

    async fn attach_owned(&self, digest: &str) -> Result<String, String> {
        let component = load_rafs_component(&self.registry, &self.repository, digest, &self.trusted_keys).await?;
        let _permit = self
            .attach_slots
            .acquire()
            .await
            .map_err(|_| "environment attach semaphore closed".to_string())?;
        let image = load_nydusd_image(
            digest,
            &component,
            &self.http,
            &self.store_url,
            &self.chunk_token,
            &self.meta,
        )
        .await?;
        let target = self.mounts.join(&digest[7..]);
        ensure_private_dir(&target).map_err(|e| e.to_string())?;
        // Durable physical ownership marker before mounting.
        let receipt_path = self.root.join(format!("{}.json", &digest[7..]));
        let receipt_bytes = json_canonical(&json!({"component": digest, "pid": std::process::id()}));
        {
            let mut f = File::create(&receipt_path).map_err(|e| format!("write receipt: {e}"))?;
            f.write_all(receipt_bytes.as_bytes()).map_err(|e| e.to_string())?;
            f.sync_all().map_err(|e| e.to_string())?;
        }
        if let Ok(dir) = File::open(&self.root) {
            let _ = dir.sync_all();
        }
        let selected = match self.bind_device(image).await {
            Ok(dev) => dev,
            Err(err) => {
                let _ = fs::remove_file(&receipt_path);
                return Err(err);
            }
        };
        {
            let mut st = self.state.lock().unwrap();
            st.active.insert(digest.to_string(), selected.clone());
            st.reserved.remove(&selected.path);
        }
        let mount_status = Command::new("mount")
            .args(["-t", "erofs", "-o", "ro"])
            .arg(&selected.path)
            .arg(&target)
            .status();
        match mount_status {
            Ok(s) if s.success() => Ok(target.to_string_lossy().into_owned()),
            Ok(s) => {
                let _ = self.drop_locked(digest);
                Err(format!("mount erofs exited with {s}"))
            }
            Err(e) => {
                let _ = self.drop_locked(digest);
                Err(format!("mount erofs failed: {e}"))
            }
        }
    }

    async fn bind_device(&self, image: VerifiedImage) -> Result<Arc<NydusdDevice>, String> {
        let mut tried: HashSet<PathBuf> = HashSet::new();
        let mut image_opt = Some(image);
        loop {
            let candidate = {
                let mut st = self.state.lock().unwrap();
                if st.closed {
                    return Err("environment backend is closed".into());
                }
                let in_use: HashSet<&PathBuf> = st.active.values().map(|d| &d.path).collect();
                let remaining: Vec<&PathBuf> = self
                    .devices
                    .iter()
                    .filter(|d| !tried.contains(*d) && !in_use.contains(*d))
                    .collect();
                if remaining.is_empty() {
                    return Err(NO_BLOCK_DEVICE.into());
                }
                match remaining.into_iter().find(|d| !st.reserved.contains(*d)) {
                    Some(dev) => {
                        let cloned = dev.clone();
                        st.reserved.insert(cloned.clone());
                        Some(cloned)
                    }
                    None => None,
                }
            };
            let Some(device) = candidate else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            let current = image_opt.take().unwrap();
            let saved_digest = current.digest.clone();
            let saved_boot = current.bootstrap_path.clone();
            let saved_size = current.device_size;
            let saved_blobs = current.blobs.clone();
            match start_nydusd_device(device.clone(), current, self.factory.clone()).await {
                Ok(bound) => return Ok(bound),
                Err(BindError::Busy) => {
                    self.state.lock().unwrap().reserved.remove(&device);
                    tried.insert(device);
                    image_opt = Some(VerifiedImage {
                        digest: saved_digest,
                        bootstrap_path: saved_boot,
                        device_size: saved_size,
                        blobs: saved_blobs,
                    });
                }
                Err(BindError::Other(err)) => {
                    self.state.lock().unwrap().reserved.remove(&device);
                    let _ = fs::remove_file(&saved_boot);
                    return Err(err);
                }
            }
        }
    }

    fn enforce_cache_budget(&self, keep: &str) {
        if self.factory.cache_bytes() <= self.cache_bytes {
            return;
        }
        if self
            .evicting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Ok(mut table) = MountTable::read_system() else {
            self.evicting.store(false, Ordering::Release);
            return;
        };
        let order: Vec<String> = {
            let st = self.state.lock().unwrap();
            let mut items: Vec<(Instant, String)> = st
                .active
                .keys()
                .filter(|d| d.as_str() != keep)
                .map(|d| (*st.used.get(d).unwrap_or(&Instant::now()), d.clone()))
                .collect();
            items.sort_by_key(|(ts, _)| *ts);
            items.into_iter().map(|(_, d)| d).collect()
        };
        for digest in order {
            if table.holds(&self.mounts.join(&digest[7..])) {
                continue;
            }
            if self.drop_component(&digest).unwrap_or(false)
                && self.factory.cache_bytes() <= self.cache_bytes
            {
                break;
            }
        }
        self.evicting.store(false, Ordering::Release);
    }

    /// Reap unreferenced nydusd mounts idle longer than `IDLE_COMPONENT_TTL` once
    /// active components exceed `IDLE_COMPONENT_SOFT_LIMIT`, bounding resident
    /// nydusd processes/threads on image-diverse workers.
    fn evict_idle_components(&self) {
        let now = Instant::now();
        let candidates: Vec<String> = {
            let st = self.state.lock().unwrap();
            if st.active.len() <= IDLE_COMPONENT_SOFT_LIMIT {
                return;
            }
            let mut items: Vec<(Instant, String)> = st
                .active
                .keys()
                .filter_map(|d| {
                    let ts = *st.used.get(d)?;
                    (now.saturating_duration_since(ts) >= IDLE_COMPONENT_TTL).then(|| (ts, d.clone()))
                })
                .collect();
            items.sort_by_key(|(ts, _)| *ts);
            items.into_iter().map(|(_, d)| d).collect()
        };
        if candidates.is_empty() {
            return;
        }
        if self
            .evicting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        if let Ok(mut table) = MountTable::read_system() {
            for digest in candidates {
                let active_count = self.state.lock().unwrap().active.len();
                if active_count <= IDLE_COMPONENT_SOFT_LIMIT {
                    break;
                }
                if table.holds(&self.mounts.join(&digest[7..])) {
                    continue;
                }
                let _ = self.drop_component(&digest);
            }
        }
        self.evicting.store(false, Ordering::Release);
    }

    fn drop_component(&self, digest: &str) -> Result<bool, String> {
        if !is_prefixed_digest(digest) {
            return Err("immutable environment requires a SHA256 digest".into());
        }
        self.drop_locked(digest)
    }

    fn drop_locked(&self, digest: &str) -> Result<bool, String> {
        let mut st = self.state.lock().unwrap();
        if st.attaching.contains_key(digest) {
            return Ok(false);
        }
        let target = self.mounts.join(&digest[7..]);
        let Some(dev) = st.active.get(digest).cloned() else {
            return Ok(!is_mounted(&target));
        };
        if is_mounted(&target) {
            let mut table = MountTable::read_system().map_err(|e| e.to_string())?;
            if table.has_dependents(&target, true) {
                return Ok(false);
            }
            let status = Command::new("umount").arg(&target).status();
            if !status.is_ok_and(|s| s.success()) {
                return Ok(false);
            }
        }
        dev.close();
        st.active.remove(digest);
        st.used.remove(digest);
        let _ = fs::remove_dir(&target);
        let _ = fs::remove_file(self.root.join(format!("{}.json", &digest[7..])));
        Ok(true)
    }

    fn close(&self) {
        let digests: Vec<String> = self.state.lock().unwrap().active.keys().cloned().collect();
        for digest in digests {
            let _ = self.drop_locked(&digest);
        }
        self.state.lock().unwrap().closed = true;
    }
}

async fn handle_client(stream: UnixStream, backend: Arc<EnvironmentBackend>) {
    let Ok(cred) = stream.peer_cred() else {
        return;
    };
    if cred.uid() != unsafe { libc::geteuid() } {
        return;
    }
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = Vec::new();
    let mut limited = (&mut reader).take((MAX_RPC_BYTES as u64) + 1);
    let response = match tokio::time::timeout(Duration::from_secs(60), limited.read_until(b'\n', &mut line)).await {
        Ok(Ok(_)) if line.len() <= MAX_RPC_BYTES && line.ends_with(b"\n") => {
            dispatch_rpc(&line, &backend).await
        }
        _ => json!({"error": "environment request exceeds its bound"}),
    };
    let mut out = json_canonical(&response).into_bytes();
    out.push(b'\n');
    let _ = write_half.write_all(&out).await;
}

async fn dispatch_rpc(raw: &[u8], backend: &EnvironmentBackend) -> Value {
    let parsed: Value = match serde_json::from_slice(raw) {
        Ok(v) => v,
        Err(e) => return json!({"error": e.to_string()}),
    };
    let Some(obj) = parsed.as_object() else {
        return json!({"error": "invalid environment backend request"});
    };
    let method = obj.get("method").and_then(Value::as_str);
    match method {
        Some("metrics") if obj.len() == 1 => json!({"result": backend.metrics()}),
        Some("pressure") if obj.len() == 1 => json!({"result": backend.pressure()}),
        Some("ensure") if obj.len() == 2 => match obj.get("digest").and_then(Value::as_str) {
            Some(digest) => match backend.ensure(digest).await {
                Ok(path) => json!({"result": path}),
                Err(err) => json!({"error": err}),
            },
            None => json!({"error": "invalid environment backend request"}),
        },
        Some("drop") if obj.len() == 2 => match obj.get("digest").and_then(Value::as_str) {
            Some(digest) => match backend.drop_component(digest) {
                Ok(dropped) => json!({"result": dropped}),
                Err(err) => json!({"error": err}),
            },
            None => json!({"error": "invalid environment backend request"}),
        },
        _ => json!({"error": "invalid environment backend request"}),
    }
}

pub async fn serve(
    cfg: EnvironmentIoConfig,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    let socket_path = cfg.socket.clone();
    let backend = Arc::new(EnvironmentBackend::open(cfg)?);
    let parent = socket_path
        .parent()
        .ok_or("environment socket path has no parent directory")?;
    ensure_private_dir(parent).map_err(|e| e.to_string())?;
    if socket_path.exists() {
        let meta = fs::symlink_metadata(&socket_path).map_err(|e| e.to_string())?;
        if (meta.mode() & libc::S_IFMT) != libc::S_IFSOCK {
            return Err("environment endpoint is not a socket".into());
        }
        fs::remove_file(&socket_path).map_err(|e| e.to_string())?;
    }
    let listener = UnixListener::bind(&socket_path).map_err(|e| format!("bind {}: {e}", socket_path.display()))?;
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).map_err(|e| e.to_string())?;
    tokio::pin!(shutdown);
    let mut reap_tick = tokio::time::interval(IDLE_REAP_INTERVAL);
    reap_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = reap_tick.tick() => {
                let b = backend.clone();
                tokio::task::spawn_blocking(move || b.evict_idle_components());
            }
            accepted = listener.accept() => {
                if let Ok((stream, _)) = accepted {
                    let b = backend.clone();
                    tokio::spawn(async move { handle_client(stream, b).await });
                }
            }
        }
    }
    backend.close();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mount_table_detects_overlay_lowers_and_bind_mounts() {
        let sample = concat!(
            "10 1 43:0 / /state/components/aaa ro,relatime - erofs /dev/nbd0 ro\n",
            "11 1 43:1 / /state/components/bbb ro,relatime - erofs /dev/nbd1 ro\n",
            "12 1 43:1 / /other/bind ro,relatime - erofs /dev/nbd1 ro\n",
            "13 1 0:50 / /images/box/rootfs ro,relatime - overlay overlay lowerdir=/state/components/aaa\n",
            "14 1 43:2 / /state/components/ccc ro,relatime - erofs /dev/nbd2 ro\n",
        );
        let mut table = MountTable::parse(sample);
        assert!(table.holds(Path::new("/state/components/aaa")));
        assert!(table.holds(Path::new("/state/components/bbb")));
        assert!(!table.holds(Path::new("/state/components/ccc")));
        assert!(!table.holds(Path::new("/state/components/absent")));
    }

    #[test]
    fn chunk_map_and_bootstrap_tables_round_trip_and_reject_tampering() {
        let mut boot = vec![0u8; 8192];
        boot[1024..1028].copy_from_slice(&0xE0F5_E1E2u32.to_le_bytes());
        boot[1024 + 12] = 12;
        boot[1024 + 86..1024 + 88].copy_from_slice(&1u16.to_le_bytes());
        boot[1024 + 88..1024 + 90].copy_from_slice(&32u16.to_le_bytes()); // offset 4096
        boot[1024 + 128..1024 + 136].copy_from_slice(&(RAFS_SHA256 | RAFS_ZSTD).to_le_bytes());
        boot[1024 + 128 + 20..1024 + 128 + 24].copy_from_slice(&CHUNK_BYTES.to_le_bytes());
        let blob_hex = "a".repeat(64);
        boot[4096..4096 + 64].copy_from_slice(blob_hex.as_bytes());
        boot[4096 + 64..4096 + 68].copy_from_slice(&4u32.to_le_bytes()); // blocks
        boot[4096 + 68..4096 + 72].copy_from_slice(&2u32.to_le_bytes()); // mapped_blkaddr

        let devices = bootstrap_devices(&boot).expect("valid bootstrap");
        assert_eq!(devices, vec![(blob_hex.clone(), 4, 2)]);

        let mut map = Vec::new();
        map.extend_from_slice(MAP_MAGIC);
        map.extend_from_slice(&8192u64.to_le_bytes());
        map.extend_from_slice(&(6u64 * 4096).to_le_bytes());
        map.extend_from_slice(&1u32.to_le_bytes());
        map.extend_from_slice(&0u32.to_le_bytes());
        map.extend_from_slice(&[0xaa; 32]);
        map.extend_from_slice(&2u32.to_le_bytes());
        map.extend_from_slice(&4u32.to_le_bytes());

        let (bs, ds, regions) = chunk_map_regions(&map).expect("valid chunk map");
        assert_eq!((bs, ds), (8192, 6 * 4096));
        assert_eq!(regions, vec![(blob_hex, 2, 4)]);

        // Tampered device size fails.
        let mut bad_map = map.clone();
        bad_map[16..24].copy_from_slice(&(7u64 * 4096).to_le_bytes());
        assert!(chunk_map_regions(&bad_map).is_err());
    }

    #[test]
    fn zstd_decompress_exact_rejects_wrong_size_and_trailing_bytes() {
        // Minimal valid zstd frame for "hello" (5 bytes).
        let frame: &[u8] = &[0x28, 0xb5, 0x2f, 0xfd, 0x24, 0x05, 0x29, 0x00, 0x00, b'h', b'e', b'l', b'l', b'o', 0x08, 0x5c, 0x2d, 0x29];
        assert_eq!(zstd_decompress_exact(frame, 5).unwrap(), b"hello");
        assert!(zstd_decompress_exact(frame, 4).is_err());
        assert!(zstd_decompress_exact(frame, 6).is_err());
        let mut trailing = frame.to_vec();
        trailing.push(0x00);
        assert!(zstd_decompress_exact(&trailing, 5).is_err());
    }

    #[tokio::test]
    async fn nydusd_factory_checks_sha256_refcounts_cache_and_serializes_first_blob_start() {
        let tmp = std::env::temp_dir().join(format!(
            "ucloud-env-io-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp).unwrap();
        let bin = tmp.join("nydusd-bin");
        fs::write(&bin, b"pinned").unwrap();
        assert!(
            NydusdFactory::new(
                bin.clone(),
                &"0".repeat(64),
                "http://127.0.0.1:5091",
                "tok".into(),
                tmp.join("bad"),
            )
            .is_err()
        );
        let expected = sha256_file(&bin).unwrap();
        let factory = NydusdFactory::new(
            bin,
            &expected,
            "http://127.0.0.1:5091",
            "tok".into(),
            tmp.join("nydusd"),
        )
        .unwrap();

        let base = "a".repeat(64);
        let top = "b".repeat(64);
        for blob in [&base, &top] {
            for suffix in [".blob.data", ".blob.meta"] {
                fs::write(factory.cache.join(format!("{blob}{suffix}")), b"x").unwrap();
            }
        }
        factory.acquire(&[base.clone(), top.clone()]);
        factory.acquire(&[base.clone()]);
        factory.release(&[base.clone(), top.clone()]);
        let remaining: Vec<String> = fs::read_dir(&factory.cache)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(remaining.len(), 2);
        assert!(remaining.iter().all(|n| n.starts_with('a')));
        assert!(factory.cache_bytes() > 0);
        factory.release(&[base.clone()]);
        assert_eq!(fs::read_dir(&factory.cache).unwrap().count(), 0);
        assert_eq!(factory.cache_bytes(), 0);

        // First-start locks are returned until mark_ready, then skipped; release resets readiness.
        let locks1 = factory.blob_locks_to_prepare(&[base.clone(), top.clone()]);
        assert_eq!(locks1.len(), 2);
        factory.mark_ready(&[base.clone(), top.clone()]);
        assert!(factory.blob_locks_to_prepare(&[base.clone()]).is_empty());
        factory.acquire(&[base.clone()]);
        factory.release(&[base.clone()]);
        assert_eq!(factory.blob_locks_to_prepare(&[base]).len(), 1);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn authenticate_rafs_component_verifies_ed25519_signature_and_rejects_tampering() {
        use base64::Engine as _;
        use ed25519_dalek::{Signer, SigningKey};

        let sk = SigningKey::from_bytes(&[7u8; 32]);
        let pk_bytes = sk.verifying_key().to_bytes();
        let key_id = content_digest(&pk_bytes);
        let mut trusted = HashMap::new();
        trusted.insert(key_id.clone(), pk_bytes);

        let d = format!("sha256:{}", "1".repeat(64));
        let payload = json!({
            "schema": RAFS_SCHEMA,
            "source_image": d,
            "source_layers": [d],
            "bootstrap": {"digest": d, "size": 4096},
            "chunk_map": {"digest": d, "size": 4096},
            "device_size": 4096 * 64,
            "format": {
                "rafs": 6,
                "converter": RAFS_CONVERTER,
                "chunk_bytes": CHUNK_BYTES,
                "digester": "sha256",
                "compressor": "zstd",
                "layout": "image",
            },
            "producer_key": key_id,
        });
        let mut msg = RAFS_DOMAIN.to_vec();
        msg.extend_from_slice(json_canonical(&payload).as_bytes());
        let sig = sk.sign(&msg);
        let sig_b64 = base64::engine::general_purpose::STANDARD.encode(sig.to_bytes());
        let mut signed = payload.as_object().unwrap().clone();
        signed.insert("signature".into(), Value::String(sig_b64));
        let raw = Value::Object(signed);

        let comp = authenticate_rafs_component(&raw, &trusted).unwrap();
        assert_eq!(comp.device_size, 4096 * 64);

        // Untrusted key fails.
        assert!(authenticate_rafs_component(&raw, &HashMap::new()).is_err());

        // Tampered payload fails.
        let mut tampered = raw.clone();
        tampered["device_size"] = json!(4096 * 65);
        assert!(authenticate_rafs_component(&tampered, &trusted).is_err());
    }
}
