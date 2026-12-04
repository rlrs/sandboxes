//! Synchronous/blocking Unix-socket JSON-RPC client for AgentEnv's `uvm-ublk-daemon`.
//!
//! Wire format: 4-byte big-endian length prefix + canonical ASCII JSON each way
//! (up to 16 MiB).

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{StorageError, canonical_json, is_sha256_digest};

pub const UBLK_PROTOCOL_MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UblkDevice {
    pub device_id: i64,
    pub device_path: PathBuf,
    pub virtual_size: u64,
    pub image_config_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UblkDeviceOwner {
    pub owner_id: String,
    pub device_id: i64,
    pub device_path: PathBuf,
    pub image_config_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedLayerDescriptor {
    pub digest: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub uuid: String,
}

/// Narrow trait over `uvm-ublk-daemon` (real Unix socket in prod, directory fake in tests).
pub trait UblkBackend: Send + Sync {
    fn get_features(&self) -> Result<i64, StorageError>;

    fn create_runtime_device(
        &self,
        source_image_config: &Path,
        global_config: &Path,
        runtime_dir: &Path,
        virtual_size: u64,
        owner_id: &str,
        upper_mode: &str,
    ) -> Result<UblkDevice, StorageError>;

    fn list_runtime_device_owners(&self) -> Result<Vec<UblkDeviceOwner>, StorageError>;

    fn restack_snapshot(
        &self,
        device_id: i64,
        output_layer_path: &Path,
    ) -> Result<Option<SealedLayerDescriptor>, StorageError>;

    fn export_dense_layer(
        &self,
        source_layer_path: &Path,
        stream_socket_path: &Path,
    ) -> Result<SealedLayerDescriptor, StorageError>;

    fn export_compacted_image(
        &self,
        source_image_config: &Path,
        global_config: &Path,
        stream_socket_path: &Path,
        progress: Option<&(dyn Fn() -> Result<Instant, StorageError> + Send + Sync)>,
    ) -> Result<SealedLayerDescriptor, StorageError>;

    fn delete(&self, device_id: i64) -> Result<(), StorageError>;

    fn release(&self, device_id: i64) -> Result<(), StorageError>;

    fn supports_compacted_export(&self) -> bool {
        true
    }
}

#[derive(Debug, Clone)]
pub struct UblkClient {
    socket_path: PathBuf,
    timeout: Duration,
}

impl UblkClient {
    pub fn new(socket_path: PathBuf, timeout: Duration) -> Result<Self, StorageError> {
        if !socket_path.is_absolute() {
            return Err(StorageError::Node("ublk daemon socket path must be absolute".into()));
        }
        Ok(Self { socket_path, timeout })
    }

    pub fn wait_ready(&self, max_wait: Duration) -> Result<(), StorageError> {
        let deadline = Instant::now() + max_wait;
        let mut last_err = None;
        while Instant::now() < deadline {
            match self.get_features() {
                Ok(flags) if flags >= 0 => return Ok(()),
                Ok(_) => {}
                Err(err) => last_err = Some(err),
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let reason = last_err.map(|e| format!(": {e}")).unwrap_or_default();
        Err(StorageError::Node(format!("ublk daemon did not become ready{reason}")))
    }

    fn call(
        &self,
        request: Value,
        progress: Option<&(dyn Fn() -> Result<Instant, StorageError> + Send + Sync)>,
    ) -> Result<Value, StorageError> {
        let payload = canonical_json(&request);
        if payload.len() > UBLK_PROTOCOL_MAX_BYTES {
            return Err(StorageError::Node("ublk daemon request is too large".into()));
        }
        let mut stream = UnixStream::connect(&self.socket_path)
            .map_err(|e| StorageError::Node(format!("connect ublk daemon: {e}")))?;
        stream.set_write_timeout(Some(self.timeout)).ok();
        stream.set_read_timeout(Some(self.timeout)).ok();
        let len_bytes = (payload.len() as u32).to_be_bytes();
        stream
            .write_all(&len_bytes)
            .and_then(|_| stream.write_all(&payload))
            .map_err(|e| StorageError::Node(format!("write ublk daemon: {e}")))?;

        let header = self.recv_bytes(&mut stream, 4, progress)?;
        let resp_len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
        if resp_len > UBLK_PROTOCOL_MAX_BYTES {
            return Err(StorageError::Node("ublk daemon response is too large".into()));
        }
        let body = self.recv_bytes(&mut stream, resp_len, progress)?;
        let response: Value = serde_json::from_slice(&body)
            .map_err(|e| StorageError::Node(format!("ublk daemon malformed JSON: {e}")))?;
        if !response.is_object() {
            return Err(StorageError::Node("ublk daemon response must be an object".into()));
        }
        let status = response.get("status").and_then(Value::as_str).unwrap_or("");
        if status == "terminal_error" {
            let msg = response.get("message").and_then(Value::as_str).unwrap_or("ublk daemon terminal failure");
            return Err(StorageError::Terminal(msg.to_string()));
        }
        if status == "error" || status == "invalid_request" {
            let msg = response.get("message").and_then(Value::as_str).unwrap_or("ublk daemon request failed");
            return Err(StorageError::Node(msg.to_string()));
        }
        Ok(response)
    }

    fn recv_bytes(
        &self,
        stream: &mut UnixStream,
        size: usize,
        progress: Option<&(dyn Fn() -> Result<Instant, StorageError> + Send + Sync)>,
    ) -> Result<Vec<u8>, StorageError> {
        let mut buf = vec![0u8; size];
        let Some(progress_fn) = progress else {
            stream
                .read_exact(&mut buf)
                .map_err(|e| StorageError::Node(format!("read ublk daemon: {e}")))?;
            return Ok(buf);
        };
        let poll = Duration::from_millis(250).min(self.timeout);
        stream.set_read_timeout(Some(poll)).ok();
        let mut offset = 0;
        let mut last_control = Instant::now();
        while offset < size {
            match stream.read(&mut buf[offset..]) {
                Ok(0) => return Err(StorageError::Node("ublk daemon returned a truncated response".into())),
                Ok(n) => {
                    offset += n;
                    last_control = Instant::now();
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut => {
                    let latest = progress_fn()?.max(last_control);
                    if latest.elapsed() >= self.timeout {
                        return Err(StorageError::Node("timed out waiting for ublk daemon".into()));
                    }
                }
                Err(e) => return Err(StorageError::Node(format!("read ublk daemon: {e}"))),
            }
        }
        Ok(buf)
    }
}

fn parse_layer_descriptor(raw: &Value) -> Result<SealedLayerDescriptor, StorageError> {
    let digest = raw.get("digest").and_then(Value::as_str).unwrap_or("");
    let size = raw.get("size").and_then(Value::as_u64).unwrap_or(0);
    let uuid = raw.get("uuid").and_then(Value::as_str).unwrap_or("").to_string();
    if !is_sha256_digest(digest) || size == 0 {
        return Err(StorageError::Node("ublk daemon returned an invalid layer descriptor".into()));
    }
    Ok(SealedLayerDescriptor { digest: digest.to_string(), size, uuid })
}

impl UblkBackend for UblkClient {
    fn get_features(&self) -> Result<i64, StorageError> {
        let resp = self.call(json!({"kind": "get_features"}), None)?;
        if resp.get("status").and_then(Value::as_str) != Some("features") {
            return Err(StorageError::Node("ublk daemon returned an invalid feature response".into()));
        }
        let flags = resp.get("flags").and_then(Value::as_i64).unwrap_or(-1);
        if flags < 0 {
            return Err(StorageError::Node("ublk daemon returned invalid feature flags".into()));
        }
        Ok(flags)
    }

    fn create_runtime_device(
        &self,
        source_image_config: &Path,
        global_config: &Path,
        runtime_dir: &Path,
        virtual_size: u64,
        owner_id: &str,
        upper_mode: &str,
    ) -> Result<UblkDevice, StorageError> {
        let resp = self.call(
            json!({
                "kind": "create_overlaybd_runtime_device",
                "source_image_config": source_image_config.to_string_lossy(),
                "global_config": global_config.to_string_lossy(),
                "runtime_dir": runtime_dir.to_string_lossy(),
                "read_only": false,
                "runtime_upper_mode": upper_mode,
                "requested_virtual_size": virtual_size,
                "known_source_virtual_size": virtual_size,
                "allow_shrink": false,
                "owner_id": owner_id,
            }),
            None,
        )?;
        if resp.get("status").and_then(Value::as_str) != Some("overlaybd_runtime_device_created") {
            return Err(StorageError::Node("ublk daemon returned an invalid device response".into()));
        }
        let device_id = resp.get("dev_id").and_then(Value::as_i64).ok_or_else(|| StorageError::Node("missing dev_id".into()))?;
        let device_path = PathBuf::from(resp.get("device_path").and_then(Value::as_str).unwrap_or(""));
        let actual_size = resp.get("actual_virtual_size").and_then(Value::as_u64).unwrap_or(0);
        let cfg_path = PathBuf::from(resp.get("runtime_image_config_path").and_then(Value::as_str).unwrap_or(""));
        if device_id < 0 || !device_path.is_absolute() || actual_size == 0 || !cfg_path.is_absolute() {
            return Err(StorageError::Node("ublk daemon returned invalid device metadata".into()));
        }
        Ok(UblkDevice { device_id, device_path, virtual_size: actual_size, image_config_path: cfg_path })
    }

    fn list_runtime_device_owners(&self) -> Result<Vec<UblkDeviceOwner>, StorageError> {
        let resp = self.call(json!({"kind": "list_exclusive_owners"}), None)?;
        if resp.get("status").and_then(Value::as_str) != Some("exclusive_owners") {
            return Err(StorageError::Node("ublk daemon returned invalid owner inventory".into()));
        }
        let arr = resp.get("owners").and_then(Value::as_array)
            .ok_or_else(|| StorageError::Node("ublk daemon returned invalid owner inventory".into()))?;
        let mut out = Vec::with_capacity(arr.len());
        let mut seen_owners = std::collections::HashSet::with_capacity(arr.len());
        let mut seen_devs = std::collections::HashSet::with_capacity(arr.len());
        for item in arr {
            let owner_id = item.get("owner_id").and_then(Value::as_str).unwrap_or("").to_string();
            let device_id = item.get("dev_id").and_then(Value::as_i64).unwrap_or(-1);
            let device_path = PathBuf::from(item.get("device_path").and_then(Value::as_str).unwrap_or(""));
            let image_config_path = PathBuf::from(item.get("image_config_path").and_then(Value::as_str).unwrap_or(""));
            if owner_id.is_empty() || owner_id.len() > 256 || owner_id.contains(['\n', '\r'])
                || device_id < 0 || !device_path.is_absolute() || !image_config_path.is_absolute()
            {
                return Err(StorageError::Node("ublk daemon returned invalid owner entry".into()));
            }
            if !seen_owners.insert(owner_id.clone()) || !seen_devs.insert(device_id) {
                return Err(StorageError::Node("ublk daemon returned duplicate owner or device".into()));
            }
            out.push(UblkDeviceOwner { owner_id, device_id, device_path, image_config_path });
        }
        Ok(out)
    }

    fn restack_snapshot(
        &self,
        device_id: i64,
        output_layer_path: &Path,
    ) -> Result<Option<SealedLayerDescriptor>, StorageError> {
        let resp = self.call(
            json!({
                "kind": "restack_snapshot",
                "dev_id": device_id,
                "output_layer_path": output_layer_path.to_string_lossy(),
            }),
            None,
        )?;
        if resp.get("status").and_then(Value::as_str) != Some("restack_snapshot_created") {
            return Err(StorageError::Node("ublk daemon returned an invalid snapshot response".into()));
        }
        match resp.get("descriptor") {
            None | Some(Value::Null) => Ok(None),
            Some(desc) => Ok(Some(parse_layer_descriptor(desc)?)),
        }
    }

    fn export_dense_layer(
        &self,
        source_layer_path: &Path,
        stream_socket_path: &Path,
    ) -> Result<SealedLayerDescriptor, StorageError> {
        let resp = self.call(
            json!({
                "kind": "export_dense_layer",
                "source_layer_path": source_layer_path.to_string_lossy(),
                "stream_socket_path": stream_socket_path.to_string_lossy(),
            }),
            None,
        )?;
        if resp.get("status").and_then(Value::as_str) != Some("dense_layer_exported") {
            return Err(StorageError::Node("ublk daemon returned an invalid dense export response".into()));
        }
        parse_layer_descriptor(&resp)
    }

    fn export_compacted_image(
        &self,
        source_image_config: &Path,
        global_config: &Path,
        stream_socket_path: &Path,
        progress: Option<&(dyn Fn() -> Result<Instant, StorageError> + Send + Sync)>,
    ) -> Result<SealedLayerDescriptor, StorageError> {
        let resp = self.call(
            json!({
                "kind": "export_compacted_image",
                "source_image_config": source_image_config.to_string_lossy(),
                "global_config": global_config.to_string_lossy(),
                "stream_socket_path": stream_socket_path.to_string_lossy(),
            }),
            progress,
        )?;
        if resp.get("status").and_then(Value::as_str) != Some("dense_layer_exported") {
            return Err(StorageError::Node("ublk daemon returned an invalid compacted export response".into()));
        }
        parse_layer_descriptor(&resp)
    }

    fn delete(&self, device_id: i64) -> Result<(), StorageError> {
        let resp = self.call(json!({"kind": "delete", "dev_id": device_id}), None)?;
        if resp.get("status").and_then(Value::as_str) != Some("deleted") {
            return Err(StorageError::Node("ublk daemon did not delete the device".into()));
        }
        Ok(())
    }

    fn release(&self, device_id: i64) -> Result<(), StorageError> {
        let resp = self.call(json!({"kind": "release_overlaybd", "dev_id": device_id}), None)?;
        if resp.get("status").and_then(Value::as_str) != Some("released") {
            return Err(StorageError::Node("ublk daemon did not release the device".into()));
        }
        Ok(())
    }
}
