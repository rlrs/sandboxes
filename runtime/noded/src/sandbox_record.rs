//! Sandbox records and heartbeat inventory from a registration and its lifecycle state.

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

use crate::pause_policy::resident::ResidentSampler;
use crate::registry::{ClaimsMb, Registration};

/// Format UTC epoch nanoseconds identically to Python's
/// `datetime.fromtimestamp(ns / 1_000_000_000, tz=timezone.utc).isoformat()`.
pub fn format_utc_timestamp(ns: i64) -> String {
    crate::exec::format_utc_ns(ns)
}

/// Whether the registration's TTL has elapsed as of `now_ns`.
pub fn is_expired_at(reg: &Registration, now_ns: i64) -> bool {
    let Some(ttl) = reg.spec.ttl_seconds() else { return false };
    let expiry_ns = reg.created_ns.saturating_add(ttl.saturating_mul(1_000_000_000));
    now_ns >= expiry_ns
}

pub fn now_utc_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos().min(i64::MAX as u128) as i64)
}

/// The heartbeat advertises requested resources and accounts for actual disk claims separately.
pub(crate) fn inventory_entry(
    reg: &Registration, state: &str, claims: &ClaimsMb, sampler: Option<&ResidentSampler>,
) -> (Value, i64) {
    let key = (reg.sandbox_id().to_string(), reg.sandbox_generation);
    let disk_mb = claims.get(&key).copied().or(reg.quota_total_mb).or_else(|| reg.spec.disk_mb()).unwrap_or(0);
    let observation = match state {
        "running" => sampler.and_then(|s| s.observation(&(key.0, key.1 as u64))),
        _ => None,
    };
    let managed_process = if state == "parked" {
        crate::node_lifecycle::load_parked_managed_process(std::path::Path::new(&reg.bundle)).unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let entry = json!({
        "sandbox_id": reg.sandbox_id(),
        "generation": reg.sandbox_generation,
        "operation_id": reg.operation_id,
        "spec_hash": reg.spec_sha256(),
        "state": state,
        "resources": {
            "vcpu": reg.spec.cpus().unwrap_or(0.0),
            "memory_mb": reg.spec.memory_mb().unwrap_or(0),
            "disk_mb": reg.spec.requested_disk_mb().unwrap_or(disk_mb),
        },
        "storage_schema": "",
        "snapshot_manifest_digest": "",
        "snapshot_repository": "",
        "snapshot_tag": "",
        "storage_snapshot": {},
        "storage_dependency": null,
        "memory_observation": observation,
        "managed_process": managed_process,
    });
    (entry, if matches!(state, "running" | "parked") { disk_mb } else { 0 })
}

/// Exact port of `sandboxes/sandbox.py::SandboxRecord.to_dict()`.
pub fn sandbox_record_json(reg: &Registration, state: &str) -> Value {
    let mut labels = Map::new();
    for (k, v) in reg.spec.labels() {
        labels.insert(k.clone(), Value::String(v.clone()));
    }
    let mut payload = Map::new();
    payload.insert("id".into(), Value::String(reg.sandbox_id().to_string()));
    payload.insert("image".into(), Value::String(reg.spec.image().to_string()));
    payload.insert("labels".into(), Value::Object(labels));
    payload.insert("spec".into(), reg.spec.to_dict().clone());
    payload.insert("container_name".into(), Value::String(reg.container_id.clone()));
    payload.insert("state".into(), Value::String(state.to_string()));
    payload.insert("created_at".into(), Value::String(format_utc_timestamp(reg.created_ns)));
    payload.insert("updated_at".into(), Value::String(format_utc_timestamp(reg.updated_ns)));
    payload.insert("generation".into(), json!(reg.sandbox_generation));
    payload.insert("operation_id".into(), Value::String(reg.operation_id.clone()));
    payload.insert("spec_hash".into(), Value::String(reg.spec_sha256()));
    if let Some((host, port, user)) = reg.spec.ssh_info() {
        payload.insert(
            "ssh".into(),
            json!({
                "host": host,
                "port": port,
                "user": user,
                "command": format!("ssh -p {port} {user}@{host}"),
            }),
        );
    }
    Value::Object(payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{Phase, SandboxSpec};

    #[test]
    fn formats_utc_timestamps_like_python_isoformat() {
        assert_eq!(format_utc_timestamp(0), "1970-01-01T00:00:00+00:00");
        assert_eq!(format_utc_timestamp(1_700_000_000_000_000_000), "2023-11-14T22:13:20+00:00");
        assert_eq!(format_utc_timestamp(1_700_000_000_123_456_789), "2023-11-14T22:13:20.123456+00:00");
        // Leap day: 2024-02-29T00:00:00Z = 1709164800
        assert_eq!(format_utc_timestamp(1_709_164_800_000_000_000), "2024-02-29T00:00:00+00:00");
    }

    fn registration() -> Registration {
        let spec = SandboxSpec::from_dict(&json!({
            "id": "rec-1",
            "image": "alpine:latest",
            "cpus": 1.0,
            "memory_mb": 4096,
            "disk_mb": 1024,
            "labels": {"env": "test"},
            "ttl_seconds": 60,
        }))
        .unwrap();
        Registration {
            spec,
            sandbox_generation: 2,
            operation_id: "op-1".into(),
            runtime_compatibility_sha256: "a".repeat(64),
            phase: Phase::Owned,
            revision: 5,
            created_ns: 1_700_000_000_000_000_000,
            updated_ns: 1_700_000_005_500_000_000,
            quota_project_id: Some(10),
            quota_total_mb: Some(1024),
            quota_path: "/m/ws".into(),
            image_id: "img-1".into(),
            rootfs_sha256: "b".repeat(64),
            container_id: "ctr-1".into(),
            bundle: "/b/rec-1.sandbox-2".into(),
            memory_directory: String::new(),
            workspace_directory: "workspace-rec-1.sandbox-2".into(),
            memory_allocation_id: String::new(),
            migration_id: String::new(),
            migration_sha256: String::new(),
            version: 4,
        }
    }

    #[test]
    fn inventory_reports_the_fresh_footprint_at_sample_time_for_this_generation_only() {
        let tree = crate::pause_policy::resident::tests::Tree::new();
        let reg = registration();
        let claims = ClaimsMb::from([(("rec-1".into(), 2), 576)]);
        tree.clock.advance(0.25);
        tree.anonymous(1200 << 20);
        std::fs::write(tree.path.join("memory.swap.current"), (300 << 20).to_string()).unwrap();
        let path = format!("/ucloud-sandboxes/{}", tree.container);
        tree.sampler.sample(&("rec-1".into(), 2), 123, 456, &path).unwrap();
        tree.clock.advance(1.0);
        let entry = |reg, state| inventory_entry(reg, state, &claims, Some(&tree.sampler));
        let (running, disk) = entry(&reg, "running");
        let golden: Value = serde_json::from_str(include_str!("../tests/fixtures/memory_observation.json")).unwrap();
        assert_eq!(running["memory_observation"], golden);
        assert_eq!(disk, 576);
        assert_eq!(running["resources"]["disk_mb"], 1024);
        assert!(entry(&reg, "creating").0["memory_observation"].is_null());
        let successor = Registration { sandbox_generation: 3, ..reg.clone() };
        assert!(entry(&successor, "running").0["memory_observation"].is_null());
        tree.clock.advance(3.0);
        assert!(entry(&reg, "running").0["memory_observation"].is_null());
    }

    #[test]
    fn projects_registration_to_sandbox_record_json() {
        let reg = registration();
        let rendered = sandbox_record_json(&reg, "running");
        assert_eq!(rendered["id"], "rec-1");
        assert_eq!(rendered["image"], "alpine:latest");
        assert_eq!(rendered["state"], "running");
        assert_eq!(rendered["generation"], 2);
        assert_eq!(rendered["operation_id"], "op-1");
        assert_eq!(rendered["container_name"], "ctr-1");
        assert_eq!(rendered["spec_hash"], reg.spec.sha256());
        assert_eq!(rendered["labels"]["env"], "test");
        assert_eq!(rendered["created_at"], "2023-11-14T22:13:20+00:00");
        assert_eq!(rendered["updated_at"], "2023-11-14T22:13:25.500000+00:00");
        assert!(rendered.get("ssh").is_none());
        assert!(!is_expired_at(&reg, 1_700_000_059_999_999_999));
        assert!(is_expired_at(&reg, 1_700_000_060_000_000_000));
    }
}
