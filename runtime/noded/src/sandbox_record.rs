//! Pure projection from a stored [`Registration`] and lifecycle state to the
//! JSON shape of Python's `SandboxRecord.to_dict()`.

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

use crate::registry::Registration;

/// Format UTC epoch nanoseconds identically to Python's
/// `datetime.fromtimestamp(ns / 1_000_000_000, tz=timezone.utc).isoformat()`.
pub fn format_utc_timestamp(ns: i64) -> String {
    // Python rounds float seconds to nearest microsecond; integer truncation of
    // ns/1000 matches monotonic/wall ns stored by both Python and Rust.
    let total_us = ns.div_euclid(1_000);
    let secs = total_us.div_euclid(1_000_000);
    let micros = total_us.rem_euclid(1_000_000) as u32;
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400) as u32;
    let hour = sod / 3_600;
    let minute = (sod % 3_600) / 60;
    let second = sod % 60;
    let (year, month, day) = civil_from_days(days);
    if micros == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}+00:00")
    } else {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{micros:06}+00:00")
    }
}

/// Howard Hinnant's civil-from-days algorithm (days since 1970-01-01).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = if m <= 2 { y + 1 } else { y };
    (year, m as u32, d as u32)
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

    #[test]
    fn projects_registration_to_sandbox_record_json() {
        let spec = SandboxSpec::from_dict(&json!({
            "id": "rec-1",
            "image": "alpine:latest",
            "cpus": 1.0,
            "memory_mb": 512,
            "disk_mb": 1024,
            "labels": {"env": "test"},
            "ttl_seconds": 60,
        }))
        .unwrap();
        let reg = Registration {
            spec: spec.clone(),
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
        };
        let rendered = sandbox_record_json(&reg, "running");
        assert_eq!(rendered["id"], "rec-1");
        assert_eq!(rendered["image"], "alpine:latest");
        assert_eq!(rendered["state"], "running");
        assert_eq!(rendered["generation"], 2);
        assert_eq!(rendered["operation_id"], "op-1");
        assert_eq!(rendered["container_name"], "ctr-1");
        assert_eq!(rendered["spec_hash"], spec.sha256());
        assert_eq!(rendered["labels"]["env"], "test");
        assert_eq!(rendered["created_at"], "2023-11-14T22:13:20+00:00");
        assert_eq!(rendered["updated_at"], "2023-11-14T22:13:25.500000+00:00");
        assert!(rendered.get("ssh").is_none());
        assert!(!is_expired_at(&reg, 1_700_000_059_999_999_999));
        assert!(is_expired_at(&reg, 1_700_000_060_000_000_000));
    }
}
