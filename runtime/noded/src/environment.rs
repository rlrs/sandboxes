//! Conservative environment preflight (`sandboxes/environment_contract.py`).
//!
//! Pure projection from a stored [`SandboxSpec`] to the JSON object returned by
//! `GET /v1/sandboxes/{id}/environment`.

use serde_json::{Map, Value, json};

use crate::registry::SandboxSpec;

const FEATURES: [(&str, &str, &str); 8] = [
    ("linux-kernel", "unsupported", "The current backend runs gVisor, not a guest Linux kernel."),
    ("system-boot", "unsupported", "No booted-system backend is implemented."),
    ("framework-network-policy", "unsupported", "Framework-aware egress enforcement is not implemented."),
    (
        "posix-acl",
        "unqualified",
        "Requires placement on a qualified runtime and filesystem; configuration alone does not establish support.",
    ),
    ("filesystem-xattrs", "unqualified", "Support depends on the filesystem and runtime version."),
    (
        "filesystem-locks",
        "unqualified",
        "Requires placement on a runtime qualified for the requested lock and lifecycle operations.",
    ),
    (
        "filesystem-notifications",
        "unqualified",
        "Notification behavior has not been qualified across lifecycle operations.",
    ),
    ("nested-containers", "unqualified", "Nested container requirements have not been qualified."),
];

/// Port of `sandboxes/environment_contract.py::describe_environment`.
pub fn describe_environment(spec: &SandboxSpec) -> Value {
    let mut features = Map::new();
    for (name, status, reason) in FEATURES {
        features.insert(name.to_string(), json!({"status": status, "reason": reason}));
    }
    features.insert(
        "network-off".to_string(),
        json!({
            "status": if spec.network() == "none" { "configured" } else { "unsupported" },
            "reason": format!("Selected network mode is {}.", spec.network()),
        }),
    );
    features.insert(
        "static-file-management".to_string(),
        json!({
            "status": if spec.management_helper() == "static" { "configured" } else { "unsupported" },
            "reason": "Requires the updated static supervisor artifact on the selected node.",
        }),
    );

    let mut problems = Vec::new();
    for name in spec.required_features() {
        let (status, reason) = match features.get(name) {
            Some(entry) => (
                entry.get("status").and_then(Value::as_str).unwrap_or("unknown"),
                entry.get("reason").and_then(Value::as_str).unwrap_or("Unknown feature name."),
            ),
            None => ("unknown", "Unknown feature name."),
        };
        if status != "configured" {
            problems.push(json!({"feature": name, "status": status, "reason": reason}));
        }
    }

    let mut warnings = Vec::new();
    if spec.workspace_is_tmpfs() {
        warnings.push(
            "Workspace tmpfs hides image contents at its mount point and consumes memory; it is not a disk quota.",
        );
    }
    if spec.enforce_disk_quota() {
        warnings.push(
            "enforce_disk_quota is a legacy workspace-tmpfs selector; use workspace_storage explicitly.",
        );
    }
    if matches!(spec.profile(), "linux_host" | "linux_session") {
        warnings.push("Session startup requires image shell utilities; no system init is booted.");
    }

    let mut network_policy = Map::new();
    network_policy.insert("egress".to_string(), Value::String(spec.network_egress().to_string()));
    if let Some(relay) = spec.network_relay() {
        network_policy.insert("relay".to_string(), Value::String(relay.to_string()));
    }

    let dns_servers: Vec<&str> = if spec.network() == "bridge" && spec.network_egress() == "direct" {
        if spec.dns_servers().is_empty() {
            vec!["1.1.1.1", "8.8.8.8"]
        } else {
            spec.dns_servers().iter().map(String::as_str).collect()
        }
    } else {
        Vec::new()
    };

    json!({
        "schema_version": 1,
        "backend": "gvisor",
        "evidence_level": "configuration",
        "requested": {
            "profile": spec.profile(),
            "required_features": spec.required_features(),
            "working_dir": spec.working_dir(),
            "user": spec.security_user(),
            "supplementary_groups": spec.supplementary_groups(),
        },
        "configured": {
            "workspace": spec.workspace_path(),
            "management_helper": spec.management_helper(),
            "workspace_storage": if spec.workspace_is_tmpfs() { "tmpfs" } else { "image" },
            "tmpfs_mb": spec.tmpfs_mb(),
            "run_tmpfs_mb": spec.run_tmpfs_mb(),
            "shm_mb": spec.shm_mb(),
            "network": spec.network(),
            "network_policy": Value::Object(network_policy),
            "dns_servers": dns_servers,
        },
        "unresolved": [
            "image_digest",
            "runtime_digest",
            "image_identity",
            "effective_cwd",
            "home",
            "live_features",
            "lifecycle_persistence",
        ],
        "features": Value::Object(features),
        "requirements_satisfied": problems.is_empty(),
        "problems": problems,
        "warnings": warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_default_and_static_helper_specs() {
        let spec = SandboxSpec::from_dict(&json!({
            "id": "env-1",
            "image": "alpine:latest",
            "cpus": 1.0,
            "memory_mb": 512,
            "disk_mb": 1024,
            "network": "bridge",
            "filesystem": {"management_helper": "static", "workspace_storage": "tmpfs"},
            "required_features": ["static-file-management", "linux-kernel"],
        }))
        .unwrap();
        let report = describe_environment(&spec);
        assert_eq!(report["schema_version"], 1);
        assert_eq!(report["backend"], "gvisor");
        assert_eq!(report["configured"]["management_helper"], "static");
        assert_eq!(report["configured"]["workspace_storage"], "tmpfs");
        assert_eq!(report["configured"]["dns_servers"], json!(["1.1.1.1", "8.8.8.8"]));
        assert_eq!(report["features"]["static-file-management"]["status"], "configured");
        assert_eq!(report["features"]["network-off"]["status"], "unsupported");
        assert_eq!(report["requirements_satisfied"], false);
        assert_eq!(report["problems"].as_array().unwrap().len(), 1);
        assert_eq!(report["problems"][0]["feature"], "linux-kernel");
        assert_eq!(report["warnings"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn relay_network_and_none_network_omit_default_dns() {
        let none_spec = SandboxSpec::from_dict(&json!({
            "id": "env-2",
            "image": "alpine:latest",
            "cpus": 1.0,
            "memory_mb": 512,
            "disk_mb": 1024,
            "network": "none",
        }))
        .unwrap();
        let report = describe_environment(&none_spec);
        assert_eq!(report["configured"]["dns_servers"], json!([]));
        assert_eq!(report["features"]["network-off"]["status"], "configured");

        let relay_spec = SandboxSpec::from_dict(&json!({
            "id": "env-3",
            "image": "alpine:latest",
            "cpus": 1.0,
            "memory_mb": 512,
            "disk_mb": 1024,
            "network": "bridge",
            "network_policy": {"egress": "relay", "relay": "default"},
        }))
        .unwrap();
        let relay_report = describe_environment(&relay_spec);
        assert_eq!(relay_report["configured"]["dns_servers"], json!([]));
        assert_eq!(relay_report["configured"]["network_policy"], json!({"egress": "relay", "relay": "default"}));
    }
}
