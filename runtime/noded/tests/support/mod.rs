use std::path::Path;
use std::sync::Arc;
use ucloud_noded::registry::{DIRECT_REGISTRATION_VERSION, Phase, Registration, SandboxSpec};

pub fn owned(spec: SandboxSpec, generation: i64, bundle: &Path) -> Arc<Registration> {
    let reg = Registration {
        spec,
        sandbox_generation: generation,
        operation_id: "create".into(),
        runtime_compatibility_sha256: "a".repeat(64),
        phase: Phase::Owned,
        revision: 3,
        created_ns: 1,
        updated_ns: 3,
        quota_project_id: Some(1),
        quota_total_mb: Some(4096),
        quota_path: bundle.display().to_string(),
        image_id: format!("sha256:{}", "b".repeat(64)),
        rootfs_sha256: "d".repeat(64),
        container_id: "c".repeat(64),
        bundle: bundle.display().to_string(),
        memory_directory: "memory".into(),
        workspace_directory: String::new(),
        memory_allocation_id: String::new(),
        migration_id: String::new(),
        migration_sha256: String::new(),
        version: DIRECT_REGISTRATION_VERSION,
    };
    reg.validate().unwrap();
    Arc::new(reg)
}
