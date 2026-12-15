REQUEST_BODY_KEEPALIVE_CAPABILITY = "request-body-keepalive-v1"
ENVIRONMENT_CONTRACT_CAPABILITY = "environment-contract-v1"
STATIC_FILE_MANAGEMENT_CAPABILITY = "static-file-management-v1"
DISK_QUOTA_CAPABILITY = "disk-quota"
HIBERNATE_LOCAL_CAPABILITY = "hibernate-local-v2"
RELAY_WAKE_FENCE_CAPABILITY = "relay-wake-fence-v1"
MANAGED_PRIMARY_CAPABILITY = "managed-primary-v1"
# Worker accepts managed_process=True on non-parkable sandboxes (e.g. dedicated).
MANAGED_PRIMARY_UNPARKABLE_CAPABILITY = "managed-primary-unparkable-v1"
STORAGE_NATIVE_CAPABILITY = "storage-native-v1"
SPLIT_CHECKPOINT_CAPABILITY = "sandbox-checkpoint-v3"
HOST_EROFS_CAPABILITY = "immutable-environment-host-erofs-v1"
# Chunk store M2: honours SandboxSpec.environment_root; reads RAFS components
# through a chunk index and store node.
ENVIRONMENT_ROOT_CAPABILITY = "environment-root-dispatch-v1"
ENVIRONMENT_RAFS_CAPABILITY = "environment-rafs-v1"
RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX = "runtime-compatibility-sha256:"
# Checkpoint import compares the full runtime fingerprint, including the CPU
# feature set; same-model VMs can expose different flags (erms, fsrm).
RUNTIME_CPU_CAPABILITY_PREFIX = "runtime-cpu-features-sha256:"
STORAGE_NATIVE_MIGRATION_CAPABILITY = "sandbox-migrate-storage-native-v1"
STORAGE_NATIVE_DETACH_CAPABILITY = "sandbox-detach-published-v1"
# PUT /v1/sandboxes/{id}/archive.
ARCHIVE_UPLOAD_CAPABILITY = "sandbox-archive-upload-v1"
# Worker pins whole physical CPU cores (cpuset) and hard RAM (no swap) for dedicated sandboxes.
DEDICATED_RESOURCES_CAPABILITY = "dedicated-resources-v1"
# Worker is reserved exclusively for resource_class="dedicated" sandboxes.
DEDICATED_ONLY_CAPABILITY = "dedicated-only-v1"
# Worker can run GPU-accelerated sandboxes.
GPU_CAPABILITY = "gpu-v1"
# Worker is reserved exclusively for GPU sandboxes (shared/CPU sandboxes never land here).
GPU_ONLY_CAPABILITY = "gpu-only-v1"
# Specific GPU model advertised by a worker (e.g. gpu-model:b200-mig-1g).
GPU_MODEL_CAPABILITY_PREFIX = "gpu-model:"
# Worker should be retired after its single sandbox completes (strict 1-pod-per-sandbox).
SINGLE_USE_NODE_CAPABILITY = "single-use-node-v1"
# Container-native single-tenant pod worker (no ublk/gVisor host storage daemon).
CONTAINER_POD_CAPABILITY = "container-pod-v1"
# Builder converts local OCI layout directly to RAFS chunks without pushing OCI layers to the private registry.
DIRECT_RAFS_IMPORT_CAPABILITY = "direct-rafs-import-v1"


def gpu_model_capability(model: str) -> str:
    return f"{GPU_MODEL_CAPABILITY_PREFIX}{model.strip().lower()}"


def has_capability(capabilities: tuple[str, ...], capability: str) -> bool:
    return capability in capabilities
