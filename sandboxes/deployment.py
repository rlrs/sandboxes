from __future__ import annotations

from importlib import metadata
from functools import lru_cache


PACKAGE_NAME = "sandboxes"
DEFAULT_INIT_VERSION = "3"

NODE_LABEL = "ucloud-sandboxes/node"
DEDICATED_LABEL = "ucloud-sandboxes/dedicated"
POOL_LABEL = "ucloud-sandboxes/pool"
GPU_MODEL_LABEL = "ucloud-sandboxes/gpu-model"
GPU_COUNT_LABEL = "ucloud-sandboxes/gpu-count"
GPU_VRAM_MB_LABEL = "ucloud-sandboxes/gpu-vram-mb"
MAX_SANDBOXES_LABEL = "ucloud-sandboxes/max-sandboxes"
GATEWAY_LABEL = "ucloud-sandboxes/gateway"
BUILDER_LABEL = "ucloud-sandboxes/builder"
RECONCILE_LABEL = "ucloud-sandboxes/reconcile"
RECONCILE_CYCLE_LABEL = "ucloud-sandboxes/reconcile-cycle"
CREATE_INDEX_LABEL = "ucloud-sandboxes/create-index"
DEPLOYMENT_LABEL = "ucloud-sandboxes/deployment"
AGENT_VERSION_LABEL = "ucloud-sandboxes/agent-version"
INIT_VERSION_LABEL = "ucloud-sandboxes/init-version"


@lru_cache(maxsize=1)
def package_version() -> str:
    # A running service belongs to one immutable release. Placement checks
    # every candidate's agent version; read wheel metadata once, not per candidate.
    try:
        return metadata.version(PACKAGE_NAME)
    except metadata.PackageNotFoundError:
        from . import __version__

        return __version__


def service_health(service: str) -> dict[str, object]:
    return {
        "ok": True,
        "service": service,
        "version": package_version(),
    }
