from __future__ import annotations

from typing import Callable

from ..base import ProviderConfiguration
from .adapter import UCloudCreateProfile, UCloudProvider
from .api import SessionStore, UCloudClient
from .config import UCloudSettings
from .payloads import VmProductRef


def provider_from_configuration(
    configuration: ProviderConfiguration,
    *,
    session_file: str,
    sandbox_product_id: str,
    sandbox_disk_gb: int,
    builder_product_id: str,
    builder_disk_gb: int,
    deployment_id: str = "",
    client_factory: Callable[[SessionStore], UCloudClient] = UCloudClient,
) -> UCloudProvider:
    settings = UCloudSettings.from_provider(configuration)

    def profile(product_id: str, disk_gb: int) -> UCloudCreateProfile:
        return UCloudCreateProfile(
            private_network_id=settings.private_network_id,
            product=VmProductRef(id=product_id),
            disk_gb=disk_gb,
        )

    return UCloudProvider(
        settings.project_id,
        session_file=session_file,
        client_factory=client_factory,
        sandbox_profile=profile(sandbox_product_id, sandbox_disk_gb),
        builder_profile=profile(builder_product_id, builder_disk_gb),
        deployment_id=deployment_id,
    )
