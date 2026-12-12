"""Harness image catalog: publishes named test images as signed environments."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import shutil
import threading
from typing import Mapping, Sequence

from sandboxes.image_rootfs import DockerImageConfig


@dataclass(frozen=True)
class CatalogImage:
    ref: str
    image_id: str
    rootfs: Path
    config: DockerImageConfig


class ImageCatalog:
    def __init__(self, root: Path, publisher=None) -> None:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.root = root
        self.publisher = publisher

    def ref(self, name: str) -> str:
        return name if self.publisher is None else self.publisher.ref(name)

    def add(
        self,
        ref: str,
        files: Mapping[str, bytes | str],
        *,
        command: tuple[str, ...] = ("sleep", "infinity"),
        env: tuple[str, ...] = ("PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",),
        working_dir: str = "",
        user: str = "0",
        toolkits: Sequence[Mapping[str, bytes | str]] = (),
    ) -> CatalogImage:
        ref = self.ref(ref)
        config = DockerImageConfig(command=command, env=env, working_dir=working_dir, user=user)
        layers = (files, *toolkits)
        manifest = {
            "config": {"cmd": list(command), "env": list(env), "user": user, "workdir": working_dir},
            "files": {
                path: hashlib.sha256(
                    data.encode("utf-8") if isinstance(data, str) else data
                ).hexdigest()
                for path, data in sorted(files.items())
            },
            **({"toolkits": [{path: hashlib.sha256(data.encode("utf-8") if isinstance(data, str) else data
                                                   ).hexdigest() for path, data in sorted(layer.items())}
                             for layer in toolkits]} if toolkits else {}),
        }
        digest = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode("ascii")).hexdigest()
        rootfs = self.root / digest / "rootfs"
        if not rootfs.exists():
            staging = self.root / f".{digest}.staging"
            shutil.rmtree(staging, ignore_errors=True)
            (staging / "rootfs").mkdir(mode=0o755, parents=True)
            for layer in layers:
                for path, data in layer.items():
                    target = staging / "rootfs" / path.strip("/")
                    if path.endswith("/"):
                        target.mkdir(mode=0o755, parents=True, exist_ok=True)
                        continue
                    target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
                    target.write_bytes(data.encode("utf-8") if isinstance(data, str) else data)
            staging.rename(self.root / digest)
        if self.publisher is not None:
            self.publisher.publish(ref, layers, config)
        return CatalogImage(ref, "sha256:" + digest, rootfs, config)


class Hold:
    """A one-shot pause: ``reached`` is set on arrival, then waits for ``release``."""

    def __init__(self) -> None:
        self.reached = threading.Event()
        self.release = threading.Event()
