"""Build immutable components from a fresh allowlisted view of OCI image input.

The only public input is the existing immutable Docker image adapter. No runtime
workspace, memory directory, or checkpoint is accepted as a publication source.
"""
from dataclasses import dataclass
from contextlib import contextmanager
from contextvars import ContextVar
import json
import logging
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import time
from tempfile import TemporaryDirectory

from .environment_artifact import sign_component
from .image_rootfs import DockerImageConfig
from .build_deadline import (
    ImageBuildTimeoutError, build_execution_deadline,
    remaining_build_execution_seconds, without_build_execution_deadline,
)

_LOG = logging.getLogger(__name__)
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_PUBLICATION_METRICS = ContextVar("environment_publication_metrics", default=None)


@contextmanager
def publication_metrics():
    """Collect per-publication measurements without mixing concurrent builds."""
    current = _PUBLICATION_METRICS.get()
    if current is not None:
        yield current
        return
    values = {}
    token = _PUBLICATION_METRICS.set(values)
    try:
        yield values
    finally:
        _PUBLICATION_METRICS.reset(token)


def _measure(name, value=1):
    values = _PUBLICATION_METRICS.get()
    if values is not None:
        values[name] = values.get(name, 0) + value


@contextmanager
def _phase(name):
    started = time.monotonic()
    try:
        yield
    finally:
        _measure(name + "_ms", round((time.monotonic() - started) * 1000, 3))


def _copy_metadata(source, destination, info):
    # Ownership first: chown(2) clears security.capability and setuid bits,
    # so file capabilities and the mode are applied after it.
    os.chown(destination, info.st_uid, info.st_gid, follow_symlinks=False)
    if not stat.S_ISLNK(info.st_mode):
        os.chmod(destination, stat.S_IMODE(info.st_mode))
    if hasattr(os, "listxattr"):
        for name in os.listxattr(source, follow_symlinks=False):
            os.setxattr(destination, name, os.getxattr(source, name, follow_symlinks=False),
                        follow_symlinks=False)
    os.utime(destination, ns=(info.st_atime_ns, info.st_mtime_ns), follow_symlinks=False)


def _copy_entry(source, destination, hardlinks):
    remaining_build_execution_seconds()
    info = source.lstat()
    if stat.S_ISDIR(info.st_mode):
        destination.mkdir(mode=0o700)
        for child in sorted(source.iterdir(), key=lambda path: path.name):
            # This is a mounted immutable filesystem, not an OCI layer tar.
            # A literal .wh.* filename is ordinary user data. Real filesystem
            # whiteout devices and opaque xattrs retain their exact semantics.
            _copy_entry(child, destination / child.name, hardlinks)
    elif stat.S_ISREG(info.st_mode):
        identity = (info.st_dev, info.st_ino)
        previous = hardlinks.get(identity)
        if previous is not None:
            os.link(previous, destination)
        else:
            # Input is an immutable image lease; NOFOLLOW also fences a replaced
            # final path and the post-read stat rejects a changing builder view.
            descriptor = os.open(source, os.O_RDONLY | os.O_NOFOLLOW)
            with os.fdopen(descriptor, "rb") as reader, destination.open("xb") as writer:
                current = os.fstat(reader.fileno())
                if (current.st_dev, current.st_ino) != identity:
                    raise ValueError("immutable build input changed")
                while chunk := reader.read(1024 * 1024):
                    remaining_build_execution_seconds()
                    writer.write(chunk)
                after = os.fstat(reader.fileno())
                if (after.st_size, after.st_mtime_ns) != (info.st_size, info.st_mtime_ns):
                    raise ValueError("immutable build input changed while copying")
            hardlinks[identity] = destination
    elif stat.S_ISLNK(info.st_mode):
        destination.symlink_to(os.readlink(source))
    elif stat.S_ISCHR(info.st_mode) and info.st_rdev == os.makedev(0, 0):
        os.mknod(destination, stat.S_IFCHR | 0o600, info.st_rdev)
    else:
        raise ValueError("environment build view contains an unsupported special file")
    _copy_metadata(source, destination, info)


# Mounted by the sandbox runtime; Docker images carry them empty.
WHOLE_IMAGE_EXCLUDED = frozenset({"dev", "proc", "sys", "run"})


def expand_allowlist(source_root: Path, paths) -> list:
    """Expand ``*`` to every top-level image entry except runtime mounts.

    Arbitrary imported and task images keep content in places a fixed list
    cannot know (``/testbed``, ``/app``, ``/opt/conda``), and a listed path
    that an image lacks is an error.
    """
    expanded = []
    for value in paths:
        if value == "*":
            expanded.extend(sorted(
                entry.name for entry in source_root.iterdir()
                if entry.name not in WHOLE_IMAGE_EXCLUDED
            ))
        else:
            expanded.append(value)
    return expanded


def _whole_image(allowlist) -> bool:
    values = list(allowlist)
    return bool(values) and all(value == "*" for value in values)


def allowlisted_build_view(source_root: Path, destination: Path, paths):
    """Copy declared immutable image paths, preserving merged-layer semantics."""
    if source_root.is_symlink() or not source_root.is_dir() or destination.exists():
        raise ValueError("fresh environment view requires a real source and new destination")
    allowed = []
    for value in expand_allowlist(source_root, paths):
        if not isinstance(value, str):
            raise ValueError("environment allowlist paths must be strings")
        path = PurePosixPath(value)
        if (path.is_absolute() or not path.parts
                or any(part in {".", ".."} for part in path.parts) or "\0" in value):
            raise ValueError("environment allowlist paths must stay within the immutable image")
        if path not in allowed:
            allowed.append(path)
    if not allowed:
        raise ValueError("an explicit environment publication allowlist is required")
    allowed = sorted(path for path in allowed if not any(parent in allowed for parent in path.parents))
    destination.mkdir(mode=0o700)
    hardlinks = {}
    for path in allowed:
        source = source_root
        target = destination
        for part in path.parts[:-1]:
            source /= part
            target /= part
            if source.is_symlink() or not source.is_dir():
                raise ValueError("allowlist traverses a non-directory or symlink")
            target.mkdir(mode=0o700, exist_ok=True)
        source /= path.name
        if not source.exists() and not source.is_symlink():
            raise ValueError("allowlisted build path is absent")
        _copy_entry(source, target / path.name, hardlinks)
    # Parents synthesized for narrow allowlist entries also retain source
    # ownership/mode/xattrs; do this last so readonly directories remain writable
    # while the fresh view is being assembled.
    for path in sorted(destination.rglob("*"), key=lambda p: len(p.parts), reverse=True):
        original = source_root / path.relative_to(destination)
        if path.is_dir() and not path.is_symlink() and original.is_dir():
            _copy_metadata(original, path, original.lstat())
    _copy_metadata(source_root, destination, source_root.lstat())


def normalize_directory_times(root: Path):
    """Set the directory and whiteout times of a builder-owned view to 0.

    Layout 2 keeps file and symlink mtimes. Directory and whiteout times record
    when the view was assembled instead, so equal inputs would build different
    bytes; no .pyc check reads them. Never apply this to a Docker merged view,
    which the builder borrows.
    """
    pending = [os.fspath(root)]
    while pending:
        remaining_build_execution_seconds()
        path = pending.pop()
        with os.scandir(path) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    pending.append(entry.path)
                elif not entry.is_symlink() and not entry.is_file(follow_symlinks=False):
                    os.utime(entry.path, ns=(0, 0), follow_symlinks=False)
        os.utime(path, ns=(0, 0), follow_symlinks=False)


def _inspect_docker_image(docker_binary: str, image_ref: str) -> tuple[str, DockerImageConfig]:
    output = subprocess.run(
        (docker_binary, "image", "inspect", image_ref),
        check=True,
        capture_output=True,
        text=True,
        timeout=remaining_build_execution_seconds(60),
    ).stdout
    record = json.loads(output)[0]
    image_id = str(record["Id"])
    if not _DIGEST.fullmatch(image_id):
        raise ValueError("docker image inspect returned an invalid image ID")
    return image_id, DockerImageConfig.from_inspection(record.get("Config"))


def _export_docker_image(docker_binary: str, image_ref: str, destination: Path) -> None:
    destination.mkdir(mode=0o700, parents=True, exist_ok=True)
    cid = subprocess.run(
        (docker_binary, "create", image_ref),
        check=True,
        capture_output=True,
        text=True,
        timeout=remaining_build_execution_seconds(60),
    ).stdout.strip()
    if not cid:
        raise ValueError("docker create returned an empty container ID")
    try:
        timeout = remaining_build_execution_seconds(600)
        exporter = subprocess.Popen(
            (docker_binary, "export", cid),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            extractor = subprocess.Popen(
                ("tar", "-x", "--numeric-owner", "-p", "-C", str(destination)),
                stdin=exporter.stdout,
                stderr=subprocess.PIPE,
            )
            assert exporter.stdout is not None
            exporter.stdout.close()
            try:
                _, extract_err = extractor.communicate(timeout=timeout)
                _, export_err = exporter.communicate(timeout=remaining_build_execution_seconds(60))
            except BaseException:
                extractor.kill()
                exporter.kill()
                extractor.wait()
                exporter.wait()
                raise
            if exporter.returncode != 0:
                raise RuntimeError(f"docker export failed ({exporter.returncode}): {export_err.decode(errors='replace')}")
            if extractor.returncode != 0:
                raise RuntimeError(f"tar extract failed ({extractor.returncode}): {extract_err.decode(errors='replace')}")
        except BaseException:
            if exporter.poll() is None:
                exporter.kill()
                exporter.wait()
            raise
    finally:
        try:
            with without_build_execution_deadline(), build_execution_deadline(30):
                subprocess.run(
                    (docker_binary, "rm", "-f", cid),
                    check=False,
                    capture_output=True,
                    timeout=30,
                )
        except (OSError, subprocess.SubprocessError, ImageBuildTimeoutError):
            _LOG.warning("temporary export container cleanup deferred: %s", cid)


@dataclass
class FreshEnvironmentBuilder:
    registry: object
    signing_key: object
    work_root: Path
    docker_binary: str = "docker"
    mkfs_erofs: str = "mkfs.erofs"
    # lz4 made SWE-bench images 38% smaller with a faster mkfs; workers read
    # fewer bytes per chunk and the kernel decompresses (docs/images.md).
    compression: str = "lz4"
    release_published_tag: bool = False
    # Layout 2 (-T 0 --mkfs-time --MZ, erofs-utils 1.9+). Enable only after
    # every worker and gateway accepts layout-2 layer formats.
    preserve_mtimes: bool = False

    def build(self, image_ref, *, allowlist, tag):
        self.work_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        image_id, image_config = _inspect_docker_image(self.docker_binary, image_ref)
        with TemporaryDirectory(dir=self.work_root) as temporary:
            root = Path(temporary)
            source = root / "source"
            _export_docker_image(self.docker_binary, image_ref, source)
            image = root / "component.erofs"
            if _whole_image(allowlist):
                view, exclude = source, True
            else:
                view, exclude = root / "view", False
                allowlisted_build_view(source, view, allowlist)
                if self.preserve_mtimes:
                    normalize_directory_times(view)
            self._mkfs(image, view, exclude_runtime_mounts=exclude, preserve_mtimes=self.preserve_mtimes)
            component = sign_component(image, source_image=image_id, signing_key=self.signing_key)
            digest = self.registry.publish(image, component, tag=tag)
            return {"image_id": image_id, "component_digest": digest,
                    "component": component, "image_config": image_config}

    def _mkfs(self, image, view, *, exclude_runtime_mounts, preserve_mtimes):
        # -T 0 alone (erofs-utils' default --all-time) sets every mtime to 0.
        # Layout 2: --mkfs-time fixes only the build time and keeps per-file
        # mtimes; --MZ packs inodes and directories into one metadata zone, so
        # metadata spans few chunks. Neither sets a feature bit. mkfs stages the
        # zone in an unlinked $TMPDIR file, so it lives in this build's directory.
        options = ["-T", "0", *(["--mkfs-time", "--MZ"] if preserve_mtimes else []),
                   "-U", "00000000-0000-0000-0000-000000000000"]
        if self.compression:
            options.append("-z" + self.compression)
        if exclude_runtime_mounts:
            options.append("--exclude-regex=^(" + "|".join(sorted(WHOLE_IMAGE_EXCLUDED)) + ")$")
        subprocess.run((self.mkfs_erofs, *options, str(image), str(view)), check=True, capture_output=True,
                       env={**os.environ, "TMPDIR": str(image.parent)}, timeout=remaining_build_execution_seconds(600))

    def publish_image(self, image_ref, *, allowlist):
        with publication_metrics() as metrics:
            try:
                with _phase("total"):
                    return self._publish_image(image_ref, allowlist=allowlist)
            finally:
                if self.release_published_tag:
                    try:
                        with without_build_execution_deadline(), build_execution_deadline(30):
                            subprocess.run(
                                (self.docker_binary, "image", "rm", image_ref),
                                check=True,
                                capture_output=True,
                                timeout=30,
                            )
                    except (OSError, subprocess.SubprocessError, ImageBuildTimeoutError):
                        _LOG.warning("temporary publication tag cleanup deferred: %s", image_ref)
                _LOG.info("environment publication metrics %s", json.dumps(metrics, sort_keys=True))

    def _publish_image(self, image_ref, *, allowlist):
        """Publish fresh build output and attach it to the existing image tag."""
        import uuid
        from .environment_artifact import attach_environment_to_image, publish_environment
        from .environment_manifest import EnvironmentManifest
        from .managed_registry import registry_repository_tag_from_image_ref
        coordinates = registry_repository_tag_from_image_ref(image_ref)
        if coordinates is None or "@" in image_ref:
            raise ValueError("environment publication requires an owned image tag")
        repository, tag = coordinates
        with _phase("docker_pull"):
            subprocess.run(
                (self.docker_binary, "pull", image_ref),
                check=True,
                capture_output=True,
                timeout=remaining_build_execution_seconds(600),
            )
        result = self.build(image_ref, allowlist=tuple(allowlist), tag="environment-component-" + uuid.uuid4().hex)
        manifest = EnvironmentManifest(result["component_digest"])
        config = result["image_config"]
        environment_digest = publish_environment(self.registry,
            source_image=result["image_id"], environment=manifest,
            image_config={"Entrypoint": list(config.entrypoint), "Cmd": list(config.command), "Env": list(config.env),
                          "WorkingDir": config.working_dir, "User": config.user},
            signing_key=self.signing_key, tag="environment-root-" + uuid.uuid4().hex)
        return attach_environment_to_image(self.registry, image_repository=repository, image_reference=tag,
                                           environment_digest=environment_digest, delete_replaced=True)


def main(argv=None):
    """Publish one canary through the same builder implementation as image builds."""
    import argparse
    from .environment_config import add_environment_registry_args
    parser = argparse.ArgumentParser(description="Publish a fresh allowlisted immutable image artifact")
    parser.add_argument("--image-ref", required=True)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--docker-binary", default="docker")
    parser.add_argument("--environment-signing-key", type=Path, required=True)
    parser.add_argument("--environment-allow-path", action="append", default=[])
    parser.add_argument("--environment-preserve-mtimes", action="store_true")
    add_environment_registry_args(parser)
    args = parser.parse_args(argv)
    return publish_from_args(args)


def publish_from_args(args):
    """``publish-environment``: one allowlisted EROFS component and its signed root.

    Toolkits are published this way; builders convert builds into the chunk
    store instead (environment_config.environment_publisher_from_args).
    """
    from .environment_artifact import load_image_environment
    from .environment_config import environment_registry_from_args, load_signing_key
    from .managed_registry import registry_repository_tag_from_image_ref
    registry = environment_registry_from_args(args)
    allowlist = tuple(args.environment_allow_path or ())
    if registry is None or not allowlist:
        raise ValueError("publish-environment requires registry trust and an explicit immutable path allowlist")
    root = args.state_root.absolute() / "environment-build"
    builder = FreshEnvironmentBuilder(registry, load_signing_key(args.environment_signing_key), root / "scratch",
                                      docker_binary=args.docker_binary, release_published_tag=True,
                                      preserve_mtimes=args.environment_preserve_mtimes)
    digest = builder.publish_image(args.image_ref, allowlist=allowlist)
    repository, _ = registry_repository_tag_from_image_ref(args.image_ref)
    root, environment = load_image_environment(registry, repository, digest)
    print(json.dumps({"image_ref": args.image_ref + "@" + digest, "manifest_digest": digest,
                      "environment_root": root, "components": environment.components}, sort_keys=True))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
