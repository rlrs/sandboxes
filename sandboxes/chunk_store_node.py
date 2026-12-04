"""Client, CLI commands, and VM init for the Go ``ucloud-stored`` Store node."""
from __future__ import annotations

import base64
import json
from pathlib import Path
import re
import shlex
import time

from .chunk_index import http_request

MIB = 1024 ** 2
_KEY = re.compile(r"packs/([0-9a-f]{2})/([0-9a-f]{64})\.pack|meta/([0-9a-f]{64})\.(boot\.zst|map|tail|layout)")
_KINDS = {
    "pack": "packs/{0}/{1}.pack",
    "boot": "meta/{1}.boot.zst",
    "map": "meta/{1}.map",
    "tail": "meta/{1}.tail",
    "layout": "meta/{1}.layout",
}


def object_identity(relative):
    """(digest, kind) of an object key under the chunk-store prefix."""
    match = _KEY.fullmatch(relative) if isinstance(relative, str) else None
    if match is None or (match.group(1) and match.group(1) != match.group(2)[:2]):
        raise LookupError("not a chunk store object")
    if match.group(2):
        return match.group(2), "pack"
    return match.group(3), {"boot.zst": "boot", "map": "map", "tail": "tail", "layout": "layout"}[match.group(4)]


def object_key(digest, kind):
    return _KINDS[kind].format(digest[:2], digest)


class ChunkStoreClient:
    """Drivers (write token) warm the store and read its metrics."""

    def __init__(self, base_url, token, *, timeout=30.0, request=http_request):
        self.base_url, self.timeout, self._request = base_url.rstrip("/"), timeout, request
        self._headers = {"Authorization": "Bearer " + token}

    def _call(self, method, path, body=None):
        headers = dict(self._headers, **({"Content-Type": "application/json"} if body is not None else {}))
        payload = None if body is None else json.dumps(body, sort_keys=True).encode()
        return json.loads(
            self._request(method, self.base_url + path, headers=headers, body=payload,
                          timeout=self.timeout, max_bytes=4 * MIB)[2]
        )

    def warm(self, objects, *, concurrency=8):
        """``objects``: [{"key": relative key, "ranges": [[start, length], ...] or None}]."""
        return self._call("POST", "/v1/warm", {"objects": objects, "concurrency": concurrency})

    def missing(self, keys):
        """The keys not wholly resident on the node (never fills)."""
        return self._call("POST", "/v1/resident", {"keys": list(keys)})["missing"]

    def progress(self, job):
        return self._call("GET", f"/v1/warm/{int(job)}")

    def wait(self, job, *, timeout=3600.0, poll=1.0):
        deadline = time.monotonic() + timeout
        while True:
            progress = self.progress(job)
            if progress["state"] != "running" or time.monotonic() >= deadline:
                return progress
            time.sleep(poll)

    def metrics(self):
        return self._call("GET", "/v1/metrics")


def locator_objects(locator, base_url, token=None):
    """Warm items for one locator: its packs and metadata, as relative keys."""
    prefix = base_url.rstrip("/") + "/v1/objects/"
    urls = [url for _, url in locator.packs] + list(locator.meta.values())
    if any(not url.startswith(prefix) for url in urls):
        raise ValueError("the locator does not name this chunk store node")
    keys = [url.removeprefix(prefix) for url in urls]
    if token is not None and "chunk_map" in locator.meta:
        from .chunk_index import http_range
        from .chunk_store import _MAP_HEADER, _MAP_REGION
        url, auth = locator.meta["chunk_map"], {"Authorization": "Bearer " + token}
        count = _MAP_HEADER.unpack(http_range(url, 0, _MAP_HEADER.size, headers=auth))[3]
        regions = http_range(url, 0, _MAP_HEADER.size + count * _MAP_REGION.size, headers=auth)[_MAP_HEADER.size:]
        for blob, _, _ in _MAP_REGION.iter_unpack(regions):
            keys += [object_key(blob.hex(), "tail"), object_key(blob.hex(), "layout")]
    return [{"key": key, "ranges": None} for key in dict.fromkeys(keys)]


def warm_command(args):
    from .chunk_convert import _chunk_store
    from .chunk_index import ChunkIndexClient
    from .environment_config import read_token
    store = _chunk_store(args.config)
    if store is None or store.store_node is None:
        raise ValueError("warm-chunk-store needs immutable_environments.chunk_store.store_node")
    index = ChunkIndexClient(store.index_url, read_token(store.read_token_file).decode())
    token = read_token(store.write_token_file).decode()
    objects = [item for component in args.component
               for item in locator_objects(index.locator(component), store.store_node.url, token)]
    client = ChunkStoreClient(store.store_node.url, token)
    job = client.warm(list({item["key"]: item for item in objects}.values()), concurrency=args.concurrency)
    print(json.dumps(client.wait(job["job"], timeout=args.timeout) if args.wait else job, sort_keys=True))
    return 0


def add_commands(subparsers):
    warm = subparsers.add_parser("warm-chunk-store", help="Fill the store node with components' packs ahead of a burst.")
    warm.add_argument("--config", type=Path, required=True, help="deployment.json with chunk_store.store_node")
    warm.add_argument("--component", action="append", required=True, help="registered RAFS component digest")
    warm.add_argument("--concurrency", type=int, default=8)
    warm.add_argument("--wait", action="store_true")
    warm.add_argument("--timeout", type=float, default=3600.0)
    warm.set_defaults(func=warm_command)


# --- Store-node init: the "store" VM init role ---

STORE_CONFIG = "/etc/ucloud-sandboxes/chunk-store.json"
STORE_ENV = "/etc/ucloud-sandboxes/chunk-store.env"
STORE_DATA_MOUNT = "/mnt/store-replica"
STORED_BINARY = "/usr/local/libexec/ucloud-sandboxes/ucloud-stored"
_SAFE_SECRET = re.compile(r"[A-Za-z0-9+/=_.:-]{8,4096}")


def validate_store_options(options):
    """Store material goes to the store role only, and is well formed."""
    supplied = (options.chunk_store_config_json, options.chunk_store_read_token, options.chunk_store_write_token,
                options.chunk_store_s3_access_key_id, options.chunk_store_s3_secret_access_key)
    if options.role == "builder" and options.environment_registry_url:
        from .environment_config import ChunkStoreConfig
        store = ChunkStoreConfig.from_dict(json.loads(options.chunk_store_config_json or "null"))
        if store.nydus_image_sha256 is None:
            raise ValueError("a builder installs a pinned nydus-image (chunk_store.nydus_image_sha256)")
        if (options.chunk_store_read_token or any(not _SAFE_SECRET.fullmatch(value) for value in supplied[2:])
                or len(options.chunk_store_write_token) < 32):
            raise ValueError("a builder needs the index write token and the S3 key, not the read token")
        return
    if options.role != "store":
        if any(supplied):
            raise ValueError("chunk store node material is only for the store role and builders")
        return
    from .environment_config import ChunkStoreConfig
    store = ChunkStoreConfig.from_dict(json.loads(options.chunk_store_config_json or "null"))
    if store.store_node is None:
        raise ValueError("the store role needs immutable_environments.chunk_store.store_node")
    if (any(not _SAFE_SECRET.fullmatch(value) for value in supplied[1:])
            or not 32 <= min(len(supplied[1]), len(supplied[2]))
            or options.chunk_store_read_token == options.chunk_store_write_token):
        raise ValueError("the store role needs distinct index tokens and an S3 key")
    if options.environment_registry_url:
        raise ValueError("a store node takes no immutable-environment worker or builder material")


def _unit(description, exec_start, user, mounts=()):
    requires = f"RequiresMountsFor={' '.join(mounts)}\n" if mounts else ""
    return f"""[Unit]
Description={description}
Wants=network-online.target
After=network-online.target
{requires}
[Service]
Type=simple
User={user}
Group={user}
EnvironmentFile={STORE_ENV}
ExecStart={exec_start}
Restart=always
RestartSec=2
SuccessExitStatus=78
RestartPreventExitStatus=78
LimitNOFILE=262144
TasksMax=infinity

[Install]
WantedBy=multi-user.target
"""


def store_init_script(options):
    """VM init for a store node: configures mounts, tokens, S3 env, and ``ucloud-stored.service``."""
    from .environment_config import ChunkStoreConfig
    store = ChunkStoreConfig.from_dict(json.loads(options.chunk_store_config_json))
    node, user = store.store_node, options.service_user
    host, port = node.listen.rsplit(":", 1)
    probe = f"http://{'127.0.0.1' if host in ('0.0.0.0', '::', '[::]') else host}:{port}/healthz"
    b64 = lambda text: shlex.quote(base64.b64encode(text.encode()).decode())  # noqa: E731
    quote = shlex.quote
    secrets_file = (f"{store.access_key_id_env}={options.chunk_store_s3_access_key_id}\n"
                    f"{store.secret_access_key_env}={options.chunk_store_s3_secret_access_key}\n")
    binds = {"cache": node.cache_dir} | ({"index": str(Path(store.index_database).parent)} if node.serve_index else {})
    mounts = tuple(binds.values()) if node.data_device else ()
    units = {
        "ucloud-stored.service": _unit(
            "UCloud store hot-path daemon (ucloud-stored)",
            f"{STORED_BINARY} --config {STORE_CONFIG}", user, mounts,
        ),
    }
    if node.serve_index:
        units["ucloud-chunk-index.service"] = _unit(
            "UCloud chunk store index on the store node",
            f"{options.work_dir.rstrip('/')}/bin/sandboxes serve-chunk-index --chunk-store-config {STORE_CONFIG}",
            user, mounts,
        )
    unit_lines = [
        f"printf %s {b64(text)} | base64 -d | $SUDO tee /etc/systemd/system/{name} >/dev/null"
        for name, text in units.items()
    ]
    if not node.serve_index:
        unit_lines.append("$SUDO systemctl disable --now ucloud-chunk-index.service >/dev/null 2>&1 || true")
    units_cmd = "\n".join(unit_lines)
    names = " ".join(units)
    directories = list(binds.values()) + ([node.package_cache.cache_dir] if node.package_cache is not None else [])
    data = ""
    if node.data_device:
        device, mount = quote(node.data_device), STORE_DATA_MOUNT
        data = "\n".join([
            f'[ "$($SUDO blkid -s TYPE -o value {device})" = ext4 ] '
            f'|| {{ echo "store_node.data_device is not ext4" >&2; exit 1; }}',
            f"$SUDO install -d -m 0755 {mount}",
            f"grep -q ' {mount} ' /etc/fstab || echo '{node.data_device} {mount} ext4 defaults,discard,nofail 0 2' "
            "| $SUDO tee -a /etc/fstab >/dev/null",
            f"mountpoint -q {mount} || $SUDO mount {mount}",
            f"$SUDO tune2fs -m 0 {device} >/dev/null",
            *(line for name, target in binds.items() for line in (
                f'$SUDO install -d -m 0700 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_USER" {mount}/{name} '
                f"{quote(target)}",
                f"grep -q ' {target} ' /etc/fstab || echo '{mount}/{name} {target} none "
                f"bind,nofail,x-systemd.requires-mounts-for={mount} 0 0' | $SUDO tee -a /etc/fstab >/dev/null",
                f"mountpoint -q {quote(target)} || $SUDO mount {quote(target)}"))])
    tokens = "\n".join(
        f'$SUDO install -d -m 0700 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_USER" "$(dirname {quote(path)})"\n'
        f'$SUDO install -m 0600 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_USER" /dev/null {quote(path)}\n'
        f"printf %s {b64(token)} | base64 -d | $SUDO tee {quote(path)} >/dev/null"
        for path, token in ((store.read_token_file, options.chunk_store_read_token),
                            (store.write_token_file, options.chunk_store_write_token)))
    return _STORE_SCRIPT.format(
        user=quote(user), node_id=quote(options.normalized_node_id()),
        config=b64(json.dumps(store.to_dict(), indent=2, sort_keys=True)), config_path=STORE_CONFIG,
        env=b64(secrets_file), env_path=STORE_ENV, data=data, tokens=tokens, units=units_cmd, names=names,
        directories=" ".join(quote(path) for path in directories), probe=quote(probe), url=quote(node.url),
    )


_STORE_SCRIPT = r"""#!/usr/bin/env bash
set -euo pipefail
if [ "$(id -u)" -eq 0 ]; then SUDO=""; else SUDO="sudo"; fi
UCLOUD_SERVICE_USER={user}
echo "Initializing UCloud chunk store node {node_id}"
id "$UCLOUD_SERVICE_USER" >/dev/null 2>&1 || $SUDO useradd --system --create-home --shell /usr/sbin/nologin "$UCLOUD_SERVICE_USER"
$SUDO install -d -m 0755 /etc/ucloud-sandboxes
printf %s {config} | base64 -d | $SUDO tee {config_path} >/dev/null
$SUDO chmod 0644 {config_path}
$SUDO install -m 0600 -o root -g root /dev/null {env_path}
printf %s {env} | base64 -d | $SUDO tee {env_path} >/dev/null
{data}
{tokens}
$SUDO install -d -m 0700 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_USER" {directories}
echo 'net.core.somaxconn = 4096' | $SUDO tee /etc/sysctl.d/90-ucloud-chunk-store.conf >/dev/null
$SUDO sysctl -q -p /etc/sysctl.d/90-ucloud-chunk-store.conf
{units}
$SUDO systemctl daemon-reload
for legacy in ucloud-chunk-serve ucloud-chunk-store ucloud-package-cache; do
  $SUDO systemctl disable --now "$legacy.service" >/dev/null 2>&1 || true
done
for unit in {names}; do
  $SUDO systemctl enable "$unit" >/dev/null
  $SUDO systemctl restart "$unit"
done
for attempt in $(seq 1 120); do
  if curl -fsS --max-time 2 {probe} >/dev/null 2>&1; then
    echo "Chunk store node ready at {url}"
    exit 0
  fi
  sleep 0.5
done
echo "ucloud-stored did not become healthy" >&2
$SUDO journalctl -u ucloud-stored.service -n 50 --no-pager >&2 || true
exit 1
"""
