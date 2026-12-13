if [ "$UCLOUD_HOST_ALIASES_JSON" != "[]" ]; then
  echo "Installing host aliases"
  export UCLOUD_HOST_ALIASES_JSON
  HOSTS_TMP="$(mktemp)"
  $SUDO cp /etc/hosts "$HOSTS_TMP"
  python3 - <<'PY' "$HOSTS_TMP"
import json
import os
import sys

hosts_path = sys.argv[1]
aliases = json.loads(os.environ.get("UCLOUD_HOST_ALIASES_JSON") or "[]")
marker_prefix = "# ucloud-sandboxes host-alias "
with open(hosts_path, encoding="utf-8") as handle:
    lines = [
        line
        for line in handle.readlines()
        if marker_prefix not in line
    ]
for alias in aliases:
    host, address = alias.split("=", 1)
    lines.append(f"{address}\t{host}\t{marker_prefix}{host}\n")
with open(hosts_path, "w", encoding="utf-8") as handle:
    handle.writelines(lines)
PY
  $SUDO install -m 0644 "$HOSTS_TMP" /etc/hosts
  rm -f "$HOSTS_TMP"
fi
log_init_phase "host-aliases"

# nbd fixes its device pool at load and this init loads it first, so the
# pool environment_bootstrap asks for applies to every load of the module.
printf 'options nbd nbds_max=1024 max_part=0\n' | $SUDO tee /etc/modprobe.d/ucloud-sandboxes-nbd.conf >/dev/null
# nbd and ublk devices belong to the agent and its storage daemons. udev would
# blkid-probe each one and re-probe it after every close-for-write (watch):
# 8-10 cores of udev workers on a 64-vCPU worker creating ~500 sandboxes.
# Installed before nbd loads its 1,024 devices; udisks is a desktop service.
printf '%s\n' 'SUBSYSTEM=="block", KERNEL=="nbd*|ublkb*", ENV{UDEV_DISABLE_PERSISTENT_STORAGE_RULES_FLAG}="1", ENV{UDISKS_IGNORE}="1"' \
  | $SUDO tee /etc/udev/rules.d/10-ucloud-sandboxes-devices.rules >/dev/null
printf '%s\n' 'SUBSYSTEM=="block", KERNEL=="nbd*|ublkb*", OPTIONS+="nowatch"' \
  | $SUDO tee /etc/udev/rules.d/99-ucloud-sandboxes-devices-nowatch.rules >/dev/null
$SUDO udevadm control --reload 2>/dev/null || true
$SUDO systemctl mask --now udisks2.service >/dev/null 2>&1 || true
UCLOUD_RUNTIME_KERNEL_MODULES=(__RUNTIME_KERNEL_MODULES__)
UCLOUD_KERNEL_RELEASE="$(uname -r)"
UCLOUD_KERNEL_MODULE_ROOT="/lib/modules/$UCLOUD_KERNEL_RELEASE"
UCLOUD_KERNEL_MODULE_TARGET="$UCLOUD_KERNEL_MODULE_ROOT/updates/ucloud-sandboxes"
UCLOUD_KERNEL_MODULE_MARKER="$UCLOUD_KERNEL_MODULE_TARGET/.bundle-sha256"
UCLOUD_KERNEL_MODULES_LOADED=0
if [ ! -f "$UCLOUD_KERNEL_MODULE_MARKER" ] \
  || [ "$(cat "$UCLOUD_KERNEL_MODULE_MARKER")" != "$UCLOUD_PACKAGE_BUNDLE_SHA256" ]; then
  echo "Installing bundled container-runtime kernel module closure"
  $SUDO rm -rf "$UCLOUD_KERNEL_MODULE_TARGET"
  $SUDO mkdir -p "$UCLOUD_KERNEL_MODULE_TARGET"
  UCLOUD_KERNEL_INDEX_REUSABLE=1
  for module_file in "$UCLOUD_BUNDLED_KERNEL_MODULE_DIR"/*.ko*; do
    [ -f "$module_file" ] || { echo "Bundled kernel module closure is empty" >&2; exit 1; }
    module_name="${module_file##*/}"
    # Minimal UCloud images retain depmod's index from the matching kernel
    # package even when some module payloads are absent. Restore each verified
    # module to that canonical indexed path so modprobe can use the existing
    # index without a full depmod scan. Unknown or ambiguous paths fall back to
    # the conventional updates directory and the safe depmod path below.
    indexed_module_path="$(awk -F: -v name="$module_name" '
      { count=split($1, parts, "/"); candidate=parts[count] }
      candidate == name { found=$1; matches++ }
      END { if (matches == 1) print found; else exit 1 }
    ' "$UCLOUD_KERNEL_MODULE_ROOT/modules.dep" 2>/dev/null || true)"
    if [ -n "$indexed_module_path" ] \
      && [[ "$indexed_module_path" != /* ]] \
      && [[ "$indexed_module_path" != *..* ]]; then
      module_target="$UCLOUD_KERNEL_MODULE_ROOT/$indexed_module_path"
      $SUDO install -d -m 0755 "$(dirname "$module_target")"
    else
      UCLOUD_KERNEL_INDEX_REUSABLE=0
      module_target="$UCLOUD_KERNEL_MODULE_TARGET/$module_name"
    fi
    if [ ! -f "$module_target" ] || ! cmp -s "$module_file" "$module_target"; then
      $SUDO install -m 0644 "$module_file" "$module_target"
    fi
  done
  for module_metadata in modules.order modules.builtin modules.builtin.modinfo; do
    if [ ! -e "$UCLOUD_KERNEL_MODULE_ROOT/$module_metadata" ]; then
      $SUDO touch "$UCLOUD_KERNEL_MODULE_ROOT/$module_metadata"
    fi
  done
  if [ "$UCLOUD_KERNEL_INDEX_REUSABLE" -eq 1 ]; then
    UCLOUD_KERNEL_MODULES_LOADED=1
    for module in "${UCLOUD_RUNTIME_KERNEL_MODULES[@]}"; do
      if ! $SUDO modprobe "$module"; then
        UCLOUD_KERNEL_INDEX_REUSABLE=0
        UCLOUD_KERNEL_MODULES_LOADED=0
        break
      fi
    done
  fi
  if [ "$UCLOUD_KERNEL_INDEX_REUSABLE" -eq 0 ]; then
    echo "Refreshing kernel module index"
    $SUDO depmod -a "$UCLOUD_KERNEL_RELEASE"
  else
    echo "Reused matching kernel module index"
  fi
  printf '%s\n' "$UCLOUD_PACKAGE_BUNDLE_SHA256" \
    | $SUDO tee "$UCLOUD_KERNEL_MODULE_MARKER" >/dev/null
fi
if [ "$UCLOUD_KERNEL_MODULES_LOADED" -eq 0 ]; then
  for module in "${UCLOUD_RUNTIME_KERNEL_MODULES[@]}"; do
    $SUDO modprobe "$module"
  done
fi
log_init_phase "kernel-modules"


if [ "$UCLOUD_SWAP_GB" -gt 0 ]; then
  echo "Preparing bounded host swap"
  $SUDO mkdir -p "$(dirname "$UCLOUD_SWAP_FILE")"
  UCLOUD_EXPECTED_SWAP_BYTES=$((UCLOUD_SWAP_GB * 1024 * 1024 * 1024))
  if [ -e "$UCLOUD_SWAP_FILE" ]; then
    UCLOUD_ACTUAL_SWAP_BYTES="$($SUDO stat -c %s "$UCLOUD_SWAP_FILE")"
    if [ "$UCLOUD_ACTUAL_SWAP_BYTES" -ne "$UCLOUD_EXPECTED_SWAP_BYTES" ]; then
      echo "Existing swap file has unexpected size; refusing an unsafe live resize" >&2
      exit 1
    fi
  else
    if ! $SUDO fallocate -l "${UCLOUD_SWAP_GB}G" "$UCLOUD_SWAP_FILE"; then
      $SUDO dd if=/dev/zero of="$UCLOUD_SWAP_FILE" bs=1M \
        count=$((UCLOUD_SWAP_GB * 1024)) status=progress
    fi
  fi
  $SUDO chmod 0600 "$UCLOUD_SWAP_FILE"
  if [ "$($SUDO blkid -s TYPE -o value "$UCLOUD_SWAP_FILE" 2>/dev/null || true)" != "swap" ]; then
    $SUDO mkswap "$UCLOUD_SWAP_FILE"
  fi
  if ! $SUDO swapon --show=NAME --noheadings | grep -Fx "$UCLOUD_SWAP_FILE" >/dev/null; then
    $SUDO swapon "$UCLOUD_SWAP_FILE"
  fi
  if ! grep -F "$UCLOUD_SWAP_FILE none swap sw 0 0" /etc/fstab >/dev/null 2>&1; then
    echo "$UCLOUD_SWAP_FILE none swap sw 0 0" | $SUDO tee -a /etc/fstab >/dev/null
  fi
  echo "vm.swappiness=60" | $SUDO tee /etc/sysctl.d/90-ucloud-sandbox-swap.conf >/dev/null
  $SUDO sysctl -q -p /etc/sysctl.d/90-ucloud-sandbox-swap.conf
  # C1.1 zswap is optional and off by default (2026-10-02 qualification). A
  # full reclaim of a paused sandbox compresses every page, then writes it all
  # back: 2-5x slower than plain swap and CPU-bound, and random heaps do not
  # compress at all. Enable it only for a profile measured to compress (a text
  # heap: 2.95x), and measure that profile's reclaim and refault first.
  if [ "$UCLOUD_DIRECT_PAUSE_TIER_ZSWAP" -eq 1 ]; then
    echo zstd | $SUDO tee /sys/module/zswap/parameters/compressor >/dev/null
    echo Y | $SUDO tee /sys/module/zswap/parameters/enabled >/dev/null
  elif [ "$UCLOUD_NODE_ROLE" = sandbox ] && [ -e /sys/module/zswap/parameters/enabled ]; then
    echo N | $SUDO tee /sys/module/zswap/parameters/enabled >/dev/null
  fi
fi
log_init_phase "swap"

if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  # Buffered snapshot/rootfs I/O can fill page cache while MemAvailable stays
  # high. Give background reclaim headroom before allocations stall in direct
  # reclaim/compaction. This is a free-page watermark, not an admission cap.
  echo "vm.watermark_scale_factor=100" \
    | $SUDO tee /etc/sysctl.d/90-ucloud-sandbox-reclaim.conf >/dev/null
  $SUDO sysctl -q -p /etc/sysctl.d/90-ucloud-sandbox-reclaim.conf
fi

if [ "$UCLOUD_NODE_ROLE" = builder ] && [ "$UCLOUD_DOCKER_QUOTA_IMAGE_GB" -gt 0 ]; then
  echo "Preparing XFS/project-quota Docker data root"
  if ! grep -qw xfs /proc/filesystems; then
    echo "XFS kernel support is unavailable" >&2
    exit 1
  fi
  $SUDO mkdir -p "$UCLOUD_DOCKER_QUOTA_ROOT"
  docker_quota_grown=0
  if [ ! -f "$UCLOUD_DOCKER_QUOTA_IMAGE" ]; then
    $SUDO truncate -s "${UCLOUD_DOCKER_QUOTA_IMAGE_GB}G" "$UCLOUD_DOCKER_QUOTA_IMAGE"
  elif [ "$($SUDO stat -c %s "$UCLOUD_DOCKER_QUOTA_IMAGE")" -lt "$((UCLOUD_DOCKER_QUOTA_IMAGE_GB * 1073741824))" ]; then
    # A snapshot may carry a smaller store than this deployment configures.
    # Grow the sparse image and its filesystem online; never shrink it.
    $SUDO truncate -s "${UCLOUD_DOCKER_QUOTA_IMAGE_GB}G" "$UCLOUD_DOCKER_QUOTA_IMAGE"
    docker_quota_grown=1
  fi
  if ! $SUDO blkid "$UCLOUD_DOCKER_QUOTA_IMAGE" >/dev/null 2>&1; then
    $SUDO mkfs.xfs -f -m reflink=1 "$UCLOUD_DOCKER_QUOTA_IMAGE"
  fi
  if ! findmnt -M "$UCLOUD_DOCKER_QUOTA_ROOT" >/dev/null 2>&1; then
    $SUDO mount -o loop,pquota "$UCLOUD_DOCKER_QUOTA_IMAGE" "$UCLOUD_DOCKER_QUOTA_ROOT"
  fi
  if [ "$docker_quota_grown" -eq 1 ]; then
    $SUDO losetup -c "$(findmnt -n -o SOURCE -M "$UCLOUD_DOCKER_QUOTA_ROOT")"
    $SUDO xfs_growfs "$UCLOUD_DOCKER_QUOTA_ROOT" >/dev/null
  fi
  if ! grep -F " $UCLOUD_DOCKER_QUOTA_ROOT xfs " /etc/fstab >/dev/null 2>&1; then
    echo "$UCLOUD_DOCKER_QUOTA_IMAGE $UCLOUD_DOCKER_QUOTA_ROOT xfs loop,pquota,nofail 0 0" | $SUDO tee -a /etc/fstab >/dev/null
  fi
  UCLOUD_DOCKER_DATA_ROOT="$UCLOUD_DOCKER_QUOTA_ROOT"
fi
log_init_phase "docker-storage"

if ! grep -qw overlay /proc/filesystems; then
  echo "overlay filesystem support is unavailable" >&2
  exit 1
fi

if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  # The direct daemon is the sole owner of its registry, OCI bundles, and
  # lifecycle journals.
  $SUDO install -d -m 0700 -o root -g root "$UCLOUD_STATE_DIR/direct-runtime"
  $SUDO install -d -m 0700 -o root -g root "$UCLOUD_DIRECT_IMAGE_CACHE_ROOT"
  if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
    echo "Installing bundle-verified direct runsc runtime"
    $SUDO install -d -m 0755 -o root -g root "$(dirname "$UCLOUD_DIRECT_RUNSC")"
    $SUDO install -m 0755 -o root -g root "$UCLOUD_BUNDLED_DIRECT_RUNSC" "$UCLOUD_DIRECT_RUNSC"
    printf '%s  %s\n' "$UCLOUD_BUNDLED_DIRECT_RUNSC_SHA256" "$UCLOUD_DIRECT_RUNSC" | sha256sum --check --status -
    if [ "$UCLOUD_DIRECT_RUNSC_COMMIT" = __GVISOR_COMMIT__ ]; then
      $SUDO install -d -m 0755 -o root -g root "$(dirname "$UCLOUD_DIRECT_RUNSC")/gvisor-bin"
      for sidecar in __GVISOR_SIDECARS__; do
        $SUDO install -m 0755 -o root -g root \
          "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/gvisor-bin/$sidecar" \
          "$(dirname "$UCLOUD_DIRECT_RUNSC")/gvisor-bin/$sidecar"
        cmp "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/gvisor-bin/$sidecar" \
          "$(dirname "$UCLOUD_DIRECT_RUNSC")/gvisor-bin/$sidecar"
      done
    fi
    if [ -f "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/build-manifest.json" ]; then
      $SUDO install -m 0644 -o root -g root \
        "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/build-manifest.json" \
        "$(dirname "$UCLOUD_DIRECT_RUNSC")/build-manifest.json"
    fi
    "$UCLOUD_DIRECT_RUNSC" --version >/dev/null
    echo "Installing bundle-verified managed-process init"
    $SUDO install -m 0755 -o root -g root "$UCLOUD_BUNDLED_MANAGED_INIT" "$UCLOUD_MANAGED_INIT"
    printf '%s  %s\n' "$UCLOUD_BUNDLED_MANAGED_INIT_SHA256" "$UCLOUD_MANAGED_INIT" | sha256sum --check --status -
    test "$("$UCLOUD_MANAGED_INIT" version)" = managed-primary-v1
    echo "Installing bundle-verified node front door"
    $SUDO install -m 0755 -o root -g root "$UCLOUD_BUNDLED_NODED" __DEFAULT_NODED__
    printf '%s  %s\n' "$UCLOUD_BUNDLED_NODED_SHA256" __DEFAULT_NODED__ | sha256sum --check --status -
    echo "Installing bundle-verified storage-native backend"
    $SUDO install -m 0755 -o root -g root \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND" "$UCLOUD_STORAGE_NATIVE_BACKEND"
    printf '%s  %s\n' \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_SHA256" \
      "$UCLOUD_STORAGE_NATIVE_BACKEND" | sha256sum --check --status -
    $SUDO install -d -m 0755 -o root -g root \
      /usr/share/doc/ucloud-sandboxes/storage-native
    $SUDO install -m 0644 -o root -g root \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_MANIFEST" \
      /usr/share/doc/ucloud-sandboxes/storage-native/build-manifest.json
    $SUDO install -m 0644 -o root -g root \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_LICENSE" \
      /usr/share/doc/ucloud-sandboxes/storage-native/LICENSE
    if [ -n "${UCLOUD_BUNDLED_NYDUSD_SHA256:-}" ]; then
      echo "Installing bundle-verified nydusd"
      $SUDO install -D -m 0755 -o root -g root "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/nydusd/nydusd" __NYDUSD_INSTALL_PATH__
      printf '%s  %s\n' "$UCLOUD_BUNDLED_NYDUSD_SHA256" __NYDUSD_INSTALL_PATH__ | sha256sum --check --status -
      $SUDO install -d -m 0755 -o root -g root /usr/share/doc/ucloud-sandboxes/nydusd
      $SUDO install -m 0644 -o root -g root "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/nydusd/build-manifest.json" \
        "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/nydusd/LICENSE" /usr/share/doc/ucloud-sandboxes/nydusd/
    fi
__NYDUSD_PIN_CHECK__
  fi
  $SUDO install -d -m 0700 -o root -g root \
    "$UCLOUD_STORAGE_NATIVE_ROOT" \
    "$UCLOUD_STORAGE_NATIVE_ROOT/runtime" \
    "$UCLOUD_STORAGE_NATIVE_ROOT/mounts" \
    "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT" \
    "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT/remote-blocks" \
    "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT/resize-blocks"
  UCLOUD_STORAGE_NATIVE_CONFIG_TMP="$($SUDO mktemp "/etc/ucloud-sandboxes/.storage-native-backend.XXXXXX")"
  printf '%s\n' __BACKEND_CFG_JSON__ | $SUDO tee "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP" >/dev/null
  $SUDO chown root:root "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP"
  $SUDO chmod 0600 "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP"
  $SUDO mv -f "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP" "$UCLOUD_STORAGE_NATIVE_BACKEND_CONFIG"
  # AgentEnv's offline resize helper uses the C++ file cache, whose eviction
  # rules are not compatible with the daemon's shared Rust runtime cache.
  # Keep it in an isolated directory even though background download is off.
  UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP="$($SUDO mktemp "/etc/ucloud-sandboxes/.storage-native-resize-backend.XXXXXX")"
  printf '%s\n' __RESIZE_CFG_JSON__ | $SUDO tee "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP" >/dev/null
  $SUDO chown root:root "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP"
  $SUDO chmod 0600 "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP"
  $SUDO mv -f "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP" "$UCLOUD_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG"
  if [ ! -x "$UCLOUD_DIRECT_INIT_BINARY" ]; then
    for direct_init_candidate in \
      /usr/libexec/docker/docker-init \
      /usr/bin/docker-init; do
      if [ -x "$direct_init_candidate" ]; then
        UCLOUD_DIRECT_INIT_BINARY="$direct_init_candidate"
        break
      fi
    done
  fi
  if [ -z "$UCLOUD_DIRECT_INIT_BINARY" ] || [ ! -x "$UCLOUD_DIRECT_INIT_BINARY" ]; then
    echo "Direct runtime requires docker-init" >&2
    exit 1
  fi
fi
log_init_phase "direct-runtime"
detect_routed_mtu() {
  local iface iface_mtu mtu=""
  while IFS= read -r iface; do
    [ -n "$iface" ] || continue
    [ "$iface" != lo ] || continue
    [ -r "/sys/class/net/$iface/mtu" ] || continue
    iface_mtu="$(cat "/sys/class/net/$iface/mtu")"
    if [[ "$iface_mtu" =~ ^[0-9]+$ ]] \
      && [ "$iface_mtu" -ge 576 ] \
      && { [ -z "$mtu" ] || [ "$iface_mtu" -lt "$mtu" ]; }; then
      mtu="$iface_mtu"
    fi
  done < <(
    ip -o route show table main 2>/dev/null \
      | awk '{for (i=1; i<=NF; i++) if ($i=="dev") print $(i+1)}' \
      | sort -u
  )
  if ! [[ "${mtu:-}" =~ ^[0-9]+$ ]] || [ "$mtu" -lt 576 ]; then
    mtu=1420
  fi
  printf '%s\n' "$mtu"
}

if [ "$UCLOUD_NODE_ROLE" = builder ]; then
  if [ "$UCLOUD_DOCKER_MTU" -eq 0 ]; then
    UCLOUD_DOCKER_MTU="$(detect_routed_mtu)"
  fi
  export UCLOUD_DOCKER_DATA_ROOT UCLOUD_DOCKER_QUOTA_IMAGE_GB UCLOUD_DOCKER_MTU UCLOUD_DOCKER_MAX_CONCURRENT_DOWNLOADS UCLOUD_DOCKER_INSECURE_REGISTRIES_JSON UCLOUD_DOCKER_REGISTRY_MIRRORS_JSON
  echo "Configuring Docker daemon with bridge MTU $UCLOUD_DOCKER_MTU"
  $SUDO mkdir -p /etc/docker
  DOCKER_DAEMON_JSON="$(mktemp)"
  python3 - <<'PY' > "$DOCKER_DAEMON_JSON"
import json
import os

config = {
    "data-root": os.environ["UCLOUD_DOCKER_DATA_ROOT"],
    "experimental": True,
    "max-concurrent-downloads": int(os.environ["UCLOUD_DOCKER_MAX_CONCURRENT_DOWNLOADS"]),
    "max-concurrent-uploads": 8,
}
insecure_registries = json.loads(os.environ.get("UCLOUD_DOCKER_INSECURE_REGISTRIES_JSON") or "[]")
if insecure_registries:
    config["insecure-registries"] = insecure_registries
registry_mirrors = json.loads(os.environ.get("UCLOUD_DOCKER_REGISTRY_MIRRORS_JSON") or "[]")
if registry_mirrors:
    config["registry-mirrors"] = registry_mirrors
docker_mtu = int(os.environ.get("UCLOUD_DOCKER_MTU") or "0")
if docker_mtu > 0:
    config["mtu"] = docker_mtu
if int(os.environ["UCLOUD_DOCKER_QUOTA_IMAGE_GB"]) > 0:
    config["storage-driver"] = "overlay2"
    config["features"] = {"containerd-snapshotter": False}
print(json.dumps(config, indent=2))
PY
  if [ ! -f /etc/docker/daemon.json ] || ! cmp -s "$DOCKER_DAEMON_JSON" /etc/docker/daemon.json; then
    $SUDO install -m 0644 "$DOCKER_DAEMON_JSON" /etc/docker/daemon.json
    UCLOUD_DOCKER_RESTART_NEEDED=1
  else
    UCLOUD_DOCKER_RESTART_NEEDED=0
  fi
  rm -f "$DOCKER_DAEMON_JSON"
  if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
    $SUDO systemctl daemon-reload
  fi
  $SUDO systemctl enable containerd.service
  if ! systemctl is-active --quiet containerd.service; then
    if ! $SUDO systemctl restart containerd.service; then
      $SUDO journalctl -u containerd.service -n 80 --no-pager >&2 || true
      exit 1
    fi
  fi
  if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ] \
    || [ "$UCLOUD_DOCKER_RESTART_NEEDED" -eq 1 ]; then
    $SUDO dockerd --validate --config-file /etc/docker/daemon.json
  fi
  $SUDO systemctl enable docker
  if [ "$UCLOUD_DOCKER_RESTART_NEEDED" -eq 1 ] || ! systemctl is-active --quiet docker; then
    if ! $SUDO systemctl restart docker; then
      $SUDO journalctl -u containerd.service -u docker.service -n 80 --no-pager >&2 || true
      exit 1
    fi
  else
    echo "Docker daemon already configured and running"
  fi
  if [ "$UCLOUD_DOCKER_MTU" -gt 0 ] && ip link show docker0 >/dev/null 2>&1; then
    $SUDO ip link set docker0 mtu "$UCLOUD_DOCKER_MTU" || true
  fi
  $SUDO usermod -aG docker "$UCLOUD_SERVICE_USER"
else
  # Standalone sandbox workers execute runsc directly and do not run Docker.
  $SUDO systemctl disable --now docker.service docker.socket containerd.service 2>/dev/null || true
  if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
    $SUDO systemctl daemon-reload
  fi
fi
log_init_phase "docker-daemon"
