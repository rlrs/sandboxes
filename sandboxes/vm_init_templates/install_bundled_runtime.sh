install_bundled_runtime() {
  local package_dir="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/debs"
  local package_file package_name install_status offline_apt_root
  local policy_rc_d_created=0
  local -a local_packages=()
  local -a missing_local_packages=()
  local -a portable_packages=()
  shopt -s nullglob
  local package_files=("$package_dir"/*.deb)
  shopt -u nullglob
  for package_file in "${package_files[@]}"; do
    package_name="$(dpkg-deb -f "$package_file" Package)"
    case "$package_name" in
      docker-ce|docker-ce-cli|containerd.io|docker-buildx-plugin|runsc)
        portable_packages+=("$package_file")
        ;;
      *)
        local_packages+=("$package_file")
        ;;
    esac
  done
  # The verified bundle contains a complete offline dependency closure, but
  # explicitly giving every .deb to APT also upgrades host packages that are
  # already usable. On fresh UCloud images that needlessly regenerates the
  # initramfs and dominates node bootstrap. Ask APT to install only packages
  # absent from the base image; it still validates the installed dependency
  # versions and fails closed because the configured sources are empty.
  for package_file in "${local_packages[@]}"; do
    package_name="$(dpkg-deb -f "$package_file" Package)"
    if [ "$(dpkg-query -W -f='${db:Status-Abbrev}' "$package_name" 2>/dev/null || true)" = "ii " ]; then
      # An older base image can carry a library that a newly bundled package
      # needs at the bundled version (eject 2.2 -> libmount1 2.2). Supply
      # newer bundled versions of installed packages; never downgrade.
      installed_version="$(dpkg-query -W -f='${Version}' "$package_name")"
      bundled_version="$(dpkg-deb -f "$package_file" Version)"
      if ! dpkg --compare-versions "$bundled_version" gt "$installed_version"; then
        continue
      fi
    fi
    missing_local_packages+=("$package_file")
  done
  install_status=0
  if [ "${#missing_local_packages[@]}" -gt 0 ]; then
    # APT 3 on Ubuntu 26.04 rejects even explicitly supplied local .deb files
    # when --no-download is set. Give APT an empty source configuration
    # instead: dependencies may be satisfied only by the verified bundle or
    # packages already installed on the image, with no network fallback.
    offline_apt_root="$(mktemp -d)"
    : > "$offline_apt_root/sources.list"
    mkdir -p "$offline_apt_root/sources.list.d"
    # Docker and containerd are configured and started once below. Prevent
    # support-package scripts from starting services with vendor defaults.
    if [ ! -e /usr/sbin/policy-rc.d ]; then
      printf '#!/bin/sh\nexit 101\n' | $SUDO tee /usr/sbin/policy-rc.d >/dev/null
      $SUDO chmod 0755 /usr/sbin/policy-rc.d
      policy_rc_d_created=1
    fi
    # A newly reachable VM may still carry packages unpacked by cloud-init.
    # Finish that transaction before APT evaluates our complete offline set.
    # This is idempotent when the base image is already clean.
    if $SUDO dpkg --configure --pending; then
      if $SUDO apt-get install --no-install-recommends -y \
        -o DPkg::Lock::Timeout=60 -o Dpkg::Use-Pty=0 \
        -o Dir::Etc::sourcelist="$offline_apt_root/sources.list" \
        -o Dir::Etc::sourceparts="$offline_apt_root/sources.list.d" \
        -o APT::Get::List-Cleanup=0 "${missing_local_packages[@]}"; then
        install_status=0
      else
        install_status=$?
      fi
    else
      install_status=$?
    fi
    rm -rf "$offline_apt_root"
  fi
  if [ "$policy_rc_d_created" -eq 1 ]; then
    $SUDO rm -f /usr/sbin/policy-rc.d
  fi
  if [ "$install_status" -ne 0 ]; then
    return "$install_status"
  fi
  # Runtime packages contain self-contained binaries and systemd units. Install
  # their verified payloads exactly; the host package database is not runtime
  # authority. Ubuntu uses merged-/usr directory symlinks such as
  # /lib -> usr/lib. GNU tar otherwise replaces those symlinks when a package
  # contains a compatibility ./lib directory header, leaving kernel modules
  # and boot services split across two trees after the next reboot.
  for package_file in "${portable_packages[@]}"; do
    if ! dpkg-deb --fsys-tarfile "$package_file" \
      | $SUDO tar --extract --keep-directory-symlink --file=- --directory=/; then
      return 1
    fi
  done
  # Keep a canonical /usr copy even when containerd.io ships this unit through
  # the compatibility /lib path.
  if [ -f /lib/systemd/system/containerd.service ] \
    && [ ! /lib/systemd/system/containerd.service \
      -ef /usr/lib/systemd/system/containerd.service ]; then
    $SUDO install -m 0644 /lib/systemd/system/containerd.service \
      /usr/lib/systemd/system/containerd.service
  fi
  if ! getent group docker >/dev/null 2>&1; then
    $SUDO groupadd --system docker
  fi
  return 0
}

if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
  echo "Installing Docker, gVisor, and host support from the verified bundle"
  install_bundled_runtime
else
  echo "Docker, gVisor, and host support are already snapshot-baked"
fi
command -v docker >/dev/null 2>&1
log_init_phase "runtime-bundle"
