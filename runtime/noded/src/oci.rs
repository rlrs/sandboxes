//! The sandbox spec as the gateway sends it and its OCI `config.json`, as
//! sandboxes/sandbox.py (`SandboxSpec.from_dict`, `validate`),
//! guest_identity.py and direct_oci.py (`DirectOciConfigBuilder.build`,
//! `validate_management_helper`) define them. Spec §1.1 and S6 of the phase 1
//! create-pipeline specification.
//!
//! Python reads `annotations`, `process.cwd` and `linux.cgroupsPath` back from
//! the config, so the content must match; its bytes come from
//! `rootfs::json_indent2` in `rootfs::OverlayManager::prepare`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read};
use std::net::Ipv4Addr;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};

use crate::guest;
use crate::image::{ImageConfig, MaterializedRootfs};
use crate::registry::{SandboxSpec, is_env_key};

/// Python `DirectOciConfigError` and the spec's `ValueError`s: a 400.
#[derive(Debug)]
pub enum OciError {
    Config(String),
    Io(io::Error),
}

impl std::fmt::Display for OciError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OciError::Config(message) => f.write_str(message),
            OciError::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for OciError {}

impl From<io::Error> for OciError {
    fn from(error: io::Error) -> Self {
        OciError::Io(error)
    }
}

fn config(message: impl Into<String>) -> OciError {
    OciError::Config(message.into())
}

pub(crate) use crate::registry::python_repr as py_repr;

pub const DEFAULT_DNS_SERVERS: [&str; 2] = ["1.1.1.1", "8.8.8.8"];

/// `ipaddress.IPv4Address(text)`: four decimal octets, no leading zeros.
pub(crate) fn parse_ipv4(text: &str) -> Result<Ipv4Addr, OciError> {
    text.parse::<Ipv4Addr>().map_err(|_| config(format!("Expected 4 octets in {}", py_repr(text))))
}

/// environment_contract.py: only `network-off` and `static-file-management`
/// can be configured; every other named feature is a problem.
fn validate_requirements(spec: &SandboxSpec) -> Result<(), OciError> {
    let mut problems = Vec::new();
    for name in spec.required_features() {
        let (status, reason): (&str, String) = match name.as_str() {
            "linux-kernel" => ("unsupported", "The current backend runs gVisor, not a guest Linux kernel.".into()),
            "system-boot" => ("unsupported", "No booted-system backend is implemented.".into()),
            "framework-network-policy" => ("unsupported", "Framework-aware egress enforcement is not implemented.".into()),
            "posix-acl" => ("unqualified", "Requires placement on a qualified runtime and filesystem; configuration alone does not establish support.".into()),
            "filesystem-xattrs" => ("unqualified", "Support depends on the filesystem and runtime version.".into()),
            "filesystem-locks" => ("unqualified", "Requires placement on a runtime qualified for the requested lock and lifecycle operations.".into()),
            "filesystem-notifications" => ("unqualified", "Notification behavior has not been qualified across lifecycle operations.".into()),
            "nested-containers" => ("unqualified", "Nested container requirements have not been qualified.".into()),
            "network-off" => (
                if spec.network() == "none" { "configured" } else { "unsupported" },
                format!("Selected network mode is {}.", spec.network()),
            ),
            "static-file-management" => (
                if spec.management_helper() == "static" { "configured" } else { "unsupported" },
                "Requires the updated static supervisor artifact on the selected node.".into(),
            ),
            _ => ("unknown", "Unknown feature name.".into()),
        };
        if status != "configured" {
            problems.push(format!("{name} ({status}): {reason}"));
        }
    }
    if problems.is_empty() {
        return Ok(());
    }
    Err(config(format!("environment requirements cannot be satisfied: {}", problems.join("; "))))
}

// ---------------------------------------------------------------------------
// Guest identity (guest_identity.py)

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GuestIdentity {
    pub uid: u32,
    pub gid: u32,
    pub name: String,
    pub home: String,
    pub shell: String,
}

const ACCOUNT_FILE_LIMIT: u64 = 1024 * 1024;

/// Python `str.splitlines()`.
fn split_lines(text: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices().peekable();
    while let Some((index, character)) = chars.next() {
        if matches!(
            character,
            '\n' | '\r' | '\u{0b}' | '\u{0c}' | '\u{1c}' | '\u{1d}' | '\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}'
        ) {
            lines.push(&text[start..index]);
            let mut end = index + character.len_utf8();
            if character == '\r' && chars.peek().is_some_and(|(_, next)| *next == '\n') {
                chars.next();
                end += 1;
            }
            start = end;
        }
    }
    if start < text.len() {
        lines.push(&text[start..]);
    }
    lines
}

/// `_account_file`: `<rootfs>/etc/<name>` without following symlinks, at most
/// 1 MiB, split into `:` fields. A missing file is empty.
fn account_file(rootfs: &Path, name: &str) -> Result<Vec<Vec<String>>, OciError> {
    let unsafe_read = || config("cannot safely read image account database");
    let root = guest::open_directory(rootfs)?;
    let etc = match guest::open_at(&root, "etc", libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_DIRECTORY, 0) {
        Ok(fd) => fd,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        Err(_) => return Err(unsafe_read()),
    };
    let file = match guest::open_at(&etc, name, libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK, 0) {
        Ok(fd) => std::fs::File::from(fd),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        Err(_) => return Err(unsafe_read()),
    };
    if !file.metadata().map_err(|_| unsafe_read())?.is_file() {
        return Err(config("image account database must be a regular file"));
    }
    let mut data = Vec::new();
    (&file).take(ACCOUNT_FILE_LIMIT + 1).read_to_end(&mut data).map_err(|_| unsafe_read())?;
    if data.len() as u64 > ACCOUNT_FILE_LIMIT {
        return Err(config("image account database exceeds 1 MiB"));
    }
    let text = String::from_utf8(data).map_err(|_| unsafe_read())?;
    Ok(split_lines(&text).into_iter().map(|line| line.split(':').map(str::to_string).collect()).collect())
}

fn is_ascii_decimal(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
}

/// `_number`: an OCI uid/gid.
fn number(value: &str) -> Result<u32, OciError> {
    let out_of_range = || config("OCI uid/gid is out of range");
    if value.len() > 10 || !is_ascii_decimal(value) {
        return Err(out_of_range());
    }
    let parsed: u64 = value.parse().map_err(|_| out_of_range())?;
    if parsed > (1u64 << 32) - 2 {
        return Err(out_of_range());
    }
    Ok(parsed as u32)
}

fn group_id(groups: &mut Option<Vec<Vec<String>>>, rootfs: &Path, value: &str) -> Result<u32, OciError> {
    if is_ascii_decimal(value) {
        return number(value);
    }
    if groups.is_none() {
        *groups = Some(account_file(rootfs, "group")?);
    }
    let entry = groups.as_ref().expect("loaded").iter().find(|row| row.len() == 4 && row[0] == value);
    match entry {
        Some(entry) => number(&entry[2]),
        None => Err(config(format!("image group {} is absent from /etc/group", py_repr(value)))),
    }
}

/// `resolve_identity(rootfs, "user[:group]")` from the image's own databases.
pub fn resolve_identity(rootfs: &Path, value: &str) -> Result<GuestIdentity, OciError> {
    let (user, group) = match value.split_once(':') {
        Some((user, group)) => (user, Some(group)),
        None => (value, None),
    };
    if user.is_empty() || group.is_some_and(str::is_empty) {
        return Err(config("image user must be a name or numeric OCI user, optionally with group"));
    }
    let numeric_uid = if is_ascii_decimal(user) { Some(number(user)?) } else { None };
    let accounts = account_file(rootfs, "passwd")?;
    let matched = accounts.iter().find(|row| {
        row.len() == 7
            && match numeric_uid {
                Some(uid) => row[2] == uid.to_string(),
                None => row[0] == user,
            }
    });
    let mut identity = match (matched, numeric_uid) {
        (Some(row), _) => GuestIdentity {
            uid: number(&row[2])?,
            gid: number(&row[3])?,
            name: row[0].clone(),
            home: row[5].clone(),
            shell: row[6].clone(),
        },
        (None, Some(uid)) => GuestIdentity {
            uid,
            gid: uid,
            name: if uid == 0 { "root".into() } else { String::new() },
            home: if uid == 0 { "/root".into() } else { String::new() },
            shell: String::new(),
        },
        (None, None) => {
            return Err(config(format!(
                "image user {} is absent from /etc/passwd; specify a numeric OCI user",
                py_repr(user)
            )));
        }
    };
    if let Some(group) = group {
        identity.gid = group_id(&mut None, rootfs, group)?;
    }
    Ok(identity)
}

/// `resolve_groups`: explicit supplementary groups, deduplicated in order.
pub fn resolve_groups(rootfs: &Path, values: &[String]) -> Result<Vec<u32>, OciError> {
    let mut groups = None;
    let mut result = Vec::new();
    for value in values {
        let gid = group_id(&mut groups, rootfs, value)?;
        if !result.contains(&gid) {
            result.push(gid);
        }
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// The OCI config (direct_oci.py)

const LINUX_CAPABILITIES: [&str; 41] = [
    "AUDIT_CONTROL",
    "AUDIT_READ",
    "AUDIT_WRITE",
    "BLOCK_SUSPEND",
    "BPF",
    "CHECKPOINT_RESTORE",
    "CHOWN",
    "DAC_OVERRIDE",
    "DAC_READ_SEARCH",
    "FOWNER",
    "FSETID",
    "IPC_LOCK",
    "IPC_OWNER",
    "KILL",
    "LEASE",
    "LINUX_IMMUTABLE",
    "MAC_ADMIN",
    "MAC_OVERRIDE",
    "MKNOD",
    "NET_ADMIN",
    "NET_BIND_SERVICE",
    "NET_BROADCAST",
    "NET_RAW",
    "PERFMON",
    "SETFCAP",
    "SETGID",
    "SETPCAP",
    "SETUID",
    "SYSLOG",
    "SYS_ADMIN",
    "SYS_BOOT",
    "SYS_CHROOT",
    "SYS_MODULE",
    "SYS_NICE",
    "SYS_PACCT",
    "SYS_PTRACE",
    "SYS_RAWIO",
    "SYS_RESOURCE",
    "SYS_TIME",
    "SYS_TTY_CONFIG",
    "WAKE_ALARM",
];

const DEFAULT_CAPABILITIES: [&str; 14] = [
    "AUDIT_WRITE",
    "CHOWN",
    "DAC_OVERRIDE",
    "FOWNER",
    "FSETID",
    "KILL",
    "MKNOD",
    "NET_BIND_SERVICE",
    "NET_RAW",
    "SETFCAP",
    "SETGID",
    "SETPCAP",
    "SETUID",
    "SYS_CHROOT",
];

const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
pub const MEMORY_DIRECTORY_ANNOTATION: &str = "dev.gvisor.internal.application-memory-directory";

/// The managed supervisor's state directory in the guest (its `--state-dir`).
pub const MANAGED_STATE_DESTINATION: &str = "/.ucloud-managed";
/// The same directory's name below the bundle's rootfs on the host: the bind
/// mount's source (docs/architecture.md).
pub const MANAGED_STATE_NAME: &str = ".ucloud-managed";
const MANAGED_STATE_OPTIONS: [&str; 5] = ["rbind", "rw", "nosuid", "nodev", "noexec"];

/// `<bundle>/rootfs/.ucloud-managed`, the host side of the managed state mount.
pub fn managed_state_source(bundle: &Path) -> PathBuf {
    bundle.join("rootfs").join(MANAGED_STATE_NAME)
}

/// The bind mount that lets the host read the supervisor's state and logs
/// without entering the guest: guest writes land in the sandbox's own overlay.
pub fn managed_state_mount(bundle: &Path) -> Result<Value, OciError> {
    let source = managed_state_source(bundle);
    let source = source
        .to_str()
        .filter(|source| bundle.is_absolute() && !source.contains('\0'))
        .ok_or_else(|| config("managed-process state mount needs an absolute bundle"))?;
    Ok(json!({"destination": MANAGED_STATE_DESTINATION, "options": MANAGED_STATE_OPTIONS, "source": source, "type": "bind"}))
}

/// The `--network` mode of the node: `none` or `sandbox`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkMode {
    None,
    Sandbox,
}

/// `(?:CAP_)?([A-Z0-9_]+)` over the upper-cased name, a known capability.
fn capability(raw: &str) -> Result<String, OciError> {
    let upper = raw.to_uppercase();
    let valid = |name: &str| !name.is_empty() && name.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    let name = match upper.strip_prefix("CAP_") {
        Some(rest) if valid(rest) => rest,
        _ if valid(&upper) => upper.as_str(),
        _ => return Err(config(format!("unsupported Linux capability: {raw}"))),
    };
    if !LINUX_CAPABILITIES.contains(&name) {
        return Err(config(format!("unsupported Linux capability: {raw}")));
    }
    Ok(format!("CAP_{name}"))
}

fn capabilities(spec: &SandboxSpec) -> Result<BTreeSet<String>, OciError> {
    let mut set: BTreeSet<String> = DEFAULT_CAPABILITIES.iter().map(|name| format!("CAP_{name}")).collect();
    for raw in spec.cap_drop() {
        if raw.to_uppercase() == "ALL" {
            set.clear();
            continue;
        }
        set.remove(&capability(raw)?);
    }
    for raw in spec.cap_add() {
        if raw.to_uppercase() == "ALL" {
            set.extend(LINUX_CAPABILITIES.iter().map(|name| format!("CAP_{name}")));
            continue;
        }
        set.insert(capability(raw)?);
    }
    Ok(set)
}

/// `_validate_init_stat`: a root-owned, executable regular file nobody else may write.
pub fn validate_init_metadata(meta: &std::fs::Metadata) -> Result<(), OciError> {
    let mode = meta.permissions().mode();
    if !meta.is_file() || meta.uid() != 0 || mode & 0o111 == 0 || mode & 0o022 != 0 {
        return Err(config("direct-runtime init binary must be root-owned, executable, and immutable"));
    }
    Ok(())
}

/// `_validate_init_binary`: the trusted node artifact, never a symlink.
pub fn validate_init_binary(path: &Path) -> Result<(), OciError> {
    let meta = std::fs::metadata(path).map_err(|_| config("direct-runtime init binary is unavailable"))?;
    if std::fs::symlink_metadata(path).map(|link| link.file_type().is_symlink()).unwrap_or(false) {
        return Err(config("direct-runtime init binary must be root-owned, executable, and immutable"));
    }
    validate_init_metadata(&meta)
}

fn process_args(spec: &SandboxSpec, image: &ImageConfig) -> Result<Vec<String>, OciError> {
    let command = if spec.command().is_empty() { image.command.as_slice() } else { spec.command() };
    let args: Vec<String> = image.entrypoint.iter().chain(command.iter()).cloned().collect();
    if args.first().is_none_or(String::is_empty) {
        return Err(config("sandbox image and request do not define an initial process"));
    }
    if args.iter().any(|item| item.contains('\0')) {
        return Err(config("sandbox process arguments contain NUL"));
    }
    Ok(args)
}

fn image_environment(spec: &SandboxSpec, image: &ImageConfig) -> Result<BTreeMap<String, String>, OciError> {
    let mut environment = BTreeMap::new();
    for item in &image.env {
        let Some((key, value)) = item.split_once('=') else {
            return Err(config("Docker image contains an invalid environment"));
        };
        if !is_env_key(key) || value.contains('\0') {
            return Err(config("Docker image contains an invalid environment"));
        }
        environment.insert(key.to_string(), value.to_string());
    }
    environment.extend(spec.env().iter().map(|(key, value)| (key.clone(), value.clone())));
    Ok(environment)
}

/// `_working_directory`: the OCI cwd (empty strings fall through, as in Python).
pub fn working_directory(spec: &SandboxSpec, image: &ImageConfig) -> Result<String, OciError> {
    let directory = spec
        .working_dir()
        .filter(|directory| !directory.is_empty())
        .or(Some(image.working_dir.as_str()).filter(|directory| !directory.is_empty()))
        .unwrap_or(if spec.profile() == "linux_session" { spec.workspace_path() } else { "/" });
    if !directory.starts_with('/') || directory.contains('\0') {
        return Err(config("sandbox working directory must be absolute"));
    }
    Ok(directory.to_string())
}

fn linux_host_environment(spec: &SandboxSpec) -> BTreeMap<String, String> {
    let flag = |value: bool| if value { "1" } else { "0" }.to_string();
    let mut values = BTreeMap::from([
        ("UCLOUD_SANDBOX_ENABLE_CRON".to_string(), flag(spec.enable_cron())),
        ("UCLOUD_SANDBOX_ENABLE_SSHD".to_string(), flag(spec.enable_sshd() || spec.ssh_enabled())),
        ("UCLOUD_SANDBOX_KEEP_ALIVE".to_string(), flag(spec.keep_alive())),
        ("UCLOUD_SANDBOX_LINUX_HOST_PATHS".to_string(), spec.writable_paths().join(":")),
        ("UCLOUD_SANDBOX_PROFILE".to_string(), spec.profile().to_string()),
        ("UCLOUD_SANDBOX_SSH_PORT".to_string(), spec.ssh_container_port().to_string()),
        ("UCLOUD_SANDBOX_SSH_USER".to_string(), spec.ssh_user().to_string()),
    ]);
    if !spec.ssh_authorized_keys().is_empty() {
        values.insert("UCLOUD_SANDBOX_SSH_AUTHORIZED_KEYS".into(), spec.ssh_authorized_keys().join("\n"));
    }
    values
}

fn mebibytes(value: i64, name: &str) -> Result<i64, OciError> {
    value.checked_mul(1024 * 1024).ok_or_else(|| config(format!("{name} is out of range")))
}

fn mounts(spec: &SandboxSpec) -> Result<Vec<Value>, OciError> {
    let mount = |destination: &str, options: Vec<String>, source: &str, kind: &str| {
        json!({"destination": destination, "options": options, "source": source, "type": kind})
    };
    let strings = |items: &[&str]| items.iter().map(|item| item.to_string()).collect::<Vec<_>>();
    let shm_kib = spec.shm_mb().checked_mul(1024).ok_or_else(|| config("shm_mb is out of range"))?;
    let mut mounts = vec![
        mount("/proc", strings(&["nosuid", "noexec", "nodev"]), "proc", "proc"),
        mount("/dev", strings(&["nosuid", "strictatime", "mode=755", "size=65536k"]), "tmpfs", "tmpfs"),
        mount(
            "/dev/pts",
            strings(&["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620", "gid=5"]),
            "devpts",
            "devpts",
        ),
        mount(
            "/dev/shm",
            [strings(&["nosuid", "noexec", "nodev", "mode=1777"]), vec![format!("size={shm_kib}k")]].concat(),
            "shm",
            "tmpfs",
        ),
        mount("/dev/mqueue", strings(&["nosuid", "noexec", "nodev"]), "mqueue", "mqueue"),
        mount("/sys", strings(&["nosuid", "noexec", "nodev", "ro"]), "sysfs", "sysfs"),
        mount(
            "/tmp",
            [strings(&["nosuid", "nodev", "mode=1777"]), vec![format!("size={}", mebibytes(spec.tmpfs_mb(), "tmpfs_mb")?)]]
                .concat(),
            "tmpfs",
            "tmpfs",
        ),
        mount(
            "/run",
            [strings(&["nosuid", "nodev", "mode=755"]), vec![format!("size={}", mebibytes(spec.run_tmpfs_mb(), "run_tmpfs_mb")?)]]
                .concat(),
            "tmpfs",
            "tmpfs",
        ),
    ];
    if spec.workspace_is_tmpfs() {
        let disk_mb = spec.disk_mb().ok_or_else(|| config("direct sandboxes require explicit memory_mb and disk_mb limits"))?;
        mounts.push(mount(
            spec.workspace_path(),
            [strings(&["nosuid", "nodev", "mode=1777"]), vec![format!("size={}", mebibytes(disk_mb, "disk_mb")?)]].concat(),
            "tmpfs",
            "tmpfs",
        ));
    }
    Ok(mounts)
}

/// `DirectOciConfigBuilder`: translate the sandbox contract into a deterministic OCI config.
#[derive(Debug, Clone)]
pub struct OciBuilder {
    pub init_binary: Option<PathBuf>,
    pub managed_init_binary: Option<PathBuf>,
    pub network_mode: NetworkMode,
}

impl OciBuilder {
    pub fn new(init_binary: Option<PathBuf>, managed_init_binary: Option<PathBuf>, network_mode: NetworkMode) -> Result<Self, OciError> {
        if init_binary.as_ref().is_some_and(|path| !path.is_absolute()) {
            return Err(config("direct runtime init binary must be absolute"));
        }
        if managed_init_binary.as_ref().is_some_and(|path| !path.is_absolute()) {
            return Err(config("managed-process init binary must be absolute"));
        }
        Ok(OciBuilder { init_binary, managed_init_binary, network_mode })
    }

    /// `build(spec, image, network_namespace_path)`. Validates the spec as
    /// Python does. Deviation: the static file helper's `files ready` probe is
    /// not rerun here; run `validate_management_helper` once before (S2.1,
    /// where Python runs it too). The binary's ownership checks still run.
    ///
    /// `bundle` is the bundle the config is for: a managed-process sandbox
    /// gets its state mount from it, last in `mounts`. `None` builds the
    /// bundle-independent part only (the cross-language goldens).
    pub fn build(
        &self,
        spec: &SandboxSpec,
        image: &MaterializedRootfs,
        network_namespace_path: Option<&Path>,
        bundle: Option<&Path>,
    ) -> Result<Value, OciError> {
        self.build_with_dedicated(spec, image, network_namespace_path, bundle, None)
    }

    pub fn build_with_dedicated(
        &self,
        spec: &SandboxSpec,
        image: &MaterializedRootfs,
        network_namespace_path: Option<&Path>,
        bundle: Option<&Path>,
        dedicated_cpus: Option<&[u32]>,
    ) -> Result<Value, OciError> {
        spec.validate().map_err(config)?;
        validate_requirements(spec)?;
        let (Some(memory_mb), Some(_)) = (spec.memory_mb(), spec.disk_mb()) else {
            return Err(config("direct sandboxes require explicit memory_mb and disk_mb limits"));
        };
        self.validate_management_helper_binary(spec)?;
        if spec.ssh_enabled() {
            return Err(config("direct runtime SSH requires node network integration"));
        }
        let image_config = &image.image_config;
        let user = spec
            .security_user()
            .or(Some(image_config.user.as_str()).filter(|user| !user.is_empty()))
            .unwrap_or("0");
        let identity = resolve_identity(&image.rootfs, user)?;
        let supplementary_gids = resolve_groups(&image.rootfs, spec.supplementary_groups())?;
        let linux_profile = spec.profile() == "linux_host" || spec.profile() == "linux_session";
        let mut args = if spec.managed_process() || linux_profile { vec![] } else { process_args(spec, image_config)? };
        let mut environment = image_environment(spec, image_config)?;
        let absolute_home = identity.home.starts_with('/');
        environment.entry("PATH".into()).or_insert_with(|| DEFAULT_PATH.into());
        if absolute_home {
            environment.entry("HOME".into()).or_insert_with(|| identity.home.clone());
        } else if spec.profile() == "linux_session" {
            environment.entry("HOME".into()).or_insert_with(|| spec.workspace_path().to_string());
        }
        if !identity.name.is_empty() {
            environment.entry("USER".into()).or_insert_with(|| identity.name.clone());
            environment.entry("LOGNAME".into()).or_insert_with(|| identity.name.clone());
        }
        if identity.shell.starts_with('/') {
            environment.entry("SHELL".into()).or_insert_with(|| identity.shell.clone());
        }
        if spec.profile() == "linux_session" {
            let home = spec.env().get("HOME").cloned().unwrap_or_else(|| {
                if absolute_home { identity.home.clone() } else { spec.workspace_path().to_string() }
            });
            environment.insert("HOME".into(), home);
        }
        if linux_profile {
            args = ["/bin/sh", "-c", LINUX_HOST_ENTRYPOINT_SCRIPT, "ucloud-linux-host"]
                .iter()
                .map(|item| item.to_string())
                .chain(spec.command().iter().cloned())
                .collect();
            environment.extend(linux_host_environment(spec));
        }
        let mut mounts = mounts(spec)?;
        let (mut managed_uid, mut managed_gid) = (0, 0);
        if spec.managed_process() {
            let binary = self
                .managed_init_binary
                .as_ref()
                .ok_or_else(|| config("managed_process requires a configured managed-process init binary"))?;
            validate_init_binary(binary)?;
            (managed_uid, managed_gid) = (identity.uid, identity.gid);
            args = ["/.ucloud-job-init", "supervise", "--state-dir", MANAGED_STATE_DESTINATION]
                .iter()
                .map(|item| item.to_string())
                .collect();
            let bundle = bundle.ok_or_else(|| config("managed_process requires the sandbox bundle for its state mount"))?;
            mounts.push(managed_state_mount(bundle)?);
        } else if spec.security_init() {
            let binary =
                self.init_binary.as_ref().ok_or_else(|| config("security.init requires a configured direct-runtime init binary"))?;
            validate_init_binary(binary)?;
            args.splice(0..0, ["/.ucloud-init".to_string(), "--".to_string()]);
        }
        let (uid, gid) = if spec.managed_process() { (0, 0) } else { (identity.uid, identity.gid) };
        let mut capabilities = capabilities(spec)?;
        if spec.managed_process() {
            capabilities.extend(["CAP_SETUID".to_string(), "CAP_SETGID".to_string()]);
        }
        let memory_bytes = mebibytes(memory_mb, "memory_mb")?;
        let mut resources = if let Some(cpus) = dedicated_cpus {
            // Dedicated sandbox: pin exclusive whole physical cores via cpuset.cpus
            // without CFS cpu.max throttling, and disable swap (swap == limit).
            let cpuset = crate::dedicated::format_cpuset(cpus);
            json!({
                "memory": {
                    "limit": memory_bytes,
                    "reservation": memory_bytes,
                    "swap": memory_bytes,
                },
                "cpu": {
                    "cpus": cpuset,
                },
            })
        } else {
            let swap = memory_bytes.checked_mul(2).ok_or_else(|| config("memory_mb is out of range"))?;
            let mut res = json!({"memory": {"limit": memory_bytes, "swap": swap}});
            if let Some(cpus) = spec.cpus() {
                // Python's round() is round-half-to-even.
                let quota = (cpus * 100_000.0).round_ties_even().max(1.0);
                if !quota.is_finite() || quota > i64::MAX as f64 {
                    return Err(config("cpus is out of range"));
                }
                res["cpu"] = json!({"period": 100_000, "quota": quota as i64});
            }
            res
        };
        if let Some(limit) = spec.pids_limit() {
            resources["pids"] = json!({"limit": limit});
        }
        let cwd = working_directory(spec, image_config)?;
        let mut annotations = BTreeMap::from([
            ("dev.ucloud-sandboxes.image-id".to_string(), image.image_id.clone()),
            ("dev.ucloud-sandboxes.profile".to_string(), spec.profile().to_string()),
            ("dev.ucloud-sandboxes.sandbox-id".to_string(), spec.id().to_string()),
        ]);
        if let Some(cpus) = dedicated_cpus {
            annotations.insert("dev.ucloud-sandboxes.resource-class".to_string(), "dedicated".to_string());
            annotations.insert(
                "dev.ucloud-sandboxes.dedicated-cpus".to_string(),
                crate::dedicated::format_cpuset(cpus),
            );
        }
        if spec.management_helper() == "static" {
            annotations.insert("dev.ucloud-sandboxes.file-helper".into(), "v1".into());
        }
        if spec.managed_process() {
            annotations.insert("dev.ucloud-sandboxes.managed-process".into(), "v1".into());
            annotations.insert("dev.ucloud-sandboxes.managed-process.uid".into(), managed_uid.to_string());
            annotations.insert("dev.ucloud-sandboxes.managed-process.gid".into(), managed_gid.to_string());
            annotations.insert("dev.ucloud-sandboxes.managed-process.cwd".into(), cwd.clone());
        }
        for (key, value) in spec.labels() {
            annotations.insert(format!("dev.ucloud-sandboxes.label.{key}"), value.clone());
        }
        let network = match self.network_mode {
            NetworkMode::Sandbox => {
                if spec.network() == "none" {
                    return Err(config("network=none sandbox cannot use the node sandbox network mode"));
                }
                let path = network_namespace_path
                    .filter(|path| path.is_absolute())
                    .and_then(Path::to_str)
                    .filter(|path| !path.contains('\0'))
                    .ok_or_else(|| config("sandbox networking requires an absolute network namespace path"))?;
                json!({"type": "network", "path": path})
            }
            NetworkMode::None => {
                if network_namespace_path.is_some() {
                    return Err(config("network namespace path requires sandbox networking"));
                }
                json!({"type": "network"})
            }
        };
        let mut user = json!({"gid": gid, "uid": uid});
        if !supplementary_gids.is_empty() {
            user["additionalGids"] = json!(supplementary_gids);
        }
        let capability_list: Vec<&String> = capabilities.iter().collect();
        Ok(json!({
            "annotations": annotations,
            "hostname": spec.id(),
            "linux": {
                "maskedPaths": [
                    "/proc/acpi", "/proc/asound", "/proc/kcore", "/proc/keys", "/proc/latency_stats",
                    "/proc/timer_list", "/proc/timer_stats", "/proc/sched_debug", "/sys/firmware",
                ],
                "namespaces": [{"type": "pid"}, network, {"type": "ipc"}, {"type": "uts"}, {"type": "mount"}],
                "readonlyPaths": ["/proc/bus", "/proc/fs", "/proc/irq", "/proc/sys", "/proc/sysrq-trigger"],
                "resources": resources,
            },
            "mounts": mounts,
            "ociVersion": "1.0.2",
            "process": {
                "args": args,
                "capabilities": {
                    "bounding": capability_list,
                    "effective": capability_list,
                    "inheritable": capability_list,
                    "permitted": capability_list,
                },
                "cwd": cwd,
                "env": environment.iter().map(|(key, value)| format!("{key}={value}")).collect::<Vec<_>>(),
                "noNewPrivileges": spec.no_new_privileges(),
                "rlimits": [{"hard": 1_048_576, "soft": 1_048_576, "type": "RLIMIT_NOFILE"}],
                "terminal": false,
                "user": user,
            },
            "root": {"path": "rootfs", "readonly": spec.read_only_rootfs()},
        }))
    }

    fn validate_management_helper_binary(&self, spec: &SandboxSpec) -> Result<Option<PathBuf>, OciError> {
        if spec.management_helper() != "static" {
            return Ok(None);
        }
        let binary = self
            .managed_init_binary
            .as_ref()
            .ok_or_else(|| config("static file management requires an updated managed-process binary"))?;
        validate_init_binary(binary)?;
        Ok(Some(binary.clone()))
    }

    /// `validate_management_helper`: for the static helper, the trusted
    /// managed init must pass its checks and answer `files ready` with exit 0
    /// within 5 s (stdin, stdout and stderr on /dev/null).
    pub async fn validate_management_helper(&self, spec: &SandboxSpec) -> Result<(), OciError> {
        let Some(binary) = self.validate_management_helper_binary(spec)? else { return Ok(()) };
        let probe_failed = || config("static file helper protocol probe failed");
        let mut child = tokio::process::Command::new(&binary)
            .args(["files", "ready"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| probe_failed())?;
        let status = match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
            Ok(status) => status.map_err(|_| probe_failed())?,
            Err(_) => {
                let _ = child.kill().await;
                return Err(probe_failed());
            }
        };
        if !status.success() {
            return Err(config("configured binary does not support static file management"));
        }
        Ok(())
    }
}

/// sandbox.py `linux_host_entrypoint_script()`, verbatim.
pub const LINUX_HOST_ENTRYPOINT_SCRIPT: &str = r#"set -eu

prepare_paths() {
  old_ifs="$IFS"
  IFS=:
  set -f
  for path in ${UCLOUD_SANDBOX_LINUX_HOST_PATHS:-}; do
    [ -n "$path" ] || continue
    if [ ! -d "$path" ]; then
      mkdir -p -- "$path" || { echo "cannot prepare sandbox directory: $path" >&2; exit 1; }
    fi
  done
  set +f
  IFS="$old_ifs"
}

start_cron() {
  [ "${UCLOUD_SANDBOX_ENABLE_CRON:-0}" = "1" ] || return 0
  if command -v cron >/dev/null 2>&1; then
    cron
  elif command -v crond >/dev/null 2>&1; then
    crond
  else
    echo "cron was requested but neither cron nor crond is installed" >&2
    exit 1
  fi
}

start_sshd() {
  [ "${UCLOUD_SANDBOX_ENABLE_SSHD:-0}" = "1" ] || return 0
  user="${UCLOUD_SANDBOX_SSH_USER:-root}"
  home_dir="$(getent passwd "$user" | awk -F: '{print $6}')"
  [ -n "$home_dir" ] || { echo "SSH user has no home: $user" >&2; exit 1; }
  mkdir -p "$home_dir/.ssh" /run/sshd
  if [ -n "${UCLOUD_SANDBOX_SSH_AUTHORIZED_KEYS:-}" ]; then
    printf '%s\n' "$UCLOUD_SANDBOX_SSH_AUTHORIZED_KEYS" > "$home_dir/.ssh/authorized_keys"
    chmod 700 "$home_dir/.ssh"
    chmod 600 "$home_dir/.ssh/authorized_keys"
    chown "$user" "$home_dir/.ssh" "$home_dir/.ssh/authorized_keys"
  fi
  ssh-keygen -A
  if command -v sshd >/dev/null 2>&1; then
    sshd_path="$(command -v sshd)"
  elif [ -x /usr/sbin/sshd ]; then
    sshd_path=/usr/sbin/sshd
  else
    echo "sshd was requested but is not installed" >&2
    exit 1
  fi
  "$sshd_path" -t
  "$sshd_path" -p "${UCLOUD_SANDBOX_SSH_PORT:-22}"
}

prepare_paths
start_cron
start_sshd

if [ "$#" -gt 0 ]; then
  exec "$@"
fi

[ "${UCLOUD_SANDBOX_KEEP_ALIVE:-1}" = "1" ] || exit 0
trap 'exit 0' INT TERM
while :; do
  sleep 3600 &
  wait "$!" || true
done
"#;
