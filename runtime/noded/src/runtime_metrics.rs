//! Host runtime metrics sampling (`sandboxes/runtime_metrics.py` &
//! `sandboxes/resource_evidence.py`) for standalone `ucloud-noded` heartbeats.

use std::ffi::CString;
use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use serde_json::{Map, Value, json};

use crate::images_front::PullMetrics;
use crate::sandbox_record::{format_utc_timestamp, now_utc_ns};

#[derive(Default)]
pub struct CpuDeltaSampler {
    previous: Mutex<Option<(u64, u64)>>,
}

impl CpuDeltaSampler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sample aggregate CPU usage percentage from `/proc/stat`. Returns `None`
    /// on the first call until a second sample establishes an interval.
    pub fn sample(&self, proc_root: &Path) -> Option<f64> {
        let current = read_proc_stat_cpu(proc_root)?;
        let mut guard = self.previous.lock().expect("not poisoned");
        let prev = guard.replace(current);
        let (prev_total, prev_idle) = prev?;
        let d_total = current.0.saturating_sub(prev_total);
        let d_idle = current.1.saturating_sub(prev_idle);
        if d_total == 0 {
            return None;
        }
        let busy = d_total.saturating_sub(d_idle) as f64;
        Some(((busy / d_total as f64) * 100.0).clamp(0.0, 100.0))
    }
}

/// Returns `(total_jiffies, idle_jiffies)` from `/proc/stat`'s first `cpu ` line.
pub fn read_proc_stat_cpu(proc_root: &Path) -> Option<(u64, u64)> {
    let text = std::fs::read_to_string(proc_root.join("stat")).ok()?;
    let line = text.lines().find(|l| l.starts_with("cpu "))?;
    let fields: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|part| part.parse().ok())
        .collect();
    if fields.len() < 4 {
        return None;
    }
    let total: u64 = fields.iter().sum();
    let idle = fields[3].saturating_add(fields.get(4).copied().unwrap_or(0));
    Some((total, idle))
}

/// Parse `/proc/meminfo` fields into KiB.
pub fn read_proc_meminfo(proc_root: &Path) -> Map<String, Value> {
    let mut out = Map::new();
    let Ok(text) = std::fs::read_to_string(proc_root.join("meminfo")) else {
        return out;
    };
    for line in text.lines() {
        let Some((key, rest)) = line.split_once(':') else { continue };
        let Some(num) = rest.split_whitespace().next().and_then(|n| n.parse::<u64>().ok()) else {
            continue;
        };
        out.insert(key.trim().to_string(), json!(num));
    }
    out
}

/// Parse `/proc/pressure/{memory,io}` `some` / `full` `avg10` percentages.
pub fn read_proc_pressure(proc_root: &Path, resource: &str) -> (Option<f64>, Option<f64>) {
    let Ok(text) = std::fs::read_to_string(proc_root.join("pressure").join(resource)) else {
        return (None, None);
    };
    let mut some = None;
    let mut full = None;
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let kind = parts.next().unwrap_or("");
        let avg10 = parts
            .find_map(|tok| tok.strip_prefix("avg10="))
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite());
        match kind {
            "some" => some = avg10,
            "full" => full = avg10,
            _ => {}
        }
    }
    (some, full)
}

/// Parse `/proc/loadavg` (1m, 5m, 15m).
pub fn read_loadavg(proc_root: &Path) -> (Option<f64>, Option<f64>, Option<f64>) {
    let Ok(text) = std::fs::read_to_string(proc_root.join("loadavg")) else {
        return (None, None, None);
    };
    let mut parts = text.split_whitespace().filter_map(|p| p.parse::<f64>().ok().filter(|v| v.is_finite()));
    (parts.next(), parts.next(), parts.next())
}

/// Fixed CPU-bound micro-check timed once per process (`runtime_metrics.cpu_check_ms`).
pub fn cpu_check_ms() -> u64 {
    static CACHED: OnceLock<u64> = OnceLock::new();
    *CACHED.get_or_init(|| {
        let mut best_ms = f64::INFINITY;
        for _ in 0..5 {
            let started = Instant::now();
            let mut total: u64 = 0;
            for v in 0..1_000_000u64 {
                total = total.wrapping_add(std::hint::black_box(v).wrapping_mul(v));
            }
            let _ = std::hint::black_box(total);
            best_ms = best_ms.min(started.elapsed().as_secs_f64() * 1000.0);
        }
        (best_ms.round() as u64).max(1)
    })
}

/// Sample physical disk `(total_mb, free_mb)` via `statvfs`.
pub fn physical_disk_usage_mb(path: &Path) -> (u64, u64) {
    let Ok(cpath) = CString::new(path.as_os_str().as_bytes()) else {
        return (0, 0);
    };
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is a valid NUL-terminated path and `stat` is writable.
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut stat) } != 0 {
        return (0, 0);
    }
    let frsize = stat.f_frsize as u64;
    let mib = 1024 * 1024;
    let total = (stat.f_blocks as u64).saturating_mul(frsize) / mib;
    let free = (stat.f_bavail as u64).saturating_mul(frsize) / mib;
    (total, free)
}

/// Sample configured RAM backing mount (`resource_evidence.sample_memory_backing`).
pub fn sample_memory_backing(root: Option<&Path>, proc_root: &Path) -> Option<Value> {
    let root = root?;
    let unknown = || json!({"total_bytes": null, "available_bytes": null, "identity": null});
    if !root.is_absolute() {
        return Some(unknown());
    }
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(root)
    {
        Ok(f) => f,
        Err(_) => return Some(unknown()),
    };
    let Ok(meta) = file.metadata() else { return Some(unknown()) };
    let fd = file.as_raw_fd();
    let fdinfo = match std::fs::read_to_string(proc_root.join(format!("self/fdinfo/{fd}"))) {
        Ok(s) => s,
        Err(_) => return Some(unknown()),
    };
    let Some(mnt_id) = fdinfo
        .lines()
        .find_map(|l| l.strip_prefix("mnt_id:"))
        .map(str::trim)
    else {
        return Some(unknown());
    };
    let dev = meta.dev();
    let major = (((dev >> 32) & 0xffff_f000) | ((dev >> 8) & 0x0000_0fff)) as u32;
    let minor = (((dev >> 12) & 0xffff_ff00) | (dev & 0x0000_00ff)) as u32;
    let device = format!("{major}:{minor}");
    if !verify_tmpfs_mount(proc_root, root, mnt_id, &device) {
        return Some(unknown());
    }
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatvfs(fd, &mut stat) } != 0 {
        return Some(unknown());
    }
    let Ok(current) = std::fs::metadata(root) else { return Some(unknown()) };
    if (meta.dev(), meta.ino()) != (current.dev(), current.ino()) {
        return Some(unknown());
    }
    let frsize = stat.f_frsize as u64;
    let total = (stat.f_blocks as u64).saturating_mul(frsize);
    let available = (stat.f_bavail as u64).saturating_mul(frsize).min(total);
    if total == 0 {
        return Some(unknown());
    }
    Some(json!({
        "total_bytes": total,
        "available_bytes": available,
        "identity": format!("{mnt_id}:{device}:{}", meta.ino()),
    }))
}

fn verify_tmpfs_mount(proc_root: &Path, root: &Path, mnt_id: &str, device: &str) -> bool {
    let Ok(mountinfo) = std::fs::read_to_string(proc_root.join("self/mountinfo")) else {
        return false;
    };
    let root_str = root.to_string_lossy();
    for line in mountinfo.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.first().copied() != Some(mnt_id) {
            continue;
        }
        let Some(sep) = parts.iter().position(|&p| p == "-") else { continue };
        let Some(mount_path) = parts.get(4) else { continue };
        let Some(fstype) = parts.get(sep + 1) else { continue };
        let decoded = mount_path
            .replace("\\040", " ")
            .replace("\\011", "\t")
            .replace("\\134", "\\");
        return decoded == root_str && *fstype == "tmpfs" && parts.get(2).copied() == Some(device);
    }
    false
}

/// Build the `NodeRuntimeMetrics` JSON object matching `sandboxes/models.py`.
pub fn sample_node_runtime_metrics(
    proc_root: &Path,
    memory_backing_root: Option<&Path>,
    cpu_sampler: &CpuDeltaSampler,
    pull_metrics: &PullMetrics,
    resident_wait: Option<Value>,
) -> Value {
    let cpu_count = std::thread::available_parallelism().map_or(1, usize::from);
    let cpu_percent = cpu_sampler.sample(proc_root);
    let cpu_vcpu = cpu_percent.map(|pct| (pct / 100.0) * cpu_count as f64);

    let mem = read_proc_meminfo(proc_root);
    let get_kib = |key: &str| mem.get(key).and_then(Value::as_u64).unwrap_or(0);
    let memory_total_mb = get_kib("MemTotal") / 1024;
    let memory_available_mb = get_kib("MemAvailable") / 1024;
    let memory_used_mb = memory_total_mb.saturating_sub(memory_available_mb);
    let mapped_file_mb = get_kib("Mapped").saturating_sub(get_kib("Shmem")) / 1024;
    let memory_working_set_mb = memory_total_mb.min(memory_used_mb.saturating_add(mapped_file_mb));
    let swap_total_mb = get_kib("SwapTotal") / 1024;
    let swap_free_mb = get_kib("SwapFree") / 1024;
    let swap_used_mb = swap_total_mb.saturating_sub(swap_free_mb);
    let memory_percent = (memory_total_mb > 0).then(|| (memory_used_mb as f64 / memory_total_mb as f64) * 100.0);

    let (mem_psi_some, mem_psi_full) = read_proc_pressure(proc_root, "memory");
    let (io_psi_some, io_psi_full) = read_proc_pressure(proc_root, "io");
    let (load1, load5, load15) = read_loadavg(proc_root);

    let mut map = Map::new();
    map.insert("collected_at".into(), json!(format_utc_timestamp(now_utc_ns())));
    map.insert("cpu_percent".into(), json!(cpu_percent));
    map.insert("cpu_vcpu".into(), json!(cpu_vcpu));
    map.insert("cpu_count".into(), json!(cpu_count));
    map.insert("memory_total_mb".into(), json!(memory_total_mb));
    map.insert("memory_used_mb".into(), json!(memory_used_mb));
    map.insert("memory_available_mb".into(), json!(memory_available_mb));
    map.insert("memory_percent".into(), json!(memory_percent));
    map.insert("memory_working_set_mb".into(), json!(memory_working_set_mb));
    map.insert("swap_total_mb".into(), json!(swap_total_mb));
    map.insert("swap_used_mb".into(), json!(swap_used_mb));
    map.insert("swap_free_mb".into(), json!(swap_free_mb));
    map.insert("memory_psi_some_avg10".into(), json!(mem_psi_some));
    map.insert("memory_psi_full_avg10".into(), json!(mem_psi_full));
    map.insert("io_psi_some_avg10".into(), json!(io_psi_some));
    map.insert("io_psi_full_avg10".into(), json!(io_psi_full));
    map.insert("load_average_1m".into(), json!(load1));
    map.insert("load_average_5m".into(), json!(load5));
    map.insert("load_average_15m".into(), json!(load15));
    map.insert("image_pull_active_operations".into(), json!(pull_metrics.active_operations));
    map.insert("image_pull_waiting_operations".into(), json!(pull_metrics.waiting_operations));
    map.insert("image_pull_max_concurrent_operations".into(), json!(pull_metrics.max_concurrent_operations));
    map.insert("image_materialization_active_operations".into(), json!(0));
    map.insert("image_materialization_waiting_operations".into(), json!(0));
    map.insert("image_materialization_max_concurrent_operations".into(), json!(0));
    for key in [
        "storage_hard_capacity_mb",
        "storage_hard_reserved_mb",
        "storage_cache_mb",
        "storage_active_operations",
        "storage_waiting_operations",
        "storage_max_concurrent_operations",
        "storage_publication_active",
        "storage_publication_waiting",
        "storage_publication_limit",
        "storage_publication_queue_wait_ms_total",
        "storage_publication_queue_wait_ms_max",
        "storage_publication_duration_ms_total",
        "storage_publication_duration_ms_max",
        "storage_snapshot_publications",
        "storage_snapshot_compactions",
        "storage_snapshot_uploaded_bytes",
        "storage_published_volumes",
        "storage_error_volumes",
        "storage_device_pool_low_watermark",
        "storage_device_pool_high_watermark",
        "storage_device_pool_idle_devices",
        "storage_ublk_active_devices",
        "storage_ublk_live_devices",
        "storage_ublk_max_devices",
        "storage_device_pool_acquires",
        "storage_device_pool_reused_acquires",
        "storage_device_pool_new_acquires",
        "storage_device_pool_releases",
        "storage_device_pool_discards",
        "storage_workspace_grant_mb",
        "storage_memory_idle_claim_mb",
        "storage_workspace_growths",
        "storage_workspace_growth_refusals",
    ] {
        map.insert(key.into(), json!(0));
    }
    map.insert("storage_device_pool_enabled".into(), json!(false));
    map.insert("resource_evidence".into(), Value::Null);
    map.insert("environment_io".into(), Value::Null);
    map.insert(
        "memory_backing".into(),
        sample_memory_backing(memory_backing_root, proc_root).unwrap_or(Value::Null),
    );
    map.insert("resident_wait".into(), json!(resident_wait));
    map.insert("cpu_check_ms".into(), json!(cpu_check_ms()));
    Value::Object(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_real_linux_proc_metrics() {
        let sampler = CpuDeltaSampler::new();
        let metrics = sample_node_runtime_metrics(Path::new("/proc"), None, &sampler, &PullMetrics::default(), None);
        assert!(metrics["cpu_count"].as_u64().unwrap() >= 1);
        assert!(metrics["memory_total_mb"].as_u64().unwrap() > 0);
        assert!(metrics["cpu_check_ms"].as_u64().unwrap() >= 1);
        let (total, _free) = physical_disk_usage_mb(Path::new("/tmp"));
        assert!(total > 0);
    }
}
