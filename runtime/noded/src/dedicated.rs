//! Topology-aware whole-physical-core CPU and hard-RAM allocator for dedicated
//! sandboxes (`resource_class = "dedicated"`).
//!
//! Empirical measurements on Hetzner `ccx*` (AMD EPYC Milan) showed that
//! sharing an SMT sibling pair with another sandbox degrades FP compute by
//! >500% and memory streaming by >220%, whereas isolating whole physical cores
//! (`2k, 2k+1`) keeps compute drift within ~1-4%. This pool always allocates
//! whole physical cores (every SMT sibling together), reserves `host_reserved_cores`
//! (default 1 physical core, e.g. `0-1`) for host daemons, enforces hard
//! non-overcommitted RAM, and persists allocations atomically under `state_root`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::fsutil::atomic_write;

pub const DEDICATED_ALLOCATIONS_FILE: &str = "dedicated-allocations.json";

fn default_host_reserved_cores() -> usize {
    1
}

fn default_host_reserved_memory_mb() -> u64 {
    2048
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DedicatedConfig {
    #[serde(default)]
    pub enabled: bool,
    /// When true, reject `resource_class = "shared"` creates on this worker.
    #[serde(default)]
    pub dedicated_only: bool,
    /// Physical cores reserved for host daemons (`ucloud-noded`, `uvm-ublk`, `nydusd`, IRQs).
    #[serde(default = "default_host_reserved_cores")]
    pub host_reserved_cores: usize,
    /// Host RAM reserved (MiB) outside the dedicated sandbox pool.
    #[serde(default = "default_host_reserved_memory_mb")]
    pub host_reserved_memory_mb: u64,
    /// Optional hard cap on concurrent dedicated sandboxes (`0` = bounded by cores/RAM;
    /// `1` = strict whole-VM exclusive).
    #[serde(default)]
    pub max_sandboxes_per_node: usize,
    /// Optional sysfs CPU root override (defaults to `/sys/devices/system/cpu`).
    #[serde(default)]
    pub sys_cpu_root: Option<PathBuf>,
    /// Optional test/harness override for total logical CPUs (ignored when sysfs topology exists).
    #[serde(default)]
    pub total_vcpu_override: Option<usize>,
    /// Optional test/harness override for total host memory in MiB.
    #[serde(default)]
    pub total_memory_mb_override: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DedicatedAllocation {
    pub sandbox_id: String,
    pub generation: u64,
    /// Allocated logical CPU indices (always whole physical core sibling groups).
    pub cpus: Vec<u32>,
    pub requested_vcpus: u32,
    pub memory_mb: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedicatedUsage {
    pub total_vcpus: usize,
    pub used_vcpus: usize,
    pub total_memory_mb: u64,
    pub used_memory_mb: u64,
    pub active_sandboxes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DedicatedError {
    Capacity(String),
    Invalid(String),
    Io(String),
}

impl std::fmt::Display for DedicatedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DedicatedError::Capacity(msg) | DedicatedError::Invalid(msg) | DedicatedError::Io(msg) => {
                f.write_str(msg)
            }
        }
    }
}

impl std::error::Error for DedicatedError {}

#[derive(Debug, Serialize, Deserialize, Default)]
struct PersistedState {
    version: u32,
    allocations: Vec<DedicatedAllocation>,
}

/// Format sorted logical CPU indices as a Linux cpuset string (e.g. `"2-5"` or `"2-3,6-7"`).
pub fn format_cpuset(cpus: &[u32]) -> String {
    if cpus.is_empty() {
        return String::new();
    }
    let mut sorted = cpus.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut ranges = Vec::new();
    let mut start = sorted[0];
    let mut prev = sorted[0];
    for &cpu in &sorted[1..] {
        if cpu == prev + 1 {
            prev = cpu;
        } else {
            if start == prev {
                ranges.push(start.to_string());
            } else {
                ranges.push(format!("{start}-{prev}"));
            }
            start = cpu;
            prev = cpu;
        }
    }
    if start == prev {
        ranges.push(start.to_string());
    } else {
        ranges.push(format!("{start}-{prev}"));
    }
    ranges.join(",")
}

/// Parse a Linux CPU list like `"0-1"`, `"0,2"`, `"0-3,8-11"` into sorted CPU indices.
pub fn parse_cpu_list(raw: &str) -> Vec<u32> {
    let mut out = Vec::new();
    for part in raw.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((a, b)) = part.split_once('-') {
            if let (Ok(start), Ok(end)) = (a.trim().parse::<u32>(), b.trim().parse::<u32>()) {
                if start <= end {
                    out.extend(start..=end);
                }
            }
        } else if let Ok(single) = part.parse::<u32>() {
            out.push(single);
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// Discover physical core sibling groups from `<sys_cpu_root>/cpu*/topology/thread_siblings_list`.
/// Returns sorted core groups such as `[[0, 1], [2, 3], [4, 5], ...]`.
pub fn discover_physical_cores(sys_cpu_root: &Path, fallback_vcpus: usize) -> Vec<Vec<u32>> {
    let mut groups: BTreeSet<Vec<u32>> = BTreeSet::new();
    if let Ok(entries) = std::fs::read_dir(sys_cpu_root) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let Some(rest) = name.strip_prefix("cpu") else { continue };
            if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let sib_path = entry.path().join("topology/thread_siblings_list");
            let Ok(raw) = std::fs::read_to_string(&sib_path) else { continue };
            let parsed = parse_cpu_list(&raw);
            if !parsed.is_empty() {
                groups.insert(parsed);
            }
        }
    }
    if !groups.is_empty() {
        return groups.into_iter().collect();
    }
    let count = fallback_vcpus.max(1);
    (0..count as u32).map(|cpu| vec![cpu]).collect()
}

fn read_host_memory_mb(proc_root: &Path) -> u64 {
    let Ok(text) = std::fs::read_to_string(proc_root.join("meminfo")) else {
        return 0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            if let Some(kib) = rest.split_whitespace().next().and_then(|v| v.parse::<u64>().ok()) {
                return kib / 1024;
            }
        }
    }
    0
}

struct PoolInner {
    allocations: BTreeMap<(String, u64), DedicatedAllocation>,
}

pub struct DedicatedPool {
    path: PathBuf,
    config: DedicatedConfig,
    /// Physical cores available for dedicated sandboxes (after excluding `host_reserved_cores`).
    schedulable_cores: Vec<Vec<u32>>,
    /// CPUs reserved for host daemons.
    host_cpus: Vec<u32>,
    total_vcpus: usize,
    total_memory_mb: u64,
    inner: Mutex<PoolInner>,
}

impl DedicatedPool {
    pub fn open(
        state_root: &Path,
        proc_root: &Path,
        config: DedicatedConfig,
        live_owners: &BTreeSet<(String, u64)>,
    ) -> Result<Self, String> {
        let sys_cpu_root = config
            .sys_cpu_root
            .clone()
            .unwrap_or_else(|| PathBuf::from("/sys/devices/system/cpu"));
        let fallback_vcpus = config
            .total_vcpu_override
            .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from));
        let all_cores = if config.sys_cpu_root.is_none() && config.total_vcpu_override.is_some() {
            (0..fallback_vcpus as u32).map(|c| vec![c]).collect()
        } else {
            discover_physical_cores(&sys_cpu_root, fallback_vcpus)
        };
        let reserved = config.host_reserved_cores.min(all_cores.len());
        let host_cpus: Vec<u32> = all_cores[..reserved].iter().flatten().copied().collect();
        let schedulable_cores: Vec<Vec<u32>> = all_cores[reserved..].to_vec();
        let total_vcpus: usize = schedulable_cores.iter().map(Vec::len).sum();
        let host_mem_mb = config
            .total_memory_mb_override
            .unwrap_or_else(|| read_host_memory_mb(proc_root));
        let total_memory_mb = host_mem_mb.saturating_sub(config.host_reserved_memory_mb);

        let path = state_root.join(DEDICATED_ALLOCATIONS_FILE);
        let mut allocations = BTreeMap::new();
        let mut pruned = false;
        if path.exists() {
            let raw = std::fs::read(&path)
                .map_err(|e| format!("read {}: {e}", path.display()))?;
            let persisted: PersistedState = serde_json::from_slice(&raw)
                .map_err(|e| format!("parse {}: {e}", path.display()))?;
            for alloc in persisted.allocations {
                let key = (alloc.sandbox_id.clone(), alloc.generation);
                if live_owners.contains(&key) {
                    allocations.insert(key, alloc);
                } else {
                    pruned = true;
                }
            }
        }
        let pool = DedicatedPool {
            path,
            config,
            schedulable_cores,
            host_cpus,
            total_vcpus,
            total_memory_mb,
            inner: Mutex::new(PoolInner { allocations }),
        };
        if pruned {
            let guard = pool.inner.lock().expect("not poisoned");
            pool.persist_locked(&guard).map_err(|e| e.to_string())?;
        }
        Ok(pool)
    }

    pub fn config(&self) -> &DedicatedConfig {
        &self.config
    }

    pub fn host_cpus(&self) -> &[u32] {
        &self.host_cpus
    }

    pub fn get(&self, sandbox_id: &str, generation: u64) -> Option<DedicatedAllocation> {
        let guard = self.inner.lock().expect("not poisoned");
        guard.allocations.get(&(sandbox_id.to_string(), generation)).cloned()
    }

    pub fn allocation_json(&self, sandbox_id: &str, generation: u64) -> Option<serde_json::Value> {
        let alloc = self.get(sandbox_id, generation)?;
        Some(serde_json::json!({
            "cpus": alloc.cpus,
            "cpuset": format_cpuset(&alloc.cpus),
            "memory_mb": alloc.memory_mb,
        }))
    }

    pub fn snapshot(&self) -> DedicatedUsage {
        let guard = self.inner.lock().expect("not poisoned");
        let used_vcpus: usize = guard.allocations.values().map(|a| a.cpus.len()).sum();
        let used_memory_mb: u64 = guard.allocations.values().map(|a| a.memory_mb).sum();
        DedicatedUsage {
            total_vcpus: self.total_vcpus,
            used_vcpus,
            total_memory_mb: self.total_memory_mb,
            used_memory_mb,
            active_sandboxes: guard.allocations.len(),
        }
    }

    /// Idempotently allocate whole physical cores and hard RAM for `(sandbox_id, generation)`.
    pub fn allocate(
        &self,
        sandbox_id: &str,
        generation: u64,
        requested_vcpus: u32,
        memory_mb: u64,
    ) -> Result<DedicatedAllocation, DedicatedError> {
        if requested_vcpus == 0 {
            return Err(DedicatedError::Invalid("dedicated sandbox requires cpus >= 1".into()));
        }
        if memory_mb == 0 {
            return Err(DedicatedError::Invalid("dedicated sandbox requires memory_mb > 0".into()));
        }
        let mut guard = self.inner.lock().expect("not poisoned");
        let key = (sandbox_id.to_string(), generation);
        if let Some(existing) = guard.allocations.get(&key) {
            return Ok(existing.clone());
        }
        if self.config.max_sandboxes_per_node > 0
            && guard.allocations.len() >= self.config.max_sandboxes_per_node
        {
            return Err(DedicatedError::Capacity(format!(
                "dedicated worker reached max_sandboxes_per_node={}",
                self.config.max_sandboxes_per_node
            )));
        }
        let used_mem: u64 = guard.allocations.values().map(|a| a.memory_mb).sum();
        if used_mem.saturating_add(memory_mb) > self.total_memory_mb {
            return Err(DedicatedError::Capacity(format!(
                "insufficient dedicated memory: requested {} MiB, free {} MiB",
                memory_mb,
                self.total_memory_mb.saturating_sub(used_mem)
            )));
        }
        let in_use: BTreeSet<u32> = guard
            .allocations
            .values()
            .flat_map(|a| a.cpus.iter().copied())
            .collect();
        let free_cores: Vec<&Vec<u32>> = self
            .schedulable_cores
            .iter()
            .filter(|core| core.iter().all(|cpu| !in_use.contains(cpu)))
            .collect();

        // Pick whole physical cores (all SMT siblings together) until we meet `requested_vcpus`.
        let mut chosen: Vec<u32> = Vec::new();
        for core in free_cores {
            chosen.extend(core.iter().copied());
            if chosen.len() >= requested_vcpus as usize {
                break;
            }
        }
        if chosen.len() < requested_vcpus as usize {
            let free_vcpus: usize = self
                .schedulable_cores
                .iter()
                .filter(|core| core.iter().all(|cpu| !in_use.contains(cpu)))
                .map(Vec::len)
                .sum();
            return Err(DedicatedError::Capacity(format!(
                "insufficient dedicated CPUs: requested {requested_vcpus} vCPU, free {free_vcpus} vCPU"
            )));
        }
        chosen.sort_unstable();
        let alloc = DedicatedAllocation {
            sandbox_id: sandbox_id.to_string(),
            generation,
            cpus: chosen,
            requested_vcpus,
            memory_mb,
        };
        guard.allocations.insert(key, alloc.clone());
        if let Err(err) = self.persist_locked(&guard) {
            guard.allocations.remove(&(sandbox_id.to_string(), generation));
            return Err(err);
        }
        Ok(alloc)
    }

    /// Release dedicated CPUs and RAM held by `(sandbox_id, generation)`. Idempotent.
    pub fn release(&self, sandbox_id: &str, generation: u64) -> Result<(), DedicatedError> {
        let mut guard = self.inner.lock().expect("not poisoned");
        if guard.allocations.remove(&(sandbox_id.to_string(), generation)).is_some() {
            self.persist_locked(&guard)?;
        }
        Ok(())
    }

    fn persist_locked(&self, inner: &PoolInner) -> Result<(), DedicatedError> {
        let state = PersistedState {
            version: 1,
            allocations: inner.allocations.values().cloned().collect(),
        };
        let bytes = serde_json::to_vec_pretty(&state)
            .map_err(|e| DedicatedError::Io(format!("encode dedicated allocations: {e}")))?;
        atomic_write(&self.path, &bytes)
            .map_err(|e| DedicatedError::Io(format!("write {}: {e}", self.path.display())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn temp_dir(tag: &str) -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "noded-dedicated-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_epyc_sysfs(root: &Path, cores: usize) -> PathBuf {
        let sys = root.join("sys_cpu");
        for core in 0..cores {
            let a = core * 2;
            let b = core * 2 + 1;
            for cpu in [a, b] {
                let topo = sys.join(format!("cpu{cpu}/topology"));
                fs::create_dir_all(&topo).unwrap();
                fs::write(topo.join("thread_siblings_list"), format!("{a}-{b}\n")).unwrap();
            }
        }
        sys
    }

    #[test]
    fn format_and_parse_cpu_lists() {
        assert_eq!(parse_cpu_list("0-1"), vec![0, 1]);
        assert_eq!(parse_cpu_list("0,2-4,8"), vec![0, 2, 3, 4, 8]);
        assert_eq!(format_cpuset(&[2, 3, 4, 5]), "2-5");
        assert_eq!(format_cpuset(&[2, 3, 6, 7, 10]), "2-3,6-7,10");
    }

    #[test]
    fn whole_physical_cores_never_split_smt_siblings() {
        let root = temp_dir("smt");
        let sys = make_epyc_sysfs(&root, 4); // 4 physical cores = 8 vCPUs (0-1, 2-3, 4-5, 6-7)
        let cfg = DedicatedConfig {
            enabled: true,
            dedicated_only: true,
            host_reserved_cores: 1, // reserves 0-1 -> 3 physical cores (6 vCPUs) free
            host_reserved_memory_mb: 2048,
            max_sandboxes_per_node: 0,
            sys_cpu_root: Some(sys.clone()),
            total_vcpu_override: None,
            total_memory_mb_override: Some(16384), // 14336 MiB dedicated
        };
        let live = BTreeSet::new();
        let pool = DedicatedPool::open(&root, &root, cfg.clone(), &live).unwrap();
        assert_eq!(pool.host_cpus(), &[0, 1]);
        assert_eq!(pool.snapshot().total_vcpus, 6);
        assert_eq!(pool.snapshot().total_memory_mb, 14336);

        // Requesting 1 vCPU allocates the whole physical core [2, 3] (never splits SMT!).
        let a = pool.allocate("sbx-a", 1, 1, 4096).unwrap();
        assert_eq!(a.cpus, vec![2, 3]);
        assert_eq!(format_cpuset(&a.cpus), "2-3");

        // Idempotent replay returns exact same CPUs.
        assert_eq!(pool.allocate("sbx-a", 1, 1, 4096).unwrap(), a);

        // Requesting 3 vCPUs allocates two whole physical cores [4, 5, 6, 7].
        let b = pool.allocate("sbx-b", 1, 3, 8192).unwrap();
        assert_eq!(b.cpus, vec![4, 5, 6, 7]);

        // Pool is now full (0 free vCPUs).
        let err = pool.allocate("sbx-c", 1, 1, 1024).unwrap_err();
        assert!(matches!(err, DedicatedError::Capacity(_)));

        // Reopen with only sbx-b live -> sbx-a is pruned, [2, 3] becomes free again!
        let mut live2 = BTreeSet::new();
        live2.insert(("sbx-b".into(), 1));
        let reopened = DedicatedPool::open(&root, &root, cfg, &live2).unwrap();
        assert!(reopened.get("sbx-a", 1).is_none());
        assert_eq!(reopened.get("sbx-b", 1).unwrap().cpus, vec![4, 5, 6, 7]);
        let c = reopened.allocate("sbx-c", 1, 2, 4096).unwrap();
        assert_eq!(c.cpus, vec![2, 3]);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn max_sandboxes_per_node_one_enforces_whole_vm_mode() {
        let root = temp_dir("whole-vm");
        let sys = make_epyc_sysfs(&root, 4);
        let cfg = DedicatedConfig {
            enabled: true,
            dedicated_only: true,
            host_reserved_cores: 1,
            host_reserved_memory_mb: 2048,
            max_sandboxes_per_node: 1,
            sys_cpu_root: Some(sys),
            total_vcpu_override: None,
            total_memory_mb_override: Some(16384),
        };
        let pool = DedicatedPool::open(&root, &root, cfg, &BTreeSet::new()).unwrap();
        let first = pool.allocate("sbx-1", 1, 2, 4096).unwrap();
        assert_eq!(first.cpus, vec![2, 3]);
        // Even with 4 free vCPUs and 10 GiB RAM, whole-VM cap blocks a 2nd sandbox.
        let err = pool.allocate("sbx-2", 1, 2, 4096).unwrap_err();
        assert!(matches!(err, DedicatedError::Capacity(_)));
        pool.release("sbx-1", 1).unwrap();
        assert!(pool.allocate("sbx-2", 1, 2, 4096).is_ok());
        let _ = fs::remove_dir_all(&root);
    }
}
