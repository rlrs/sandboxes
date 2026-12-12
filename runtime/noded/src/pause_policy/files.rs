//! Status and resident-memory files under `<state_root>/noded/` (0700),
//! replaced by atomic rename.

use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use super::decision::{MemoryDemand, REASONS};
use super::resident::{Key, ResidentSample};
use crate::fsutil::ensure_private_dir;
use crate::pause::Counter;

pub const DIRECTORY: &str = "noded";
pub const STATUS_FILE: &str = "status.json";
pub const RESIDENT_FILE: &str = "resident.json";

/// What one status write reports.
#[derive(Clone, Debug, PartialEq)]
pub struct Status {
    /// `PauseStats::snapshot()` of this process.
    pub pause_stats: Map<String, Value>,
    /// The markers the last tick found.
    pub paused_sandboxes: u64,
    /// The last tick's `decide_resident_wait` (no demand-free hysteresis).
    pub reason: &'static str,
    pub reclaim_target_bytes: u64,
}

/// `<state_root>/noded/status.json`, owned by this daemon.
pub struct StatusFile {
    directory: PathBuf,
    path: PathBuf,
    session: String,
    seq: u64,
}

impl StatusFile {
    /// A new session starts `seq` and the counters at 0; the agent folds the
    /// previous session's last values into its base, so its heartbeat
    /// counters never go back.
    pub fn open(state_root: &Path, session: &str) -> StatusFile {
        let directory = state_root.join(DIRECTORY);
        let path = directory.join(STATUS_FILE);
        StatusFile { directory, path, session: session.to_string(), seq: 0 }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The document for `status` (advancing `seq`).
    pub fn render(&mut self, status: &Status) -> Value {
        self.seq += 1;
        let stats: Map<String, Value> = Counter::ALL
            .iter()
            .map(|counter| {
                let live = status.pause_stats.get(counter.name()).and_then(Value::as_u64).unwrap_or(0);
                (counter.name().to_string(), Value::from(live))
            })
            .collect();
        let reason = if REASONS.contains(&status.reason) { status.reason } else { "resident_headroom" };
        json!({
            "seq": self.seq,
            "session": self.session,
            "pause_stats": stats,
            "paused_sandboxes": status.paused_sandboxes,
            "resident_wait_extra": {"reason": reason, "reclaim_target_bytes": status.reclaim_target_bytes},
        })
    }

    /// Render and replace the file atomically.
    pub fn write(&mut self, status: &Status) -> std::io::Result<Value> {
        let document = self.render(status);
        replace(&self.directory, &self.path, &document).map(|()| document)
    }
}

/// Replace `path` by rename from a dot temporary in its private directory (no
/// fsync: a crash leaves the previous or no file, which a reader treats as
/// stale or unknown).
fn replace(directory: &Path, path: &Path, document: &Value) -> std::io::Result<()> {
    ensure_private_dir(directory)?;
    let name = path.file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_default();
    let temporary = directory.join(format!(".{name}.{}.tmp", std::process::id()));
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
            .open(&temporary)?;
        file.write_all(&serde_json::to_vec(document).map_err(std::io::Error::other)?)?;
        drop(file);
        std::fs::rename(&temporary, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

/// `<state_root>/noded/resident.json`, owned by this daemon (phase 3b).
pub struct ResidentFile {
    directory: PathBuf,
    path: PathBuf,
    session: String,
    seq: u64,
}

impl ResidentFile {
    /// `seq` starts at 0 in each session; the agent refreshes its growth
    /// forecasts whenever (session, seq) changes.
    pub fn open(state_root: &Path, session: &str) -> ResidentFile {
        let directory = state_root.join(DIRECTORY);
        let path = directory.join(RESIDENT_FILE);
        ResidentFile { directory, path, session: session.to_string(), seq: 0 }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The document for one pass's samples (advancing `seq`).
    pub fn render(&mut self, samples: &[(Key, ResidentSample)]) -> Value {
        self.seq += 1;
        let samples: Vec<Value> = samples
            .iter()
            .map(|((sandbox_id, generation), sample)| {
                json!({
                    "sandbox_id": sandbox_id,
                    "generation": generation,
                    "current_bytes": sample.current_bytes,
                    "anonymous_bytes": sample.anonymous_bytes,
                    "file_bytes": sample.file_bytes,
                    "dirty_bytes": sample.dirty_bytes,
                    "writeback_bytes": sample.writeback_bytes,
                    "refault_file_pages": sample.refault_file_pages,
                    "cgroup_path": sample.cgroup_path,
                    "cgroup_device": sample.cgroup_device,
                    "cgroup_inode": sample.cgroup_inode,
                    "sentry_pid": sample.sentry_pid,
                    "sentry_start_time_ticks": sample.sentry_start_time_ticks,
                    "sampled_at": sample.sampled_at,
                    "shared_memory_bytes": sample.shared_memory_bytes,
                    "peak_bytes": sample.peak_bytes,
                    "swap_bytes": sample.swap_bytes,
                })
            })
            .collect();
        json!({"seq": self.seq, "session": self.session, "samples": samples})
    }

    /// Render and replace the file atomically.
    pub fn write(&mut self, samples: &[(Key, ResidentSample)]) -> std::io::Result<Value> {
        let document = self.render(samples);
        replace(&self.directory, &self.path, &document).map(|()| document)
    }
}

/// The reclaim tick's demand input.
pub trait DemandSource: Send + Sync {
    fn demand(&self) -> MemoryDemand;
}

/// Zero-demand fallback when no admission ledger is attached.
pub struct ZeroDemandSource;

impl DemandSource for ZeroDemandSource {
    fn demand(&self) -> MemoryDemand {
        MemoryDemand::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pause::PauseStats;
    use crate::pause::tests::TempDir;
    use std::os::unix::fs::PermissionsExt;

    fn status(stats: &PauseStats, paused: u64) -> Status {
        Status { pause_stats: stats.snapshot(), paused_sandboxes: paused, reason: "memory_headroom", reclaim_target_bytes: 7 }
    }

    #[test]
    fn status_has_the_exact_schema_and_starts_each_session_at_zero() {
        let dir = TempDir::new("status");
        let stats = PauseStats::new();
        stats.add(&[(Counter::Pauses, 2.0), (Counter::ThawMsMax, 30.0), (Counter::PauseReclaimMsTotal, 2.5)]);
        let mut file = StatusFile::open(&dir.0, "session-a");
        let written = file.write(&status(&stats, 3)).unwrap();
        let read: Value = serde_json::from_slice(&std::fs::read(file.path()).unwrap()).unwrap();
        assert_eq!(read, written);
        let keys: Vec<&String> = read.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["seq", "session", "pause_stats", "paused_sandboxes", "resident_wait_extra"]);
        assert_eq!((&read["seq"], &read["session"]), (&json!(1), &json!("session-a")));
        assert_eq!(read["paused_sandboxes"], 3);
        assert_eq!(read["resident_wait_extra"], json!({"reason": "memory_headroom", "reclaim_target_bytes": 7}));
        let names: Vec<&str> = read["pause_stats"].as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(names, Counter::ALL.iter().map(|counter| counter.name()).collect::<Vec<_>>());
        assert_eq!((&read["pause_stats"]["pauses"], &read["pause_stats"]["pause_reclaim_ms_total"]), (&json!(2), &json!(2)));
        assert_eq!(std::fs::metadata(dir.0.join("noded")).unwrap().permissions().mode() & 0o777, 0o700);
        assert_eq!(std::fs::metadata(file.path()).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(file.write(&status(&stats, 3)).unwrap()["seq"], 2);

        // A restarted daemon is a new session: its own counters from zero (the
        // agent folds the previous session's last values into its base).
        let restarted = PauseStats::new();
        restarted.add(&[(Counter::Pauses, 1.0), (Counter::ThawMsMax, 10.0)]);
        let mut file = StatusFile::open(&dir.0, "session-b");
        let read = file.write(&status(&restarted, 0)).unwrap();
        assert_eq!((&read["seq"], &read["session"]), (&json!(1), &json!("session-b")));
        assert_eq!((&read["pause_stats"]["pauses"], &read["pause_stats"]["thaw_ms_max"]), (&json!(1), &json!(10)));
        // Only the gateway's reason enum is ever written.
        let odd = Status { reason: "unknown", ..status(&restarted, 0) };
        assert_eq!(file.render(&odd)["resident_wait_extra"]["reason"], "resident_headroom");
        let leftovers: Vec<_> = std::fs::read_dir(dir.0.join("noded")).unwrap().filter_map(|entry| entry.ok()).filter(|entry| entry.file_name().to_string_lossy().starts_with('.')).collect();
        assert!(leftovers.is_empty());
    }
}
