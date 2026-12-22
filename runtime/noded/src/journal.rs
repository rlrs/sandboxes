//! One canonical JSON record per sandbox generation. Every change is fenced
//! by the last observed record under the incarnation's file lock.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::fsutil::{FileLock, atomic_write, ensure_private_dir, read_owned_file};
use crate::storage::canonical_json;

pub const SCHEMA_VERSION: u64 = 1;
pub const MAX_JSON_BYTES: u64 = 1024 * 1024;

#[derive(Debug)]
pub enum JournalError {
    /// The journal holds another incarnation (Python: HibernationConflictError).
    Conflict(String),
    Invalid(String),
    Io(std::io::Error),
}

impl std::fmt::Display for JournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JournalError::Conflict(m) | JournalError::Invalid(m) => f.write_str(m),
            JournalError::Io(e) => write!(f, "hibernation journal I/O failed: {e}"),
        }
    }
}

impl std::error::Error for JournalError {}

impl From<std::io::Error> for JournalError {
    fn from(error: std::io::Error) -> Self {
        JournalError::Io(error)
    }
}

/// `[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}`, not `.` or `..`.
pub fn is_safe_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes.iter().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
        && value != "."
        && value != ".."
}

fn is_digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Keep the v1 schema strict, including required keys whose values may be null.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalRecord {
    pub authority: String,
    #[serde(deserialize_with = "Option::deserialize")]
    pub candidate_pid: Option<u32>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub candidate_start_time_ticks: Option<u64>,
    pub hibernation_generation: u64,
    pub manifest_sha256: String,
    pub operation_id: String,
    pub operation_kind: String,
    pub recovery_reason: String,
    pub revision: i64,
    pub sandbox_generation: u64,
    pub sandbox_id: String,
    #[serde(deserialize_with = "Option::deserialize")]
    pub sentry_pid: Option<u32>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub sentry_start_time_ticks: Option<u64>,
    pub spec_sha256: String,
    pub state: String,
    pub updated_ns: u64,
    pub version: u64,
}

#[derive(Debug)]
pub enum Transition {
    BeginHibernate(String),
    SentryReaped,
    Park(String),
    BeginRestore(String),
    Candidate(u32, u64),
    Running(u32, u64),
    RollbackHibernate,
    RollbackRestore,
    Quarantine(String),
}

impl JournalRecord {
    pub(crate) fn running(id: &str, generation: u64, spec: &str, op: &str, pid: u32, ticks: u64) -> Self {
        Self {
            version: SCHEMA_VERSION,
            sandbox_id: id.into(),
            sandbox_generation: generation,
            spec_sha256: spec.into(),
            state: "running".into(),
            authority: "live".into(),
            sentry_pid: Some(pid),
            sentry_start_time_ticks: Some(ticks),
            candidate_pid: None,
            candidate_start_time_ticks: None,
            operation_id: op.into(),
            operation_kind: "initialize".into(),
            hibernation_generation: 0,
            manifest_sha256: String::new(),
            recovery_reason: String::new(),
            revision: 0,
            updated_ns: now_ns(),
        }
    }

    pub fn sentry(&self) -> Option<(u32, u64)> {
        self.sentry_pid.zip(self.sentry_start_time_ticks)
    }

    pub fn running_and_alive(&self, proc_root: &Path) -> bool {
        self.state == "running" && self.authority == "live" && self.sentry().is_some_and(|(pid, ticks)| {
            crate::runsc::start_time_ticks(proc_root, pid).is_ok_and(|now| now == ticks)
        })
    }

    fn apply(&mut self, step: Transition) -> Result<(), JournalError> {
        use Transition::*;
        let (state, authority) = match (self.state.as_str(), self.authority.as_str(), step) {
            ("running", "live", BeginHibernate(op)) => {
                self.operation_kind = "hibernate".into();
                self.operation_id = op;
                self.hibernation_generation += 1;
                ("hibernating", "live")
            }
            ("hibernating", "live", SentryReaped) if self.operation_kind == "hibernate" => {
                self.sentry_pid = None;
                self.sentry_start_time_ticks = None;
                ("hibernating", "pending")
            }
            ("hibernating", "live", RollbackHibernate) => ("running", "live"),
            ("hibernating", "pending", Park(sha)) if self.operation_kind == "hibernate" => {
                if !is_digest(&sha) {
                    return Err(JournalError::Invalid("invalid manifest sha256".into()));
                }
                self.manifest_sha256 = sha;
                ("parked", "parked")
            }
            ("parked", "parked", BeginRestore(op)) => {
                self.operation_kind = "restore".into();
                self.operation_id = op;
                ("restoring", "parked")
            }
            ("restoring", "parked" | "artifact", Candidate(pid, ticks)) => {
                self.candidate_pid = Some(pid);
                self.candidate_start_time_ticks = Some(ticks);
                ("restoring", "candidate")
            }
            ("restoring", "candidate", Running(pid, ticks))
                if self.operation_kind == "restore"
                    && self.candidate_pid == Some(pid) && self.candidate_start_time_ticks == Some(ticks) => {
                self.sentry_pid = self.candidate_pid.take();
                self.sentry_start_time_ticks = self.candidate_start_time_ticks.take();
                ("running", "live")
            }
            ("restoring", _, RollbackRestore) => {
                self.candidate_pid = None;
                self.candidate_start_time_ticks = None;
                ("parked", "parked")
            }
            (_, authority, Quarantine(reason)) => {
                self.recovery_reason = reason;
                ("recovery-required", authority)
            }
            _ => return Err(JournalError::Conflict("invalid lifecycle transition".into())),
        };
        if !is_safe_id(&self.operation_id) {
            return Err(JournalError::Invalid("invalid operation id".into()));
        }
        self.state = state.into();
        self.authority = authority.into();
        self.revision += 1;
        self.updated_ns = now_ns();
        Ok(())
    }

    fn save(self, path: &Path) -> Result<Self, JournalError> {
        let mut bytes = canonical_json(&json!(&self));
        bytes.push(b'\n');
        atomic_write(path, &bytes)?;
        Ok(self)
    }
}

#[derive(Clone, Debug)]
pub struct JournalStore {
    root: PathBuf,
}

impl JournalStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        JournalStore { root: root.into() }
    }

    fn paths(&self, sandbox_id: &str, generation: u64) -> Result<(PathBuf, PathBuf), JournalError> {
        if !is_safe_id(sandbox_id) || generation < 1 {
            return Err(JournalError::Invalid("invalid hibernation journal identity".into()));
        }
        let name = format!("{sandbox_id}.sandbox-{generation}.json");
        Ok((self.root.join(&name), self.root.join(format!(".{name}.lock"))))
    }

    pub fn load(&self, sandbox_id: &str, generation: u64) -> Result<Option<JournalRecord>, JournalError> {
        let (path, _) = self.paths(sandbox_id, generation)?;
        let Some(bytes) = read_owned_file(&path, MAX_JSON_BYTES)? else { return Ok(None) };
        let rec: JournalRecord = serde_json::from_slice(&bytes)
            .map_err(|e| JournalError::Invalid(format!("invalid hibernation journal: {e}")))?;
        if rec.version != SCHEMA_VERSION || rec.sandbox_id != sandbox_id || rec.sandbox_generation != generation {
            return Err(JournalError::Invalid("invalid hibernation journal version or identity".into()));
        }
        Ok(Some(rec))
    }

    pub fn initialize_running(
        &self,
        id: &str,
        generation: u64,
        spec: &str,
        op: &str,
        pid: u32,
        ticks: u64,
    ) -> Result<JournalRecord, JournalError> {
        if !is_digest(spec) || !is_safe_id(op) || pid == 0 || ticks == 0 {
            return Err(JournalError::Invalid("invalid running journal record".into()));
        }
        let (path, lock_path) = self.paths(id, generation)?;
        ensure_private_dir(&self.root)?;
        let _lock = FileLock::acquire(&lock_path, true)?;
        if let Some(existing) = self.load(id, generation)? {
            if existing.spec_sha256 != spec {
                return Err(JournalError::Conflict("hibernation journal belongs to another sandbox incarnation".into()));
            }
            return Ok(existing);
        }
        JournalRecord::running(id, generation, spec, op, pid, ticks).save(&path)
    }

    pub fn transition(&self, expected: &JournalRecord, step: Transition) -> Result<JournalRecord, JournalError> {
        let (path, lock_path) = self.paths(&expected.sandbox_id, expected.sandbox_generation)?;
        let _lock = FileLock::acquire(&lock_path, true)?;
        let mut current = self.load(&expected.sandbox_id, expected.sandbox_generation)?
            .ok_or_else(|| JournalError::Conflict("hibernation journal does not exist".into()))?;
        if current != *expected {
            return Err(JournalError::Conflict("hibernation journal changed".into()));
        }
        current.apply(step)?;
        current.save(&path)
    }

    /// Remove a confirmed-dead sandbox's journal, fenced by `expected_revision`.
    pub fn remove(&self, sandbox_id: &str, generation: u64, expected_revision: i64) -> Result<(), JournalError> {
        let (path, lock_path) = self.paths(sandbox_id, generation)?;
        if !self.root.exists() {
            return Ok(());
        }
        let _lock = FileLock::acquire(&lock_path, true)?;
        let Some(existing) = self.load(sandbox_id, generation)? else {
            return Ok(());
        };
        if existing.revision != expected_revision {
            return Err(JournalError::Conflict("hibernation journal revision mismatch during removal".into()));
        }
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        crate::fsutil::fsync_dir(&self.root)?;
        let _ = std::fs::remove_file(&lock_path);
        Ok(())
    }
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| d.as_nanos() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (JournalStore, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "noded-journal-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        (JournalStore::new(root.join("journals")), root)
    }

    #[test]
    fn running_record_is_canonical_and_idempotent() {
        let (store, root) = store();
        let spec = "a".repeat(64);
        let first = store.initialize_running("sb-1", 1, &spec, "op-1", 4242, 987654).unwrap();
        let path = root.join("journals/sb-1.sandbox-1.json");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.ends_with("}\n") && !text[..text.len() - 1].contains('\n'));
        assert!(text.starts_with(r#"{"authority":"live","candidate_pid":null,"candidate_start_time_ticks":null,"hibernation_generation":0,"manifest_sha256":"","operation_id":"op-1","operation_kind":"initialize","recovery_reason":"","revision":0,"sandbox_generation":1,"sandbox_id":"sb-1","sentry_pid":4242,"sentry_start_time_ticks":987654,"spec_sha256":"aaaa"#));
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        // A replay (another sentry pid) returns the committed record unchanged.
        let again = store.initialize_running("sb-1", 1, &spec, "op-1", 1, 1).unwrap();
        assert_eq!(again, first);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        // Another incarnation's spec conflicts.
        assert!(matches!(
            store.initialize_running("sb-1", 1, &"b".repeat(64), "op-1", 1, 1),
            Err(JournalError::Conflict(_))
        ));
        assert!(std::fs::read_dir(root.join("journals")).unwrap().all(|e| !e.unwrap().file_name().to_string_lossy().ends_with(".tmp")));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn identities_are_validated() {
        let (store, root) = store();
        assert!(store.initialize_running("../x", 1, &"a".repeat(64), "op", 1, 1).is_err());
        assert!(store.initialize_running("sb", 0, &"a".repeat(64), "op", 1, 1).is_err());
        assert!(store.initialize_running("sb", 1, "short", "op", 1, 1).is_err());
        let _ = std::fs::remove_dir_all(root);
    }
}
