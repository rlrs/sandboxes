//! The per-incarnation lifecycle journal (sandboxes/hibernation.py,
//! `HibernationJournalStore`): one canonical-JSON record per sandbox generation.
//! Phase 1 writes only the running record a create commits; every later
//! transition stays with the Python agent, which reads these files unchanged.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use crate::fsutil::{FileLock, atomic_write, ensure_private_dir, read_owned_file};
use crate::storage::canonical_json;

pub const SCHEMA_VERSION: u64 = 1;
pub const MAX_JSON_BYTES: u64 = 1024 * 1024;

const KEYS: [&str; 17] = [
    "authority",
    "candidate_pid",
    "candidate_start_time_ticks",
    "hibernation_generation",
    "manifest_sha256",
    "operation_id",
    "operation_kind",
    "recovery_reason",
    "revision",
    "sandbox_generation",
    "sandbox_id",
    "sentry_pid",
    "sentry_start_time_ticks",
    "spec_sha256",
    "state",
    "updated_ns",
    "version",
];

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

    pub fn load(&self, sandbox_id: &str, generation: u64) -> Result<Option<Map<String, Value>>, JournalError> {
        let (path, _) = self.paths(sandbox_id, generation)?;
        load_record(&path)
    }

    /// Commit the running record of a just-started sandbox. Idempotent: a
    /// record of the same incarnation is returned unchanged, never rewritten.
    pub fn initialize_running(
        &self,
        sandbox_id: &str,
        generation: u64,
        spec_sha256: &str,
        operation_id: &str,
        sentry_pid: u64,
        sentry_start_time_ticks: u64,
    ) -> Result<Map<String, Value>, JournalError> {
        if !is_digest(spec_sha256) || !is_safe_id(operation_id) || sentry_pid == 0 || sentry_start_time_ticks == 0 {
            return Err(JournalError::Invalid("invalid running journal record".into()));
        }
        let (path, lock_path) = self.paths(sandbox_id, generation)?;
        ensure_private_dir(&self.root)?;
        let _lock = FileLock::acquire(&lock_path, true)?;
        if let Some(existing) = load_record(&path)? {
            let same = existing["sandbox_id"] == json!(sandbox_id)
                && existing["sandbox_generation"] == json!(generation)
                && existing["spec_sha256"] == json!(spec_sha256);
            if !same {
                return Err(JournalError::Conflict(
                    "hibernation journal belongs to another sandbox incarnation".into(),
                ));
            }
            return Ok(existing);
        }
        let updated_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| JournalError::Invalid("clock before epoch".into()))?
            .as_nanos() as u64;
        let record = json!({
            "authority": "live",
            "candidate_pid": null,
            "candidate_start_time_ticks": null,
            "hibernation_generation": 0,
            "manifest_sha256": "",
            "operation_id": operation_id,
            "operation_kind": "initialize",
            "recovery_reason": "",
            "revision": 0,
            "sandbox_generation": generation,
            "sandbox_id": sandbox_id,
            "sentry_pid": sentry_pid,
            "sentry_start_time_ticks": sentry_start_time_ticks,
            "spec_sha256": spec_sha256,
            "state": "running",
            "updated_ns": updated_ns,
            "version": SCHEMA_VERSION,
        });
        let mut bytes = canonical_json(&record);
        bytes.push(b'\n');
        atomic_write(&path, &bytes)?;
        let Value::Object(record) = record else { unreachable!() };
        Ok(record)
    }

    fn mutate(
        &self,
        sandbox_id: &str,
        generation: u64,
        update: impl FnOnce(Map<String, Value>) -> Result<Map<String, Value>, JournalError>,
    ) -> Result<Map<String, Value>, JournalError> {
        let (path, lock_path) = self.paths(sandbox_id, generation)?;
        ensure_private_dir(&self.root)?;
        let _lock = FileLock::acquire(&lock_path, true)?;
        let Some(existing) = load_record(&path)? else {
            return Err(JournalError::Conflict("hibernation journal does not exist".into()));
        };
        let next = update(existing)?;
        let mut bytes = canonical_json(&Value::Object(next.clone()));
        bytes.push(b'\n');
        atomic_write(&path, &bytes)?;
        Ok(next)
    }

    /// `begin_hibernate`: running (live) -> hibernating (live), bumping hibernation_generation.
    pub fn begin_hibernate(
        &self,
        sandbox_id: &str,
        generation: u64,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<Map<String, Value>, JournalError> {
        if !is_safe_id(operation_id) {
            return Err(JournalError::Invalid("invalid operation id".into()));
        }
        self.mutate(sandbox_id, generation, |mut rec| {
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let op_kind = rec.get("operation_kind").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if op_kind == "hibernate"
                && op_id == operation_id
                && matches!(state, "hibernating" | "parked" | "recovery_required")
            {
                return Ok(rec);
            }
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            let auth = rec.get("authority").and_then(Value::as_str).unwrap_or("");
            if state != "running" || auth != "live" {
                return Err(JournalError::Conflict("sandbox is not running".into()));
            }
            let next_hib = rec.get("hibernation_generation").and_then(Value::as_u64).unwrap_or(0) + 1;
            rec.insert("state".into(), json!("hibernating"));
            rec.insert("operation_kind".into(), json!("hibernate"));
            rec.insert("operation_id".into(), json!(operation_id));
            rec.insert("hibernation_generation".into(), json!(next_hib));
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `mark_sentry_reaped`: hibernating (live) -> hibernating (pending).
    pub fn mark_sentry_reaped(
        &self,
        sandbox_id: &str,
        generation: u64,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<Map<String, Value>, JournalError> {
        self.mutate(sandbox_id, generation, |mut rec| {
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let auth = rec.get("authority").and_then(Value::as_str).unwrap_or("");
            let op_kind = rec.get("operation_kind").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if op_kind != "hibernate" || op_id != operation_id {
                return Err(JournalError::Conflict("hibernation operation mismatch".into()));
            }
            if state == "hibernating" && auth == "pending" {
                return Ok(rec);
            }
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            if state != "hibernating" || auth != "live" {
                return Err(JournalError::Conflict("sentry can only be reaped from live hibernating state".into()));
            }
            rec.insert("authority".into(), json!("pending"));
            rec.insert("sentry_pid".into(), Value::Null);
            rec.insert("sentry_start_time_ticks".into(), Value::Null);
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `commit_parked`: hibernating (pending) -> parked (parked).
    pub fn commit_parked(
        &self,
        sandbox_id: &str,
        generation: u64,
        manifest_sha256: &str,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<Map<String, Value>, JournalError> {
        if !is_digest(manifest_sha256) {
            return Err(JournalError::Invalid("invalid manifest sha256".into()));
        }
        self.mutate(sandbox_id, generation, |mut rec| {
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let auth = rec.get("authority").and_then(Value::as_str).unwrap_or("");
            let op_kind = rec.get("operation_kind").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if op_kind != "hibernate" || op_id != operation_id {
                return Err(JournalError::Conflict("hibernation operation mismatch".into()));
            }
            if state == "parked" && rec.get("manifest_sha256").and_then(Value::as_str) == Some(manifest_sha256) {
                return Ok(rec);
            }
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            if state != "hibernating" || auth != "pending" {
                return Err(JournalError::Conflict("park can only commit after the sentry is reaped".into()));
            }
            rec.insert("state".into(), json!("parked"));
            rec.insert("authority".into(), json!("parked"));
            rec.insert("manifest_sha256".into(), json!(manifest_sha256));
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `begin_restore`: parked (parked) -> restoring (parked).
    pub fn begin_restore(
        &self,
        sandbox_id: &str,
        generation: u64,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<Map<String, Value>, JournalError> {
        if !is_safe_id(operation_id) {
            return Err(JournalError::Invalid("invalid operation id".into()));
        }
        self.mutate(sandbox_id, generation, |mut rec| {
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let op_kind = rec.get("operation_kind").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if op_kind == "restore"
                && op_id == operation_id
                && matches!(state, "restoring" | "running" | "recovery_required")
            {
                return Ok(rec);
            }
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            let auth = rec.get("authority").and_then(Value::as_str).unwrap_or("");
            if state != "parked" || auth != "parked" {
                return Err(JournalError::Conflict("sandbox is not parked".into()));
            }
            rec.insert("state".into(), json!("restoring"));
            rec.insert("operation_kind".into(), json!("restore"));
            rec.insert("operation_id".into(), json!(operation_id));
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `mark_candidate`: restoring (parked) -> restoring (candidate).
    pub fn mark_candidate(
        &self,
        sandbox_id: &str,
        generation: u64,
        operation_id: &str,
        expected_revision: i64,
        candidate_pid: u64,
        candidate_ticks: u64,
    ) -> Result<Map<String, Value>, JournalError> {
        self.mutate(sandbox_id, generation, |mut rec| {
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if state != "restoring" || op_id != operation_id {
                return Err(JournalError::Conflict("sandbox is not restoring".into()));
            }
            rec.insert("authority".into(), json!("candidate"));
            rec.insert("candidate_pid".into(), json!(candidate_pid));
            rec.insert("candidate_start_time_ticks".into(), json!(candidate_ticks));
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `commit_running`: restoring (candidate) -> running (live).
    pub fn commit_running(
        &self,
        sandbox_id: &str,
        generation: u64,
        operation_id: &str,
        expected_revision: i64,
        sentry_pid: u64,
        sentry_start_time_ticks: u64,
    ) -> Result<Map<String, Value>, JournalError> {
        self.mutate(sandbox_id, generation, |mut rec| {
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let auth = rec.get("authority").and_then(Value::as_str).unwrap_or("");
            let op_kind = rec.get("operation_kind").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if op_kind != "restore" || op_id != operation_id {
                return Err(JournalError::Conflict("restore operation mismatch".into()));
            }
            if state == "running"
                && rec.get("sentry_pid").and_then(Value::as_u64) == Some(sentry_pid)
                && rec.get("sentry_start_time_ticks").and_then(Value::as_u64) == Some(sentry_start_time_ticks)
            {
                return Ok(rec);
            }
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            if state != "restoring" || auth != "candidate" {
                return Err(JournalError::Conflict("running can only commit from a verified restore candidate".into()));
            }
            rec.insert("state".into(), json!("running"));
            rec.insert("authority".into(), json!("live"));
            rec.insert("sentry_pid".into(), json!(sentry_pid));
            rec.insert("sentry_start_time_ticks".into(), json!(sentry_start_time_ticks));
            rec.insert("candidate_pid".into(), Value::Null);
            rec.insert("candidate_start_time_ticks".into(), Value::Null);
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `rollback_hibernate`: hibernating (live) -> running (live) when checkpoint failed before COMPLETE.
    pub fn rollback_hibernate(
        &self,
        sandbox_id: &str,
        generation: u64,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<Map<String, Value>, JournalError> {
        self.mutate(sandbox_id, generation, |mut rec| {
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if state != "hibernating" || op_id != operation_id {
                return Err(JournalError::Conflict("cannot rollback non-hibernating journal".into()));
            }
            rec.insert("state".into(), json!("running"));
            rec.insert("authority".into(), json!("live"));
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `rollback_restore`: restoring -> parked (artifact) when restore failed before RUNNING committed.
    pub fn rollback_restore(
        &self,
        sandbox_id: &str,
        generation: u64,
        operation_id: &str,
        expected_revision: i64,
    ) -> Result<Map<String, Value>, JournalError> {
        self.mutate(sandbox_id, generation, |mut rec| {
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            let state = rec.get("state").and_then(Value::as_str).unwrap_or("");
            let op_id = rec.get("operation_id").and_then(Value::as_str).unwrap_or("");
            if state != "restoring" || op_id != operation_id {
                return Err(JournalError::Conflict("cannot rollback non-restoring journal".into()));
            }
            rec.insert("state".into(), json!("parked"));
            rec.insert("authority".into(), json!("artifact"));
            rec.insert("candidate_pid".into(), Value::Null);
            rec.insert("candidate_start_time_ticks".into(), Value::Null);
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// `quarantine`: move a broken journal to `recovery_required`.
    pub fn quarantine(
        &self,
        sandbox_id: &str,
        generation: u64,
        reason: &str,
        expected_revision: i64,
    ) -> Result<Map<String, Value>, JournalError> {
        self.mutate(sandbox_id, generation, |mut rec| {
            let rev = rec.get("revision").and_then(Value::as_i64).unwrap_or(-1);
            if rev != expected_revision {
                return Err(JournalError::Conflict("hibernation journal revision mismatch".into()));
            }
            rec.insert("state".into(), json!("recovery_required"));
            rec.insert("recovery_reason".into(), json!(reason));
            rec.insert("revision".into(), json!(rev + 1));
            rec.insert("updated_ns".into(), json!(now_ns()));
            Ok(rec)
        })
    }

    /// Remove a confirmed-dead sandbox's journal, fenced by `expected_revision`.
    pub fn remove(&self, sandbox_id: &str, generation: u64, expected_revision: i64) -> Result<(), JournalError> {
        let (path, lock_path) = self.paths(sandbox_id, generation)?;
        if !self.root.exists() {
            return Ok(());
        }
        let _lock = FileLock::acquire(&lock_path, true)?;
        let Some(existing) = load_record(&path)? else {
            return Ok(());
        };
        let revision = existing.get("revision").and_then(Value::as_i64);
        if revision != Some(expected_revision) {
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

fn load_record(path: &Path) -> Result<Option<Map<String, Value>>, JournalError> {
    let Some(bytes) = read_owned_file(path, MAX_JSON_BYTES)? else { return Ok(None) };
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| JournalError::Invalid("hibernation journal is not valid JSON".into()))?;
    let Value::Object(record) = value else {
        return Err(JournalError::Invalid("hibernation journal must be a JSON object".into()));
    };
    if record.len() != KEYS.len() || KEYS.iter().any(|key| !record.contains_key(*key)) {
        return Err(JournalError::Invalid("hibernation journal has unexpected keys".into()));
    }
    if record["version"] != json!(SCHEMA_VERSION) {
        return Err(JournalError::Invalid("unsupported hibernation journal version".into()));
    }
    Ok(Some(record))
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
