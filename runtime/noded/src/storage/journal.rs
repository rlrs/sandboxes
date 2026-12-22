//! Durable SQLite WAL storage journal (exact schema v4, `PRAGMA synchronous = FULL`)
//! with a dedicated group-commit writer thread (1 fsync per burst).

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value};

use super::{
    StorageError, VolumeOwner, VolumeRecord, VolumeState, canonical_json, now_ns, request_sha256,
};

pub const JOURNAL_APPLICATION_ID: i32 = 0x5543_5342;
pub const JOURNAL_SCHEMA_VERSION: i32 = 4;

const ACTIVE_CAPACITY_STATES_SQL: &str = "'creating','acquiring','mounted','sealing','preparing_capture','capture_prepared','sealed','releasing','released','publishing','deleting','error'";

const INIT_SCHEMA: &str = "
BEGIN IMMEDIATE;
CREATE TABLE volumes (
    volume_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    virtual_size INTEGER NOT NULL,
    accounting_id INTEGER NOT NULL UNIQUE CHECK(accounting_id > 0),
    record_json TEXT NOT NULL,
    charged_bytes INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE operations (
    operation_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    request_sha256 TEXT NOT NULL,
    volume_id TEXT NOT NULL,
    status TEXT NOT NULL,
    error TEXT NOT NULL DEFAULT ''
);
CREATE TABLE counters (
    name TEXT PRIMARY KEY,
    next_value INTEGER NOT NULL CHECK(next_value > 0)
);
INSERT INTO counters (name, next_value) VALUES ('accounting_id', 200000);
CREATE TABLE retired_devices (
    owner_id TEXT PRIMARY KEY,
    device_id INTEGER NOT NULL,
    volume_id TEXT NOT NULL,
    virtual_size INTEGER NOT NULL CHECK(virtual_size > 0)
);
PRAGMA application_id = 1430475586;
PRAGMA user_version = 4;
COMMIT;
";

#[derive(Debug, Clone)]
pub enum ReserveOutcome {
    Reserved(VolumeRecord),
    Replayed(VolumeRecord),
}

#[derive(Debug, Clone)]
pub struct RetiredDevice {
    pub owner_id: String,
    pub device_id: i64,
    pub volume_id: String,
    pub virtual_size: u64,
}

type WriteOp = Box<dyn FnOnce(&Connection) -> Result<(), StorageError> + Send>;

struct BatchMetrics {
    commits: AtomicU64,
    items: AtomicU64,
    max_batch: AtomicU64,
    commit_ms_total: AtomicU64,
    commit_ms_max: AtomicU64,
}

impl Default for BatchMetrics {
    fn default() -> Self {
        Self {
            commits: AtomicU64::new(0),
            items: AtomicU64::new(0),
            max_batch: AtomicU64::new(0),
            commit_ms_total: AtomicU64::new(0),
            commit_ms_max: AtomicU64::new(0),
        }
    }
}

pub struct StorageJournal {
    path: PathBuf,
    inode_id: (u64, u64),
    read_pool: Mutex<Vec<Connection>>,
    writer_tx: mpsc::Sender<(WriteOp, mpsc::Sender<Result<(), StorageError>>)>,
    batch_metrics: Arc<BatchMetrics>,
}

impl StorageJournal {
    pub fn open(path: PathBuf) -> Result<Self, StorageError> {
        if !path.is_absolute() {
            return Err(StorageError::Node("storage-native journal path must be absolute".into()));
        }
        let parent = path.parent().ok_or_else(|| StorageError::Node("invalid journal path".into()))?;
        fs::create_dir_all(parent).map_err(|e| StorageError::Node(format!("create journal dir: {e}")))?;
        let meta = fs::metadata(parent).map_err(|e| StorageError::Node(format!("stat journal dir: {e}")))?;
        if meta.permissions().mode() & 0o022 != 0 {
            // Tighten if we own it; fail if still group/world writable.
            let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
            let after = fs::metadata(parent).map_err(|e| StorageError::Node(format!("stat journal dir: {e}")))?;
            if after.permissions().mode() & 0o022 != 0 {
                return Err(StorageError::Node("storage-native journal parent cannot be group/world writable".into()));
            }
        }
        let conn = connect_sqlite(&path)?;
        let app_id: i32 = conn.query_row("PRAGMA application_id", [], |r| r.get(0)).map_err(sql_err)?;
        let user_ver: i32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).map_err(sql_err)?;
        if app_id == 0 && user_ver == 0 {
            let count: i64 = conn
                .query_row("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'", [], |r| r.get(0))
                .map_err(sql_err)?;
            if count > 0 {
                return Err(StorageError::Node("storage-native journal schema is incompatible".into()));
            }
            conn.execute_batch(INIT_SCHEMA).map_err(sql_err)?;
        } else if app_id != JOURNAL_APPLICATION_ID || user_ver != JOURNAL_SCHEMA_VERSION {
            return Err(StorageError::Node(format!(
                "storage-native journal schema version {user_ver} (app_id={app_id}) is unsupported"
            )));
        }
        verify_schema_and_data(&conn)?;
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS volumes_live_inventory ON volumes(volume_id) WHERE state != 'deleted';
             CREATE INDEX IF NOT EXISTS volumes_live_charges ON volumes(state, volume_id, charged_bytes) WHERE state != 'deleted';
             CREATE INDEX IF NOT EXISTS retired_devices_volume ON retired_devices(volume_id);",
        )
        .map_err(sql_err)?;
        let info = fs::metadata(&path).map_err(|e| StorageError::Node(format!("stat journal: {e}")))?;
        let inode_id = (info.dev(), info.ino());
        let batch_metrics = Arc::new(BatchMetrics::default());
        let (writer_tx, writer_rx) = mpsc::channel::<(WriteOp, mpsc::Sender<Result<(), StorageError>>)>();

        let writer_path = path.clone();
        let metrics_clone = batch_metrics.clone();
        thread::Builder::new()
            .name("storage-journal-writer".into())
            .spawn(move || run_writer_loop(writer_path, inode_id, writer_rx, metrics_clone))
            .map_err(|e| StorageError::Node(format!("spawn journal writer: {e}")))?;

        Ok(Self {
            path,
            inode_id,
            read_pool: Mutex::new(vec![conn]),
            writer_tx,
            batch_metrics,
        })
    }

    fn check_identity(&self) -> Result<(), StorageError> {
        let info = fs::metadata(&self.path).map_err(|e| StorageError::Node(format!("journal missing: {e}")))?;
        if (info.dev(), info.ino()) != self.inode_id {
            return Err(StorageError::Node("storage journal file was replaced".into()));
        }
        Ok(())
    }

    fn with_read<T>(&self, f: impl FnOnce(&Connection) -> Result<T, StorageError>) -> Result<T, StorageError> {
        self.check_identity()?;
        let conn = {
            let mut pool = self.read_pool.lock().unwrap();
            pool.pop()
        };
        let conn = match conn {
            Some(c) => c,
            None => connect_sqlite(&self.path)?,
        };
        let res = f(&conn);
        if res.is_ok() {
            let mut pool = self.read_pool.lock().unwrap();
            if pool.len() < 16 {
                pool.push(conn);
            }
        }
        res
    }

    fn write_tx<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, StorageError> {
        let result_slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let slot_for_op = result_slot.clone();
        let op: WriteOp = Box::new(move |conn| {
            let val = f(conn)?;
            *slot_for_op.lock().unwrap() = Some(val);
            Ok(())
        });
        let (reply_tx, reply_rx) = mpsc::channel();
        self.writer_tx
            .send((op, reply_tx))
            .map_err(|_| StorageError::Node("storage journal writer stopped".into()))?;
        reply_rx
            .recv()
            .map_err(|_| StorageError::Node("storage journal writer disconnected".into()))??;
        let val = result_slot
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| StorageError::Node("storage journal write produced no result".into()))?;
        Ok(val)
    }

    pub fn batch_metrics(&self) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("sqlite_batch_commits".into(), Value::from(self.batch_metrics.commits.load(Ordering::Relaxed)));
        m.insert("sqlite_batch_items".into(), Value::from(self.batch_metrics.items.load(Ordering::Relaxed)));
        m.insert("sqlite_batch_max_size".into(), Value::from(self.batch_metrics.max_batch.load(Ordering::Relaxed)));
        m.insert("sqlite_batch_commit_ms_total".into(), Value::from(self.batch_metrics.commit_ms_total.load(Ordering::Relaxed)));
        m.insert("sqlite_batch_commit_ms_max".into(), Value::from(self.batch_metrics.commit_ms_max.load(Ordering::Relaxed)));
        m
    }

    pub fn load(&self, volume_id: &str) -> Result<Option<VolumeRecord>, StorageError> {
        self.with_read(|conn| load_opt(conn, volume_id))
    }

    pub fn list(&self) -> Result<Vec<VolumeRecord>, StorageError> {
        self.with_read(|conn| {
            let mut stmt = conn
                .prepare("SELECT volume_id, state, virtual_size, accounting_id, record_json FROM volumes ORDER BY volume_id")
                .map_err(sql_err)?;
            let rows = stmt
                .query_map([], decode_row)
                .map_err(sql_err)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(sql_err)??);
            }
            Ok(out)
        })
    }

    pub fn metrics_inventory(&self) -> Result<(Vec<VolumeRecord>, u64), StorageError> {
        self.with_read(|conn| {
            let total: i64 = conn.query_row("SELECT COUNT(*) FROM volumes", [], |r| r.get(0)).map_err(sql_err)?;
            let mut stmt = conn
                .prepare("SELECT volume_id, state, virtual_size, accounting_id, record_json FROM volumes WHERE state != 'deleted'")
                .map_err(sql_err)?;
            let rows = stmt.query_map([], decode_row).map_err(sql_err)?;
            let mut live = Vec::new();
            for r in rows {
                live.push(r.map_err(sql_err)??);
            }
            Ok((live, total.max(0) as u64))
        })
    }

    pub fn is_failed_snapshot_mount(&self, record: &VolumeRecord) -> Result<bool, StorageError> {
        self.with_read(|conn| {
            let row: Option<(String, String)> = conn
                .query_row(
                    "SELECT kind, status FROM operations WHERE operation_id = ?1 AND volume_id = ?2",
                    params![&record.operation_id, &record.volume_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(sql_err)?;
            Ok(matches!(row, Some((k, s)) if k == "MountSnapshotCow" && s == "failed"))
        })
    }

    pub fn reserve_create(
        &self,
        request: Value,
        mut record: VolumeRecord,
        hard_capacity_bytes: u64,
    ) -> Result<ReserveOutcome, StorageError> {
        let req_sha = request_sha256(&request);
        self.write_tx(move |conn| {
            if let Some(replayed) = check_replay(conn, &record.operation_id, "CreateVolume", &req_sha)? {
                return Ok(ReserveOutcome::Replayed(replayed));
            }
            let exists: Option<i64> = conn
                .query_row("SELECT 1 FROM volumes WHERE volume_id = ?1", [&record.volume_id], |r| r.get(0))
                .optional()
                .map_err(sql_err)?;
            if exists.is_some() {
                return Err(StorageError::Conflict("volume_id already exists".into()));
            }
            let reserved = active_reserved_bytes(conn, "")? + retired_bytes(conn)?;
            if reserved.saturating_add(record.charged_bytes()) > hard_capacity_bytes {
                return Err(StorageError::Capacity("storage-native hard capacity is exhausted".into()));
            }
            record.accounting_id = allocate_accounting_id(conn)?;
            insert_operation(conn, &record.operation_id, "CreateVolume", &req_sha, &record.volume_id)?;
            upsert_record(conn, &record)?;
            Ok(ReserveOutcome::Reserved(record))
        })
    }

    pub fn reserve_import(
        &self,
        request: Value,
        mut record: VolumeRecord,
    ) -> Result<ReserveOutcome, StorageError> {
        let req_sha = request_sha256(&request);
        self.write_tx(move |conn| {
            if let Some(replayed) = check_replay(conn, &record.operation_id, "AcquireSnapshot", &req_sha)? {
                return Ok(ReserveOutcome::Replayed(replayed));
            }
            if let Some(existing) = load_opt(conn, &record.volume_id)? {
                if existing.state != VolumeState::Deleted
                    || existing.sandbox_id != record.sandbox_id
                    || existing.sandbox_generation != record.sandbox_generation
                    || existing.virtual_size != record.virtual_size
                {
                    return Err(StorageError::Conflict("volume_id already exists".into()));
                }
                record.revision = existing.revision + 1;
                record.accounting_id = existing.accounting_id;
            } else {
                record.accounting_id = allocate_accounting_id(conn)?;
            }
            insert_operation(conn, &record.operation_id, "AcquireSnapshot", &req_sha, &record.volume_id)?;
            upsert_record(conn, &record)?;
            Ok(ReserveOutcome::Reserved(record))
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn begin_transition(
        &self,
        request: Value,
        operation_id: String,
        kind: String,
        owner: VolumeOwner,
        expected_revision: i64,
        allowed_states: &'static [VolumeState],
        next_state: VolumeState,
        reserve_capacity: bool,
        hard_capacity_bytes: u64,
        complete: bool,
    ) -> Result<ReserveOutcome, StorageError> {
        let req_sha = request_sha256(&request);
        self.write_tx(move |conn| {
            if let Some(replayed) = check_replay(conn, &operation_id, &kind, &req_sha)? {
                return Ok(ReserveOutcome::Replayed(replayed));
            }
            let record = load_req(conn, &owner.volume_id)?;
            fence(&record, &owner, expected_revision, allowed_states)?;
            if reserve_capacity {
                let reserved = active_reserved_bytes(conn, &record.volume_id)? + retired_bytes(conn)?;
                if reserved.saturating_add(record.charged_bytes()) > hard_capacity_bytes {
                    return Err(StorageError::Capacity("storage-native hard capacity is exhausted".into()));
                }
            }
            let mut pending = record;
            pending.revision += 1;
            pending.state = next_state;
            pending.operation_id = operation_id.clone();
            pending.error.clear();
            pending.updated_ns = now_ns();
            insert_operation(conn, &operation_id, &kind, &req_sha, &owner.volume_id)?;
            upsert_record(conn, &pending)?;
            if complete {
                conn.execute(
                    "UPDATE operations SET status = 'completed' WHERE operation_id = ?1",
                    [&operation_id],
                )
                .map_err(sql_err)?;
            }
            Ok(ReserveOutcome::Reserved(pending))
        })
    }

    pub fn grow_granted(
        &self,
        owner: VolumeOwner,
        granted_size: u64,
        hard_capacity_bytes: u64,
    ) -> Result<(VolumeRecord, bool), StorageError> {
        self.write_tx(move |conn| {
            let mut record = load_req(conn, &owner.volume_id)?;
            if record.owner() != owner {
                return Err(StorageError::Conflict("storage-native volume belongs to another sandbox incarnation".into()));
            }
            if record.state != VolumeState::Mounted {
                return Err(StorageError::Conflict(format!("storage volume is {}, not mounted", record.state.as_str())));
            }
            if granted_size > record.virtual_size {
                return Err(StorageError::Node("workspace grant exceeds its virtual size".into()));
            }
            if granted_size <= record.granted_size {
                return Ok((record, false));
            }
            record.granted_size = granted_size;
            record.updated_ns = now_ns();
            let reserved = active_reserved_bytes(conn, &record.volume_id)? + retired_bytes(conn)?;
            if reserved.saturating_add(record.charged_bytes()) > hard_capacity_bytes {
                return Err(StorageError::Capacity("storage-native hard capacity is exhausted".into()));
            }
            upsert_record(conn, &record)?;
            Ok((record, true))
        })
    }

    pub fn update_pending(&self, record: VolumeRecord) -> Result<(), StorageError> {
        self.write_tx(move |conn| {
            let current = load_req(conn, &record.volume_id)?;
            if current.revision != record.revision || current.operation_id != record.operation_id {
                return Err(StorageError::Conflict("storage-native pending operation lost its fence".into()));
            }
            upsert_record(conn, &record)?;
            Ok(())
        })
    }

    pub fn finish(&self, record: VolumeRecord) -> Result<(), StorageError> {
        self.complete_op(record.clone(), record, true, true)
    }

    pub fn fail(&self, record: VolumeRecord, error: String) -> Result<(), StorageError> {
        let mut terminal = record.clone();
        terminal.state = VolumeState::Error;
        terminal.error = truncate_str(&error, 4096);
        terminal.updated_ns = now_ns();
        self.complete_op(record, terminal, false, false)
    }

    pub fn fail_transition(
        &self,
        record: VolumeRecord,
        failure_state: VolumeState,
        error: String,
    ) -> Result<VolumeRecord, StorageError> {
        let mut recovered = record.clone();
        recovered.state = failure_state;
        recovered.error = truncate_str(&error, 4096);
        recovered.updated_ns = now_ns();
        self.complete_op(record, recovered.clone(), false, true)?;
        Ok(recovered)
    }

    fn complete_op(
        &self,
        pending: VolumeRecord,
        result: VolumeRecord,
        completed: bool,
        require_pending: bool,
    ) -> Result<(), StorageError> {
        self.write_tx(move |conn| {
            let current = load_req(conn, &pending.volume_id)?;
            if current.revision != pending.revision || current.operation_id != pending.operation_id {
                return Err(StorageError::Conflict("storage-native operation lost its fence".into()));
            }
            upsert_record(conn, &result)?;
            let changed = if completed {
                conn.execute(
                    "UPDATE operations SET status = 'completed' WHERE operation_id = ?1 AND status = 'pending'",
                    [&pending.operation_id],
                )
                .map_err(sql_err)?
            } else {
                conn.execute(
                    "UPDATE operations SET status = 'failed', error = ?1 WHERE operation_id = ?2 AND status = 'pending'",
                    params![&result.error, &pending.operation_id],
                )
                .map_err(sql_err)?
            };
            if require_pending && changed != 1 {
                return Err(StorageError::Conflict("storage-native operation is not pending".into()));
            }
            Ok(())
        })
    }

    pub fn supersede_publication(&self, owner: VolumeOwner) -> Result<VolumeRecord, StorageError> {
        self.write_tx(move |conn| {
            let mut current = load_req(conn, &owner.volume_id)?;
            if current.owner() != owner {
                return Err(StorageError::Conflict("storage-native volume belongs to another owner".into()));
            }
            if current.state != VolumeState::Publishing {
                return Ok(current);
            }
            conn.execute(
                "UPDATE operations SET status = 'failed', error = 'publication superseded by local lifecycle operation' WHERE operation_id = ?1 AND status = 'pending'",
                [&current.operation_id],
            )
            .map_err(sql_err)?;
            current.revision += 1;
            current.state = VolumeState::Released;
            current.error.clear();
            current.updated_ns = now_ns();
            upsert_record(conn, &current)?;
            Ok(current)
        })
    }

    pub fn mark_reconcile_error(&self, record: VolumeRecord, error: &str) -> Result<VolumeRecord, StorageError> {
        let mut updated = record.clone();
        updated.revision += 1;
        updated.state = VolumeState::Error;
        // DiscardFailedMount needs the original failed MountSnapshotCow
        // operation to prove it may discard this workspace on wake rollback.
        if record.state != VolumeState::Acquiring {
            updated.operation_id = format!("reconcile:{}", updated.revision);
        }
        updated.error = truncate_str(error, 4096);
        updated.updated_ns = now_ns();
        let prev_op = record.operation_id.clone();
        let prev_rev = record.revision;
        self.write_tx(move |conn| {
            let current = load_req(conn, &updated.volume_id)?;
            if current.revision != prev_rev {
                return Err(StorageError::Conflict("record changed during reconciliation".into()));
            }
            upsert_record(conn, &updated)?;
            if !prev_op.is_empty() {
                conn.execute(
                    "UPDATE operations SET status = 'failed', error = ?1 WHERE operation_id = ?2 AND status = 'pending'",
                    params![&updated.error, &prev_op],
                )
                .map_err(sql_err)?;
            }
            Ok(updated)
        })
    }

    pub fn retire_device(&self, owner_id: String, device_id: i64, volume_id: String, granted_size: u64) -> Result<(), StorageError> {
        self.write_tx(move |conn| {
            conn.execute(
                "INSERT OR IGNORE INTO retired_devices (owner_id, device_id, volume_id, virtual_size) VALUES (?1, ?2, ?3, ?4)",
                params![owner_id, device_id, volume_id, granted_size as i64],
            )
            .map_err(sql_err)?;
            Ok(())
        })
    }

    pub fn retired_devices(&self) -> Result<Vec<RetiredDevice>, StorageError> {
        self.with_read(|conn| {
            let mut stmt = conn
                .prepare("SELECT owner_id, device_id, volume_id, virtual_size FROM retired_devices")
                .map_err(sql_err)?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(RetiredDevice {
                        owner_id: r.get(0)?,
                        device_id: r.get(1)?,
                        volume_id: r.get(2)?,
                        virtual_size: r.get::<_, i64>(3)?.max(0) as u64,
                    })
                })
                .map_err(sql_err)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(sql_err)?);
            }
            Ok(out)
        })
    }

    pub fn has_retired_devices(&self, volume_id: &str) -> Result<bool, StorageError> {
        self.with_read(|conn| {
            let found: Option<i64> = conn
                .query_row("SELECT 1 FROM retired_devices WHERE volume_id = ?1 LIMIT 1", [volume_id], |r| r.get(0))
                .optional()
                .map_err(sql_err)?;
            Ok(found.is_some())
        })
    }

    pub fn forget_retired_device(&self, owner_id: String) -> Result<(), StorageError> {
        self.write_tx(move |conn| {
            conn.execute("DELETE FROM retired_devices WHERE owner_id = ?1", [owner_id])
                .map_err(sql_err)?;
            Ok(())
        })
    }
}

fn run_writer_loop(
    path: PathBuf,
    inode_id: (u64, u64),
    rx: mpsc::Receiver<(WriteOp, mpsc::Sender<Result<(), StorageError>>)>,
    metrics: Arc<BatchMetrics>,
) {
    let conn = match connect_sqlite(&path) {
        Ok(c) => c,
        Err(_) => return,
    };
    while let Ok(first) = rx.recv() {
        let mut batch = vec![first];
        while batch.len() < 64 {
            match rx.try_recv() {
                Ok(item) => batch.push(item),
                Err(_) => break,
            }
        }
        let inode_ok = fs::metadata(&path)
            .map(|m| (m.dev(), m.ino()) == inode_id)
            .unwrap_or(false);
        if !inode_ok {
            for (_, reply) in batch {
                let _ = reply.send(Err(StorageError::Node("storage journal file was replaced".into())));
            }
            continue;
        }
        let started = Instant::now();
        if let Err(err) = conn.execute_batch("BEGIN IMMEDIATE") {
            let msg = format!("storage journal BEGIN failed: {err}");
            for (_, reply) in batch {
                let _ = reply.send(Err(StorageError::Node(msg.clone())));
            }
            continue;
        }
        let mut replies = Vec::with_capacity(batch.len());
        let mut any_ok = false;
        for (idx, (op, reply_tx)) in batch.into_iter().enumerate() {
            let sp = format!("sp_{idx}");
            let _ = conn.execute_batch(&format!("SAVEPOINT {sp}"));
            match op(&conn) {
                Ok(()) => {
                    let _ = conn.execute_batch(&format!("RELEASE SAVEPOINT {sp}"));
                    any_ok = true;
                    replies.push((reply_tx, Ok(())));
                }
                Err(err) => {
                    let _ = conn.execute_batch(&format!("ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp}"));
                    replies.push((reply_tx, Err(err)));
                }
            }
        }
        let commit_res = if any_ok {
            conn.execute_batch("COMMIT").map_err(sql_err)
        } else {
            let _ = conn.execute_batch("ROLLBACK");
            Ok(())
        };
        let elapsed_ms = started.elapsed().as_millis() as u64;
        if any_ok && commit_res.is_ok() {
            let n = replies.len() as u64;
            metrics.commits.fetch_add(1, Ordering::Relaxed);
            metrics.items.fetch_add(n, Ordering::Relaxed);
            metrics.max_batch.fetch_max(n, Ordering::Relaxed);
            metrics.commit_ms_total.fetch_add(elapsed_ms, Ordering::Relaxed);
            metrics.commit_ms_max.fetch_max(elapsed_ms, Ordering::Relaxed);
        }
        for (reply_tx, op_res) in replies {
            let final_res = match (op_res, &commit_res) {
                (Ok(()), Ok(())) => Ok(()),
                (Ok(()), Err(cerr)) => Err(cerr.clone()),
                (Err(oerr), _) => Err(oerr),
            };
            let _ = reply_tx.send(final_res);
        }
    }
}

fn connect_sqlite(path: &Path) -> Result<Connection, StorageError> {
    let conn = Connection::open(path).map_err(sql_err)?;
    conn.busy_timeout(Duration::from_secs(30)).map_err(sql_err)?;
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;")
        .map_err(sql_err)?;
    Ok(conn)
}

fn verify_schema_and_data(conn: &Connection) -> Result<(), StorageError> {
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
        .map_err(sql_err)?;
    let tables: std::collections::BTreeSet<String> = stmt
        .query_map([], |r| r.get(0))
        .map_err(sql_err)?
        .collect::<Result<_, _>>()
        .map_err(sql_err)?;
    let expected: std::collections::BTreeSet<String> =
        ["volumes", "operations", "counters", "retired_devices"].into_iter().map(String::from).collect();
    if tables != expected {
        return Err(StorageError::Node("storage-native journal schema is incompatible".into()));
    }
    let next_val: i64 = conn
        .query_row("SELECT next_value FROM counters WHERE name = 'accounting_id'", [], |r| r.get(0))
        .map_err(sql_err)?;
    let max_id: i64 = conn
        .query_row("SELECT COALESCE(MAX(accounting_id), 0) FROM volumes", [], |r| r.get(0))
        .map_err(sql_err)?;
    if next_val < 200_000 || next_val <= max_id {
        return Err(StorageError::Node("storage-native accounting ID state is invalid".into()));
    }
    Ok(())
}

fn sql_err(e: rusqlite::Error) -> StorageError {
    StorageError::Node(format!("storage journal sqlite error: {e}"))
}

fn truncate_str(s: &str, max: usize) -> String {
    if s.len() <= max { s.to_string() } else { s.chars().take(max).collect() }
}

fn decode_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Result<VolumeRecord, StorageError>> {
    let vol_id: String = r.get(0)?;
    let state: String = r.get(1)?;
    let vsize: i64 = r.get(2)?;
    let acct: i64 = r.get(3)?;
    let raw: String = r.get(4)?;
    let parsed = VolumeRecord::from_json_str(&raw).and_then(|rec| {
        if rec.volume_id != vol_id || rec.state.as_str() != state || rec.virtual_size as i64 != vsize || rec.accounting_id != acct {
            return Err(StorageError::Node("storage-native volume columns are inconsistent".into()));
        }
        Ok(rec)
    });
    Ok(parsed)
}

fn load_opt(conn: &Connection, volume_id: &str) -> Result<Option<VolumeRecord>, StorageError> {
    conn.query_row(
        "SELECT volume_id, state, virtual_size, accounting_id, record_json FROM volumes WHERE volume_id = ?1",
        [volume_id],
        decode_row,
    )
    .optional()
    .map_err(sql_err)?
    .transpose()
}

fn load_req(conn: &Connection, volume_id: &str) -> Result<VolumeRecord, StorageError> {
    load_opt(conn, volume_id)?.ok_or_else(|| StorageError::Conflict("storage-native volume does not exist".into()))
}

fn check_replay(conn: &Connection, op_id: &str, kind: &str, req_sha: &str) -> Result<Option<VolumeRecord>, StorageError> {
    let row: Option<(String, String, String, String, String)> = conn
        .query_row(
            "SELECT kind, request_sha256, status, error, volume_id FROM operations WHERE operation_id = ?1",
            [op_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()
        .map_err(sql_err)?;
    let Some((k, sha, status, err, vol_id)) = row else {
        return Ok(None);
    };
    if k != kind || sha != req_sha {
        return Err(StorageError::Conflict("operation_id was reused for a different request".into()));
    }
    match status.as_str() {
        "completed" => Ok(Some(load_req(conn, &vol_id)?)),
        "failed" => Err(StorageError::Terminal(if err.is_empty() { "storage operation failed".into() } else { err })),
        _ => Err(StorageError::Pending("operation is pending reconciliation; it will not be replayed blindly".into())),
    }
}

fn fence(record: &VolumeRecord, owner: &VolumeOwner, expected_rev: i64, allowed: &[VolumeState]) -> Result<(), StorageError> {
    if record.sandbox_id != owner.sandbox_id || record.sandbox_generation != owner.sandbox_generation {
        return Err(StorageError::Conflict("storage-native volume belongs to another sandbox incarnation".into()));
    }
    if record.revision != expected_rev {
        return Err(StorageError::RevisionConflict(format!(
            "stale storage revision {expected_rev}; current revision is {}",
            record.revision
        )));
    }
    if !allowed.contains(&record.state) {
        return Err(StorageError::Conflict(format!(
            "storage volume is {}, not an allowed state",
            record.state.as_str()
        )));
    }
    Ok(())
}

fn allocate_accounting_id(conn: &Connection) -> Result<i64, StorageError> {
    let id: i64 = conn
        .query_row("SELECT next_value FROM counters WHERE name = 'accounting_id'", [], |r| r.get(0))
        .map_err(sql_err)?;
    let changed = conn
        .execute("UPDATE counters SET next_value = ?1 WHERE name = 'accounting_id' AND next_value = ?2", params![id + 1, id])
        .map_err(sql_err)?;
    if changed != 1 {
        return Err(StorageError::Conflict("accounting ID allocation lost its fence".into()));
    }
    Ok(id)
}

fn insert_operation(conn: &Connection, op_id: &str, kind: &str, req_sha: &str, volume_id: &str) -> Result<(), StorageError> {
    conn.execute(
        "INSERT INTO operations (operation_id, kind, request_sha256, volume_id, status) VALUES (?1, ?2, ?3, ?4, 'pending')",
        params![op_id, kind, req_sha, volume_id],
    )
    .map_err(sql_err)?;
    Ok(())
}

fn upsert_record(conn: &Connection, record: &VolumeRecord) -> Result<(), StorageError> {
    if record.accounting_id <= 0 {
        return Err(StorageError::Node("journaled storage volumes require a positive accounting ID".into()));
    }
    let json_bytes = canonical_json(&record.to_json_value());
    let json_str = String::from_utf8(json_bytes).map_err(|e| StorageError::Node(e.to_string()))?;
    conn.execute(
        "INSERT INTO volumes (volume_id, state, virtual_size, accounting_id, record_json, charged_bytes)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(volume_id) DO UPDATE SET
           state = excluded.state,
           virtual_size = excluded.virtual_size,
           accounting_id = excluded.accounting_id,
           record_json = excluded.record_json,
           charged_bytes = excluded.charged_bytes",
        params![
            record.volume_id,
            record.state.as_str(),
            record.virtual_size as i64,
            record.accounting_id,
            json_str,
            record.charged_bytes() as i64,
        ],
    )
    .map_err(sql_err)?;
    Ok(())
}

fn active_reserved_bytes(conn: &Connection, exclude_volume_id: &str) -> Result<u64, StorageError> {
    let sql = format!(
        "SELECT COALESCE(SUM(charged_bytes), 0) FROM volumes WHERE state != 'deleted' AND state IN ({ACTIVE_CAPACITY_STATES_SQL}) AND volume_id != ?1"
    );
    let val: i64 = conn.query_row(&sql, [exclude_volume_id], |r| r.get(0)).map_err(sql_err)?;
    Ok(val.max(0) as u64)
}

fn retired_bytes(conn: &Connection) -> Result<u64, StorageError> {
    let val: i64 = conn
        .query_row("SELECT COALESCE(SUM(virtual_size), 0) FROM retired_devices", [], |r| r.get(0))
        .map_err(sql_err)?;
    Ok(val.max(0) as u64)
}
