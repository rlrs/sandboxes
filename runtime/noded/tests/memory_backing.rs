//! The memory-backing allocator against temporary journals, and against the
//! Python agent's own `MemoryBackingStore` on the same files.

use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rusqlite::Connection;
use rusqlite::types::Value as SqlValue;
use serde_json::{Value, json};
use ucloud_noded::memory_backing::{
    ActiveMode, MemoryBackingConfig, MemoryBackingError, MemoryBackingRef, MemoryBackingStore, MemoryQuota,
    Result, XfsMemoryQuota, fsxattr, FS_XFLAG_PROJINHERIT, MARKER,
};

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn temp_dir() -> TempDir {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "noded-memory-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&path);
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    TempDir(path)
}

/// Python's tests' FakeQuota: projects by path; `strict` rejects a path it did
/// not provision (a Python-provisioned one is unknown to this process).
#[derive(Clone, Default)]
struct FakeQuota {
    projects: Arc<Mutex<HashMap<PathBuf, (i64, i64)>>>,
    provisions: Arc<AtomicUsize>,
    fail: Arc<AtomicBool>,
    strict: bool,
}

impl MemoryQuota for FakeQuota {
    fn validate_root(&mut self, _root: &Path) -> Result<()> {
        Ok(())
    }

    fn validate_active_root(&self, _active_root: &Path, _ram_swappable: bool) -> Result<()> {
        Ok(())
    }

    fn provision(&self, path: &Path, project_id: i64, limit_bytes: i64) -> Result<()> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(MemoryBackingError::Command { argv: vec!["xfs_quota".into()], status: Some(1), stderr: "quota failed".into() });
        }
        self.provisions.fetch_add(1, Ordering::SeqCst);
        self.projects.lock().unwrap().insert(path.to_path_buf(), (project_id, limit_bytes));
        self.validate_project(path, project_id)
    }

    fn validate_project(&self, path: &Path, project_id: i64) -> Result<()> {
        match self.projects.lock().unwrap().get(path) {
            Some((actual, _)) if *actual != project_id => Err(MemoryBackingError::Backing("project changed".into())),
            None if self.strict => Err(MemoryBackingError::Backing("project changed".into())),
            _ => Ok(()),
        }
    }
}

struct Node {
    dir: TempDir,
    capacity: u64,
    ram: bool,
}

impl Node {
    fn new(capacity: u64, ram: bool) -> Node {
        let dir = temp_dir();
        if ram {
            fs::DirBuilder::new().mode(0o700).create(dir.0.join("ram")).unwrap();
        }
        Node { dir, capacity, ram }
    }

    fn root(&self) -> PathBuf {
        self.dir.0.join("disk")
    }

    fn journal(&self) -> PathBuf {
        self.dir.0.join("state").join("memory-backing.sqlite")
    }

    fn ram_root(&self) -> PathBuf {
        self.dir.0.join("ram")
    }

    fn config(&self) -> MemoryBackingConfig {
        MemoryBackingConfig {
            root: self.root(),
            journal: self.journal(),
            hard_capacity_bytes: self.capacity,
            active_root: self.ram.then(|| self.ram_root()),
            ram_swappable: false,
        }
    }

    fn open(&self, quota: &FakeQuota) -> Result<MemoryBackingStore> {
        MemoryBackingStore::open(self.config(), Box::new(quota.clone()))
    }

    fn sql(&self) -> Connection {
        Connection::open(self.journal()).unwrap()
    }
}

fn reference(sandbox_id: &str, quota_bytes: u64) -> MemoryBackingRef {
    MemoryBackingRef::new(format!("{sandbox_id}.sandbox-1"), quota_bytes).unwrap()
}

fn row(node: &Node, allocation_id: &str) -> Vec<SqlValue> {
    node.sql()
        .query_row("SELECT * FROM allocations WHERE allocation_id=?", [allocation_id], |r| {
            (0..8).map(|i| r.get(i)).collect()
        })
        .unwrap()
}

fn counter(node: &Node) -> i64 {
    node.sql().query_row("SELECT value FROM counter", [], |r| r.get(0)).unwrap()
}

fn mode(path: &Path) -> u32 {
    fs::symlink_metadata(path).unwrap().permissions().mode() & 0o7777
}

fn message<T>(result: Result<T>) -> String {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn prepare_claims_marks_and_provisions_once() {
    let node = Node::new(16384, false);
    let quota = FakeQuota::default();
    let store = node.open(&quota).unwrap();
    let r = reference("sb-1", 8192);
    let lease = store.prepare(&r, "sb-1", 1, Some(4096)).unwrap();
    assert_eq!((lease.project_id, lease.active_mode), (600000, ActiveMode::File));
    assert_eq!(lease.path, node.root().join("sb-1.sandbox-1"));
    assert_eq!(
        row(&node, "sb-1.sandbox-1"),
        vec![
            SqlValue::Text("sb-1.sandbox-1".into()),
            SqlValue::Text("sb-1".into()),
            SqlValue::Integer(1),
            SqlValue::Integer(600000),
            SqlValue::Integer(8192),
            SqlValue::Text("ready".into()),
            SqlValue::Text("file".into()),
            SqlValue::Integer(4096),
        ]
    );
    assert_eq!(counter(&node), 600001);
    let marker = lease.path.join(MARKER);
    assert_eq!(
        fs::read_to_string(&marker).unwrap(),
        r#"{"allocation_id": "sb-1.sandbox-1", "project_id": 600000, "quota_bytes": 8192, "sandbox_generation": 1, "sandbox_id": "sb-1", "version": 1}"#
    );
    assert_eq!((mode(&lease.path), mode(&marker)), (0o700, 0o600));
    assert_eq!(quota.projects.lock().unwrap()[&lease.path], (600000, 4096));
    assert_eq!(store.active_mode("sb-1", 1), Some(ActiveMode::File));

    // A ready allocation is validated, not re-provisioned; the claim is reused.
    assert_eq!(store.prepare(&r, "sb-1", 1, Some(8192)).unwrap(), lease);
    assert_eq!(store.require(&r, "sb-1", 1).unwrap(), lease);
    assert_eq!((quota.provisions.load(Ordering::SeqCst), counter(&node)), (1, 600001));

    let second = store.prepare(&reference("sb-2", 8192), "sb-2", 1, None).unwrap();
    assert_eq!(second.project_id, 600001);
}

#[test]
fn prepare_refuses_foreign_identities_limits_and_capacity() {
    let node = Node::new(16384, false);
    let store = node.open(&FakeQuota::default()).unwrap();
    let r = reference("sb-1", 8192);
    assert_eq!(message(store.prepare(&r, "sb-2", 1, None)), "memory allocation belongs to another incarnation");
    assert_eq!(message(store.prepare(&r, "sb-1", 2, None)), "memory allocation belongs to another incarnation");
    assert_eq!(message(store.prepare(&r, "sb-1", 1, Some(8193))), "memory allocation limit exceeds its ceiling");
    assert_eq!(message(store.prepare(&r, "sb-1", 1, Some(0))), "memory allocation limit exceeds its ceiling");
    store.prepare(&r, "sb-1", 1, None).unwrap();
    let error = store.prepare(&reference("sb-1", 4096), "sb-1", 1, None).unwrap_err();
    assert!(matches!(&error, MemoryBackingError::Backing(m) if m == "memory allocation identity/claim conflicts"));

    // The capacity check counts limits, not ceilings, and inserts nothing on failure.
    store.prepare(&reference("sb-2", 8192), "sb-2", 1, Some(4096)).unwrap();
    assert_eq!(message(store.prepare(&reference("sb-3", 8192), "sb-3", 1, Some(4097))), "memory backing hard capacity exhausted");
    assert_eq!(counter(&node), 600002);
    let rows: i64 = node.sql().query_row("SELECT COUNT(*) FROM allocations", [], |r| r.get(0)).unwrap();
    assert_eq!(rows, 2);
    store.prepare(&reference("sb-3", 8192), "sb-3", 1, Some(4096)).unwrap();
}

#[test]
fn an_interrupted_prepare_resumes_with_its_claim() {
    let node = Node::new(16384, true);
    let quota = FakeQuota::default();
    let store = node.open(&quota).unwrap();
    let r = reference("sb-1", 8192);
    quota.fail.store(true, Ordering::SeqCst);
    let error = store.prepare(&r, "sb-1", 1, Some(1024)).unwrap_err();
    assert!(matches!(error, MemoryBackingError::Command { .. }));
    assert_eq!(row(&node, "sb-1.sandbox-1")[5], SqlValue::Text("preparing".into()));
    assert!(node.root().join("sb-1.sandbox-1").join(MARKER).exists());
    assert_eq!(store.active_mode("sb-1", 1), None);
    assert_eq!(message(store.require(&r, "sb-1", 1)), "memory allocation is not retained by this incarnation");

    quota.fail.store(false, Ordering::SeqCst);
    let reopened = node.open(&quota).unwrap();
    let lease = reopened.prepare(&r, "sb-1", 1, None).unwrap();
    assert_eq!((lease.project_id, lease.active_mode), (600000, ActiveMode::Ram));
    assert_eq!(quota.projects.lock().unwrap()[&lease.path], (600000, 1024));
    assert_eq!(counter(&node), 600001);
    assert_eq!(mode(&node.ram_root().join("sb-1.sandbox-1")), 0o700);
    assert_eq!(reopened.active_mode("sb-1", 1), Some(ActiveMode::Ram));
}

#[test]
fn foreign_directory_contents_and_markers_conflict() {
    let node = Node::new(1 << 20, false);
    let store = node.open(&FakeQuota::default()).unwrap();

    let stray = node.root().join("sb-1.sandbox-1");
    fs::DirBuilder::new().mode(0o700).create(&stray).unwrap();
    fs::write(stray.join("leftover"), b"x").unwrap();
    assert_eq!(message(store.prepare(&reference("sb-1", 8192), "sb-1", 1, None)), "unmarked memory allocation is not empty");

    let other = node.root().join("sb-2.sandbox-1");
    fs::DirBuilder::new().mode(0o700).create(&other).unwrap();
    fs::write(other.join(MARKER), b"{\"version\": 1}").unwrap();
    assert_eq!(message(store.prepare(&reference("sb-2", 8192), "sb-2", 1, None)), "memory allocation marker conflicts");

    let linked = node.root().join("sb-3.sandbox-1");
    fs::DirBuilder::new().mode(0o700).create(&linked).unwrap();
    std::os::unix::fs::symlink(other.join(MARKER), linked.join(MARKER)).unwrap();
    assert_eq!(message(store.prepare(&reference("sb-3", 8192), "sb-3", 1, None)), "memory allocation marker conflicts");

    let shared = node.root().join("sb-4.sandbox-1");
    fs::DirBuilder::new().mode(0o750).create(&shared).unwrap();
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o750)).unwrap();
    assert_eq!(message(store.prepare(&reference("sb-4", 8192), "sb-4", 1, None)), "memory backing directory is not privately owned");
}

#[test]
fn deleting_and_deleted_rows() {
    let node = Node::new(1 << 20, true);
    let quota = FakeQuota::default();
    let store = node.open(&quota).unwrap();
    let r = reference("sb-1", 8192);
    let lease = store.prepare(&r, "sb-1", 1, None).unwrap();
    node.sql().execute("UPDATE allocations SET state='deleting'", []).unwrap();
    assert_eq!(message(store.prepare(&r, "sb-1", 1, None)), "memory allocation is being deleted");

    // A deleted row is replaced by a fresh claim that keeps its placement.
    node.sql().execute("UPDATE allocations SET state='deleted', active_mode='file'", []).unwrap();
    assert_eq!(message(store.prepare(&r, "sb-1", 1, None)), "deleted memory allocation path still exists");
    assert_eq!(message(store.prepare(&reference("sb-1", 4096), "sb-1", 1, None)), "reimported memory identity/claim conflicts");
    fs::remove_dir_all(&lease.path).unwrap();
    fs::remove_dir(node.ram_root().join("sb-1.sandbox-1")).unwrap();
    let again = store.prepare(&r, "sb-1", 1, None).unwrap();
    assert_eq!((again.project_id, again.active_mode), (600001, ActiveMode::File));
    assert_eq!(row(&node, "sb-1.sandbox-1")[6], SqlValue::Text("file".into()));
    assert!(!node.ram_root().join("sb-1.sandbox-1").exists());
}

#[test]
fn require_revalidates_marker_project_and_ram_directory() {
    let node = Node::new(1 << 20, true);
    let quota = FakeQuota::default();
    let store = node.open(&quota).unwrap();
    let r = reference("sb-1", 8192);
    assert_eq!(message(store.require(&r, "sb-1", 1)), "memory allocation is not retained by this incarnation");
    let lease = store.prepare(&r, "sb-1", 1, None).unwrap();
    assert_eq!(message(store.require(&reference("sb-1", 4096), "sb-1", 1)), "memory allocation is not retained by this incarnation");

    // tmpfs empties on reboot; require re-creates the RAM directory.
    let ram = node.ram_root().join("sb-1.sandbox-1");
    fs::remove_dir(&ram).unwrap();
    assert_eq!(store.require(&r, "sb-1", 1).unwrap(), lease);
    assert_eq!(mode(&ram), 0o700);

    quota.projects.lock().unwrap().insert(lease.path.clone(), (7, 0));
    assert_eq!(message(store.require(&r, "sb-1", 1)), "project changed");
    quota.projects.lock().unwrap().insert(lease.path.clone(), (600000, 0));

    fs::write(lease.path.join(MARKER), b"not json").unwrap();
    assert!(matches!(store.require(&r, "sb-1", 1), Err(MemoryBackingError::Invalid(_))));
    fs::remove_file(lease.path.join(MARKER)).unwrap();
    assert!(matches!(store.require(&r, "sb-1", 1), Err(MemoryBackingError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound));
}

#[test]
fn open_validates_configuration_and_journal() {
    let node = Node::new(1 << 20, false);
    let quota = FakeQuota::default();
    let mut config = node.config();
    config.root = node.dir.0.join("a b");
    assert_eq!(message(MemoryBackingStore::open(config, Box::new(quota.clone()))), "memory backing root cannot contain whitespace");
    let mut config = node.config();
    config.active_root = Some(node.root());
    assert_eq!(message(MemoryBackingStore::open(config, Box::new(quota.clone()))), "RAM memory root must be a distinct absolute path");
    let mut config = node.config();
    config.hard_capacity_bytes = 0;
    assert!(matches!(MemoryBackingStore::open(config, Box::new(quota.clone())), Err(MemoryBackingError::Invalid(_))));

    let store = node.open(&quota).unwrap();
    store.prepare(&reference("sb-1", 8192), "sb-1", 1, None).unwrap();
    drop(store);
    // A RAM row on a node without a RAM root cannot be placed.
    node.sql().execute("UPDATE allocations SET active_mode='ram'", []).unwrap();
    assert_eq!(message(node.open(&quota)), "memory allocation has an unsupported active backing mode");
    node.sql().execute("UPDATE allocations SET active_mode='file'", []).unwrap();
    node.sql().execute_batch("PRAGMA user_version=4").unwrap();
    assert_eq!(message(node.open(&quota)), "memory backing journal version 4 is unsupported; this release reads only version 3");
    node.sql().execute_batch("PRAGMA user_version=3").unwrap();

    let store = node.open(&quota).unwrap();
    assert_eq!(store.active_mode("sb-1", 1), Some(ActiveMode::File));
}

#[test]
fn concurrent_prepares_get_distinct_projects() {
    let node = Node::new(1 << 20, false);
    let store = Arc::new(node.open(&FakeQuota::default()).unwrap());
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let store = store.clone();
            std::thread::spawn(move || {
                let id = format!("sb-{i}");
                // Two racers per allocation: the mutation flock makes one claim.
                let r = reference(&id, 4096);
                let other = {
                    let store = store.clone();
                    let (r, id) = (r.clone(), id.clone());
                    std::thread::spawn(move || store.prepare(&r, &id, 1, None).unwrap())
                };
                let lease = store.prepare(&r, &id, 1, None).unwrap();
                assert_eq!(other.join().unwrap(), lease);
                lease.project_id
            })
        })
        .collect();
    let mut projects: Vec<i64> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    projects.sort();
    assert_eq!(projects, (600000..600008).collect::<Vec<_>>());
    assert_eq!(counter(&node), 600008);
}

#[test]
fn a_burst_of_prepares_group_commits_and_stays_exact() {
    // 64 creates at once: every claim and every ready is durable before its
    // prepare returns, but they share COMMITs; capacity stays exact.
    let node = Node::new(64 * 4096, false);
    let quota = FakeQuota::default();
    let store = Arc::new(node.open(&quota).unwrap());
    let before = store.journal_commits();
    let barrier = Arc::new(std::sync::Barrier::new(65));
    let threads: Vec<_> = (0..65)
        .map(|i| {
            let (store, barrier) = (store.clone(), barrier.clone());
            std::thread::spawn(move || {
                let id = format!("sb-{i}");
                barrier.wait();
                store.prepare(&reference(&id, 4096), &id, 1, None).map(|lease| lease.project_id)
            })
        })
        .collect();
    let outcomes: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    let mut projects: Vec<i64> = outcomes.iter().filter_map(|o| o.as_ref().ok().copied()).collect();
    let refused: Vec<String> = outcomes.into_iter().filter_map(|o| o.err().map(|e| e.to_string())).collect();
    // One more than fits: exactly one refusal, and it consumed no project id.
    assert_eq!(refused, ["memory backing hard capacity exhausted"]);
    projects.sort();
    assert_eq!(projects, (600000..600064).collect::<Vec<_>>());
    assert_eq!(counter(&node), 600064);
    let ready: i64 = node.sql().query_row("SELECT COUNT(*) FROM allocations WHERE state='ready'", [], |r| r.get(0)).unwrap();
    assert_eq!(ready, 64);
    let commits = store.journal_commits() - before;
    eprintln!("64 prepares, {commits} journal commits");
    assert!(commits <= 128, "{commits} commits");
}

#[test]
fn real_findmnt_checks_reject_the_wrong_filesystems() {
    let dir = temp_dir();
    let fstype = Command::new("findmnt").args(["-n", "-o", "FSTYPE", "--target"]).arg(&dir.0).output().unwrap();
    if String::from_utf8_lossy(&fstype.stdout).trim() != "xfs" {
        assert_eq!(message(XfsMemoryQuota::new().validate_root(&dir.0)), "memory backing requires an XFS project-quota filesystem");
    }
    let shm = Path::new("/dev/shm");
    let options = Command::new("findmnt").args(["-n", "-o", "FSTYPE,OPTIONS", "--target"]).arg(shm).output().unwrap();
    let options = String::from_utf8_lossy(&options.stdout).to_string();
    if options.starts_with("tmpfs ") {
        let noswap = options.trim().split(',').any(|o| o == "noswap");
        let quota = XfsMemoryQuota::new();
        assert!(quota.validate_active_root(shm, !noswap).is_ok());
        assert_eq!(message(quota.validate_active_root(shm, noswap)), "active RAM backing requires tmpfs, swappable only on pause-tier nodes");
    }
    assert!(XfsMemoryQuota::new().validate_active_root(&dir.0, true).is_err());
}

// ---- Against the Python agent's MemoryBackingStore on the same files. ----

/// Everything about the journal's shape that a reader depends on.
fn schema(journal: &Path) -> Value {
    let conn = Connection::open(journal).unwrap();
    let mut statement = conn.prepare("SELECT type,name,tbl_name,rootpage,sql FROM sqlite_master ORDER BY rowid").unwrap();
    let master: Vec<Value> = statement
        .query_map([], |r| {
            Ok(json!([r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?, r.get::<_, Option<String>>(4)?]))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
    let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
    let mut statement = conn.prepare("SELECT * FROM allocations ORDER BY allocation_id").unwrap();
    let rows: Vec<Value> = statement
        .query_map([], |r| {
            (0..8).map(|i| r.get::<_, SqlValue>(i).map(|v| format!("{v:?}"))).collect::<rusqlite::Result<Vec<_>>>().map(Value::from)
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let counter: Vec<i64> = conn.prepare("SELECT value FROM counter").unwrap().query_map([], |r| r.get(0)).unwrap().map(|v| v.unwrap()).collect();
    json!({"master": master, "user_version": version, "journal_mode": journal_mode, "allocations": rows, "counter": counter})
}

#[test]
fn a_fresh_journal_has_expected_schema() {
    let ours = Node::new(1 << 20, true);
    drop(ours.open(&FakeQuota::default()).unwrap());
    let schema_ours = schema(&ours.journal());
    assert_eq!(schema_ours["user_version"], 3);
    assert_eq!(schema_ours["counter"], json!([600000]));
    assert_eq!(schema_ours["journal_mode"], "wal");
}

#[test]
fn a_journal_from_before_version_3_is_refused() {
    // Versions before 3 were migrated in place up to 0.10.0.
    const PRE_PLACEMENT: &str = "CREATE TABLE allocations (allocation_id TEXT PRIMARY KEY, sandbox_id TEXT NOT NULL, \
         generation INTEGER NOT NULL, project_id INTEGER UNIQUE NOT NULL, \
         quota_bytes INTEGER NOT NULL, state TEXT NOT NULL);
         CREATE TABLE counter (value INTEGER NOT NULL);
         INSERT INTO counter VALUES (600001);
         INSERT INTO allocations VALUES ('guest.sandbox-1','guest',1,600000,4096,'ready');";
    let node = Node::new(1 << 20, true);
    fs::create_dir_all(node.journal().parent().unwrap()).unwrap();
    node.sql().execute_batch(PRE_PLACEMENT).unwrap();
    let refusal = "memory backing journal version 0 is unsupported; this release reads only version 3";
    assert_eq!(message(node.open(&FakeQuota::default())), refusal);
    let columns: i64 = node.sql().query_row("SELECT COUNT(*) FROM pragma_table_info('allocations')", [], |r| r.get(0)).unwrap();
    let version: i64 = node.sql().query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
    assert_eq!((columns, version), (6, 0));
}

// ---- A real XFS prjquota filesystem (root only). ----

/// A sparse image on a direct-I/O loop device, mounted with prjquota, as the
/// node's mount root is; unmounted and detached on drop.
struct LoopXfs {
    dir: TempDir,
    device: String,
}

impl LoopXfs {
    /// `None` (the test skips) unless root with mkfs.xfs, losetup and xfs_quota.
    fn new() -> Option<LoopXfs> {
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            eprintln!("skipping: not root");
            return None;
        }
        for tool in ["mkfs.xfs", "losetup", "xfs_quota", "mount", "umount"] {
            if !Command::new("sh").args(["-c", &format!("command -v {tool}")]).output().unwrap().status.success() {
                eprintln!("skipping: {tool} is absent");
                return None;
            }
        }
        let dir = temp_dir();
        let image = dir.0.join("xfs.img");
        fs::File::create(&image).unwrap().set_len(512 << 20).unwrap();
        run(Command::new("mkfs.xfs").arg("-q").arg(&image));
        let device = run(Command::new("losetup").args(["--direct-io=on", "-f", "--show"]).arg(&image)).trim().to_string();
        let mounted = LoopXfs { dir, device };
        fs::create_dir(mounted.mountpoint()).unwrap();
        run(Command::new("mount").args(["-o", "prjquota", &mounted.device]).arg(mounted.mountpoint()));
        Some(mounted)
    }

    fn mountpoint(&self) -> PathBuf {
        self.dir.0.join("mnt")
    }

    fn store(&self, name: &str) -> MemoryBackingStore {
        let config = MemoryBackingConfig {
            root: self.mountpoint().join(name),
            journal: self.dir.0.join(format!("{name}.sqlite")),
            hard_capacity_bytes: 1 << 30,
            active_root: None,
            ram_swappable: false,
        };
        MemoryBackingStore::open(config, Box::new(XfsMemoryQuota::new())).unwrap()
    }

    /// `(soft, hard)` KiB block limits from `xfs_quota report`.
    fn limits(&self, project_id: i64) -> (u64, u64) {
        let report = run(Command::new("xfs_quota").args(["-x", "-c", "report -p -N -b -n"]).arg(self.mountpoint()));
        let line = report
            .lines()
            .find(|line| line.split_whitespace().next() == Some(&format!("#{project_id}")))
            .unwrap_or_else(|| panic!("project {project_id} not reported:\n{report}"));
        let fields: Vec<u64> = line.split_whitespace().skip(1).take(3).map(|f| f.parse().unwrap()).collect();
        (fields[1], fields[2])
    }
}

impl Drop for LoopXfs {
    fn drop(&mut self) {
        let _ = Command::new("umount").arg(self.mountpoint()).status();
        let _ = Command::new("losetup").args(["-d", &self.device]).status();
    }
}

fn run(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert!(output.status.success(), "{command:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Project and PROJINHERIT of a path, as the kernel holds them.
fn project_of(path: &Path) -> (i64, bool) {
    let (flags, projid) = fsxattr(&fs::File::open(path).unwrap()).unwrap();
    (i64::from(projid), flags & FS_XFLAG_PROJINHERIT != 0)
}

#[test]
fn syscalls_provision_and_enforce_xfs_project_quotas() {
    let Some(xfs) = LoopXfs::new() else { return };
    let mut probe = XfsMemoryQuota::new();
    fs::DirBuilder::new().mode(0o700).create(xfs.mountpoint().join("probe")).unwrap();
    probe.validate_root(&xfs.mountpoint().join("probe")).unwrap();
    assert_eq!(probe.block_device().unwrap().to_str().unwrap(), xfs.device, "quotactl must address the loop device");

    let syscalls = xfs.store("syscalls");
    let r = MemoryBackingRef::new("sys.sandbox-1", 64 << 20).unwrap();
    let lease = syscalls.prepare(&r, "sys", 1, Some((16 << 20) + 1000)).unwrap();
    assert_eq!(syscalls.require(&r, "sys", 1).unwrap(), lease);
    assert_eq!(lease.project_id, 600000);
    assert_eq!(project_of(&lease.path), (lease.project_id, true));
    assert_eq!(project_of(&lease.path.join(MARKER)).0, lease.project_id);
    assert_eq!(xfs.limits(lease.project_id), (16388, 16388));

    let r = MemoryBackingRef::new("big.sandbox-1", 64 << 20).unwrap();
    let lease = syscalls.prepare(&r, "big", 1, Some(4 << 20)).unwrap();
    assert_eq!(xfs.limits(lease.project_id), (4096, 4096));
    let mut file = fs::File::create(lease.path.join("memory")).unwrap();
    let chunk = vec![7u8; 1 << 20];
    let error = (0..8).try_for_each(|_| std::io::Write::write_all(&mut file, &chunk).and_then(|()| file.sync_all())).unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
}
