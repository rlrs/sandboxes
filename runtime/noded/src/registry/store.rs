//! Single-owner SQLite store for `direct-registry.sqlite`: exclusive `.owner`
//! flock, in-memory registration index, and group-committed write transactions.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};

use rusqlite::{Connection, params};

use super::error::{RegistryError, Result};
use super::index::Index;
use super::record::{MIB, Registration};
use super::schema::{self, Metadata};
use crate::fsutil::{euid, fsync_dir};

/// Writers one group-commit transaction serves at most.
pub const GROUP_COMMIT_MAX: usize = 64;
pub const OWNER_SUFFIX: &str = ".owner";

pub const ROW_CLAIM_MB: &str = "d.reserved_mb + d.memory_mb + CASE WHEN COALESCE(w.released_mb, 0) > 0 THEN CASE WHEN d.dynamic = 1 THEN 0 ELSE -w.released_mb END ELSE d.workspace_mb END";
pub const CLAIM_JOIN: &str = "registration_disk AS d LEFT JOIN workspace_capacity AS w ON w.sandbox_id = d.sandbox_id AND w.sandbox_generation = d.sandbox_generation";

/// Each registration's charge in MiB by (sandbox ID, generation).
pub type ClaimsMb = HashMap<(String, i64), i64>;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One open write transaction that queued writers share, and its outcome.
struct Group {
    revision: i64,
    outcome: Mutex<Option<std::result::Result<(), RegistryError>>>,
    done: Condvar,
}

impl Group {
    fn finish(&self, outcome: std::result::Result<(), RegistryError>) {
        *lock(&self.outcome) = Some(outcome);
        self.done.notify_all();
    }

    fn wait(&self) -> std::result::Result<(), RegistryError> {
        let mut outcome = lock(&self.outcome);
        loop {
            if let Some(outcome) = outcome.as_ref() {
                return outcome.clone();
            }
            outcome = self.done.wait(outcome).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

/// State behind the writer turn.
#[derive(Default)]
struct Turn {
    owner_lock: Option<File>,
    writer: Option<Connection>,
    group: Option<Arc<Group>>,
    members: usize,
    staged: HashMap<String, Option<Arc<Registration>>>,
    bumps: i64,
}

/// One write transaction's connection and staged index updates.
pub(crate) struct Tx<'a> {
    pub connection: &'a Connection,
    index: &'a Index,
    staged: &'a mut HashMap<String, Option<Arc<Registration>>>,
    bumps: &'a mut i64,
}

impl Tx<'_> {
    pub fn get(&self, sandbox_id: &str) -> Result<Option<Arc<Registration>>> {
        Ok(match self.staged.get(sandbox_id) {
            Some(staged) => staged.clone(),
            None => self.index.rows.get(sandbox_id).cloned(),
        })
    }

    pub fn require(&self, sandbox_id: &str) -> Result<Arc<Registration>> {
        self.get(sandbox_id)?.ok_or_else(|| RegistryError::conflict("direct registration is absent"))
    }

    pub fn write(&mut self, record: Registration, insert: bool) -> Result<Arc<Registration>> {
        let encoded = record.encode();
        if insert {
            self.connection.prepare_cached("INSERT INTO registrations VALUES (?, ?, ?)")?.execute(params![
                record.sandbox_id(),
                record.image_id,
                encoded
            ])?;
        } else if self
            .connection
            .prepare_cached("UPDATE registrations SET image_id = ?, record_json = ? WHERE sandbox_id = ?")?
            .execute(params![record.image_id, encoded, record.sandbox_id()])?
            != 1
        {
            return Err(RegistryError::registry("direct registration disappeared"));
        }
        schema::write_disk_claim(self.connection, &record)?;
        let record = Arc::new(record);
        self.staged.insert(record.sandbox_id().to_owned(), Some(record.clone()));
        Ok(record)
    }

    pub fn delete(&mut self, sandbox_id: &str) -> Result<()> {
        self.connection.prepare_cached("DELETE FROM registration_disk WHERE sandbox_id = ?")?.execute([sandbox_id])?;
        if self.connection.prepare_cached("DELETE FROM registrations WHERE sandbox_id = ?")?.execute([sandbox_id])? != 1
        {
            return Err(RegistryError::registry("direct registration disappeared"));
        }
        self.staged.insert(sandbox_id.to_owned(), None);
        Ok(())
    }

    pub fn bump_activity(&mut self) -> Result<()> {
        if self
            .connection
            .prepare_cached("UPDATE registry_metadata SET activity_revision = activity_revision + 1")?
            .execute([])?
            != 1
        {
            return Err(RegistryError::registry("direct registry metadata is invalid"));
        }
        *self.bumps += 1;
        Ok(())
    }

    pub fn metadata(&self) -> Result<Metadata> {
        schema::metadata(self.connection)
    }

    pub fn reserved_disk_bytes(&self) -> Result<i128> {
        let reserved_mb: i64 = self
            .connection
            .prepare_cached(&format!("SELECT COALESCE(SUM({ROW_CLAIM_MB}),0) FROM {CLAIM_JOIN}"))?
            .query_row([], |row| row.get(0))?;
        let overlap: i64 = self
            .connection
            .prepare_cached("SELECT COALESCE(SUM(allocated_bytes),0) FROM reflink_overlaps")?
            .query_row([], |row| row.get(0))?;
        Ok(i128::from(reserved_mb) * i128::from(MIB) + i128::from(overlap))
    }
}

pub struct Store {
    path: PathBuf,
    reader: Mutex<Connection>,
    turn: Mutex<Turn>,
    turn_waiters: AtomicUsize,
    index: RwLock<Arc<Index>>,
    pub(crate) hard_disk_capacity_mb: i64,
    pub(crate) claims: Mutex<Option<(Arc<Index>, ClaimsMb)>>,
    #[cfg(test)]
    pub(crate) commits: AtomicUsize,
}

impl Store {
    pub fn open(path: PathBuf, hard_disk_capacity_mb: i64) -> Result<Store> {
        prepare_file(&path)?;
        let owner_lock = acquire_owner_lock(&path)?;
        let writer = schema::open(&path)?;
        let meta = schema::ensure_schema(&writer)?;
        let initial_index = Arc::new(read_index(&writer, meta.activity_revision)?);
        let reader = schema::open(&path)?;
        Ok(Store {
            path,
            reader: Mutex::new(reader),
            turn: Mutex::new(Turn { owner_lock: Some(owner_lock), writer: Some(writer), ..Turn::default() }),
            turn_waiters: AtomicUsize::new(0),
            index: RwLock::new(initial_index),
            hard_disk_capacity_mb,
            claims: Mutex::new(None),
            #[cfg(test)]
            commits: AtomicUsize::new(0),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn index(&self) -> Arc<Index> {
        self.index.read().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }

    pub(crate) fn read<T>(&self, body: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let reader = lock(&self.reader);
        body(&reader)
    }

    pub(crate) fn write<T>(&self, body: impl FnOnce(&mut Tx<'_>) -> Result<T>) -> Result<T> {
        self.turn_waiters.fetch_add(1, Ordering::SeqCst);
        let mut turn = lock(&self.turn);
        self.turn_waiters.fetch_sub(1, Ordering::SeqCst);
        let group = match turn.group.clone() {
            Some(group) => group,
            None => self.begin_group(&mut turn)?,
        };
        let mut failure = None;
        let mut value = None;
        let (result, lost) = self.member(&mut turn, body);
        if let Some(cause) = lost
            && turn.group.as_ref().is_some_and(|open| Arc::ptr_eq(open, &group))
        {
            self.abandon_group(&mut turn, cause);
        }
        match result {
            Ok(result) => {
                value = Some(result);
                turn.members += 1;
            }
            Err(error) => failure = Some(error),
        }
        if turn.group.is_some()
            && (self.turn_waiters.load(Ordering::SeqCst) == 0 || turn.members >= GROUP_COMMIT_MAX)
            && let Err(error) = self.commit_group(&mut turn)
        {
            failure.get_or_insert(error);
        }
        drop(turn);
        if let Some(error) = failure {
            return Err(error);
        }
        if group.wait().is_err() {
            return Err(RegistryError::registry("direct registry commit failed"));
        }
        Ok(value.expect("a member without failure has a value"))
    }

    fn member<T>(
        &self,
        turn: &mut Turn,
        body: impl FnOnce(&mut Tx<'_>) -> Result<T>,
    ) -> (Result<T>, Option<RegistryError>) {
        let lost = |error: RegistryError| (Err(error.clone()), Some(error));
        let index = self.index();
        let Turn { writer, staged, bumps, .. } = turn;
        let Some(connection) = writer.as_ref() else {
            return lost(RegistryError::registry("direct registry ownership was released"));
        };
        if let Err(error) = connection.execute_batch("SAVEPOINT member") {
            return lost(error.into());
        }
        let saved = (staged.clone(), *bumps);
        let mut tx = Tx { connection, index: &index, staged: &mut *staged, bumps: &mut *bumps };
        let result = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(&mut tx))) {
            Ok(result) => result,
            Err(panic) => {
                let _ = connection.execute_batch("ROLLBACK TO member; RELEASE member");
                (*staged, *bumps) = saved;
                self.abandon_group(turn, RegistryError::registry("direct registry writer panicked"));
                std::panic::resume_unwind(panic);
            }
        };
        match result {
            Ok(value) => match connection.execute_batch("RELEASE member") {
                Ok(()) => (Ok(value), None),
                Err(error) => lost(error.into()),
            },
            Err(failure) => {
                (*staged, *bumps) = saved;
                let undone = connection.execute_batch("ROLLBACK TO member; RELEASE member");
                (Err(failure), undone.err().map(RegistryError::from))
            }
        }
    }

    fn begin_group(&self, turn: &mut Turn) -> Result<Arc<Group>> {
        if turn.owner_lock.is_none() {
            return Err(RegistryError::registry("direct registry ownership was released"));
        }
        if turn.writer.is_none() {
            let conn = schema::open(&self.path)?;
            let meta = schema::validate_schema(&conn)?;
            *self.index.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(read_index(&conn, meta.activity_revision)?);
            turn.writer = Some(conn);
        }
        let conn = turn.writer.as_ref().expect("connected above");
        if let Err(error) = conn.execute_batch("BEGIN IMMEDIATE") {
            turn.writer = None;
            return Err(error.into());
        }
        let revision = self.index().revision;
        turn.staged.clear();
        turn.bumps = 0;
        turn.members = 0;
        let group = Arc::new(Group { revision, outcome: Mutex::new(None), done: Condvar::new() });
        turn.group = Some(group.clone());
        Ok(group)
    }

    fn commit_group(&self, turn: &mut Turn) -> Result<()> {
        let group = turn.group.take().expect("an open group");
        let staged = std::mem::take(&mut turn.staged);
        let bumps = std::mem::take(&mut turn.bumps);
        let committed = match &turn.writer {
            Some(conn) => conn.execute_batch("COMMIT").map_err(RegistryError::from),
            None => Err(RegistryError::registry("direct registry ownership was released")),
        };
        if let Err(error) = committed {
            group.finish(Err(error.clone()));
            turn.writer = None;
            return Err(error);
        }
        #[cfg(test)]
        self.commits.fetch_add(1, Ordering::SeqCst);
        if !staged.is_empty() || bumps > 0 {
            let mut view = self.index.write().unwrap_or_else(|p| p.into_inner());
            *view = Arc::new(view.applied(staged, group.revision + bumps));
        }
        group.finish(Ok(()));
        Ok(())
    }

    fn abandon_group(&self, turn: &mut Turn, error: RegistryError) {
        if let Some(group) = turn.group.take() {
            turn.staged.clear();
            turn.bumps = 0;
            turn.writer = None;
            group.finish(Err(error));
        }
    }

    #[cfg(test)]
    pub(crate) fn turn_waiters(&self) -> usize {
        self.turn_waiters.load(Ordering::SeqCst)
    }

    pub(crate) fn close(&self) {
        let mut turn = lock(&self.turn);
        if turn.group.is_some() {
            self.abandon_group(&mut turn, RegistryError::registry("direct registry was closed"));
        }
        *lock(&self.claims) = None;
        turn.owner_lock = None;
        turn.writer = None;
    }
}

fn prepare_file(path: &Path) -> Result<()> {
    let parent = path.parent().ok_or_else(|| RegistryError::invalid("direct registry path must be absolute"))?;
    std::fs::DirBuilder::new().recursive(true).mode(0o700).create(parent)?;
    let meta = std::fs::symlink_metadata(parent)?;
    if !meta.is_dir() || meta.uid() != euid() || meta.mode() & 0o022 != 0 {
        return Err(RegistryError::registry("direct registry directory must be private and owned"));
    }
    let created = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
        .open(path);
    match created {
        Ok(file) => {
            drop(file);
            fsync_dir(parent)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_file() || meta.uid() != euid() || meta.mode() & 0o077 != 0 {
        return Err(RegistryError::registry("direct registry must be private, regular, and owned"));
    }
    Ok(())
}

fn acquire_owner_lock(path: &Path) -> Result<File> {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(OWNER_SUFFIX);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
        .open(path.with_file_name(name))?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.uid() != euid() || meta.mode() & 0o077 != 0 {
        return Err(RegistryError::registry("direct registry owner lock must be private and owned"));
    }
    // SAFETY: descriptor is valid for the lifetime of `file`.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let error = std::io::Error::last_os_error();
        return Err(if error.raw_os_error() == Some(libc::EWOULDBLOCK) {
            RegistryError::registry("direct registry has another live owner")
        } else {
            error.into()
        });
    }
    Ok(file)
}

fn read_index(connection: &Connection, revision: i64) -> Result<Index> {
    let mut statement = connection.prepare_cached("SELECT sandbox_id, image_id, record_json FROM registrations")?;
    let mut cursor = statement.query([])?;
    let mut rows = HashMap::new();
    while let Some(row) = cursor.next()? {
        let record = Arc::new(schema::decode_row(row.get_ref(0)?, row.get_ref(1)?, row.get_ref(2)?)?);
        rows.insert(record.sandbox_id().to_owned(), record);
    }
    let index = Index::new(revision, rows);
    index.snapshot()?;
    Ok(index)
}
