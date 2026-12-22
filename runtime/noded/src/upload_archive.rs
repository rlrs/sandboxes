//! Validate uploaded tar archives and stage large uploads on disk
//! (`sandboxes/upload_archive.py`, `sandboxes/upload_spool.py`, and
//! `sandboxes/direct_service.py::sandbox_file_write_script`).
//!
//! `PUT /v1/sandboxes/{id}/archive?path=DIR` validates every member before
//! anything is written and emits a fresh plain POSIX/PAX tar holding only the
//! planned regular files; empty directories travel as helper arguments.

use std::collections::{BTreeSet, HashSet};
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use flate2::read::MultiGzDecoder;
use tar::{Archive, Builder, EntryType, Header};

pub const TRANSFER_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_ARCHIVE_MEMBERS: usize = 10_000;
pub const MAX_NAME_BYTES: usize = 4096;
pub const MAX_COMPONENT_BYTES: usize = 255;
pub const MAX_DIRECTORY_ARGUMENT_BYTES: usize = 64 * 1024;
pub const MAX_METADATA_RECORD_BYTES: usize = 64 * 1024;
pub const IN_MEMORY_ARCHIVE_BYTES: u64 = 1024 * 1024;
pub const SHELL_UNAVAILABLE_EXIT: i32 = 69;
pub const DEFAULT_MIN_FREE_BYTES: u64 = 1024 * 1024 * 1024;
const RECORDSIZE: u64 = 10240;

pub fn sandbox_file_write_script() -> &'static str {
    concat!(
        "set -eu; target=$1; dir=${target%/*}; ",
        "[ -n \"$dir\" ] || dir=/; ",
        "[ ! -d \"$target\" ] || { echo \"file target is a directory\" >&2; exit 1; }; ",
        "[ -d \"$dir\" ] || mkdir -p -- \"$dir\"; ",
        "umask 077; tmp=$(mktemp \"$dir/.ucloud-write.XXXXXX\"); ",
        "trap 'rm -f -- \"$tmp\"' EXIT HUP INT TERM; ",
        "cat >\"$tmp\"; mv -f -- \"$tmp\" \"$target\"; ",
        "trap - EXIT HUP INT TERM",
    )
}

pub fn sandbox_archive_extract_script() -> &'static str {
    concat!(
        "set -eu; dir=$1; shift; ",
        "command -v tar >/dev/null 2>&1 || ",
        "{ echo \"tar is unavailable\" >&2; exit 69; }; ",
        "[ -d \"$dir\" ] || mkdir -p -- \"$dir\"; cd \"$dir\"; umask 022; ",
        "[ \"$#\" -eq 0 ] || mkdir -p -- \"$@\"; ",
        "exec tar -x -m -o -f -",
    )
}

pub fn archive_helper_unsupported(exit_code: i32, stderr: &[u8]) -> bool {
    exit_code == SHELL_UNAVAILABLE_EXIT && stderr.windows(b"tar is unavailable".len()).any(|w| w == b"tar is unavailable")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivePlan {
    pub files: usize,
    pub directory_members: usize,
    pub total_bytes: u64,
    pub empty_directories: Vec<String>,
}

#[derive(Debug)]
pub enum ArchiveError {
    Invalid(String),
    TooLarge(String),
    SpoolSpace(String),
    Io(io::Error),
}

impl std::fmt::Display for ArchiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArchiveError::Invalid(message) | ArchiveError::TooLarge(message) | ArchiveError::SpoolSpace(message) => {
                f.write_str(message)
            }
            ArchiveError::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for ArchiveError {}

impl From<io::Error> for ArchiveError {
    fn from(error: io::Error) -> Self {
        if matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) {
            ArchiveError::SpoolSpace("node upload staging is waiting for disk space".into())
        } else {
            ArchiveError::Io(error)
        }
    }
}

/// Bounded local staging directory for large uploads (`sandboxes/upload_spool.py`).
pub struct UploadSpool {
    directory: PathBuf,
    min_free_bytes: u64,
    unwritten_bytes: Mutex<u64>,
    counter: AtomicU64,
}

/// An unlinked temp file whose remaining reservation returns on drop.
pub struct ManagedStagedFile {
    pub file: File,
    spool: std::sync::Arc<UploadSpool>,
    reserved: u64,
}

impl ManagedStagedFile {
    pub fn consume_reservation(&mut self, written: u64) {
        let delta = written.min(self.reserved);
        if delta > 0 {
            let mut guard = self.spool.unwritten_bytes.lock().expect("not poisoned");
            *guard = guard.saturating_sub(delta);
            self.reserved -= delta;
        }
    }
}

impl Drop for ManagedStagedFile {
    fn drop(&mut self) {
        if self.reserved > 0 {
            let mut guard = self.spool.unwritten_bytes.lock().expect("not poisoned");
            *guard = guard.saturating_sub(self.reserved);
            self.reserved = 0;
        }
    }
}

impl UploadSpool {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self::with_min_free(directory, DEFAULT_MIN_FREE_BYTES)
    }

    pub fn with_min_free(directory: impl Into<PathBuf>, min_free_bytes: u64) -> Self {
        UploadSpool {
            directory: directory.into(),
            min_free_bytes,
            unwritten_bytes: Mutex::new(0),
            counter: AtomicU64::new(0),
        }
    }

    pub fn unwritten_bytes(&self) -> u64 {
        *self.unwritten_bytes.lock().expect("not poisoned")
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    fn reserve(&self, length: u64) -> Result<(), ArchiveError> {
        std::fs::create_dir_all(&self.directory)?;
        let mut guard = self.unwritten_bytes.lock().expect("not poisoned");
        let available = statvfs_available(&self.directory)?;
        if available.saturating_sub(*guard).saturating_sub(length) < self.min_free_bytes {
            return Err(ArchiveError::SpoolSpace("node upload staging is waiting for disk space".into()));
        }
        *guard = guard.saturating_add(length);
        Ok(())
    }

    fn create_unlinked_file(&self) -> io::Result<File> {
        std::fs::create_dir_all(&self.directory)?;
        let pid = std::process::id();
        for _ in 0..128 {
            let seq = self.counter.fetch_add(1, Ordering::Relaxed);
            let path = self.directory.join(format!(".ucloud-upload-{pid}-{seq}.tmp"));
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
                .open(&path)
            {
                Ok(file) => {
                    let _ = std::fs::remove_file(&path);
                    return Ok(file);
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(io::ErrorKind::AlreadyExists, "could not allocate unique staging file"))
    }

    /// Reserve `length` bytes and return an unlinked staging file.
    pub fn staging(self: &std::sync::Arc<Self>, length: u64) -> Result<ManagedStagedFile, ArchiveError> {
        self.reserve(length)?;
        match self.create_unlinked_file() {
            Ok(file) => Ok(ManagedStagedFile { file, spool: self.clone(), reserved: length }),
            Err(error) => {
                let mut guard = self.unwritten_bytes.lock().expect("not poisoned");
                *guard = guard.saturating_sub(length);
                Err(error.into())
            }
        }
    }
}

fn statvfs_available(path: &Path) -> io::Result<u64> {
    let cpath = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "spool path contains NUL"))?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is a valid NUL-terminated path and `stat` is writable.
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut stat) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

/// Source bytes for an uploaded archive (either in memory or a spooled file).
pub enum ArchiveSource<'a> {
    Bytes(&'a [u8]),
    File(&'a File),
}

/// An upload or normalized archive. The file owns its staging reservation.
pub enum Upload {
    Bytes(bytes::Bytes),
    File(ManagedStagedFile),
}

impl Upload {
    pub fn source(&self) -> ArchiveSource<'_> {
        match self {
            Self::Bytes(bytes) => ArchiveSource::Bytes(bytes),
            Self::File(staged) => ArchiveSource::File(&staged.file),
        }
    }
}

pub fn canonical_member_name(raw: &str) -> Result<String, ArchiveError> {
    if raw.starts_with('/') {
        return Err(ArchiveError::Invalid(format!("archive member {raw:?} must be a relative path")));
    }
    if raw.chars().any(|c| c <= '\u{1f}' || c == '\u{7f}') {
        return Err(ArchiveError::Invalid("archive member names cannot contain control characters".into()));
    }
    let mut parts = Vec::new();
    for part in raw.split('/') {
        if part.is_empty() || part == "." {
            continue;
        }
        if part == ".." {
            return Err(ArchiveError::Invalid(format!("archive member {raw:?} cannot contain '..'")));
        }
        parts.push(part);
    }
    let name = parts.join("/");
    if name.len() > MAX_NAME_BYTES || parts.iter().any(|part| part.len() > MAX_COMPONENT_BYTES) {
        let preview: String = raw.chars().take(64).collect();
        return Err(ArchiveError::Invalid(format!("archive member {preview:?} has too long a name")));
    }
    Ok(name)
}

/// Validate the whole archive before anything is written (`upload_archive.plan_archive`).
pub fn plan_archive(source: ArchiveSource<'_>, max_bytes: u64) -> Result<ArchivePlan, ArchiveError> {
    plan_archive_with_limit(source, max_bytes, MAX_ARCHIVE_MEMBERS)
}

pub fn plan_archive_with_limit(
    source: ArchiveSource<'_>,
    max_bytes: u64,
    max_members: usize,
) -> Result<ArchivePlan, ArchiveError> {
    let mut files: HashSet<String> = HashSet::new();
    let mut directories: BTreeSet<String> = BTreeSet::new();
    let mut total: u64 = 0;

    for_each_tar_member(source, max_bytes, max_members, |entry, _reader| {
        if entry.is_dir {
            if !entry.canonical_name.is_empty() {
                directories.insert(entry.canonical_name.clone());
            }
            return Ok(());
        }
        if !entry.is_reg || entry.is_sparse {
            let kind = if entry.is_link { "link" } else { "special file" };
            return Err(ArchiveError::Invalid(format!(
                "archive member {:?} is a {kind}; only regular files and directories are supported",
                entry.raw_name
            )));
        }
        if entry.canonical_name.is_empty() || !files.insert(entry.canonical_name.clone()) {
            return Err(ArchiveError::Invalid(format!(
                "archive member {:?} is not a distinct file path",
                entry.raw_name
            )));
        }
        total = total.saturating_add(entry.size);
        if total > max_bytes {
            return Err(ArchiveError::TooLarge(format!("archive files exceed {max_bytes} bytes")));
        }
        Ok(())
    })?;

    let mut parents: HashSet<String> = HashSet::new();
    for name in files.iter().chain(directories.iter()) {
        let mut slice = name.as_str();
        while let Some((parent, _)) = slice.rsplit_once('/') {
            parents.insert(parent.to_string());
            slice = parent;
        }
    }
    let mut conflicts: Vec<&String> = files
        .iter()
        .filter(|name| parents.contains(*name) || directories.contains(*name))
        .collect();
    conflicts.sort();
    if let Some(first) = conflicts.first() {
        return Err(ArchiveError::Invalid(format!("archive member {:?} is both a file and a directory", first)));
    }
    let directory_members = directories.len();
    let empty: Vec<String> = directories.into_iter().filter(|dir| !parents.contains(dir)).collect();
    let dir_arg_bytes: usize = empty.iter().map(|name| name.len() + 1).sum();
    if dir_arg_bytes > MAX_DIRECTORY_ARGUMENT_BYTES {
        return Err(ArchiveError::Invalid("archive has too many empty directories".into()));
    }
    Ok(ArchivePlan {
        files: files.len(),
        directory_members,
        total_bytes: total,
        empty_directories: empty,
    })
}

/// Produce a clean plain PAX tar holding only the planned regular files (`upload_archive.normalized_archive`).
pub fn normalized_archive(
    source: ArchiveSource<'_>,
    plan: &ArchivePlan,
    spool: Option<&std::sync::Arc<UploadSpool>>,
    max_bytes: u64,
) -> Result<Upload, ArchiveError> {
    let bound = plan
        .total_bytes
        .saturating_add((plan.files as u64).saturating_mul(2048))
        .saturating_add(2 * RECORDSIZE);
    if bound > IN_MEMORY_ARCHIVE_BYTES
        && let Some(spool) = spool
    {
        let mut staged = spool.staging(bound)?;
        write_normalized_tar(source, max_bytes, &mut staged.file)?;
        staged.file.seek(SeekFrom::Start(0))?;
        return Ok(Upload::File(staged));
    }
    let mut buffer = Vec::with_capacity((bound as usize).min(IN_MEMORY_ARCHIVE_BYTES as usize));
    write_normalized_tar(source, max_bytes, &mut buffer)?;
    Ok(Upload::Bytes(buffer.into()))
}

fn write_normalized_tar<W: Write>(source: ArchiveSource<'_>, max_bytes: u64, writer: &mut W) -> Result<(), ArchiveError> {
    let mut builder = Builder::new(writer);
    for_each_tar_member(source, max_bytes, MAX_ARCHIVE_MEMBERS, |entry, reader| {
        if entry.is_reg {
            append_pax_regular_file(&mut builder, &entry.canonical_name, entry.mode & 0o777, entry.size, reader)?;
        }
        Ok(())
    })?;
    builder.finish()?;
    Ok(())
}

// --- `tar` + `flate2` (zlib-rs) reader & PAX writer ---

struct TarMember {
    raw_name: String,
    canonical_name: String,
    mode: u32,
    size: u64,
    is_reg: bool,
    is_dir: bool,
    is_link: bool,
    is_sparse: bool,
}

fn source_len(source: &ArchiveSource<'_>) -> Result<u64, ArchiveError> {
    match source {
        ArchiveSource::Bytes(bytes) => Ok(bytes.len() as u64),
        ArchiveSource::File(file) => Ok(file.metadata()?.len()),
    }
}

fn is_gzip(source: &ArchiveSource<'_>) -> Result<bool, ArchiveError> {
    let mut magic = [0u8; 2];
    match source {
        ArchiveSource::Bytes(bytes) => Ok(bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b),
        ArchiveSource::File(file) => {
            let mut cloned = file.try_clone()?;
            cloned.seek(SeekFrom::Start(0))?;
            let read = cloned.read(&mut magic)?;
            Ok(read == 2 && magic == [0x1f, 0x8b])
        }
    }
}

struct BoundedReader<R> {
    inner: R,
    remaining: u64,
    saw_bytes: bool,
}

impl<R> BoundedReader<R> {
    fn new(inner: R, limit: u64) -> Self {
        Self { inner, remaining: limit, saw_bytes: false }
    }
}

impl<R: Read> Read for BoundedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let n = self.inner.read(buf)?;
        if n > 0 {
            self.saw_bytes = true;
        }
        if n as u64 > self.remaining {
            self.remaining = 0;
            return Err(io::Error::new(io::ErrorKind::FileTooLarge, "decompressed archive exceeds size limit"));
        }
        self.remaining -= n as u64;
        Ok(n)
    }
}

fn for_each_tar_member(
    source: ArchiveSource<'_>,
    max_bytes: u64,
    max_members: usize,
    mut visit: impl FnMut(&TarMember, &mut dyn Read) -> Result<(), ArchiveError>,
) -> Result<(), ArchiveError> {
    if source_len(&source)? == 0 {
        return Err(ArchiveError::Invalid("invalid archive: empty file".into()));
    }
    let max_stream = max_bytes
        .saturating_add((max_members as u64).saturating_mul(MAX_NAME_BYTES as u64 + 1024))
        .saturating_add(4 * 1024 * 1024);
    if is_gzip(&source)? {
        match source {
            ArchiveSource::Bytes(bytes) => {
                let mut reader = BoundedReader::new(MultiGzDecoder::new(Cursor::new(bytes)), max_stream);
                scan_tar(&mut reader, max_members, &mut visit)?;
                // Drain gzip trailer so truncated/corrupted streams fail.
                let mut sink = [0u8; 4096];
                while reader.read(&mut sink).map_err(map_io_error)? > 0 {}
                Ok(())
            }
            ArchiveSource::File(file) => {
                let mut cloned = file.try_clone()?;
                cloned.seek(SeekFrom::Start(0))?;
                let mut reader = BoundedReader::new(MultiGzDecoder::new(io::BufReader::new(cloned)), max_stream);
                scan_tar(&mut reader, max_members, &mut visit)?;
                let mut sink = [0u8; 4096];
                while reader.read(&mut sink).map_err(map_io_error)? > 0 {}
                Ok(())
            }
        }
    } else {
        match source {
            ArchiveSource::Bytes(bytes) => {
                let mut reader = BoundedReader::new(Cursor::new(bytes), max_stream);
                scan_tar(&mut reader, max_members, &mut visit)
            }
            ArchiveSource::File(file) => {
                let mut cloned = file.try_clone()?;
                cloned.seek(SeekFrom::Start(0))?;
                let mut reader = BoundedReader::new(io::BufReader::new(cloned), max_stream);
                scan_tar(&mut reader, max_members, &mut visit)
            }
        }
    }
}

fn map_io_error(error: io::Error) -> ArchiveError {
    if error.kind() == io::ErrorKind::FileTooLarge {
        ArchiveError::TooLarge("archive files exceed allowed size".into())
    } else {
        ArchiveError::Invalid(format!("invalid archive: {error}"))
    }
}

fn scan_tar<R: Read>(
    reader: &mut BoundedReader<R>,
    max_members: usize,
    visit: &mut impl FnMut(&TarMember, &mut dyn Read) -> Result<(), ArchiveError>,
) -> Result<(), ArchiveError> {
    let mut archive = Archive::new(reader);
    let entries = archive.entries().map_err(map_io_error)?;
    let mut member_count: usize = 0;

    for entry_res in entries {
        let mut entry = entry_res.map_err(map_io_error)?;
        member_count += 1;
        if member_count > max_members {
            return Err(ArchiveError::Invalid(format!("archive has more than {max_members} members")));
        }
        let mut pax_sparse = false;
        let mut pax_bytes = 0usize;
        if let Some(exts) = entry.pax_extensions().map_err(map_io_error)? {
            for ext_res in exts {
                let ext = ext_res.map_err(map_io_error)?;
                pax_bytes = pax_bytes.saturating_add(ext.key_bytes().len() + ext.value_bytes().len());
                if pax_bytes > MAX_METADATA_RECORD_BYTES {
                    return Err(ArchiveError::Invalid("invalid archive: archive metadata record is too large".into()));
                }
                if ext.key_bytes().starts_with(b"GNU.sparse.") {
                    pax_sparse = true;
                }
            }
        }
        let path_bytes = entry.path_bytes();
        let raw_name = std::str::from_utf8(path_bytes.as_ref())
            .map_err(|_| ArchiveError::Invalid("invalid archive: header string is not UTF-8".into()))?
            .to_string();
        let canonical_name = canonical_member_name(&raw_name)?;
        let entry_type = entry.header().entry_type();
        let size = entry.size();
        let mode = entry.header().mode().map_err(map_io_error)?;
        let is_dir = entry_type == EntryType::Directory || (entry_type == EntryType::Regular && raw_name.ends_with('/'));
        let is_sparse = entry_type == EntryType::GNUSparse || pax_sparse;
        let is_reg = !is_dir && matches!(entry_type, EntryType::Regular | EntryType::Continuous);
        let is_link = matches!(entry_type, EntryType::Link | EntryType::Symlink);
        let member = TarMember { raw_name, canonical_name, mode, size, is_reg, is_dir, is_link, is_sparse };
        visit(&member, &mut entry)?;
    }

    if !archive.into_inner().saw_bytes {
        return Err(ArchiveError::Invalid("invalid archive: empty file".into()));
    }
    Ok(())
}

fn append_pax_regular_file<W: Write>(
    builder: &mut Builder<W>,
    name: &str,
    mode: u32,
    size: u64,
    reader: &mut dyn Read,
) -> Result<(), ArchiveError> {
    let needs_pax = name.len() > 100 || !name.is_ascii() || size > 0o77777777777;
    if needs_pax {
        let mut exts: Vec<(&str, Vec<u8>)> = Vec::new();
        if name.len() > 100 || !name.is_ascii() {
            exts.push(("path", name.as_bytes().to_vec()));
        }
        if size > 0o77777777777 {
            exts.push(("size", size.to_string().into_bytes()));
        }
        let refs: Vec<(&str, &[u8])> = exts.iter().map(|(k, v)| (*k, v.as_slice())).collect();
        builder.append_pax_extensions(refs)?;
    }
    let mut header = Header::new_ustar();
    header.set_entry_type(EntryType::Regular);
    header.set_mode(mode & 0o7777);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header.set_size(size.min(0o77777777777));
    if !needs_pax {
        header.set_path(name).map_err(map_io_error)?;
    } else {
        let short: String = name.bytes().take(100).filter(|b| b.is_ascii() && *b != 0).map(char::from).collect();
        let fallback = if short.is_empty() { "file" } else { &short };
        header.as_ustar_mut().unwrap().name[..fallback.len().min(100)]
            .copy_from_slice(&fallback.as_bytes()[..fallback.len().min(100)]);
    }
    header.set_cksum();
    builder.append(&header, reader)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;

    fn build_tar(entries: &[(&str, &[u8], EntryType, u32)]) -> Vec<u8> {
        let mut out = Vec::new();
        {
            let mut builder = Builder::new(&mut out);
            for &(name, data, entry_type, mode) in entries {
                let mut header = Header::new_ustar();
                header.set_entry_type(entry_type);
                header.set_mode(mode);
                header.set_uid(0);
                header.set_gid(0);
                header.set_mtime(0);
                let size = if matches!(entry_type, EntryType::Regular | EntryType::Continuous) {
                    data.len() as u64
                } else {
                    0
                };
                header.set_size(size);
                // Write raw path bytes directly so tests can construct absolute / `..` / control-char entries.
                let raw = name.as_bytes();
                let n = raw.len().min(100);
                header.as_ustar_mut().unwrap().name[..n].copy_from_slice(&raw[..n]);
                header.set_cksum();
                builder.append(&header, Cursor::new(&data[..size as usize])).unwrap();
            }
            builder.finish().unwrap();
        }
        out
    }

    fn gzip_bytes(input: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(input).unwrap();
        enc.finish().unwrap()
    }

    #[test]
    fn plans_and_normalizes_plain_and_gzip_archives() {
        let tar = build_tar(&[
            ("./", b"", EntryType::Directory, 0o755),
            ("./tools/run.sh", b"#!", EntryType::Regular, 0o4755),
            ("tools", b"", EntryType::Directory, 0o755),
            ("empty//leaf/", b"", EntryType::Directory, 0o755),
        ]);
        for payload in [tar.clone(), gzip_bytes(&tar)] {
            let plan = plan_archive(ArchiveSource::Bytes(&payload), 1024 * 1024).unwrap();
            assert_eq!(
                plan,
                ArchivePlan {
                    files: 1,
                    directory_members: 2,
                    total_bytes: 2,
                    empty_directories: vec!["empty/leaf".into()],
                }
            );
            let Upload::Bytes(normalized) =
                normalized_archive(ArchiveSource::Bytes(&payload), &plan, None, 1024 * 1024).unwrap()
            else {
                panic!("expected in-memory normalized archive");
            };
            let mut seen = Vec::new();
            for_each_tar_member(ArchiveSource::Bytes(&normalized), 1024, 100, |m, r| {
                let mut content = Vec::new();
                r.read_to_end(&mut content).unwrap();
                seen.push((m.canonical_name.clone(), m.mode, content));
                Ok(())
            })
            .unwrap();
            assert_eq!(seen, vec![("tools/run.sh".into(), 0o755, b"#!".to_vec())]);
        }
    }

    #[test]
    fn rejects_unsafe_members_and_limits() {
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("symlink", build_tar(&[("link", b"", EntryType::Symlink, 0o777)])),
            ("hardlink", build_tar(&[("link", b"", EntryType::Link, 0o644)])),
            ("fifo", build_tar(&[("fifo", b"", EntryType::Fifo, 0o644)])),
            ("char", build_tar(&[("tty", b"", EntryType::Char, 0o644)])),
            ("absolute", build_tar(&[("/etc/passwd", b"x", EntryType::Regular, 0o644)])),
            ("parent", build_tar(&[("a/../../escape", b"x", EntryType::Regular, 0o644)])),
            ("control", build_tar(&[("a\nb", b"x", EntryType::Regular, 0o644)])),
            ("duplicate", build_tar(&[("a", b"x", EntryType::Regular, 0o644), ("./a", b"y", EntryType::Regular, 0o644)])),
            ("file parent", build_tar(&[("a", b"x", EntryType::Regular, 0o644), ("a/b", b"y", EntryType::Regular, 0o644)])),
            ("file and dir", build_tar(&[("a", b"x", EntryType::Regular, 0o644), ("a", b"", EntryType::Directory, 0o755)])),
            ("not a tar", vec![b'x'; 1024]),
            ("empty", Vec::new()),
        ];
        for (label, bytes) in cases {
            let err = plan_archive(ArchiveSource::Bytes(&bytes), 1024).expect_err(label);
            assert!(matches!(err, ArchiveError::Invalid(_)), "{label}: {err}");
        }
        // Oversized PAX metadata bomb
        let mut bomb = Vec::new();
        {
            let mut b = Builder::new(&mut bomb);
            let big_comment = vec![b'x'; 70_000];
            b.append_pax_extensions([("comment", big_comment.as_slice())]).unwrap();
            let mut h = Header::new_ustar();
            h.set_path("a").unwrap();
            h.set_size(1);
            h.set_mode(0o644);
            h.set_cksum();
            b.append(&h, Cursor::new(b"x")).unwrap();
            b.finish().unwrap();
        }
        assert!(matches!(plan_archive(ArchiveSource::Bytes(&bomb), 1024), Err(ArchiveError::Invalid(_))));
        // Exceeding max_bytes -> TooLarge
        let big = build_tar(&[("a", b"abc", EntryType::Regular, 0o644), ("b", b"abc", EntryType::Regular, 0o644)]);
        assert!(matches!(plan_archive(ArchiveSource::Bytes(&big), 5), Err(ArchiveError::TooLarge(_))));
        // Exceeding max_members -> Invalid
        let many = build_tar(&[("a", b"", EntryType::Regular, 0o644), ("b", b"", EntryType::Regular, 0o644), ("c", b"", EntryType::Regular, 0o644)]);
        assert!(matches!(plan_archive_with_limit(ArchiveSource::Bytes(&many), 1024, 2), Err(ArchiveError::Invalid(_))));
    }

    #[test]
    fn handles_long_pax_names() {
        let long_name = format!("dir/{}/file.txt", "a".repeat(140));
        let mut tar = Vec::new();
        {
            let mut builder = Builder::new(&mut tar);
            append_pax_regular_file(&mut builder, &long_name, 0o640, 5, &mut Cursor::new(b"hello")).unwrap();
            builder.finish().unwrap();
        }
        let plan = plan_archive(ArchiveSource::Bytes(&tar), 1024).unwrap();
        assert_eq!(plan.files, 1);
        assert_eq!(plan.total_bytes, 5);
        let Upload::Bytes(norm) = normalized_archive(ArchiveSource::Bytes(&tar), &plan, None, 1024).unwrap()
        else {
            panic!();
        };
        let mut found = None;
        for_each_tar_member(ArchiveSource::Bytes(&norm), 1024, 10, |m, r| {
            let mut body = Vec::new();
            r.read_to_end(&mut body).unwrap();
            found = Some((m.canonical_name.clone(), m.mode, body));
            Ok(())
        })
        .unwrap();
        assert_eq!(found, Some((long_name, 0o640, b"hello".to_vec())));
    }
}
