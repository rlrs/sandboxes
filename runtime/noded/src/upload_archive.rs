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
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

pub const TRANSFER_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_ARCHIVE_MEMBERS: usize = 10_000;
pub const MAX_NAME_BYTES: usize = 4096;
pub const MAX_COMPONENT_BYTES: usize = 255;
pub const MAX_DIRECTORY_ARGUMENT_BYTES: usize = 64 * 1024;
pub const MAX_METADATA_RECORD_BYTES: usize = 64 * 1024;
pub const IN_MEMORY_ARCHIVE_BYTES: u64 = 1024 * 1024;
pub const SHELL_UNAVAILABLE_EXIT: i32 = 69;
pub const DEFAULT_MIN_FREE_BYTES: u64 = 1024 * 1024 * 1024;
const BLOCK_SIZE: usize = 512;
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

/// Normalized plain PAX tar ready for the extraction helper's stdin.
pub enum NormalizedArchive {
    Bytes(Vec<u8>),
    File(ManagedStagedFile),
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
) -> Result<NormalizedArchive, ArchiveError> {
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
        return Ok(NormalizedArchive::File(staged));
    }
    let mut buffer = Vec::with_capacity((bound as usize).min(IN_MEMORY_ARCHIVE_BYTES as usize));
    write_normalized_tar(source, max_bytes, &mut buffer)?;
    Ok(NormalizedArchive::Bytes(buffer))
}

fn write_normalized_tar<W: Write>(source: ArchiveSource<'_>, max_bytes: u64, writer: &mut W) -> Result<(), ArchiveError> {
    for_each_tar_member(source, max_bytes, MAX_ARCHIVE_MEMBERS, |entry, reader| {
        if entry.is_reg {
            write_pax_regular_file(writer, &entry.canonical_name, entry.mode & 0o777, entry.size, reader)?;
        }
        Ok(())
    })?;
    writer.write_all(&[0u8; BLOCK_SIZE * 2])?;
    writer.flush()?;
    Ok(())
}

// --- Pure POSIX ustar / PAX / GNU-longname tar reader + bounded gzip ---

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

struct GzipReader {
    child: Child,
    stdout: Option<std::process::ChildStdout>,
    feeder: Option<std::thread::JoinHandle<()>>,
    remaining: u64,
    finished: bool,
}

impl GzipReader {
    fn open(source: &ArchiveSource<'_>, max_decompressed: u64) -> Result<Self, ArchiveError> {
        let mut command = Command::new("gzip");
        command.arg("-dc").stdout(Stdio::piped()).stderr(Stdio::null());
        let (child, feeder) = match source {
            ArchiveSource::File(file) => {
                let mut cloned = file.try_clone()?;
                cloned.seek(SeekFrom::Start(0))?;
                let child = command.stdin(Stdio::from(cloned)).spawn().map_err(|error| {
                    ArchiveError::Invalid(format!("invalid archive: gzip unavailable: {error}"))
                })?;
                (child, None)
            }
            ArchiveSource::Bytes(bytes) => {
                let mut child = command.stdin(Stdio::piped()).spawn().map_err(|error| {
                    ArchiveError::Invalid(format!("invalid archive: gzip unavailable: {error}"))
                })?;
                let mut stdin = child.stdin.take().expect("piped stdin");
                let owned = bytes.to_vec();
                let handle = std::thread::spawn(move || {
                    let _ = stdin.write_all(&owned);
                    let _ = stdin.flush();
                });
                (child, Some(handle))
            }
        };
        let mut child = child;
        let stdout = child.stdout.take().expect("piped stdout");
        Ok(GzipReader { child, stdout: Some(stdout), feeder, remaining: max_decompressed, finished: false })
    }

    fn finish(mut self) -> Result<(), ArchiveError> {
        self.finished = true;
        drop(self.stdout.take());
        let status = self.child.wait()?;
        if let Some(feeder) = self.feeder.take() {
            let _ = feeder.join();
        }
        if !status.success() {
            return Err(ArchiveError::Invalid("invalid archive: gzip decompression failed".into()));
        }
        Ok(())
    }
}

impl Read for GzipReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let Some(stdout) = self.stdout.as_mut() else {
            return Ok(0);
        };
        let n = stdout.read(buf)?;
        if n as u64 > self.remaining {
            self.remaining = 0;
            return Err(io::Error::new(io::ErrorKind::FileTooLarge, "decompressed archive exceeds size limit"));
        }
        self.remaining -= n as u64;
        Ok(n)
    }
}

impl Drop for GzipReader {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.child.kill();
            let _ = self.child.wait();
            if let Some(feeder) = self.feeder.take() {
                let _ = feeder.join();
            }
        }
    }
}

fn for_each_tar_member(
    source: ArchiveSource<'_>,
    max_bytes: u64,
    max_members: usize,
    mut visit: impl FnMut(&TarMember, &mut dyn Read) -> Result<(), ArchiveError>,
) -> Result<(), ArchiveError> {
    if is_gzip(&source)? {
        // Upper bound on decompressed tar bytes for a valid archive of `max_bytes`.
        let max_decompressed = max_bytes
            .saturating_add((max_members as u64).saturating_mul(MAX_NAME_BYTES as u64 + 1024))
            .saturating_add(4 * 1024 * 1024);
        let mut gz = GzipReader::open(&source, max_decompressed)?;
        let result = scan_tar(&mut gz, max_members, &mut visit);
        let finish_result = gz.finish();
        match (result, finish_result) {
            (Err(err), _) => Err(err),
            (Ok(()), Err(err)) => Err(err),
            (Ok(()), Ok(())) => Ok(()),
        }
    } else {
        match source {
            ArchiveSource::Bytes(bytes) => {
                let mut cursor = Cursor::new(bytes);
                scan_tar(&mut cursor, max_members, &mut visit)
            }
            ArchiveSource::File(file) => {
                let mut cloned = file.try_clone()?;
                cloned.seek(SeekFrom::Start(0))?;
                let mut reader = io::BufReader::new(cloned);
                scan_tar(&mut reader, max_members, &mut visit)
            }
        }
    }
}

fn read_exact_or_eof<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<usize, ArchiveError> {
    let mut offset = 0;
    while offset < buf.len() {
        match reader.read(&mut buf[offset..]) {
            Ok(0) => break,
            Ok(n) => offset += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::FileTooLarge => {
                return Err(ArchiveError::TooLarge("archive files exceed allowed size".into()));
            }
            Err(error) => return Err(ArchiveError::Invalid(format!("invalid archive: {error}"))),
        }
    }
    Ok(offset)
}

fn skip_exact<R: Read>(reader: &mut R, mut remaining: u64) -> Result<(), ArchiveError> {
    let mut scratch = [0u8; 8192];
    while remaining > 0 {
        let want = (remaining as usize).min(scratch.len());
        let got = read_exact_or_eof(reader, &mut scratch[..want])?;
        if got == 0 {
            return Err(ArchiveError::Invalid("invalid archive: unexpected end of data".into()));
        }
        remaining -= got as u64;
    }
    Ok(())
}

fn parse_tar_number(field: &[u8]) -> Result<u64, ArchiveError> {
    if field.is_empty() {
        return Err(ArchiveError::Invalid("invalid archive: empty numeric header field".into()));
    }
    // GNU base-256 extension (positive values only).
    if field[0] & 0x80 != 0 {
        if field[0] == 0xff {
            return Err(ArchiveError::Invalid("invalid archive: negative base-256 field".into()));
        }
        let mut value: u64 = u64::from(field[0] & 0x7f);
        for &byte in &field[1..] {
            value = value
                .checked_shl(8)
                .ok_or_else(|| ArchiveError::Invalid("invalid archive: numeric header overflow".into()))?
                | u64::from(byte);
        }
        return Ok(value);
    }
    let trimmed = field
        .split(|&b| b == 0)
        .next()
        .unwrap_or(&[])
        .iter()
        .copied()
        .skip_while(|&b| b == b' ')
        .collect::<Vec<_>>();
    let end = trimmed.iter().rposition(|&b| b != b' ').map_or(0, |i| i + 1);
    let digits = &trimmed[..end];
    if digits.is_empty() {
        return Ok(0);
    }
    let text = std::str::from_utf8(digits)
        .map_err(|_| ArchiveError::Invalid("invalid archive: non-ASCII octal header".into()))?;
    u64::from_str_radix(text, 8).map_err(|_| ArchiveError::Invalid("invalid archive: invalid octal header".into()))
}

fn verify_checksum(header: &[u8; BLOCK_SIZE]) -> Result<(), ArchiveError> {
    let expected = parse_tar_number(&header[148..156])?;
    let mut unsigned_sum: u64 = 0;
    let mut signed_sum: i64 = 0;
    for (idx, &byte) in header.iter().enumerate() {
        let effective = if (148..156).contains(&idx) { b' ' } else { byte };
        unsigned_sum += u64::from(effective);
        signed_sum += i64::from(effective as i8);
    }
    if expected == unsigned_sum || (signed_sum >= 0 && expected == signed_sum as u64) {
        Ok(())
    } else {
        Err(ArchiveError::Invalid("invalid archive: bad header checksum".into()))
    }
}

fn cstring_lossy(field: &[u8]) -> Result<String, ArchiveError> {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    String::from_utf8(field[..end].to_vec())
        .map_err(|_| ArchiveError::Invalid("invalid archive: header string is not UTF-8".into()))
}

#[derive(Default, Clone)]
struct PaxAttrs {
    path: Option<String>,
    size: Option<u64>,
    sparse: bool,
}

fn parse_pax_records(data: &[u8], out: &mut PaxAttrs) -> Result<(), ArchiveError> {
    let mut cursor = 0;
    while cursor < data.len() {
        let rest = &data[cursor..];
        let Some(space) = rest.iter().position(|&b| b == b' ') else {
            return Err(ArchiveError::Invalid("invalid archive: malformed PAX header".into()));
        };
        let len_str = std::str::from_utf8(&rest[..space])
            .map_err(|_| ArchiveError::Invalid("invalid archive: malformed PAX length".into()))?;
        let record_len: usize = len_str
            .parse()
            .map_err(|_| ArchiveError::Invalid("invalid archive: malformed PAX length".into()))?;
        if record_len < space + 2 || cursor + record_len > data.len() || rest[record_len - 1] != b'\n' {
            return Err(ArchiveError::Invalid("invalid archive: truncated PAX record".into()));
        }
        let body = &rest[space + 1..record_len - 1];
        if let Some(eq) = body.iter().position(|&b| b == b'=') {
            let key = &body[..eq];
            let val = &body[eq + 1..];
            if key == b"path" {
                let text = std::str::from_utf8(val)
                    .map_err(|_| ArchiveError::Invalid("invalid archive: non-UTF-8 PAX path".into()))?;
                out.path = Some(text.to_string());
            } else if key == b"size" {
                let text = std::str::from_utf8(val)
                    .map_err(|_| ArchiveError::Invalid("invalid archive: invalid PAX size".into()))?;
                let parsed: u64 = text
                    .parse()
                    .map_err(|_| ArchiveError::Invalid("invalid archive: invalid PAX size".into()))?;
                out.size = Some(parsed);
            } else if key.starts_with(b"GNU.sparse.") {
                out.sparse = true;
            }
        }
        cursor += record_len;
    }
    Ok(())
}

fn scan_tar<R: Read>(
    reader: &mut R,
    max_members: usize,
    visit: &mut impl FnMut(&TarMember, &mut dyn Read) -> Result<(), ArchiveError>,
) -> Result<(), ArchiveError> {
    let mut header = [0u8; BLOCK_SIZE];
    let mut global_pax = PaxAttrs::default();
    let mut next_pax: Option<PaxAttrs> = None;
    let mut next_long_name: Option<String> = None;
    let mut seen_any_block = false;
    let mut member_count: usize = 0;

    loop {
        let got = read_exact_or_eof(reader, &mut header)?;
        if got == 0 {
            if !seen_any_block {
                return Err(ArchiveError::Invalid("invalid archive: empty file".into()));
            }
            break;
        }
        if got < BLOCK_SIZE {
            return Err(ArchiveError::Invalid("invalid archive: truncated header".into()));
        }
        seen_any_block = true;
        if header.iter().all(|&b| b == 0) {
            // End-of-archive zero block; consume the optional second zero block.
            let _ = read_exact_or_eof(reader, &mut header)?;
            break;
        }
        verify_checksum(&header)?;

        let typeflag = header[156];
        let header_size = parse_tar_number(&header[124..136])?;
        let pad = |size: u64| -> u64 { (BLOCK_SIZE as u64 - (size % BLOCK_SIZE as u64)) % BLOCK_SIZE as u64 };

        // Extended metadata headers: refuse oversized metadata BEFORE allocating.
        if matches!(typeflag, b'x' | b'g' | b'X' | b'L' | b'K') {
            if header_size > MAX_METADATA_RECORD_BYTES as u64 {
                return Err(ArchiveError::Invalid("invalid archive: archive metadata record is too large".into()));
            }
            let mut meta = vec![0u8; header_size as usize];
            if read_exact_or_eof(reader, &mut meta)? < meta.len() {
                return Err(ArchiveError::Invalid("invalid archive: unexpected end of data".into()));
            }
            skip_exact(reader, pad(header_size))?;
            match typeflag {
                b'g' => parse_pax_records(&meta, &mut global_pax)?,
                b'x' | b'X' => {
                    let attrs = next_pax.get_or_insert_with(|| global_pax.clone());
                    parse_pax_records(&meta, attrs)?;
                }
                b'L' => {
                    let end = meta.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                    let text = String::from_utf8(meta[..end].to_vec())
                        .map_err(|_| ArchiveError::Invalid("invalid archive: non-UTF-8 GNU longname".into()))?;
                    next_long_name = Some(text);
                }
                b'K' => {}
                _ => unreachable!(),
            }
            continue;
        }

        member_count += 1;
        if member_count > max_members {
            return Err(ArchiveError::Invalid(format!("archive has more than {max_members} members")));
        }

        let pax = next_pax.take().unwrap_or_else(|| global_pax.clone());
        let long_name = next_long_name.take();
        let raw_name = if let Some(path) = pax.path {
            path
        } else if let Some(long_name) = long_name {
            long_name
        } else {
            let name = cstring_lossy(&header[0..100])?;
            let is_ustar = &header[257..262] == b"ustar";
            let prefix = if is_ustar { cstring_lossy(&header[345..500])? } else { String::new() };
            if prefix.is_empty() { name } else { format!("{prefix}/{name}") }
        };

        let size = pax.size.unwrap_or(header_size);
        let mode = parse_tar_number(&header[100..108])? as u32;
        let canonical_name = canonical_member_name(&raw_name)?;
        let is_dir = typeflag == b'5' || (typeflag == 0 && raw_name.ends_with('/'));
        let is_sparse = typeflag == b'S' || pax.sparse;
        let is_reg = !is_dir && matches!(typeflag, b'0' | 0 | b'7');
        let is_link = matches!(typeflag, b'1' | b'2');
        let member = TarMember { raw_name, canonical_name, mode, size, is_reg, is_dir, is_link, is_sparse };

        // Provide a bounded reader over the member's payload and drain any unread bytes + padding.
        let mut bounded = ExactReader { inner: reader, remaining: size };
        visit(&member, &mut bounded)?;
        let unread = bounded.remaining;
        if unread > 0 {
            skip_exact(reader, unread)?;
        }
        skip_exact(reader, pad(size))?;
    }
    Ok(())
}

struct ExactReader<'a, R: Read> {
    inner: &'a mut R,
    remaining: u64,
}

impl<R: Read> Read for ExactReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 || buf.is_empty() {
            return Ok(0);
        }
        let want = (self.remaining as usize).min(buf.len());
        let got = self.inner.read(&mut buf[..want])?;
        if got == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected end of tar member"));
        }
        self.remaining -= got as u64;
        Ok(got)
    }
}

// --- Pure PAX tar writer ---

fn format_pax_record(key: &str, value: &str) -> Vec<u8> {
    // Format: "<len> <key>=<value>\n" where <len> includes its own decimal digits.
    let suffix_len = 1 + key.len() + 1 + value.len() + 1;
    let mut digits = 1usize;
    loop {
        let total = digits + suffix_len;
        let actual_digits = total.to_string().len();
        if actual_digits == digits {
            return format!("{total} {key}={value}\n").into_bytes();
        }
        digits = actual_digits;
    }
}

fn write_tar_header(
    writer: &mut impl Write,
    name: &str,
    mode: u32,
    size: u64,
    typeflag: u8,
) -> Result<(), ArchiveError> {
    let mut header = [0u8; BLOCK_SIZE];
    let name_bytes = name.as_bytes();
    let copy_len = name_bytes.len().min(100);
    header[..copy_len].copy_from_slice(&name_bytes[..copy_len]);
    let write_octal = |slot: &mut [u8], val: u64| {
        let width = slot.len() - 1;
        let formatted = format!("{val:0width$o}");
        let bytes = formatted.as_bytes();
        let start = bytes.len().saturating_sub(width);
        let len = (bytes.len() - start).min(width);
        slot[..len].copy_from_slice(&bytes[start..start + len]);
        slot[width] = 0;
    };
    write_octal(&mut header[100..108], u64::from(mode & 0o7777));
    write_octal(&mut header[108..116], 0); // uid = 0
    write_octal(&mut header[116..124], 0); // gid = 0
    write_octal(&mut header[124..136], size.min(0o77777777777));
    write_octal(&mut header[136..148], 0); // mtime = 0
    header[148..156].fill(b' ');
    header[156] = typeflag;
    header[257..263].copy_from_slice(b"ustar\0");
    header[263..265].copy_from_slice(b"00");
    let checksum: u64 = header.iter().map(|&b| u64::from(b)).sum();
    let chk_text = format!("{checksum:06o}\0 ");
    header[148..156].copy_from_slice(chk_text.as_bytes());
    writer.write_all(&header)?;
    Ok(())
}

fn write_pax_regular_file(
    writer: &mut impl Write,
    name: &str,
    mode: u32,
    size: u64,
    reader: &mut dyn Read,
) -> Result<(), ArchiveError> {
    let needs_pax = name.len() > 100 || !name.is_ascii() || size > 0o77777777777;
    if needs_pax {
        let mut pax_body = Vec::new();
        if name.len() > 100 || !name.is_ascii() {
            pax_body.extend_from_slice(&format_pax_record("path", name));
        }
        if size > 0o77777777777 {
            pax_body.extend_from_slice(&format_pax_record("size", &size.to_string()));
        }
        write_tar_header(writer, "PaxHeader", 0o644, pax_body.len() as u64, b'x')?;
        writer.write_all(&pax_body)?;
        let pad = (BLOCK_SIZE - (pax_body.len() % BLOCK_SIZE)) % BLOCK_SIZE;
        if pad > 0 {
            writer.write_all(&[0u8; BLOCK_SIZE][..pad])?;
        }
    }
    let header_name = if name.len() <= 100 && name.is_ascii() { name } else { &name[..name.len().min(100)] };
    write_tar_header(writer, header_name, mode, size, b'0')?;
    let copied = io::copy(reader, writer)?;
    if copied != size {
        return Err(ArchiveError::Invalid("invalid archive: truncated file payload".into()));
    }
    let pad = ((BLOCK_SIZE as u64) - (size % BLOCK_SIZE as u64)) % (BLOCK_SIZE as u64);
    if pad > 0 {
        writer.write_all(&[0u8; BLOCK_SIZE][..pad as usize])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_tar(entries: &[(&str, &[u8], u8, u32)]) -> Vec<u8> {
        let mut out = Vec::new();
        for &(name, data, typeflag, mode) in entries {
            let size = if matches!(typeflag, b'0' | 0 | b'7') { data.len() as u64 } else { 0 };
            write_tar_header(&mut out, name, mode, size, typeflag).unwrap();
            if size > 0 {
                out.extend_from_slice(data);
                let pad = (BLOCK_SIZE - (data.len() % BLOCK_SIZE)) % BLOCK_SIZE;
                out.extend(std::iter::repeat_n(0u8, pad));
            }
        }
        out.extend_from_slice(&[0u8; BLOCK_SIZE * 2]);
        out
    }

    fn gzip_bytes(input: &[u8]) -> Vec<u8> {
        let mut child = Command::new("gzip")
            .arg("-c")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        output.stdout
    }

    #[test]
    fn plans_and_normalizes_plain_and_gzip_archives() {
        let tar = build_tar(&[
            ("./", b"", b'5', 0o755),
            ("./tools/run.sh", b"#!", b'0', 0o4755),
            ("tools", b"", b'5', 0o755),
            ("empty//leaf/", b"", b'5', 0o755),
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
            let NormalizedArchive::Bytes(normalized) =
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
            ("symlink", build_tar(&[("link", b"", b'2', 0o777)])),
            ("hardlink", build_tar(&[("link", b"", b'1', 0o644)])),
            ("fifo", build_tar(&[("fifo", b"", b'6', 0o644)])),
            ("char", build_tar(&[("tty", b"", b'3', 0o644)])),
            ("absolute", build_tar(&[("/etc/passwd", b"x", b'0', 0o644)])),
            ("parent", build_tar(&[("a/../../escape", b"x", b'0', 0o644)])),
            ("control", build_tar(&[("a\nb", b"x", b'0', 0o644)])),
            ("duplicate", build_tar(&[("a", b"x", b'0', 0o644), ("./a", b"y", b'0', 0o644)])),
            ("file parent", build_tar(&[("a", b"x", b'0', 0o644), ("a/b", b"y", b'0', 0o644)])),
            ("file and dir", build_tar(&[("a", b"x", b'0', 0o644), ("a", b"", b'5', 0o755)])),
            ("not a tar", vec![b'x'; 1024]),
            ("empty", Vec::new()),
        ];
        for (label, bytes) in cases {
            let err = plan_archive(ArchiveSource::Bytes(&bytes), 1024).expect_err(label);
            assert!(matches!(err, ArchiveError::Invalid(_)), "{label}: {err}");
        }
        // Oversized PAX metadata bomb
        let mut bomb = Vec::new();
        let pax = format_pax_record("comment", &"x".repeat(70_000));
        write_tar_header(&mut bomb, "PaxHeader", 0o644, pax.len() as u64, b'x').unwrap();
        bomb.extend_from_slice(&pax);
        assert!(matches!(plan_archive(ArchiveSource::Bytes(&bomb), 1024), Err(ArchiveError::Invalid(_))));
        // Exceeding max_bytes -> TooLarge
        let big = build_tar(&[("a", b"abc", b'0', 0o644), ("b", b"abc", b'0', 0o644)]);
        assert!(matches!(plan_archive(ArchiveSource::Bytes(&big), 5), Err(ArchiveError::TooLarge(_))));
        // Exceeding max_members -> Invalid
        let many = build_tar(&[("a", b"", b'0', 0o644), ("b", b"", b'0', 0o644), ("c", b"", b'0', 0o644)]);
        assert!(matches!(plan_archive_with_limit(ArchiveSource::Bytes(&many), 1024, 2), Err(ArchiveError::Invalid(_))));
    }

    #[test]
    fn handles_long_pax_names() {
        let long_name = format!("dir/{}/file.txt", "a".repeat(140));
        let mut tar = Vec::new();
        write_pax_regular_file(&mut tar, &long_name, 0o640, 5, &mut Cursor::new(b"hello")).unwrap();
        tar.extend_from_slice(&[0u8; BLOCK_SIZE * 2]);
        let plan = plan_archive(ArchiveSource::Bytes(&tar), 1024).unwrap();
        assert_eq!(plan.files, 1);
        assert_eq!(plan.total_bytes, 5);
        let NormalizedArchive::Bytes(norm) = normalized_archive(ArchiveSource::Bytes(&tar), &plan, None, 1024).unwrap()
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
