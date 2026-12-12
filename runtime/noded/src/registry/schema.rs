//! The SQLite file: schema v9 DDL, connection pragmas, creation and validation.

use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::types::{Value as SqlValue, ValueRef};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

use super::error::{RegistryError, Result};
use super::record::{DrainState, Registration};
use super::spec::is_digest;

pub const APPLICATION_ID: i64 = 0x5543_5247;
pub const SCHEMA_VERSION: i64 = 9;
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

pub const SCHEMA: &str = r#"
        CREATE TABLE registry_metadata (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            activity_revision INTEGER NOT NULL CHECK (activity_revision >= 0),
            runtime_compatibility_sha256 TEXT CHECK (
                runtime_compatibility_sha256 IS NULL OR (
                    length(runtime_compatibility_sha256) = 64 AND
                    runtime_compatibility_sha256 NOT GLOB '*[^0-9a-f]*'
                )
            ),
            drain_json TEXT NOT NULL CHECK (json_valid(drain_json))
        ) STRICT;
        CREATE TABLE registrations (
            sandbox_id TEXT PRIMARY KEY,
            image_id TEXT NOT NULL,
            record_json TEXT NOT NULL CHECK (json_valid(record_json))
        ) STRICT;
        CREATE TABLE generation_tombstones (
            sandbox_id TEXT PRIMARY KEY,
            generation INTEGER NOT NULL CHECK (generation > 0)
        ) STRICT;
        CREATE TABLE migration_tombstones (
            sandbox_id TEXT NOT NULL,
            migration_id TEXT NOT NULL,
            PRIMARY KEY (sandbox_id, migration_id)
        ) STRICT;
        CREATE INDEX registrations_image_id ON registrations (image_id);
        CREATE TABLE relay_wake_fences (
            sandbox_id TEXT NOT NULL,
            generation INTEGER NOT NULL CHECK (generation > 0),
            request_id TEXT NOT NULL,
            PRIMARY KEY (sandbox_id, generation, request_id)
        ) STRICT;
        CREATE TABLE managed_growth (
            sandbox_id TEXT PRIMARY KEY,
            generation INTEGER NOT NULL CHECK (generation > 0),
            job_id TEXT NOT NULL,
            launch_sha256 TEXT NOT NULL,
            memory_bytes INTEGER NOT NULL CHECK (memory_bytes > 0),
            phase TEXT NOT NULL CHECK (phase IN ('queued','active','safe','parked','terminal')),
            request_id TEXT NOT NULL
        ) STRICT;
        CREATE TABLE reflink_overlaps (
            sandbox_id TEXT NOT NULL,
            sandbox_generation INTEGER NOT NULL CHECK (sandbox_generation > 0),
            hibernation_generation INTEGER NOT NULL CHECK (hibernation_generation > 0),
            allocated_bytes INTEGER NOT NULL CHECK (allocated_bytes >= 0),
            manifest_sha256 TEXT NOT NULL CHECK (
                length(manifest_sha256) = 64 AND
                manifest_sha256 NOT GLOB '*[^0-9a-f]*'
            ),
            PRIMARY KEY (sandbox_id, sandbox_generation, hibernation_generation)
        ) STRICT;
        CREATE TABLE workspace_capacity (
            sandbox_id TEXT PRIMARY KEY,
            sandbox_generation INTEGER NOT NULL CHECK (sandbox_generation > 0),
            mount_epoch INTEGER NOT NULL CHECK (mount_epoch >= 0),
            released_mb INTEGER NOT NULL CHECK (released_mb >= 0)
        ) STRICT;
        CREATE TABLE registration_disk (
            sandbox_id TEXT PRIMARY KEY,
            sandbox_generation INTEGER NOT NULL CHECK (sandbox_generation > 0),
            reserved_mb INTEGER NOT NULL CHECK (reserved_mb >= 0),
            workspace_mb INTEGER NOT NULL CHECK (workspace_mb >= 0),
            memory_mb INTEGER NOT NULL CHECK (memory_mb >= 0),
            dynamic INTEGER NOT NULL CHECK (dynamic IN (0, 1))
        ) STRICT;
        INSERT INTO registry_metadata VALUES (
            1,
            0,
            NULL,
            '{"admission_open":true,"drain_activity_epoch":0,"draining":false,"token":""}'
        );
    "#;

/// The metadata row: activity revision, bound compatibility, drain state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metadata {
    pub activity_revision: i64,
    pub runtime_compatibility_sha256: Option<String>,
    pub drain: DrainState,
}

fn statements() -> impl Iterator<Item = &'static str> {
    SCHEMA.split(';').map(str::trim).filter(|statement| !statement.is_empty())
}

pub fn open(path: &Path) -> Result<Connection> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let connection = Connection::open_with_flags(path, flags)?;
    connection.busy_timeout(BUSY_TIMEOUT)?;
    connection.execute_batch("PRAGMA trusted_schema = OFF; PRAGMA synchronous = FULL")?;
    Ok(connection)
}

pub fn versions(connection: &Connection) -> Result<(i64, i64)> {
    Ok((
        connection.query_row("PRAGMA application_id", [], |row| row.get(0))?,
        connection.query_row("PRAGMA user_version", [], |row| row.get(0))?,
    ))
}

fn journal_mode(connection: &Connection) -> Result<String> {
    Ok(connection.query_row("PRAGMA journal_mode", [], |row| row.get(0))?)
}

pub fn validate_schema(connection: &Connection) -> Result<Metadata> {
    if versions(connection)? != (APPLICATION_ID, SCHEMA_VERSION) || journal_mode(connection)? != "wal" {
        return Err(RegistryError::registry("direct registry schema is invalid"));
    }
    metadata(connection)
}

fn enable_wal(connection: &Connection) -> Result<String> {
    let deadline = Instant::now() + BUSY_TIMEOUT;
    loop {
        match connection.query_row("PRAGMA journal_mode = WAL", [], |row| row.get::<_, String>(0)) {
            Ok(mode) => return Ok(mode),
            Err(error) => {
                let text = error.to_string().to_lowercase();
                if !(text.contains("busy") || text.contains("locked")) || Instant::now() >= deadline {
                    return Err(error.into());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

/// Create an empty schema v9 file, refuse an older one, and validate metadata.
pub fn ensure_schema(connection: &Connection) -> Result<Metadata> {
    let (application_id, version) = versions(connection)?;
    if (application_id, version) == (APPLICATION_ID, SCHEMA_VERSION) {
        return validate_schema(connection);
    }
    if application_id == APPLICATION_ID {
        return Err(RegistryError::registry(format!(
            "direct registry schema version {version} is unsupported; this release reads only version {SCHEMA_VERSION}"
        )));
    }
    if enable_wal(connection)? != "wal" {
        return Err(RegistryError::registry("direct registry cannot enable durable journaling"));
    }
    connection.execute_batch("BEGIN IMMEDIATE")?;
    let has_schema = connection
        .query_row("SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' LIMIT 1", [], |_| Ok(()))
        .optional()?
        .is_some();
    if versions(connection)? == (0, 0) && !has_schema {
        for statement in statements() {
            connection.execute_batch(statement)?;
        }
        connection.execute_batch(&format!(
            "PRAGMA application_id = {APPLICATION_ID}; PRAGMA user_version = {SCHEMA_VERSION}"
        ))?;
    }
    let meta = validate_schema(connection)?;
    connection.execute_batch("COMMIT")?;
    Ok(meta)
}

pub fn decode_row(sandbox_id: ValueRef<'_>, image_id: ValueRef<'_>, encoded: ValueRef<'_>) -> Result<Registration> {
    let text = |value: ValueRef<'_>| match value {
        ValueRef::Text(bytes) => std::str::from_utf8(bytes).ok().map(str::to_owned),
        _ => None,
    };
    match (text(sandbox_id), text(image_id), text(encoded)) {
        (Some(sandbox_id), Some(image_id), Some(encoded)) => Registration::decode(&sandbox_id, &image_id, &encoded),
        _ => Err(RegistryError::registry("direct registration row is invalid")),
    }
}

pub fn write_disk_claim(connection: &Connection, record: &Registration) -> Result<()> {
    let reserved_mb = match record.quota_total_mb {
        Some(total) => total,
        None => record.spec.requested_disk_mb().map_err(RegistryError::Invalid)?,
    };
    connection
        .prepare_cached(
            "INSERT INTO registration_disk VALUES (?, ?, ?, 0, 0, 0) ON CONFLICT (sandbox_id) DO UPDATE SET \
             sandbox_generation=excluded.sandbox_generation, reserved_mb=excluded.reserved_mb \
             WHERE registration_disk.dynamic = 0",
        )?
        .execute(rusqlite::params![record.sandbox_id(), record.sandbox_generation, reserved_mb])?;
    Ok(())
}

pub fn metadata(connection: &Connection) -> Result<Metadata> {
    let row = connection
        .prepare_cached(
            "SELECT activity_revision, runtime_compatibility_sha256, drain_json FROM registry_metadata WHERE singleton = 1",
        )?
        .query_row([], |row| Ok((row.get::<_, SqlValue>(0)?, row.get::<_, SqlValue>(1)?, row.get::<_, SqlValue>(2)?)))
        .optional()?;
    checked_metadata(row.as_ref().map(|(a, b, c)| (ValueRef::from(a), ValueRef::from(b), ValueRef::from(c))))
}

pub fn checked_metadata(row: Option<(ValueRef<'_>, ValueRef<'_>, ValueRef<'_>)>) -> Result<Metadata> {
    let invalid = || RegistryError::registry("direct registry metadata is invalid");
    let (revision, compatibility, drain) = row.ok_or_else(invalid)?;
    let activity_revision = match revision {
        ValueRef::Integer(value) if value >= 0 => value,
        _ => return Err(invalid()),
    };
    let runtime_compatibility_sha256 = match compatibility {
        ValueRef::Null => None,
        ValueRef::Text(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) if is_digest(text) => Some(text.to_owned()),
            _ => return Err(invalid()),
        },
        _ => return Err(invalid()),
    };
    let drain = match drain {
        ValueRef::Text(bytes) => DrainState::decode(std::str::from_utf8(bytes).map_err(|_| invalid())?)?,
        _ => return Err(invalid()),
    };
    Ok(Metadata { activity_revision, runtime_compatibility_sha256, drain })
}
