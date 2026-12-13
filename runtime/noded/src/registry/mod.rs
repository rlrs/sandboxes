//! The node registry, `direct-registry.sqlite`: SQLite ownership ledger from
//! admission through create and delete, owned exclusively by `ucloud-noded`.

mod error;
mod index;
mod record;
mod schema;
mod spec;
mod store;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{OptionalExtension, params};

pub use error::{RegistryError, Result};
pub use index::Snapshot;
pub use record::{
    DIRECT_REGISTRATION_VERSION, DiskClaim, DrainState, GrowthIntent, MIB, Phase, Registration,
    SPLIT_REGISTRATION_VERSION, is_operation_id,
};
pub use schema::{APPLICATION_ID, SCHEMA, SCHEMA_VERSION};
pub use spec::SandboxSpec;
pub(crate) use spec::{is_env_key, is_prefixed_digest, python_repr, validate_guest_path};
pub use store::ClaimsMb;

use spec::is_digest;
use store::{CLAIM_JOIN, ROW_CLAIM_MB, Store, Tx};

/// The registry file under the agent's state root.
pub const REGISTRY_FILE_NAME: &str = "direct-registry.sqlite";
const TRANSITION_FENCE: &str = "direct registration transition lost its ownership fence";

/// The rootfs identity `commit_rootfs` records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rootfs {
    pub rootfs_sha256: String,
    pub container_id: String,
    pub bundle: String,
    pub memory_directory: String,
}

/// A prepared project quota: (project ID, MiB, absolute path).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quota {
    pub project_id: i64,
    pub total_mb: i64,
    pub path: String,
}

/// `plan`'s arguments.
#[derive(Clone, Debug)]
pub struct PlanRequest {
    pub spec: SandboxSpec,
    pub sandbox_generation: i64,
    pub operation_id: String,
    pub runtime_compatibility_sha256: String,
    pub split_memory_backing: bool,
    /// A dynamic claim charged instead of the spec's maximum (split only).
    pub initial_claim: Option<DiskClaim>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrowthAction {
    Launch,
    Bind,
    Activate,
    Wait,
    Park,
    Terminal,
}

/// One step of [`Registry::growth_intent_steps`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrowthStep {
    pub sandbox_id: String,
    pub generation: i64,
    pub action: GrowthAction,
    pub job_id: String,
    pub launch_sha256: String,
    pub request_id: String,
}

impl GrowthAction {
    pub fn parse(action: &str) -> Result<GrowthAction> {
        Ok(match action {
            "launch" => GrowthAction::Launch,
            "bind" => GrowthAction::Bind,
            "activate" => GrowthAction::Activate,
            "wait" => GrowthAction::Wait,
            "park" => GrowthAction::Park,
            "terminal" => GrowthAction::Terminal,
            _ => return Err(RegistryError::invalid("invalid growth action")),
        })
    }
}

fn now_ns() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(1, |elapsed| elapsed.as_nanos() as i64)
}

fn mib(value: i64) -> i128 {
    i128::from(value) * i128::from(MIB)
}

/// The node registry; `Send + Sync`, owned exclusively by this daemon.
pub struct Registry {
    store: Store,
    drain: Mutex<DrainState>,
}

impl Registry {
    /// Open and exclusively own the registry file (a second live owner is refused).
    pub fn owner(path: impl Into<PathBuf>, hard_disk_capacity_mb: i64) -> Result<Registry> {
        let path = path.into();
        if !path.is_absolute() {
            return Err(RegistryError::invalid("direct registry path must be absolute"));
        }
        if hard_disk_capacity_mb < 0 {
            return Err(RegistryError::invalid("disk capacity cannot be negative"));
        }
        let store = Store::open(path, hard_disk_capacity_mb)?;
        let drain = store.read(|conn| Ok(schema::metadata(conn)?.drain))?;
        Ok(Registry { store, drain: Mutex::new(drain) })
    }

    pub fn path(&self) -> &std::path::Path {
        self.store.path()
    }

    pub fn close(&self) {
        self.store.close();
    }

    // Reads.

    pub fn get(&self, sandbox_id: &str) -> Result<Option<Arc<Registration>>> {
        Ok(self.store.index().rows.get(sandbox_id).cloned())
    }

    pub fn snapshot(&self) -> Result<Arc<Snapshot>> {
        self.store.index().snapshot()
    }

    pub fn list(&self) -> Result<Vec<Arc<Registration>>> {
        Ok(self.snapshot()?.records.clone())
    }

    pub fn activity_revision(&self) -> Result<i64> {
        Ok(self.store.index().revision)
    }

    /// Every registration's current charge in MiB, clamped at zero, keyed by
    /// (sandbox ID, generation). Cached per index revision.
    pub fn disk_claims_mb(&self) -> Result<ClaimsMb> {
        let index = self.store.index();
        if let Some((cached, claims)) = &*self.store.claims.lock().unwrap_or_else(|p| p.into_inner())
            && Arc::ptr_eq(cached, &index)
        {
            return Ok(claims.clone());
        }
        self.store.read(|conn| {
            let mut statement = conn.prepare_cached(&format!(
                "SELECT d.sandbox_id, d.sandbox_generation, {ROW_CLAIM_MB} FROM {CLAIM_JOIN}"
            ))?;
            let claims = statement
                .query_map([], |row| {
                    Ok(((row.get::<_, String>(0)?, row.get::<_, i64>(1)?), row.get::<_, i64>(2)?.max(0)))
                })?
                .collect::<rusqlite::Result<HashMap<_, _>>>()?;
            if schema::metadata(conn)?.activity_revision == index.revision {
                *self.store.claims.lock().unwrap_or_else(|p| p.into_inner()) = Some((index.clone(), claims.clone()));
            }
            Ok(claims)
        })
    }

    /// The current dynamic claim, or `None` for a fixed (legacy) claim.
    pub fn disk_claim(&self, sandbox_id: &str, sandbox_generation: i64) -> Result<Option<DiskClaim>> {
        self.store.read(|conn| {
            let row = conn
                .prepare_cached(
                    "SELECT workspace_mb, memory_mb, dynamic FROM registration_disk WHERE sandbox_id=? AND sandbox_generation=?",
                )?
                .query_row(params![sandbox_id, sandbox_generation], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
                })
                .optional()?;
            match row {
                Some((workspace_mb, memory_mb, dynamic)) if dynamic != 0 => DiskClaim::new(workspace_mb, memory_mb).map(Some),
                _ => Ok(None),
            }
        })
    }

    pub fn reflink_overlap_bytes(&self) -> Result<i64> {
        self.store.read(|conn| {
            Ok(conn.query_row("SELECT COALESCE(SUM(allocated_bytes),0) FROM reflink_overlaps", [], |row| row.get(0))?)
        })
    }

    pub fn growth_intents(&self) -> Result<Vec<GrowthIntent>> {
        self.store.read(|conn| {
            let mut statement = conn.prepare_cached("SELECT * FROM managed_growth ORDER BY sandbox_id")?;
            Ok(statement.query_map([], growth_row)?.collect::<rusqlite::Result<Vec<_>>>()?)
        })
    }

    pub fn load_drain(&self) -> Result<DrainState> {
        Ok(self.drain.lock().unwrap_or_else(|p| p.into_inner()).clone())
    }

    pub fn drain_since(&self, _since: Instant) -> Result<DrainState> {
        self.load_drain()
    }

    // Metadata writes (none bumps the clock).

    pub fn bind_runtime_compatibility(&self, expected_sha256: &str) -> Result<String> {
        if !is_digest(expected_sha256) {
            return Err(RegistryError::invalid("runtime compatibility digest is invalid"));
        }
        self.store.write(|tx| {
            let actual = tx.metadata()?.runtime_compatibility_sha256;
            if actual.as_ref().is_some_and(|actual| actual != expected_sha256) {
                return Err(RegistryError::registry("node state belongs to another runtime compatibility"));
            }
            let mut statement = tx.connection.prepare_cached("SELECT sandbox_id, image_id, record_json FROM registrations")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let record = schema::decode_row(row.get_ref(0)?, row.get_ref(1)?, row.get_ref(2)?)?;
                if record.runtime_compatibility_sha256 != expected_sha256 {
                    return Err(RegistryError::registry("direct registry contains another runtime compatibility"));
                }
            }
            if actual.is_none()
                && tx.connection.execute(
                    "UPDATE registry_metadata SET runtime_compatibility_sha256 = ? WHERE singleton = 1 AND runtime_compatibility_sha256 IS NULL",
                    [expected_sha256],
                )? != 1
            {
                return Err(RegistryError::registry("direct registry metadata changed"));
            }
            Ok(actual.unwrap_or_else(|| expected_sha256.to_owned()))
        })
    }

    pub fn save_drain(&self, drain: &DrainState) -> Result<()> {
        let encoded = drain.encode();
        DrainState::decode(&encoded)?;
        self.store.write(|tx| {
            if tx.connection.execute("UPDATE registry_metadata SET drain_json = ? WHERE singleton = 1", [&encoded])?
                != 1
            {
                return Err(RegistryError::registry("direct registry metadata changed"));
            }
            Ok(())
        })?;
        *self.drain.lock().unwrap_or_else(|p| p.into_inner()) = drain.clone();
        Ok(())
    }

    // Registration state machine.

    pub fn plan(&self, request: PlanRequest) -> Result<Arc<Registration>> {
        if request.sandbox_generation <= 0 {
            return Err(RegistryError::invalid("sandbox generation must be positive"));
        }
        if request.initial_claim.is_some() && !request.split_memory_backing {
            return Err(RegistryError::invalid("dynamic disk claims require split memory backing"));
        }
        let candidate = candidate(
            request.spec,
            request.sandbox_generation,
            request.operation_id,
            request.runtime_compatibility_sha256,
            request.split_memory_backing,
        )?;
        let initial_claim = request.initial_claim;
        self.store.write(|tx| {
            let compatibility = tx.metadata()?.runtime_compatibility_sha256;
            if compatibility.is_some_and(|bound| bound != candidate.runtime_compatibility_sha256) {
                return Err(RegistryError::registry("direct registration belongs to another runtime compatibility"));
            }
            if let Some(existing) = tx.get(candidate.sandbox_id())? {
                let replay = existing.sandbox_generation == candidate.sandbox_generation
                    && existing.operation_id == candidate.operation_id
                    && existing.spec == candidate.spec
                    && existing.runtime_compatibility_sha256 == candidate.runtime_compatibility_sha256;
                if replay {
                    return Ok(existing);
                }
                return Err(RegistryError::RegistrationOwned("sandbox already has another direct registration".into()));
            }
            let tombstone: Option<i64> = tx
                .connection
                .prepare_cached("SELECT generation FROM generation_tombstones WHERE sandbox_id = ?")?
                .query_row([candidate.sandbox_id()], |row| row.get(0))
                .optional()?;
            if tombstone.is_some_and(|generation| generation >= candidate.sandbox_generation) {
                return Err(RegistryError::conflict("direct registration is fenced by a tombstone"));
            }
            let claim_mb = match initial_claim {
                Some(claim) => claim.total_mb(),
                None => candidate.spec.requested_disk_mb().map_err(RegistryError::Invalid)?,
            };
            let capacity_mb = self.store.hard_disk_capacity_mb;
            if capacity_mb != 0 && tx.reserved_disk_bytes()? + mib(claim_mb) > mib(capacity_mb) {
                return Err(RegistryError::CapacityUnavailable(
                    "combined workspace and memory backing capacity exhausted".into(),
                ));
            }
            let sandbox_id = candidate.sandbox_id().to_owned();
            let written = tx.write(candidate, true)?;
            if let Some(claim) = initial_claim {
                set_dynamic_claim(tx, &sandbox_id, claim)?;
            }
            tx.bump_activity()?;
            Ok(written)
        })
    }

    fn transition(
        &self,
        sandbox_id: &str,
        revision: i64,
        from: &[Phase],
        expected_generation: Option<i64>,
        phase: Phase,
        change: impl FnOnce(&mut Registration),
    ) -> Result<Arc<Registration>> {
        self.store.write(|tx| {
            let record = tx.require(sandbox_id)?;
            if record.revision != revision
                || expected_generation.is_some_and(|generation| generation != record.sandbox_generation)
                || !from.contains(&record.phase)
            {
                return Err(RegistryError::conflict(TRANSITION_FENCE));
            }
            let mut updated = Registration::clone(&record);
            updated.phase = phase;
            updated.revision = record.revision + 1;
            updated.updated_ns = now_ns();
            change(&mut updated);
            updated.validate().map_err(RegistryError::Invalid)?;
            let written = tx.write(updated, false)?;
            tx.bump_activity()?;
            Ok(written)
        })
    }

    /// `quota_ready` to `rootfs_ready`, or with `quota` straight from `planned`.
    pub fn commit_rootfs(
        &self,
        sandbox_id: &str,
        expected_revision: i64,
        image_id: &str,
        rootfs: &Rootfs,
        quota: Option<&Quota>,
    ) -> Result<Arc<Registration>> {
        let from = if quota.is_some() { [Phase::Planned] } else { [Phase::QuotaReady] };
        self.transition(sandbox_id, expected_revision, &from, None, Phase::RootfsReady, |record| {
            set_rootfs(record, image_id, rootfs);
            if let Some(quota) = quota {
                set_quota(record, quota);
            }
        })
    }

    pub fn commit_owned(&self, sandbox_id: &str, expected_revision: i64) -> Result<Arc<Registration>> {
        self.transition(sandbox_id, expected_revision, &[Phase::RootfsReady], None, Phase::Owned, |_| {})
    }

    pub fn begin_delete(
        &self,
        sandbox_id: &str,
        expected_revision: i64,
        expected_generation: Option<i64>,
    ) -> Result<Arc<Registration>> {
        let from = [Phase::Planned, Phase::QuotaReady, Phase::RootfsReady, Phase::Owned];
        self.transition(sandbox_id, expected_revision, &from, expected_generation, Phase::Deleting, |_| {})
    }

    pub fn commit_deleted(&self, sandbox_id: &str, sandbox_generation: i64, expected_revision: i64) -> Result<()> {
        if sandbox_generation <= 0 {
            return Err(RegistryError::invalid("sandbox generation must be positive"));
        }
        self.store.write(|tx| {
            let record = tx.require(sandbox_id)?;
            if record.phase != Phase::Deleting
                || record.revision != expected_revision
                || record.sandbox_generation != sandbox_generation
            {
                return Err(RegistryError::conflict("direct deletion completion lost its ownership fence"));
            }
            let overlap = tx
                .connection
                .prepare_cached("SELECT 1 FROM reflink_overlaps WHERE sandbox_id=? AND sandbox_generation=? LIMIT 1")?
                .query_row(params![sandbox_id, sandbox_generation], |_| Ok(()))
                .optional()?;
            if overlap.is_some() {
                return Err(RegistryError::conflict("deletion retains unreconciled reflink overlap"));
            }
            tx.connection
                .prepare_cached(
                    "INSERT INTO generation_tombstones VALUES (?, ?) ON CONFLICT (sandbox_id) DO UPDATE SET generation = MAX(generation, excluded.generation)",
                )?
                .execute(params![sandbox_id, sandbox_generation])?;
            tx.connection.prepare_cached("DELETE FROM workspace_capacity WHERE sandbox_id=?")?.execute([sandbox_id])?;
            tx.connection
                .prepare_cached("DELETE FROM managed_growth WHERE sandbox_id=? AND generation=?")?
                .execute(params![sandbox_id, sandbox_generation])?;
            tx.connection
                .prepare_cached("DELETE FROM relay_wake_fences WHERE sandbox_id=? AND generation=?")?
                .execute(params![sandbox_id, sandbox_generation])?;
            tx.delete(sandbox_id)?;
            tx.bump_activity()
        })
    }

    // Growth forecasts and wake fences (none bumps the clock).

    pub fn relay_wake_fence(&self, sandbox_id: &str, generation: i64, request_id: &str, record: bool) -> Result<bool> {
        if generation < 1 || !is_operation_id(request_id) {
            return Err(RegistryError::invalid("invalid relay lifecycle identity"));
        }
        let owner = self.get(sandbox_id)?.ok_or_else(|| RegistryError::conflict("direct registration is absent"))?;
        if owner.sandbox_generation != generation {
            return Err(RegistryError::conflict("relay lifecycle generation changed"));
        }
        let present = self.store.read(|conn| {
            Ok(conn
                .prepare_cached("SELECT 1 FROM relay_wake_fences WHERE sandbox_id=? AND generation=? AND request_id=?")?
                .query_row(params![sandbox_id, generation, request_id], |_| Ok(()))
                .optional()?
                .is_some())
        })?;
        if present || !record {
            return Ok(present);
        }
        self.store.write(|tx| {
            if tx.require(sandbox_id)?.sandbox_generation != generation {
                return Err(RegistryError::conflict("relay lifecycle generation changed"));
            }
            insert_wake_fence(tx, sandbox_id, generation, request_id)?;
            Ok(true)
        })
    }

    pub fn growth_intent(
        &self,
        sandbox_id: &str,
        generation: i64,
        action: GrowthAction,
        job_id: &str,
        launch_sha256: &str,
        request_id: &str,
    ) -> Result<Option<GrowthIntent>> {
        self.store
            .write(|tx| growth_intent_step(tx, sandbox_id, generation, action, job_id, launch_sha256, request_id))
    }

    pub fn growth_intent_steps(&self, steps: &[GrowthStep]) -> Result<Vec<Result<Option<GrowthIntent>>>> {
        self.store.write(|tx| {
            let mut results = Vec::with_capacity(steps.len());
            for step in steps {
                tx.connection.execute_batch("SAVEPOINT growth")?;
                let GrowthStep { sandbox_id, generation, action, job_id, launch_sha256, request_id } = step;
                match growth_intent_step(tx, sandbox_id, *generation, *action, job_id, launch_sha256, request_id) {
                    Ok(intent) => results.push(Ok(intent)),
                    Err(error @ RegistryError::Unreadable { .. }) => return Err(error),
                    Err(error) => {
                        tx.connection.execute_batch("ROLLBACK TO growth")?;
                        results.push(Err(error));
                    }
                }
                tx.connection.execute_batch("RELEASE growth")?;
            }
            Ok(results)
        })
    }
}

fn candidate(
    spec: SandboxSpec,
    sandbox_generation: i64,
    operation_id: String,
    runtime_compatibility_sha256: String,
    split_memory_backing: bool,
) -> Result<Registration> {
    let now = now_ns();
    let incarnation = format!("{}.sandbox-{sandbox_generation}", spec.id());
    let (workspace_directory, memory_allocation_id, version) = if split_memory_backing {
        (format!("workspace-{incarnation}"), incarnation, SPLIT_REGISTRATION_VERSION)
    } else {
        (String::new(), String::new(), DIRECT_REGISTRATION_VERSION)
    };
    let record = Registration {
        spec,
        sandbox_generation,
        operation_id,
        runtime_compatibility_sha256,
        phase: Phase::Planned,
        revision: 1,
        created_ns: now,
        updated_ns: now,
        quota_project_id: None,
        quota_total_mb: None,
        quota_path: String::new(),
        image_id: String::new(),
        rootfs_sha256: String::new(),
        container_id: String::new(),
        bundle: String::new(),
        memory_directory: String::new(),
        workspace_directory,
        memory_allocation_id,
        migration_id: String::new(),
        migration_sha256: String::new(),
        version,
    };
    record.validate().map_err(RegistryError::Invalid)?;
    Ok(record)
}

fn set_quota(record: &mut Registration, quota: &Quota) {
    record.quota_project_id = Some(quota.project_id);
    record.quota_total_mb = Some(quota.total_mb);
    record.quota_path = quota.path.clone();
}

fn set_rootfs(record: &mut Registration, image_id: &str, rootfs: &Rootfs) {
    record.image_id = image_id.to_owned();
    record.rootfs_sha256 = rootfs.rootfs_sha256.clone();
    record.container_id = rootfs.container_id.clone();
    record.bundle = rootfs.bundle.clone();
    record.memory_directory = rootfs.memory_directory.clone();
}

fn set_dynamic_claim(tx: &Tx<'_>, sandbox_id: &str, claim: DiskClaim) -> Result<()> {
    tx.connection
        .prepare_cached(
            "UPDATE registration_disk SET reserved_mb=0, workspace_mb=?, memory_mb=?, dynamic=1 WHERE sandbox_id=?",
        )?
        .execute(params![claim.workspace_mb, claim.memory_mb, sandbox_id])?;
    Ok(())
}

fn growth_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<GrowthIntent> {
    Ok(GrowthIntent {
        sandbox_id: row.get(0)?,
        generation: row.get(1)?,
        job_id: row.get(2)?,
        launch_sha256: row.get(3)?,
        memory_bytes: row.get(4)?,
        phase: row.get(5)?,
        request_id: row.get(6)?,
    })
}

fn wake_fenced(tx: &Tx<'_>, sandbox_id: &str, generation: i64, request_id: &str) -> Result<bool> {
    Ok(tx
        .connection
        .prepare_cached("SELECT 1 FROM relay_wake_fences WHERE sandbox_id=? AND generation=? AND request_id=?")?
        .query_row(params![sandbox_id, generation, request_id], |_| Ok(()))
        .optional()?
        .is_some())
}

fn insert_wake_fence(tx: &Tx<'_>, sandbox_id: &str, generation: i64, request_id: &str) -> Result<()> {
    tx.connection
        .prepare_cached("INSERT OR IGNORE INTO relay_wake_fences VALUES (?,?,?)")?
        .execute(params![sandbox_id, generation, request_id])?;
    Ok(())
}

fn save_growth(tx: &Tx<'_>, intent: &GrowthIntent) -> Result<()> {
    tx.connection.prepare_cached("INSERT OR REPLACE INTO managed_growth VALUES (?,?,?,?,?,?,?)")?.execute(params![
        intent.sandbox_id,
        intent.generation,
        intent.job_id,
        intent.launch_sha256,
        intent.memory_bytes,
        intent.phase,
        intent.request_id
    ])?;
    Ok(())
}

fn growth_intent_step(
    tx: &Tx<'_>,
    sandbox_id: &str,
    generation: i64,
    action: GrowthAction,
    job_id: &str,
    launch_sha256: &str,
    request_id: &str,
) -> Result<Option<GrowthIntent>> {
    let owner = tx.require(sandbox_id)?;
    if owner.sandbox_generation != generation || owner.phase != Phase::Owned {
        return Err(RegistryError::conflict("growth intent lost incarnation ownership"));
    }
    let row = tx
        .connection
        .prepare_cached("SELECT * FROM managed_growth WHERE sandbox_id=?")?
        .query_row([sandbox_id], growth_row)
        .optional()?;
    if row.as_ref().is_some_and(|intent| intent.generation != generation) {
        return Err(RegistryError::conflict("growth intent has stale generation"));
    }
    let new_intent = |phase: &str, job_id: &str, launch_sha256: &str, request_id: &str| -> Result<GrowthIntent> {
        let memory_mb =
            owner.spec.memory_mb().ok_or_else(|| RegistryError::invalid("growth intent requires memory_mb"))?;
        Ok(GrowthIntent {
            sandbox_id: sandbox_id.to_owned(),
            generation,
            job_id: job_id.to_owned(),
            launch_sha256: launch_sha256.to_owned(),
            memory_bytes: memory_mb * MIB,
            phase: phase.to_owned(),
            request_id: request_id.to_owned(),
        })
    };
    let mut intent = row.clone();
    match action {
        GrowthAction::Launch | GrowthAction::Bind => {
            if job_id.is_empty() || !is_digest(launch_sha256) {
                return Err(RegistryError::invalid("invalid managed launch identity"));
            }
            match &mut intent {
                Some(existing) if existing.job_id.is_empty() => {
                    if action == GrowthAction::Bind {
                        existing.job_id = job_id.to_owned();
                        existing.launch_sha256 = launch_sha256.to_owned();
                        save_growth(tx, existing)?;
                    }
                    return Ok(intent);
                }
                Some(existing)
                    if (existing.job_id.as_str(), existing.launch_sha256.as_str()) == (job_id, launch_sha256) =>
                {
                    return Ok(intent);
                }
                Some(existing) if action == GrowthAction::Bind || existing.phase != "queued" => {
                    return Err(RegistryError::ManagedPrimaryOwned { job_id: existing.job_id.clone() });
                }
                Some(existing) => {
                    existing.job_id = job_id.to_owned();
                    existing.launch_sha256 = launch_sha256.to_owned();
                }
                None => intent = Some(new_intent("queued", job_id, launch_sha256, "")?),
            }
        }
        GrowthAction::Terminal => match &mut intent {
            Some(existing) if !job_id.is_empty() && (existing.job_id.is_empty() || existing.job_id == job_id) => {
                existing.phase = "terminal".into();
            }
            _ => return Ok(intent),
        },
        GrowthAction::Park => match &mut intent {
            Some(existing) if existing.phase != "terminal" && existing.phase != "queued" => {
                existing.phase = "parked".into()
            }
            _ => return Ok(intent),
        },
        GrowthAction::Wait => {
            if request_id.is_empty() || wake_fenced(tx, sandbox_id, generation, request_id)? {
                return Err(RegistryError::conflict("growth wait was superseded by wake"));
            }
            match &mut intent {
                None => intent = Some(new_intent("safe", "", "", request_id)?),
                Some(existing) if matches!(existing.phase.as_str(), "active" | "safe" | "parked") => {
                    if existing.phase != "parked" {
                        existing.phase = "safe".into();
                    }
                    existing.request_id = request_id.to_owned();
                }
                Some(_) => {}
            }
        }
        GrowthAction::Activate => match &mut intent {
            None => intent = Some(new_intent("active", "", "", request_id)?),
            Some(existing) if existing.phase == "queued" => {
                if (existing.job_id.as_str(), existing.launch_sha256.as_str()) == (job_id, launch_sha256) {
                    existing.phase = "active".into();
                    existing.request_id = request_id.to_owned();
                }
            }
            Some(existing)
                if existing.phase == "parked"
                    || (existing.phase == "safe"
                        && (existing.request_id.is_empty() || existing.request_id == request_id)) =>
            {
                existing.phase = "active".into();
                existing.request_id = request_id.to_owned();
            }
            Some(_) => {}
        },
    }
    if action == GrowthAction::Activate && !request_id.is_empty() {
        insert_wake_fence(tx, sandbox_id, generation, request_id)?;
    }
    if intent != row
        && let Some(intent) = &intent
    {
        save_growth(tx, intent)?;
    }
    Ok(intent)
}

#[cfg(test)]
mod tests;
