//! Registry tests: lifecycle CAS, tombstones, capacity, growth intents, group commit, and persistence.

use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use serde_json::json;

use super::*;

pub(crate) struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new(name: &str) -> TempDir {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "noded-registry-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        TempDir(path)
    }

    fn registry(&self) -> PathBuf {
        self.0.join("registry.sqlite")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const COMPAT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn spec(sandbox_id: &str) -> SandboxSpec {
    SandboxSpec::from_dict(&json!({
        "id": sandbox_id,
        "image": format!("registry/image@sha256:{}", "a".repeat(64)),
        "memory_mb": 1024,
        "disk_mb": 2048,
    }))
    .unwrap()
}

fn parkable_spec(sandbox_id: &str) -> SandboxSpec {
    SandboxSpec::from_dict(&json!({
        "id": sandbox_id,
        "image": format!("registry/image@sha256:{}", "a".repeat(64)),
        "memory_mb": 1024,
        "disk_mb": 2048,
        "parkable": true,
    }))
    .unwrap()
}

fn request(spec: SandboxSpec, generation: i64) -> PlanRequest {
    PlanRequest {
        spec,
        sandbox_generation: generation,
        operation_id: format!("create:{generation}"),
        runtime_compatibility_sha256: COMPAT.into(),
        split_memory_backing: false,
        initial_claim: None,
    }
}

fn plan(registry: &Registry, sandbox_id: &str, generation: i64) -> Result<Arc<Registration>> {
    registry.plan(request(spec(sandbox_id), generation))
}

fn quota(root: &Path, sandbox_id: &str, generation: i64) -> Quota {
    Quota {
        project_id: 200_000 + generation,
        total_mb: 4096,
        path: root.join("quota").join(sandbox_id).display().to_string(),
    }
}

fn rootfs(root: &Path, sandbox_id: &str, generation: i64) -> Rootfs {
    Rootfs {
        rootfs_sha256: "d".repeat(64),
        container_id: format!("{generation:064x}"),
        bundle: root.join("bundles").join(sandbox_id).display().to_string(),
        memory_directory: format!("{sandbox_id}.{generation}"),
    }
}

fn image() -> String {
    format!("sha256:{}", "e".repeat(64))
}

fn owned(registry: &Registry, root: &Path, sandbox_id: &str, generation: i64) -> Arc<Registration> {
    let planned = plan(registry, sandbox_id, generation).unwrap();
    let ready = registry
        .commit_rootfs(sandbox_id, planned.revision, &image(), &rootfs(root, sandbox_id, generation), Some(&quota(root, sandbox_id, generation)))
        .unwrap();
    registry.commit_owned(sandbox_id, ready.revision).unwrap()
}

fn delete(registry: &Registry, record: &Registration) {
    let deleting = registry.begin_delete(record.sandbox_id(), record.revision, None).unwrap();
    registry.commit_deleted(record.sandbox_id(), record.sandbox_generation, deleting.revision).unwrap();
}

fn message<T>(result: Result<T>) -> String {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(error) => error.message().to_owned(),
    }
}

fn raw(path: &Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    connection.busy_timeout(Duration::from_secs(30)).unwrap();
    connection
}

#[test]
fn create_writes_three_commits_and_persists_across_reopen() {
    let dir = TempDir::new("create");
    let owner = Registry::owner(dir.registry(), 0).unwrap();
    assert_eq!(owner.activity_revision().unwrap(), 0);
    let planned = plan(&owner, "sandbox", 1).unwrap();
    assert_eq!((planned.phase, planned.revision, planned.version), (Phase::Planned, 1, 3));
    let ready = owner
        .commit_rootfs("sandbox", 1, &image(), &rootfs(&dir.0, "sandbox", 1), Some(&quota(&dir.0, "sandbox", 1)))
        .unwrap();
    let owned = owner.commit_owned("sandbox", ready.revision).unwrap();
    assert_eq!((owned.phase, owned.revision, owned.quota_total_mb), (Phase::Owned, 3, Some(4096)));
    assert_eq!(owner.activity_revision().unwrap(), 3);
    assert_eq!(owner.get("sandbox").unwrap().unwrap(), owned);
    assert_eq!(owner.disk_claims_mb().unwrap(), HashMap::from([(("sandbox".to_string(), 1), 4096)]));
    let expected_list = owner.list().unwrap();
    let expected_claims = owner.disk_claims_mb().unwrap();
    let mode = std::fs::metadata(dir.registry()).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    drop(owner);
    let reopened = Registry::owner(dir.registry(), 0).unwrap();
    assert_eq!(reopened.list().unwrap(), expected_list);
    assert_eq!(reopened.activity_revision().unwrap(), 3);
    assert_eq!(reopened.disk_claims_mb().unwrap(), expected_claims);
}

#[test]
fn exact_plan_replay_is_idempotent_but_mismatch_conflicts() {
    let dir = TempDir::new("replay");
    let registry = Registry::owner(dir.registry(), 0).unwrap();
    let first = plan(&registry, "sandbox", 1).unwrap();
    assert_eq!(plan(&registry, "sandbox", 1).unwrap(), first);
    let ready = registry
        .commit_rootfs("sandbox", 1, &image(), &rootfs(&dir.0, "sandbox", 1), Some(&quota(&dir.0, "sandbox", 1)))
        .unwrap();
    assert_eq!(plan(&registry, "sandbox", 1).unwrap(), ready);
    assert_eq!(registry.activity_revision().unwrap(), 2);
    let mut other = request(spec("sandbox"), 1);
    other.operation_id = "create:other".into();
    let error = registry.plan(other).unwrap_err();
    assert!(matches!(error, RegistryError::RegistrationOwned(_)) && error.is_conflict());
    assert_eq!(error.message(), "sandbox already has another direct registration");
    assert_eq!(message(plan(&registry, "sandbox", 2)), "sandbox already has another direct registration");
    let mut changed = request(spec("sandbox"), 1);
    changed.spec =
        SandboxSpec::from_dict(&json!({"id":"sandbox","image":"other","memory_mb":1024,"disk_mb":2048})).unwrap();
    assert!(matches!(registry.plan(changed), Err(RegistryError::RegistrationOwned(_))));
}

#[test]
fn transitions_are_compare_and_swap() {
    let dir = TempDir::new("cas");
    let registry = Registry::owner(dir.registry(), 0).unwrap();
    plan(&registry, "sandbox", 1).unwrap();
    assert_eq!(message(registry.commit_owned("sandbox", 1)), TRANSITION_FENCE);
    assert_eq!(
        message(registry.commit_rootfs("sandbox", 2, &image(), &rootfs(&dir.0, "sandbox", 1), Some(&quota(&dir.0, "sandbox", 1)))),
        TRANSITION_FENCE
    );
    assert_eq!(
        message(registry.commit_rootfs("absent", 1, &image(), &rootfs(&dir.0, "absent", 1), Some(&quota(&dir.0, "absent", 1)))),
        "direct registration is absent"
    );
    let bad = Quota { path: "relative".into(), ..quota(&dir.0, "sandbox", 1) };
    let error = registry
        .commit_rootfs("sandbox", 1, &image(), &rootfs(&dir.0, "sandbox", 1), Some(&bad))
        .unwrap_err();
    assert_eq!(error, RegistryError::Invalid("direct registration quota path must be absolute".into()));
    assert_eq!(registry.activity_revision().unwrap(), 1);
    let ready = registry
        .commit_rootfs("sandbox", 1, &image(), &rootfs(&dir.0, "sandbox", 1), Some(&quota(&dir.0, "sandbox", 1)))
        .unwrap();
    assert_eq!(message(registry.begin_delete("sandbox", ready.revision, Some(2))), TRANSITION_FENCE);
    let deleting = registry.begin_delete("sandbox", ready.revision, Some(1)).unwrap();
    assert_eq!(
        message(registry.commit_deleted("sandbox", 1, ready.revision)),
        "direct deletion completion lost its ownership fence"
    );
    assert_eq!(
        message(registry.commit_deleted("sandbox", 0, deleting.revision)),
        "sandbox generation must be positive"
    );
    registry.commit_deleted("sandbox", 1, deleting.revision).unwrap();
    assert_eq!(registry.activity_revision().unwrap(), 4);
    assert!(registry.list().unwrap().is_empty());
}

#[test]
fn concurrent_cas_allows_one_transition() {
    let dir = TempDir::new("cas-race");
    let owner = Registry::owner(dir.registry(), 0).unwrap();
    let planned = plan(&owner, "sandbox", 1).unwrap();
    let results: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    owner.commit_rootfs("sandbox", planned.revision, &image(), &rootfs(&dir.0, "sandbox", 1), Some(&quota(&dir.0, "sandbox", 1)))
                })
            })
            .collect();
        handles.into_iter().map(|handle| handle.join().unwrap()).collect()
    });
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert!(results.iter().filter_map(|result| result.as_ref().err()).all(|error| error.message() == TRANSITION_FENCE));
    assert_eq!(owner.activity_revision().unwrap(), 2);
}

#[test]
fn delete_tombstone_fences_delayed_create() {
    let dir = TempDir::new("tombstone");
    let registry = Registry::owner(dir.registry(), 0).unwrap();
    let record = owned(&registry, &dir.0, "sandbox", 7);
    delete(&registry, &record);
    for generation in [6, 7] {
        let error = plan(&registry, "sandbox", generation).unwrap_err();
        assert!(matches!(error, RegistryError::Conflict(_)));
        assert_eq!(error.message(), "direct registration is fenced by a tombstone");
    }
    drop(registry);
    let reopened = Registry::owner(dir.registry(), 0).unwrap();
    assert_eq!(message(plan(&reopened, "sandbox", 7)), "direct registration is fenced by a tombstone");
    assert_eq!(plan(&reopened, "sandbox", 8).unwrap().sandbox_generation, 8);
}

#[test]
fn capacity_admission_and_dynamic_claims() {
    let dir = TempDir::new("capacity");
    let registry = Registry::owner(dir.registry(), 10_000).unwrap();
    registry.plan(request(parkable_spec("a"), 1)).unwrap();
    let error = registry.plan(request(parkable_spec("b"), 1)).unwrap_err();
    assert!(matches!(error, RegistryError::CapacityUnavailable(_)) && error.is_conflict());
    assert_eq!(error.message(), "combined workspace and memory backing capacity exhausted");
    assert!(registry.get("b").unwrap().is_none());
    let split = PlanRequest {
        split_memory_backing: true,
        initial_claim: Some(DiskClaim::new(1024, 64).unwrap()),
        ..request(parkable_spec("b"), 1)
    };
    let planned = registry.plan(split).unwrap();
    assert_eq!(planned.workspace_directory, "workspace-b.sandbox-1");
    assert_eq!(registry.disk_claim("b", 1).unwrap(), Some(DiskClaim { workspace_mb: 1024, memory_mb: 64 }));
    assert_eq!(registry.disk_claim("a", 1).unwrap(), None);
    let without_split = PlanRequest { initial_claim: Some(DiskClaim::new(1, 1).unwrap()), ..request(spec("c"), 1) };
    assert_eq!(message(registry.plan(without_split)), "dynamic disk claims require split memory backing");
    let claims = registry.disk_claims_mb().unwrap();
    assert_eq!(claims[&("a".to_string(), 1)], 5184);
    assert_eq!(claims[&("b".to_string(), 1)], 1088);
}

#[test]
fn queued_launch_is_replaceable_but_activated_launch_is_not() {
    let dir = TempDir::new("growth");
    let registry = Registry::owner(dir.registry(), 0).unwrap();
    owned(&registry, &dir.0, "sandbox", 3);
    let revision = registry.activity_revision().unwrap();
    let first = ("first", "1".repeat(64));
    let second = ("second", "2".repeat(64));
    let growth = |action: &str, identity: (&str, &str)| {
        registry.growth_intent("sandbox", 3, GrowthAction::parse(action).unwrap(), identity.0, identity.1, "")
    };
    let phase = |action: &str, identity: (&str, &str)| growth(action, identity).unwrap().unwrap().phase;
    assert_eq!(phase("launch", (first.0, &first.1)), "queued");
    let replaced = growth("launch", (second.0, &second.1)).unwrap().unwrap();
    assert_eq!((replaced.job_id.as_str(), replaced.phase.as_str()), ("second", "queued"));
    assert_eq!(replaced.memory_bytes, 1024 * MIB);
    assert_eq!(phase("activate", (first.0, &first.1)), "queued");
    assert_eq!(phase("activate", ("", "")), "queued");
    assert_eq!(phase("park", ("", "")), "queued");
    assert_eq!(phase("activate", (second.0, &second.1)), "active");
    let error = growth("launch", (first.0, &first.1)).unwrap_err();
    assert_eq!(error, RegistryError::ManagedPrimaryOwned { job_id: "second".into() });
    assert!(error.is_conflict());
    assert_eq!(error.message(), "sandbox generation already owns another primary process");
    assert_eq!(phase("park", ("", "")), "parked");
    assert!(growth("launch", (first.0, &first.1)).is_err());
    assert_eq!(phase("activate", ("", "")), "active");
    let intents = registry.growth_intents().unwrap();
    assert_eq!(
        intents.iter().map(|i| (i.job_id.as_str(), i.phase.as_str())).collect::<Vec<_>>(),
        [("second", "active")]
    );
    assert_eq!(GrowthAction::parse("fly").unwrap_err().message(), "invalid growth action");
    assert_eq!(registry.activity_revision().unwrap(), revision);
}

#[test]
fn growth_steps_commit_together_and_fail_alone() {
    let dir = TempDir::new("growth-batch");
    let registry = Registry::owner(dir.registry(), 0).unwrap();
    owned(&registry, &dir.0, "a", 1);
    owned(&registry, &dir.0, "b", 1);
    let step = |id: &str, action: GrowthAction, req: &str| GrowthStep {
        sandbox_id: id.into(),
        generation: 1,
        action,
        job_id: String::new(),
        launch_sha256: String::new(),
        request_id: req.into(),
    };
    let results = registry
        .growth_intent_steps(&[
            step("a", GrowthAction::Wait, "req-1"),
            step("b", GrowthAction::Activate, "req-2"),
            step("b", GrowthAction::Wait, "req-2"),
            step("missing", GrowthAction::Wait, "req-3"),
        ])
        .unwrap();
    assert_eq!(results[0].as_ref().unwrap().as_ref().unwrap().phase, "safe");
    assert_eq!(results[1].as_ref().unwrap().as_ref().unwrap().phase, "active");
    assert_eq!(results[2].as_ref().unwrap_err().message(), "growth wait was superseded by wake");
    assert_eq!(results[3].as_ref().unwrap_err().message(), "direct registration is absent");
    assert!(registry.relay_wake_fence("b", 1, "req-2", false).unwrap());
    assert!(!registry.relay_wake_fence("a", 1, "req-9", false).unwrap());
    assert!(registry.relay_wake_fence("a", 1, "req-9", true).unwrap());
    assert!(registry.relay_wake_fence("a", 1, "req-9", false).unwrap());
    assert_eq!(message(registry.relay_wake_fence("a", 2, "req-9", false)), "relay lifecycle generation changed");
    assert_eq!(message(registry.relay_wake_fence("a", 1, "bad id", false)), "invalid relay lifecycle identity");
    let record = registry.get("b").unwrap().unwrap();
    delete(&registry, &record);
    assert_eq!(registry.growth_intents().unwrap().len(), 1);
}

#[test]
fn queued_writers_share_one_commit_and_fail_alone() {
    let dir = TempDir::new("group");
    let owner = Registry::owner(dir.registry(), 0).unwrap();
    let planned = plan(&owner, "a", 1).unwrap();
    let commits = owner.store.commits.load(Ordering::SeqCst);
    let (inside_tx, inside_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    std::thread::scope(|scope| {
        let (writer, root) = (&owner, &dir.0);
        let first = scope.spawn(move || {
            writer.store.write(|tx| {
                let record = tx.require("a")?;
                let mut updated = Registration::clone(&record);
                set_quota(&mut updated, &quota(root, "a", 1));
                updated.phase = Phase::QuotaReady;
                updated.revision += 1;
                let written = tx.write(updated, false)?;
                tx.bump_activity()?;
                inside_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(written)
            })
        });
        inside_rx.recv().unwrap();
        let second = scope.spawn(|| plan(&owner, "b", 1));
        let stale = scope.spawn(|| owner.commit_owned("a", planned.revision));
        let deadline = Instant::now() + Duration::from_secs(10);
        while owner.store.turn_waiters() < 2 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        // Written but not committed: readers still see the committed index.
        assert_eq!(owner.get("a").unwrap().unwrap().phase, Phase::Planned);
        assert_eq!(owner.activity_revision().unwrap(), 1);
        release_tx.send(()).unwrap();
        assert_eq!(first.join().unwrap().unwrap().phase, Phase::QuotaReady);
        assert_eq!(second.join().unwrap().unwrap().phase, Phase::Planned);
        assert_eq!(message(stale.join().unwrap()), TRANSITION_FENCE);
    });
    assert_eq!(owner.store.commits.load(Ordering::SeqCst), commits + 1);
    assert_eq!(owner.activity_revision().unwrap(), 3);
}

#[test]
fn failed_and_panicking_members_leave_index_and_db_clean() {
    let dir = TempDir::new("member");
    let owner = Registry::owner(dir.registry(), 0).unwrap();
    plan(&owner, "a", 1).unwrap();
    let error = owner
        .store
        .write(|tx| {
            tx.delete("a")?;
            tx.bump_activity()?;
            Err::<(), _>(RegistryError::conflict("changed my mind"))
        })
        .unwrap_err();
    assert_eq!(error.message(), "changed my mind");
    assert_eq!(owner.get("a").unwrap().unwrap().phase, Phase::Planned);
    assert_eq!(owner.activity_revision().unwrap(), 1);

    let panicked = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                owner.store.write(|tx| {
                    tx.delete("a")?;
                    tx.bump_activity()?;
                    if tx.get("a")?.is_none() {
                        panic!("writer bug");
                    }
                    Ok(())
                })
            })
            .join()
    });
    assert!(panicked.is_err());
    assert_eq!(owner.get("a").unwrap().unwrap().phase, Phase::Planned);
    plan(&owner, "b", 1).unwrap();
    assert_eq!(owner.activity_revision().unwrap(), 2);
}

#[test]
fn ownership_is_exclusive_and_moves_with_reopen() {
    let dir = TempDir::new("ownership");
    let owner = Registry::owner(dir.registry(), 0).unwrap();
    assert_eq!(message(Registry::owner(dir.registry(), 0)), "direct registry has another live owner");
    owned(&owner, &dir.0, "a", 1);
    // A concurrent fork shares this open file description until exec closes it.
    let inherited = owner.store.duplicate_owner_file();
    owner.close();
    let next = Registry::owner(dir.registry(), 0).unwrap();
    drop(inherited);
    assert_eq!(message(Registry::owner(dir.registry(), 0)), "direct registry has another live owner");
    assert_eq!(next.get("a").unwrap().unwrap().phase, Phase::Owned);
    drop(next);
    let lock = dir.0.join("registry.sqlite.owner");
    std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(message(Registry::owner(dir.registry(), 0)), "direct registry owner lock must be private and owned");
}

#[test]
fn non_sqlite_and_older_schema_versions_are_refused() {
    let dir = TempDir::new("json");
    std::fs::write(dir.registry(), b"{\"records\": []}").unwrap();
    std::fs::set_permissions(dir.registry(), std::fs::Permissions::from_mode(0o600)).unwrap();
    let error = Registry::owner(dir.registry(), 0).err().unwrap();
    assert!(matches!(error, RegistryError::Unreadable { .. }), "{error:?}");
    assert_eq!(error.message(), "direct registry is unreadable");

    let dir2 = TempDir::new("older");
    let registry = Registry::owner(dir2.registry(), 0).unwrap();
    plan(&registry, "a", 1).unwrap();
    drop(registry);
    raw(&dir2.registry()).execute_batch("DROP TABLE registration_disk; PRAGMA user_version = 7").unwrap();
    assert_eq!(
        message(Registry::owner(dir2.registry(), 0)),
        "direct registry schema version 7 is unsupported; this release reads only version 9"
    );
}

#[test]
fn runtime_compatibility_and_drain() {
    let dir = TempDir::new("compat");
    let registry = Registry::owner(dir.registry(), 0).unwrap();
    plan(&registry, "a", 1).unwrap();
    assert_eq!(message(registry.bind_runtime_compatibility("x")), "runtime compatibility digest is invalid");
    assert_eq!(
        message(registry.bind_runtime_compatibility(&"c".repeat(64))),
        "direct registry contains another runtime compatibility"
    );
    assert_eq!(registry.bind_runtime_compatibility(COMPAT).unwrap(), COMPAT);
    assert_eq!(registry.bind_runtime_compatibility(COMPAT).unwrap(), COMPAT);
    assert_eq!(
        message(registry.bind_runtime_compatibility(&"c".repeat(64))),
        "node state belongs to another runtime compatibility"
    );
    let mut other = request(spec("b"), 1);
    other.runtime_compatibility_sha256 = "c".repeat(64);
    assert_eq!(message(registry.plan(other)), "direct registration belongs to another runtime compatibility");
    let drain = DrainState { draining: true, token: "t".into(), drain_activity_epoch: 3, admission_open: false };
    registry.save_drain(&drain).unwrap();
    assert_eq!(registry.load_drain().unwrap(), drain);
    let bad = DrainState { admission_open: true, ..drain };
    assert_eq!(message(registry.save_drain(&bad)), "direct registry metadata is invalid");
    assert_eq!(registry.activity_revision().unwrap(), 1);
}

#[test]
fn concurrent_creates_advance_the_clock_exactly() {
    let dir = TempDir::new("burst");
    let owner = Registry::owner(dir.registry(), 0).unwrap();
    std::thread::scope(|scope| {
        for index in 0..32 {
            let (owner, root) = (&owner, &dir.0);
            scope.spawn(move || {
                let id = format!("s{index}");
                let planned = plan(owner, &id, 1).unwrap();
                let ready = owner
                    .commit_rootfs(&id, planned.revision, &image(), &rootfs(root, &id, 1), Some(&quota(root, &id, 1)))
                    .unwrap();
                owner.commit_owned(&id, ready.revision).unwrap();
            });
        }
    });
    assert_eq!(owner.activity_revision().unwrap(), 96);
    assert!(owner.store.commits.load(Ordering::SeqCst) <= 96);
    drop(owner);
    let reopened = Registry::owner(dir.registry(), 0).unwrap();
    assert_eq!(reopened.list().unwrap().len(), 32);
    assert_eq!(reopened.activity_revision().unwrap(), 96);
}
