//! Zero-dependency exhaustive BFS state-space model checker for the embedded
//! storage-native volume lifecycle (`transitions.rs`).
//!
//! Explores every reachable combination of:
//! - all 15 `VolumeState`s (including every mid-transition state),
//! - local sealed layers vs. remote published layers,
//! - live/mounted/busy block devices + quarantined `retired_devices`,
//! - concurrent background `PublishSnapshot` racing foreground supersession,
//! - process `SIGKILL` crashes + startup `reconcile_decision()`,
//! - host reboots (`BackendDeviceLost`),
//!
//! and proves safety invariants (P3, P5) at EVERY reachable state plus
//! universal crash-recovery liveness (P6) across the entire state graph.

use std::collections::{HashMap, HashSet, VecDeque};

use super::VolumeState;
use super::transitions::{
    ReconcileDecision, TransitionKind, action_supersedes_publication, is_resting_state,
    reconcile_decision,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DeviceState {
    None,
    /// Attached to backend but not mounted (or cleanly unmounted).
    Attached,
    /// Mounted on the host filesystem.
    Mounted,
    /// Kernel still holds the device (`O_EXCL` fails); release must quarantine it.
    Busy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum PubStatus {
    None,
    /// An in-flight `PublishSnapshot` currently holds the journal fence.
    Current,
    /// A foreground action superseded the in-flight `PublishSnapshot`; its thread
    /// is still running and will eventually finish (ok or err) against a stale fence.
    Superseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ModelState {
    vol: Option<VolumeState>,
    local_layer: bool,
    published_layer: bool,
    device: DeviceState,
    retired_busy: u8,
    interrupted_create: bool,
    failed_mount: bool,
    in_flight_pub: PubStatus,
}

impl ModelState {
    const INITIAL: Self = Self {
        vol: None,
        local_layer: false,
        published_layer: false,
        device: DeviceState::None,
        retired_busy: 0,
        interrupted_create: false,
        failed_mount: false,
        in_flight_pub: PubStatus::None,
    };

    fn is_clean_terminal(self) -> bool {
        matches!(self.vol, None | Some(VolumeState::Deleted))
            && self.device == DeviceState::None
            && self.retired_busy == 0
            && self.in_flight_pub == PubStatus::None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Action {
    CreateBegin,
    CreateAttachDevice,
    CreateFinish,
    CreateFail,
    ImportBegin,
    ImportFinish,
    ImportFail,
    RecoverInterruptedCreateBegin,
    RecoverInterruptedCreateAttach,
    RecoverInterruptedCreateFinish,
    RecoverInterruptedCreateFail,
    FreezeAndSealBegin,
    FreezeAndSealFinish,
    FreezeAndSealFail,
    PrepareCaptureBegin,
    PrepareCaptureFinish,
    PrepareCaptureFail,
    CommitCapture,
    AbortCapture,
    ReleaseRuntimeBegin,
    ReleaseRuntimeFinish,
    ReleaseRuntimeFail,
    MountCowBegin,
    MountCowAttachDevice,
    MountCowFinish,
    MountCowFail,
    DiscardCowBegin,
    DiscardFailedMountBegin,
    DiscardCowFinish,
    DiscardCowFail,
    PublishBegin,
    PublishFinishOk,
    PublishFinishFail,
    SupersedePublish,
    DeleteBegin,
    DeleteFinish,
    DeleteFail,
    DeviceTurnsBusy,
    DeviceClearsBusy,
    ReapRetired,
    HostRebootBackendLost,
    CrashAndReconcile,
}

fn can_begin(vol: Option<VolumeState>, kind: TransitionKind) -> bool {
    vol.is_some_and(|s| kind.allowed_source_states().contains(&s))
}

fn release_device(s: &mut ModelState) {
    match s.device {
        DeviceState::None => {}
        DeviceState::Attached | DeviceState::Mounted => {
            s.device = DeviceState::None;
        }
        DeviceState::Busy => {
            // Busy device cannot be pooled; quarantine into retired_devices.
            s.device = DeviceState::None;
            s.retired_busy = (s.retired_busy + 1).min(2);
        }
    }
}

fn apply(s: ModelState, action: Action) -> Option<ModelState> {
    let mut n = s;
    match action {
        Action::CreateBegin => {
            if s.vol.is_some() {
                return None;
            }
            n.vol = Some(VolumeState::Creating);
            n.interrupted_create = false;
            n.failed_mount = false;
        }
        Action::CreateAttachDevice => {
            if s.vol != Some(VolumeState::Creating) || s.device != DeviceState::None {
                return None;
            }
            n.device = DeviceState::Attached;
        }
        Action::CreateFinish => {
            if s.vol != Some(VolumeState::Creating) || s.device != DeviceState::Attached {
                return None;
            }
            n.vol = Some(VolumeState::Mounted);
            n.device = DeviceState::Mounted;
        }
        Action::CreateFail => {
            if s.vol != Some(VolumeState::Creating) {
                return None;
            }
            release_device(&mut n);
            n.vol = Some(VolumeState::Error);
            n.interrupted_create = false;
        }
        Action::ImportBegin => {
            if !matches!(s.vol, None | Some(VolumeState::Deleted)) {
                return None;
            }
            n.vol = Some(VolumeState::Importing);
            n.local_layer = false;
            n.published_layer = true;
            n.interrupted_create = false;
            n.failed_mount = false;
        }
        Action::ImportFinish => {
            if s.vol != Some(VolumeState::Importing) {
                return None;
            }
            n.vol = Some(VolumeState::Published);
        }
        Action::ImportFail => {
            if s.vol != Some(VolumeState::Importing) {
                return None;
            }
            n.vol = Some(VolumeState::Error);
            n.published_layer = false;
        }
        Action::RecoverInterruptedCreateBegin => {
            if !can_begin(s.vol, TransitionKind::RecoverInterruptedCreate)
                || !s.interrupted_create
                || s.local_layer
                || s.published_layer
                || s.device != DeviceState::None
            {
                return None;
            }
            n.vol = Some(TransitionKind::RecoverInterruptedCreate.pending_state());
            n.interrupted_create = false;
        }
        Action::RecoverInterruptedCreateAttach => {
            if s.vol != Some(VolumeState::Creating) || s.device != DeviceState::None {
                return None;
            }
            n.device = DeviceState::Attached;
        }
        Action::RecoverInterruptedCreateFinish => {
            if s.vol != Some(VolumeState::Creating) || s.device != DeviceState::Attached {
                return None;
            }
            n.vol = Some(TransitionKind::RecoverInterruptedCreate.success_state(s.published_layer));
            n.device = DeviceState::Mounted;
        }
        Action::RecoverInterruptedCreateFail => {
            if s.vol != Some(VolumeState::Creating) {
                return None;
            }
            release_device(&mut n);
            n.vol = Some(TransitionKind::RecoverInterruptedCreate.failure_state());
        }
        Action::FreezeAndSealBegin => {
            if !can_begin(s.vol, TransitionKind::FreezeAndSeal) {
                return None;
            }
            n.vol = Some(TransitionKind::FreezeAndSeal.pending_state());
        }
        Action::FreezeAndSealFinish => {
            if s.vol != Some(VolumeState::Sealing) || s.device == DeviceState::None {
                return None;
            }
            n.vol = Some(TransitionKind::FreezeAndSeal.success_state(s.published_layer));
            n.local_layer = true;
        }
        Action::FreezeAndSealFail => {
            if s.vol != Some(VolumeState::Sealing) {
                return None;
            }
            n.vol = Some(TransitionKind::FreezeAndSeal.failure_state());
        }
        Action::PrepareCaptureBegin => {
            if !can_begin(s.vol, TransitionKind::PrepareCapture) {
                return None;
            }
            n.vol = Some(TransitionKind::PrepareCapture.pending_state());
        }
        Action::PrepareCaptureFinish => {
            if s.vol != Some(VolumeState::PreparingCapture) || s.device == DeviceState::None {
                return None;
            }
            n.vol = Some(TransitionKind::PrepareCapture.success_state(s.published_layer));
            n.local_layer = true;
        }
        Action::PrepareCaptureFail => {
            if s.vol != Some(VolumeState::PreparingCapture) {
                return None;
            }
            n.vol = Some(TransitionKind::PrepareCapture.failure_state());
        }
        Action::CommitCapture => {
            if !can_begin(s.vol, TransitionKind::CommitCapture) {
                return None;
            }
            n.vol = Some(TransitionKind::CommitCapture.success_state(s.published_layer));
        }
        Action::AbortCapture => {
            if !can_begin(s.vol, TransitionKind::AbortCapture) {
                return None;
            }
            n.vol = Some(TransitionKind::AbortCapture.success_state(s.published_layer));
        }
        Action::ReleaseRuntimeBegin => {
            if !can_begin(s.vol, TransitionKind::ReleaseRuntime) {
                return None;
            }
            n.vol = Some(TransitionKind::ReleaseRuntime.pending_state());
        }
        Action::ReleaseRuntimeFinish => {
            if s.vol != Some(VolumeState::Releasing) || !s.local_layer {
                return None;
            }
            release_device(&mut n);
            n.vol = Some(TransitionKind::ReleaseRuntime.success_state(s.published_layer));
        }
        Action::ReleaseRuntimeFail => {
            if s.vol != Some(VolumeState::Releasing) {
                return None;
            }
            n.vol = Some(TransitionKind::ReleaseRuntime.failure_state());
        }
        Action::MountCowBegin => {
            if !can_begin(s.vol, TransitionKind::MountSnapshotCow)
                || (!s.local_layer && !s.published_layer)
            {
                return None;
            }
            n.vol = Some(TransitionKind::MountSnapshotCow.pending_state());
            n.failed_mount = false;
        }
        Action::MountCowAttachDevice => {
            if s.vol != Some(VolumeState::Acquiring) || s.device != DeviceState::None {
                return None;
            }
            n.device = DeviceState::Attached;
        }
        Action::MountCowFinish => {
            if s.vol != Some(VolumeState::Acquiring) || s.device != DeviceState::Attached {
                return None;
            }
            n.vol = Some(TransitionKind::MountSnapshotCow.success_state(s.published_layer));
            n.device = DeviceState::Mounted;
        }
        Action::MountCowFail => {
            if s.vol != Some(VolumeState::Acquiring) {
                return None;
            }
            release_device(&mut n);
            n.vol = Some(TransitionKind::MountSnapshotCow.failure_state());
            n.failed_mount = true;
        }
        Action::DiscardCowBegin => {
            if !can_begin(s.vol, TransitionKind::DiscardMountedCow)
                || (!s.local_layer && !s.published_layer)
            {
                return None;
            }
            n.vol = Some(TransitionKind::DiscardMountedCow.pending_state());
        }
        Action::DiscardFailedMountBegin => {
            if !can_begin(s.vol, TransitionKind::DiscardFailedMount)
                || s.vol != Some(VolumeState::Error)
                || !s.failed_mount
                || (!s.local_layer && !s.published_layer)
            {
                return None;
            }
            n.vol = Some(TransitionKind::DiscardFailedMount.pending_state());
            n.failed_mount = false;
        }
        Action::DiscardCowFinish => {
            if s.vol != Some(VolumeState::Releasing) || (!s.local_layer && !s.published_layer) {
                return None;
            }
            release_device(&mut n);
            n.vol = Some(TransitionKind::DiscardMountedCow.success_state(s.published_layer));
            if n.vol == Some(VolumeState::Published) {
                n.local_layer = false;
            }
        }
        Action::DiscardCowFail => {
            if s.vol != Some(VolumeState::Releasing) {
                return None;
            }
            n.vol = Some(TransitionKind::DiscardMountedCow.failure_state());
        }
        Action::PublishBegin => {
            if !can_begin(s.vol, TransitionKind::PublishSnapshot)
                || !s.local_layer
                || s.in_flight_pub != PubStatus::None
            {
                return None;
            }
            n.vol = Some(TransitionKind::PublishSnapshot.pending_state());
            n.in_flight_pub = PubStatus::Current;
        }
        Action::PublishFinishOk => match s.in_flight_pub {
            PubStatus::None => return None,
            PubStatus::Current => {
                if s.vol != Some(VolumeState::Publishing) {
                    return None;
                }
                n.vol = Some(TransitionKind::PublishSnapshot.success_state(true));
                n.published_layer = true;
                n.local_layer = false;
                n.in_flight_pub = PubStatus::None;
            }
            PubStatus::Superseded => {
                // Fence rejects commit; foreground authority is preserved verbatim.
                n.in_flight_pub = PubStatus::None;
            }
        },
        Action::PublishFinishFail => match s.in_flight_pub {
            PubStatus::None => return None,
            PubStatus::Current => {
                if s.vol != Some(VolumeState::Publishing) {
                    return None;
                }
                n.vol = Some(TransitionKind::PublishSnapshot.failure_state());
                n.in_flight_pub = PubStatus::None;
            }
            PubStatus::Superseded => {
                // Fence rejects rollback; foreground authority is preserved verbatim.
                n.in_flight_pub = PubStatus::None;
            }
        },
        Action::SupersedePublish => {
            if s.vol != Some(VolumeState::Publishing)
                || s.in_flight_pub != PubStatus::Current
                || !action_supersedes_publication("mount")
            {
                return None;
            }
            n.vol = Some(VolumeState::Released);
            n.in_flight_pub = PubStatus::Superseded;
        }
        Action::DeleteBegin => {
            if !can_begin(s.vol, TransitionKind::DeleteVolume) {
                return None;
            }
            n.vol = Some(TransitionKind::DeleteVolume.pending_state());
            n.interrupted_create = false;
            n.failed_mount = false;
        }
        Action::DeleteFinish => {
            if s.vol != Some(VolumeState::Deleting) {
                return None;
            }
            release_device(&mut n);
            n.vol = Some(TransitionKind::DeleteVolume.success_state(false));
            n.local_layer = false;
            n.published_layer = false;
            n.interrupted_create = false;
            n.failed_mount = false;
        }
        Action::DeleteFail => {
            if s.vol != Some(VolumeState::Deleting) {
                return None;
            }
            n.vol = Some(TransitionKind::DeleteVolume.failure_state());
        }
        Action::DeviceTurnsBusy => {
            if !matches!(s.device, DeviceState::Attached | DeviceState::Mounted) {
                return None;
            }
            n.device = DeviceState::Busy;
        }
        Action::DeviceClearsBusy => {
            if s.device != DeviceState::Busy {
                return None;
            }
            n.device = DeviceState::Attached;
        }
        Action::ReapRetired => {
            if s.retired_busy == 0 {
                return None;
            }
            n.retired_busy -= 1;
        }
        Action::HostRebootBackendLost => {
            if s.device == DeviceState::None && s.retired_busy == 0 && s.in_flight_pub == PubStatus::None {
                return None;
            }
            // Reboot kills ublk backend and all in-flight worker threads; journal survives.
            n.device = DeviceState::None;
            n.retired_busy = 0;
            n.in_flight_pub = PubStatus::None;
        }
        Action::CrashAndReconcile => {
            let Some(vol_state) = s.vol else {
                return None;
            };
            // Process SIGKILL terminates any in-flight background publisher thread.
            n.in_flight_pub = PubStatus::None;
            // Reconcile also reaps retired devices when clear; model keeps retired_busy
            // conservative (reap is its own step) and applies exact `reconcile_decision`.
            let owner_matches = s.device != DeviceState::None;
            match reconcile_decision(vol_state, owner_matches, s.local_layer, s.published_layer) {
                ReconcileDecision::MarkMissingDeviceError => {
                    n.vol = Some(VolumeState::Error);
                    n.interrupted_create = false;
                    n.failed_mount = vol_state == VolumeState::Acquiring;
                }
                ReconcileDecision::AbortCreating => {
                    release_device(&mut n);
                    n.vol = Some(VolumeState::Error);
                    n.interrupted_create = true;
                }
                ReconcileDecision::AbortImporting => {
                    n.vol = Some(VolumeState::Error);
                    n.published_layer = false;
                }
                ReconcileDecision::AbortAcquiring => {
                    release_device(&mut n);
                    n.vol = Some(VolumeState::Error);
                    n.failed_mount = true;
                }
                ReconcileDecision::AbortSealing => {
                    n.vol = Some(VolumeState::Error);
                }
                ReconcileDecision::FinishReleasing(settled) => {
                    release_device(&mut n);
                    n.vol = Some(settled);
                    if settled == VolumeState::Published {
                        n.local_layer = false;
                    }
                }
                ReconcileDecision::RollbackPublishing => {
                    n.vol = Some(VolumeState::Released);
                }
                ReconcileDecision::PrunePublishedCache | ReconcileDecision::Keep => {}
                ReconcileDecision::ResumeDeleting => {
                    release_device(&mut n);
                    n.vol = Some(VolumeState::Deleted);
                    n.local_layer = false;
                    n.published_layer = false;
                    n.interrupted_create = false;
                    n.failed_mount = false;
                }
            }
        }
    }
    if n == s { None } else { Some(n) }
}

const ALL_ACTIONS: &[Action] = &[
    Action::CreateBegin,
    Action::CreateAttachDevice,
    Action::CreateFinish,
    Action::CreateFail,
    Action::ImportBegin,
    Action::ImportFinish,
    Action::ImportFail,
    Action::RecoverInterruptedCreateBegin,
    Action::RecoverInterruptedCreateAttach,
    Action::RecoverInterruptedCreateFinish,
    Action::RecoverInterruptedCreateFail,
    Action::FreezeAndSealBegin,
    Action::FreezeAndSealFinish,
    Action::FreezeAndSealFail,
    Action::PrepareCaptureBegin,
    Action::PrepareCaptureFinish,
    Action::PrepareCaptureFail,
    Action::CommitCapture,
    Action::AbortCapture,
    Action::ReleaseRuntimeBegin,
    Action::ReleaseRuntimeFinish,
    Action::ReleaseRuntimeFail,
    Action::MountCowBegin,
    Action::MountCowAttachDevice,
    Action::MountCowFinish,
    Action::MountCowFail,
    Action::DiscardCowBegin,
    Action::DiscardFailedMountBegin,
    Action::DiscardCowFinish,
    Action::DiscardCowFail,
    Action::PublishBegin,
    Action::PublishFinishOk,
    Action::PublishFinishFail,
    Action::SupersedePublish,
    Action::DeleteBegin,
    Action::DeleteFinish,
    Action::DeleteFail,
    Action::DeviceTurnsBusy,
    Action::DeviceClearsBusy,
    Action::ReapRetired,
    Action::HostRebootBackendLost,
    Action::CrashAndReconcile,
];

fn check_invariants(prev: Option<(ModelState, Action)>, s: ModelState) -> Result<(), String> {
    // P3a: Resting non-device states NEVER hold an active owned device.
    if matches!(
        s.vol,
        None | Some(
            VolumeState::Importing
                | VolumeState::Released
                | VolumeState::Publishing
                | VolumeState::Published
                | VolumeState::Deleted
        )
    ) && s.device != DeviceState::None
    {
        return Err(format!("P3a violated: state {:?} holds active device {:?}", s.vol, s.device));
    }

    // P3b: Published state ALWAYS has durable remote layer and zero unpublished local layers.
    if s.vol == Some(VolumeState::Published) && (!s.published_layer || s.local_layer) {
        return Err(format!(
            "P3b violated: Published state inconsistent (local={}, pub={})",
            s.local_layer, s.published_layer
        ));
    }

    // P3c: Current publisher fence can ONLY exist in VolumeState::Publishing.
    if s.in_flight_pub == PubStatus::Current && s.vol != Some(VolumeState::Publishing) {
        return Err(format!("P3c violated: Current publisher in non-Publishing state {:?}", s.vol));
    }

    // P3d / P5: Every active owned device MUST sit in a state that charges capacity.
    if s.device != DeviceState::None {
        let charges = s.vol.is_some_and(|v| v.charges_capacity());
        if !charges {
            return Err(format!(
                "P5 violated: active device {:?} in non-charging state {:?}",
                s.device, s.vol
            ));
        }
    }

    // P3e: Acquiring always has local or published snapshot authority.
    if s.vol == Some(VolumeState::Acquiring) && !s.local_layer && !s.published_layer {
        return Err("P3e violated: Acquiring without local or published authority".into());
    }

    // P3f: Deleted tombstone can ONLY be left via ImportBegin.
    if let Some((before, act)) = prev {
        if before.vol == Some(VolumeState::Deleted) && s.vol != Some(VolumeState::Deleted) && act != Action::ImportBegin {
            return Err(format!(
                "P3f violated: Deleted tombstone left via {act:?} -> {:?}",
                s.vol
            ));
        }
        // Superseded publish completion MUST NOT mutate volume state or layers.
        if before.in_flight_pub == PubStatus::Superseded
            && matches!(act, Action::PublishFinishOk | Action::PublishFinishFail)
            && (s.vol != before.vol
                || s.device != before.device
                || s.local_layer != before.local_layer
                || s.published_layer != before.published_layer)
        {
            return Err(format!("P3c violated: superseded publish mutated state via {act:?}"));
        }
    }

    Ok(())
}

fn format_trace(
    parents: &HashMap<ModelState, (ModelState, Action)>,
    mut target: ModelState,
) -> String {
    let mut steps = Vec::new();
    while let Some(&(prev, act)) = parents.get(&target) {
        steps.push((prev, act, target));
        target = prev;
    }
    steps.reverse();
    let mut out = String::new();
    for (i, (prev, act, next)) in steps.into_iter().enumerate() {
        out.push_str(&format!("  step {i}: {prev:?} --[{act:?}]--> {next:?}\n"));
    }
    out
}

#[test]
fn exhaustive_bfs_proves_storage_safety_and_liveness() {
    let mut visited: HashSet<ModelState> = HashSet::new();
    let mut parents: HashMap<ModelState, (ModelState, Action)> = HashMap::new();
    let mut rev_edges: HashMap<ModelState, Vec<ModelState>> = HashMap::new();
    let mut queue: VecDeque<ModelState> = VecDeque::new();
    let mut seen_vol_states: HashSet<VolumeState> = HashSet::new();
    let mut transitions_checked: usize = 0;

    visited.insert(ModelState::INITIAL);
    queue.push_back(ModelState::INITIAL);

    while let Some(state) = queue.pop_front() {
        if let Some(v) = state.vol {
            seen_vol_states.insert(v);
        }
        if let Err(msg) = check_invariants(None, state) {
            panic!("{msg}\nMinimal counterexample:\n{}", format_trace(&parents, state));
        }

        // P6a: Crash + Reconcile from ANY reachable state with a volume must land in a resting state.
        if state.vol.is_some() {
            let reconciled = apply(state, Action::CrashAndReconcile).unwrap_or(state);
            let settled = reconciled.vol.unwrap();
            assert!(
                is_resting_state(settled),
                "P6a violated: CrashAndReconcile from {state:?} left non-resting state {settled:?}\nTrace:\n{}",
                format_trace(&parents, state)
            );
            if let Err(msg) = check_invariants(Some((state, Action::CrashAndReconcile)), reconciled) {
                panic!("{msg}\nAfter CrashAndReconcile from:\n{}", format_trace(&parents, state));
            }
        }

        for &action in ALL_ACTIONS {
            let Some(next) = apply(state, action) else {
                continue;
            };
            transitions_checked += 1;
            if let Err(msg) = check_invariants(Some((state, action)), next) {
                let mut trace = format_trace(&parents, state);
                trace.push_str(&format!("  final: {state:?} --[{action:?}]--> {next:?}\n"));
                panic!("{msg}\nMinimal counterexample:\n{trace}");
            }
            rev_edges.entry(next).or_default().push(state);
            if visited.insert(next) {
                parents.insert(next, (state, action));
                queue.push_back(next);
            }
        }
    }

    // P6c: Every single one of the 15 VolumeStates was reached and checked.
    assert_eq!(
        seen_vol_states.len(),
        15,
        "model did not reach all 15 VolumeStates (reached {}): {seen_vol_states:?}",
        seen_vol_states.len()
    );

    // P6b: Reverse-BFS liveness proof — EVERY reachable state can converge to clean teardown.
    let mut can_reach_clean: HashSet<ModelState> = HashSet::new();
    let mut rev_q: VecDeque<ModelState> = VecDeque::new();
    for &s in &visited {
        if s.is_clean_terminal() {
            can_reach_clean.insert(s);
            rev_q.push_back(s);
        }
    }
    while let Some(target) = rev_q.pop_front() {
        if let Some(preds) = rev_edges.get(&target) {
            for &p in preds {
                if can_reach_clean.insert(p) {
                    rev_q.push_back(p);
                }
            }
        }
    }
    for &s in &visited {
        assert!(
            can_reach_clean.contains(&s),
            "P6b LIVENESS VIOLATION: wedged state {s:?} cannot reach clean teardown!\nTrace:\n{}",
            format_trace(&parents, s)
        );
    }

    assert!(
        visited.len() >= 100 && transitions_checked >= 1000,
        "unexpectedly small state space: {} states, {} transitions",
        visited.len(),
        transitions_checked
    );
}

/// Exhaustive 2-volume BFS proving P5 (hard capacity & ublk device-cap conservation)
/// when two independent volumes compete for 1 unit of capacity and 1 ublk device,
/// including busy-device quarantine (`retired_busy`) charging against new admissions.
#[test]
fn exhaustive_two_volume_capacity_and_device_cap_proof() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    struct VolMini {
        state: Option<VolumeState>,
        has_device: bool,
        has_local: bool,
        has_pub: bool,
        busy: bool,
    }
    impl VolMini {
        const EMPTY: Self = Self {
            state: None,
            has_device: false,
            has_local: false,
            has_pub: false,
            busy: false,
        };
        fn charges_cap(self) -> u8 {
            u8::from(self.state.is_some_and(|s| s.charges_capacity()))
        }
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    struct PairState {
        v: [VolMini; 2],
        retired_busy: u8,
    }
    impl PairState {
        fn active_devices(self) -> u8 {
            u8::from(self.v[0].has_device) + u8::from(self.v[1].has_device) + self.retired_busy
        }
        fn reserved_cap(self) -> u8 {
            self.v[0].charges_cap() + self.v[1].charges_cap() + self.retired_busy
        }
    }

    const HARD_CAP: u8 = 1;
    const MAX_DEVICES: u8 = 1;

    let init = PairState { v: [VolMini::EMPTY, VolMini::EMPTY], retired_busy: 0 };
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    visited.insert(init);
    queue.push_back(init);

    while let Some(st) = queue.pop_front() {
        // P5a: Active devices (owned + retired busy) NEVER exceed MAX_DEVICES.
        assert!(
            st.active_devices() <= MAX_DEVICES,
            "P5a violated: active_devices {} > {MAX_DEVICES} in {st:?}",
            st.active_devices()
        );
        // P5b: Total granted capacity of active volumes NEVER exceeds HARD_CAP.
        let granted = st.v[0].charges_cap() + st.v[1].charges_cap();
        assert!(
            granted <= HARD_CAP,
            "P5b violated: active granted {granted} > {HARD_CAP} in {st:?}"
        );

        let mut nexts = Vec::new();
        for idx in 0..2 {
            let cur = st.v[idx];
            // Create (requires both capacity AND device slot)
            if cur.state.is_none()
                && st.reserved_cap() + 1 <= HARD_CAP
                && st.active_devices() + 1 <= MAX_DEVICES
            {
                let mut n = st;
                n.v[idx] = VolMini {
                    state: Some(VolumeState::Mounted),
                    has_device: true,
                    has_local: false,
                    has_pub: false,
                    busy: false,
                };
                nexts.push(n);
            }
            // Seal & Release (frees device, or quarantines if busy)
            if cur.state == Some(VolumeState::Mounted) {
                let mut n = st;
                if cur.busy {
                    n.v[idx].has_device = false;
                    n.v[idx].busy = false;
                    n.retired_busy += 1;
                } else {
                    n.v[idx].has_device = false;
                }
                n.v[idx].state = Some(VolumeState::Released);
                n.v[idx].has_local = true;
                nexts.push(n);
            }
            // Publish (frees local capacity reservation while keeping remote authority)
            if cur.state == Some(VolumeState::Released) && cur.has_local {
                let mut n = st;
                n.v[idx].state = Some(VolumeState::Published);
                n.v[idx].has_local = false;
                n.v[idx].has_pub = true;
                nexts.push(n);
            }
            // Mount COW (requires capacity if currently Published, plus a device slot)
            if matches!(cur.state, Some(VolumeState::Released | VolumeState::Published))
                && (cur.has_local || cur.has_pub)
            {
                let extra_cap = if cur.charges_cap() == 0 { 1 } else { 0 };
                if st.reserved_cap() + extra_cap <= HARD_CAP
                    && st.active_devices() + 1 <= MAX_DEVICES
                {
                    let mut n = st;
                    n.v[idx].state = Some(VolumeState::Mounted);
                    n.v[idx].has_device = true;
                    nexts.push(n);
                }
            }
            // Delete
            if cur.state.is_some_and(|s| s != VolumeState::Deleted) {
                let mut n = st;
                if cur.has_device && cur.busy {
                    n.retired_busy += 1;
                }
                n.v[idx] = VolMini {
                    state: Some(VolumeState::Deleted),
                    has_device: false,
                    has_local: false,
                    has_pub: false,
                    busy: false,
                };
                nexts.push(n);
            }
            // Toggle busy while mounted
            if cur.has_device && !cur.busy {
                let mut n = st;
                n.v[idx].busy = true;
                nexts.push(n);
            }
        }
        // Reap retired busy device
        if st.retired_busy > 0 {
            let mut n = st;
            n.retired_busy -= 1;
            nexts.push(n);
        }

        for n in nexts {
            if visited.insert(n) {
                queue.push_back(n);
            }
        }
    }

    // Confirm both volumes actually ran, parked, published, quarantined, and deleted cleanly.
    assert!(visited.len() >= 30, "expected rich 2-volume state space, got {}", visited.len());
    let both_deleted = PairState {
        v: [
            VolMini { state: Some(VolumeState::Deleted), has_device: false, has_local: false, has_pub: false, busy: false },
            VolMini { state: Some(VolumeState::Deleted), has_device: false, has_local: false, has_pub: false, busy: false },
        ],
        retired_busy: 0,
    };
    assert!(visited.contains(&both_deleted));
    assert_eq!(both_deleted.reserved_cap(), 0);
    assert_eq!(both_deleted.active_devices(), 0);
}
