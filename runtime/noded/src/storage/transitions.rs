//! Single-source-of-truth pure state transition table for storage-native volumes.
//!
//! Used directly by both production `StorageEngine` (`engine.rs`) and the
//! exhaustive BFS state-space model checker (`verify.rs`) so the verified
//! protocol rules can never drift from runtime behavior.

use super::VolumeState;

/// Every journaled state transition that mutates a volume's `VolumeState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransitionKind {
    RecoverInterruptedCreate,
    FreezeAndSeal,
    PrepareCapture,
    CommitCapture,
    AbortCapture,
    MountSnapshotCow,
    DiscardMountedCow,
    DiscardFailedMount,
    ReleaseRuntime,
    PublishSnapshot,
    DeleteVolume,
}

impl TransitionKind {
    pub const fn op_name(self) -> &'static str {
        match self {
            TransitionKind::RecoverInterruptedCreate => "RecoverInterruptedCreate",
            TransitionKind::FreezeAndSeal => "FreezeAndSeal",
            TransitionKind::PrepareCapture => "PrepareCapture",
            TransitionKind::CommitCapture => "CommitCapture",
            TransitionKind::AbortCapture => "AbortCapture",
            TransitionKind::MountSnapshotCow => "MountSnapshotCow",
            TransitionKind::DiscardMountedCow | TransitionKind::DiscardFailedMount => "DiscardMountedCow",
            TransitionKind::ReleaseRuntime => "ReleaseRuntime",
            TransitionKind::PublishSnapshot => "PublishSnapshot",
            TransitionKind::DeleteVolume => "DeleteVolume",
        }
    }

    /// Legal source states for this transition (enforced inside SQLite fence).
    pub const fn allowed_source_states(self) -> &'static [VolumeState] {
        match self {
            TransitionKind::RecoverInterruptedCreate => &[VolumeState::Error],
            TransitionKind::FreezeAndSeal | TransitionKind::PrepareCapture => &[VolumeState::Mounted],
            TransitionKind::CommitCapture | TransitionKind::AbortCapture => &[VolumeState::CapturePrepared],
            TransitionKind::MountSnapshotCow => &[VolumeState::Released, VolumeState::Published],
            TransitionKind::DiscardMountedCow => &[VolumeState::Mounted],
            TransitionKind::DiscardFailedMount => &[VolumeState::Mounted, VolumeState::Error],
            TransitionKind::ReleaseRuntime => &[VolumeState::Sealed],
            TransitionKind::PublishSnapshot => &[VolumeState::Released],
            TransitionKind::DeleteVolume => &[
                VolumeState::Mounted,
                VolumeState::CapturePrepared,
                VolumeState::Sealed,
                VolumeState::Released,
                VolumeState::Published,
                VolumeState::Error,
            ],
        }
    }

    /// Transitional (or immediate) state persisted when `begin_transition` commits.
    pub const fn pending_state(self) -> VolumeState {
        match self {
            TransitionKind::RecoverInterruptedCreate => VolumeState::Creating,
            TransitionKind::FreezeAndSeal => VolumeState::Sealing,
            TransitionKind::PrepareCapture => VolumeState::PreparingCapture,
            TransitionKind::CommitCapture => VolumeState::Sealed,
            TransitionKind::AbortCapture => VolumeState::Mounted,
            TransitionKind::MountSnapshotCow => VolumeState::Acquiring,
            TransitionKind::DiscardMountedCow
            | TransitionKind::DiscardFailedMount
            | TransitionKind::ReleaseRuntime => VolumeState::Releasing,
            TransitionKind::PublishSnapshot => VolumeState::Publishing,
            TransitionKind::DeleteVolume => VolumeState::Deleting,
        }
    }

    /// Whether `begin_transition` completes atomically without an external step.
    pub const fn is_atomic(self) -> bool {
        matches!(self, TransitionKind::CommitCapture | TransitionKind::AbortCapture)
    }

    /// Whether this transition requires hard-capacity admission reservation.
    pub const fn reserves_capacity(self) -> bool {
        matches!(
            self,
            TransitionKind::RecoverInterruptedCreate | TransitionKind::MountSnapshotCow
        )
    }

    /// Resting state when the external step succeeds.
    pub const fn success_state(self, has_published_layers: bool) -> VolumeState {
        match self {
            TransitionKind::RecoverInterruptedCreate | TransitionKind::MountSnapshotCow | TransitionKind::AbortCapture => {
                VolumeState::Mounted
            }
            TransitionKind::FreezeAndSeal | TransitionKind::CommitCapture => VolumeState::Sealed,
            TransitionKind::PrepareCapture => VolumeState::CapturePrepared,
            TransitionKind::DiscardMountedCow | TransitionKind::DiscardFailedMount => {
                if has_published_layers {
                    VolumeState::Published
                } else {
                    VolumeState::Released
                }
            }
            TransitionKind::ReleaseRuntime => VolumeState::Released,
            TransitionKind::PublishSnapshot => VolumeState::Published,
            TransitionKind::DeleteVolume => VolumeState::Deleted,
        }
    }

    /// State entered if the external step fails cleanly.
    pub const fn failure_state(self) -> VolumeState {
        match self {
            // Failed publication preserves immutable local sealed layers.
            TransitionKind::PublishSnapshot => VolumeState::Released,
            _ => VolumeState::Error,
        }
    }
}

/// Whether `state` requires a live matching backend block device during startup reconciliation.
pub const fn state_requires_live_device(state: VolumeState) -> bool {
    matches!(
        state,
        VolumeState::Mounted
            | VolumeState::Acquiring
            | VolumeState::Sealing
            | VolumeState::PreparingCapture
            | VolumeState::CapturePrepared
            | VolumeState::Sealed
    )
}

/// Whether a foreground action supersedes an in-flight background `Publishing` transition.
pub fn action_supersedes_publication(action: &str) -> bool {
    matches!(action, "mount" | "discard" | "delete")
}

/// Pure startup reconciliation decision for one journaled volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileDecision {
    /// Device owner missing or mismatched for a live-device state -> mark `Error`.
    MarkMissingDeviceError,
    /// Release any partial device and mark `Error` (interrupted create).
    AbortCreating,
    /// Remove partial import directory and mark `Error` (interrupted import).
    AbortImporting,
    /// Release any partial device and mark `Error` (interrupted snapshot mount).
    AbortAcquiring,
    /// Mark `Error` without replaying seal/capture.
    AbortSealing,
    /// Finish releasing device and settle into `Released` (or `Published` if discarding over published parent).
    FinishReleasing(VolumeState),
    /// Fail interrupted publication back to `Released` so caller can retry with a new op id.
    RollbackPublishing,
    /// Prune any leftover local cached layer files for an already-`Published` volume.
    PrunePublishedCache,
    /// Resume/complete an interrupted `Deleting` volume.
    ResumeDeleting,
    /// Resting state is consistent; no state change required.
    Keep,
}

/// Pure decision function for startup reconciliation of `state`.
pub const fn reconcile_decision(
    state: VolumeState,
    owner_matches_live_device: bool,
    has_local_sealed_layers: bool,
    has_published_layers: bool,
) -> ReconcileDecision {
    if state_requires_live_device(state) && !owner_matches_live_device {
        return ReconcileDecision::MarkMissingDeviceError;
    }
    match state {
        VolumeState::Creating => ReconcileDecision::AbortCreating,
        VolumeState::Importing => ReconcileDecision::AbortImporting,
        VolumeState::Acquiring => ReconcileDecision::AbortAcquiring,
        VolumeState::Sealing | VolumeState::PreparingCapture => ReconcileDecision::AbortSealing,
        VolumeState::Releasing => {
            let settled = if !has_local_sealed_layers && has_published_layers {
                VolumeState::Published
            } else {
                VolumeState::Released
            };
            ReconcileDecision::FinishReleasing(settled)
        }
        VolumeState::Publishing => ReconcileDecision::RollbackPublishing,
        VolumeState::Published => ReconcileDecision::PrunePublishedCache,
        VolumeState::Deleting => ReconcileDecision::ResumeDeleting,
        VolumeState::Mounted
        | VolumeState::CapturePrepared
        | VolumeState::Sealed
        | VolumeState::Released
        | VolumeState::Deleted
        | VolumeState::Error => ReconcileDecision::Keep,
    }
}

/// Resting states (no operation currently mid-flight in the journal).
pub const fn is_resting_state(state: VolumeState) -> bool {
    matches!(
        state,
        VolumeState::Mounted
            | VolumeState::CapturePrepared
            | VolumeState::Sealed
            | VolumeState::Released
            | VolumeState::Published
            | VolumeState::Deleted
            | VolumeState::Error
    )
}
