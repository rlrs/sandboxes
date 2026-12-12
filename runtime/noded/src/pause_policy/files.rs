//! In-memory pause-policy status snapshot and demand-source trait.

use serde_json::{Map, Value};

use super::decision::MemoryDemand;

/// Snapshot of the pause policy's current state.
#[derive(Clone, Debug, PartialEq)]
pub struct Status {
    /// `PauseStats::snapshot()` of this process.
    pub pause_stats: Map<String, Value>,
    /// The markers the last tick found.
    pub paused_sandboxes: u64,
    /// The last tick's `decide_resident_wait` (no demand-free hysteresis).
    pub reason: &'static str,
    pub reclaim_target_bytes: u64,
}

/// The reclaim tick's demand input.
pub trait DemandSource: Send + Sync {
    fn demand(&self) -> MemoryDemand;
}

/// Zero-demand fallback when no admission ledger is attached.
pub struct ZeroDemandSource;

impl DemandSource for ZeroDemandSource {
    fn demand(&self) -> MemoryDemand {
        MemoryDemand::default()
    }
}
