//! VF-2: Exhaustive distributed protocol model checker for Gateway ↔ Workers ↔ S3 GC.
//!
//! Zero-dependency BFS/reverse-BFS explorer modeling:
//! - Gateway PostgreSQL routing & lifecycle fences (`routing_transitions.py`, `lifecycle_commit.py`),
//! - Two independent workers (Worker A & Worker B) with boot epochs, monotonic activity clocks,
//!   sentry execution authority, local/remote COW layer dependencies, crashes, and reboots,
//! - Unreliable network (delayed, reordered, and duplicated RPC replies & heartbeats),
//! - Cross-worker migration (source park+publish -> detach -> destination import+wake),
//! - Two-phase mark-and-sweep S3 snapshot GC (`plan_s3_snapshot_gc` + `execute_s3_snapshot_gc`).
//!
//! Proves:
//! - **P1 (Single-Writer Execution Authority / No Split-Brain):** at most one worker ever holds
//!   a live sentry for `(sandbox, generation)` across dropped replies, retries, crashes, reboots,
//!   and cross-worker migrations.
//! - **P2 (Generation Monotonicity & Tombstone Non-Resurrection):** generations never regress,
//!   deleted generations are never resurrected by delayed RPCs/heartbeats, and `delete_pending`
//!   blocks stale lifecycle commits.
//! - **P4 (Snapshot GC Reachability Safety):** GC never deletes a snapshot referenced by any
//!   Gateway route (`storage_snapshot` or `storage_dependency`) or any live/importing worker COW.
//! - **P6 (Universal Liveness / Zero Wedged States):** reverse-BFS proves 100% of reachable states
//!   can converge to clean deletion with zero live sentries and zero orphaned routes.
//!
//! Explicit Modeling Assumption:
//! - **A1 (GC Grace Window):** `storage_native_s3_gc.py` requires an unreferenced marker to age
//!   past `grace_seconds` (default 7 days) before phase-2 deletion, which strictly exceeds
//!   single-RPC / heartbeat propagation timeouts. Therefore `GcSweep` does not overtake an
//!   uncommitted in-flight `ParkReply` or an unreported publication on an attached live worker
//!   that has not yet synchronized its heartbeat (if the worker reboots/drops first, the
//!   abandoned upload IS eligible for sweep). All post-commit interleavings with wake,
//!   migration, crashes, reboots, and deletes are explored exhaustively.

use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Node {
    A,
    B,
}

impl Node {
    fn idx(self) -> usize {
        match self {
            Node::A => 0,
            Node::B => 1,
        }
    }
    fn other(self) -> Node {
        match self {
            Node::A => Node::B,
            Node::B => Node::A,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum GwState {
    Creating,
    Running,
    Parked,
    Waking,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum WorkerAttach {
    Attached,
    Detached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct GwRoute {
    generation: u8,
    owner: Node,
    attach: WorkerAttach,
    state: GwState,
    node_epoch: u8,
    activity_epoch: u8,
    /// Portable S3 snapshot advertised for parked / detached restore.
    snapshot: u8, // 0 = none, 1..=2 = snapshot id
    /// Durable S3 dependency retained after wake/import so GC keeps mounted COW layers alive.
    dependency: u8, // 0 = none, 1..=2 = snapshot id
    delete_pending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum WorkerState {
    Running,
    Parked,
    Waking,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct WorkerSandbox {
    generation: u8,
    state: WorkerState,
    sentry_live: bool,
    /// Snapshot published to S3 from this worker (or imported).
    published_snap: u8,
    /// Immutable remote S3 base snapshot (non-zero ONLY when imported from S3 via migration).
    /// Local creations keep sealed layers on local disk (`remote_base_dep == 0`).
    remote_base_dep: u8,
    /// Remote S3 snapshot layers currently mounted by this worker's active COW volume.
    mounted_dep: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Worker {
    boot_epoch: u8,
    activity_epoch: u8,
    sandbox: Option<WorkerSandbox>,
}

impl Worker {
    const INIT: Self = Self {
        boot_epoch: 1,
        activity_epoch: 0,
        sandbox: None,
    };
}

/// Bounded set of delayed/reordered network messages (canonicalized in sorted order).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum NetMsg {
    /// Delayed worker Park receipt arriving at Gateway (`LifecycleCommitter.park`).
    ParkReply {
        node: Node,
        generation: u8,
        boot_epoch: u8,
        activity_epoch: u8,
        snapshot: u8,
    },
    /// Delayed worker Wake receipt arriving at Gateway (`LifecycleCommitter.wake`).
    WakeReply {
        node: Node,
        generation: u8,
        boot_epoch: u8,
        activity_epoch: u8,
    },
    /// Delayed heartbeat inventory observation (`plan_observed_route_updates`).
    Heartbeat {
        node: Node,
        generation: u8,
        boot_epoch: u8,
        activity_epoch: u8,
        state: WorkerState,
        snapshot: u8,
        dep: u8,
    },
}

/// S3 snapshot lifecycle for 2 immutable snapshot slots (snap 1 and snap 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SnapStatus {
    Absent,
    /// Present in S3 and unmarked.
    Present,
    /// Marked unreferenced in GC phase 1 (`plan_s3_snapshot_gc`); eligible for phase 2 delete
    /// ONLY if still unreferenced during `execute_s3_snapshot_gc(revalidate=...)`.
    MarkedUnreferenced,
    /// Deleted from S3 by GC.
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct DistState {
    /// Highest generation ever allocated by Gateway (0, 1, 2).
    max_gen: u8,
    route: Option<GwRoute>,
    /// Gateway's latest accepted heartbeat `(boot_epoch, activity_epoch)` per worker.
    gw_hb: [(u8, u8); 2],
    workers: [Worker; 2],
    /// Snapshot status for immutable S3 snapshot slot 1.
    s3: SnapStatus,
    /// Delayed/reordered/duplicated in-flight network message (reordered arbitrarily against
    /// subsequent direct RPCs, heartbeats, crashes, reboots, migrations, deletes, and GC).
    net: Option<NetMsg>,
}

impl DistState {
    const INIT: Self = Self {
        max_gen: 0,
        route: None,
        gw_hb: [(1, 0), (1, 0)],
        workers: [Worker::INIT, Worker::INIT],
        s3: SnapStatus::Absent,
        net: None,
    };

    fn is_clean_deleted(self) -> bool {
        self.route.is_none()
            && self.workers[0].sandbox.is_none()
            && self.workers[1].sandbox.is_none()
            && self.net.is_none()
    }

    fn push_net(&mut self, msg: NetMsg) {
        if self.net.is_none() {
            self.net = Some(msg);
        }
    }

    fn gw_protected_snap(self) -> bool {
        self.route.is_some_and(|r| r.snapshot == 1 || r.dependency == 1)
    }

    /// Assumption A1: returns true if snap 1 is a fresh upload whose ParkReply / heartbeat
    /// has not yet propagated to Gateway (protected in production by `grace_seconds = 7d`).
    fn is_unreported_fresh_upload(self) -> bool {
        if let Some(NetMsg::ParkReply { snapshot: 1, .. }) = self.net {
            return true;
        }
        if let Some(r) = self.route {
            if r.attach == WorkerAttach::Attached {
                let w = self.workers[r.owner.idx()];
                if w.boot_epoch >= r.node_epoch {
                    if let Some(ws) = w.sandbox {
                        if ws.generation == r.generation
                            && ws.state == WorkerState::Parked
                            && ws.published_snap == 1
                            && r.snapshot != 1
                        {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DistAction {
    /// Gateway allocates next generation (1..=2) and starts create on `Node`.
    GwCreate(Node),
    /// Worker completes create (mounts volume, starts live sentry) and commits to Gateway.
    WorkerCompleteCreate(Node),
    /// Worker parks running sandbox (reaps sentry, seals, optionally publishes snapshot to S3)
    /// and emits ParkReply into the unreliable network.
    WorkerPark { node: Node, publish_s3: bool },
    /// Gateway starts wake on owning worker (`Parked -> Waking`) and worker restores sentry.
    StartLocalWake,
    /// Gateway starts cross-worker migration wake of a Detached portable route onto `target`.
    StartMigrateWake(Node),
    /// Worker finishes restoring a Waking sandbox (starts sentry, emits WakeReply).
    WorkerFinishWake(Node),
    /// Worker crashes mid-operation (`SIGKILL`, same boot_epoch): rolls back Waking -> Parked.
    WorkerCrashSameBoot(Node),
    /// Worker reboots (`boot_epoch += 1`, capped at 2): kills live sentry, preserves durable Parked.
    WorkerReboot(Node),
    /// Worker evicts a published parked sandbox (or loses ephemeral disk): removes local copy so
    /// Gateway detaches the portable S3 route for cross-worker migration (`evict_published` / node loss).
    WorkerEvictPublished(Node),
    /// Worker emits a heartbeat observation into the network.
    WorkerEmitHeartbeat(Node),
    /// Gateway receives and processes a fresh heartbeat directly from worker (including reboot retirement).
    GwSyncHeartbeat(Node),
    /// Deliver delayed network message (kept or dropped on delivery to model duplication/loss).
    DeliverNet { drop_after: bool },
    /// Drop the delayed network message (simulates packet/reply loss).
    DropNet,
    /// Gateway marks route `delete_pending = true` (durable delete intent).
    GwRequestDelete,
    /// Worker executes delete (reaps sentry, deletes volume) and Gateway removes route.
    CompleteDelete,
    /// S3 GC phase 1: `plan_s3_snapshot_gc` marks unreferenced S3 snapshots.
    GcMark,
    /// S3 GC phase 2: `execute_s3_snapshot_gc(revalidate=...)` deletes still-unreferenced marked snapshots.
    GcSweep,
}

#[derive(Debug, Clone, Copy)]
struct ModelConfig {
    /// Production (`true`): `confirm_sandbox_wake` preserves `dependency` when clearing `snapshot`.
    /// Negative test (`false`): omits `dependency`, proving the checker catches P4 GC data loss!
    preserve_dep_on_wake: bool,
    /// Production (`true`): `LifecycleFence` rejects stale `activity_epoch`/`node_epoch` and `delete_pending`.
    /// Negative test (`false`): weakens fence, proving the checker catches P2 violations!
    enforce_lifecycle_fence: bool,
    /// Production (`true`): cross-worker migration requires `WorkerAttach::Detached` + `GwState::Parked`.
    /// Negative test (`false`): allows migrating a still-Running Attached sandbox, proving the checker catches P1 split-brain!
    require_detached_for_migrate: bool,
    /// Production (`true`): `is_portable_parked_route` requires `route.state == Parked` (never detaches `Waking`).
    /// Negative test (`false`): detaching a `Waking` route on reboot triggers a 9-step P1 split-brain!
    require_parked_for_detach: bool,
    /// Production (`true`): `routing.py::_route_update_is_current` rejects a same-epoch `Parked`
    /// heartbeat from regressing an in-flight `Waking` route back to `Parked`.
    /// Negative test (`false`): reproduces the real 11-step P1 split-brain bug caught by VF-2!
    protect_waking_from_same_epoch_parked_hb: bool,
}

const PROD_CFG: ModelConfig = ModelConfig {
    preserve_dep_on_wake: true,
    enforce_lifecycle_fence: true,
    require_detached_for_migrate: true,
    require_parked_for_detach: true,
    protect_waking_from_same_epoch_parked_hb: true,
};

const MAX_ACTIVITY_EPOCH: u8 = 4;

/// Strictly monotonic bounded activity clock: returns `None` at the exploration horizon
/// rather than saturating (saturating would falsely equate stale and newer epochs).
fn checked_bump_epoch(e: u8) -> Option<u8> {
    if e < MAX_ACTIVITY_EPOCH {
        Some(e + 1)
    } else {
        None
    }
}

fn apply_dist(s: DistState, action: DistAction, cfg: ModelConfig) -> Option<DistState> {
    let mut n = s;
    match action {
        DistAction::GwCreate(node) => {
            if s.route.is_some() || s.max_gen >= 2 || s.workers[node.idx()].sandbox.is_some() {
                return None;
            }
            // Symmetry breaking: Worker A and Worker B are identical before gen 1; start gen 1 on A.
            if s.max_gen == 0 && node == Node::B {
                return None;
            }
            let generation = s.max_gen + 1;
            n.max_gen = generation;
            let (be, ae) = s.gw_hb[node.idx()];
            n.route = Some(GwRoute {
                generation,
                owner: node,
                attach: WorkerAttach::Attached,
                state: GwState::Creating,
                node_epoch: be,
                activity_epoch: ae,
                snapshot: 0,
                dependency: 0,
                delete_pending: false,
            });
        }
        DistAction::WorkerCompleteCreate(node) => {
            let r = s.route?;
            if r.owner != node
                || r.state != GwState::Creating
                || r.delete_pending
                || s.workers[node.idx()].sandbox.is_some()
            {
                return None;
            }
            let w = &mut n.workers[node.idx()];
            w.activity_epoch = checked_bump_epoch(w.activity_epoch)?;
            w.sandbox = Some(WorkerSandbox {
                generation: r.generation,
                state: WorkerState::Running,
                sentry_live: true,
                published_snap: 0,
                remote_base_dep: 0,
                mounted_dep: 0,
            });
            // Gateway accepts create response if same boot_epoch.
            if w.boot_epoch == r.node_epoch {
                let mut nr = r;
                nr.state = GwState::Running;
                nr.activity_epoch = w.activity_epoch;
                n.route = Some(nr);
                n.gw_hb[node.idx()] = (w.boot_epoch, w.activity_epoch);
            }
        }
        DistAction::WorkerPark { node, publish_s3 } => {
            let ws = s.workers[node.idx()].sandbox?;
            if ws.generation >= 2 || ws.state != WorkerState::Running || !ws.sentry_live {
                return None;
            }
            let mut snap = ws.published_snap;
            if publish_s3 && snap == 0 {
                if s.s3 != SnapStatus::Absent {
                    return None;
                }
                n.s3 = SnapStatus::Present;
                snap = 1;
            }
            let w = &mut n.workers[node.idx()];
            w.activity_epoch = checked_bump_epoch(w.activity_epoch)?;
            let parked = WorkerSandbox {
                generation: ws.generation,
                state: WorkerState::Parked,
                sentry_live: false,
                published_snap: snap,
                remote_base_dep: ws.remote_base_dep,
                // Parked volume is unmounted (not reading remote layers until woken).
                mounted_dep: 0,
            };
            w.sandbox = Some(parked);
            let (boot_epoch, activity_epoch) = (w.boot_epoch, w.activity_epoch);
            n.push_net(NetMsg::ParkReply {
                node,
                generation: ws.generation,
                boot_epoch,
                activity_epoch,
                snapshot: snap,
            });
        }
        DistAction::StartLocalWake => {
            let r = s.route?;
            if r.attach != WorkerAttach::Attached
                || r.state != GwState::Parked
                || r.delete_pending
            {
                return None;
            }
            let ws = s.workers[r.owner.idx()].sandbox?;
            if ws.generation != r.generation || ws.state != WorkerState::Parked || ws.sentry_live {
                return None;
            }
            // Local wake only reads remote S3 layers if this volume was imported from a remote S3 base!
            let dep = ws.remote_base_dep;
            if dep > 0 && s.s3 == SnapStatus::Deleted {
                return None;
            }
            let mut nr = r;
            nr.state = GwState::Waking;
            n.route = Some(nr);
            let w = &mut n.workers[r.owner.idx()];
            w.activity_epoch = checked_bump_epoch(w.activity_epoch)?;
            w.sandbox = Some(WorkerSandbox {
                state: WorkerState::Waking,
                // Mounting COW supersedes any prior parked publication (`transitions.rs::action_supersedes_publication("mount")`).
                published_snap: 0,
                mounted_dep: dep,
                ..ws
            });
        }
        DistAction::StartMigrateWake(target) => {
            let r = s.route?;
            if r.delete_pending || s.workers[target.idx()].sandbox.is_some() {
                return None;
            }
            if cfg.require_detached_for_migrate {
                // Migration is ONLY legal from a Detached portable route (source worker retired/detached),
                // with a valid S3 snapshot, and no live sandbox on target.
                if r.attach != WorkerAttach::Detached
                    || r.state != GwState::Parked
                    || r.snapshot == 0
                {
                    return None;
                }
            } else {
                // Broken negative-test mode: migrates even while source is Attached & Running!
                if r.owner == target {
                    return None;
                }
            }
            let snap = if r.snapshot > 0 { r.snapshot } else { r.dependency };
            if snap > 0 && s.s3 == SnapStatus::Deleted {
                return None;
            }
            let (t_be, t_ae) = s.gw_hb[target.idx()];
            let w = &mut n.workers[target.idx()];
            if w.boot_epoch != t_be {
                return None;
            }
            w.activity_epoch = checked_bump_epoch(w.activity_epoch.max(t_ae))?;
            w.sandbox = Some(WorkerSandbox {
                generation: r.generation,
                state: WorkerState::Waking,
                sentry_live: false,
                published_snap: 0,
                remote_base_dep: snap,
                mounted_dep: snap,
            });
            // Gateway atomically binds route to destination worker in Waking state,
            // preserving `snapshot` until wake commits (and `dependency` after).
            n.route = Some(GwRoute {
                owner: target,
                attach: WorkerAttach::Attached,
                state: GwState::Waking,
                node_epoch: w.boot_epoch,
                activity_epoch: t_ae,
                ..r
            });
        }
        DistAction::WorkerFinishWake(node) => {
            let ws = s.workers[node.idx()].sandbox?;
            if ws.state != WorkerState::Waking {
                return None;
            }
            let w = &mut n.workers[node.idx()];
            w.activity_epoch = checked_bump_epoch(w.activity_epoch)?;
            w.sandbox = Some(WorkerSandbox {
                state: WorkerState::Running,
                sentry_live: true,
                ..ws
            });
            let (boot_epoch, activity_epoch) = (w.boot_epoch, w.activity_epoch);
            n.push_net(NetMsg::WakeReply {
                node,
                generation: ws.generation,
                boot_epoch,
                activity_epoch,
            });
        }
        DistAction::WorkerCrashSameBoot(node) => {
            // SIGKILL + restart on same boot_epoch (`standalone.rs::reconcile_startup`):
            // Running sentry survives; Waking without adoptable sentry rolls back to Parked.
            let ws = s.workers[node.idx()].sandbox?;
            if ws.state != WorkerState::Waking {
                return None;
            }
            let w = &mut n.workers[node.idx()];
            w.activity_epoch = checked_bump_epoch(w.activity_epoch)?;
            w.sandbox = Some(WorkerSandbox {
                state: WorkerState::Parked,
                sentry_live: false,
                mounted_dep: 0,
                ..ws
            });
        }
        DistAction::WorkerReboot(node) => {
            if s.max_gen >= 2 {
                return None;
            }
            if s.workers[node.idx()].sandbox.is_none()
                && !s.route.is_some_and(|r| r.owner == node)
            {
                return None;
            }
            let w = &mut n.workers[node.idx()];
            if w.boot_epoch >= 2 {
                return None;
            }
            w.boot_epoch += 1;
            w.activity_epoch = 1;
            // Reboot kills all live sentries and unmounts COW volumes.
            // Durable Parked sandboxes survive on local disk (re-adoptable by Gateway!).
            w.sandbox = w.sandbox.and_then(|ws| {
                if ws.state == WorkerState::Parked {
                    Some(WorkerSandbox {
                        sentry_live: false,
                        mounted_dep: 0,
                        ..ws
                    })
                } else {
                    None
                }
            });
        }
        DistAction::WorkerEvictPublished(node) => {
            // Models `evict_published` / cold detach / permanent worker loss of a parked sandbox
            // whose snapshot is already durably published in S3 (`r.snapshot == 1`).
            let ws = s.workers[node.idx()].sandbox?;
            if ws.state != WorkerState::Parked || ws.published_snap == 0 {
                return None;
            }
            let r = s.route?;
            if r.owner != node || r.generation != ws.generation || r.snapshot != ws.published_snap {
                return None;
            }
            let w = &mut n.workers[node.idx()];
            w.activity_epoch = checked_bump_epoch(w.activity_epoch)?;
            w.sandbox = None;
        }
        DistAction::WorkerEmitHeartbeat(node) => {
            let w = s.workers[node.idx()];
            let ws = w.sandbox?;
            n.push_net(NetMsg::Heartbeat {
                node,
                generation: ws.generation,
                boot_epoch: w.boot_epoch,
                activity_epoch: w.activity_epoch,
                state: ws.state,
                snapshot: if ws.state == WorkerState::Parked { ws.published_snap } else { 0 },
                dep: ws.remote_base_dep,
            });
        }
        DistAction::GwSyncHeartbeat(node) => {
            // Models `RoutingStore.reconcile_sandboxes_for_node` + `plan_node_epoch_retirement`
            // + `classify_absent_node_routes`.
            let w = s.workers[node.idx()];
            let (prev_be, prev_ae) = s.gw_hb[node.idx()];
            let rebooted = w.boot_epoch > prev_be;
            n.gw_hb[node.idx()] = (w.boot_epoch, w.activity_epoch.max(if rebooted { 0 } else { prev_ae }));

            if let Some(r) = s.route {
                if r.owner == node && r.attach == WorkerAttach::Attached {
                    if rebooted && r.node_epoch < w.boot_epoch {
                        // `plan_node_epoch_retirement`:
                        let portable_detachable = r.snapshot > 0
                            && (!cfg.require_parked_for_detach || r.state == GwState::Parked);
                        if r.delete_pending {
                            // Pending delete settles cleanly on retired boot epoch.
                            n.route = None;
                        } else if let Some(ws) = w.sandbox {
                            if ws.generation == r.generation && ws.state == WorkerState::Parked {
                                // Re-adopt durable parked sandbox on new boot epoch!
                                n.route = Some(GwRoute {
                                    state: GwState::Parked,
                                    node_epoch: w.boot_epoch,
                                    activity_epoch: w.activity_epoch,
                                    snapshot: if ws.published_snap > 0 { ws.published_snap } else { r.snapshot },
                                    dependency: if cfg.preserve_dep_on_wake {
                                        if ws.remote_base_dep > 0 { ws.remote_base_dep } else { r.dependency }
                                    } else {
                                        0
                                    },
                                    ..r
                                });
                            } else if portable_detachable {
                                // Detach portable parked snapshot for migration (`is_portable_parked_route`).
                                n.route = Some(GwRoute {
                                    attach: WorkerAttach::Detached,
                                    state: GwState::Parked,
                                    dependency: 0,
                                    ..r
                                });
                            } else {
                                n.route = None;
                            }
                        } else if portable_detachable {
                            // Portable parked route survives worker loss as Detached!
                            n.route = Some(GwRoute {
                                attach: WorkerAttach::Detached,
                                state: GwState::Parked,
                                dependency: 0,
                                ..r
                            });
                        } else {
                            // Non-portable (or Waking/Running) route lost on reboot -> terminal (`TERMINAL_REPLACE`).
                            n.route = None;
                        }
                    } else if w.boot_epoch == r.node_epoch {
                        // Same boot epoch: reconcile observed vs absent.
                        match w.sandbox {
                            Some(ws) if ws.generation == r.generation => {
                                let same_epoch_waking_regress = cfg.protect_waking_from_same_epoch_parked_hb
                                    && w.activity_epoch == r.activity_epoch
                                    && r.state == GwState::Waking
                                    && ws.state == WorkerState::Parked;
                                if !r.delete_pending
                                    && w.activity_epoch >= r.activity_epoch
                                    && !same_epoch_waking_regress
                                {
                                    let next_state = match ws.state {
                                        WorkerState::Running => GwState::Running,
                                        WorkerState::Parked => GwState::Parked,
                                        WorkerState::Waking => GwState::Waking,
                                    };
                                    let next_snap = if next_state == GwState::Parked {
                                        if ws.published_snap > 0 { ws.published_snap } else { r.snapshot }
                                    } else {
                                        0
                                    };
                                    let next_dep = if cfg.preserve_dep_on_wake {
                                        if ws.remote_base_dep > 0 { ws.remote_base_dep } else { r.dependency }
                                    } else {
                                        0
                                    };
                                    n.route = Some(GwRoute {
                                        state: next_state,
                                        activity_epoch: w.activity_epoch,
                                        snapshot: next_snap,
                                        dependency: next_dep,
                                        ..r
                                    });
                                }
                            }
                            _ => {
                                // Absent from complete same-boot inventory (`classify_absent_node_routes`):
                                if r.state != GwState::Creating && w.activity_epoch >= r.activity_epoch {
                                    let portable_detachable = r.snapshot > 0
                                        && (!cfg.require_parked_for_detach || r.state == GwState::Parked);
                                    if portable_detachable && !r.delete_pending {
                                        n.route = Some(GwRoute {
                                            attach: WorkerAttach::Detached,
                                            state: GwState::Parked,
                                            dependency: 0,
                                            ..r
                                        });
                                    } else {
                                        n.route = None;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        DistAction::DeliverNet { drop_after } => {
            let msg = s.net?;
            if drop_after {
                n.net = None;
            }
            if let Some(r) = s.route {
                match msg {
                    NetMsg::ParkReply { node, generation, boot_epoch, activity_epoch, snapshot } => {
                        let fence_ok = if cfg.enforce_lifecycle_fence {
                            r.owner == node
                                && r.attach == WorkerAttach::Attached
                                && r.generation == generation
                                && !r.delete_pending
                                && matches!(r.state, GwState::Running | GwState::Waking | GwState::Parked)
                                && r.node_epoch == boot_epoch
                                && s.gw_hb[node.idx()].0 == boot_epoch
                                && activity_epoch > r.activity_epoch
                                && activity_epoch >= s.gw_hb[node.idx()].1
                        } else {
                            r.owner == node && r.generation == generation
                        };
                        if fence_ok {
                            n.route = Some(GwRoute {
                                state: GwState::Parked,
                                activity_epoch,
                                snapshot: if snapshot > 0 { snapshot } else { r.snapshot },
                                dependency: if cfg.preserve_dep_on_wake { r.dependency } else { 0 },
                                ..r
                            });
                            n.gw_hb[node.idx()].1 = n.gw_hb[node.idx()].1.max(activity_epoch);
                        }
                    }
                    NetMsg::WakeReply { node, generation, boot_epoch, activity_epoch } => {
                        let fence_ok = if cfg.enforce_lifecycle_fence {
                            r.owner == node
                                && r.attach == WorkerAttach::Attached
                                && r.generation == generation
                                && !r.delete_pending
                                && r.state == GwState::Waking
                                && r.node_epoch == boot_epoch
                                && s.gw_hb[node.idx()].0 == boot_epoch
                                && activity_epoch > r.activity_epoch
                                && activity_epoch >= s.gw_hb[node.idx()].1
                        } else {
                            r.owner == node && r.generation == generation
                        };
                        if fence_ok {
                            // `confirm_sandbox_wake`: retires `snapshot` restore authority,
                            // and transfers `snapshot` into `dependency` so S3 GC never deletes
                            // remote COW layers while the resumed sandbox runs!
                            let next_dep = if cfg.preserve_dep_on_wake {
                                if r.snapshot > 0 { r.snapshot } else { r.dependency }
                            } else {
                                0
                            };
                            n.route = Some(GwRoute {
                                state: GwState::Running,
                                activity_epoch,
                                snapshot: 0,
                                dependency: next_dep,
                                ..r
                            });
                            n.gw_hb[node.idx()].1 = n.gw_hb[node.idx()].1.max(activity_epoch);
                        }
                    }
                    NetMsg::Heartbeat { node, generation, boot_epoch, activity_epoch, state, snapshot, dep } => {
                        let same_epoch_waking_regress = cfg.protect_waking_from_same_epoch_parked_hb
                            && activity_epoch == r.activity_epoch
                            && r.state == GwState::Waking
                            && state == WorkerState::Parked;
                        let fence_ok = r.owner == node
                            && r.attach == WorkerAttach::Attached
                            && r.generation == generation
                            && !r.delete_pending
                            && r.node_epoch == boot_epoch
                            && s.gw_hb[node.idx()].0 == boot_epoch
                            && activity_epoch >= r.activity_epoch
                            && activity_epoch >= s.gw_hb[node.idx()].1
                            && !same_epoch_waking_regress;
                        if fence_ok {
                            let next_state = match state {
                                WorkerState::Running => GwState::Running,
                                WorkerState::Parked => GwState::Parked,
                                WorkerState::Waking => GwState::Waking,
                            };
                            let next_snap = if next_state == GwState::Parked {
                                if snapshot > 0 { snapshot } else { r.snapshot }
                            } else {
                                0
                            };
                            let next_dep = if cfg.preserve_dep_on_wake {
                                if dep > 0 { dep } else { r.dependency }
                            } else {
                                0
                            };
                            n.route = Some(GwRoute {
                                state: next_state,
                                activity_epoch,
                                snapshot: next_snap,
                                dependency: next_dep,
                                ..r
                            });
                            n.gw_hb[node.idx()].1 = n.gw_hb[node.idx()].1.max(activity_epoch);
                        }
                    }
                }
            }
        }
        DistAction::DropNet => {
            s.net?;
            n.net = None;
        }
        DistAction::GwRequestDelete => {
            let r = s.route?;
            if r.delete_pending {
                return None;
            }
            n.route = Some(GwRoute { delete_pending: true, ..r });
        }
        DistAction::CompleteDelete => {
            // Reap any sandbox on workers whose route is delete_pending, already gone,
            // or superseded by a newer generation (`RebootReaper` / `reboot_lost_incarnations`).
            let mut changed = false;
            if let Some(r) = s.route {
                if r.delete_pending {
                    for idx in 0..2 {
                        if let Some(ws) = n.workers[idx].sandbox {
                            if ws.generation <= r.generation {
                                n.workers[idx].sandbox = None;
                            }
                        }
                    }
                    n.route = None;
                    changed = true;
                } else {
                    for idx in 0..2 {
                        if let Some(ws) = n.workers[idx].sandbox {
                            if ws.generation < r.generation {
                                n.workers[idx].sandbox = None;
                                changed = true;
                            }
                        }
                    }
                }
            } else {
                // Reconciler also cleans up orphan worker sandboxes for deleted routes.
                for idx in 0..2 {
                    if n.workers[idx].sandbox.is_some() {
                        n.workers[idx].sandbox = None;
                        changed = true;
                    }
                }
            }
            if !changed {
                return None;
            }
        }
        DistAction::GcMark => {
            // Phase 1 (`plan_s3_snapshot_gc`): mark unreferenced Present objects;
            // clear markers on objects that became protected again!
            let prot = s.gw_protected_snap();
            match s.s3 {
                SnapStatus::Present if !prot => n.s3 = SnapStatus::MarkedUnreferenced,
                SnapStatus::MarkedUnreferenced if prot => n.s3 = SnapStatus::Present,
                _ => return None,
            }
        }
        DistAction::GcSweep => {
            // Phase 2 (`execute_s3_snapshot_gc(revalidate=...)`): delete MarkedUnreferenced objects
            // ONLY if STILL unprotected in a fresh route read and past the grace window (Assumption A1).
            let prot = s.gw_protected_snap();
            if s.s3 == SnapStatus::MarkedUnreferenced
                && !prot
                && !s.is_unreported_fresh_upload()
            {
                n.s3 = SnapStatus::Deleted;
            } else {
                return None;
            }
        }
    }
    if n == s { None } else { Some(n) }
}

const ALL_DIST_ACTIONS: &[DistAction] = &[
    DistAction::GwCreate(Node::A),
    DistAction::GwCreate(Node::B),
    DistAction::WorkerCompleteCreate(Node::A),
    DistAction::WorkerCompleteCreate(Node::B),
    DistAction::WorkerPark { node: Node::A, publish_s3: false },
    DistAction::WorkerPark { node: Node::A, publish_s3: true },
    DistAction::WorkerPark { node: Node::B, publish_s3: false },
    DistAction::WorkerPark { node: Node::B, publish_s3: true },
    DistAction::StartLocalWake,
    DistAction::StartMigrateWake(Node::A),
    DistAction::StartMigrateWake(Node::B),
    DistAction::WorkerFinishWake(Node::A),
    DistAction::WorkerFinishWake(Node::B),
    DistAction::WorkerCrashSameBoot(Node::A),
    DistAction::WorkerCrashSameBoot(Node::B),
    DistAction::WorkerReboot(Node::A),
    DistAction::WorkerReboot(Node::B),
    DistAction::WorkerEvictPublished(Node::A),
    DistAction::WorkerEvictPublished(Node::B),
    DistAction::WorkerEmitHeartbeat(Node::A),
    DistAction::WorkerEmitHeartbeat(Node::B),
    DistAction::GwSyncHeartbeat(Node::A),
    DistAction::GwSyncHeartbeat(Node::B),
    DistAction::DeliverNet { drop_after: true },
    DistAction::DeliverNet { drop_after: false },
    DistAction::DropNet,
    DistAction::GwRequestDelete,
    DistAction::CompleteDelete,
    DistAction::GcMark,
    DistAction::GcSweep,
];

fn check_dist_invariants(prev: Option<(DistState, DistAction)>, s: DistState) -> Result<(), String> {
    // P1: Single-Writer Execution Authority (No Split-Brain)
    // At most ONE worker ever holds a live sentry for the SAME (sandbox, generation)!
    if let (Some(wa), Some(wb)) = (s.workers[0].sandbox, s.workers[1].sandbox) {
        if wa.sentry_live && wb.sentry_live && wa.generation == wb.generation {
            return Err(format!(
                "P1 SPLIT-BRAIN: both Worker A and Worker B hold live sentries for gen {} in {s:?}",
                wa.generation
            ));
        }
    }
    if let Some(r) = s.route {
        // When Gateway routes live traffic to owner (Running), the OTHER worker must NEVER hold a live sentry for r.generation!
        if r.state == GwState::Running && r.attach == WorkerAttach::Attached {
            let other = s.workers[r.owner.other().idx()].sandbox;
            if other.is_some_and(|w| w.generation == r.generation && w.sentry_live) {
                return Err(format!(
                    "P1 SPLIT-BRAIN: Gateway routes Running gen {} to {:?}, but {:?} has live sentry",
                    r.generation, r.owner, r.owner.other()
                ));
            }
        }
    }

    // P2: Generation Monotonicity, Tombstone Non-Resurrection, and Delete Fencing
    if let Some((before, act)) = prev {
        if s.max_gen < before.max_gen {
            return Err(format!("P2 violated: max_gen regressed {} -> {}", before.max_gen, s.max_gen));
        }
        if let (Some(br), Some(nr)) = (before.route, s.route) {
            if nr.generation < br.generation {
                return Err(format!("P2 violated: route generation regressed {} -> {}", br.generation, nr.generation));
            }
            // Once delete_pending is set on a route, no non-delete message may clear it or change state!
            if br.delete_pending && br.generation == nr.generation {
                if !nr.delete_pending || nr.state != br.state {
                    return Err(format!(
                        "P2 violated: delete_pending route mutated via {act:?}: {br:?} -> {nr:?}"
                    ));
                }
            }
        }
        // A deleted route (`before.route == None`) can ONLY be recreated with a STRICTLY newer generation!
        if before.route.is_none() {
            if let Some(nr) = s.route {
                if nr.generation <= before.max_gen {
                    return Err(format!(
                        "P2 TOMBSTONE RESURRECTION: deleted gen {} resurrected via {act:?}",
                        nr.generation
                    ));
                }
            }
        }
    }

    // P4: S3 Snapshot GC Reachability Safety
    // No deleted S3 snapshot may be referenced by Gateway OR mounted by any active (non-orphaned) worker COW volume!
    if s.s3 == SnapStatus::Deleted {
        if let Some(r) = s.route {
            if r.snapshot == 1 || r.dependency == 1 {
                return Err(format!(
                    "P4 GC DATA LOSS: deleted S3 snap 1 still referenced by Gateway route {r:?}"
                ));
            }
            for node in [Node::A, Node::B] {
                if let Some(ws) = s.workers[node.idx()].sandbox {
                    if ws.generation == r.generation && ws.mounted_dep == 1 {
                        return Err(format!(
                            "P4 GC DATA LOSS: deleted S3 snap 1 still mounted as COW dependency on active Worker {node:?} ({ws:?})"
                        ));
                    }
                }
            }
        }
    }

    Ok(())
}

fn format_dist_trace(
    parents: &HashMap<DistState, (DistState, DistAction)>,
    mut target: DistState,
) -> String {
    let mut steps = Vec::new();
    while let Some(&(prev, act)) = parents.get(&target) {
        steps.push((prev, act, target));
        target = prev;
    }
    steps.reverse();
    let mut out = String::new();
    for (i, (prev, act, next)) in steps.into_iter().enumerate() {
        out.push_str(&format!("  step {i}: [{act:?}]\n    from: {prev:?}\n    to:   {next:?}\n"));
    }
    out
}

type ExploreResult = (
    usize,
    usize,
    HashSet<DistState>,
    HashMap<DistState, Vec<DistState>>,
    HashMap<DistState, (DistState, DistAction)>,
);

fn explore(cfg: ModelConfig, max_states: usize) -> Result<ExploreResult, String> {
    let mut visited: HashSet<DistState> = HashSet::new();
    let mut parents: HashMap<DistState, (DistState, DistAction)> = HashMap::new();
    let mut rev_edges: HashMap<DistState, Vec<DistState>> = HashMap::new();
    let mut queue: VecDeque<DistState> = VecDeque::new();
    let mut transitions = 0usize;

    visited.insert(DistState::INIT);
    queue.push_back(DistState::INIT);

    while let Some(state) = queue.pop_front() {
        for &action in ALL_DIST_ACTIONS {
            let Some(next) = apply_dist(state, action, cfg) else {
                continue;
            };
            transitions += 1;
            if let Err(msg) = check_dist_invariants(Some((state, action)), next) {
                let mut trace = format_dist_trace(&parents, state);
                trace.push_str(&format!("  final: [{action:?}]\n    from: {state:?}\n    to:   {next:?}\n"));
                return Err(format!("{msg}\nMinimal counterexample:\n{trace}"));
            }
            rev_edges.entry(next).or_default().push(state);
            if visited.insert(next) {
                parents.insert(next, (state, action));
                if visited.len() > max_states {
                    return Err(format!("state space exceeded bound {max_states}"));
                }
                queue.push_back(next);
            }
        }
    }
    Ok((visited.len(), transitions, visited, rev_edges, parents))
}

#[test]
fn exhaustive_distributed_protocol_proves_p1_p2_p4_p6() {
    let (num_states, num_transitions, visited, rev_edges, parents) =
        explore(PROD_CFG, 150_000).expect("production protocol must satisfy P1, P2, P4");

    eprintln!(
        "VF-2 exhaustive distributed protocol proof: {num_states} reachable states, {num_transitions} transitions verified"
    );

    // Verify we actually exercised all key distributed scenarios (not a trivial subset)!
    let saw_migration_running = visited.iter().any(|s| {
        s.route.is_some_and(|r| r.owner == Node::B && r.state == GwState::Running && r.dependency > 0)
            && s.workers[Node::B.idx()].sandbox.is_some_and(|w| w.sentry_live && w.mounted_dep > 0)
    });
    let saw_gen2_running = visited.iter().any(|s| {
        s.route.is_some_and(|r| r.generation == 2 && r.state == GwState::Running)
    });
    let saw_reboot_readopt = visited.iter().any(|s| {
        s.route.is_some_and(|r| r.node_epoch == 2 && r.state == GwState::Parked && r.attach == WorkerAttach::Attached)
    });
    let saw_gc_deleted_unused_snap = visited.iter().any(|s| s.s3 == SnapStatus::Deleted);
    assert!(saw_migration_running, "model never reached cross-worker A->B migrated Running sandbox with S3 dependency");
    assert!(saw_gen2_running, "model never reached generation 2 after gen 1 delete");
    assert!(saw_reboot_readopt, "model never reached reboot re-adoption of durable parked sandbox");
    assert!(saw_gc_deleted_unused_snap, "model never reached S3 GC sweep of an unreferenced snapshot");

    // P6: Reverse-BFS liveness proof — 100% of reachable distributed states can converge to clean deletion!
    let mut can_reach_clean: HashSet<DistState> = HashSet::new();
    let mut rev_q: VecDeque<DistState> = VecDeque::new();
    for &s in &visited {
        if s.is_clean_deleted() {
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
            "P6 LIVENESS VIOLATION: wedged distributed state {s:?} cannot converge to clean deletion!\nTrace:\n{}",
            format_dist_trace(&parents, s)
        );
    }

    assert!(num_states >= 500 && num_transitions >= 5_000, "unexpectedly small space: {num_states} states, {num_transitions} transitions");
}

#[test]
fn negative_proof_unstopped_migration_triggers_p1_split_brain() {
    // Proves non-vacuity of P1: migrating without requiring Detached/Parked source MUST trigger split-brain!
    let broken_cfg = ModelConfig {
        require_detached_for_migrate: false,
        ..PROD_CFG
    };
    let err = explore(broken_cfg, 50_000).expect_err("unstopped migration MUST fail P1");
    assert!(
        err.contains("P1 SPLIT-BRAIN"),
        "expected P1 SPLIT-BRAIN counterexample, got:\n{err}"
    );
}

#[test]
fn negative_proof_detaching_waking_route_triggers_p1_split_brain() {
    // Proves WHY `routing.py::is_portable_parked_route` MUST require `route.state == "parked"`:
    // detaching a `Waking` route on reboot allows a reboot-racing local wake on Worker A
    // and a migrated wake on Worker B to run live sentries for the same generation simultaneously!
    let broken_cfg = ModelConfig {
        require_parked_for_detach: false,
        ..PROD_CFG
    };
    let err = explore(broken_cfg, 50_000).expect_err("detaching Waking route on reboot MUST fail P1");
    assert!(
        err.contains("P1 SPLIT-BRAIN"),
        "expected P1 SPLIT-BRAIN counterexample, got:\n{err}"
    );
}

#[test]
fn negative_proof_stale_parked_hb_regressing_waking_triggers_p1_split_brain() {
    // Reproduces the real 11-step P1 split-brain bug caught by VF-2 in `routing.py::_route_update_is_current`:
    // if a same-(node_epoch, activity_epoch) `Parked` heartbeat can regress `Waking -> Parked`,
    // a reboot-racing wake on Worker A plus reboot-retirement detach migrates the same generation to Worker B!
    let broken_cfg = ModelConfig {
        protect_waking_from_same_epoch_parked_hb: false,
        ..PROD_CFG
    };
    let err = explore(broken_cfg, 50_000)
        .expect_err("allowing same-epoch Parked heartbeat to regress Waking MUST fail P1");
    assert!(
        err.contains("P1 SPLIT-BRAIN"),
        "expected P1 SPLIT-BRAIN counterexample, got:\n{err}"
    );
}

#[test]
fn negative_proof_missing_wake_dependency_triggers_p4_gc_data_loss() {
    // Proves non-vacuity of P4: disabling `preserve_dep_on_wake` MUST produce
    // a minimal counterexample where S3 GC deletes layers still mounted by a live COW volume!
    let broken_cfg = ModelConfig {
        preserve_dep_on_wake: false,
        ..PROD_CFG
    };
    let err = explore(broken_cfg, 50_000).expect_err("omitting wake storage_dependency MUST fail P4");
    assert!(
        err.contains("P4 GC DATA LOSS"),
        "expected P4 GC DATA LOSS counterexample, got:\n{err}"
    );
}

#[test]
fn negative_proof_weakened_lifecycle_fence_triggers_p2_delete_violation() {
    // Proves non-vacuity of P2: weakening lifecycle fences MUST allow stale receipts to mutate a delete-pending route.
    let broken_cfg = ModelConfig {
        enforce_lifecycle_fence: false,
        ..PROD_CFG
    };
    let err = explore(broken_cfg, 50_000).expect_err("weakened lifecycle fence MUST fail P2");
    assert!(
        err.contains("P2 violated"),
        "expected P2 violation counterexample, got:\n{err}"
    );
}
