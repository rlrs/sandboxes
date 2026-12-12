//! Node admission: every Python golden (testdata/goldens.py) replayed; the
//! fair-capacity cases ported from the Python suite, `TransitionLedgerTests` in
//! tests/test_transition_admission.py and the growth forecast cases of
//! tests/test_managed_growth.py:319-427; and random traces checking the
//! invariants of tests/test_admission_properties.py on the Rust types.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use super::Owner;
use super::fair::{Entry, FairCapacity, FairError, Waiter};
use super::growth::{Growth, MemoryMode, Observations, transition_memory_cost};
use super::ledger::{Claim, Cost, Kind, Ledger, Limits, NotOwned, Resource};
use crate::pause::prefetch::PREFETCH_MAX_BYTES;
use crate::pause_policy::resident::ResidentSample;
use crate::pause_policy::{MemoryDemand, Pressure, decide_resident_wait};
use crate::registry::GrowthIntent;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
const LIMITS: &Limits = &[(Kind::Startup, 2), (Kind::Restore, 1)];


fn key(name: &str, generation: u64) -> Owner {
    (name.to_string(), generation)
}


fn sample(current: u64, peak: u64, shared: u64, swap: u64, sampled_at: f64) -> ResidentSample {
    ResidentSample {
        current_bytes: current,
        anonymous_bytes: 0,
        file_bytes: current,
        dirty_bytes: 0,
        writeback_bytes: 0,
        refault_file_pages: 0,
        cgroup_path: "/owned".into(),
        cgroup_device: 1,
        cgroup_inode: 2,
        sentry_pid: 10,
        sentry_start_time_ticks: 20,
        sampled_at,
        shared_memory_bytes: shared,
        peak_bytes: peak,
        swap_bytes: swap,
    }
}


struct Observed {
    samples: HashMap<Owner, ResidentSample>,
    modes: HashMap<Owner, MemoryMode>,
    default: MemoryMode,
}

impl Observed {
    fn new(default: MemoryMode) -> Observed {
        Observed { samples: HashMap::new(), modes: HashMap::new(), default }
    }
}

impl Observations for Observed {
    fn historical(&self, key: &Owner) -> Option<ResidentSample> {
        self.samples.get(key).cloned()
    }

    fn memory_mode(&self, key: &Owner) -> MemoryMode {
        self.modes.get(key).copied().unwrap_or(self.default)
    }
}

fn intent(key: &Owner, job_id: &str, memory_bytes: u64, phase: &str, request_id: &str) -> GrowthIntent {
    GrowthIntent {
        sandbox_id: key.0.clone(),
        generation: key.1 as i64,
        job_id: job_id.into(),
        launch_sha256: String::new(),
        memory_bytes: memory_bytes as i64,
        phase: phase.into(),
        request_id: request_id.into(),
    }
}


// ---------------------------------------------------------------------------
// Fair capacity (ported from the Python suite)

async fn wait_queued(capacity: &FairCapacity<String>, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while capacity.waiting() != count {
        assert!(Instant::now() < deadline, "admission did not queue");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn release_only_wakes_granted_head() {
    let capacity = FairCapacity::<String>::new(1).unwrap();
    assert!(capacity.try_acquire(1, None).unwrap());
    let done = Arc::new(tokio::sync::Semaphore::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let (capacity, done, entered) = (capacity.clone(), done.clone(), entered.clone());
            tokio::spawn(async move {
                assert!(capacity.acquire(1, None, Some(Duration::from_secs(3))).await.unwrap());
                entered.notify_one();
                let permit = tokio::time::timeout(Duration::from_secs(3), done.acquire()).await;
                capacity.release(1).unwrap();
                assert!(permit.is_ok());
            })
        })
        .collect();
    wait_queued(&capacity, 32).await;
    let tickets = capacity.queue();
    capacity.release(1).unwrap();
    tokio::time::timeout(Duration::from_secs(3), entered.notified()).await.unwrap();
    assert!(tickets[0].ready());
    assert!(tickets[1..].iter().all(|ticket| !ticket.ready()));
    assert!(!capacity.try_acquire(1, None).unwrap());
    done.add_permits(32);
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(3), task).await.unwrap().unwrap();
    }
    assert!(capacity.try_acquire(1, None).unwrap());
    capacity.release(1).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timed_out_weighted_head_grants_fitting_follower() {
    let capacity = FairCapacity::<String>::new(10).unwrap();
    assert!(capacity.try_acquire(6, None).unwrap());
    let head = {
        let capacity = capacity.clone();
        tokio::spawn(async move { capacity.acquire(8, None, Some(Duration::from_millis(200))).await.unwrap() })
    };
    wait_queued(&capacity, 1).await;
    let follower = {
        let capacity = capacity.clone();
        tokio::spawn(async move { capacity.acquire(4, None, Some(Duration::from_secs(2))).await.unwrap() })
    };
    assert!(!head.await.unwrap());
    assert!(follower.await.unwrap());
    capacity.release(4).unwrap();
    capacity.release(6).unwrap();
    assert!(capacity.try_acquire(10, None).unwrap());
}

fn queued(capacity: &FairCapacity<String>, weight: usize, owner: Option<&str>) -> Waiter<String> {
    match capacity.enter(weight, owner.map(str::to_string), true).unwrap() {
        Entry::Queued(waiter) => waiter,
        other => panic!("not queued: {other:?}"),
    }
}

#[test]
fn grant_racing_timeout_is_not_lost() {
    let capacity = FairCapacity::<String>::new(1).unwrap();
    assert!(capacity.try_acquire(1, None).unwrap());
    let waiter = queued(&capacity, 1, None);
    // The release grants the ticket as its wait times out.
    capacity.release(1).unwrap();
    assert!(waiter.finish());
    assert!(!capacity.try_acquire(1, None).unwrap());
    capacity.release(1).unwrap();
    assert_eq!(capacity.available(), 1);
}

#[test]
fn interruption_returns_an_already_granted_reservation() {
    for grant in [false, true] {
        let capacity = FairCapacity::<String>::new(1).unwrap();
        assert!(capacity.try_acquire(1, None).unwrap());
        let waiter = queued(&capacity, 1, None);
        if grant {
            capacity.release(1).unwrap();
        }
        drop(waiter);
        if !grant {
            capacity.release(1).unwrap();
        }
        assert_eq!(capacity.waiting(), 0, "grant {grant}");
        assert!(capacity.try_acquire(1, None).unwrap(), "grant {grant}");
    }
}

#[test]
fn a_dropped_acquire_future_returns_its_grant() {
    // A hyper client disconnect drops the admission future while it waits.
    let capacity = FairCapacity::<String>::new(1).unwrap();
    assert!(capacity.try_acquire(1, None).unwrap());
    let mut context = Context::from_waker(Waker::noop());
    let mut acquire = Box::pin(capacity.acquire(1, None, None));
    assert!(acquire.as_mut().poll(&mut context).is_pending());
    assert_eq!(capacity.waiting(), 1);
    capacity.release(1).unwrap();
    assert_eq!(capacity.available(), 0);
    drop(acquire);
    assert_eq!(capacity.available(), 1);
    // Polled after the grant, the same future would have kept it.
    let mut acquire = Box::pin(capacity.acquire(1, None, None));
    assert_eq!(acquire.as_mut().poll(&mut context), Poll::Ready(Ok(true)));
    assert_eq!(capacity.available(), 0);
}

#[test]
fn invalid_weights_and_releases_are_refused() {
    assert_eq!(FairCapacity::<String>::new(0).unwrap_err(), FairError::Capacity);
    let capacity = FairCapacity::<String>::new(2).unwrap();
    assert_eq!(capacity.try_acquire(3, None).unwrap_err(), FairError::Weight);
    assert_eq!(capacity.try_acquire(0, None).unwrap_err(), FairError::Weight);
    assert_eq!(capacity.release(1).unwrap_err(), FairError::Release);
    assert_eq!(capacity.release(0).unwrap_err(), FairError::Release);
}

// ---------------------------------------------------------------------------
// TransitionLedgerTests (tests/test_transition_admission.py)

fn kind_owner(kind: Kind, index: u64) -> Owner {
    (kind.as_str().to_string(), index)
}

#[test]
fn reclaim_prices_next_owner_not_the_configured_slot_wave() {
    let mut ledger = Ledger::new();
    let limits: &Limits = &[(Kind::Startup, 8), (Kind::Restore, 8)];
    for (kind, _) in limits {
        for index in 0..8 {
            ledger.wait(kind_owner(*kind, index), Cost::new(*kind, Some(2 * GIB)));
        }
    }
    // Sixteen pending 2 GiB guarantees do not justify 32 GiB of evictions.
    assert_eq!(ledger.next_memory_demands(limits, Resource::Memory), 2 * GIB);
    let pressure = Pressure::new(16.0 / 90.0, 0.0, 30.0, 16 * GIB);
    let demand = ledger.next_memory_demands(limits, Resource::Memory);
    let demand = MemoryDemand { physical_bytes: demand, ram_backing_bytes: demand };
    assert!(!decide_resident_wait(&pressure, demand, false, false).reclaim());
    let active = ledger.claim(kind_owner(Kind::Restore, 0), Cost::new(Kind::Restore, Some(2 * GIB)), None);
    assert_eq!(ledger.next_memory_demands(limits, Resource::Memory), 4 * GIB);
    let snapshot = ledger.demand_snapshot(limits);
    assert_eq!(snapshot.admitted_demand_bytes, 2 * GIB);
    assert_eq!(snapshot.pending_demand_bytes, 2 * GIB);
    assert_eq!(snapshot.unknown_transition_memory_costs, 0);
    ledger.release(&active).unwrap();
}

#[test]
fn launches_leave_headroom_for_every_queued_wake() {
    let mut ledger = Ledger::new();
    let restore = Cost::new(Kind::Restore, Some(4096));
    let start = Cost::new(Kind::Startup, Some(2048));
    let head = ledger.wait(key("wake", 1), restore.clone());
    ledger.wait(key("wake", 2), restore.clone());
    ledger.set_growth_forecasts([(key("wake", 1), Cost::new(Kind::Restore, Some(1024)))]);
    // Running rollouts first: a launch fits only beside both queued wakes.
    assert_eq!(ledger.projected_memory_bytes(&key("new", 1), &start, Resource::Memory), 4096 + 4096 + 2048);
    // The actual wake spends the same owner reservation, not both stages.
    assert_eq!(ledger.projected_memory_bytes(&key("wake", 1), &restore, Resource::Memory), 4096);
    ledger.unwait(head);
    assert_eq!(ledger.projected_memory_bytes(&key("new", 1), &start, Resource::Memory), 1024 + 4096 + 2048);
    // Full restore slots do not let a launch take a queued wake's headroom.
    let claim = ledger.claim(key("wake", 3), restore, None);
    assert_eq!(ledger.projected_memory_bytes(&key("new", 1), &start, Resource::Memory), 1024 + 4096 + 4096 + 2048);
    ledger.release(&claim).unwrap();
}

/// xorshift64*: the tests' own deterministic randomness.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())].clone()
    }
}

fn recount(claims: &[Claim], forecasts: &HashMap<Owner, Option<Cost>>, resource: Resource, extra: &[(Owner, Option<u64>)]) -> u64 {
    let mut peaks: HashMap<Owner, u64> = HashMap::new();
    let forecast = forecasts.iter().filter_map(|(owner, cost)| cost.as_ref().map(|cost| (owner.clone(), cost.get(resource))));
    let claimed = claims.iter().map(|claim| (claim.owner.clone(), claim.cost.get(resource)));
    for (owner, value) in forecast.chain(claimed).chain(extra.iter().cloned()) {
        if let Some(value) = value {
            let peak = peaks.entry(owner).or_insert(0);
            *peak = (*peak).max(value);
        }
    }
    peaks.values().sum()
}

#[test]
fn running_growth_totals_match_a_full_recount() {
    let mut rng = Rng(7);
    let mut ledger = Ledger::new();
    let owners: Vec<Owner> = (0..6).map(|index| key("s", index)).collect();
    let values = [None, Some(0), Some(512), Some(1024), Some(4096)];
    let random_cost = |rng: &mut Rng| {
        let mut cost = Cost::new(rng.pick(&Kind::ALL), rng.pick(&values));
        cost.ram_backing_bytes = rng.pick(&values);
        cost
    };
    let (mut claims, mut forecasts) = (Vec::<Claim>::new(), HashMap::<Owner, Option<Cost>>::new());
    for _ in 0..400 {
        let owner = rng.pick(&owners);
        let step = rng.below(10);
        if step < 4 {
            let cost = if rng.below(2) == 0 { None } else { Some(random_cost(&mut rng)) };
            ledger.set_growth_forecast(&owner, cost.clone());
            forecasts.insert(owner, cost);
        } else if step < 7 || claims.is_empty() {
            let cost = random_cost(&mut rng);
            claims.push(ledger.claim(owner, cost, None));
        } else {
            let claim = claims.remove(rng.below(claims.len()));
            ledger.release(&claim).unwrap();
        }
        for resource in Resource::ALL {
            assert_eq!(ledger.total(resource, &[]), recount(&claims, &forecasts, resource, &[]));
        }
    }
}

#[test]
fn unknown_cost_and_exact_token_lifetime() {
    let mut ledger = Ledger::new();
    let cost = Cost::new(Kind::Publication, None);
    let claim = ledger.claim(key("same", 1), cost.clone(), None);
    let peer = ledger.claim(key("same", 1), cost, None);
    let publication = |ledger: &Ledger| ledger.snapshot().into_iter().find(|(kind, _)| *kind == Kind::Publication).unwrap().1;
    assert_eq!(publication(&ledger).memory_bytes, None);
    let forged = Claim { owner: key("wrong", 1), ..claim.clone() };
    assert_eq!(ledger.release(&forged), Err(NotOwned));
    assert_eq!(ledger.active_count(Kind::Publication), 2);
    ledger.release(&claim).unwrap();
    assert_eq!(ledger.release(&claim), Err(NotOwned));
    assert_eq!(ledger.active_count(Kind::Publication), 1);
    ledger.release(&peer).unwrap();
    assert_eq!(publication(&ledger).memory_bytes, Some(0));
}

#[test]
fn duplicate_owner_forecast_is_shared_but_tokens_are_independent() {
    let mut ledger = Ledger::new();
    let cost = Cost::new(Kind::Restore, Some(1024));
    let first = ledger.claim(key("same", 1), cost.clone(), None);
    assert_eq!(ledger.projected_memory_bytes(&key("same", 1), &cost, Resource::Memory), 1024);
    let second = ledger.claim(key("same", 1), cost, None);
    assert_eq!(ledger.known_memory_bytes(), 1024);
    ledger.release(&first).unwrap();
    assert_eq!(ledger.known_memory_bytes(), 1024);
    ledger.release(&second).unwrap();
    assert_eq!(ledger.known_memory_bytes(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_fifo_head_grants_next_without_revoking_active_owner() {
    let capacity = FairCapacity::<String>::new(4).unwrap();
    assert!(capacity.try_acquire(2, Some("active".into())).unwrap());
    let head = {
        let capacity = capacity.clone();
        tokio::spawn(async move { capacity.acquire(4, Some("deleted".into()), Some(Duration::from_secs(3))).await.unwrap() })
    };
    wait_queued(&capacity, 1).await;
    let tail = {
        let capacity = capacity.clone();
        tokio::spawn(async move { capacity.acquire(2, Some("tail".into()), Some(Duration::from_secs(3))).await.unwrap() })
    };
    wait_queued(&capacity, 2).await;
    assert_eq!(capacity.cancel_waiters(Some(&"active".to_string())), 0);
    assert_eq!(capacity.cancel_waiters(Some(&"deleted".to_string())), 1);
    assert!(!tokio::time::timeout(Duration::from_secs(1), head).await.unwrap().unwrap());
    assert!(tokio::time::timeout(Duration::from_secs(1), tail).await.unwrap().unwrap());
    capacity.release(2).unwrap();
    capacity.release(2).unwrap();
    assert!(capacity.try_acquire(4, None).unwrap());
    capacity.release(4).unwrap();
}

// ---------------------------------------------------------------------------
// tests/test_managed_growth.py:319-427, at the forecast level: the intent a
// service call commits, a sampler pass, then what reclaim demand bills.

struct GrowthCase {
    observed: Observed,
    ledger: Ledger,
    growth: Growth,
    now: f64,
}

impl GrowthCase {
    fn new(mode: MemoryMode) -> GrowthCase {
        GrowthCase { observed: Observed::new(mode), ledger: Ledger::new(), growth: Growth::new([]), now: 1000.0 }
    }

    fn intent(&mut self, key: &Owner, phase: &str, request_id: &str) {
        let intent = intent(key, "job", 4 * GIB, phase, request_id);
        self.growth.record(key, Some(intent), &mut self.ledger, &self.observed, self.now);
    }

    /// What a sampler pass publishes: the sample, then refreshed forecasts.
    fn observe(&mut self, key: &Owner, sample: ResidentSample) {
        self.observed.samples.insert(key.clone(), sample);
        self.growth.refresh_forecasts(&mut self.ledger, &self.observed, self.now);
    }

    fn sample(&self, current: u64, peak: u64, shared: Option<u64>, swap: u64, age: f64) -> ResidentSample {
        sample(current, peak, shared.unwrap_or(current), swap, self.now - age)
    }

    fn demand(&mut self) -> (u64, u64) {
        self.growth.current_forecasts(&mut self.ledger, &self.observed, self.now);
        (self.ledger.next_memory_demands(LIMITS, Resource::Memory), self.ledger.next_memory_demands(LIMITS, Resource::RamBacking))
    }
}

#[test]
fn residual_forecast_credits_only_fresh_incarnation_footprint() {
    let mut case = GrowthCase::new(MemoryMode::Ram);
    let one = key("one", 7);
    case.intent(&one, "active", "");
    let fresh = case.sample(3 * GIB, 0, Some(2 * GIB), 0, 0.0);
    case.observe(&one, fresh.clone());
    assert_eq!(case.demand().0, 2 * GIB);
    case.observe(&one, ResidentSample { sampled_at: 0.0, ..fresh.clone() });
    assert_eq!(case.demand().0, 4 * GIB);
    case.observe(&key("one", 8), fresh);
    assert_eq!(case.demand().0, 4 * GIB);
}

#[test]
fn a_swapped_continuation_owes_its_prefetch_not_its_whole_swap() {
    let mut case = GrowthCase::new(MemoryMode::Ram);
    let one = key("one", 7);
    case.intent(&one, "active", "wait-1");
    // A 3.5 GiB peak, 3 GiB of it reclaimed to swap by a pause.
    let swapped = case.sample(1 << 29, 7 << 29, None, 3 * GIB, 0.0);
    case.observe(&one, swapped);
    // The thaw's bounded prefetch now; swapped tmpfs blocks stay allocated.
    assert_eq!(case.demand(), (PREFETCH_MAX_BYTES, 0));
    // Without swap the same runtime owes its way back to the peak.
    let resident = case.sample(1 << 29, 7 << 29, None, 0, 0.0);
    case.observe(&one, resident);
    assert_eq!(case.demand().0, 3 * GIB);
}

#[test]
fn continuation_forecasts_physical_growth_to_its_demonstrated_peak() {
    let mut case = GrowthCase::new(MemoryMode::Ram);
    let (one, two) = (key("one", 7), key("two", 7));
    case.intent(&one, "active", "wait-1");
    let sample = case.sample(GIB, 3 << 29, None, 0, 0.0);
    case.observe(&one, sample.clone());
    // Both projections expect a return to the 1.5 GiB peak, not the 4 GiB bound.
    assert_eq!(case.demand(), (1 << 29, 1 << 29));
    // A launch has no safe wait yet and keeps its whole bound (less its pages).
    case.intent(&two, "active", "");
    case.observe(&two, sample);
    assert_eq!(case.demand(), ((1 << 29) + 3 * GIB, (1 << 29) + 3 * GIB));
}

#[test]
fn growth_credit_survives_a_slow_refresh_pass() {
    let mut case = GrowthCase::new(MemoryMode::File);
    let one = key("one", 7);
    case.intent(&one, "active", "");
    let sample = case.sample(3 * GIB, 0, None, 0, 10.0);
    case.observe(&one, sample);
    assert_eq!(case.demand().0, GIB);
    let sample = case.sample(3 * GIB, 0, None, 0, 40.0);
    case.observe(&one, sample);
    assert_eq!(case.demand().0, 4 * GIB);
    // Cached forecasts drop a credited sample as it ages out, pass or not.
    let sample = case.sample(3 * GIB, 0, None, 0, 29.9);
    case.observe(&one, sample);
    assert_eq!(case.demand().0, GIB);
    case.now += 0.2;
    assert_eq!(case.demand().0, 4 * GIB);
}

#[test]
fn terminal_releases_only_the_terminal_primary() {
    let mut case = GrowthCase::new(MemoryMode::File);
    let one = key("one", 7);
    case.intent(&one, "active", "");
    assert_eq!(case.demand().0, 4 * GIB);
    case.intent(&one, "terminal", "");
    assert_eq!(case.demand().0, 0);
    // Delete retires the key altogether.
    case.growth.forget(&one, &mut case.ledger, &case.observed, case.now);
    assert!(case.growth.intent(&one).is_none() && case.ledger.growth_forecast(&one).is_none());
}

#[test]
fn file_growth_does_not_reappear_when_reclaimable_pages_are_evicted() {
    let mut case = GrowthCase::new(MemoryMode::File);
    let one = key("one", 7);
    case.intent(&one, "active", "file-wait");
    for resident in [3 * GIB, 64 * MIB, 0] {
        let sample = case.sample(resident, 0, Some(0), 0, 0.0);
        case.observe(&one, sample);
        assert_eq!(case.demand(), (0, 0));
        assert_eq!(case.ledger.demand_snapshot(LIMITS).unknown_transition_memory_costs, 1);
    }
}

#[test]
fn covered_requests_and_provisional_claims() {
    let mut case = GrowthCase::new(MemoryMode::Ram);
    let one = key("one", 7);
    assert!(case.growth.covered(&one, false, "r").is_none());
    case.intent(&one, "safe", "r");
    // Its own safe wait is not covered; another request's continuation is.
    assert!(case.growth.covered(&one, false, "r").is_none());
    assert!(case.growth.covered(&one, false, "other").is_some());
    assert!(case.growth.covered(&one, true, "other").is_none());
    // An admitted continuation stays charged while its commit is in flight.
    let cost = transition_memory_cost(Kind::Restore, MemoryMode::Ram, Some(GIB), None, None, "primary-process-growth-forecast");
    case.growth.charge_provisional(&one, cost, &mut case.ledger, &case.observed, case.now);
    assert_eq!(case.demand(), (GIB, GIB));
    case.intent(&one, "active", "other");
    case.growth.clear_provisional(&one, &mut case.ledger, &case.observed, case.now);
    assert_eq!(case.demand(), (4 * GIB, 4 * GIB));
    assert!(case.growth.covered(&one, true, "").is_some());
    case.growth.retain(|_| false, &mut case.ledger, &case.observed, case.now);
    assert_eq!(case.demand(), (0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn growth_turns_order_one_key_and_never_leak() {
    let turns = Arc::new(super::growth::Turns::default());
    let (one, two) = (key("one", 7), key("two", 7));
    let held = turns.take(&one).await;
    // Another key is independent.
    drop(tokio::time::timeout(Duration::from_secs(1), turns.take(&two)).await.unwrap());
    // The same key waits; a cancelled wait leaves no entry behind.
    assert!(tokio::time::timeout(Duration::from_millis(50), turns.take(&one)).await.is_err());
    assert_eq!(turns.active(), 1);
    let waiter = {
        let (turns, one) = (turns.clone(), one.clone());
        tokio::spawn(async move {
            let _turn = turns.take(&one).await;
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiter.is_finished());
    drop(held);
    tokio::time::timeout(Duration::from_secs(1), waiter).await.unwrap().unwrap();
    assert_eq!(turns.active(), 0);
    let batch = turns.take_all([&two, &one, &two]).await;
    assert_eq!((batch.len(), turns.active()), (2, 2));
    drop(batch);
    assert_eq!(turns.active(), 0);
}

// ---------------------------------------------------------------------------
// tests/test_admission_properties.py invariants, on random Rust traces

#[test]
fn fair_capacity_random_traces_keep_fifo_and_conserve_weight() {
    for seed in 1..=40u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let total = 1 + rng.below(6);
        let capacity = FairCapacity::<String>::new(total).unwrap();
        let owners = [None, Some("a".to_string()), Some("b".to_string())];
        let (mut held, mut waiters, mut seq) = (Vec::<usize>::new(), Vec::<(u64, Waiter<String>)>::new(), 0u64);
        for _ in 0..60 {
            match rng.below(5) {
                0 | 1 => {
                    let (weight, owner) = (1 + rng.below(total), rng.pick(&owners));
                    let (queue_was_empty, available) = (capacity.waiting() == 0, capacity.available());
                    match capacity.enter(weight, owner, rng.below(4) != 0).unwrap() {
                        Entry::Granted => {
                            // No barging past a queue.
                            assert!(queue_was_empty && available >= weight);
                            held.push(weight);
                        }
                        Entry::Refused => assert!(!queue_was_empty || available < weight),
                        Entry::Queued(waiter) => {
                            seq += 1;
                            waiters.push((seq, waiter));
                        }
                    }
                }
                2 if !held.is_empty() => {
                    let weight = held.remove(rng.below(held.len()));
                    capacity.release(weight).unwrap();
                }
                3 => {
                    let owner = rng.pick(&owners);
                    let granted: Vec<u64> = waiters.iter().filter(|(_, w)| w.ticket().granted()).map(|(s, _)| *s).collect();
                    capacity.cancel_waiters(owner.as_ref());
                    // Cancel never revokes a grant.
                    assert!(granted.iter().all(|s| waiters.iter().any(|(t, w)| t == s && w.ticket().granted())));
                }
                _ if !waiters.is_empty() => {
                    let (_, waiter) = waiters.remove(rng.below(waiters.len()));
                    let (granted, weight) = (waiter.ticket().granted(), waiter.ticket().weight);
                    if rng.below(4) == 0 {
                        drop(waiter);
                    } else {
                        // A grant racing the timeout is never lost.
                        assert_eq!(waiter.finish(), granted);
                        if granted {
                            held.push(weight);
                        }
                    }
                }
                _ => {}
            }
            let pending_granted: usize = waiters.iter().filter(|(_, w)| w.ticket().granted()).map(|(_, w)| w.ticket().weight).sum();
            assert_eq!(capacity.available() + held.iter().sum::<usize>() + pending_granted, total, "seed {seed}");
            let queue = capacity.queue();
            assert!(queue.first().is_none_or(|head| head.weight > capacity.available()), "seed {seed}");
            let queued: Vec<u64> = queue
                .iter()
                .map(|ticket| waiters.iter().find(|(_, w)| Arc::ptr_eq(w.ticket(), ticket)).unwrap().0)
                .collect();
            assert!(queued.windows(2).all(|pair| pair[0] < pair[1]), "seed {seed}");
            for (seq, waiter) in &waiters {
                let ticket = waiter.ticket();
                assert!(!(ticket.granted() && ticket.cancelled()));
                if ticket.granted() {
                    // Nothing still queued was enqueued before a grant.
                    assert!(queued.iter().all(|queued| queued > seq), "seed {seed}");
                }
            }
        }
    }
}

#[test]
fn ledger_random_traces_match_a_recount() {
    for seed in 1..=30u64 {
        let mut rng = Rng(seed.wrapping_mul(0x2545_f491_4f6c_dd1d));
        let owners: Vec<Owner> = (0..5).map(|index| key("s", index)).collect();
        let values = [None, Some(0), Some(512), Some(1024), Some(2 * GIB)];
        let random_cost = |rng: &mut Rng| {
            let mut cost = Cost::new(rng.pick(&Kind::ALL), rng.pick(&values));
            cost.ram_backing_bytes = rng.pick(&values);
            cost
        };
        let mut ledger = Ledger::new();
        let (mut claims, mut forecasts, mut waits) = (Vec::<Claim>::new(), HashMap::new(), BTreeMap::<u64, (Owner, Cost)>::new());
        for _ in 0..80 {
            let owner = rng.pick(&owners);
            match rng.below(6) {
                0 => {
                    let cost = random_cost(&mut rng);
                    waits.insert(ledger.wait(owner.clone(), cost.clone()), (owner, cost));
                }
                1 if !waits.is_empty() => {
                    let token = *waits.keys().nth(rng.below(waits.len())).unwrap();
                    waits.remove(&token);
                    ledger.unwait(token);
                }
                2 => claims.push(ledger.claim(owner, random_cost(&mut rng), None)),
                3 if !claims.is_empty() => ledger.release(&claims.remove(rng.below(claims.len()))).unwrap(),
                _ => {
                    let cost = if rng.below(3) == 0 { None } else { Some(random_cost(&mut rng)) };
                    ledger.set_growth_forecast(&owner, cost.clone());
                    forecasts.insert(owner, cost);
                }
            }
            // Pending restores, first wait per owner not already restoring.
            let restoring: Vec<&Owner> = claims.iter().filter(|c| c.cost.kind == Kind::Restore).map(|c| &c.owner).collect();
            let mut restores: Vec<(Owner, Cost)> = Vec::new();
            for (who, cost) in waits.values() {
                if cost.kind == Kind::Restore && !restoring.contains(&who) && !restores.iter().any(|(seen, _)| seen == who) {
                    restores.push((who.clone(), cost.clone()));
                }
            }
            for resource in Resource::ALL {
                assert_eq!(ledger.total(resource, &[]), recount(&claims, &forecasts, resource, &[]), "seed {seed}");
                // Per owner a max, never a sum; a startup leaves every queued restore its headroom.
                let start = Cost { ram_backing_bytes: Some(512), ..Cost::new(Kind::Startup, Some(1024)) };
                let mut extra = vec![(key("new", 1), start.get(resource))];
                extra.extend(restores.iter().map(|(who, cost)| (who.clone(), cost.get(resource))));
                assert_eq!(
                    ledger.projected_memory_bytes(&key("new", 1), &start, resource),
                    recount(&claims, &forecasts, resource, &extra),
                    "seed {seed}"
                );
                // Reclaim bills admitted work plus the next eligible restore.
                let limits: &Limits = &[(Kind::Restore, 1)];
                let expected = match restores.first() {
                    Some((who, cost)) if claims.iter().all(|c| c.cost.kind != Kind::Restore) => {
                        recount(&claims, &forecasts, resource, &[(who.clone(), cost.get(resource))])
                    }
                    _ => recount(&claims, &forecasts, resource, &[]),
                };
                assert_eq!(ledger.next_memory_demands(limits, resource), expected, "seed {seed}");
            }
        }
    }
}
