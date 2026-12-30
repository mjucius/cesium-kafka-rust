//! The dispatch loop: rebuilds the schedule from the tracker topic and relays each entry when it
//! falls due. The relay, the entry's completion record and the cursor commit in one transaction.

use crate::config::{Config, LossPolicy};
use crate::crash;
use crate::fetch::{Fetched, Fetcher, Want};
use crate::headers::reason;
use crate::ingest::{rebalance_counters, topics};
use crate::kafka::props::{Client, settings};
use crate::kafka::{Admin, Consumer, Error, Headers, Msg, Offset, Polled, Rebalance, Spec, code};
use crate::logging::Throttle;
use crate::metrics::{Counter, Gauge, Histogram, Registry};
use crate::pace::{POLL_MAX, Pace, Vitals};
use crate::relay::{Outcome, Relay, Source};
use crate::tracker::index::{self, Row};
use crate::tracker::replica::{Phase, Replica};
use crate::tracker::sidecar::{Binding, Cursor};
use crate::tracker::wire::{self, CompletionReason, Decoded};
use crate::txn::{Failure, NO_INDEX, Outgoing, Rejected, Target, Txn, is_fatal};
use crate::util::{backoff_ms, now_ms};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

const CLIENT_TIMEOUT: Duration = Duration::from_secs(5);
/// Waiting for committed offsets blocks the loop, so it is done in short attempts.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(1);
/// Tracker records taken in one go before entries that are due get their turn.
const INTAKE_MAX: usize = 50_000;
/// How many batches are planned together when that many entries are due.
const WINDOW_BATCHES: usize = 8;
const GAUGE_INTERVAL: Duration = Duration::from_secs(1);

/// Recovery progress of one partition, for the health endpoint.
#[derive(Clone, Debug)]
pub struct Recovery {
    pub partition: i32,
    pub state: &'static str,
    pub remaining: i64,
    pub eta_ms: Option<i64>,
}

pub type RecoveryBoard = Arc<Mutex<Vec<Recovery>>>;

#[derive(Default)]
struct Part {
    replica: Replica,
    /// The client has found the end of the partition, where it waits to be told the real start.
    /// Moving it any earlier is not safe: a lookup of the end that a seek has overtaken is repeated
    /// half a second later, and then the client goes to the end after all.
    parked: bool,
    /// When a transaction last carried this partition's cursor.
    cursor_at: i64,
    penalty_until: i64,
    penalty_streak: u32,
    /// Its intake is paused because too much is pending.
    paused: bool,
    replay_from: Option<(Instant, i64)>,
    reported: index::Counters,
    gauges: Option<PartGauges>,
}

struct PartGauges {
    pending: Arc<Gauge>,
    pinned: Arc<Gauge>,
    sidecar: Arc<Gauge>,
    state: Arc<Gauge>,
    remaining: Arc<Gauge>,
    paused: Arc<Gauge>,
}

const PART_GAUGES: [(&str, &str); 6] = [
    ("cesium_pending_entries", "Entries waiting for their dispatch time."),
    ("cesium_pinned_entries", "Pending entries carried inside the committed cursor."),
    ("cesium_cursor_sidecar_bytes", "Size of the cursor's metadata."),
    ("cesium_shard_state", "0 assigned, 1 recovering, 2 active."),
    ("cesium_replay_remaining_records", "Tracker offsets left to replay before dispatching."),
    ("cesium_shard_paused", "1 while too many pending entries pause the tracker intake."),
];

struct Entry {
    partition: i32,
    id: u32,
    row: Row,
}

struct Counters {
    dispatched: Arc<Counter>,
    expired: Arc<Counter>,
    dropped: Arc<Counter>,
    unrelayable: Arc<Counter>,
    lag: Arc<Histogram>,
    rebalances: [Arc<Counter>; 3],
    invalid: Arc<Counter>,
    cancel: Arc<Counter>,
    unknown_reason: Arc<Counter>,
    guard: Arc<Counter>,
    anomalies: Arc<Counter>,
    calendar_purges: Arc<Counter>,
    log_merges: Arc<Counter>,
    over_budget: Arc<Counter>,
    penalized: Arc<Gauge>,
    oldest: Arc<Gauge>,
    poll_gap: Arc<Gauge>,
}

pub struct Dispatch {
    tracker: String,
    binding: Binding,
    batch_max_entries: usize,
    batch_max_bytes: usize,
    drain_slice: Duration,
    idle_cursor_ms: i64,
    sidecar_budget: usize,
    penalty_ms: (i64, i64),
    on_unfetchable: LossPolicy,
    max_pending: usize,
    max_pending_total: usize,
    consumer: Consumer,
    admin: Rc<Admin>,
    txn: Txn,
    fetcher: Fetcher,
    relay: Relay,
    pace: Pace,
    throttle: Throttle,
    stop: Arc<AtomicBool>,
    parts: BTreeMap<i32, Part>,
    /// Partitions that were taken away while their intake was paused.
    left_paused: BTreeSet<i32>,
    /// Batches taken from the index but not dispatched yet. Empty outside of `drain`.
    window: VecDeque<Vec<Entry>>,
    registry: Arc<Registry>,
    counters: Counters,
    board: RecoveryBoard,
    gauges_at: Instant,
    polled_at: Instant,
    longest_gap: Duration,
}

fn saturate(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

impl Dispatch {
    pub fn new(
        config: &Config,
        instance_id: &str,
        binding: Binding,
        sidecar_budget: usize,
        pending_cap: usize,
        vitals: Arc<Vitals>,
        board: RecoveryBoard,
        stop: Arc<AtomicBool>,
        registry: Arc<Registry>,
    ) -> Result<Self, Error> {
        let d = &config.dispatch;
        let admin = Rc::new(Admin::new(&settings(config, Client::Admin, instance_id), CLIENT_TIMEOUT)?);
        let seek = settings(config, Client::SeekConsumer, instance_id);
        let records = |outcome| registry.counter("cesium_dispatch_records", "Due entries by what became of them.", &[("outcome", outcome)]);
        let count = |name, help| registry.counter(name, help, &[]);
        Ok(Dispatch {
            tracker: config.route.tracker.clone(),
            binding,
            batch_max_entries: d.batch_max_entries,
            batch_max_bytes: d.batch_max_bytes,
            drain_slice: d.drain_max_slice,
            idle_cursor_ms: saturate(d.idle_cursor_interval),
            sidecar_budget,
            penalty_ms: (saturate(d.penalty_backoff), saturate(d.penalty_backoff_max)),
            on_unfetchable: d.on_unfetchable,
            max_pending: d.max_pending_per_partition,
            max_pending_total: pending_cap,
            consumer: Consumer::new(&settings(config, Client::TrackerConsumer, instance_id), true)?,
            txn: Txn::new(
                "dispatch",
                settings(config, Client::DispatchProducer, instance_id),
                topics(config),
                config.kafka.transaction_timeout,
                config.kafka.commit_retry,
                (crash::DISPATCH_AFTER_OFFSETS, crash::DISPATCH_AFTER_COMMIT),
                registry.clone(),
            ),
            fetcher: Fetcher::new(&config.route.source, &seek, admin.clone(), d.fetch_timeout, d.fetch_partition_floor, &registry)?,
            admin,
            relay: Relay::new(config, registry.clone()),
            pace: Pace::new("dispatch", vitals, &registry),
            throttle: Throttle::default(),
            stop,
            parts: BTreeMap::new(),
            left_paused: BTreeSet::new(),
            window: VecDeque::new(),
            counters: Counters {
                dispatched: records("dispatched"),
                expired: records("payload_expired"),
                dropped: records("dropped"),
                unrelayable: records("unrelayable"),
                lag: registry.histogram("cesium_dispatch_lag_seconds", "Actual minus scheduled dispatch time.", &[]),
                rebalances: rebalance_counters(&registry, "cesium_dispatch_rebalances"),
                invalid: count("cesium_tracker_invalid_records", "Tracker records that could not be decoded."),
                cancel: count("cesium_tracker_cancel_records", "Tracker records of the reserved cancel type."),
                unknown_reason: count("cesium_tracker_unknown_reason_records", "Completions with a reason this version does not know."),
                guard: count("cesium_cursor_guard_violations", "Cursors withheld because they broke an invariant."),
                anomalies: count("cesium_store_index_anomalies", "Unexpected duplicates in the tracker."),
                calendar_purges: count("cesium_store_heap_rebuilds", "Times the schedule was rebuilt to reclaim memory."),
                log_merges: count("cesium_store_log_sweeps", "Times the arrival log was compacted to reclaim memory."),
                over_budget: count("cesium_recovery_over_budget", "Recoveries refused because the backlog exceeds the memory budget."),
                penalized: registry.gauge("cesium_fetch_penalized_partitions", "Partitions waiting after a failed payload fetch.", &[]),
                oldest: registry.gauge("cesium_pending_oldest_deadline_seconds", "How long the most overdue entry has been due.", &[]),
                poll_gap: registry.gauge("cesium_dispatch_poll_gap_seconds", "Longest recent time between polls of the tracker.", &[]),
            },
            registry,
            board,
            gauges_at: Instant::now(),
            polled_at: Instant::now(),
            longest_gap: Duration::ZERO,
        })
    }

    /// Runs until told to stop. An error means that the process must exit.
    pub fn run(mut self) -> Result<(), String> {
        self.consumer.subscribe(&self.tracker).map_err(|e| format!("subscribing to {}: {e}", self.tracker))?;
        log::info!("dispatch loop started on {}", self.tracker);
        while !self.stopping() {
            self.pace.beat();
            let step = self.step();
            let result = match step {
                Ok(()) => Ok(()),
                Err(Failure::Fatal(detail)) => Err(detail),
                Err(failure) => {
                    self.pace.failed(&failure);
                    Ok(())
                }
            };
            if result.is_err() {
                self.txn.abort("fatal", false);
                return result;
            }
        }
        log::info!("dispatch loop stopped");
        Ok(())
    }

    fn stopping(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    fn step(&mut self) -> Result<(), Failure> {
        let timeout = self.poll_timeout();
        self.intake(timeout)?;
        let holding = self.pace.holding().is_some();
        if !holding {
            // Before the first cursor is read: a new producer settles what an old one left open.
            self.txn.ensure()?;
            self.resolve()?;
            self.drain()?;
            self.idle_cursors()?;
        }
        self.backpressure()?;
        self.fetcher.maintain();
        for part in self.parts.values_mut() {
            part.replica.index.maintain();
        }
        self.publish(false);
        Ok(())
    }

    fn poll_timeout(&mut self) -> Duration {
        if let Some(wait) = self.pace.holding() {
            return wait.min(POLL_MAX);
        }
        let mut wait = POLL_MAX;
        if self.parts.values().any(|p| p.replica.phase == Phase::Assigned) {
            wait = Duration::from_millis(10);
        }
        if !self.fetcher.is_idle() {
            wait = wait.min(Duration::from_millis(100));
        }
        let now = now_ms();
        let due = self.parts.values_mut().filter_map(|p| p.next_due(now)).min();
        match due {
            Some(at) => wait.min(Duration::from_millis(at.saturating_sub(now).max(0) as u64)),
            None => wait,
        }
    }

    /// Takes what the tracker topic has to offer, waiting up to `timeout` for the first record.
    fn intake(&mut self, timeout: Duration) -> Result<(), Failure> {
        self.longest_gap = self.longest_gap.max(self.polled_at.elapsed());
        let mut event = self.consumer.poll(timeout);
        let mut taken = 0;
        while let Some(e) = event {
            match e {
                Polled::Message(m) => {
                    self.apply(&m);
                    taken += 1;
                }
                Polled::End(p, offset) => {
                    if let Some(part) = self.parts.get_mut(&p.partition) {
                        part.parked = true;
                        if part.replica.phase != Phase::Assigned {
                            part.replica.advance(offset);
                            part.note_recovered(p.partition);
                        }
                    }
                }
                Polled::Rebalance(r) => self.rebalanced(&r)?,
                Polled::Error(_, e) => self.poll_error(&e)?,
            }
            if taken >= INTAKE_MAX {
                break;
            }
            event = self.consumer.poll(Duration::ZERO);
        }
        self.polled_at = Instant::now();
        if taken > 0 && self.parts.values().any(|p| matches!(p.replica.phase, Phase::Recovering { .. })) {
            self.check_budget()?;
        }
        Ok(())
    }

    fn apply(&mut self, m: &Msg) {
        let Some(part) = self.parts.get_mut(&m.partition()) else { return };
        part.parked = true;
        if part.replica.phase == Phase::Assigned || m.offset() < part.replica.position {
            return;
        }
        let headers = if m.value().is_none() { m.headers().ok().flatten() } else { None };
        let decoded = wire::decode(m.key(), m.value(), || {
            headers.and_then(|h| h.iter().filter(|(name, _)| *name == wire::REASON_HEADER).last().map(|(_, v)| v))
        });
        match &decoded {
            Decoded::Invalid(detail) => {
                self.counters.invalid.add(1);
                log::warn!("ignoring an invalid record at {}-{}@{}: {detail}", self.tracker, m.partition(), m.offset());
            }
            Decoded::Cancel => self.counters.cancel.add(1),
            Decoded::CompleteUnknownReason { reason, .. } => {
                self.counters.unknown_reason.add(1);
                self.throttle.log(0, format_args!("completion with the unknown reason \"{reason}\" at {}-{}@{}", self.tracker, m.partition(), m.offset()));
            }
            Decoded::Add { .. } | Decoded::Complete { .. } => {}
        }
        part.replica.apply(&decoded, m.offset());
        part.note_recovered(m.partition());
    }

    fn check_budget(&self) -> Result<(), Failure> {
        let resident: usize = self.parts.values().map(|p| p.replica.resident()).sum();
        if resident <= self.max_pending_total {
            return Ok(());
        }
        self.counters.over_budget.add(1);
        Err(Failure::fatal(format!(
            "the backlog being recovered exceeds {} pending entries, the most this instance may hold. Give it more \
             memory, raise dispatch.max-pending-total, or run more instances so that each owns fewer partitions",
            self.max_pending_total
        )))
    }

    fn poll_error(&mut self, e: &Error) -> Result<(), Failure> {
        if matches!(e.code, code::AUTO_OFFSET_RESET | code::OFFSET_OUT_OF_RANGE) {
            return Err(Failure::fatal(format!(
                "a tracker offset of {} no longer exists ({}). The topic was truncated or recreated. Skipping ahead \
                 would lose scheduled records silently, so this needs a decision (see docs/operations.md)",
                self.tracker, e.message
            )));
        }
        if is_fatal(e) {
            return Err(Failure::of("reading the tracker topic", e));
        }
        self.throttle.log(e.code, format_args!("reading the tracker topic: {e}"));
        Ok(())
    }

    fn rebalanced(&mut self, r: &Rebalance) -> Result<(), Failure> {
        let (event, list) = match r {
            Rebalance::Assigned(p) => (0, p),
            Rebalance::Revoked(p) => (1, p),
            Rebalance::Lost(p) => (2, p),
        };
        self.counters.rebalances[event].add(1);
        if list.is_empty() {
            return Ok(());
        }
        let numbers: Vec<i32> = list.iter().map(|p| p.partition).collect();
        log::info!("tracker partitions {}: {numbers:?}", ["assigned", "revoked", "lost"][event]);
        for p in numbers {
            self.forget(p);
            if event == 0 {
                self.parts.insert(p, Part { cursor_at: now_ms(), ..Part::default() });
                if self.left_paused.remove(&p) {
                    // The client remembers a pause from an earlier assignment.
                    self.consumer.resume(&self.tracker, &[p]).map_err(|e| Failure::of("resuming the tracker", &e))?;
                }
            } else {
                for (name, _) in PART_GAUGES {
                    self.registry.remove(name, &[("partition", &p.to_string())]);
                }
            }
        }
        self.publish(true);
        Ok(())
    }

    fn forget(&mut self, partition: i32) {
        for batch in &mut self.window {
            batch.retain(|e| e.partition != partition);
        }
        if let Some(mut part) = self.parts.remove(&partition) {
            self.counters.collect(&mut part);
            if part.paused {
                self.left_paused.insert(partition);
            }
        }
        self.relay.settled(|(p, _)| p == partition);
    }

    /// Finds where to start for newly assigned partitions and starts reading them.
    fn resolve(&mut self) -> Result<(), Failure> {
        let waiting = |p: &Part| p.replica.phase == Phase::Assigned && !p.parked;
        if self.parts.values().any(|p| waiting(p) && now_ms() - p.cursor_at > 5_000) {
            self.throttle.log(-1, format_args!("the broker has not yet told where some tracker partitions end"));
        }
        let new = self.parts.iter().filter(|(_, p)| p.replica.phase == Phase::Assigned && p.parked);
        let new: Vec<i32> = new.map(|(p, _)| *p).collect();
        if new.is_empty() {
            return Ok(());
        }
        let committed = match self.consumer.committed(&self.tracker, &new, RESOLVE_TIMEOUT) {
            Ok(c) => c,
            Err(e) if is_fatal(&e) => return Err(Failure::of("reading the committed cursors", &e)),
            Err(e) => {
                // Usually an instance that is just handing over still has a transaction open.
                self.throttle.log(e.code, format_args!("the committed cursors are not available yet: {e}"));
                return Ok(());
            }
        };
        let earliest = self.admin.offsets(&self.tracker, &new, Spec::Earliest, CLIENT_TIMEOUT);
        let earliest = earliest.map_err(|e| Failure::of("looking up the earliest tracker offsets", &e))?;
        // Taken after the cursors were read, so it covers everything those cursors build on.
        let end = self.admin.offsets(&self.tracker, &new, Spec::HighWatermark, CLIENT_TIMEOUT);
        let end = end.map_err(|e| Failure::of("looking up the end of the tracker", &e))?;
        let mut starts = Vec::new();
        for ((p, earliest), barrier) in new.iter().zip(earliest).zip(end) {
            let c = committed.iter().find(|o| o.partition == *p).filter(|o| o.offset >= 0);
            let cursor = match c {
                Some(o) => Cursor { offset: o.offset, metadata: o.metadata.clone() },
                None => {
                    log::warn!("tracker partition {p} has no committed cursor: replaying it from the beginning ({earliest})");
                    Cursor { offset: earliest, metadata: String::new() }
                }
            };
            if cursor.offset < earliest || cursor.offset > barrier {
                return Err(Failure::fatal(format!(
                    "the committed cursor {} of {}-{p} is outside the log, which spans {earliest} to {barrier}. The \
                     topic was truncated or recreated. Skipping ahead would lose scheduled records silently, so this \
                     needs a decision (see docs/operations.md)",
                    cursor.offset, self.tracker
                )));
            }
            starts.push((*p, cursor, barrier));
        }
        let to: Vec<Offset> = starts.iter().map(|(p, c, _)| Offset::new(*p, c.offset)).collect();
        let failed = self.consumer.seek(&self.tracker, &to, CLIENT_TIMEOUT).map_err(|e| Failure::of("seeking in the tracker", &e))?;
        starts.retain(|(p, ..)| !failed.iter().any(|(q, _)| p == q));
        for (p, cursor, barrier) in &starts {
            let part = self.parts.get_mut(p).expect("assigned");
            let at = cursor.offset;
            let recovered = part.replica.recover(cursor.clone(), *barrier, &self.binding);
            recovered.map_err(|e| Failure::fatal(format!("tracker partition {p}: {e}")))?;
            part.cursor_at = now_ms();
            part.replay_from = Some((Instant::now(), at));
            log::info!("tracker partition {p} recovering from {at} to {barrier}");
            part.note_recovered(*p);
        }
        self.check_budget()?;
        self.publish(true);
        Ok(())
    }

    fn drain(&mut self) -> Result<(), Failure> {
        let result = self.drain_window();
        let left: Vec<Entry> = self.window.drain(..).flatten().collect();
        self.restore(&left);
        result
    }

    fn drain_window(&mut self) -> Result<(), Failure> {
        let started = Instant::now();
        while !self.stopping() && started.elapsed() < self.drain_slice {
            if self.window.is_empty() {
                self.fill_window();
            }
            let Some(batch) = self.window.pop_front() else { break };
            let now = now_ms();
            let resting = |e: &Entry| self.parts.get(&e.partition).expect("owned").penalty_until > now;
            let (resting, batch): (Vec<_>, Vec<_>) = batch.into_iter().partition(resting);
            self.restore(&resting);
            if batch.is_empty() {
                continue;
            }
            if !self.dispatch(batch)? {
                break;
            }
            self.pace.beat();
            self.intake(Duration::ZERO)?;
        }
        Ok(())
    }

    /// Takes the next batch, or several at once while there is a backlog. Those share the entries
    /// by source offset, so that one pass over the source serves them all. Otherwise each batch of
    /// a backlog with scattered offsets would read most of the source again.
    fn fill_window(&mut self) {
        let careful = self.relay.careful();
        let size = if careful { self.batch_max_entries.min(100) } else { self.batch_max_entries };
        let mut due = self.take_due(if careful { size } else { size.saturating_mul(WINDOW_BATCHES) });
        let batches = due.len().div_ceil(size.max(1));
        if batches <= 1 {
            self.window.extend((!due.is_empty()).then_some(due));
            return;
        }
        due.sort_unstable_by_key(|e| (e.partition, e.row.source_offset));
        self.window.resize_with(batches, Vec::new);
        let mut counts: BTreeMap<i32, usize> = BTreeMap::new();
        for e in &due {
            *counts.entry(e.partition).or_default() += 1;
        }
        let mut place = (i32::MIN, 0);
        for e in due {
            place = if place.0 == e.partition { (place.0, place.1 + 1) } else { (e.partition, 0) };
            self.window[place.1 * batches / counts[&e.partition]].push(e);
        }
    }

    /// Takes due entries across all partitions, soonest first.
    fn take_due(&mut self, max: usize) -> Vec<Entry> {
        let now = now_ms();
        let mut batch = Vec::new();
        while batch.len() < max {
            let (mut best, mut second) = (None, i64::MAX);
            for (p, part) in &mut self.parts {
                let Some(at) = part.next_due(now).filter(|at| *at <= now) else { continue };
                match best {
                    Some((b, _)) if at >= b => second = second.min(at),
                    _ => {
                        second = best.map_or(second, |(b, _)| b);
                        best = Some((at, *p));
                    }
                }
            }
            let Some((at, partition)) = best else { break };
            let part = self.parts.get_mut(&partition).expect("listed");
            let room = max - batch.len();
            let taken = part.replica.index.drain(now, second.max(at), room, |id, row| batch.push(Entry { partition, id, row }));
            if taken == 0 {
                break;
            }
        }
        batch
    }

    /// Relays one batch. Returns false if there is no point in continuing right away.
    fn dispatch(&mut self, batch: Vec<Entry>) -> Result<bool, Failure> {
        let now = now_ms();
        let wants: Vec<Want> = batch.iter().map(|e| Want { partition: e.partition, offset: e.row.source_offset }).collect();
        let fetched = match self.fetcher.fetch(&wants, self.batch_max_bytes, &self.stop) {
            Ok(f) => f,
            Err(failure) => {
                self.restore(&batch);
                self.hold_back(&batch, now);
                return Err(failure);
            }
        };
        let gone = |f: &Fetched| matches!(f, Fetched::Gone);
        if self.on_unfetchable == LossPolicy::Fail
            && let Some((e, _)) = batch.iter().zip(&fetched).find(|(_, f)| gone(f)) {
                let (p, o) = (e.partition, e.row.source_offset);
                self.restore(&batch);
                return Err(Failure::fatal(format!(
                    "dispatch.on-unfetchable-payload=FAIL: the payload of source partition {p} offset {o} no longer exists"
                )));
            }
        let settles = |f: &Fetched| matches!(f, Fetched::Found(_) | Fetched::Gone);
        let transient: BTreeSet<i32> =
            batch.iter().zip(&fetched).filter(|(_, f)| matches!(f, Fetched::Transient)).map(|(e, _)| e.partition).collect();
        let touched: BTreeSet<i32> = batch.iter().zip(&fetched).filter(|(_, f)| settles(f)).map(|(e, _)| e.partition).collect();
        if touched.is_empty() {
            self.restore(&batch);
            self.penalize(&transient, now);
            return Ok(false);
        }
        let result = self.transact(&batch, &fetched, &touched, now);
        let (cursors, outcomes) = match result {
            Ok(done) => done,
            Err(failure) => return self.dispatch_failed(failure, &batch, now).map(|()| false),
        };
        for (e, f) in batch.iter().zip(&fetched) {
            let index = &mut self.parts.get_mut(&e.partition).expect("owned").replica.index;
            if settles(f) { index.finalize(e.id) } else { index.restore(e.id) }
        }
        for (p, cursor) in cursors {
            let part = self.parts.get_mut(&p).expect("owned");
            part.replica.safe = cursor;
            part.cursor_at = now_ms();
            if !transient.contains(&p) {
                part.penalty_streak = 0;
                part.penalty_until = 0;
            }
        }
        self.penalize(&transient, now);
        self.relay.settled(|at| batch.iter().zip(&fetched).any(|(e, f)| settles(f) && (e.partition, e.row.source_offset) == at));
        self.count(&batch, &outcomes, now);
        self.relay.committed();
        self.pace.succeeded();
        Ok(true)
    }

    fn transact(
        &mut self,
        batch: &[Entry],
        fetched: &[Fetched],
        touched: &BTreeSet<i32>,
        now: i64,
    ) -> Result<(BTreeMap<i32, Cursor>, Vec<Option<CompletionReason>>), Failure> {
        crash::point(crash::DISPATCH_BEFORE_BEGIN);
        self.relay.begin();
        self.txn.begin()?;
        let mut outcomes = vec![None; batch.len()];
        for (i, (e, f)) in batch.iter().zip(fetched).enumerate() {
            let at = (e.partition, e.row.source_offset);
            let done = match f {
                Fetched::Found(payload) => {
                    let source = Source {
                        partition: at.0,
                        offset: at.1,
                        timestamp: payload.timestamp,
                        key: payload.key(),
                        value: payload.value(),
                        headers: payload.headers.as_ref().map(Headers::view),
                    };
                    match self.relay.relay(&self.txn, source, now, Some((e.row.dispatch_at_ms, e.row.clamped)), i)? {
                        Outcome::Relayed => CompletionReason::Dispatched,
                        Outcome::Dlq | Outcome::Dropped => CompletionReason::Rejected,
                    }
                }
                Fetched::Gone if self.on_unfetchable == LossPolicy::Dlq => {
                    self.relay.loss_notice(&self.txn, at, e.row.dispatch_at_ms, now)?;
                    CompletionReason::PayloadMissingDlq
                }
                Fetched::Gone => CompletionReason::Dropped,
                Fetched::Transient | Fetched::CarryOver => continue,
            };
            let mut headers = Headers::new(1);
            headers.add("cesium-completion-reason", done.name().as_bytes());
            let tombstone = Outgoing {
                partition: Some(e.partition),
                key: Some(&wire::encode_key(e.row.source_offset)),
                value: None,
                timestamp: None,
                headers: Some(headers),
            };
            if !self.txn.send(Target::Tracker, tombstone, NO_INDEX)? {
                return Err(Failure::fatal("the producer's max.request.size is too small for a tracker record"));
            }
            self.parts.get_mut(&e.partition).expect("owned").replica.index.set_settling(e.id, true);
            outcomes[i] = Some(done);
        }
        let cursors: BTreeMap<i32, Cursor> = touched.iter().map(|p| (*p, self.cursor(*p))).collect();
        self.commit_cursors(&cursors)?;
        Ok((cursors, outcomes))
    }

    fn commit_cursors(&mut self, cursors: &BTreeMap<i32, Cursor>) -> Result<(), Failure> {
        let offset = |(p, c): (&i32, &Cursor)| Offset { partition: *p, offset: c.offset, metadata: c.metadata.clone() };
        let offsets: Vec<Offset> = cursors.iter().map(offset).collect();
        self.txn.commit(&self.tracker, &offsets, self.consumer.group_metadata())
    }

    fn cursor(&mut self, partition: i32) -> Cursor {
        let replica = &mut self.parts.get_mut(&partition).expect("owned").replica;
        replica.cursor(&self.binding, self.sidecar_budget).unwrap_or_else(|e| {
            self.counters.guard.add(1);
            log::error!("tracker partition {partition}: {e}; committing the previous cursor again");
            replica.safe.clone()
        })
    }

    /// Puts the store back in step with what was, or may have been, committed.
    fn dispatch_failed(&mut self, failure: Failure, batch: &[Entry], now: i64) -> Result<(), Failure> {
        match failure {
            Failure::Fatal(_) => {
                self.txn.abort("fatal", false);
                Err(failure)
            }
            Failure::InDoubt { ref cause, .. } => {
                self.txn.in_doubt(cause);
                // Restoring the batch could dispatch it twice. The tracker knows what happened, so
                // these partitions are recovered from it.
                let affected: BTreeSet<i32> = batch.iter().map(|e| e.partition).collect();
                for p in affected {
                    self.forget(p);
                    self.parts.insert(p, Part::default());
                }
                Err(failure)
            }
            Failure::Rejected(hits) => {
                self.txn.abort("unrelayable", true);
                self.restore(batch);
                let hits: Vec<_> = hits
                    .iter()
                    .map(|Rejected { index, detail }| ((batch[*index].partition, batch[*index].row.source_offset), detail.clone()))
                    .collect();
                self.relay.refused(&hits)
            }
            Failure::Retry { ref cause, .. } => {
                self.txn.abort(cause, false);
                self.restore(batch);
                self.hold_back(batch, now);
                Err(failure)
            }
        }
    }

    fn restore(&mut self, batch: &[Entry]) {
        for e in batch {
            self.parts.get_mut(&e.partition).expect("owned").replica.index.restore(e.id);
        }
    }

    /// After a failure of everything at once: give all of the batch's partitions a short rest.
    fn hold_back(&mut self, batch: &[Entry], now: i64) {
        let until = now + self.pace.next_backoff_ms();
        for e in batch {
            let part = self.parts.get_mut(&e.partition).expect("owned");
            part.penalty_until = part.penalty_until.max(until);
        }
    }

    /// Partitions whose payloads did not arrive wait longer each time. The others go on.
    fn penalize(&mut self, partitions: &BTreeSet<i32>, now: i64) {
        for p in partitions {
            let part = self.parts.get_mut(p).expect("owned");
            part.penalty_streak += 1;
            part.penalty_until = now + backoff_ms(self.penalty_ms.0, self.penalty_ms.1, part.penalty_streak);
        }
    }

    fn count(&self, batch: &[Entry], outcomes: &[Option<CompletionReason>], now: i64) {
        let of = |r| outcomes.iter().filter(|o| **o == Some(r)).count() as u64;
        self.counters.dispatched.add(of(CompletionReason::Dispatched));
        self.counters.expired.add(of(CompletionReason::PayloadMissingDlq));
        self.counters.dropped.add(of(CompletionReason::Dropped));
        self.counters.unrelayable.add(of(CompletionReason::Rejected));
        self.relay.count_dlq(reason::PAYLOAD_EXPIRED, of(CompletionReason::PayloadMissingDlq));
        for (e, o) in batch.iter().zip(outcomes) {
            if *o == Some(CompletionReason::Dispatched) {
                self.counters.lag.record_ms((now - e.row.dispatch_at_ms).max(0) as u64);
            }
        }
    }

    /// Moves the cursors of quiet partitions forward, so that a restart replays little.
    fn idle_cursors(&mut self) -> Result<(), Failure> {
        let now = now_ms();
        let idle = |p: &Part| p.replica.phase == Phase::Active && now - p.cursor_at >= self.idle_cursor_ms;
        let idle: Vec<i32> = self.parts.iter().filter(|(_, p)| idle(p)).map(|(p, _)| *p).collect();
        let mut cursors = BTreeMap::new();
        for p in idle {
            let cursor = self.cursor(p);
            let part = self.parts.get_mut(&p).expect("owned");
            part.cursor_at = now;
            if cursor.offset > part.replica.safe.offset {
                cursors.insert(p, cursor);
            }
        }
        if cursors.is_empty() {
            return Ok(());
        }
        let result = self.txn.begin().and_then(|()| self.commit_cursors(&cursors));
        match result {
            Ok(()) => {
                for (p, cursor) in cursors {
                    self.parts.get_mut(&p).expect("owned").replica.safe = cursor;
                }
                Ok(())
            }
            Err(Failure::InDoubt { cause, detail }) => {
                // Either cursor is correct, so nothing has to be recovered.
                self.txn.in_doubt(&cause);
                Err(Failure::InDoubt { cause, detail })
            }
            Err(failure) => {
                let cause = if let Failure::Retry { cause, .. } = &failure { cause.as_str() } else { "fatal" };
                self.txn.abort(cause, false);
                Err(failure)
            }
        }
    }

    /// Stops reading the tracker while more is pending than fits. The backlog waits in Kafka.
    fn backpressure(&mut self) -> Result<(), Failure> {
        let total: usize = self.parts.values().map(|p| p.replica.index.pending()).sum();
        let (mut pause, mut resume) = (Vec::new(), Vec::new());
        for (p, part) in &mut self.parts {
            let pending = part.replica.index.pending();
            let full = pending > self.max_pending || total > self.max_pending_total;
            let roomy = pending <= (self.max_pending / 2).max(1) && total <= self.max_pending_total / 2;
            if part.replica.phase == Phase::Active && !part.paused && full {
                log::info!("pausing tracker partition {p}: {pending} entries pending there, {total} in total");
                part.paused = true;
                pause.push(*p);
            } else if part.paused && roomy {
                log::info!("resuming tracker partition {p}");
                part.paused = false;
                resume.push(*p);
            }
        }
        self.consumer.pause(&self.tracker, &pause).map_err(|e| Failure::of("pausing the tracker", &e))?;
        self.consumer.resume(&self.tracker, &resume).map_err(|e| Failure::of("resuming the tracker", &e))
    }

    fn publish(&mut self, now: bool) {
        if !now && self.gauges_at.elapsed() < GAUGE_INTERVAL {
            return;
        }
        self.gauges_at = Instant::now();
        let clock = now_ms();
        let mut oldest = i64::MAX;
        let mut board = Vec::with_capacity(self.parts.len());
        for (p, part) in &mut self.parts {
            self.counters.collect(part);
            let registry = &self.registry;
            let g = part.gauges.get_or_insert_with(|| {
                let label = p.to_string();
                let [a, b, c, d, e, f] = PART_GAUGES.map(|(name, help)| registry.gauge(name, help, &[("partition", &label)]));
                PartGauges { pending: a, pinned: b, sidecar: c, state: d, remaining: e, paused: f }
            });
            let r = &mut part.replica;
            let (state, number) = match r.phase {
                Phase::Assigned => ("ASSIGNED", 0.0),
                Phase::Recovering { .. } => ("RECOVERING", 1.0),
                Phase::Active => ("ACTIVE", 2.0),
            };
            g.pending.set(r.index.pending() as f64);
            g.pinned.set(r.pinned as f64);
            g.sidecar.set(r.safe.metadata.len() as f64);
            g.state.set(number);
            g.remaining.set(r.remaining() as f64);
            g.paused.set(f64::from(u8::from(part.paused)));
            if r.phase == Phase::Active {
                oldest = oldest.min(r.index.next_deadline(clock).unwrap_or(i64::MAX));
            }
            let eta_ms = part.replay_from.filter(|_| r.remaining() > 0).and_then(|(at, from)| {
                let read = r.position - from;
                (read > 0).then(|| (at.elapsed().as_millis() as f64 * r.remaining() as f64 / read as f64) as i64)
            });
            board.push(Recovery { partition: *p, state, remaining: r.remaining(), eta_ms });
        }
        *self.board.lock().unwrap_or_else(PoisonError::into_inner) = board;
        self.counters.oldest.set(clock.saturating_sub(oldest).max(0) as f64 / 1000.0);
        self.counters.penalized.set(self.parts.values().filter(|p| p.penalty_streak > 0).count() as f64);
        self.counters.poll_gap.set(self.longest_gap.as_secs_f64());
        self.longest_gap = Duration::ZERO;
    }
}

impl Counters {
    /// Adds what a partition's index counted since the last time.
    fn collect(&self, part: &mut Part) {
        let (new, old) = (part.replica.index.counters, part.reported);
        self.anomalies.add(new.anomalies.saturating_sub(old.anomalies));
        self.calendar_purges.add(new.calendar_purges.saturating_sub(old.calendar_purges));
        self.log_merges.add(new.log_merges.saturating_sub(old.log_merges));
        part.reported = new;
    }
}

impl Part {
    /// When this partition next has something to dispatch, if it may dispatch at all.
    fn next_due(&mut self, now: i64) -> Option<i64> {
        if self.replica.phase != Phase::Active {
            return None;
        }
        self.replica.index.next_deadline(now).map(|at| at.max(self.penalty_until))
    }

    fn note_recovered(&mut self, partition: i32) {
        if self.replica.phase == Phase::Active
            && let Some((started, from)) = self.replay_from.take() {
                let r = &self.replica;
                log::info!(
                    "tracker partition {partition} active: {} pending, replayed {} offsets in {} ms",
                    r.index.pending(),
                    r.position - from,
                    started.elapsed().as_millis()
                );
            }
    }
}
