//! The ingest loop: source topic in, destination, tracker and DLQ out, in one transaction per
//! batch together with the source offsets.

use crate::config::{Config, LossPolicy};
use crate::crash;
use crate::headers::{self, ControlHeaders, Decision, Parsed, Policy};
use crate::identity::Identity;
use crate::kafka::props::{Client, settings};
use crate::kafka::{Admin, Consumer, Error, Msg, Offset, Polled, Rebalance, code};
use crate::logging::Throttle;
use crate::metrics::{Counter, Registry};
use crate::pace::{POLL_MAX, Pace, Vitals};
use crate::relay::{Outcome, Relay, Source};
use crate::tracker::wire;
use crate::txn::{Failure, NO_INDEX, Outgoing, Rejected, Target, Topics, Txn, is_fatal};
use crate::util::now_ms;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const CLIENT_TIMEOUT: Duration = Duration::from_secs(5);
/// A batch also ends here, so that a transaction stays short and its buffers small.
const BATCH_MAX_BYTES: usize = 32 << 20;
const BATCH_MAX_TIME: Duration = Duration::from_millis(1_000);

/// The offsets of one partition that are part of the open transaction.
#[derive(Clone, Copy)]
struct Span {
    first: i64,
    next: i64,
}

#[derive(Default)]
struct Tally {
    immediate: u64,
    scheduled: u64,
    clamped: u64,
    dlq: u64,
    dropped: u64,
    header_errors: [u64; 3],
}

struct Counters {
    immediate: Arc<Counter>,
    scheduled: Arc<Counter>,
    clamped: Arc<Counter>,
    dlq: Arc<Counter>,
    dropped: Arc<Counter>,
    header_errors: [Arc<Counter>; 3],
    rebalances: [Arc<Counter>; 3],
}

const MALFORMED: usize = 0;
const OVER_MAX: usize = 1;
const CONFLICT: usize = 2;

pub fn rebalance_counters(registry: &Registry, name: &'static str) -> [Arc<Counter>; 3] {
    ["assigned", "revoked", "lost"].map(|e| registry.counter(name, "Consumer group rebalances.", &[("event", e)]))
}

pub fn topics(config: &Config) -> Topics {
    let r = &config.route;
    Topics { destination: r.destination.clone(), dlq: r.dlq.clone(), tracker: r.tracker.clone() }
}

enum BatchEnd {
    /// Nothing arrived.
    Idle,
    Committed,
}

pub struct Ingest {
    source: String,
    tracker: String,
    identity: Identity,
    offset_metadata: String,
    policy: Policy,
    max_records: usize,
    consumer: Consumer,
    admin: Admin,
    txn: Txn,
    relay: Relay,
    pace: Pace,
    throttle: Throttle,
    stop: Arc<AtomicBool>,
    assigned: BTreeSet<i32>,
    /// Partitions that must be moved before anything more is read from them.
    rewinds: BTreeMap<i32, i64>,
    /// After an unknown commit outcome: where the batch began. The committed offsets decide.
    in_doubt: Option<BTreeMap<i32, Span>>,
    paused: bool,
    batch: BTreeMap<i32, Span>,
    index: Vec<(i32, i64)>,
    tracker_partitions: i32,
    counters: Counters,
}

impl Ingest {
    pub fn new(config: &Config, instance_id: &str, identity: Identity, tracker_partitions: i32, vitals: Arc<Vitals>, stop: Arc<AtomicBool>, registry: Arc<Registry>) -> Result<Self, Error> {
        let consumer_settings = settings(config, Client::IngestConsumer, instance_id);
        let records = |outcome| registry.counter("cesium_ingest_records", "Source records by what became of them.", &[("outcome", outcome)]);
        let errors = |kind| registry.counter("cesium_header_errors", "Source records with unusable delay headers.", &[("type", kind)]);
        Ok(Ingest {
            source: config.route.source.clone(),
            tracker: config.route.tracker.clone(),
            offset_metadata: identity.encode(),
            identity,
            policy: Policy {
                delay_max_ms: config.delay.max.as_millis() as i64,
                on_malformed: config.delay.on_malformed_header,
                on_over_max: config.delay.on_over_max,
            },
            max_records: consumer_settings.max_poll_records,
            consumer: Consumer::new(&consumer_settings, false)?,
            admin: Admin::new(&settings(config, Client::Admin, instance_id), CLIENT_TIMEOUT)?,
            txn: Txn::new(
                "ingest",
                settings(config, Client::IngestProducer, instance_id),
                topics(config),
                config.kafka.transaction_timeout,
                config.kafka.commit_retry,
                (crash::INGEST_AFTER_OFFSETS, crash::INGEST_AFTER_COMMIT),
                registry.clone(),
            ),
            relay: Relay::new(config, registry.clone()),
            pace: Pace::new("ingest", vitals, &registry),
            throttle: Throttle::default(),
            stop,
            assigned: BTreeSet::new(),
            rewinds: BTreeMap::new(),
            in_doubt: None,
            paused: false,
            batch: BTreeMap::new(),
            index: Vec::new(),
            tracker_partitions,
            counters: Counters {
                immediate: records("relayed_immediate"),
                scheduled: records("scheduled"),
                clamped: records("clamped"),
                dlq: records("dlq"),
                dropped: records("unrelayable_dropped"),
                header_errors: [errors("malformed"), errors("over_max"), errors("conflict")],
                rebalances: rebalance_counters(&registry, "cesium_ingest_rebalances"),
            },
        })
    }

    /// Runs until told to stop. An error means that the process must exit.
    pub fn run(mut self) -> Result<(), String> {
        self.pace.beat();
        let mut subscribed = false;
        while !self.stop.load(Ordering::Relaxed) {
            self.pace.beat();
            let step = if subscribed { self.step() } else { self.txn.ensure().map(|()| true) };
            match step {
                Ok(_) if !subscribed => {
                    self.consumer.subscribe(&self.source).map_err(|e| format!("subscribing to {}: {e}", self.source))?;
                    subscribed = true;
                    log::info!("ingest loop started on {}", self.source);
                }
                Ok(true) => self.pace.succeeded(),
                Ok(false) => {}
                Err(failure) => self.fail(failure)?,
            }
            if !subscribed {
                while self.pace.holding().is_some() && !self.stop.load(Ordering::Relaxed) {
                    self.pace.beat();
                    std::thread::sleep(self.pace.holding().unwrap_or_default().min(POLL_MAX));
                }
            }
        }
        log::info!("ingest loop stopped");
        Ok(())
    }

    /// One round. Returns true if a batch was committed.
    fn step(&mut self) -> Result<bool, Failure> {
        if let Some(wait) = self.pace.holding() {
            self.hold(wait)?;
            return Ok(false);
        }
        if self.in_doubt.is_some() {
            self.resolve_in_doubt()?;
        }
        if !self.rewinds.is_empty() {
            self.rewind()?;
        }
        if self.paused {
            let all: Vec<i32> = self.assigned.iter().copied().collect();
            self.consumer.resume(&self.source, &all).map_err(|e| Failure::of("resuming", &e))?;
            self.paused = false;
        }
        match self.fill_and_commit()? {
            BatchEnd::Idle => Ok(false),
            BatchEnd::Committed => Ok(true),
        }
    }

    /// Stays in the group without taking records while backing off.
    fn hold(&mut self, wait: Duration) -> Result<(), Failure> {
        if !self.paused {
            let all: Vec<i32> = self.assigned.iter().copied().collect();
            self.consumer.pause(&self.source, &all).map_err(|e| Failure::of("pausing", &e))?;
            self.paused = true;
        }
        match self.consumer.poll(wait.min(POLL_MAX)) {
            Some(Polled::Message(m)) => {
                // Handed out before the pause took hold, or just assigned.
                self.rewinds.entry(m.partition()).and_modify(|o| *o = m.offset().min(*o)).or_insert(m.offset());
            }
            Some(Polled::Rebalance(r)) => {
                if let Rebalance::Assigned(added) = &r {
                    let added: Vec<i32> = added.iter().map(|p| p.partition).collect();
                    self.consumer.pause(&self.source, &added).map_err(|e| Failure::of("pausing", &e))?;
                }
                self.rebalanced(&r);
            }
            Some(Polled::Error(_, e)) => self.poll_error(&e)?,
            Some(Polled::End(..)) | None => {}
        }
        Ok(())
    }

    fn fill_and_commit(&mut self) -> Result<BatchEnd, Failure> {
        self.batch.clear();
        self.index.clear();
        let max = if self.relay.careful() { 100 } else { self.max_records };
        let mut tally = Tally::default();
        let mut bytes = 0;
        let mut started = Instant::now();
        let mut wait = POLL_MAX;
        while self.index.len() < max && bytes < BATCH_MAX_BYTES && (self.index.is_empty() || started.elapsed() < BATCH_MAX_TIME) {
            match self.consumer.poll(wait) {
                None => break,
                Some(Polled::Message(m)) => {
                    if self.index.is_empty() {
                        started = Instant::now();
                        wait = Duration::ZERO;
                        crash::point(crash::INGEST_BEFORE_BEGIN);
                        // Noted first: a failure to begin must rewind this record too.
                        self.note(&m);
                        self.relay.begin();
                        self.txn.begin()?;
                    } else {
                        self.note(&m);
                    }
                    bytes += m.key().map_or(0, <[u8]>::len) + m.value().map_or(0, <[u8]>::len);
                    self.process(&m, &mut tally)?;
                }
                Some(Polled::Rebalance(r)) => {
                    self.rebalanced(&r);
                    let gone = match &r {
                        Rebalance::Assigned(p) => {
                            // A pause from an earlier assignment may still be in force.
                            let added: Vec<i32> = p.iter().map(|p| p.partition).collect();
                            self.consumer.resume(&self.source, &added).map_err(|e| Failure::of("resuming", &e))?;
                            &[][..]
                        }
                        Rebalance::Revoked(p) | Rebalance::Lost(p) => p,
                    };
                    if gone.iter().any(|p| self.batch.contains_key(&p.partition)) {
                        // Another instance reads these from the committed offsets.
                        let detail = "a partition was revoked while its batch was open".into();
                        return Err(Failure::Retry { cause: "revoked".into(), detail });
                    }
                }
                Some(Polled::Error(_, e)) => self.poll_error(&e)?,
                Some(Polled::End(..)) => {}
            }
        }
        if self.index.is_empty() {
            return Ok(BatchEnd::Idle);
        }
        crash::point(crash::INGEST_AFTER_SENDS);
        let offsets: Vec<Offset> = self
            .batch
            .iter()
            .map(|(p, s)| Offset { partition: *p, offset: s.next, metadata: self.offset_metadata.clone() })
            .collect();
        self.txn.commit(&self.source, &offsets, self.consumer.group_metadata())?;
        self.count(&tally);
        self.relay.committed();
        let batch = &self.batch;
        self.relay.settled(|(p, o)| batch.get(&p).is_some_and(|s| o < s.next));
        Ok(BatchEnd::Committed)
    }

    fn note(&mut self, m: &Msg) {
        let (first, next) = (m.offset(), m.offset() + 1);
        self.batch.entry(m.partition()).and_modify(|s| s.next = next).or_insert(Span { first, next });
        self.index.push((m.partition(), m.offset()));
    }

    fn process(&mut self, m: &Msg, tally: &mut Tally) -> Result<(), Failure> {
        let index = self.index.len() - 1;
        let now = now_ms();
        let (headers, unreadable) = match m.headers() {
            Ok(h) => (h, None),
            Err(e) => (None, Some(e)),
        };
        let source = Source {
            partition: m.partition(),
            offset: m.offset(),
            timestamp: m.timestamp(),
            key: m.key(),
            value: m.value(),
            headers,
        };
        let mut control = ControlHeaders::default();
        for (name, value) in headers.into_iter().flat_map(|h| h.iter()) {
            if name == headers::DELAY_MS {
                control.delay_ms = Some(value);
                control.delay_ms_count += 1;
            } else if name == headers::DELIVER_AT {
                control.deliver_at = Some(value);
                control.deliver_at_count += 1;
            }
        }
        let parsed = match unreadable {
            // Relaying at once could be hours too early.
            Some(e) => Parsed::Malformed(format!("the record's headers cannot be parsed: {e}")),
            None => headers::parse(&control, source.timestamp, now, self.policy.delay_max_ms),
        };
        // An unrelayable record goes to the DLQ now, not after its delay has passed.
        let known = self.relay.route((source.partition, source.offset)).is_some_and(|r| *r != crate::relay::Route::Suspect);
        tally.header_errors[MALFORMED] += u64::from(matches!(parsed, Parsed::Malformed(_)));
        tally.header_errors[OVER_MAX] += u64::from(matches!(parsed, Parsed::OverMax(_)));
        tally.header_errors[CONFLICT] += u64::from(control.conflicted());
        let decision = if known { Decision::RelayNow } else { self.policy.decide(parsed, now) };
        match decision {
            Decision::RelayNow => self.tally_relay(self.relay.relay(&self.txn, source, now, None, index)?, tally),
            Decision::Schedule { at, clamped } => {
                self.require_tracker_partition(source.partition)?;
                let sent = self.txn.send(
                    Target::Tracker,
                    Outgoing {
                        partition: Some(source.partition),
                        key: Some(&wire::encode_key(source.offset)),
                        value: Some(&wire::encode_add(at, clamped)),
                        timestamp: None,
                        headers: None,
                    },
                    NO_INDEX,
                )?;
                if !sent {
                    return Err(Failure::fatal("the producer's max.request.size is too small for a tracker record"));
                }
                tally.scheduled += u64::from(!clamped);
                tally.clamped += u64::from(clamped);
            }
            Decision::Dlq { reason, detail } => self.tally_relay(self.relay.dlq(&self.txn, source, reason, &detail, now, index)?, tally),
            Decision::Fail(detail) => {
                self.txn.abort("policy_fail", false);
                return Err(Failure::fatal(format!(
                    "a delay.on-* policy of FAIL stopped at {}-{}@{}: {detail}",
                    self.source, source.partition, source.offset
                )));
            }
        }
        Ok(())
    }

    fn tally_relay(&self, outcome: Outcome, tally: &mut Tally) {
        match outcome {
            Outcome::Relayed => tally.immediate += 1,
            Outcome::Dlq => tally.dlq += 1,
            Outcome::Dropped => tally.dropped += 1,
        }
    }

    fn count(&self, t: &Tally) {
        let c = &self.counters;
        c.immediate.add(t.immediate);
        c.scheduled.add(t.scheduled);
        c.clamped.add(t.clamped);
        c.dlq.add(t.dlq);
        c.dropped.add(t.dropped);
        for (counter, n) in c.header_errors.iter().zip(t.header_errors) {
            counter.add(n);
        }
    }

    /// An entry must be on the tracker partition with the same number as its source partition.
    fn require_tracker_partition(&mut self, partition: i32) -> Result<(), Failure> {
        if partition < self.tracker_partitions {
            return Ok(());
        }
        let facts = self.admin.describe_topic(&self.tracker).map_err(|e| Failure::of("describing the tracker topic", &e))?;
        self.tracker_partitions = facts.map_or(0, |f| f.partitions);
        if partition < self.tracker_partitions {
            return Ok(());
        }
        Err(Failure::fatal(format!(
            "source partition {partition} has no tracker partition: {} has {} partition(s). The source topic grew. \
             Grow the tracker topic to the same count, then restart; next time grow the tracker first",
            self.tracker, self.tracker_partitions
        )))
    }

    fn poll_error(&mut self, e: &Error) -> Result<(), Failure> {
        if e.code == code::AUTO_OFFSET_RESET {
            return Err(Failure::fatal(format!(
                "no usable committed offset for an assigned partition of {} ({}). Either this is a first run or a new \
                 partition, or the offsets expired during an outage longer than the broker's offsets.retention.minutes, \
                 or the records were deleted before they were read. Choosing where to start could lose or repeat \
                 records, so set the offsets of the consumer group explicitly (see docs/operations.md)",
                self.source, e.message
            )));
        }
        if is_fatal(e) {
            return Err(Failure::of("reading the source topic", e));
        }
        self.throttle.log(e.code, format_args!("reading the source topic: {e}"));
        Ok(())
    }

    fn rebalanced(&mut self, r: &Rebalance) {
        let numbers = |p: &[crate::kafka::Partition]| p.iter().map(|p| p.partition).collect::<Vec<_>>();
        match r {
            Rebalance::Assigned(p) => {
                self.counters.rebalances[0].add(1);
                if !p.is_empty() {
                    log::info!("source partitions assigned: {:?}", numbers(p));
                }
                self.assigned.extend(numbers(p));
            }
            Rebalance::Revoked(p) | Rebalance::Lost(p) => {
                let lost = matches!(r, Rebalance::Lost(_));
                self.counters.rebalances[if lost { 2 } else { 1 }].add(1);
                if !p.is_empty() {
                    log::info!("source partitions {}: {:?}", if lost { "lost" } else { "revoked" }, numbers(p));
                }
                for p in numbers(p) {
                    self.assigned.remove(&p);
                    self.rewinds.remove(&p);
                    self.relay.settled(|(q, _)| p == q);
                }
            }
        }
    }

    /// Deals with a failed round. An error means that the process must exit.
    fn fail(&mut self, failure: Failure) -> Result<(), String> {
        match &failure {
            Failure::Fatal(detail) => {
                self.txn.abort("fatal", false);
                return Err(detail.clone());
            }
            Failure::InDoubt { cause, .. } => {
                self.txn.in_doubt(cause);
                self.in_doubt = Some(std::mem::take(&mut self.batch));
                self.pace.failed(&failure);
            }
            Failure::Rejected(hits) => {
                self.txn.abort("unrelayable", true);
                self.rewind_batch();
                let hits: Vec<_> = hits.iter().map(|Rejected { index, detail }| (self.index[*index], detail.clone())).collect();
                if let Err(e) = self.relay.refused(&hits) {
                    return Err(e.to_string());
                }
            }
            Failure::Retry { cause, .. } => {
                self.txn.abort(cause, false);
                self.rewind_batch();
                self.pace.failed(&failure);
            }
        }
        Ok(())
    }

    fn rewind_batch(&mut self) {
        for (p, span) in std::mem::take(&mut self.batch) {
            if self.assigned.contains(&p) {
                self.rewinds.entry(p).and_modify(|o| *o = span.first.min(*o)).or_insert(span.first);
            }
        }
    }

    fn rewind(&mut self) -> Result<(), Failure> {
        let to: Vec<Offset> = self.rewinds.iter().map(|(p, o)| Offset::new(*p, *o)).collect();
        let failed = self.consumer.seek(&self.source, &to, CLIENT_TIMEOUT).map_err(|e| Failure::of("rewinding", &e))?;
        self.rewinds.retain(|p, _| failed.iter().any(|(q, _)| p == q));
        match failed.first() {
            None => Ok(()),
            Some((p, e)) => Err(Failure::of(&format!("rewinding source partition {p}"), e)),
        }
    }

    /// Finds out whether the last batch was committed, and continues from there either way.
    fn resolve_in_doubt(&mut self) -> Result<(), Failure> {
        // This settles the old transaction, so the answer below is final.
        self.txn.ensure()?;
        let partitions: Vec<i32> = self.assigned.iter().copied().collect();
        let committed = self.consumer.committed(&self.source, &partitions, CLIENT_TIMEOUT);
        let committed = committed.map_err(|e| Failure::of("reading the committed offsets", &e))?;
        let batch = self.in_doubt.as_ref().expect("in doubt");
        for o in committed {
            let first = batch.get(&o.partition).map(|s| s.first);
            if o.offset < 0 {
                // Never committed before, so the batch was not committed either.
                if let Some(first) = first {
                    self.rewinds.insert(o.partition, first);
                }
                continue;
            }
            check_identity(&o, &self.source, &self.identity)?;
            self.rewinds.insert(o.partition, o.offset);
        }
        self.in_doubt = None;
        log::info!("the outcome of the in-doubt transaction is settled; continuing from the committed offsets");
        Ok(())
    }
}

/// A committed source offset is only meaningful for the topic it was committed for.
pub fn check_identity(o: &Offset, source: &str, live: &Identity) -> Result<(), Failure> {
    if o.metadata.is_empty() {
        return Ok(());
    }
    let refuse = |detail: String| Failure::fatal(format!("the committed offset of {source}-{}: {detail}", o.partition));
    let recorded = Identity::decode(&o.metadata).map_err(refuse)?;
    if recorded == *live { Ok(()) } else { Err(refuse(recorded.describe_mismatch(live))) }
}

/// True if any policy can send records to the DLQ.
pub fn needs_dlq(config: &Config) -> bool {
    use crate::config::{MalformedHeaderPolicy, OverMaxPolicy};
    config.delay.on_malformed_header == MalformedHeaderPolicy::Dlq
        || config.delay.on_over_max == OverMaxPolicy::Dlq
        || config.route.on_unrelayable == LossPolicy::Dlq
        || config.dispatch.on_unfetchable == LossPolicy::Dlq
}

