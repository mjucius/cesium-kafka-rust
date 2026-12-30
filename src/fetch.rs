//! Reading payloads back from the source topic by offset.
//!
//! Records that lie close together are read as one stream by a client with large fetches. Records
//! that are far apart are each sought by a second client with small fetches, so that a scattered
//! batch does not pull megabytes per record. Within a client all partitions are read at once, each
//! into a queue of its own. A queue that nobody empties fills up to its limit and then rests, so
//! what was read ahead for one partition is still there for the next batch.

use crate::kafka::props::Settings;
use crate::kafka::{Admin, Consumer, Error, Headers, Followed, Msg, Offset, PartitionQueue, Polled, Spec, code};
use crate::logging::Throttle;
use crate::metrics::{Counter, Gauge, Histogram, Registry};
use crate::txn::{Failure, is_fatal};
use std::collections::HashMap;
use std::ops::Range;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// A record copied out of the client, whose own buffers hold everything fetched around it.
pub struct Payload {
    bytes: Box<[u8]>,
    /// Key length, or -1 for a null key.
    key: i32,
    null_value: bool,
    pub timestamp: Option<i64>,
    pub headers: Option<Headers>,
}

impl Payload {
    fn of(m: &Msg) -> Result<Self, Error> {
        let (key, value) = (m.key(), m.value());
        let mut bytes = Vec::with_capacity(key.map_or(0, <[u8]>::len) + value.map_or(0, <[u8]>::len));
        bytes.extend_from_slice(key.unwrap_or_default());
        bytes.extend_from_slice(value.unwrap_or_default());
        Ok(Payload {
            bytes: bytes.into_boxed_slice(),
            key: key.map_or(-1, |k| k.len() as i32),
            null_value: value.is_none(),
            timestamp: m.timestamp(),
            headers: m.headers()?.map(|h| h.to_owned()),
        })
    }
    pub fn key(&self) -> Option<&[u8]> {
        usize::try_from(self.key).ok().map(|n| &self.bytes[..n])
    }
    pub fn value(&self) -> Option<&[u8]> {
        (!self.null_value).then(|| &self.bytes[self.key.max(0) as usize..])
    }
}

pub enum Fetched {
    Found(Payload),
    /// The broker skipped over this offset or no longer has it: it will never come back.
    Gone,
    /// Not obtained in time. It may still be there.
    Transient,
    /// Left for the next batch because this one is large enough.
    CarryOver,
}

#[derive(Clone, Copy, Debug)]
pub struct Want {
    pub partition: i32,
    pub offset: i64,
}

struct Reader {
    queue: PartitionQueue,
    /// Taken from the queue but beyond what was wanted at the time, with the offset from which on
    /// it is known to be the first record.
    held: Option<(i64, Msg)>,
    /// The next offset the queue will hand out.
    next: i64,
    used: Instant,
}

impl Reader {
    /// The first offset that can still be had without going back.
    fn covers(&self) -> i64 {
        self.held.as_ref().map_or(self.next, |h| h.0)
    }
}

struct Lane {
    consumer: Consumer,
    _topic: Followed,
    readers: HashMap<i32, Reader>,
    /// Reading on is cheaper than jumping over a gap of up to this many bytes.
    gap_bytes: u64,
}

struct Run {
    lane: usize,
    partition: i32,
    /// Positions in the sorted order that are not resolved yet.
    left: Range<usize>,
}

const DENSE: usize = 0;
const SPARSE: usize = 1;
/// A reader not used for this long is given up, along with what the client has read ahead for it.
const IDLE: Duration = Duration::from_secs(1);
/// Worth a debug message.
const SLOW: Duration = Duration::from_millis(500);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Fetcher {
    topic: String,
    lanes: [Lane; 2],
    admin: Rc<Admin>,
    average_bytes: u64,
    timeout: Duration,
    stall_floor: Duration,
    throttle: Throttle,
    attempts: Arc<Counter>,
    misses: Arc<Counter>,
    unfetchable: Arc<Counter>,
    bytes: Arc<Counter>,
    duration: Arc<Histogram>,
    readers_gauge: Arc<Gauge>,
}

impl Fetcher {
    pub fn new(topic: &str, settings: &Settings, admin: Rc<Admin>, timeout: Duration, floor: Duration, registry: &Registry) -> Result<Self, Error> {
        let mut small = settings.clone();
        for (key, value) in [
            ("max.partition.fetch.bytes", "65536"),
            ("queued.max.messages.kbytes", "1024"),
            ("queued.min.messages", "1"),
        ] {
            small.properties.insert(key.into(), value.into());
        }
        let lane = |settings: &Settings, gap_bytes| -> Result<Lane, Error> {
            let consumer = Consumer::new(settings, false)?;
            Ok(Lane { _topic: consumer.follow(topic)?, consumer, readers: HashMap::new(), gap_bytes })
        };
        Ok(Fetcher {
            topic: topic.to_owned(),
            lanes: [lane(settings, 1 << 20)?, lane(&small, 64 << 10)?],
            admin,
            average_bytes: 1_024,
            timeout,
            stall_floor: floor,
            throttle: Throttle::default(),
            attempts: registry.counter("cesium_fetch_attempts", "Payloads looked up in the source topic.", &[]),
            misses: registry.counter("cesium_fetch_misses", "Payloads not obtained in time.", &[]),
            unfetchable: registry.counter("cesium_fetch_unfetchable", "Payloads that no longer exist.", &[]),
            bytes: registry.counter("cesium_fetch_bytes", "Payload bytes read back.", &[]),
            duration: registry.histogram("cesium_fetch_duration_seconds", "Time to read back one batch.", &[]),
            readers_gauge: registry.gauge("cesium_fetch_readers", "Source partitions being read ahead.", &[]),
        })
    }

    /// Looks up every wanted record. The results are in the order of `wants`.
    pub fn fetch(&mut self, wants: &[Want], max_bytes: usize, stop: &AtomicBool) -> Result<Vec<Fetched>, Failure> {
        let started = Instant::now();
        let mut pass = Pass::new(wants, (0..wants.len() as u32).collect());
        self.run(&mut pass, max_bytes, started, stop)?;
        // Losing a record for good takes two witnesses: look again with fresh readers.
        let gone = |r: &Option<Fetched>| matches!(r, Some(Fetched::Gone));
        let suspects: Vec<u32> = (0..wants.len() as u32).filter(|i| gone(&pass.results[*i as usize])).collect();
        if !suspects.is_empty() {
            for i in &suspects {
                self.release(DENSE, wants[*i as usize].partition);
                self.release(SPARSE, wants[*i as usize].partition);
            }
            let mut second = Pass::new(wants, suspects.clone());
            self.run(&mut second, max_bytes, Instant::now(), stop)?;
            for i in suspects {
                pass.results[i as usize] = Some(second.results[i as usize].take().unwrap_or(Fetched::Transient));
            }
            pass.bytes += second.bytes;
        }
        let took = started.elapsed();
        if took > SLOW {
            let missing = pass.results.iter().filter(|r| r.is_none()).count();
            log::debug!("reading back {} payloads took {} ms; {missing} are missing", wants.len(), took.as_millis());
        }
        self.duration.record_ms(took.as_millis() as u64);
        let rest = if pass.bytes >= max_bytes { || Fetched::CarryOver } else { || Fetched::Transient };
        let results: Vec<_> = pass.results.into_iter().map(|r| r.unwrap_or_else(rest)).collect();
        let count = |f: fn(&Fetched) -> bool| results.iter().filter(|r| f(r)).count() as u64;
        self.attempts.add(wants.len() as u64 - count(|r| matches!(r, Fetched::CarryOver)));
        self.misses.add(count(|r| matches!(r, Fetched::Transient)));
        self.unfetchable.add(count(|r| matches!(r, Fetched::Gone)));
        self.bytes.add(pass.bytes as u64);
        Ok(results)
    }

    fn run(&mut self, pass: &mut Pass, max_bytes: usize, started: Instant, stop: &AtomicBool) -> Result<(), Failure> {
        let mut runs: HashMap<(usize, i32), Run> = HashMap::new();
        for run in self.plan(pass) {
            if let Some(run) = self.start(run, pass, max_bytes)? {
                runs.insert((run.lane, run.partition), run);
            }
        }
        // Partitions are given up together, once none of them has made progress for a while.
        let partitions = pass.partitions().max(1) as u32;
        let patience = (self.timeout / partitions).max(self.stall_floor).min(self.timeout);
        let mut progress = Instant::now();
        let mut keys: Vec<(usize, i32)> = runs.keys().copied().collect();
        let mut turn = 0;
        while !runs.is_empty() && pass.bytes < max_bytes {
            if stop.load(Ordering::Relaxed) {
                return Err(Failure::Retry { cause: "stopping".into(), detail: "stopped during a payload fetch".into() });
            }
            if progress.elapsed() >= patience || started.elapsed() >= self.timeout {
                self.recheck(&mut runs, pass)?;
                break;
            }
            // Take what is there, partition by partition.
            keys.retain(|k| runs.contains_key(k));
            let mut moved = false;
            for (lane, partition) in &keys {
                let mut wait = Duration::ZERO;
                while pass.bytes < max_bytes && runs.contains_key(&(*lane, *partition)) {
                    let Some(event) = self.poll(*lane, *partition, wait) else { break };
                    moved |= self.handle(*lane, *partition, event, &mut runs, pass, max_bytes)?;
                    wait = Duration::ZERO;
                }
            }
            if moved {
                progress = Instant::now();
                continue;
            }
            // Wait on one of them in turn. The others keep filling meanwhile.
            for lane in [DENSE, SPARSE] {
                // Errors that concern the whole client.
                if let Some(Polled::Error(_, e)) = self.lanes[lane].consumer.poll(Duration::ZERO) {
                    self.note(&e)?;
                }
            }
            turn += 1;
            let Some((lane, partition)) = keys.get(turn % keys.len().max(1)).copied().filter(|k| runs.contains_key(k)) else { continue };
            if let Some(event) = self.poll(lane, partition, Duration::from_millis(2))
                && self.handle(lane, partition, event, &mut runs, pass, max_bytes)? {
                    progress = Instant::now();
                }
        }
        Ok(())
    }

    fn poll(&self, lane: usize, partition: i32, wait: Duration) -> Option<Polled> {
        self.lanes[lane].readers.get(&partition)?.queue.poll(wait)
    }

    fn note(&mut self, e: &Error) -> Result<(), Failure> {
        if is_fatal(e) {
            return Err(Failure::of("reading payloads", e));
        }
        self.throttle.log(e.code, format_args!("reading payloads: {e}"));
        Ok(())
    }

    /// Splits the batch into one run per partition and picks a lane for each.
    fn plan(&self, pass: &Pass) -> Vec<Run> {
        let mut runs = Vec::new();
        let mut from = 0;
        while from < pass.order.len() {
            let partition = pass.want(from).partition;
            let len = pass.order[from..].partition_point(|i| pass.wants[*i as usize].partition == partition);
            let (first, last) = (pass.want(from).offset, pass.want(from + len - 1).offset);
            let bytes_per_want = (last - first) as u64 * self.average_bytes / len as u64;
            let dense = &self.lanes[DENSE];
            let follows = dense.readers.get(&partition).is_some_and(|r| {
                r.covers() <= first && (first - r.next).max(0) as u64 * self.average_bytes <= dense.gap_bytes
            });
            let lane = if bytes_per_want <= 64 << 10 && (len > 1 || follows) { DENSE } else { SPARSE };
            runs.push(Run { lane, partition, left: from..from + len });
            from += len;
        }
        runs
    }

    /// Gets a run going. Returns `None` if there is nothing left to wait for.
    fn start(&mut self, mut run: Run, pass: &mut Pass, max_bytes: usize) -> Result<Option<Run>, Failure> {
        let first = pass.want(run.left.start).offset;
        let lane = &mut self.lanes[run.lane];
        let Some(reader) = lane.readers.get_mut(&run.partition) else {
            let queue = lane.consumer.split_off(&self.topic, run.partition).map_err(|e| Failure::of("opening a source partition", &e))?;
            let at = Offset::new(run.partition, first);
            lane.consumer.assign_more(&self.topic, [at]).map_err(|e| Failure::of("assigning a source partition", &e))?;
            lane.readers.insert(run.partition, Reader { queue, held: None, next: first, used: Instant::now() });
            return Ok(Some(run));
        };
        reader.used = Instant::now();
        if let Some((from, m)) = reader.held.take_if(|h| h.0 <= first && first <= h.1.offset()) {
            Self::take(reader, from, m, &mut run.left, pass, &mut self.average_bytes)?;
        }
        // One that was not taken is behind or ahead of its time. Past this point it would be stale.
        if !run.left.is_empty() {
            reader.held = None;
        }
        if run.left.is_empty() || pass.bytes >= max_bytes {
            return Ok(None);
        }
        self.aim(&run, pass)?;
        Ok(Some(run))
    }

    /// Accepts a record for a run, or keeps it if it lies beyond everything wanted.
    fn take(reader: &mut Reader, from: i64, m: Msg, left: &mut Range<usize>, pass: &mut Pass, average: &mut u64) -> Result<(), Failure> {
        let last = pass.want(left.end - 1).offset;
        pass.accept(left, &m, average)?;
        if m.offset() > last {
            reader.held = Some((from.max(last + 1), m));
        }
        Ok(())
    }

    /// Makes sure that the run's next record is on its way.
    fn aim(&mut self, run: &Run, pass: &Pass) -> Result<(), Failure> {
        let lane = &mut self.lanes[run.lane];
        let reader = lane.readers.get_mut(&run.partition).expect("started");
        let want = pass.want(run.left.start).offset;
        if want >= reader.next && (want - reader.next) as u64 * self.average_bytes <= lane.gap_bytes {
            return Ok(());
        }
        // Assigning again takes effect at once. A seek may wait up to a second while the client
        // rests, and the records from before it would have to be told apart.
        let topic = &self.topic;
        reader.held = None;
        lane.consumer.unassign(topic, run.partition).map_err(|e| Failure::of("releasing a source partition", &e))?;
        while reader.queue.poll(Duration::ZERO).is_some() {}
        lane.consumer.assign_more(topic, [Offset::new(run.partition, want)]).map_err(|e| Failure::of("assigning a source partition", &e))?;
        reader.next = want;
        Ok(())
    }

    /// Returns true if the run got further.
    fn handle(&mut self, lane: usize, partition: i32, event: Polled, runs: &mut HashMap<(usize, i32), Run>, pass: &mut Pass, max_bytes: usize) -> Result<bool, Failure> {
        let key = (lane, partition);
        let Some(run) = runs.get_mut(&key) else { return Ok(false) };
        let before = run.left.len();
        let reader = self.lanes[lane].readers.get_mut(&partition).expect("started");
        let mut aimless = false;
        match event {
            Polled::Message(m) => {
                let from = std::mem::replace(&mut reader.next, m.offset() + 1);
                Self::take(reader, from, m, &mut run.left, pass, &mut self.average_bytes)?;
                reader.used = Instant::now();
            }
            Polled::End(_, end) => {
                reader.next = end.max(reader.next);
                pass.gone_before(&mut run.left, end);
                // What is left lies beyond the end. More may be written.
                aimless = true;
            }
            Polled::Error(_, e) => {
                self.note(&e)?;
                if !matches!(e.code, code::AUTO_OFFSET_RESET | code::OFFSET_OUT_OF_RANGE) {
                    return Ok(false);
                }
                // The client has given up on the partition, so the next use must start it again.
                reader_failed(&mut self.lanes[lane], partition);
                let found = self.admin.offsets(&self.topic, &[partition], Spec::Earliest, LOOKUP_TIMEOUT);
                let earliest = found.map_err(|e| Failure::of("looking up the earliest source offset", &e))?[0];
                let run = runs.get_mut(&key).expect("present");
                pass.gone_before(&mut run.left, earliest);
                if run.left.len() == before {
                    // It is beyond the end, which only a later attempt can change.
                    runs.remove(&key);
                    return Ok(false);
                }
            }
            Polled::Rebalance(_) => return Ok(false),
        }
        let run = &runs[&key];
        let moved = run.left.len() < before;
        if run.left.is_empty() {
            runs.remove(&key);
        } else if pass.bytes < max_bytes && !aimless {
            let run = Run { left: run.left.clone(), ..*run };
            self.aim(&run, pass)?;
        }
        Ok(moved)
    }

    /// Retention may be the reason that some records did not turn up.
    fn recheck(&mut self, runs: &mut HashMap<(usize, i32), Run>, pass: &mut Pass) -> Result<(), Failure> {
        let partitions: Vec<i32> = runs.values().map(|r| r.partition).collect();
        log::warn!("{} source partition(s) did not deliver their payloads in time: {partitions:?}", partitions.len());
        for (lane, partition) in runs.keys() {
            // Start from scratch next time, in case the client is stuck.
            self.release(*lane, *partition);
        }
        match self.admin.offsets(&self.topic, &partitions, Spec::Earliest, LOOKUP_TIMEOUT) {
            Ok(earliest) => {
                for (run, earliest) in runs.values_mut().zip(earliest) {
                    pass.gone_before(&mut run.left, earliest);
                }
                Ok(())
            }
            Err(e) if is_fatal(&e) => Err(Failure::of("looking up the earliest source offsets", &e)),
            Err(_) => Ok(()),
        }
    }

    fn release(&mut self, lane: usize, partition: i32) {
        let l = &mut self.lanes[lane];
        if let Some(r) = l.readers.remove(&partition) {
            if let Err(e) = l.consumer.unassign(&self.topic, partition) {
                log::warn!("releasing source partition {partition}: {e}");
            }
            // Gives back what had been read ahead.
            while r.queue.poll(Duration::ZERO).is_some() {}
        }
    }

    /// Gives up readers that have not been used lately, and keeps the clients' events flowing.
    pub fn maintain(&mut self) {
        let mut readers = 0;
        for lane in [DENSE, SPARSE] {
            let l = &self.lanes[lane];
            let idle = l.readers.iter().filter(|(_, r)| r.used.elapsed() > IDLE).map(|(p, _)| *p);
            for partition in idle.collect::<Vec<_>>() {
                self.release(lane, partition);
            }
            // Records have queues of their own, so this can only be an error to discard.
            self.lanes[lane].consumer.poll(Duration::ZERO);
            readers += self.lanes[lane].readers.len();
        }
        self.readers_gauge.set(readers as f64);
    }

    pub fn is_idle(&self) -> bool {
        self.lanes.iter().all(|l| l.readers.is_empty())
    }
}

/// Marks a reader so that the next record is approached afresh.
fn reader_failed(lane: &mut Lane, partition: i32) {
    if let Some(r) = lane.readers.get_mut(&partition) {
        r.held = None;
        r.next = i64::MAX;
    }
}

fn size(m: &Msg) -> usize {
    m.key().map_or(0, <[u8]>::len) + m.value().map_or(0, <[u8]>::len) + 64
}

struct Pass<'a> {
    wants: &'a [Want],
    /// Indices into `wants` by partition and offset.
    order: Vec<u32>,
    results: Vec<Option<Fetched>>,
    bytes: usize,
}

impl<'a> Pass<'a> {
    fn new(wants: &'a [Want], mut order: Vec<u32>) -> Self {
        order.sort_unstable_by_key(|i| (wants[*i as usize].partition, wants[*i as usize].offset));
        let mut results = Vec::new();
        results.resize_with(wants.len(), || None);
        Pass { wants, order, results, bytes: 0 }
    }

    fn want(&self, at: usize) -> Want {
        self.wants[self.order[at] as usize]
    }

    fn partitions(&self) -> usize {
        self.order.chunk_by(|a, b| self.wants[*a as usize].partition == self.wants[*b as usize].partition).count()
    }

    /// Records are handed out in offset order, so one that was passed over does not exist.
    fn gone_before(&mut self, left: &mut Range<usize>, offset: i64) {
        while left.start < left.end && self.want(left.start).offset < offset {
            self.results[self.order[left.start] as usize] = Some(Fetched::Gone);
            left.start += 1;
        }
    }

    fn accept(&mut self, left: &mut Range<usize>, m: &Msg, average: &mut u64) -> Result<(), Failure> {
        self.gone_before(left, m.offset());
        let bytes = size(m);
        *average = (*average * 63 + bytes as u64).div_ceil(64);
        if left.start < left.end && self.want(left.start).offset == m.offset() {
            let payload = Payload::of(m).map_err(|e| Failure::of("copying a record's headers", &e))?;
            self.results[self.order[left.start] as usize] = Some(Fetched::Found(payload));
            self.bytes += bytes;
            left.start += 1;
        }
        Ok(())
    }
}
