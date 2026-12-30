//! Reading payloads back from the source topic by offset.
//!
//! Records that lie close together are read as one stream by a client with large fetches. Records
//! that are far apart are each sought by a second client with small fetches, so that a scattered
//! batch does not pull megabytes per record. Within a client all partitions are read at once.

use crate::kafka::props::Settings;
use crate::kafka::{Admin, Consumer, Error, Headers, Msg, Offset, Polled, Spec, code};
use crate::logging::Throttle;
use crate::metrics::{Counter, Gauge, Histogram, Registry};
use crate::txn::{Failure, is_fatal};
use std::collections::{HashMap, VecDeque};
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
    /// Received but not wanted yet, in offset order, ending just before `next`.
    stash: VecDeque<Msg>,
    /// The next offset the client will hand out.
    next: i64,
    /// Must be sought before it yields anything.
    parked: bool,
    used: Instant,
}

struct Lane {
    consumer: Consumer,
    readers: HashMap<i32, Reader>,
    stashed: usize,
    stash_max: usize,
    /// Reading on is cheaper than seeking over a gap of up to this many bytes.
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
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(5);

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
        let lane = |settings: &Settings, stash_max, gap_bytes| -> Result<Lane, Error> {
            Ok(Lane { consumer: Consumer::new(settings, false)?, readers: HashMap::new(), stashed: 0, stash_max, gap_bytes })
        };
        Ok(Fetcher {
            topic: topic.to_owned(),
            lanes: [lane(settings, 16 << 20, 1 << 20)?, lane(&small, 0, 64 << 10)?],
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
        self.duration.record_ms(started.elapsed().as_millis() as u64);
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
        while !runs.is_empty() && pass.bytes < max_bytes {
            if stop.load(Ordering::Relaxed) {
                return Err(Failure::Retry { cause: "stopping".into(), detail: "stopped during a payload fetch".into() });
            }
            if progress.elapsed() >= patience || started.elapsed() >= self.timeout {
                self.recheck(&mut runs, pass)?;
                break;
            }
            let active = |lane| runs.values().any(|r| r.lane == lane);
            let both = active(DENSE) && active(SPARSE);
            for lane in [DENSE, SPARSE] {
                if !runs.values().any(|r| r.lane == lane) {
                    continue;
                }
                let wait = Duration::from_millis(if both { 1 } else { 50 });
                // Take what is there without going back to the other lane for every record.
                let mut event = self.lanes[lane].consumer.poll(wait);
                for _ in 0..1_000 {
                    let Some(e) = event else { break };
                    if self.handle(lane, e, &mut runs, pass, max_bytes)? {
                        progress = Instant::now();
                    }
                    if pass.bytes >= max_bytes || !runs.values().any(|r| r.lane == lane) {
                        break;
                    }
                    event = self.lanes[lane].consumer.poll(Duration::ZERO);
                }
            }
        }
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
                let covered = r.stash.front().map_or(r.next, Msg::offset);
                covered <= first && (first - r.next).max(0) as u64 * self.average_bytes <= dense.gap_bytes
            });
            let lane = if bytes_per_want <= 64 << 10 && (len > 1 || follows) { DENSE } else { SPARSE };
            runs.push(Run { lane, partition, left: from..from + len });
            from += len;
        }
        runs
    }

    /// Serves a run from what has been read already, and gets the rest moving if there is any.
    fn start(&mut self, mut run: Run, pass: &mut Pass, max_bytes: usize) -> Result<Option<Run>, Failure> {
        let lane = &mut self.lanes[run.lane];
        let first = pass.want(run.left.start).offset;
        let Some(reader) = lane.readers.get_mut(&run.partition) else {
            let at = Offset::new(run.partition, first);
            lane.consumer.assign_more(&self.topic, [at]).map_err(|e| Failure::of("assigning a source partition", &e))?;
            let reader = Reader { stash: VecDeque::new(), next: first, parked: false, used: Instant::now() };
            lane.readers.insert(run.partition, reader);
            return Ok(Some(run));
        };
        reader.used = Instant::now();
        if reader.stash.front().is_some_and(|m| m.offset() > first) {
            lane.stashed -= reader.stash.drain(..).map(|m| size(&m)).sum::<usize>();
            reader.parked = true;
        }
        while !run.left.is_empty() && pass.bytes < max_bytes {
            let Some(m) = reader.stash.front() else { break };
            if m.offset() <= pass.want(run.left.end - 1).offset {
                let m = reader.stash.pop_front().expect("front");
                lane.stashed -= size(&m);
                pass.accept(&mut run.left, &m, &mut self.average_bytes)?;
            } else {
                // Everything wanted lies before this one, so what is left is not in the log.
                pass.gone_before(&mut run.left, m.offset());
            }
        }
        if run.left.is_empty() || pass.bytes >= max_bytes {
            return Ok(None);
        }
        self.aim(&run, pass)?;
        Ok(Some(run))
    }

    /// Makes sure that the client gets to the run's next record soon.
    fn aim(&mut self, run: &Run, pass: &Pass) -> Result<(), Failure> {
        let lane = &mut self.lanes[run.lane];
        let reader = lane.readers.get_mut(&run.partition).expect("started");
        let want = pass.want(run.left.start).offset;
        let gap = (want - reader.next).max(0) as u64 * self.average_bytes;
        if !reader.parked && want >= reader.next && gap <= lane.gap_bytes {
            return Ok(());
        }
        let topic = &self.topic;
        let at = [Offset::new(run.partition, want)];
        reader.next = want;
        if !reader.parked {
            let failed = lane.consumer.seek(topic, &at, CLIENT_TIMEOUT).map_err(|e| Failure::of("seeking", &e))?;
            if failed.is_empty() {
                return Ok(());
            }
        }
        // Assigning again starts at once, unlike a resume, and works from any state.
        lane.consumer.unassign_fully(topic, run.partition).map_err(|e| Failure::of("releasing a source partition", &e))?;
        lane.consumer.assign_more(topic, at).map_err(|e| Failure::of("assigning a source partition", &e))?;
        reader.parked = false;
        Ok(())
    }

    /// Returns true if a run got further.
    fn handle(&mut self, lane: usize, event: Polled, runs: &mut HashMap<(usize, i32), Run>, pass: &mut Pass, max_bytes: usize) -> Result<bool, Failure> {
        match event {
            Polled::Message(m) => {
                let partition = m.partition();
                let l = &mut self.lanes[lane];
                let Some(reader) = l.readers.get_mut(&partition) else { return Ok(false) };
                reader.next = m.offset() + 1;
                let Some(run) = runs.get_mut(&(lane, partition)) else {
                    // Read ahead. Keep it if there is room, else stop reading this partition.
                    if !reader.parked && l.stashed + size(&m) <= l.stash_max {
                        l.stashed += size(&m);
                        reader.stash.push_back(m);
                    } else if !reader.parked {
                        reader.next = m.offset();
                        reader.parked = true;
                        l.consumer.pause(&self.topic, &[partition]).map_err(|e| Failure::of("pausing", &e))?;
                    }
                    return Ok(false);
                };
                pass.accept(&mut run.left, &m, &mut self.average_bytes)?;
                if run.left.is_empty() {
                    reader.used = Instant::now();
                    runs.remove(&(lane, partition));
                } else if pass.bytes < max_bytes {
                    let run = Run { left: run.left.clone(), ..*run };
                    self.aim(&run, pass)?;
                }
                Ok(true)
            }
            Polled::End(p, end) => {
                let Some(reader) = self.lanes[lane].readers.get_mut(&p.partition) else { return Ok(false) };
                reader.next = end.max(reader.next);
                let Some(run) = runs.get_mut(&(lane, p.partition)) else { return Ok(false) };
                let before = run.left.len();
                pass.gone_before(&mut run.left, end);
                let moved = run.left.len() < before;
                if run.left.is_empty() {
                    runs.remove(&(lane, p.partition));
                }
                Ok(moved)
            }
            Polled::Error(p, e) => {
                if is_fatal(&e) {
                    return Err(Failure::of("reading payloads", &e));
                }
                self.throttle.log(e.code, format_args!("reading payloads: {e}"));
                let Some(p) = p else { return Ok(false) };
                if !matches!(e.code, code::AUTO_OFFSET_RESET | code::OFFSET_OUT_OF_RANGE) {
                    return Ok(false);
                }
                if let Some(reader) = self.lanes[lane].readers.get_mut(&p.partition) {
                    reader.parked = true;
                }
                let Some(run) = runs.get_mut(&(lane, p.partition)) else { return Ok(false) };
                let found = self.admin.offsets(&self.topic, &[p.partition], Spec::Earliest, LOOKUP_TIMEOUT);
                let earliest = found.map_err(|e| Failure::of("looking up the earliest source offset", &e))?[0];
                let before = run.left.len();
                pass.gone_before(&mut run.left, earliest);
                let moved = run.left.len() < before;
                if run.left.is_empty() || !moved {
                    // Without progress it is beyond the end, which only a later attempt can change.
                    runs.remove(&(lane, p.partition));
                } else {
                    let run = Run { left: run.left.clone(), ..*run };
                    self.aim(&run, pass)?;
                }
                Ok(moved)
            }
            Polled::Rebalance(_) => Ok(false),
        }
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
            l.stashed -= r.stash.iter().map(size).sum::<usize>();
            if let Err(e) = l.consumer.unassign_fully(&self.topic, partition) {
                log::warn!("releasing source partition {partition}: {e}");
            }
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
            if self.lanes[lane].readers.is_empty() {
                // Nothing is assigned, so this can only be an error to discard.
                self.lanes[lane].consumer.poll(Duration::ZERO);
            }
            readers += self.lanes[lane].readers.len();
        }
        self.readers_gauge.set(readers as f64);
    }

    pub fn is_idle(&self) -> bool {
        self.lanes.iter().all(|l| l.readers.is_empty())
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
