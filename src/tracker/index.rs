//! The in-memory index of pending entries for one tracker partition.
//!
//! Two structures, both sized for tens of millions of entries:
//!
//! * [`Shard::chunks`], an arrival-ordered log of rows in 4096-row chunks. A row holds the source
//!   offset, tracker offset and dispatch time as 32-bit deltas from its chunk's base, so it takes
//!   12 bytes. Source and tracker offsets both rise along the log, so completions are found by
//!   binary search and the cursor reads the oldest pending entries straight from the head.
//! * [`Calendar`], a three-level bucket queue of 32-bit row ids by dispatch time. Inserting is an
//!   append. A bucket is sorted only when its time is about to come.
//!
//! Rows are never removed from the calendar in place. A popped id is checked against its row, and
//! an outdated one is dropped. Because of that check a row id may be reused freely: a leftover id
//! that now names another row either matches that row's dispatch time, and is then just a second
//! ticket for it, or is dropped.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};

const SLOT_BITS: u32 = 12;
const CHUNK_ROWS: usize = 1 << SLOT_BITS;

/// Lifecycle of a row. `Settling` is in flight with its completion in the open transaction, so the
/// cursor computed for that transaction may pass it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum State {
    Pending = 0,
    InFlight = 1,
    Settling = 2,
    Completed = 3,
}

const STATE_MASK: u32 = 0b011;
const CLAMPED: u32 = 0b100;
const FLAG_BITS: u32 = 3;
/// Dispatch deltas have 29 bits, about 6.2 days, centred on the chunk's first entry.
const NARROW_SPAN: i64 = 1 << (32 - FLAG_BITS);

/// Dispatch time and flags, packed. A chunk whose times do not fit in 29 bits uses 64-bit rows.
enum Times {
    Narrow { base: i64, rows: Vec<u32> },
    Wide(Vec<i64>),
}

/// Wide rows keep 61 bits of the time: enough for 36 million years either way.
const WIDE_MAX: i64 = i64::MAX >> FLAG_BITS;

impl Times {
    fn new(first: i64) -> Self {
        Times::Narrow { base: first.saturating_sub(NARROW_SPAN / 2), rows: Vec::new() }
    }

    fn pack(base: i64, at: i64) -> Option<u32> {
        let delta = at.checked_sub(base)?;
        (0..NARROW_SPAN).contains(&delta).then_some((delta as u32) << FLAG_BITS)
    }

    fn widen(&mut self) {
        if let Times::Narrow { base, rows } = self {
            let wide = rows
                .iter()
                .map(|r| ((*base + i64::from(r >> FLAG_BITS)) << FLAG_BITS) | i64::from(r & (STATE_MASK | CLAMPED)))
                .collect();
            *self = Times::Wide(wide);
        }
    }

    fn push(&mut self, at: i64, flags: u32) {
        let at = at.clamp(-WIDE_MAX, WIDE_MAX);
        if let Times::Narrow { base, rows } = self {
            if let Some(packed) = Self::pack(*base, at) {
                rows.push(packed | flags);
                return;
            }
            self.widen();
        }
        if let Times::Wide(rows) = self {
            rows.push((at << FLAG_BITS) | i64::from(flags));
        }
    }

    fn at(&self, row: usize) -> i64 {
        match self {
            Times::Narrow { base, rows } => base + i64::from(rows[row] >> FLAG_BITS),
            Times::Wide(rows) => rows[row] >> FLAG_BITS,
        }
    }

    fn set_at(&mut self, row: usize, at: i64) {
        let at = at.clamp(-WIDE_MAX, WIDE_MAX);
        let flags = self.flags(row);
        if let Times::Narrow { base, rows } = self {
            if let Some(packed) = Self::pack(*base, at) {
                rows[row] = packed | flags;
                return;
            }
            self.widen();
        }
        if let Times::Wide(rows) = self {
            rows[row] = (at << FLAG_BITS) | i64::from(flags);
        }
    }

    fn flags(&self, row: usize) -> u32 {
        (match self {
            Times::Narrow { rows, .. } => rows[row],
            Times::Wide(rows) => rows[row] as u32,
        }) & (STATE_MASK | CLAMPED)
    }

    fn set_flags(&mut self, row: usize, flags: u32) {
        match self {
            Times::Narrow { rows, .. } => rows[row] = rows[row] & !(STATE_MASK | CLAMPED) | flags,
            Times::Wide(rows) => rows[row] = rows[row] & !i64::from(STATE_MASK | CLAMPED) | i64::from(flags),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Times::Narrow { rows, .. } => rows.capacity() * 4,
            Times::Wide(rows) => rows.capacity() * 8,
        }
    }
}

struct Chunk {
    first_source: i64,
    first_tracker: i64,
    source: Vec<u32>,
    tracker: Vec<u32>,
    times: Times,
    /// Rows not yet completed.
    live: usize,
    /// Every row before this one is completed.
    head: usize,
}

impl Chunk {
    fn new(source: i64, tracker: i64, at: i64) -> Self {
        Chunk {
            first_source: source,
            first_tracker: tracker,
            source: Vec::new(),
            tracker: Vec::new(),
            times: Times::new(at),
            live: 0,
            head: 0,
        }
    }

    /// Appends a row, or returns `None` when the chunk is full or the offsets are too far apart.
    fn push(&mut self, source: i64, tracker: i64, at: i64, flags: u32) -> Option<usize> {
        let row = self.source.len();
        if row == CHUNK_ROWS {
            return None;
        }
        let ds = u32::try_from(source.checked_sub(self.first_source)?).ok()?;
        let dt = u32::try_from(tracker.checked_sub(self.first_tracker)?).ok()?;
        self.source.push(ds);
        self.tracker.push(dt);
        self.times.push(at, flags);
        self.live += 1;
        Some(row)
    }

    fn rows(&self) -> usize {
        self.source.len()
    }

    fn state(&self, row: usize) -> State {
        match self.times.flags(row) & STATE_MASK {
            0 => State::Pending,
            1 => State::InFlight,
            2 => State::Settling,
            _ => State::Completed,
        }
    }

    fn set_state(&mut self, row: usize, state: State) {
        let flags = self.times.flags(row) & CLAMPED | state as u32;
        self.times.set_flags(row, flags);
    }

    fn find(&self, source: i64) -> Option<usize> {
        let delta = u32::try_from(source - self.first_source).ok()?;
        self.source.binary_search(&delta).ok()
    }

    fn row(&self, row: usize) -> Row {
        Row {
            source_offset: self.first_source + i64::from(self.source[row]),
            tracker_offset: self.first_tracker + i64::from(self.tracker[row]),
            dispatch_at_ms: self.times.at(row),
            clamped: self.times.flags(row) & CLAMPED != 0,
        }
    }

    fn bytes(&self) -> usize {
        size_of::<Self>() + (self.source.capacity() + self.tracker.capacity()) * 4 + self.times.bytes()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Row {
    pub source_offset: i64,
    pub tracker_offset: i64,
    pub dispatch_at_ms: i64,
    pub clamped: bool,
}

const FINE_BITS: u32 = 10; // 1 s
const MID_BITS: u32 = 16; // 65 s
const COARSE_BITS: u32 = 26; // 18.6 h

/// How far ahead of its start a fine bucket is sorted.
const LOAD_AHEAD_MS: i64 = 1 << FINE_BITS;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Ticket {
    at: i64,
    source: i64,
    id: u32,
}

/// Bucket queue by dispatch time. Times below `horizon` are in `due` (sorted, soonest last) or
/// `late`; below `fine_end` in `fine`; below `mid_end` in `mid`; the rest in `coarse`.
struct Calendar {
    horizon: i64,
    fine_end: i64,
    mid_end: i64,
    due: Vec<Ticket>,
    late: BinaryHeap<Reverse<Ticket>>,
    fine: BTreeMap<i64, Vec<u32>>,
    mid: BTreeMap<i64, Vec<u32>>,
    coarse: BTreeMap<i64, Vec<u32>>,
}

impl Calendar {
    fn new() -> Self {
        Calendar {
            horizon: i64::MIN,
            fine_end: i64::MIN,
            mid_end: i64::MIN,
            due: Vec::new(),
            late: BinaryHeap::new(),
            fine: BTreeMap::new(),
            mid: BTreeMap::new(),
            coarse: BTreeMap::new(),
        }
    }

    fn push(&mut self, t: Ticket) {
        if t.at < self.horizon {
            self.late.push(Reverse(t));
        } else {
            self.bucket(t.at).push(t.id);
        }
    }

    fn bucket(&mut self, at: i64) -> &mut Vec<u32> {
        if at < self.fine_end {
            self.fine.entry(at >> FINE_BITS).or_default()
        } else if at < self.mid_end {
            self.mid.entry(at >> MID_BITS).or_default()
        } else {
            self.coarse.entry(at >> COARSE_BITS).or_default()
        }
    }

    /// The start of the earliest bucket. Only meaningful while `due` and `late` are empty.
    fn next_bucket_start(&self) -> Option<i64> {
        let fine = self.fine.first_key_value().map(|(k, _)| k << FINE_BITS);
        fine.or_else(|| self.mid.first_key_value().map(|(k, _)| k << MID_BITS))
            .or_else(|| self.coarse.first_key_value().map(|(k, _)| k << COARSE_BITS))
    }

    fn vecs(&self) -> impl Iterator<Item = &Vec<u32>> {
        self.fine.values().chain(self.mid.values()).chain(self.coarse.values())
    }

    fn bytes(&self) -> usize {
        let buckets: usize = self.vecs().map(|v| v.capacity() * 4 + 40).sum();
        buckets + (self.due.capacity() + self.late.capacity()) * size_of::<Ticket>()
    }
}

/// Clean-up runs once this many rows or tickets are dead, and they outnumber half the live ones.
const DEAD_FLOOR: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Duplicate schedules and completions of in-flight rows. Zero in normal operation.
    pub anomalies: u64,
    pub calendar_purges: u64,
    pub log_merges: u64,
}

pub struct Shard {
    slab: Vec<Option<Box<Chunk>>>,
    free: Vec<u32>,
    /// Slab positions of the live chunks, in arrival order.
    chunks: VecDeque<u32>,
    calendar: Calendar,
    pending: usize,
    in_flight: usize,
    rows: usize,
    stale: usize,
    max_source: i64,
    pub counters: Counters,
}

impl Default for Shard {
    fn default() -> Self {
        Self::new()
    }
}

impl Shard {
    pub fn new() -> Self {
        Shard {
            slab: Vec::new(),
            free: Vec::new(),
            chunks: VecDeque::new(),
            calendar: Calendar::new(),
            pending: 0,
            in_flight: 0,
            rows: 0,
            stale: 0,
            max_source: -1,
            counters: Counters::default(),
        }
    }

    pub fn pending(&self) -> usize {
        self.pending
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight
    }

    pub fn bytes(&self) -> usize {
        let log: usize = self.slab.iter().flatten().map(|c| c.bytes()).sum();
        log + self.slab.capacity() * 8 + (self.free.capacity() + self.chunks.capacity()) * 4 + self.calendar.bytes()
    }

    fn chunk(&self, id: u32) -> Option<&Chunk> {
        self.slab.get((id >> SLOT_BITS) as usize)?.as_deref()
    }

    fn chunk_mut(&mut self, id: u32) -> Option<&mut Chunk> {
        self.slab.get_mut((id >> SLOT_BITS) as usize)?.as_deref_mut()
    }

    /// Adds a pending entry. A duplicate only moves the known entry's dispatch time.
    pub fn add(&mut self, r: Row) {
        if r.source_offset <= self.max_source {
            self.counters.anomalies += 1;
            self.reschedule(r);
            return;
        }
        self.max_source = r.source_offset;
        let flags = State::Pending as u32 | if r.clamped { CLAMPED } else { 0 };
        let id = self.append(r, flags);
        self.pending += 1;
        self.push_ticket(id, r.dispatch_at_ms, r.source_offset);
    }

    fn push_ticket(&mut self, id: u32, at: i64, source: i64) {
        self.calendar.push(Ticket { at: at.clamp(-WIDE_MAX, WIDE_MAX), source, id });
    }

    fn append(&mut self, r: Row, flags: u32) -> u32 {
        self.rows += 1;
        if let Some(&slot) = self.chunks.back() {
            let tail = self.slab[slot as usize].as_deref_mut().expect("listed chunk");
            if let Some(row) = tail.push(r.source_offset, r.tracker_offset, r.dispatch_at_ms, flags) {
                return slot << SLOT_BITS | row as u32;
            }
        }
        let mut chunk = Box::new(Chunk::new(r.source_offset, r.tracker_offset, r.dispatch_at_ms));
        let row = chunk.push(r.source_offset, r.tracker_offset, r.dispatch_at_ms, flags).expect("empty chunk");
        let slot = self.insert_chunk(chunk);
        self.chunks.push_back(slot);
        slot << SLOT_BITS | row as u32
    }

    fn insert_chunk(&mut self, chunk: Box<Chunk>) -> u32 {
        if let Some(slot) = self.free.pop() {
            self.slab[slot as usize] = Some(chunk);
            return slot;
        }
        let slot = self.slab.len() as u32;
        assert!(slot < 1 << (32 - SLOT_BITS), "index shard is full");
        self.slab.push(Some(chunk));
        slot
    }

    fn reschedule(&mut self, r: Row) {
        let Some(id) = self.find(r.source_offset) else { return };
        let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
        let chunk = self.chunk_mut(id).expect("found row");
        let state = chunk.state(row);
        if state == State::Completed {
            return;
        }
        chunk.times.set_flags(row, state as u32 | if r.clamped { CLAMPED } else { 0 });
        if chunk.times.at(row) == r.dispatch_at_ms {
            return;
        }
        chunk.times.set_at(row, r.dispatch_at_ms);
        if state == State::Pending {
            self.stale += 1;
            self.push_ticket(id, r.dispatch_at_ms, r.source_offset);
        }
    }

    fn find(&self, source: i64) -> Option<u32> {
        let after = self
            .chunks
            .partition_point(|s| self.slab[*s as usize].as_deref().expect("listed chunk").first_source <= source);
        let slot = *self.chunks.get(after.checked_sub(1)?)?;
        let row = self.slab[slot as usize].as_deref()?.find(source)?;
        Some(slot << SLOT_BITS | row as u32)
    }

    /// Applies a completion read from the tracker. Unknown and repeated ones are no-ops.
    pub fn complete(&mut self, source: i64) {
        let Some(id) = self.find(source) else { return };
        let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
        match self.chunk(id).expect("found row").state(row) {
            State::Pending => {
                self.pending -= 1;
                self.stale += 1;
                self.retire(id);
            }
            State::InFlight | State::Settling => self.counters.anomalies += 1,
            State::Completed => {}
        }
    }

    fn retire(&mut self, id: u32) {
        let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
        let chunk = self.chunk_mut(id).expect("live row");
        chunk.set_state(row, State::Completed);
        chunk.live -= 1;
        while chunk.head < chunk.rows() && chunk.state(chunk.head) == State::Completed {
            chunk.head += 1;
        }
        if chunk.live == 0 {
            let first_source = chunk.first_source;
            self.drop_chunk(first_source);
        }
    }

    fn drop_chunk(&mut self, first_source: i64) {
        let at = self
            .chunks
            .partition_point(|s| self.slab[*s as usize].as_deref().expect("listed chunk").first_source < first_source);
        let slot = self.chunks.remove(at).expect("listed chunk");
        let chunk = self.slab[slot as usize].take().expect("listed chunk");
        self.rows -= chunk.rows();
        self.free.push(slot);
    }

    /// The row a ticket still stands for, if any.
    fn redeem(&self, id: u32, at: i64) -> bool {
        let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
        self.chunk(id)
            .is_some_and(|c| row < c.rows() && c.state(row) == State::Pending && c.times.at(row) == at)
    }

    /// Sorts the next bucket once it is close, so the soonest entry is known exactly.
    fn prepare(&mut self, now: i64) {
        while self.calendar.due.is_empty() && self.calendar.late.is_empty() {
            let Some(start) = self.calendar.next_bucket_start() else { return };
            if start > now.saturating_add(LOAD_AHEAD_MS) {
                return;
            }
            let cal = &mut self.calendar;
            let (ids, lo, hi) = if let Some((k, ids)) = cal.fine.pop_first() {
                let hi = (k + 1) << FINE_BITS;
                cal.horizon = hi;
                self.load(&ids, k << FINE_BITS, hi);
                continue;
            } else if let Some((k, ids)) = cal.mid.pop_first() {
                cal.fine_end = (k + 1) << MID_BITS;
                (ids, k << MID_BITS, cal.fine_end)
            } else if let Some((k, ids)) = cal.coarse.pop_first() {
                cal.mid_end = (k + 1).saturating_mul(1 << COARSE_BITS);
                (ids, k << COARSE_BITS, cal.mid_end)
            } else {
                return;
            };
            // Spread a wide bucket over the next finer level.
            for id in ids {
                let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
                match self.chunk(id) {
                    Some(c) if row < c.rows() && c.state(row) == State::Pending && (lo..hi).contains(&c.times.at(row)) => {
                        let at = c.times.at(row);
                        self.calendar.bucket(at).push(id);
                    }
                    _ => self.stale = self.stale.saturating_sub(1),
                }
            }
        }
    }

    fn load(&mut self, ids: &[u32], lo: i64, hi: i64) {
        let mut due = std::mem::take(&mut self.calendar.due);
        due.reserve_exact(ids.len());
        for &id in ids {
            let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
            match self.chunk(id) {
                Some(c) if row < c.rows() && c.state(row) == State::Pending && (lo..hi).contains(&c.times.at(row)) => {
                    let source = c.first_source + i64::from(c.source[row]);
                    due.push(Ticket { at: c.times.at(row), source, id });
                }
                _ => self.stale = self.stale.saturating_sub(1),
            }
        }
        due.sort_unstable_by(|a, b| b.cmp(a));
        self.calendar.due = due;
    }

    /// The soonest live ticket, dropping dead ones on the way.
    fn peek(&mut self) -> Option<Ticket> {
        loop {
            let due = self.calendar.due.last().copied();
            let late = self.calendar.late.peek().map(|r| r.0);
            let (t, from_due) = match (due, late) {
                (Some(d), Some(l)) if l < d => (l, false),
                (Some(d), _) => (d, true),
                (None, Some(l)) => (l, false),
                (None, None) => {
                    self.calendar.due = Vec::new();
                    return None;
                }
            };
            if self.redeem(t.id, t.at) {
                return Some(t);
            }
            self.pop(from_due);
            self.stale = self.stale.saturating_sub(1);
        }
    }

    fn pop(&mut self, from_due: bool) {
        if from_due {
            self.calendar.due.pop();
        } else {
            self.calendar.late.pop();
        }
    }

    /// When the next entry falls due, or a slightly earlier time when that is still far off.
    pub fn next_deadline(&mut self, now: i64) -> Option<i64> {
        loop {
            if let Some(t) = self.peek() {
                return Some(t.at);
            }
            self.prepare(now);
            if self.calendar.due.is_empty() && self.calendar.late.is_empty() {
                // Come back early enough to have the bucket sorted when its first entry is due.
                return self.calendar.next_bucket_start().map(|at| at - LOAD_AHEAD_MS);
            }
        }
    }

    /// Moves up to `max` entries due at or before `until` in flight, soonest first.
    pub fn drain(&mut self, now: i64, until: i64, max: usize, mut out: impl FnMut(u32, Row)) -> usize {
        let mut n = 0;
        while n < max {
            let Some(t) = self.peek() else {
                self.prepare(now);
                if self.calendar.due.is_empty() && self.calendar.late.is_empty() {
                    break;
                }
                continue;
            };
            if t.at > until.min(now) {
                break;
            }
            let from_due = self.calendar.due.last() == Some(&t);
            self.pop(from_due);
            let row = (t.id & (CHUNK_ROWS as u32 - 1)) as usize;
            let chunk = self.chunk_mut(t.id).expect("redeemed ticket");
            chunk.set_state(row, State::InFlight);
            let entry = chunk.row(row);
            self.pending -= 1;
            self.in_flight += 1;
            out(t.id, entry);
            n += 1;
        }
        n
    }

    /// Marks an in-flight entry as completed by the open transaction (or takes that back).
    pub fn set_settling(&mut self, id: u32, settling: bool) {
        let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
        if let Some(c) = self.chunk_mut(id) {
            c.set_state(row, if settling { State::Settling } else { State::InFlight });
        }
    }

    /// The transaction that completed this in-flight entry has committed.
    pub fn finalize(&mut self, id: u32) {
        self.in_flight -= 1;
        self.retire(id);
    }

    /// The transaction was definitely aborted: the entry is pending again.
    pub fn restore(&mut self, id: u32) {
        let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
        let chunk = self.chunk_mut(id).expect("in-flight row");
        chunk.set_state(row, State::Pending);
        let r = chunk.row(row);
        self.in_flight -= 1;
        self.pending += 1;
        self.push_ticket(id, r.dispatch_at_ms, r.source_offset);
    }

    /// Visits pending and in-flight entries in arrival order until `visit` returns false.
    pub fn unsettled<E>(&self, mut visit: impl FnMut(Row) -> Result<bool, E>) -> Result<(), E> {
        for slot in &self.chunks {
            let c = self.slab[*slot as usize].as_deref().expect("listed chunk");
            for row in c.head..c.rows() {
                if matches!(c.state(row), State::Pending | State::InFlight) && !visit(c.row(row))? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Reclaims dead rows and tickets once there are enough of them to pay for the pass.
    pub fn maintain(&mut self) {
        let live = self.pending + self.in_flight;
        if self.rows - live > DEAD_FLOOR.max(live / 2) {
            self.merge_chunks();
        }
        if self.stale > DEAD_FLOOR.max(live / 2) {
            self.purge_calendar();
        }
    }

    /// Rewrites runs of half-empty chunks into full ones. Moved rows get new ids and tickets.
    fn merge_chunks(&mut self) {
        self.counters.log_merges += 1;
        let old = std::mem::take(&mut self.chunks);
        let mut open = false; // the last listed chunk is one this pass created
        for slot in old {
            let c = self.slab[slot as usize].as_deref().expect("listed chunk");
            let movable = c.live * 2 <= c.rows()
                && (c.head..c.rows()).all(|r| matches!(c.state(r), State::Pending | State::Completed));
            if !movable {
                self.chunks.push_back(slot);
                open = false;
                continue;
            }
            let c = self.slab[slot as usize].take().expect("listed chunk");
            self.rows -= c.rows();
            if !open {
                let first = c.row(c.head);
                let fresh = Box::new(Chunk::new(first.source_offset, first.tracker_offset, first.dispatch_at_ms));
                let slot = self.insert_chunk(fresh);
                self.chunks.push_back(slot);
                open = true;
            }
            for row in c.head..c.rows() {
                if c.state(row) == State::Pending {
                    let r = c.row(row);
                    let id = self.append(r, c.times.flags(row));
                    self.stale += 1;
                    self.push_ticket(id, r.dispatch_at_ms, r.source_offset);
                }
            }
            self.free.push(slot);
        }
    }

    fn purge_calendar(&mut self) {
        self.counters.calendar_purges += 1;
        let mut cal = std::mem::replace(&mut self.calendar, Calendar::new());
        let keep = |id: u32, lo: i64, bits: u32| {
            let row = (id & (CHUNK_ROWS as u32 - 1)) as usize;
            self.chunk(id)
                .is_some_and(|c| row < c.rows() && c.state(row) == State::Pending && c.times.at(row) >> bits == lo)
        };
        for (bits, level) in
            [(FINE_BITS, &mut cal.fine), (MID_BITS, &mut cal.mid), (COARSE_BITS, &mut cal.coarse)]
        {
            level.retain(|k, ids| {
                ids.retain(|id| keep(*id, *k, bits));
                if ids.capacity() > 2 * ids.len() {
                    ids.shrink_to_fit();
                }
                !ids.is_empty()
            });
        }
        cal.due.retain(|t| self.redeem(t.id, t.at));
        cal.late.retain(|t| self.redeem(t.0.id, t.0.at));
        self.calendar = cal;
        self.stale = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(source: i64, at: i64) -> Row {
        Row { source_offset: source, tracker_offset: source * 3, dispatch_at_ms: at, clamped: source % 7 == 0 }
    }

    fn take(s: &mut Shard, now: i64, max: usize) -> Vec<(u32, Row)> {
        let mut v = Vec::new();
        s.drain(now, i64::MAX, max, |id, r| v.push((id, r)));
        v
    }

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    #[test]
    fn drains_in_deadline_then_offset_order_and_never_early() {
        let mut s = Shard::new();
        for (o, at) in [(1, 5000), (2, 3000), (3, 3000), (4, 90_000_000), (5, 5001)] {
            s.add(row(o, at));
        }
        assert!(s.next_deadline(0).unwrap() <= 3000);
        assert!(take(&mut s, 2999, 10).is_empty());
        assert_eq!(s.next_deadline(2999), Some(3000));
        let got: Vec<_> = take(&mut s, 5000, 10).iter().map(|x| x.1.source_offset).collect();
        assert_eq!(got, [2, 3, 1]);
        assert_eq!((s.pending(), s.in_flight()), (2, 3));
    }

    #[test]
    fn duplicate_add_moves_the_deadline_only() {
        let mut s = Shard::new();
        s.add(row(1, 1000));
        s.add(Row { tracker_offset: 999, ..row(1, 9000) });
        assert_eq!((s.pending(), s.counters.anomalies), (1, 1));
        assert!(take(&mut s, 8999, 10).is_empty());
        let got = take(&mut s, 9000, 10);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].1.tracker_offset, 3);
    }

    #[test]
    fn completed_entries_are_not_dispatched_and_unknown_completions_are_ignored() {
        let mut s = Shard::new();
        s.add(row(1, 10));
        s.add(row(2, 10));
        s.complete(1);
        s.complete(1);
        s.complete(77);
        assert_eq!(take(&mut s, 10, 10).iter().map(|x| x.1.source_offset).collect::<Vec<_>>(), [2]);
        s.complete(2); // in flight: ours to finish
        assert_eq!((s.in_flight(), s.counters.anomalies), (1, 1));
    }

    #[test]
    fn settling_entries_are_hidden_from_the_cursor() {
        let mut s = Shard::new();
        (1..=3).for_each(|o| s.add(row(o, o)));
        let batch = take(&mut s, 2, 10);
        s.set_settling(batch[0].0, true);
        let seen = |s: &Shard| {
            let mut v = Vec::new();
            s.unsettled(|r| { v.push(r.source_offset); Ok::<_, ()>(true) }).unwrap();
            v
        };
        assert_eq!(seen(&s), [2, 3]);
        s.finalize(batch[0].0);
        s.restore(batch[1].0);
        assert_eq!(seen(&s), [2, 3]);
        assert_eq!(take(&mut s, 2, 10)[0].1, row(2, 2));
    }

    #[test]
    fn extreme_times_and_offset_gaps() {
        let mut s = Shard::new();
        s.add(row(0, i64::MAX));
        s.add(row(1, 5));
        s.add(row(1 << 40, i64::MIN));
        s.add(row((1 << 40) + 1, 1_700_000_000_000));
        let got: Vec<_> = take(&mut s, 1_700_000_000_000, 10).iter().map(|x| x.1.source_offset).collect();
        assert_eq!(got, [1 << 40, 1, (1 << 40) + 1]);
        assert!(s.next_deadline(1_700_000_000_000).unwrap() > 1_700_000_000_000);
    }

    /// Random operations checked against a plain map, including aborts, late completions,
    /// reschedules and forced clean-up.
    #[test]
    fn matches_a_simple_model() {
        for seed in 1..=20u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let mut s = Shard::new();
            let mut model: BTreeMap<i64, Row> = BTreeMap::new();
            let mut flying: Vec<(u32, Row)> = Vec::new();
            let (mut now, mut next) = (1_700_000_000_000i64, 0i64);
            let spans = [2_000, 100_000, 90_000_000, 40_000_000_000];
            for _ in 0..30_000 {
                match rng.below(100) {
                    0..=54 => {
                        next += 1 + rng.below(3) as i64;
                        let span = spans[rng.below(4) as usize];
                        let r = row(next, now - 500 + rng.below(span) as i64);
                        s.add(r);
                        model.insert(next, r);
                    }
                    55..=74 => {
                        let o = rng.below(next as u64 + 1) as i64;
                        if !flying.iter().any(|f| f.1.source_offset == o) {
                            s.complete(o);
                            model.remove(&o);
                        }
                    }
                    75..=79 => {
                        let o = rng.below(next as u64 + 1) as i64;
                        if model.contains_key(&o) && !flying.iter().any(|f| f.1.source_offset == o) {
                            let at = now + rng.below(100_000) as i64;
                            s.add(Row { dispatch_at_ms: at, ..row(o, 0) });
                            model.get_mut(&o).unwrap().dispatch_at_ms = at;
                        }
                    }
                    80..=89 => {
                        now += rng.below(3_000) as i64;
                        let max = rng.below(50) as usize;
                        let got = take(&mut s, now, max);
                        let mut want: Vec<_> = model
                            .values()
                            .filter(|r| r.dispatch_at_ms <= now && !flying.iter().any(|f| f.1.source_offset == r.source_offset))
                            .copied()
                            .collect();
                        want.sort_by_key(|r| (r.dispatch_at_ms, r.source_offset));
                        want.truncate(max);
                        assert_eq!(got.iter().map(|g| g.1).collect::<Vec<_>>(), want);
                        flying.extend(got);
                    }
                    90..=96 => {
                        for (id, r) in flying.drain(..) {
                            if rng.below(3) == 0 {
                                s.restore(id);
                            } else {
                                s.finalize(id);
                                model.remove(&r.source_offset);
                            }
                        }
                    }
                    97 => s.merge_chunks(),
                    98 => s.purge_calendar(),
                    _ => s.maintain(),
                }
            }
            assert_eq!(s.pending() + s.in_flight(), model.len());
            let mut seen = Vec::new();
            s.unsettled(|r| { seen.push(r); Ok::<_, ()>(true) }).unwrap();
            assert_eq!(seen, model.values().copied().collect::<Vec<_>>(), "seed {seed}");
        }
    }

    #[test]
    fn clean_up_bounds_dead_rows_behind_a_long_delay() {
        let mut s = Shard::new();
        let n = 2_000_000;
        for o in 0..n {
            let long = o % 1000 == 0;
            s.add(row(o, if long { 80_000_000 } else { o / 100 }));
            if o % 5000 == 4999 {
                let batch = take(&mut s, o / 100, 10_000);
                batch.iter().for_each(|b| s.finalize(b.0));
                s.maintain();
            }
        }
        assert!(s.pending() <= n as usize / 1000 + 200);
        assert!(s.bytes() < 4_000_000, "{} bytes", s.bytes());
        assert!(s.counters.log_merges > 0);
    }

    #[test]
    fn footprint_per_pending_entry() {
        let mut rng = Rng(42);
        for (label, spread) in [("random over a day", 86_400_000), ("one fixed delay", 1)] {
            let mut s = Shard::new();
            let n = 1_000_000i64;
            for o in 0..n {
                let at = 1_700_000_000_000 + o / 100 + rng.below(spread) as i64;
                s.add(Row { source_offset: o, tracker_offset: o + o / 2000 * 2, dispatch_at_ms: at, clamped: false });
            }
            let per = s.bytes() as f64 / n as f64;
            println!("{label}: {per:.2} bytes per entry");
            assert!(per < 24.0, "{label}: {per}");
        }
    }
}
