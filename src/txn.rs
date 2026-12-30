//! One loop's transactional producer: records and consumer offsets commit together or not at all.

use crate::crash;
use crate::kafka::props::Settings;
use crate::kafka::{Error, GroupMetadata, Headers, Offset, Producer, Record, Topic, code};
use crate::metrics::{Counter, Histogram, Registry};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Why a step of a loop did not succeed.
#[derive(Debug)]
pub enum Failure {
    /// Only an operator or a restart can help: the process exits.
    Fatal(String),
    /// Nothing was committed. Trying again later may work.
    Retry { cause: String, detail: String },
    /// The commit may or may not have happened. Only the committed offsets can tell.
    InDoubt { cause: String, detail: String },
    /// A broker refused these records for good. Nothing was committed.
    Rejected(Vec<Rejected>),
}

/// A refused record, by the index it was sent with.
#[derive(Debug, Clone)]
pub struct Rejected {
    pub index: usize,
    pub detail: String,
}

impl Failure {
    pub fn fatal(text: impl Into<String>) -> Self {
        Failure::Fatal(text.into())
    }

    /// Classifies an error from any client call other than a commit.
    pub fn of(what: &str, e: &Error) -> Self {
        let detail = format!("{what}: {e}");
        if is_fatal(e) { Failure::Fatal(detail) } else { Failure::Retry { cause: cause(e), detail } }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Failure::Fatal(d) | Failure::Retry { detail: d, .. } | Failure::InDoubt { detail: d, .. } => f.write_str(d),
            Failure::Rejected(r) => write!(f, "{} record(s) refused by the broker", r.len()),
        }
    }
}

fn cause(e: &Error) -> String {
    e.name().trim_start_matches('_').to_ascii_lowercase()
}

/// Fenced by a newer instance, not permitted, or not supported: retrying is pointless or harmful.
pub fn is_fatal(e: &Error) -> bool {
    e.fatal
        || e.is_authorization()
        || matches!(e.code, code::FATAL | code::FENCED_INSTANCE_ID | code::UNSUPPORTED_VERSION | code::AUTHENTICATION)
}

fn is_permanent_rejection(code: i32) -> bool {
    matches!(code, code::MSG_SIZE_TOO_LARGE | code::INVALID_RECORD | code::INVALID_TIMESTAMP)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Destination,
    Dlq,
    Tracker,
}

#[derive(Clone, Debug)]
pub struct Topics {
    pub destination: String,
    pub dlq: Option<String>,
    pub tracker: String,
}

/// A record to send. `partition: None` leaves the choice to the partitioner.
pub struct Outgoing<'a> {
    pub partition: Option<i32>,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub timestamp: Option<i64>,
    pub headers: Option<Headers>,
}

/// The index for records that belong to no single source record.
pub const NO_INDEX: usize = u32::MAX as usize - 1;

struct Live {
    // Topics drop before the producer they came from.
    destination: Topic,
    dlq: Option<Topic>,
    tracker: Topic,
    producer: Producer,
}

pub struct Txn {
    name: &'static str,
    settings: Settings,
    topics: Topics,
    /// `None` after the last one became unusable, until `ensure` replaces it.
    live: Option<Live>,
    open: bool,
    sequence: u32,
    timeout: Duration,
    attempts: u32,
    after_offsets: &'static str,
    after_commit: &'static str,
    registry: Arc<Registry>,
    committed: Arc<Counter>,
    commit_time: Arc<Histogram>,
}

impl Txn {
    pub fn new(
        name: &'static str,
        settings: Settings,
        topics: Topics,
        timeout: Duration,
        attempts: u32,
        crash_points: (&'static str, &'static str),
        registry: Arc<Registry>,
    ) -> Self {
        let committed = result_counter(&registry, name, "committed", "none");
        let commit_time =
            registry.histogram("cesium_txn_commit_seconds", "Time to commit a transaction, per attempt.", &[("loop", name)]);
        Txn {
            name,
            settings,
            topics,
            live: None,
            open: false,
            sequence: 0,
            timeout: timeout.clamp(Duration::from_secs(1), Duration::from_secs(60)),
            attempts,
            after_offsets: crash_points.0,
            after_commit: crash_points.1,
            registry,
            committed,
            commit_time,
        }
    }

    pub fn has_dlq(&self) -> bool {
        self.topics.dlq.is_some()
    }

    /// Makes sure there is a usable producer. A new one fences its predecessor and settles any
    /// transaction that one left open, so after this returns the committed offsets are final.
    pub fn ensure(&mut self) -> Result<(), Failure> {
        if self.live.is_some() {
            return Ok(());
        }
        let create = || {
            let producer = Producer::new(&self.settings)?;
            let live = Live {
                destination: producer.topic(&self.topics.destination)?,
                dlq: self.topics.dlq.as_deref().map(|t| producer.topic(t)).transpose()?,
                tracker: producer.topic(&self.topics.tracker)?,
                producer,
            };
            live.producer.init_transactions(self.timeout)?;
            Ok(live)
        };
        self.live = Some(create().map_err(|e| Failure::of("starting the transactional producer", &e))?);
        Ok(())
    }

    /// Drops the producer. The next `ensure` creates another.
    pub fn discard(&mut self) {
        self.live = None;
        self.open = false;
    }

    pub fn begin(&mut self) -> Result<(), Failure> {
        self.ensure()?;
        let live = self.live.as_ref().expect("ensured");
        live.producer.take_failures();
        if let Err(e) = live.producer.begin() {
            let failure = Failure::of("beginning a transaction", &e);
            self.discard();
            return Err(failure);
        }
        self.sequence = self.sequence.wrapping_add(1);
        self.open = true;
        Ok(())
    }

    /// Queues a record. Returns false if it is larger than this client may send, which leaves the
    /// transaction intact.
    pub fn send(&self, target: Target, r: Outgoing<'_>, index: usize) -> Result<bool, Failure> {
        let live = self.live.as_ref().expect("open transaction");
        let topic = match target {
            Target::Destination => &live.destination,
            Target::Dlq => live.dlq.as_ref().ok_or_else(|| Failure::fatal("no DLQ topic is configured"))?,
            Target::Tracker => &live.tracker,
        };
        let record = Record {
            topic,
            partition: r.partition,
            key: r.key,
            value: r.value,
            timestamp: r.timestamp,
            headers: r.headers,
            tag: (self.sequence as usize) << 32 | (index + 1),
        };
        match live.producer.send(record, self.timeout) {
            Ok(()) => Ok(true),
            Err(e) if e.code == code::MSG_SIZE_TOO_LARGE => Ok(false),
            Err(e) => Err(Failure::of("sending a record", &e)),
        }
    }

    /// Waits for everything sent so far. Used to give a suspect record a batch of its own.
    pub fn settle(&self) -> Result<(), Failure> {
        let producer = &self.live.as_ref().expect("open transaction").producer;
        let started = Instant::now();
        let mut flushed;
        // Once a record has failed, those not sent yet never will be. The ones on their way get a
        // moment, because each may bring its own verdict.
        let mut until = self.timeout;
        loop {
            flushed = producer.flush(Duration::from_millis(50));
            if producer.has_failures() {
                until = until.min(started.elapsed() + Duration::from_millis(150));
            }
            if flushed.is_ok() || started.elapsed() >= until {
                break;
            }
        }
        let failures = producer.take_failures();
        let current = |tag: usize| (tag >> 32) as u32 == self.sequence;
        if let Some(first) = failures.iter().find(|f| current(f.tag)) {
            let rejected = failures.iter().filter(|f| current(f.tag) && is_permanent_rejection(f.code));
            let rejected: Vec<_> = rejected
                .map(|f| Rejected { index: (f.tag & 0xFFFF_FFFF) - 1, detail: Error::from_code(f.code).to_string() })
                .filter(|r| r.index != NO_INDEX)
                .collect();
            if !rejected.is_empty() {
                return Err(Failure::Rejected(rejected));
            }
            return Err(Failure::of("delivering a record", &Error::from_code(first.code)));
        }
        flushed.map_err(|e| Failure::of("waiting for delivery", &e))
    }

    /// Commits the records sent since `begin` together with the offsets.
    pub fn commit(&mut self, topic: &str, offsets: &[Offset], group: Option<GroupMetadata>) -> Result<(), Failure> {
        let Some(group) = group else {
            let detail = "not a member of the consumer group right now".to_owned();
            return Err(Failure::Retry { cause: "not_in_group".into(), detail });
        };
        let producer = &self.live.as_ref().expect("open transaction").producer;
        let started = Instant::now();
        while let Err(e) = producer.send_offsets(topic, offsets.iter().cloned(), &group, self.timeout) {
            if !e.retriable || started.elapsed() >= self.timeout {
                // A refused record makes this call fail too, and is the better explanation.
                self.settle()?;
                return Err(Failure::of("adding offsets to the transaction", &e));
            }
        }
        self.settle()?;
        crash::point(self.after_offsets);
        self.resolve_commit()?;
        crash::point(self.after_commit);
        self.open = false;
        self.committed.add(1);
        Ok(())
    }

    fn resolve_commit(&self) -> Result<(), Failure> {
        let producer = &self.live.as_ref().expect("open transaction").producer;
        let mut attempt = 1;
        loop {
            let started = Instant::now();
            let result = producer.commit(self.timeout);
            self.commit_time.record_ms(started.elapsed().as_millis() as u64);
            let Err(e) = result else { return Ok(()) };
            let detail = format!("committing the transaction (attempt {attempt}): {e}");
            if is_fatal(&e) {
                return Err(Failure::Fatal(detail));
            }
            // Every record had been delivered, so what failed is the commit request itself. Only
            // an answer from the broker proves that it did not happen, and once an attempt has
            // timed out a later refusal may be about a transaction that did commit.
            let local = matches!(
                e.code,
                code::TIMED_OUT | code::TIMED_OUT_QUEUE | code::MSG_TIMED_OUT | code::TRANSPORT | code::OUTDATED | code::STATE
            );
            if e.code == code::TRANSACTION_ABORTABLE || (e.abortable && !local && attempt == 1) {
                return Err(Failure::Retry { cause: cause(&e), detail });
            }
            if !e.retriable || attempt >= self.attempts {
                let cause = if e.code == code::TIMED_OUT { "commit_timeout".into() } else { cause(&e) };
                return Err(Failure::InDoubt { cause, detail });
            }
            log::warn!("{detail}; asking again for a definite outcome");
            attempt += 1;
        }
    }

    /// Aborts the open transaction, if any, and counts it. `replace` also retires the producer,
    /// which is needed after a broker refused a record: its sequence numbers no longer line up.
    pub fn abort(&mut self, cause: &str, replace: bool) {
        if self.open {
            self.open = false;
            result_counter(&self.registry, self.name, "aborted", cause).add(1);
            let result = self.live.as_ref().expect("open transaction").producer.abort(self.timeout);
            if let Err(e) = &result {
                log::warn!("aborting the transaction: {e}; replacing the producer, which aborts it too");
            }
            if replace || result.is_err() {
                self.discard();
            }
        }
    }

    /// Counts a commit with an unknown outcome and retires the producer.
    pub fn in_doubt(&mut self, cause: &str) {
        result_counter(&self.registry, self.name, "in_doubt", cause).add(1);
        self.discard();
    }
}

fn result_counter(registry: &Registry, name: &str, result: &str, cause: &str) -> Arc<Counter> {
    let labels = [("loop", name), ("result", result), ("cause", cause)];
    registry.counter("cesium_transactions", "Transactions by outcome.", &labels)
}
