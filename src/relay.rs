//! Building outgoing records: relays to the destination, DLQ copies and loss notices.

use crate::config::{Config, LossPolicy, RelayPartitioning, RelayTimestamp};
use crate::headers::{self, reason};
use crate::kafka::{HeaderView, Headers};
use crate::metrics::{Counter, Registry};
use crate::txn::{Failure, Outgoing, Target, Txn};
use crate::util::json_string;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

/// A record read from the source topic.
#[derive(Clone, Copy)]
pub struct Source<'a> {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: Option<i64>,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub headers: Option<HeaderView<'a>>,
}

/// Where a source record is.
pub type Coord = (i32, i64);

/// How a record that the destination refused is handled from now on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    /// One of several records in a refused batch. Sent alone next time, to learn which it was.
    Suspect,
    Dlq(String),
    Drop,
}

/// What became of a source record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Relayed,
    Dlq,
    Dropped,
}

pub struct Relay {
    source_topic: String,
    stamp: bool,
    timestamp: RelayTimestamp,
    partitioning: RelayPartitioning,
    on_unrelayable: LossPolicy,
    refused: HashMap<Coord, Route>,
    registry: Arc<Registry>,
    dlq_refused: Arc<Counter>,
    /// What the open transaction did, to be reported once it has committed.
    notes: RefCell<Vec<Note>>,
}

enum Note {
    Dlq(&'static str),
    Dropped(Coord),
}

impl Relay {
    pub fn new(config: &Config, registry: Arc<Registry>) -> Self {
        let r = &config.route;
        let dlq_refused = registry.counter(
            "cesium_unrelayable_dlq_rejected",
            "Records dropped because even their DLQ copy was refused.",
            &[],
        );
        Relay {
            source_topic: r.source.clone(),
            stamp: config.stamp_provenance,
            timestamp: r.timestamp,
            partitioning: r.partitioning,
            on_unrelayable: r.on_unrelayable,
            refused: HashMap::new(),
            registry,
            dlq_refused,
            notes: RefCell::default(),
        }
    }

    pub fn count_dlq(&self, reason: &str, n: u64) {
        if n > 0 {
            self.registry.counter("cesium_dlq_records", "Records sent to the DLQ.", &[("reason", reason)]).add(n);
        }
    }

    /// True while a refused batch is being taken apart. Batches should be small meanwhile.
    pub fn careful(&self) -> bool {
        self.refused.values().any(|r| *r == Route::Suspect)
    }

    pub fn route(&self, at: Coord) -> Option<&Route> {
        if self.refused.is_empty() { None } else { self.refused.get(&at) }
    }

    /// Sends a record to the destination, or wherever it goes if the destination cannot take it.
    /// `scheduled` holds the dispatch time and whether it was clamped.
    pub fn relay(&self, txn: &Txn, s: Source<'_>, now: i64, scheduled: Option<(i64, bool)>, index: usize) -> Result<Outcome, Failure> {
        let at = (s.partition, s.offset);
        let alone = match self.route(at) {
            Some(Route::Dlq(detail)) => {
                let detail = detail.clone();
                return self.dlq(txn, s, reason::UNRELAYABLE, &detail, now, index);
            }
            Some(Route::Drop) => return Ok(Outcome::Dropped),
            Some(Route::Suspect) => true,
            None => false,
        };
        let clamped = scheduled.is_some_and(|(_, clamped)| clamped);
        let mut out = s.headers.map(HeaderView::to_owned);
        if let Some(h) = &mut out {
            h.remove(headers::DELAY_MS);
            h.remove(headers::DELIVER_AT);
        }
        if clamped || self.stamp {
            let h = out.get_or_insert_with(|| Headers::new(8));
            if clamped {
                h.add(headers::CLAMPED, b"true");
            }
            if self.stamp {
                self.stamp(h, &s, now);
                if let Some((at, _)) = scheduled {
                    h.add(headers::SCHEDULED_FOR, at.to_string().as_bytes());
                }
            }
        }
        let record = Outgoing {
            partition: match self.partitioning {
                RelayPartitioning::ByKey => None,
                RelayPartitioning::SourcePartition => Some(s.partition),
            },
            key: s.key,
            value: s.value,
            timestamp: match self.timestamp {
                RelayTimestamp::Dispatch => Some(now),
                RelayTimestamp::Source => s.timestamp,
            },
            headers: out,
        };
        if alone {
            txn.settle()?;
        }
        if txn.send(Target::Destination, record, index)? {
            if alone {
                txn.settle()?;
            }
            return Ok(Outcome::Relayed);
        }
        let detail = "larger than the producer's max.request.size";
        match self.on_unrelayable {
            LossPolicy::Dlq => self.dlq(txn, s, reason::UNRELAYABLE, detail, now, index),
            LossPolicy::Drop => Ok(Outcome::Dropped),
            LossPolicy::Fail => Err(self.refuse_to_continue(at, detail)),
        }
    }

    /// Copies a record to the DLQ with the reason. One that is too large even for that is dropped,
    /// loudly: nothing else would let its partition move again.
    pub fn dlq(&self, txn: &Txn, s: Source<'_>, reason: &'static str, detail: &str, now: i64, index: usize) -> Result<Outcome, Failure> {
        let at = (s.partition, s.offset);
        let mut h = s.headers.map_or_else(|| Headers::new(8), HeaderView::to_owned);
        h.add(headers::ERROR_REASON, reason.as_bytes());
        h.add(headers::ERROR_DETAIL, detail.as_bytes());
        self.stamp(&mut h, &s, now);
        let record = Outgoing { partition: None, key: s.key, value: s.value, timestamp: Some(now), headers: Some(h) };
        if txn.send(Target::Dlq, record, index)? {
            self.notes.borrow_mut().push(Note::Dlq(reason));
            return Ok(Outcome::Dlq);
        }
        self.notes.borrow_mut().push(Note::Dropped(at));
        Ok(Outcome::Dropped)
    }

    /// Tells the DLQ about a payload that expired before its dispatch time.
    pub fn loss_notice(&self, txn: &Txn, at: Coord, scheduled_for: i64, now: i64) -> Result<(), Failure> {
        let mut json = String::from("{\"v\":1,\"sourceTopic\":");
        json_string(&mut json, &self.source_topic);
        json += &format!(
            ",\"sourcePartition\":{},\"sourceOffset\":{},\"scheduledFor\":{scheduled_for},\"detectedAt\":{now},\"reason\":\"{}\"}}",
            at.0,
            at.1,
            reason::PAYLOAD_EXPIRED
        );
        let mut h = Headers::new(1);
        h.add(headers::ERROR_REASON, reason::PAYLOAD_EXPIRED.as_bytes());
        let record = Outgoing { partition: None, key: None, value: Some(json.as_bytes()), timestamp: Some(now), headers: Some(h) };
        if !txn.send(Target::Dlq, record, crate::txn::NO_INDEX)? {
            return Err(Failure::fatal("a payload-expired notice exceeds the producer's max.request.size"));
        }
        Ok(())
    }

    fn stamp(&self, h: &mut Headers, s: &Source<'_>, now: i64) {
        h.add(headers::RELAYED_AT, now.to_string().as_bytes());
        h.add(headers::SOURCE_TOPIC, self.source_topic.as_bytes());
        h.add(headers::SOURCE_PARTITION, s.partition.to_string().as_bytes());
        h.add(headers::SOURCE_OFFSET, s.offset.to_string().as_bytes());
        if let Some(ts) = s.timestamp {
            h.add(headers::SOURCE_TIMESTAMP, ts.to_string().as_bytes());
        }
    }

    /// Call before each transaction.
    pub fn begin(&self) {
        self.notes.borrow_mut().clear();
    }

    /// Reports what the transaction did, now that it has committed.
    pub fn committed(&self) {
        for note in self.notes.borrow_mut().drain(..) {
            match note {
                Note::Dlq(reason) => self.count_dlq(reason, 1),
                Note::Dropped(at) => self.dropped(at, "larger than the producer's max.request.size"),
            }
        }
    }

    /// Decides the future of records a broker refused. Fails if the policy is FAIL.
    pub fn refused(&mut self, hits: &[(Coord, String)]) -> Result<(), Failure> {
        // One verdict can cover a whole batch, so only a lone hit is certain.
        let certain = hits.len() == 1;
        for (at, detail) in hits {
            let next = match self.refused.get(at) {
                None | Some(Route::Suspect) if !certain => Route::Suspect,
                None | Some(Route::Suspect) => match self.on_unrelayable {
                    LossPolicy::Fail => return Err(self.refuse_to_continue(*at, detail)),
                    LossPolicy::Dlq => Route::Dlq(detail.clone()),
                    LossPolicy::Drop => Route::Drop,
                },
                // The broker refused the DLQ copy as well.
                Some(_) => {
                    self.dropped(*at, detail);
                    Route::Drop
                }
            };
            self.refused.insert(*at, next);
        }
        log::warn!("the broker refused {} record(s) for good (route.relay.on-unrelayable={:?}); aborted, and routing them on the retry", hits.len(), self.on_unrelayable);
        Ok(())
    }

    fn refuse_to_continue(&self, (partition, offset): Coord, detail: &str) -> Failure {
        Failure::fatal(format!(
            "route.relay.on-unrelayable=FAIL: source {}-{partition}@{offset} cannot be relayed: {detail}",
            self.source_topic
        ))
    }

    fn dropped(&self, (partition, offset): Coord, detail: &str) {
        self.dlq_refused.add(1);
        log::error!("DROPPED source {}-{partition}@{offset}: neither the destination nor the DLQ can take it ({detail})", self.source_topic);
    }

    /// Forgets records that have been dealt with.
    pub fn settled(&mut self, done: impl Fn(Coord) -> bool) {
        if !self.refused.is_empty() {
            self.refused.retain(|at, _| !done(*at));
        }
    }
}
