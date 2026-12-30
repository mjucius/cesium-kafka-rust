//! One owned tracker partition: the entries read from it so far and the cursor that would restore
//! them.

use super::index::Shard;
use super::sidecar::{self, Binding, Cursor, Encoder, Entry};
use super::wire::Decoded;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// The starting point is not known yet. Records from the topic are ignored.
    Assigned,
    /// Replaying up to the end offset seen at takeover. An entry read so far may have been
    /// completed further on, so nothing is dispatched yet.
    Recovering { barrier: i64 },
    Active,
}

pub struct Replica {
    pub index: Shard,
    pub phase: Phase,
    /// The next tracker offset to read.
    pub position: i64,
    /// The last cursor known to be committed.
    pub safe: Cursor,
    /// Entries carried by the last computed cursor.
    pub pinned: usize,
}

impl Default for Replica {
    fn default() -> Self {
        Replica { index: Shard::new(), phase: Phase::Assigned, position: 0, safe: Cursor::default(), pinned: 0 }
    }
}

impl Replica {
    pub fn resident(&self) -> usize {
        self.index.pending() + self.index.in_flight()
    }

    /// Starts over from a committed cursor. An error means that the cursor cannot be trusted.
    pub fn recover(&mut self, cursor: Cursor, barrier: i64, live: &Binding) -> Result<(), String> {
        let mut index = Shard::new();
        if !cursor.metadata.is_empty() {
            let (binding, entries) = sidecar::decode(&cursor.metadata)?;
            if binding != *live {
                return Err(format!(
                    "the committed cursor belongs to {}, but the live topics are {}; \
                     payloads must never be read from a different source topic",
                    describe(&binding),
                    describe(live)
                ));
            }
            for e in entries {
                if e.tracker_offset >= cursor.offset {
                    return Err(format!(
                        "the committed cursor at {} carries an entry from offset {}, which is not before it",
                        cursor.offset, e.tracker_offset
                    ));
                }
                index.add(super::index::Row {
                    source_offset: e.source_offset,
                    tracker_offset: e.tracker_offset,
                    dispatch_at_ms: e.dispatch_at_ms,
                    clamped: e.clamped,
                });
            }
        }
        self.pinned = index.pending();
        self.index = index;
        self.phase = Phase::Recovering { barrier };
        self.position = cursor.offset;
        self.safe = cursor;
        self.promote();
        Ok(())
    }

    pub fn apply(&mut self, decoded: &Decoded, tracker_offset: i64) {
        match *decoded {
            Decoded::Add { source_offset, dispatch_at_ms, clamped } => {
                self.index.add(super::index::Row { source_offset, tracker_offset, dispatch_at_ms, clamped });
            }
            Decoded::Complete { source_offset } | Decoded::CompleteUnknownReason { source_offset, .. } => {
                self.index.complete(source_offset);
            }
            Decoded::Cancel | Decoded::Invalid(_) => {}
        }
        self.advance(tracker_offset + 1);
    }

    /// Notes that everything before `position` has been read.
    pub fn advance(&mut self, position: i64) {
        self.position = self.position.max(position);
        self.promote();
    }

    fn promote(&mut self) {
        if matches!(self.phase, Phase::Recovering { barrier } if self.position >= barrier) {
            self.phase = Phase::Active;
        }
    }

    pub fn remaining(&self) -> i64 {
        match self.phase {
            Phase::Recovering { barrier } => (barrier - self.position).max(0),
            _ => 0,
        }
    }

    /// The cursor to commit now, without the entries that the open transaction settles. An error
    /// describes a broken invariant; committing `safe` again is then correct, only slower to
    /// recover from.
    pub fn cursor(&mut self, binding: &Binding, budget: usize) -> Result<Cursor, String> {
        let mut encoder = Encoder::new(binding, budget)?;
        self.index.unsettled(|r| {
            encoder.offer(Entry {
                tracker_offset: r.tracker_offset,
                source_offset: r.source_offset,
                dispatch_at_ms: r.dispatch_at_ms,
                clamped: r.clamped,
            })
        })?;
        let (cursor, pinned) = encoder.finish(self.position);
        if cursor.offset < self.safe.offset {
            return Err(format!("the new cursor {} is behind the committed one {}", cursor.offset, self.safe.offset));
        }
        self.pinned = pinned;
        Ok(cursor)
    }
}

fn describe(b: &Binding) -> String {
    format!("cluster {} source topic id {} tracker topic id {}", b.cluster_id, b.source_topic_id, b.tracker_topic_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::Uuid;

    fn binding() -> Binding {
        Binding { cluster_id: "c".into(), source_topic_id: Uuid([1; 16]), tracker_topic_id: Uuid([2; 16]) }
    }
    fn add(source_offset: i64, at: i64) -> Decoded {
        Decoded::Add { source_offset, dispatch_at_ms: at, clamped: source_offset % 2 == 0 }
    }

    #[test]
    fn a_cursor_restores_what_was_pending() {
        let mut a = Replica::default();
        a.recover(Cursor { offset: 5, metadata: String::new() }, 5, &binding()).unwrap();
        assert_eq!(a.phase, Phase::Active);
        for i in 0..100 {
            a.apply(&add(i, 1_000 + i), 5 + i);
        }
        a.apply(&Decoded::Complete { source_offset: 3 }, 105);
        let cursor = a.cursor(&binding(), 1_024).unwrap();
        assert!(cursor.offset > 5 && cursor.offset < 105, "a small budget carries only the oldest: {}", cursor.offset);

        let mut b = Replica::default();
        b.recover(cursor.clone(), 106, &binding()).unwrap();
        assert_eq!(b.phase, Phase::Recovering { barrier: 106 });
        for i in cursor.offset..105 {
            b.apply(&add(i - 5, 1_000 + i - 5), i);
        }
        assert_ne!(b.phase, Phase::Active);
        b.apply(&Decoded::Complete { source_offset: 3 }, 105);
        assert_eq!(b.phase, Phase::Active);
        let drained = |r: &mut Replica| {
            let mut v = Vec::new();
            r.index.drain(10_000, 10_000, 1_000, |_, row| v.push(row));
            v
        };
        let (x, y) = (drained(&mut a), drained(&mut b));
        assert_eq!(x.len(), 99);
        assert_eq!(x, y);
    }

    #[test]
    fn untrustworthy_cursors_are_refused() {
        let mut a = Replica::default();
        a.recover(Cursor::default(), 0, &binding()).unwrap();
        a.apply(&add(0, 1), 0);
        let good = a.cursor(&binding(), 1_024).unwrap();
        let mut other = binding();
        other.tracker_topic_id = Uuid([9; 16]);
        assert!(Replica::default().recover(good.clone(), 1, &other).is_err());
        assert!(Replica::default().recover(Cursor { offset: 0, ..good.clone() }, 1, &binding()).is_err());
        assert!(Replica::default().recover(Cursor { offset: 1, metadata: "%".into() }, 1, &binding()).is_err());
        a.safe = Cursor { offset: 50, metadata: String::new() };
        assert!(a.cursor(&binding(), 1_024).is_err());
    }
}
