//! The cursor sidecar: the oldest pending entries, packed into the dispatch group's offset
//! metadata, so the committed offset can move past them. Byte-compatible with the Java
//! implementation, so either version can recover from the other's cursor.
//!
//! Layout before Base64: `version, cluster id length, cluster id, source topic id, tracker topic id`,
//! then per entry varint deltas of tracker offset, source offset and zigzag dispatch time, and flags.

use super::wire::FLAG_CLAMPED;
use crate::util::{B64, Uuid};
use base64::Engine;

const VERSION: u8 = 1;

/// The cluster and topics a cursor belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub cluster_id: String,
    pub source_topic_id: Uuid,
    pub tracker_topic_id: Uuid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub tracker_offset: i64,
    pub source_offset: i64,
    pub dispatch_at_ms: i64,
    pub clamped: bool,
}

/// A committed (or to be committed) position with its encoded sidecar.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub offset: i64,
    pub metadata: String,
}

pub struct Encoder {
    buf: Vec<u8>,
    limit: usize,
    count: usize,
    last: Option<Entry>,
    /// Tracker offset of the first entry that did not fit.
    overflow: Option<i64>,
}

impl Encoder {
    /// `budget` counts Base64 characters.
    pub fn new(binding: &Binding, budget: usize) -> Result<Self, String> {
        let cluster = binding.cluster_id.as_bytes();
        let limit = 3 * budget / 4;
        if cluster.len() > 255 || 34 + cluster.len() > limit {
            return Err(format!(
                "sidecar budget {budget} bytes cannot fit the identity header; raise dispatch.cursor.sidecar-max-bytes"
            ));
        }
        let mut buf = Vec::with_capacity(limit);
        buf.extend([VERSION, cluster.len() as u8]);
        buf.extend(cluster);
        buf.extend(binding.source_topic_id.0);
        buf.extend(binding.tracker_topic_id.0);
        Ok(Encoder { buf, limit, count: 0, last: None, overflow: None })
    }

    /// Adds the next pending entry in tracker order. Returns `Ok(false)` once the budget is spent.
    pub fn offer(&mut self, e: Entry) -> Result<bool, String> {
        if self.overflow.is_some() {
            return Ok(false);
        }
        let (tracker, source, at) = match self.last {
            None if e.tracker_offset < 0 || e.source_offset < 0 => {
                return Err(format!("pending entry has a negative offset: {e:?}"));
            }
            None => (e.tracker_offset, e.source_offset, e.dispatch_at_ms),
            Some(p) => {
                let d = (e.tracker_offset - p.tracker_offset, e.source_offset - p.source_offset);
                if d.0 <= 0 || d.1 <= 0 {
                    return Err(format!("pending entries out of order: {p:?} then {e:?}"));
                }
                (d.0, d.1, e.dispatch_at_ms.wrapping_sub(p.dispatch_at_ms))
            }
        };
        let start = self.buf.len();
        put_varint(&mut self.buf, tracker as u64);
        put_varint(&mut self.buf, source as u64);
        put_varint(&mut self.buf, ((at << 1) ^ (at >> 63)) as u64);
        self.buf.push(if e.clamped { FLAG_CLAMPED } else { 0 });
        if self.buf.len() > self.limit {
            self.buf.truncate(start);
            self.overflow = Some(e.tracker_offset);
            return Ok(false);
        }
        self.last = Some(e);
        self.count += 1;
        Ok(true)
    }

    /// The cursor: `position` when every pending entry fit, otherwise the first one that did not.
    pub fn finish(self, position: i64) -> (Cursor, usize) {
        let cursor = Cursor { offset: self.overflow.unwrap_or(position), metadata: B64.encode(&self.buf) };
        (cursor, self.count)
    }
}

pub fn decode(metadata: &str) -> Result<(Binding, Vec<Entry>), String> {
    let raw = B64.decode(metadata).map_err(|e| format!("cursor sidecar is not valid Base64: {e}"))?;
    let [version, cluster_len, rest @ ..] = raw.as_slice() else {
        return Err(format!("cursor sidecar truncated: {} byte(s)", raw.len()));
    };
    if *version != VERSION {
        return Err(format!(
            "unknown cursor sidecar version 0x{version:02X}; a newer cesium may have committed this cursor"
        ));
    }
    let n = usize::from(*cluster_len);
    if rest.len() < n + 32 {
        return Err("cursor sidecar truncated inside the identity header".into());
    }
    let binding = Binding {
        cluster_id: String::from_utf8_lossy(&rest[..n]).into_owned(),
        source_topic_id: Uuid(rest[n..n + 16].try_into().expect("length checked")),
        tracker_topic_id: Uuid(rest[n + 16..n + 32].try_into().expect("length checked")),
    };
    let mut buf = &rest[n + 32..];
    let mut entries: Vec<Entry> = Vec::new();
    while !buf.is_empty() {
        let tracker = get_varint(&mut buf)? as i64;
        let source = get_varint(&mut buf)? as i64;
        let zigzag = get_varint(&mut buf)?;
        let at = (zigzag >> 1) as i64 ^ -((zigzag & 1) as i64);
        let (flags, rest) = buf.split_first().ok_or("cursor sidecar truncated before an entry's flags")?;
        buf = rest;
        let clamped = flags & FLAG_CLAMPED != 0;
        let entry = match entries.last() {
            None if tracker < 0 || source < 0 => return Err("cursor sidecar entry has a negative offset".into()),
            None => Entry { tracker_offset: tracker, source_offset: source, dispatch_at_ms: at, clamped },
            Some(_) if tracker <= 0 || source <= 0 => {
                return Err("cursor sidecar entries are not strictly increasing".into());
            }
            Some(p) => Entry {
                tracker_offset: p.tracker_offset.checked_add(tracker).ok_or("cursor sidecar offset overflow")?,
                source_offset: p.source_offset.checked_add(source).ok_or("cursor sidecar offset overflow")?,
                dispatch_at_ms: p.dispatch_at_ms.wrapping_add(at),
                clamped,
            },
        };
        entries.push(entry);
    }
    Ok((binding, entries))
}

fn put_varint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push(v as u8 | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn get_varint(buf: &mut &[u8]) -> Result<u64, String> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let (b, rest) = buf.split_first().ok_or("cursor sidecar truncated inside a varint")?;
        *buf = rest;
        if shift == 63 && b & 0x7E != 0 {
            break;
        }
        v |= u64::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err("cursor sidecar varint overflows 64 bits".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> Binding {
        Binding { cluster_id: "c1".into(), source_topic_id: Uuid::from_bits(1, 2), tracker_topic_id: Uuid::from_bits(3, 4) }
    }
    fn e(t: i64, s: i64, at: i64, clamped: bool) -> Entry {
        Entry { tracker_offset: t, source_offset: s, dispatch_at_ms: at, clamped }
    }

    #[test]
    fn round_trips() {
        let entries = [e(0, 5, 1_700_000_000_000, false), e(300, 6, 1_600_000_000_000, true), e(i64::MAX - 1, 1 << 40, i64::MAX, false)];
        let mut enc = Encoder::new(&binding(), 3072).unwrap();
        for x in entries {
            assert!(enc.offer(x).unwrap());
        }
        let (cursor, n) = enc.finish(77);
        assert_eq!((cursor.offset, n), (77, 3));
        assert_eq!(decode(&cursor.metadata).unwrap(), (binding(), entries.to_vec()));
    }

    #[test]
    fn overflow_cuts_at_the_first_entry_that_does_not_fit() {
        let mut enc = Encoder::new(&binding(), 128).unwrap();
        let mut i = 0;
        while enc.offer(e(1000 + i, i, 1_700_000_000_000 + i, false)).unwrap() {
            i += 1;
        }
        assert!(!enc.offer(e(5000, 5000, 1, false)).unwrap());
        let (cursor, n) = enc.finish(9999);
        assert_eq!((cursor.offset, n as i64), (1000 + i, i));
        assert!(cursor.metadata.len() <= 128);
        assert_eq!(decode(&cursor.metadata).unwrap().1.len() as i64, i);
    }

    #[test]
    fn rejects_disorder_and_corruption() {
        let mut enc = Encoder::new(&binding(), 3072).unwrap();
        enc.offer(e(5, 5, 0, false)).unwrap();
        assert!(enc.offer(e(5, 6, 0, false)).is_err());
        let (c, _) = enc.finish(9);
        let raw = B64.decode(&c.metadata).unwrap();
        for cut in 0..raw.len() - 4 {
            assert!(decode(&B64.encode(&raw[..cut])).is_err(), "cut {cut}");
        }
        assert!(decode("%%%").is_err());
        assert!(decode(&B64.encode([&raw[..], &[0xFF; 11]].concat())).is_err());
        assert!(Encoder::new(&binding(), 40).is_err());
    }
}
