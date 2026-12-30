//! The tracker topic's record format. Byte-compatible with the Java implementation.
//!
//! * key: source offset, 8 bytes big-endian (the partition is the record's own partition)
//! * schedule: `0xC5, version 1, type, flags, dispatch-at i64 big-endian`
//! * completion: null value (a compaction tombstone) with the reason in a header

use std::ffi::CStr;

const MAGIC: u8 = 0xC5;
const VERSION: u8 = 1;
const TYPE_ADD: u8 = 1;
const TYPE_CANCEL: u8 = 2;
pub const FLAG_CLAMPED: u8 = 1;
pub const REASON_HEADER: &CStr = c"cesium-completion-reason";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompletionReason {
    Dispatched,
    PayloadMissingDlq,
    Dropped,
    Rejected,
}

impl CompletionReason {
    pub const ALL: [Self; 4] = [Self::Dispatched, Self::PayloadMissingDlq, Self::Dropped, Self::Rejected];

    pub fn name(self) -> &'static str {
        match self {
            Self::Dispatched => "DISPATCHED",
            Self::PayloadMissingDlq => "PAYLOAD_MISSING_DLQ",
            Self::Dropped => "DROPPED",
            Self::Rejected => "REJECTED",
        }
    }
}

pub fn encode_key(source_offset: i64) -> [u8; 8] {
    source_offset.to_be_bytes()
}

pub fn encode_add(dispatch_at_ms: i64, clamped: bool) -> [u8; 12] {
    let mut v = [0; 12];
    v[..4].copy_from_slice(&[MAGIC, VERSION, TYPE_ADD, u8::from(clamped) * FLAG_CLAMPED]);
    v[4..].copy_from_slice(&dispatch_at_ms.to_be_bytes());
    v
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decoded {
    Add { source_offset: i64, dispatch_at_ms: i64, clamped: bool },
    Complete { source_offset: i64 },
    /// A completion whose reason this version does not know. It still completes the entry: skipping
    /// it would dispatch the record twice.
    CompleteUnknownReason { source_offset: i64, reason: String },
    /// Reserved record type, not acted on.
    Cancel,
    Invalid(String),
}

/// `reason` is the last completion-reason header: absent, or present with a possibly null value.
pub fn decode<'a>(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    reason: impl FnOnce() -> Option<Option<&'a [u8]>>,
) -> Decoded {
    let key = key.unwrap_or_default();
    let Ok(key) = <[u8; 8]>::try_from(key) else {
        return Decoded::Invalid(format!("bad key length: expected 8 bytes, got {}", key.len()));
    };
    let source_offset = i64::from_be_bytes(key);
    if source_offset < 0 {
        return Decoded::Invalid(format!("negative source offset {source_offset}"));
    }
    let Some(value) = value else {
        return match reason() {
            None => Decoded::Invalid("tombstone without a completion reason header".into()),
            Some(None) => Decoded::Invalid("tombstone with a null completion reason".into()),
            Some(Some(raw)) if CompletionReason::ALL.iter().any(|r| r.name().as_bytes() == raw) => {
                Decoded::Complete { source_offset }
            }
            Some(Some(raw)) => Decoded::CompleteUnknownReason {
                source_offset,
                reason: crate::util::printable(&String::from_utf8_lossy(raw), 64),
            },
        };
    };
    match value {
        [] | [_] => Decoded::Invalid(format!("truncated value: {} byte(s)", value.len())),
        [m, ..] if *m != MAGIC => Decoded::Invalid(format!("bad magic: 0x{m:02X}")),
        [_, v, ..] if *v != VERSION => Decoded::Invalid(format!("unsupported version: 0x{v:02X}")),
        [_, _, kind, flags, at @ ..] if at.len() == 8 => match *kind {
            TYPE_ADD => Decoded::Add {
                source_offset,
                dispatch_at_ms: i64::from_be_bytes(at.try_into().expect("8 bytes")),
                clamped: flags & FLAG_CLAMPED != 0,
            },
            TYPE_CANCEL => Decoded::Cancel,
            other => Decoded::Invalid(format!("unknown type: 0x{other:02X}")),
        },
        _ => Decoded::Invalid(format!("bad value length: expected 12 bytes, got {}", value.len())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_bytes() {
        assert_eq!(encode_key(0x0102), [0, 0, 0, 0, 0, 0, 1, 2]);
        assert_eq!(encode_add(0x0A0B, true), [0xC5, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0x0A, 0x0B]);
    }

    #[test]
    fn decode_accepts_what_java_accepts() {
        let key = encode_key(7);
        let add = decode(Some(&key), Some(&encode_add(99, false)), || None);
        assert_eq!(add, Decoded::Add { source_offset: 7, dispatch_at_ms: 99, clamped: false });
        let mut unknown_flags = encode_add(99, true);
        unknown_flags[3] = 0xFF;
        assert_eq!(
            decode(Some(&key), Some(&unknown_flags), || None),
            Decoded::Add { source_offset: 7, dispatch_at_ms: 99, clamped: true }
        );
        assert_eq!(decode(Some(&key), None, || Some(Some(b"DISPATCHED"))), Decoded::Complete { source_offset: 7 });
        assert!(matches!(
            decode(Some(&key), None, || Some(Some(b"NEW\nREASON"))),
            Decoded::CompleteUnknownReason { reason, .. } if reason == "NEW?REASON"
        ));
        let mut cancel = encode_add(0, false);
        cancel[2] = 2;
        assert_eq!(decode(Some(&key), Some(&cancel), || None), Decoded::Cancel);
    }

    #[test]
    fn decode_never_panics_and_rejects_garbage() {
        let key = encode_key(7);
        let invalid = |k: Option<&[u8]>, v: Option<&[u8]>| matches!(decode(k, v, || None), Decoded::Invalid(_));
        assert!(invalid(None, None));
        assert!(invalid(Some(&key), None));
        assert!(invalid(Some(&key[..7]), Some(&encode_add(1, false))));
        assert!(invalid(Some(&encode_key(-1)), Some(&encode_add(1, false))));
        let good = encode_add(1, false);
        for len in 0..12 {
            assert!(invalid(Some(&key), Some(&good[..len])));
        }
        assert!(invalid(Some(&key), Some(&[&good[..], &[0]].concat())));
        for i in 0..3 {
            let mut bad = good;
            bad[i] = 0x7F;
            assert!(invalid(Some(&key), Some(&bad)));
        }
    }
}
