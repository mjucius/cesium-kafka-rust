//! The public header protocol (version 1): names, the delay grammar, and the ingest policy decision.
//! Wire-compatible with the Java implementation; names and spellings must not change.

use crate::config::{MalformedHeaderPolicy, OverMaxPolicy};
use std::ffi::CStr;

pub const DELAY_MS: &CStr = c"cesium-delay-ms";
pub const DELIVER_AT: &CStr = c"cesium-deliver-at";
pub const RELAYED_AT: &str = "cesium-relayed-at";
pub const SOURCE_TOPIC: &str = "cesium-source-topic";
pub const SOURCE_PARTITION: &str = "cesium-source-partition";
pub const SOURCE_OFFSET: &str = "cesium-source-offset";
pub const SOURCE_TIMESTAMP: &str = "cesium-source-timestamp";
pub const SCHEDULED_FOR: &str = "cesium-scheduled-for";
pub const CLAMPED: &str = "cesium-clamped";
pub const ERROR_REASON: &str = "cesium-error-reason";
pub const ERROR_DETAIL: &str = "cesium-error-detail";

pub mod reason {
    pub const MALFORMED_HEADER: &str = "malformed-header";
    pub const OVER_MAX_DELAY: &str = "over-max-delay";
    pub const UNRELAYABLE: &str = "unrelayable";
    pub const PAYLOAD_EXPIRED: &str = "payload-expired";
}

/// The control headers of one source record: the last value of each, and how often each occurs.
#[derive(Default, Clone, Copy)]
pub struct ControlHeaders<'a> {
    /// `Some(None)` is a header whose value is null.
    pub delay_ms: Option<Option<&'a [u8]>>,
    pub deliver_at: Option<Option<&'a [u8]>>,
    pub delay_ms_count: usize,
    pub deliver_at_count: usize,
}

impl ControlHeaders<'_> {
    /// More than one control value was present, so precedence decided (deliver-at, then the last).
    pub fn conflicted(&self) -> bool {
        self.delay_ms_count + self.deliver_at_count > 1
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Parsed {
    /// No control header, or one whose instant has already passed.
    Immediate,
    Schedule(i64),
    Malformed(String),
    OverMax(String),
}

pub fn parse(h: &ControlHeaders<'_>, record_ts: Option<i64>, now_ms: i64, delay_max_ms: i64) -> Parsed {
    let latest = now_ms.saturating_add(delay_max_ms);
    if let Some(raw) = h.deliver_at {
        let at = match decimal("cesium-deliver-at", raw) {
            Ok(v) => v,
            Err(detail) => return Parsed::Malformed(detail),
        };
        if at > latest {
            return Parsed::OverMax(format!("cesium-deliver-at: {at} exceeds now + delay.max = {latest}"));
        }
        return due_or_schedule(at, now_ms);
    }
    let Some(raw) = h.delay_ms else {
        return Parsed::Immediate;
    };
    let delay = match decimal("cesium-delay-ms", raw) {
        Ok(v) => v,
        Err(detail) => return Parsed::Malformed(detail),
    };
    if delay > delay_max_ms {
        return Parsed::OverMax(format!("cesium-delay-ms: {delay} ms exceeds delay.max {delay_max_ms} ms"));
    }
    let base = record_ts.filter(|ts| *ts >= 0).unwrap_or(now_ms);
    let at = base.saturating_add(delay);
    if at > latest {
        return Parsed::OverMax(format!(
            "cesium-delay-ms: dispatch instant {at} (source timestamp {base} + {delay} ms) exceeds now + delay.max = {latest}"
        ));
    }
    due_or_schedule(at, now_ms)
}

fn due_or_schedule(at: i64, now_ms: i64) -> Parsed {
    if at <= now_ms { Parsed::Immediate } else { Parsed::Schedule(at) }
}

/// ASCII decimal, 1 to 19 digits, within a signed 64-bit range.
fn decimal(name: &str, raw: Option<&[u8]>) -> Result<i64, String> {
    let raw = raw.ok_or_else(|| format!("{name}: null value"))?;
    if raw.is_empty() || raw.len() > 19 || !raw.iter().all(u8::is_ascii_digit) {
        return Err(format!("{name}: not ASCII decimal ^[0-9]{{1,19}}$: \"{}\"", sanitize(raw)));
    }
    raw.iter()
        .try_fold(0i64, |n, d| n.checked_mul(10)?.checked_add(i64::from(d - b'0')))
        .ok_or_else(|| format!("{name}: exceeds signed 64-bit range: \"{}\"", sanitize(raw)))
}

fn sanitize(raw: &[u8]) -> String {
    let mut s: String = raw
        .iter()
        .take(40)
        .map(|b| if (0x20..0x7f).contains(b) { *b as char } else { '?' })
        .collect();
    if raw.len() > 40 {
        s.push('…');
    }
    s
}

/// What ingest does with a record once the header policies are applied.
#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    RelayNow,
    Schedule { at: i64, clamped: bool },
    Dlq { reason: &'static str, detail: String },
    Fail(String),
}

#[derive(Clone, Copy, Debug)]
pub struct Policy {
    pub delay_max_ms: i64,
    pub on_malformed: MalformedHeaderPolicy,
    pub on_over_max: OverMaxPolicy,
}

impl Policy {
    pub fn decide(&self, parsed: Parsed, now_ms: i64) -> Decision {
        match parsed {
            Parsed::Immediate => Decision::RelayNow,
            Parsed::Schedule(at) => Decision::Schedule { at, clamped: false },
            Parsed::Malformed(detail) => match self.on_malformed {
                MalformedHeaderPolicy::Dlq => Decision::Dlq { reason: reason::MALFORMED_HEADER, detail },
                MalformedHeaderPolicy::RelayImmediate => Decision::RelayNow,
                MalformedHeaderPolicy::Fail => Decision::Fail(detail),
            },
            Parsed::OverMax(detail) => match self.on_over_max {
                OverMaxPolicy::Dlq => Decision::Dlq { reason: reason::OVER_MAX_DELAY, detail },
                OverMaxPolicy::Clamp => {
                    Decision::Schedule { at: now_ms.saturating_add(self.delay_max_ms), clamped: true }
                }
                OverMaxPolicy::Fail => Decision::Fail(detail),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_000_000;
    const MAX: i64 = 10_000;

    fn delay(v: &[u8]) -> ControlHeaders<'_> {
        ControlHeaders { delay_ms: Some(Some(v)), delay_ms_count: 1, ..Default::default() }
    }
    fn at(v: &[u8]) -> ControlHeaders<'_> {
        ControlHeaders { deliver_at: Some(Some(v)), deliver_at_count: 1, ..Default::default() }
    }

    #[test]
    fn delay_counts_from_the_record_timestamp() {
        assert_eq!(parse(&delay(b"500"), Some(NOW - 100), NOW, MAX), Parsed::Schedule(NOW + 400));
        assert_eq!(parse(&delay(b"500"), Some(NOW - 500), NOW, MAX), Parsed::Immediate);
        assert_eq!(parse(&delay(b"500"), None, NOW, MAX), Parsed::Schedule(NOW + 500));
        assert_eq!(parse(&delay(b"500"), Some(-1), NOW, MAX), Parsed::Schedule(NOW + 500));
    }

    #[test]
    fn range_limits() {
        assert_eq!(parse(&delay(b"10000"), Some(NOW), NOW, MAX), Parsed::Schedule(NOW + MAX));
        assert!(matches!(parse(&delay(b"10001"), Some(0), NOW, MAX), Parsed::OverMax(_)));
        assert!(matches!(parse(&delay(b"10000"), Some(NOW + 1), NOW, MAX), Parsed::OverMax(_)));
        assert_eq!(parse(&at(b"1010000"), None, NOW, MAX), Parsed::Schedule(NOW + MAX));
        assert!(matches!(parse(&at(b"1010001"), None, NOW, MAX), Parsed::OverMax(_)));
        assert_eq!(parse(&at(b"0"), None, NOW, MAX), Parsed::Immediate);
        assert_eq!(
            parse(&at(b"9223372036854775807"), None, NOW, i64::MAX),
            Parsed::Schedule(i64::MAX)
        );
    }

    #[test]
    fn malformed_values() {
        for bad in [&b""[..], b"-1", b"+1", b" 1", b"1.0", b"1,000", b"9223372036854775808", b"12345678901234567890", b"\0\0\0\0\0\0\0\x05", "１".as_bytes()] {
            assert!(matches!(parse(&delay(bad), Some(NOW), NOW, MAX), Parsed::Malformed(_)), "{bad:?}");
        }
        let null = ControlHeaders { delay_ms: Some(None), delay_ms_count: 1, ..Default::default() };
        assert!(matches!(parse(&null, None, NOW, MAX), Parsed::Malformed(_)));
        let Parsed::Malformed(d) = parse(&delay(b"x\ninjected"), None, NOW, MAX) else { panic!() };
        assert!(d.contains("x?injected"));
    }

    #[test]
    fn deliver_at_wins_even_when_malformed() {
        let mut h = delay(b"500");
        h.deliver_at = Some(Some(b"oops"));
        h.deliver_at_count = 1;
        assert!(h.conflicted());
        assert!(matches!(parse(&h, None, NOW, MAX), Parsed::Malformed(_)));
        assert!(!delay(b"1").conflicted());
    }

    #[test]
    fn policies() {
        let p = Policy { delay_max_ms: MAX, on_malformed: MalformedHeaderPolicy::Dlq, on_over_max: OverMaxPolicy::Clamp };
        assert_eq!(p.decide(Parsed::OverMax(String::new()), NOW), Decision::Schedule { at: NOW + MAX, clamped: true });
        assert!(matches!(p.decide(Parsed::Malformed(String::new()), NOW), Decision::Dlq { reason: reason::MALFORMED_HEADER, .. }));
        let p = Policy { on_malformed: MalformedHeaderPolicy::RelayImmediate, on_over_max: OverMaxPolicy::Fail, ..p };
        assert_eq!(p.decide(Parsed::Malformed(String::new()), NOW), Decision::RelayNow);
        assert!(matches!(p.decide(Parsed::OverMax(String::new()), NOW), Decision::Fail(_)));
    }
}
