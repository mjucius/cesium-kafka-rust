//! Small shared helpers: the clock, saturating arithmetic, and Kafka UUIDs.

use base64::Engine;
use base64::alphabet;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

/// URL-safe Base64: written without padding, read with or without it, as the Java version does.
pub const B64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    GeneralPurposeConfig::new()
        .with_encode_padding(false)
        .with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Wall clock in epoch milliseconds.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Exponential backoff for the given failure streak (1 = first failure), capped at `max_ms`.
pub fn backoff_ms(initial_ms: i64, max_ms: i64, streak: u32) -> i64 {
    let doublings = streak.saturating_sub(1).min(40);
    initial_ms.saturating_mul(1i64 << doublings).min(max_ms)
}

/// A 16-byte Kafka topic (or cluster) id. Displays the way Kafka prints it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    pub fn from_bits(most: i64, least: i64) -> Self {
        let mut b = [0; 16];
        b[..8].copy_from_slice(&most.to_be_bytes());
        b[8..].copy_from_slice(&least.to_be_bytes());
        Uuid(b)
    }

    /// Parses `text` only when it is the canonical rendering of a UUID.
    pub fn parse_canonical(text: &str) -> Option<Self> {
        let raw: [u8; 16] = B64.decode(text).ok()?.try_into().ok()?;
        let id = Uuid(raw);
        (id.to_string() == text).then_some(id)
    }

    pub fn random() -> std::io::Result<Self> {
        use std::io::Read;
        let mut b = [0; 16];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut b)?;
        Ok(Uuid(b))
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&B64.encode(self.0))
    }
}

impl fmt::Debug for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Replaces control characters and cuts the text, so untrusted input cannot forge log lines.
pub fn printable(text: &str, max_chars: usize) -> String {
    let mut out: String = text
        .chars()
        .take(max_chars)
        .map(|c| if c.is_control() { '?' } else { c })
        .collect();
    if text.chars().nth(max_chars).is_some() {
        out.push('…');
    }
    out
}

/// Writes `s` as a JSON string literal.
pub fn json_string(out: &mut String, s: &str) {
    use std::fmt::Write;
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_and_caps() {
        assert_eq!([1, 2, 3, 8, 99].map(|s| backoff_ms(100, 10_000, s)), [100, 200, 400, 10_000, 10_000]);
    }

    #[test]
    fn uuid_round_trips_only_in_canonical_form() {
        let id = Uuid::from_bits(1, 2);
        assert_eq!(id.to_string(), "AAAAAAAAAAEAAAAAAAAAAg");
        assert_eq!(Uuid::parse_canonical("AAAAAAAAAAEAAAAAAAAAAg"), Some(id));
        assert_eq!(Uuid::parse_canonical("AAAAAAAAAAEAAAAAAAAAAg=="), None);
        assert_eq!(Uuid::parse_canonical("my-cluster"), None);
    }

    #[test]
    fn json_strings_are_escaped() {
        let mut s = String::new();
        json_string(&mut s, "a\"\\\n\u{1}é");
        assert_eq!(s, "\"a\\\"\\\\\\n\\u0001é\"");
    }
}
