//! Logging to standard output, as plain text or one JSON object per line.

use crate::util::{json_string, now_ms, printable};
use log::{Level, LevelFilter, Metadata, Record};
use std::cell::RefCell;
use std::fmt::Write as _;
use std::io::Write as _;

thread_local! {
    static CONTEXT: RefCell<Vec<(&'static str, String)>> = const { RefCell::new(Vec::new()) };
}

/// Adds a field to every line this thread logs.
pub fn set_context(key: &'static str, value: &str) {
    CONTEXT.with_borrow_mut(|c| c.push((key, value.to_owned())));
}

struct Logger {
    json: bool,
    level: LevelFilter,
    kafka: LevelFilter,
}

impl log::Log for Logger {
    fn enabled(&self, m: &Metadata) -> bool {
        m.level() <= if m.target() == "librdkafka" { self.kafka } else { self.level }
    }

    fn log(&self, r: &Record) {
        if !self.enabled(r.metadata()) {
            return;
        }
        let mut line = String::with_capacity(256);
        let message = r.args().to_string();
        let thread = std::thread::current();
        let thread = thread.name().unwrap_or("kafka-client");
        let target = r.target().strip_prefix("cesium_kafka::").unwrap_or(r.target());
        CONTEXT.with_borrow(|context| {
            if self.json {
                let mut field = |k: &str, v: &str| {
                    line.push(if line.is_empty() { '{' } else { ',' });
                    let _ = write!(line, "\"{k}\":");
                    json_string(&mut line, v);
                };
                field("timestamp", &timestamp(now_ms()));
                field("level", r.level().as_str());
                field("logger", target);
                field("thread", thread);
                field("message", &message);
                context.iter().for_each(|(k, v)| field(k, v));
                line.push_str("}\n");
            } else {
                let _ = write!(line, "{} {:5} [{thread}] {target}: ", timestamp(now_ms()), r.level());
                // Findings span lines on purpose. Anything else that could forge a line is replaced.
                for (i, part) in message.split('\n').enumerate() {
                    if i > 0 {
                        line.push_str("\n    ");
                    }
                    line.push_str(&printable(part, usize::MAX));
                }
                line.push('\n');
            }
        });
        // One write, so that lines from different threads do not mix. A closed pipe is no reason
        // to stop relaying.
        let _ = std::io::stdout().lock().write_all(line.as_bytes());
    }

    fn flush(&self) {
        let _ = std::io::stdout().flush();
    }
}

/// `LOG_FORMAT=json` selects JSON, and `LOG_LEVEL` one of error, warn, info, debug, trace.
pub fn init(format: Option<&str>, level: Option<&str>) {
    let json = format.is_some_and(|f| f.eq_ignore_ascii_case("json"));
    let level = level.and_then(|l| l.trim().parse().ok()).unwrap_or(LevelFilter::Info);
    // The client library is chatty at INFO about ordinary connection changes.
    let kafka = if level >= LevelFilter::Debug { level } else { level.min(LevelFilter::Warn) };
    if log::set_boxed_logger(Box::new(Logger { json, level, kafka })).is_ok() {
        log::set_max_level(level);
    }
}

/// ISO-8601 in UTC, from days-to-civil arithmetic.
pub fn timestamp(ms: i64) -> String {
    let (days, ms_of_day) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    let y = yoe + era * 400 + i64::from(m <= 2);
    let (h, min, s) = (ms_of_day / 3_600_000, ms_of_day / 60_000 % 60, ms_of_day / 1_000 % 60);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{min:02}:{s:02}.{:03}Z", ms_of_day % 1_000)
}

/// Logs each distinct message at most once per interval, for problems that repeat every loop.
#[derive(Default)]
pub struct Throttle(std::collections::HashMap<i32, i64>);

impl Throttle {
    pub fn log(&mut self, code: i32, message: std::fmt::Arguments) {
        let now = now_ms();
        let last = self.0.entry(code).or_insert(i64::MIN);
        let quiet = now.saturating_sub(*last) < 30_000;
        if !quiet {
            *last = now;
        }
        log::log!(if quiet { Level::Debug } else { Level::Warn }, "{message}");
    }
}

#[cfg(test)]
mod tests {
    use super::timestamp;

    #[test]
    fn timestamps() {
        assert_eq!(timestamp(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(timestamp(951_827_696_789), "2000-02-29T12:34:56.789Z");
        assert_eq!(timestamp(1_798_761_599_999), "2026-12-31T23:59:59.999Z");
    }
}
