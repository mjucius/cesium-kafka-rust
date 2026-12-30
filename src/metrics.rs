//! Counters, gauges and histograms, rendered in the Prometheus text format.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

#[derive(Default)]
pub struct Counter(AtomicU64);

impl Counter {
    pub fn add(&self, n: u64) {
        if n > 0 {
            self.0.fetch_add(n, Relaxed);
        }
    }
    pub fn get(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

#[derive(Default)]
pub struct Gauge(AtomicU64);

impl Gauge {
    pub fn set(&self, v: f64) {
        self.0.store(v.to_bits(), Relaxed);
    }
    pub fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Relaxed))
    }
}

/// Bucket bounds in milliseconds, from 1 ms to 5 minutes.
const BOUNDS_MS: [u64; 18] =
    [1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 30_000, 60_000, 120_000, 300_000];

#[derive(Default)]
pub struct Histogram {
    buckets: [AtomicU64; BOUNDS_MS.len()],
    count: AtomicU64,
    sum_ms: AtomicU64,
}

impl Histogram {
    pub fn record_ms(&self, ms: u64) {
        if let Some(b) = self.buckets.get(BOUNDS_MS.partition_point(|b| *b < ms)) {
            b.fetch_add(1, Relaxed);
        }
        self.count.fetch_add(1, Relaxed);
        self.sum_ms.fetch_add(ms, Relaxed);
    }
}

#[derive(Clone)]
enum Series {
    Counter(Arc<Counter>),
    Gauge(Arc<Gauge>),
    Histogram(Arc<Histogram>),
}

struct Family {
    help: &'static str,
    series: BTreeMap<String, Series>,
}

#[derive(Default)]
pub struct Registry(Mutex<BTreeMap<&'static str, Family>>);

fn labels(pairs: &[(&str, &str)]) -> String {
    let mut out = String::new();
    for (k, v) in pairs {
        if !out.is_empty() {
            out.push(',');
        }
        let v = v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
        let _ = write!(out, "{k}=\"{v}\"");
    }
    out
}

impl Registry {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<&'static str, Family>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn series(&self, name: &'static str, help: &'static str, l: &[(&str, &str)], new: fn() -> Series) -> Series {
        let mut families = self.lock();
        let family = families.entry(name).or_insert_with(|| Family { help, series: BTreeMap::new() });
        family.series.entry(labels(l)).or_insert_with(new).clone()
    }

    /// The counter with these labels, created at zero. `name` has no `_total` suffix.
    pub fn counter(&self, name: &'static str, help: &'static str, l: &[(&str, &str)]) -> Arc<Counter> {
        match self.series(name, help, l, || Series::Counter(Arc::default())) {
            Series::Counter(c) => c,
            _ => panic!("{name} is not a counter"),
        }
    }

    pub fn gauge(&self, name: &'static str, help: &'static str, l: &[(&str, &str)]) -> Arc<Gauge> {
        match self.series(name, help, l, || Series::Gauge(Arc::default())) {
            Series::Gauge(g) => g,
            _ => panic!("{name} is not a gauge"),
        }
    }

    pub fn histogram(&self, name: &'static str, help: &'static str, l: &[(&str, &str)]) -> Arc<Histogram> {
        match self.series(name, help, l, || Series::Histogram(Arc::default())) {
            Series::Histogram(h) => h,
            _ => panic!("{name} is not a histogram"),
        }
    }

    pub fn remove(&self, name: &'static str, l: &[(&str, &str)]) {
        if let Some(family) = self.lock().get_mut(name) {
            family.series.remove(&labels(l));
        }
    }

    pub fn render(&self) -> String {
        let mut out = String::with_capacity(8192);
        for (name, family) in self.lock().iter() {
            let Some(first) = family.series.values().next() else { continue };
            let (kind, suffix) = match first {
                Series::Counter(_) => ("counter", "_total"),
                Series::Gauge(_) => ("gauge", ""),
                Series::Histogram(_) => ("histogram", ""),
            };
            let _ = writeln!(out, "# HELP {name}{suffix} {}\n# TYPE {name}{suffix} {kind}", family.help);
            for (l, series) in &family.series {
                let braces = if l.is_empty() { String::new() } else { format!("{{{l}}}") };
                let _ = match series {
                    Series::Counter(c) => writeln!(out, "{name}_total{braces} {}", c.get()),
                    Series::Gauge(g) => writeln!(out, "{name}{braces} {}", g.get()),
                    Series::Histogram(h) => histogram(&mut out, name, l, &braces, h),
                };
            }
        }
        out
    }
}

fn histogram(out: &mut String, name: &str, l: &str, braces: &str, h: &Histogram) -> std::fmt::Result {
    let comma = if l.is_empty() { "" } else { "," };
    let mut below = 0;
    for (bucket, bound) in h.buckets.iter().zip(BOUNDS_MS) {
        below += bucket.load(Relaxed);
        writeln!(out, "{name}_bucket{{{l}{comma}le=\"{}\"}} {below}", bound as f64 / 1000.0)?;
    }
    // Read after the buckets, so that the total is never below them.
    let count = h.count.load(Relaxed).max(below);
    writeln!(out, "{name}_bucket{{{l}{comma}le=\"+Inf\"}} {count}")?;
    writeln!(out, "{name}_sum{braces} {}", h.sum_ms.load(Relaxed) as f64 / 1000.0)?;
    writeln!(out, "{name}_count{braces} {count}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_the_text_format() {
        let r = Registry::default();
        r.counter("c", "A counter.", &[("k", "a\"b\n")]).add(3);
        r.counter("c", "A counter.", &[("k", "z")]);
        r.gauge("g", "A gauge.", &[]).set(1.5);
        r.gauge("gone", "Removed.", &[("p", "1")]);
        r.remove("gone", &[("p", "1")]);
        let h = r.histogram("h", "A histogram.", &[("l", "x")]);
        h.record_ms(3);
        h.record_ms(1_000_000);
        let text = r.render();
        for line in [
            "# TYPE c_total counter",
            "c_total{k=\"a\\\"b\\n\"} 3",
            "c_total{k=\"z\"} 0",
            "g 1.5",
            "h_bucket{l=\"x\",le=\"0.002\"} 0",
            "h_bucket{l=\"x\",le=\"0.005\"} 1",
            "h_bucket{l=\"x\",le=\"+Inf\"} 2",
            "h_sum{l=\"x\"} 1000.003",
            "h_count{l=\"x\"} 2",
        ] {
            assert!(text.lines().any(|l| l == line), "{line} missing from\n{text}");
        }
        assert!(!text.contains("gone"));
    }
}
