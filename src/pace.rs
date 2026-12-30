//! What every loop shares with the health endpoint, and how it slows down after failures.

use crate::metrics::{Gauge, Registry};
use crate::util::{backoff_ms, now_ms};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed};
use std::time::Duration;

const BACKOFF_INITIAL_MS: i64 = 100;
const BACKOFF_MAX_MS: i64 = 10_000;
/// Failures in a row after which a loop reports itself degraded.
const DEGRADED_AFTER: u32 = 5;
/// The longest a loop may sit in one poll. Bounds how late it notices a request to stop.
pub const POLL_MAX: Duration = Duration::from_millis(500);

/// One loop as seen from other threads.
#[derive(Default)]
pub struct Vitals {
    pub alive: AtomicBool,
    pub last_beat_ms: AtomicI64,
    pub degraded: AtomicBool,
}

pub struct Pace {
    name: &'static str,
    vitals: Arc<Vitals>,
    beat: Arc<Gauge>,
    degraded: Arc<Gauge>,
    streak: u32,
    until_ms: i64,
}

impl Pace {
    pub fn new(name: &'static str, vitals: Arc<Vitals>, registry: &Registry) -> Self {
        let l = [("loop", name)];
        Pace {
            name,
            vitals,
            beat: registry.gauge("cesium_loop_last_iteration_timestamp_seconds", "Time of the loop's last iteration.", &l),
            degraded: registry.gauge("cesium_degraded", "1 while the loop keeps failing and retrying.", &l),
            streak: 0,
            until_ms: 0,
        }
    }

    pub fn beat(&self) {
        let now = now_ms();
        self.vitals.last_beat_ms.store(now, Relaxed);
        self.beat.set(now as f64 / 1000.0);
    }

    /// How long to hold off, if a recent failure calls for it.
    pub fn holding(&self) -> Option<Duration> {
        let left = self.until_ms - now_ms();
        (left > 0).then(|| Duration::from_millis(left as u64))
    }

    /// The delay the next failure will cause.
    pub fn next_backoff_ms(&self) -> i64 {
        backoff_ms(BACKOFF_INITIAL_MS, BACKOFF_MAX_MS, self.streak + 1)
    }

    pub fn failed(&mut self, detail: &dyn std::fmt::Display) {
        let wait = self.next_backoff_ms();
        self.streak += 1;
        self.until_ms = now_ms() + wait;
        if self.streak >= DEGRADED_AFTER
            && !self.vitals.degraded.swap(true, Relaxed) {
                self.degraded.set(1.0);
                log::error!("{} loop degraded after {} failures in a row: {detail}; retrying at least every {} s", self.name, self.streak, BACKOFF_MAX_MS / 1000);
                return;
            }
        log::warn!("{} loop: {detail}; retrying in {wait} ms (failure {} in a row)", self.name, self.streak);
    }

    pub fn succeeded(&mut self) {
        if self.streak > 0 {
            self.streak = 0;
            self.until_ms = 0;
            if self.vitals.degraded.swap(false, Relaxed) {
                self.degraded.set(0.0);
                log::info!("{} loop recovered", self.name);
            }
        }
    }
}
