//! Starts the loops after the cluster checks have passed, watches over them, and stops them.

use crate::config::{Config, Finding, Properties, Role, Severity, memory_limit_bytes};
use crate::dispatch::Dispatch;
use crate::health::{Health, role_name};
use crate::ingest::Ingest;
use crate::kafka::Admin;
use crate::kafka::props::{Client, effective_instance_id, settings};
use crate::logging::set_context;
use crate::metrics::Registry;
use crate::startup::{self, Facts};
use crate::tracker::sidecar::Binding;
use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, PoisonError};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const ADMIN_TIMEOUT: Duration = Duration::from_secs(30);
/// Smaller sidecars cannot hold the identity header.
const SIDECAR_MIN: usize = 128;
/// A loop that has not come round for this long is stuck in a call that ignored its timeout. The
/// longest honest iteration is a few transaction timeouts, each at most a minute.
const STUCK: Duration = Duration::from_secs(600);
const NOTICE: Duration = Duration::from_millis(100);

struct Running {
    name: &'static str,
    thread: JoinHandle<()>,
}

/// Runs until `stop` is set or something fails for good. Returns what failed.
pub fn run(config: &Config, health: &Arc<Health>, registry: &Arc<Registry>, stop: &Arc<AtomicBool>) -> Result<(), String> {
    let instance_id = effective_instance_id(config).map_err(|e| format!("choosing a random instance id: {e}"))?;
    let (facts, config) = check(config, &instance_id)?;
    let config = Arc::new(config);
    let (report, outcomes) = channel::<(&'static str, Result<(), String>)>();
    let mut running = Vec::new();

    if config.has_role(Role::Ingest) {
        let (c, f, id) = (config.clone(), facts.clone(), instance_id.clone());
        let (vitals, s, r) = (health.vitals(Role::Ingest), stop.clone(), registry.clone());
        running.push(launch(health, Role::Ingest, &config, &report, move || {
            let ingest = Ingest::new(&c, &id, f.identity, f.partitions, vitals, s, r);
            ingest.map_err(|e| format!("creating the ingest clients: {e}"))?.run()
        })?);
    }
    if config.has_role(Role::Dispatch) {
        let (c, f, id) = (config.clone(), facts.clone(), instance_id.clone());
        let (vitals, s, r) = (health.vitals(Role::Dispatch), stop.clone(), registry.clone());
        let board = health.board.clone();
        let cap = config.dispatch.pending_cap(memory_limit_bytes());
        log::info!("at most {cap} pending entries before the tracker intake pauses");
        let binding = Binding {
            cluster_id: f.identity.cluster_id,
            source_topic_id: f.identity.source_topic_id,
            tracker_topic_id: f.tracker_id,
        };
        running.push(launch(health, Role::Dispatch, &config, &report, move || {
            let dispatch = Dispatch::new(&c, &id, binding, f.sidecar_budget, cap, vitals, board, s, r);
            dispatch.map_err(|e| format!("creating the dispatch clients: {e}"))?.run()
        })?);
    }
    {
        let (c, h, r, tx) = (config.clone(), health.clone(), registry.clone(), report.clone());
        let id = instance_id.clone();
        // Not joined: it may sit in a request to an unreachable broker, and it changes nothing.
        let watch = move || {
            set_context("applicationId", &c.application_id);
            if let Err(e) = revalidate_forever(&c, &id, &facts, &h, &r) {
                let _ = tx.send(("revalidation", Err(e)));
            }
        };
        Builder::new().name("cesium-admin".into()).spawn(watch).map_err(|e| format!("starting a thread: {e}"))?;
    }
    drop(report);
    health.started.store(true, Relaxed);
    log::info!("started instance {instance_id} with {}", running.iter().map(|r| r.name).collect::<Vec<_>>().join(" and "));

    let failure = supervise(&outcomes, health, stop, STUCK);
    health.stopping.store(true, Relaxed);
    stop.store(true, Relaxed);
    let clean = shut_down(running);
    match failure {
        Some(f) => Err(f),
        None if !clean => Err(format!("a loop did not stop within {} s", SHUTDOWN_TIMEOUT.as_secs())),
        // A loop may still have failed while stopping.
        None => outcomes.try_iter().find_map(|(name, r)| r.err().map(|e| format!("{name}: {e}"))).map_or(Ok(()), Err),
    }
}

/// Runs the startup checks. Returns the configuration adjusted to the topics' limits.
fn check(config: &Config, instance_id: &str) -> Result<(Facts, Config), String> {
    let admin = Admin::new(&settings(config, Client::Admin, instance_id), ADMIN_TIMEOUT);
    let admin = admin.map_err(|e| format!("creating the admin client: {e}"))?;
    let (report, facts) = startup::validate(&admin, config);
    if report.has_errors() {
        return Err(report.render("the cluster checks found problems"));
    }
    log_findings(&report.0);
    let mut facts = facts.ok_or("the cluster checks did not complete")?;
    if facts.sidecar_budget < SIDECAR_MIN {
        return Err(format!("the broker's offset.metadata.max.bytes must be at least {SIDECAR_MIN}"));
    }
    facts.sidecar_budget = facts.sidecar_budget.min(config.dispatch.sidecar_max_bytes);
    let mut config = config.clone();
    if let Some(limit) = facts.max_message_bytes {
        // The client does not split a batch that a broker finds too large.
        cap_batches(&mut config.kafka.ingest_producer, &config.kafka.properties, limit);
        cap_batches(&mut config.kafka.dispatch_producer, &config.kafka.properties, limit);
    }
    bound_read_ahead(&mut config, facts.partitions);
    Ok((facts, config))
}

/// The client limits what it reads ahead per partition. These limits keep the total near a fixed
/// size however many partitions there are. Settings from the configuration file win.
fn bound_read_ahead(config: &mut Config, partitions: i32) {
    let partitions = partitions.max(1) as usize;
    let k = &mut config.kafka;
    let shared = k.properties.clone();
    // Per consumer: the most to hold in all, and the most per partition.
    let consumers = [
        (&mut k.ingest_consumer, 64 << 20, 16 << 20),
        (&mut k.tracker_consumer, 32 << 20, 8 << 20),
        (&mut k.seek_consumer, 32 << 20, 4 << 20),
    ];
    for (own, total, most) in consumers {
        // A partition may hold its limit and one fetch on top.
        let each: usize = (total / partitions / 2).clamp(64 << 10, most);
        let fetch = ["max.partition.fetch.bytes", "fetch.message.max.bytes"];
        let queued = ["queued.max.messages.kbytes"];
        for (names, value) in [(&fetch[..], each.min(4 << 20)), (&queued[..], each >> 10)] {
            if !names.iter().any(|n| own.0.contains_key(*n) || shared.0.contains_key(*n)) {
                own.0.insert(names[0].into(), value.to_string());
            }
        }
    }
}

fn cap_batches(own: &mut Properties, shared: &Properties, limit: usize) {
    const KEY: &str = "batch.size";
    const DEFAULT: usize = 262_144;
    let configured = own.0.get(KEY).or_else(|| shared.0.get(KEY));
    let configured = configured.and_then(|v| v.trim().parse().ok()).unwrap_or(DEFAULT);
    if configured > limit {
        own.0.insert(KEY.into(), limit.to_string());
    }
}

pub fn log_findings(findings: &[Finding]) {
    for f in findings {
        match f.severity {
            Severity::Error => log::error!("{}: {}", f.path, f.message),
            Severity::Warning => log::warn!("{}: {}", f.path, f.message),
            Severity::Info => log::info!("{}: {}", f.path, f.message),
        }
    }
}

fn launch(
    health: &Arc<Health>,
    role: Role,
    config: &Arc<Config>,
    report: &Sender<(&'static str, Result<(), String>)>,
    body: impl FnOnce() -> Result<(), String> + Send + 'static,
) -> Result<Running, String> {
    let name = role_name(role);
    let vitals = health.vitals(role);
    vitals.last_beat_ms.store(crate::util::now_ms(), Relaxed);
    vitals.alive.store(true, Relaxed);
    let (report, id) = (report.clone(), config.application_id.clone());
    let thread = move || {
        set_context("applicationId", &id);
        // The clients are dropped inside, so a loop that has reported is really done.
        let result = catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|panic| {
            let text = panic.downcast_ref::<String>().map(String::as_str).or_else(|| panic.downcast_ref::<&str>().copied());
            Err(format!("internal error: {}", text.unwrap_or("panic")))
        });
        vitals.alive.store(false, Relaxed);
        let _ = report.send((name, result));
    };
    let thread = Builder::new().name(format!("cesium-{name}")).spawn(thread);
    Ok(Running { name, thread: thread.map_err(|e| format!("starting a thread: {e}"))? })
}

/// Waits for a stop request, the first failure, or a loop that no longer comes round.
fn supervise(
    outcomes: &Receiver<(&'static str, Result<(), String>)>,
    health: &Health,
    stop: &AtomicBool,
    stuck: Duration,
) -> Option<String> {
    // Measured on the monotonic clock, so that setting the wall clock is not taken for a stall.
    let mut seen: Vec<(i64, Instant)> = health.loops.iter().map(|_| (0, Instant::now())).collect();
    while !stop.load(Relaxed) {
        for ((name, vitals), last) in health.loops.iter().zip(&mut seen) {
            let beat = vitals.last_beat_ms.load(Relaxed);
            if beat != last.0 {
                *last = (beat, Instant::now());
            } else if last.1.elapsed() >= stuck {
                return Some(format!("{name}: no progress for {} s; a call to the Kafka client is stuck", stuck.as_secs()));
            }
        }
        match outcomes.recv_timeout(NOTICE) {
            Ok((name, Err(e))) => return Some(format!("{name}: {e}")),
            Ok((name, Ok(()))) if !stop.load(Relaxed) => return Some(format!("{name}: ended without being asked to")),
            Ok(_) | Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Some("all threads ended".into()),
        }
    }
    None
}

fn shut_down(running: Vec<Running>) -> bool {
    let started = Instant::now();
    let mut clean = true;
    for r in running {
        while !r.thread.is_finished() && started.elapsed() < SHUTDOWN_TIMEOUT {
            std::thread::sleep(Duration::from_millis(5));
        }
        if r.thread.is_finished() {
            let _ = r.thread.join();
        } else {
            log::error!("the {} loop is still busy after {} s", r.name, SHUTDOWN_TIMEOUT.as_secs());
            clean = false;
        }
    }
    clean
}

/// Repeats the cluster checks. Returns only if the instance must stop.
fn revalidate_forever(config: &Config, instance_id: &str, facts: &Facts, health: &Health, registry: &Registry) -> Result<(), String> {
    let gauge = registry.gauge("cesium_revalidation_errors", "Problems found by the last periodic check.", &[]);
    let interval = config.checks.revalidation_interval;
    if interval.is_zero() {
        return Ok(());
    }
    let mut known: BTreeSet<String> = BTreeSet::new();
    let mut admin = None;
    loop {
        std::thread::sleep(interval);
        if admin.is_none() {
            match Admin::new(&settings(config, Client::Admin, instance_id), ADMIN_TIMEOUT) {
                Ok(a) => admin = Some(a),
                Err(e) => {
                    log::error!("creating the admin client for the periodic checks: {e}");
                    continue;
                }
            }
        }
        // The client is dropped after each round: connections would sit idle for minutes.
        let a = admin.take().expect("created");
        let result = startup::revalidate(&a, config, facts);
        if let Some(change) = result.identity_change {
            return Err(format!("{change}. Stopping, because the schedule no longer matches the topics"));
        }
        let errors: Vec<&Finding> = result.report.0.iter().filter(|f| f.severity == Severity::Error).collect();
        gauge.set(errors.len() as f64);
        let paths: BTreeSet<&str> = errors.iter().map(|f| f.path.as_str()).collect();
        let summary = (!errors.is_empty())
            .then(|| format!("re-validation: {} error(s) at {}", errors.len(), paths.into_iter().collect::<Vec<_>>().join(", ")));
        *health.checks.lock().unwrap_or_else(PoisonError::into_inner) = summary;
        let now: BTreeSet<String> = result.report.0.iter().map(ToString::to_string).collect();
        let fresh = |f: &&Finding| f.severity == Severity::Error || !known.contains(&f.to_string());
        let fresh: Vec<Finding> = result.report.0.iter().filter(fresh).filter(|f| f.severity != Severity::Info).cloned().collect();
        log_findings(&fresh);
        known = now;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_ahead_shrinks_with_the_number_of_partitions() {
        let of = |partitions, extra: &str| {
            let mut c = Config::sample(extra);
            bound_read_ahead(&mut c, partitions);
            let p = c.kafka.ingest_consumer.0;
            (p["max.partition.fetch.bytes"].clone(), p["queued.max.messages.kbytes"].clone())
        };
        assert_eq!(of(1, ""), ("4194304".into(), "16384".into()));
        assert_eq!(of(64, ""), ("524288".into(), "512".into()));
        assert_eq!(of(10_000, ""), ("65536".into(), "64".into()));
    }

    #[test]
    fn a_loop_that_stops_coming_round_ends_the_process() {
        let health = Health::new(&Config::sample(""));
        let (_report, outcomes) = channel();
        let stop = AtomicBool::new(false);
        let failure = supervise(&outcomes, &health, &stop, Duration::from_millis(200));
        assert!(failure.expect("stuck").contains("no progress"));
    }
}
