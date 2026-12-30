//! What the health endpoints report.

use crate::config::{Config, Role, SizeBasedRetention};
use crate::dispatch::{Recovery, RecoveryBoard};
use crate::pace::Vitals;
use crate::util::{json_string, now_ms};
use std::fmt::Write;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

/// A loop that has not come round for this long is considered stuck.
const STALE_MS: i64 = 90_000;

pub struct Health {
    pub loops: Vec<(&'static str, Arc<Vitals>)>,
    pub started: AtomicBool,
    pub stopping: AtomicBool,
    pub board: RecoveryBoard,
    /// Set while the periodic checks find problems.
    pub checks: Mutex<Option<String>>,
}

pub fn role_name(role: Role) -> &'static str {
    match role {
        Role::Ingest => "ingest",
        Role::Dispatch => "dispatch",
    }
}

fn fresh(v: &Vitals) -> bool {
    now_ms() - v.last_beat_ms.load(Relaxed) <= STALE_MS
}

impl Health {
    pub fn new(config: &Config) -> Self {
        let loops = [Role::Ingest, Role::Dispatch].into_iter().filter(|r| config.has_role(*r));
        Health {
            loops: loops.map(|r| (role_name(r), Arc::default())).collect(),
            started: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            board: RecoveryBoard::default(),
            checks: Mutex::default(),
        }
    }

    pub fn vitals(&self, role: Role) -> Arc<Vitals> {
        self.loops.iter().find(|(name, _)| *name == role_name(role)).expect("configured role").1.clone()
    }

    /// Whether the process should keep running, and why.
    pub fn liveness(&self) -> (bool, String) {
        let mut ok = true;
        let mut loops = String::new();
        // Until the loops run, startup has its own time limits.
        let started = self.started.load(Relaxed);
        for (name, v) in &self.loops {
            let (alive, fresh) = (v.alive.load(Relaxed), fresh(v));
            ok &= !started || (alive && fresh);
            let last = v.last_beat_ms.load(Relaxed);
            let age = if last == 0 { -1 } else { (now_ms() - last).max(0) };
            let comma = if loops.is_empty() { "" } else { "," };
            let _ = write!(loops, "{comma}\"{name}\":{{\"alive\":{alive},\"heartbeatAgeMillis\":{age},\"fresh\":{fresh}}}");
        }
        let status = if ok { "UP" } else { "DOWN" };
        (ok, format!("{{\"status\":\"{status}\",\"loops\":{{{loops}}}}}"))
    }

    pub fn readiness(&self) -> (bool, String) {
        let (started, stopping) = (self.started.load(Relaxed), self.stopping.load(Relaxed));
        let mut ok = started && !stopping;
        let mut loops = String::new();
        let mut degraded = Vec::new();
        for (name, v) in &self.loops {
            let (alive, fresh) = (v.alive.load(Relaxed), fresh(v));
            ok &= alive && fresh;
            if v.degraded.load(Relaxed) {
                degraded.push(*name);
            }
            let comma = if loops.is_empty() { "" } else { "," };
            let _ = write!(loops, "{comma}\"{name}\":{{\"alive\":{alive},\"fresh\":{fresh}}}");
        }
        let mut causes = Vec::new();
        if !degraded.is_empty() {
            causes.push(format!("parked-and-degraded loop(s): {}", degraded.join(", ")));
        }
        causes.extend(self.checks.lock().unwrap_or_else(PoisonError::into_inner).clone());
        let mut out = format!(
            "{{\"status\":\"{}\",\"startupComplete\":{started},\"shuttingDown\":{stopping},\"degraded\":{}",
            if ok { "READY" } else { "NOT_READY" },
            !causes.is_empty()
        );
        if !causes.is_empty() {
            out.push_str(",\"degradedCause\":");
            json_string(&mut out, &causes.join("; "));
        }
        let _ = write!(out, ",\"loops\":{{{loops}}},\"recovery\":[");
        let board = self.board.lock().unwrap_or_else(PoisonError::into_inner);
        for (i, r) in board.iter().filter(|r| r.state != "ACTIVE").enumerate() {
            let Recovery { partition, state, remaining, eta_ms } = r;
            let eta = eta_ms.map_or("null".into(), |e| e.to_string());
            let comma = if i == 0 { "" } else { "," };
            let _ = write!(out, "{comma}{{\"partition\":{partition},\"state\":\"{state}\",\"recordsRemaining\":{remaining},\"etaMillis\":{eta}}}");
        }
        out.push_str("]}");
        (ok, out)
    }
}

/// Version information. Names from the configuration only with `observability.detailed-info`.
pub fn info(config: &Config) -> String {
    let mut out = format!("{{\"version\":\"{}\"", env!("CARGO_PKG_VERSION"));
    if let Some(commit) = option_env!("CESIUM_GIT_COMMIT").filter(|c| !c.is_empty()) {
        out.push_str(",\"gitCommit\":");
        json_string(&mut out, commit);
    }
    if config.observability.detailed_info {
        out.push_str(",\"applicationId\":");
        json_string(&mut out, &config.application_id);
        let mut roles: Vec<String> = config.roles.iter().map(|r| format!("\"{}\"", role_name(*r))).collect();
        roles.sort();
        let accepted = config.checks.size_based_retention == SizeBasedRetention::Acknowledged;
        let _ = write!(
            out,
            ",\"roles\":[{}],\"acknowledgments\":[{}]",
            roles.join(","),
            if accepted { "\"size-based-retention\"" } else { "" }
        );
    }
    out.push('}');
    out
}
