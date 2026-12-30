//! Checks of the live cluster: once before anything is relayed, and again at intervals, because
//! topics and brokers can be changed under a running instance.

use crate::config::{CheckMode, Config, Finding, RelayPartitioning, Report, Role, Severity, SizeBasedRetention, TrackerBootstrap};
use crate::identity::Identity;
use crate::ingest::needs_dlq;
use crate::kafka::{Admin, Element, Error, Spec, TopicFacts, code};
use crate::util::{Uuid, now_ms};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

const HOUR_MS: i64 = 3_600_000;
/// Payloads must outlive the longest delay by this much.
const RETENTION_MARGIN_MS: i64 = HOUR_MS;
const SEGMENT_MS: i64 = HOUR_MS;
const VISIBILITY_BUDGET: Duration = Duration::from_secs(10);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

type Configs = BTreeMap<String, String>;

/// The cluster as the checks see it.
pub trait Cluster {
    fn cluster_id(&self) -> Result<String, Error>;
    fn describe_topic(&self, topic: &str) -> Result<Option<TopicFacts>, Error>;
    fn topic_configs(&self, topic: &str) -> Result<Configs, Error>;
    fn broker_configs(&self) -> Result<Configs, Error>;
    fn create_topic(&self, topic: &str, partitions: i32, configs: &[(&str, String)]) -> Result<(), Error>;
    fn group_offsets(&self, group: &str) -> Result<Vec<Element>, Error>;
    fn write_principals(&self, topic: &str) -> Result<Vec<String>, Error>;
    fn offsets(&self, topic: &str, partitions: i32, spec: Spec) -> Result<Vec<i64>, Error>;
}

impl Cluster for Admin {
    fn cluster_id(&self) -> Result<String, Error> {
        self.cluster_id()
    }
    fn describe_topic(&self, topic: &str) -> Result<Option<TopicFacts>, Error> {
        self.describe_topic(topic)
    }
    fn topic_configs(&self, topic: &str) -> Result<Configs, Error> {
        self.topic_configs(topic)
    }
    fn broker_configs(&self) -> Result<Configs, Error> {
        self.broker_configs()
    }
    fn create_topic(&self, topic: &str, partitions: i32, configs: &[(&str, String)]) -> Result<(), Error> {
        self.create_topic(topic, partitions, configs)
    }
    fn group_offsets(&self, group: &str) -> Result<Vec<Element>, Error> {
        self.group_offsets(group)
    }
    fn write_principals(&self, topic: &str) -> Result<Vec<String>, Error> {
        self.write_principals(topic)
    }
    fn offsets(&self, topic: &str, partitions: i32, spec: Spec) -> Result<Vec<i64>, Error> {
        self.offsets(topic, &(0..partitions).collect::<Vec<_>>(), spec, LOOKUP_TIMEOUT)
    }
}

/// What the loops need to know about the cluster.
#[derive(Clone, Debug)]
pub struct Facts {
    pub identity: Identity,
    pub tracker_id: Uuid,
    pub partitions: i32,
    /// The configured sidecar budget, reduced to what the broker accepts.
    pub sidecar_budget: usize,
    /// The smallest `max.message.bytes` among the topics written to.
    pub max_message_bytes: Option<usize>,
}

pub struct Revalidation {
    /// Set if a topic or the cluster is not the one the instance started with.
    pub identity_change: Option<String>,
    pub report: Report,
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

fn delete_retention_floor(c: &Config) -> i64 {
    ms(c.delay.max).saturating_mul(2)
}

fn compaction_lag_floor(c: &Config) -> i64 {
    ms(c.kafka.transaction_timeout).saturating_mul(2).max(HOUR_MS)
}

pub fn tracker_configs(c: &Config) -> [(&'static str, String); 5] {
    [
        ("cleanup.policy", "compact".into()),
        ("delete.retention.ms", delete_retention_floor(c).to_string()),
        ("min.compaction.lag.ms", compaction_lag_floor(c).to_string()),
        ("segment.ms", SEGMENT_MS.to_string()),
        ("message.timestamp.type", "LogAppendTime".into()),
    ]
}

struct Checker<'a, C> {
    cluster: &'a C,
    config: &'a Config,
    findings: Vec<Finding>,
    max_message_bytes: Option<usize>,
}

/// The full set of checks. Without errors in the report, the facts are present.
pub fn validate(cluster: &impl Cluster, config: &Config) -> (Report, Option<Facts>) {
    let mut c = Checker { cluster, config, findings: Vec::new(), max_message_bytes: None };
    let cluster_id = c.cluster_id();
    let source = c.existing(&config.route.source, "route.source.topic", "source");
    if source.is_some() {
        c.guarded("route.source.topic", "validate the source topic", Checker::source_configs);
    }
    let tracker = c.tracker(source.as_ref());
    c.dlq();
    c.destination(source.as_ref());
    c.offsets_retention();
    let sidecar_budget = c.sidecar_budget();
    let mut facts = None;
    if let (Some(cluster_id), Some(source)) = (cluster_id, &source) {
        let identity = Identity { cluster_id, source_topic_id: source.id };
        c.recorded_identity(&identity);
        facts = tracker.map(|t| Facts {
            identity,
            tracker_id: t.id,
            partitions: source.partitions,
            sidecar_budget,
            max_message_bytes: c.max_message_bytes,
        });
    }
    (Report(c.findings), facts)
}

/// The checks that can start failing later. Never creates or changes anything.
pub fn revalidate(cluster: &impl Cluster, config: &Config, started_with: &Facts) -> Revalidation {
    let mut c = Checker { cluster, config, findings: Vec::new(), max_message_bytes: None };
    let mut changes = Vec::new();
    let cluster_id = c.cluster_id();
    let source = c.existing(&config.route.source, "route.source.topic", "source");
    if let (Some(cluster_id), Some(source)) = (cluster_id, &source) {
        let live = Identity { cluster_id, source_topic_id: source.id };
        if live != started_with.identity {
            changes.push(started_with.identity.describe_mismatch(&live));
        }
    }
    if let Some(source) = &source {
        c.guarded("route.source.topic", "re-validate the source topic", |c| {
            c.source_configs()?;
            c.earliest_retained(source)
        });
    }
    if let Some(tracker) = c.existing(&config.route.tracker, "route.tracker", "tracker") {
        if tracker.id != started_with.tracker_id {
            changes.push(format!(
                "the tracker topic {} was recreated: its id was {} and is now {}",
                config.route.tracker, started_with.tracker_id, tracker.id
            ));
        } else {
            c.guarded("route.tracker", "re-validate the tracker topic", |c| {
                let delete_retention = c.tracker_configs(source.as_ref(), &tracker)?;
                if config.has_role(Role::Dispatch) { c.cursor_age(&tracker, delete_retention) } else { Ok(()) }
            });
        }
    }
    c.dlq();
    c.destination(source.as_ref());
    Revalidation { identity_change: (!changes.is_empty()).then(|| changes.join("; ")), report: Report(c.findings) }
}

fn number(configs: &Configs, key: &str, default: i64) -> i64 {
    configs.get(key).and_then(|v| v.trim().parse().ok()).unwrap_or(default)
}

fn is_true(configs: &Configs, key: &str) -> bool {
    configs.get(key).is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

fn evicts_by_size(configs: &Configs) -> bool {
    number(configs, "retention.bytes", -1) != -1 || is_true(configs, "remote.storage.enable")
}

impl<C: Cluster> Checker<'_, C> {
    fn error(&mut self, path: &str, message: String) {
        self.findings.push(Finding::error(path, message));
    }
    fn warning(&mut self, path: &str, message: String) {
        self.findings.push(Finding::warning(path, message));
    }
    /// For checks that the configuration can turn into warnings.
    fn by_mode(&mut self, mode: CheckMode, path: &str, message: String) {
        let severity = if mode == CheckMode::Warn { Severity::Warning } else { Severity::Error };
        self.findings.push(Finding::new(severity, path, message));
    }

    fn guarded(&mut self, path: &str, what: &str, check: impl FnOnce(&mut Self) -> Result<(), Error>) {
        if let Err(e) = check(self) {
            self.error(path, format!("could not {what}: {e}"));
        }
    }

    fn cluster_id(&mut self) -> Option<String> {
        self.cluster.cluster_id().map_err(|e| self.error("kafka", format!("the cluster is not reachable: {e}"))).ok()
    }

    fn existing(&mut self, topic: &str, path: &str, what: &str) -> Option<TopicFacts> {
        match self.cluster.describe_topic(topic) {
            Ok(Some(facts)) => return Some(facts),
            Ok(None) => self.error(path, format!("the {what} topic {topic} does not exist")),
            Err(e) => self.error(path, format!("could not describe the {what} topic {topic}: {e}")),
        }
        None
    }

    fn note_max_message(&mut self, configs: &Configs) {
        if let Some(n) = configs.get("max.message.bytes").and_then(|v| v.parse().ok()) {
            self.max_message_bytes = Some(self.max_message_bytes.map_or(n, |m| m.min(n)));
        }
    }

    fn source_configs(&mut self) -> Result<(), Error> {
        let topic = &self.config.route.source;
        let configs = self.cluster.topic_configs(topic)?;
        if configs.get("cleanup.policy").is_some_and(|p| p.contains("compact")) {
            self.error("route.source.topic", format!(
                "the source topic {topic} is compacted. Payloads are read back by offset when they fall due, and \
                 compaction removes them. Use a topic with cleanup.policy=delete"
            ));
        }
        let checks = &self.config.checks;
        if checks.retention == CheckMode::Skip {
            self.findings.push(Finding::info("startup-checks.retention", "SKIP: source retention was not compared with delay.max"));
            return Ok(());
        }
        let retention = number(&configs, "retention.ms", 7 * 24 * HOUR_MS);
        let required = ms(self.config.delay.max).saturating_add(RETENTION_MARGIN_MS);
        if retention != -1 && retention < required {
            self.by_mode(checks.retention, "route.source.topic", format!(
                "retention.ms of {topic} is {retention}, below delay.max plus one hour ({required}): payloads can expire \
                 before their dispatch time. Raise retention.ms or lower delay.max"
            ));
        }
        if evicts_by_size(&configs) {
            let what = format!("{topic} has retention.bytes or tiered storage, so retention.ms does not bound how long payloads live");
            if checks.size_based_retention == SizeBasedRetention::Acknowledged {
                self.warning("startup-checks.size-based-retention", format!(
                    "ACKNOWLEDGED: {what}. Payloads evicted early are handled by dispatch.on-unfetchable-payload and \
                     counted in cesium_fetch_unfetchable_total"
                ));
            } else {
                self.error("startup-checks.size-based-retention", format!(
                    "{what}. Remove the size limit, or set startup-checks.size-based-retention: ACKNOWLEDGED to accept \
                     that payloads may be gone when they fall due"
                ));
            }
        }
        Ok(())
    }

    /// With size-based eviction accepted, at least notice when it reaches into the delay window.
    fn earliest_retained(&mut self, source: &TopicFacts) -> Result<(), Error> {
        let checks = &self.config.checks;
        if checks.retention == CheckMode::Skip || checks.size_based_retention != SizeBasedRetention::Acknowledged {
            return Ok(());
        }
        let topic = &self.config.route.source;
        if !evicts_by_size(&self.cluster.topic_configs(topic)?) {
            return Ok(());
        }
        let window = ms(self.config.delay.max).saturating_add(RETENTION_MARGIN_MS);
        let cutoff = now_ms().saturating_sub(window);
        if cutoff <= 0 {
            return Ok(());
        }
        let earliest = self.cluster.offsets(topic, source.partitions, Spec::Earliest)?;
        let at_cutoff = self.cluster.offsets(topic, source.partitions, Spec::Timestamp(cutoff))?;
        let end = self.cluster.offsets(topic, source.partitions, Spec::HighWatermark)?;
        let short = |p: &usize| earliest[*p] > 0 && earliest[*p] < end[*p] && earliest[*p] == at_cutoff[*p];
        let short: Vec<usize> = (0..earliest.len()).filter(short).collect();
        if !short.is_empty() {
            self.error("startup-checks.size-based-retention", format!(
                "partitions {short:?} of {topic} keep nothing older than delay.max plus one hour although they have \
                 evicted records: payloads are being removed before their dispatch time. Raise retention.bytes. (A \
                 partition without traffic for that long also looks like this.)"
            ));
        }
        Ok(())
    }

    fn tracker(&mut self, source: Option<&TopicFacts>) -> Option<TopicFacts> {
        const PATH: &str = "route.tracker";
        let topic = &self.config.route.tracker;
        let existing = match self.cluster.describe_topic(topic) {
            Ok(existing) => existing,
            Err(e) => {
                self.error(PATH, format!("could not describe the tracker topic {topic}: {e}"));
                return None;
            }
        };
        let facts = match existing {
            Some(facts) => facts,
            None if self.config.route.tracker_bootstrap == TrackerBootstrap::Fail => {
                let settings: Vec<String> = tracker_configs(self.config).iter().map(|(k, v)| format!("{k}={v}")).collect();
                self.error(PATH, format!(
                    "the tracker topic {topic} does not exist and route.tracker.bootstrap is FAIL. Create it with as many \
                     partitions as the source and {}", settings.join(", ")
                ));
                return None;
            }
            None => self.create_tracker(source)?,
        };
        self.guarded(PATH, "validate the tracker topic", |c| c.tracker_configs(source, &facts).map(drop));
        Some(facts)
    }

    fn create_tracker(&mut self, source: Option<&TopicFacts>) -> Option<TopicFacts> {
        const PATH: &str = "route.tracker";
        let topic = &self.config.route.tracker;
        let Some(source) = source else {
            self.error(PATH, format!("cannot create {topic} without knowing the source topic's partition count"));
            return None;
        };
        let configs = tracker_configs(self.config);
        match self.cluster.create_topic(topic, source.partitions, &configs) {
            Ok(()) => self.findings.push(Finding::info(PATH, format!("created {topic} with {} partition(s)", source.partitions))),
            // Another instance was faster. Its settings are checked like any others.
            Err(e) if e.code == code::TOPIC_ALREADY_EXISTS => {}
            Err(e) => {
                self.error(PATH, format!("could not create {topic}: {e}"));
                return None;
            }
        }
        let started = Instant::now();
        let mut wait = Duration::from_millis(20);
        loop {
            let seen = self.cluster.describe_topic(topic);
            if let Ok(Some(facts)) = &seen
                && facts.partitions == source.partitions && self.cluster.topic_configs(topic).is_ok() {
                    if started.elapsed() > Duration::from_secs(1) {
                        self.warning(PATH, format!("{topic} became visible only after {} ms: brokers are slow to learn of changes", started.elapsed().as_millis()));
                    }
                    return Some(facts.clone());
                }
            if started.elapsed() > VISIBILITY_BUDGET {
                self.error(PATH, format!("{topic} was created but is still not visible after {} s; try again", VISIBILITY_BUDGET.as_secs()));
                return None;
            }
            std::thread::sleep(wait);
            wait = (wait * 2).min(Duration::from_secs(1));
        }
    }

    /// Returns the tracker's `delete.retention.ms`.
    fn tracker_configs(&mut self, source: Option<&TopicFacts>, tracker: &TopicFacts) -> Result<i64, Error> {
        const PATH: &str = "route.tracker";
        let topic = &self.config.route.tracker;
        if let Some(source) = source.filter(|s| s.partitions != tracker.partitions) {
            self.error(PATH, format!(
                "{topic} has {} partition(s) and the source has {}; they must be equal. Grow the tracker first, then the source",
                tracker.partitions, source.partitions
            ));
        }
        let configs = self.cluster.topic_configs(topic)?;
        self.note_max_message(&configs);
        let policy = configs.get("cleanup.policy").map_or("delete", |p| p.trim());
        if policy != "compact" {
            self.error(PATH, format!(
                "{topic} has cleanup.policy={policy}, which can delete the only record of a scheduled entry. It must be exactly compact"
            ));
        }
        let retention = number(&configs, "delete.retention.ms", 24 * HOUR_MS);
        let floor = delete_retention_floor(self.config);
        if retention < floor {
            self.error(PATH, format!(
                "delete.retention.ms of {topic} is {retention}, below twice delay.max ({floor}): a replay could miss a \
                 completion and dispatch a record twice. Raise it, or lower delay.max after the longer entries have drained"
            ));
        }
        let lag = number(&configs, "min.compaction.lag.ms", 0);
        let floor = compaction_lag_floor(self.config);
        if lag < floor {
            self.error(PATH, format!("min.compaction.lag.ms of {topic} is {lag}, below {floor}. Raise it"));
        }
        let segment = number(&configs, "segment.ms", 7 * 24 * HOUR_MS);
        if segment > SEGMENT_MS {
            self.warning(PATH, format!("segment.ms of {topic} is {segment}; about {SEGMENT_MS} lets compaction keep up and keeps replays short"));
        }
        let kind = configs.get("message.timestamp.type").map_or("CreateTime", |t| t.trim());
        if kind != "LogAppendTime" {
            self.warning(PATH, format!("message.timestamp.type of {topic} is {kind}; LogAppendTime is recommended"));
        }
        self.tracker_acl();
        Ok(retention)
    }

    fn tracker_acl(&mut self) {
        const PATH: &str = "route.tracker.acl-principal";
        const WHY: &str = "Anyone who can write to the tracker can make cesium lose or repeat records";
        let mode = self.config.checks.tracker_acl;
        if mode == CheckMode::Skip {
            self.findings.push(Finding::info("startup-checks.tracker-acl", format!("SKIP: write access to the tracker was not checked. {WHY}")));
            return;
        }
        let topic = &self.config.route.tracker;
        let writers = match self.cluster.write_principals(topic) {
            Ok(w) => w,
            Err(e) => {
                let what = if matches!(e.code, code::SECURITY_DISABLED | code::UNSUPPORTED_VERSION) {
                    "the cluster has no authorizer, so write access to the tracker is not restricted".to_owned()
                } else {
                    format!("could not check who may write to {topic}: {e}")
                };
                self.by_mode(mode, PATH, format!("{what}. {WHY}. Restrict it, or set startup-checks.tracker-acl to WARN or SKIP if it is restricted by other means"));
                return;
            }
        };
        let Some(own) = &self.config.route.acl_principal else {
            self.by_mode(mode, PATH, format!("not set, so write access to {topic} cannot be checked (granted now: {writers:?}). {WHY}"));
            return;
        };
        if !writers.contains(own) {
            self.by_mode(mode, PATH, format!("{own} has no ALLOW WRITE ACL on {topic} (granted now: {writers:?}). Create it; cesium never changes ACLs"));
        }
        let others: Vec<&String> = writers.iter().filter(|w| *w != own).collect();
        if !others.is_empty() {
            self.by_mode(mode, PATH, format!("{others:?} may also write to {topic}. {WHY}. Revoke those grants"));
        }
    }

    /// A cursor older than the tombstones it depends on would repeat records.
    fn cursor_age(&mut self, tracker: &TopicFacts, delete_retention: i64) -> Result<(), Error> {
        let limit = delete_retention / 2;
        let cutoff = now_ms().saturating_sub(limit);
        if cutoff <= 0 {
            return Ok(());
        }
        let topic = &self.config.route.tracker;
        let committed: Vec<Element> = self.cluster.group_offsets(&self.config.dispatch_group())?;
        let committed: Vec<&Element> = committed.iter().filter(|e| e.topic == *topic && e.offset.offset >= 0).collect();
        if committed.is_empty() {
            return Ok(());
        }
        // The first offset that is young enough, which is the end if nothing arrived lately.
        let mut boundary = self.cluster.offsets(topic, tracker.partitions, Spec::Timestamp(cutoff))?;
        if boundary.iter().any(|b| *b < 0) {
            let end = self.cluster.offsets(topic, tracker.partitions, Spec::LastStable)?;
            for (b, end) in boundary.iter_mut().zip(end).filter(|(b, _)| **b < 0) {
                *b = end;
            }
        }
        let old = |e: &&&Element| boundary.get(e.offset.partition as usize).is_some_and(|b| e.offset.offset < *b);
        let old: Vec<i32> = committed.iter().filter(old).map(|e| e.offset.partition).collect();
        if !old.is_empty() {
            self.error("route.tracker", format!(
                "the committed cursors of partitions {old:?} of {topic} are older than half of delete.retention.ms \
                 ({limit} ms). Once they reach all of it, a restart could dispatch records twice. Raise \
                 delete.retention.ms (it applies at once) or get dispatch going again"
            ));
        }
        Ok(())
    }

    fn dlq(&mut self) {
        const PATH: &str = "route.dlq.topic";
        let Some(topic) = self.config.route.dlq.clone().filter(|_| needs_dlq(self.config)) else { return };
        if self.existing(&topic, PATH, "DLQ").is_none() {
            return;
        }
        self.guarded(PATH, "validate the DLQ topic", |c| {
            let configs = c.cluster.topic_configs(&topic)?;
            c.note_max_message(&configs);
            if number(&configs, "retention.ms", 0) == -1 && number(&configs, "retention.bytes", -1) == -1 {
                c.warning(PATH, format!("{topic} keeps everything forever. A flood of bad records could fill the disks; set retention.ms or retention.bytes"));
            }
            Ok(())
        });
    }

    fn destination(&mut self, source: Option<&TopicFacts>) {
        const PATH: &str = "route.destination.topic";
        let topic = self.config.route.destination.clone();
        let Some(facts) = self.existing(&topic, PATH, "destination") else { return };
        if let Some(source) = source.filter(|s| s.partitions != facts.partitions)
            && self.config.route.partitioning == RelayPartitioning::SourcePartition {
                self.error("route.relay.partitioning", format!(
                    "SOURCE_PARTITION needs equal partition counts, but {topic} has {} and the source has {}. Grow the \
                     smaller one or use BY_KEY", facts.partitions, source.partitions
                ));
            }
        // Only used to size batches, and reading topic settings may not be allowed there.
        if let Ok(configs) = self.cluster.topic_configs(&topic) {
            self.note_max_message(&configs);
        }
    }

    fn broker_number(&mut self, key: &str, path: &str) -> Option<i64> {
        let found = self.cluster.broker_configs().map_err(|e| e.to_string());
        let value = found.and_then(|c| c.get(key).and_then(|v| v.trim().parse().ok()).ok_or("not reported".to_owned()));
        value.map_err(|e| self.warning(path, format!("could not read the broker's {key} ({e}); check it against {path} yourself"))).ok()
    }

    fn offsets_retention(&mut self) {
        const PATH: &str = "startup-checks.max-tolerated-outage";
        let mode = self.config.checks.outage_check;
        let Some(minutes) = self.broker_number("offsets.retention.minutes", PATH) else { return };
        let outage = ms(self.config.checks.max_tolerated_outage);
        if minutes.saturating_mul(60_000) < outage {
            self.by_mode(mode, PATH, format!(
                "the broker forgets the offsets of a stopped group after {minutes} minutes, sooner than the outage to be \
                 tolerated ({outage} ms). After such an outage ingest would refuse to start. Raise offsets.retention.minutes"
            ));
        }
    }

    fn sidecar_budget(&mut self) -> usize {
        const PATH: &str = "dispatch.cursor.sidecar-max-bytes";
        let budget = self.config.dispatch.sidecar_max_bytes;
        let limit = self.broker_number("offset.metadata.max.bytes", PATH).and_then(|n| usize::try_from(n).ok());
        match limit {
            Some(limit) if budget > limit => {
                self.warning(PATH, format!("{budget} exceeds the broker's offset.metadata.max.bytes ({limit}); using {limit}"));
                limit
            }
            _ => budget,
        }
    }

    /// The committed source offsets must have been written for this very topic.
    fn recorded_identity(&mut self, live: &Identity) {
        const PATH: &str = "route.source.topic";
        let group = self.config.ingest_group();
        let committed = match self.cluster.group_offsets(&group) {
            Ok(c) => c,
            Err(e) => return self.error(PATH, format!("could not read the committed offsets of {group}: {e}")),
        };
        for e in committed.into_iter().filter(|e| e.topic == self.config.route.source) {
            if let Err(failure) = crate::ingest::check_identity(&e.offset, &e.topic, live) {
                self.error(PATH, failure.to_string());
            }
        }
    }
}
