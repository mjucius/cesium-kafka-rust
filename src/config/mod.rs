//! Configuration: one YAML file, overlaid by `CESIUM_` environment variables. The keys are those of
//! the Java implementation, so its files work here.

mod duration;
mod load;
mod memory;
mod validate;
mod yaml;

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

pub use load::{Loaded, load};
pub use memory::memory_limit_bytes;

/// Index memory per pending entry that budgets assume. Measured at 16 to 18 bytes; the rest covers
/// the open batch, sorting buffers and allocator overhead.
pub const INDEX_BYTES_PER_ENTRY: u64 = 32;
/// The index may use one part in this many of the memory limit.
pub const MEMORY_BUDGET_DIVISOR: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Error,
    Warning,
    Info,
}

/// One problem or note, tied to the configuration key (or topic property) it is about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Finding {
    pub severity: Severity,
    pub path: String,
    pub message: String,
}

impl Finding {
    pub fn new(severity: Severity, path: impl Into<String>, message: impl Into<String>) -> Self {
        Finding { severity, path: path.into(), message: message.into() }
    }
    pub fn error(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(Severity::Error, path, message)
    }
    pub fn warning(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(Severity::Warning, path, message)
    }
    pub fn info(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(Severity::Info, path, message)
    }
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let severity = match self.severity {
            Severity::Error => "ERROR",
            Severity::Warning => "WARNING",
            Severity::Info => "INFO",
        };
        write!(f, "{severity} {}: {}", self.path, self.message)
    }
}

/// Everything found, so that one run reports every problem.
#[derive(Clone, Debug, Default)]
pub struct Report(pub Vec<Finding>);

impl Report {
    pub fn count(&self, severity: Severity) -> usize {
        self.0.iter().filter(|f| f.severity == severity).count()
    }
    pub fn has_errors(&self) -> bool {
        self.count(Severity::Error) > 0
    }
    pub fn render(&self, title: &str) -> String {
        use fmt::Write;
        let mut out = format!(
            "{title}: {} error(s), {} warning(s)",
            self.count(Severity::Error),
            self.count(Severity::Warning)
        );
        for finding in &self.0 {
            let _ = write!(out, "\n  {finding}");
        }
        out
    }
}

/// Kafka client properties. `Debug` hides the values of secret keys.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Properties(pub BTreeMap<String, String>);

impl Properties {
    pub fn is_secret(key: &str) -> bool {
        let k = key.to_ascii_lowercase();
        k == "sasl.jaas.config"
            || k == "sasl.oauthbearer.config"
            || [".password", ".key", ".secret", ".credentials", ".pem", ".passphrase"].iter().any(|s| k.ends_with(s))
    }
}

impl fmt::Debug for Properties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();
        for (k, v) in &self.0 {
            map.entry(k, &if Self::is_secret(k) { "[redacted]" } else { v });
        }
        map.finish()
    }
}

/// An enum whose YAML spelling is its upper-case name, matched without regard to case.
macro_rules! choice {
    ($(#[$m:meta])* $name:ident { $($variant:ident = $text:literal),+ $(,)? }) => {
        $(#[$m])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum $name { $($variant),+ }
        impl $name {
            pub const NAMES: &'static [&'static str] = &[$($text),+];
            pub fn parse(text: &str) -> Option<Self> {
                $(if text.eq_ignore_ascii_case($text) { return Some(Self::$variant); })+
                None
            }
        }
    };
}

choice!(Role { Ingest = "INGEST", Dispatch = "DISPATCH" });
choice!(GroupProtocol { Classic = "CLASSIC", Consumer = "CONSUMER" });
choice!(TrackerBootstrap { Create = "CREATE", Fail = "FAIL" });
choice!(RelayTimestamp { Dispatch = "DISPATCH", Source = "SOURCE" });
choice!(RelayPartitioning { ByKey = "BY_KEY", SourcePartition = "SOURCE_PARTITION" });
choice!(MalformedHeaderPolicy { Dlq = "DLQ", RelayImmediate = "RELAY_IMMEDIATE", Fail = "FAIL" });
choice!(OverMaxPolicy { Dlq = "DLQ", Clamp = "CLAMP", Fail = "FAIL" });
choice!(
    /// What to do with a record that cannot be relayed or whose payload is gone.
    LossPolicy { Dlq = "DLQ", Drop = "DROP", Fail = "FAIL" }
);
choice!(CheckMode { Fail = "FAIL", Warn = "WARN", Skip = "SKIP" });
choice!(SizeBasedRetention { Fail = "FAIL", Acknowledged = "ACKNOWLEDGED" });

#[derive(Clone, Debug)]
pub struct Config {
    pub application_id: String,
    pub instance_id: String,
    pub roles: Vec<Role>,
    pub kafka: Kafka,
    pub route: Route,
    pub delay: Delay,
    pub stamp_provenance: bool,
    pub dispatch: Dispatch,
    pub observability: Observability,
    pub checks: StartupChecks,
}

#[derive(Clone, Debug)]
pub struct Kafka {
    pub group_protocol: GroupProtocol,
    pub properties: Properties,
    pub transaction_timeout: Duration,
    pub commit_retry: u32,
    pub ingest_consumer: Properties,
    pub tracker_consumer: Properties,
    pub seek_consumer: Properties,
    pub ingest_producer: Properties,
    pub dispatch_producer: Properties,
    pub admin: Properties,
}

#[derive(Clone, Debug)]
pub struct Route {
    pub source: String,
    pub destination: String,
    /// Resolved: never blank once an application id is set.
    pub tracker: String,
    pub tracker_bootstrap: TrackerBootstrap,
    pub acl_principal: Option<String>,
    pub dlq: Option<String>,
    pub timestamp: RelayTimestamp,
    pub partitioning: RelayPartitioning,
    pub on_unrelayable: LossPolicy,
}

#[derive(Clone, Debug)]
pub struct Delay {
    pub max: Duration,
    pub on_over_max: OverMaxPolicy,
    pub on_malformed_header: MalformedHeaderPolicy,
}

#[derive(Clone, Debug)]
pub struct Dispatch {
    pub batch_max_entries: usize,
    pub batch_max_bytes: usize,
    pub drain_max_slice: Duration,
    pub idle_cursor_interval: Duration,
    pub sidecar_max_bytes: usize,
    pub fetch_timeout: Duration,
    pub fetch_partition_floor: Duration,
    pub penalty_backoff: Duration,
    pub penalty_backoff_max: Duration,
    pub on_unfetchable: LossPolicy,
    pub max_pending_per_partition: usize,
    /// Zero derives it from the memory limit; see [`Dispatch::pending_cap`].
    pub max_pending_total: u64,
}

impl Dispatch {
    pub fn pending_cap(&self, memory_limit: u64) -> usize {
        let cap = match self.max_pending_total {
            0 => memory_limit / MEMORY_BUDGET_DIVISOR / INDEX_BYTES_PER_ENTRY,
            n => n,
        };
        usize::try_from(cap).unwrap_or(usize::MAX)
    }
}

#[derive(Clone, Debug)]
pub struct Observability {
    pub port: u16,
    pub bind_address: String,
    pub detailed_info: bool,
}

#[derive(Clone, Debug)]
pub struct StartupChecks {
    pub retention: CheckMode,
    pub size_based_retention: SizeBasedRetention,
    pub max_tolerated_outage: Duration,
    pub outage_check: CheckMode,
    pub tracker_acl: CheckMode,
    pub revalidation_interval: Duration,
}

pub const RANDOM_INSTANCE_ID: &str = "random";

#[cfg(test)]
impl Config {
    /// A valid configuration with `extra` YAML at the top level.
    pub fn sample(extra: &str) -> Self {
        let mut nested = String::new();
        nested.push_str("application-id: app\ninstance-id: i0\nroute:\n  source: {topic: in}\n  destination: {topic: out}\n  dlq: {topic: dead}\n");
        nested.push_str("  tracker: {bootstrap: CREATE, acl-principal: \"User:cesium\"}\nkafka:\n  properties: {bootstrap.servers: \"k:9092\"}\n");
        nested.push_str(extra);
        load("sample", &nested, &Default::default(), 1 << 30).unwrap_or_else(|r| panic!("{}", r.render("sample"))).config
    }
}

impl Config {
    pub fn has_role(&self, role: Role) -> bool {
        self.roles.contains(&role)
    }
    pub fn ingest_group(&self) -> String {
        format!("cesium.{}.ingest", self.application_id)
    }
    pub fn dispatch_group(&self) -> String {
        format!("cesium.{}.dispatch", self.application_id)
    }
    /// The property maps with the configuration path of each.
    pub fn property_maps(&self) -> [(&'static str, &Properties); 7] {
        let k = &self.kafka;
        [
            ("kafka.properties", &k.properties),
            ("kafka.ingest-consumer.properties", &k.ingest_consumer),
            ("kafka.tracker-consumer.properties", &k.tracker_consumer),
            ("kafka.seek-consumer.properties", &k.seek_consumer),
            ("kafka.ingest-producer.properties", &k.ingest_producer),
            ("kafka.dispatch-producer.properties", &k.dispatch_producer),
            ("kafka.admin.properties", &k.admin),
        ]
    }
}
