//! File, environment overlay, `${env:VAR}` interpolation, binding, validation: in that order.

use super::yaml::{self, Node};
use super::*;

/// Reserved names under the `CESIUM_` prefix. The last one belongs to the Java start script.
const RESERVED: &[&str] = &[
    "CESIUM_CONFIG",
    "CESIUM_KAFKA_OPTS",
    #[cfg(feature = "crashpoints")]
    crate::crash::VARIABLE,
];

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Scalar,
    List,
    Map,
}
use Kind::{List, Map, Scalar};

/// Every key there is, by full path.
const SCHEMA: &[(&str, Kind)] = &[
    ("application-id", Scalar),
    ("instance-id", Scalar),
    ("roles", List),
    ("kafka.group-protocol", Scalar),
    ("kafka.properties", Map),
    ("kafka.transactions.timeout", Scalar),
    ("kafka.transactions.commit-retry", Scalar),
    ("kafka.ingest-consumer.properties", Map),
    ("kafka.tracker-consumer.properties", Map),
    ("kafka.seek-consumer.properties", Map),
    ("kafka.ingest-producer.properties", Map),
    ("kafka.dispatch-producer.properties", Map),
    ("kafka.admin.properties", Map),
    ("route.source.topic", Scalar),
    ("route.destination.topic", Scalar),
    ("route.tracker.topic", Scalar),
    ("route.tracker.bootstrap", Scalar),
    ("route.tracker.acl-principal", Scalar),
    ("route.dlq.topic", Scalar),
    ("route.relay.timestamp", Scalar),
    ("route.relay.partitioning", Scalar),
    ("route.relay.on-unrelayable", Scalar),
    ("delay.max", Scalar),
    ("delay.on-over-max", Scalar),
    ("delay.on-malformed-header", Scalar),
    ("headers.stamp-provenance", Scalar),
    ("dispatch.batch.max-entries", Scalar),
    ("dispatch.batch.max-bytes", Scalar),
    ("dispatch.drain.max-slice", Scalar),
    ("dispatch.idle-cursor-interval", Scalar),
    ("dispatch.cursor.sidecar-max-bytes", Scalar),
    ("dispatch.fetch.timeout", Scalar),
    ("dispatch.fetch.partition-time-floor", Scalar),
    ("dispatch.fetch.penalty.backoff", Scalar),
    ("dispatch.fetch.penalty.backoff-max", Scalar),
    ("dispatch.on-unfetchable-payload", Scalar),
    ("dispatch.max-pending-per-partition", Scalar),
    ("dispatch.max-pending-total", Scalar),
    ("observability.port", Scalar),
    ("observability.bind-address", Scalar),
    ("observability.detailed-info", Scalar),
    ("startup-checks.retention", Scalar),
    ("startup-checks.size-based-retention", Scalar),
    ("startup-checks.max-tolerated-outage", Scalar),
    ("startup-checks.outage-check", Scalar),
    ("startup-checks.tracker-acl", Scalar),
    ("startup-checks.revalidation-interval", Scalar),
];

fn kind(path: &str) -> Option<Kind> {
    SCHEMA.iter().find(|(p, _)| *p == path).map(|(_, k)| *k)
}

fn is_section(path: &str) -> bool {
    SCHEMA.iter().any(|(p, _)| p.strip_prefix(path).is_some_and(|rest| rest.starts_with('.')))
}

#[derive(Debug)]
pub struct Loaded {
    pub config: Config,
    /// Warnings and notes. Never holds errors.
    pub report: Report,
}

/// Loads and validates a configuration from the text of its file. `env` is the whole environment.
pub fn load(file: &str, text: &str, env: &BTreeMap<String, String>, memory_limit: u64) -> Result<Loaded, Report> {
    let mut tree = match yaml::parse(text) {
        Ok(Node::Null) => Node::Map(Vec::new()),
        Ok(map @ Node::Map(_)) => map,
        Ok(_) => return Err(Report(vec![Finding::error(file, "the top level must be a mapping.")])),
        Err(e) => return Err(Report(vec![Finding::error(file, e)])),
    };
    let mut found = Vec::new();
    unknown_keys(&tree, "", &mut found);
    overlay(&mut tree, env, &mut found);
    interpolate(&mut tree, "", env, &mut found);
    if !found.is_empty() {
        return Err(Report(found));
    }
    let config = bind(&tree)?;
    let report = Report(validate::validate(&config, memory_limit));
    if report.has_errors() { Err(report) } else { Ok(Loaded { config, report }) }
}

fn join(path: &str, key: &str) -> String {
    if path.is_empty() { key.to_owned() } else { format!("{path}.{key}") }
}

fn unknown_keys(node: &Node, path: &str, found: &mut Vec<Finding>) {
    let Node::Map(entries) = node else { return };
    for (key, value) in entries {
        let child = join(path, key);
        // A dot inside a key would otherwise pass as a path.
        if !key.contains('.') && kind(&child).is_some() {
            continue;
        }
        if !key.contains('.') && is_section(&child) {
            unknown_keys(value, &child, found);
            continue;
        }
        let message = format!("unknown configuration key{}.", suggestion(path, key));
        found.push(Finding::error(crate::util::printable(&child, 200), message));
    }
}

fn suggestion(path: &str, key: &str) -> String {
    let squash = |s: &str| s.to_ascii_lowercase().replace('-', "");
    let prefix = if path.is_empty() { String::new() } else { format!("{path}.") };
    let sibling = SCHEMA
        .iter()
        .filter_map(|(p, _)| p.strip_prefix(prefix.as_str())?.split('.').next())
        .find(|known| squash(known) == squash(key));
    let moved = match (path, key) {
        ("", "transactions") => Some("kafka.transactions"),
        ("", "relay") => Some("route.relay"),
        _ => None,
    };
    moved.or(sibling).map_or(String::new(), |s| format!("; did you mean '{s}'?"))
}

fn overlay(tree: &mut Node, env: &BTreeMap<String, String>, found: &mut Vec<Finding>) {
    for (name, value) in env {
        let Some(rest) = name.strip_prefix("CESIUM_") else { continue };
        if RESERVED.contains(&name.as_str()) {
            continue;
        }
        let segments: Vec<String> = rest.split("__").map(str::to_ascii_lowercase).collect();
        match resolve(&segments) {
            Some((path, key)) => {
                let mut node = &mut *tree;
                for segment in path.split('.') {
                    node = node.entry(segment);
                }
                *node = match key {
                    Some(key) => {
                        *node.entry(&key) = Node::Text(value.clone());
                        continue;
                    }
                    None if kind(&path) == Some(List) => Node::List(
                        value.split(',').map(str::trim).filter(|s| !s.is_empty()).map(|s| Node::Text(s.into())).collect(),
                    ),
                    None => Node::Text(value.clone()),
                };
            }
            None => found.push(Finding::error(
                name,
                format!(
                    "unknown environment variable: no configuration key matches '{}'. After the CESIUM_ prefix, \
                     '__' separates path segments, as in CESIUM_ROUTE__SOURCE__TOPIC.",
                    segments.join(".").replace('_', "-")
                ),
            )),
        }
    }
}

/// The schema path that the segments name, and the key inside it if it is an open map.
fn resolve(segments: &[String]) -> Option<(String, Option<String>)> {
    if segments.iter().any(String::is_empty) {
        return None;
    }
    let mut path = String::new();
    for (i, segment) in segments.iter().enumerate() {
        path = join(&path, &segment.replace('_', "-"));
        match kind(&path) {
            Some(Map) if i + 1 < segments.len() => {
                return Some((path, Some(segments[i + 1..].join(".").replace('_', "."))));
            }
            Some(Map) => return None,
            Some(_) => return (i + 1 == segments.len()).then_some((path, None)),
            None if is_section(&path) => {}
            None => return None,
        }
    }
    None
}

fn interpolate(node: &mut Node, path: &str, env: &BTreeMap<String, String>, found: &mut Vec<Finding>) {
    match node {
        Node::Map(entries) => entries.iter_mut().for_each(|(k, v)| interpolate(v, &join(path, k), env, found)),
        Node::List(items) => {
            items.iter_mut().enumerate().for_each(|(i, v)| interpolate(v, &format!("{path}[{i}]"), env, found));
        }
        Node::Null => {}
        Node::Text(text) => {
            let mut out = String::new();
            let mut rest = text.as_str();
            while let Some(start) = rest.find("${env:") {
                let name = &rest[start + 6..];
                let len = name.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(name.len());
                let valid = len > 0 && !name.as_bytes()[0].is_ascii_digit() && name[len..].starts_with('}');
                if !valid {
                    out.push_str(&rest[..start + 6]);
                    rest = name;
                    continue;
                }
                out.push_str(&rest[..start]);
                match env.get(&name[..len]) {
                    Some(value) => out.push_str(value),
                    None => found.push(Finding::error(
                        path,
                        format!("refers to the environment variable '{}', which is not set.", &name[..len]),
                    )),
                }
                rest = &name[len + 1..];
            }
            out.push_str(rest);
            *text = out;
        }
    }
}

/// Typed access to the tree. Problems name the key and what was expected, never the value, because
/// the value may have come from a secret.
struct Binder<'a> {
    root: &'a Node,
    found: Vec<Finding>,
}

impl<'a> Binder<'a> {
    fn node(&self, path: &str) -> Option<&'a Node> {
        debug_assert!(kind(path).is_some(), "{path}");
        let mut node = self.root;
        for key in path.split('.') {
            node = node.get(key)?;
        }
        (*node != Node::Null).then_some(node)
    }

    fn wrong(&mut self, path: &str, expected: &str) {
        self.found.push(Finding::error(path, format!("expected {expected} (the value is not shown).")));
    }

    fn scalar<T>(&mut self, path: &str, expected: &str, default: T, parse: impl Fn(&str) -> Option<T>) -> T {
        match self.node(path) {
            None => return default,
            Some(Node::Text(text)) => {
                if let Some(value) = parse(text.trim()) {
                    return value;
                }
            }
            Some(_) => {}
        }
        self.wrong(path, expected);
        default
    }

    fn text(&mut self, path: &str) -> Option<String> {
        self.scalar(path, "a string", None, |t| Some(Some(t.to_owned()))).filter(|t| !t.is_empty())
    }

    fn integer<T: TryFrom<i64>>(&mut self, path: &str, default: T, min: i64, max: i64) -> T {
        let expected = if max == i64::MAX { format!("an integer of at least {min}") } else { format!("an integer in [{min}, {max}]") };
        self.scalar(path, &expected, default, |t| {
            let n: i64 = t.replace('_', "").parse().ok()?;
            if (min..=max).contains(&n) { T::try_from(n).ok() } else { None }
        })
    }

    fn duration(&mut self, path: &str, default_ms: u64) -> Duration {
        let ms = self.scalar(path, "an ISO-8601 duration of at least PT0.001S, such as PT30S, PT5M or P1D", default_ms, |t| {
            duration::parse_ms(t).filter(|ms| *ms >= 1).map(|ms| ms as u64)
        });
        Duration::from_millis(ms)
    }

    fn boolean(&mut self, path: &str, default: bool) -> bool {
        self.scalar(path, "true or false", default, |t| match t.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        })
    }

    fn choice<T>(&mut self, path: &str, default: T, names: &[&str], parse: fn(&str) -> Option<T>) -> T {
        self.scalar(path, &format!("one of {}", names.join(", ")), default, parse)
    }

    fn properties(&mut self, path: &str) -> Properties {
        let mut out = BTreeMap::new();
        match self.node(path) {
            None => {}
            Some(Node::Map(entries)) => {
                for (key, value) in entries {
                    match value {
                        Node::Text(value) => {
                            out.insert(key.clone(), value.clone());
                        }
                        // Lists are a natural way to write bootstrap.servers and the like.
                        Node::List(items) if items.iter().all(|i| matches!(i, Node::Text(_))) => {
                            let items: Vec<_> = items.iter().filter_map(|i| if let Node::Text(t) = i { Some(t.as_str()) } else { None }).collect();
                            out.insert(key.clone(), items.join(","));
                        }
                        _ => self.wrong(&format!("{path}.{key}"), "a string"),
                    }
                }
            }
            Some(_) => self.wrong(path, "a mapping of Kafka client properties"),
        }
        Properties(out)
    }

    fn roles(&mut self) -> Vec<Role> {
        let expected = "a list of roles, each one of INGEST, DISPATCH";
        let items = match self.node("roles") {
            None => return vec![Role::Ingest, Role::Dispatch],
            Some(Node::List(items)) => items.as_slice(),
            Some(_) => &[Node::Null],
        };
        let mut roles = Vec::new();
        for item in items {
            match item {
                Node::Text(t) if Role::parse(t.trim()).is_some() => roles.extend(Role::parse(t.trim())),
                _ => {
                    self.wrong("roles", expected);
                    break;
                }
            }
        }
        roles
    }
}

fn bind(tree: &Node) -> Result<Config, Report> {
    const MAX: i64 = i64::MAX;
    const INT: i64 = i32::MAX as i64;
    let mut b = Binder { root: tree, found: Vec::new() };
    // A scalar where a section belongs would otherwise read as "nothing configured".
    for (path, _) in SCHEMA {
        let mut node = tree;
        let mut at = String::new();
        for key in path.split('.') {
            if !matches!(node, Node::Map(_) | Node::Null) {
                if !b.found.iter().any(|f| f.path == at) {
                    b.wrong(&at, "a mapping");
                }
                break;
            }
            at = join(&at, key);
            match node.get(key) {
                Some(child) => node = child,
                None => break,
            }
        }
    }
    let application_id = b.text("application-id").unwrap_or_default();
    let config = Config {
        instance_id: b.text("instance-id").unwrap_or_default(),
        roles: b.roles(),
        kafka: Kafka {
            group_protocol: b.choice("kafka.group-protocol", GroupProtocol::Classic, GroupProtocol::NAMES, GroupProtocol::parse),
            properties: b.properties("kafka.properties"),
            transaction_timeout: b.duration("kafka.transactions.timeout", 30_000),
            commit_retry: b.integer("kafka.transactions.commit-retry", 5, 1, INT),
            ingest_consumer: b.properties("kafka.ingest-consumer.properties"),
            tracker_consumer: b.properties("kafka.tracker-consumer.properties"),
            seek_consumer: b.properties("kafka.seek-consumer.properties"),
            ingest_producer: b.properties("kafka.ingest-producer.properties"),
            dispatch_producer: b.properties("kafka.dispatch-producer.properties"),
            admin: b.properties("kafka.admin.properties"),
        },
        route: Route {
            source: b.text("route.source.topic").unwrap_or_default(),
            destination: b.text("route.destination.topic").unwrap_or_default(),
            tracker: b.text("route.tracker.topic").unwrap_or_else(|| format!("cesium.{application_id}.tracker")),
            tracker_bootstrap: b.choice("route.tracker.bootstrap", TrackerBootstrap::Create, TrackerBootstrap::NAMES, TrackerBootstrap::parse),
            acl_principal: b.text("route.tracker.acl-principal"),
            dlq: b.text("route.dlq.topic"),
            timestamp: b.choice("route.relay.timestamp", RelayTimestamp::Dispatch, RelayTimestamp::NAMES, RelayTimestamp::parse),
            partitioning: b.choice("route.relay.partitioning", RelayPartitioning::ByKey, RelayPartitioning::NAMES, RelayPartitioning::parse),
            on_unrelayable: b.choice("route.relay.on-unrelayable", LossPolicy::Dlq, LossPolicy::NAMES, LossPolicy::parse),
        },
        delay: Delay {
            max: b.duration("delay.max", 86_400_000),
            on_over_max: b.choice("delay.on-over-max", OverMaxPolicy::Dlq, OverMaxPolicy::NAMES, OverMaxPolicy::parse),
            on_malformed_header: b.choice("delay.on-malformed-header", MalformedHeaderPolicy::Dlq, MalformedHeaderPolicy::NAMES, MalformedHeaderPolicy::parse),
        },
        stamp_provenance: b.boolean("headers.stamp-provenance", true),
        dispatch: Dispatch {
            batch_max_entries: b.integer("dispatch.batch.max-entries", 10_000, 1, INT),
            batch_max_bytes: b.integer("dispatch.batch.max-bytes", 32 << 20, 1, MAX),
            drain_max_slice: b.duration("dispatch.drain.max-slice", 60_000),
            idle_cursor_interval: b.duration("dispatch.idle-cursor-interval", 30_000),
            sidecar_max_bytes: b.integer("dispatch.cursor.sidecar-max-bytes", 3072, 128, 1 << 20),
            fetch_timeout: b.duration("dispatch.fetch.timeout", 30_000),
            fetch_partition_floor: b.duration("dispatch.fetch.partition-time-floor", 2_000),
            penalty_backoff: b.duration("dispatch.fetch.penalty.backoff", 50),
            penalty_backoff_max: b.duration("dispatch.fetch.penalty.backoff-max", 10_000),
            on_unfetchable: b.choice("dispatch.on-unfetchable-payload", LossPolicy::Dlq, LossPolicy::NAMES, LossPolicy::parse),
            max_pending_per_partition: b.integer("dispatch.max-pending-per-partition", 2_000_000, 1, MAX),
            max_pending_total: b.integer("dispatch.max-pending-total", 0, 0, MAX),
        },
        observability: Observability {
            port: b.integer("observability.port", 8081, 1, 65_535),
            bind_address: b.text("observability.bind-address").unwrap_or_else(|| "0.0.0.0".into()),
            detailed_info: b.boolean("observability.detailed-info", false),
        },
        checks: StartupChecks {
            retention: b.choice("startup-checks.retention", CheckMode::Fail, CheckMode::NAMES, CheckMode::parse),
            size_based_retention: b.choice("startup-checks.size-based-retention", SizeBasedRetention::Fail, SizeBasedRetention::NAMES, SizeBasedRetention::parse),
            max_tolerated_outage: b.duration("startup-checks.max-tolerated-outage", 7 * 86_400_000),
            outage_check: b.choice("startup-checks.outage-check", CheckMode::Fail, CheckMode::NAMES, CheckMode::parse),
            tracker_acl: b.choice("startup-checks.tracker-acl", CheckMode::Warn, CheckMode::NAMES, CheckMode::parse),
            revalidation_interval: b.duration("startup-checks.revalidation-interval", 300_000),
        },
        application_id,
    };
    if b.found.is_empty() { Ok(config) } else { Err(Report(b.found)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = "application-id: app\ninstance-id: i0\nroute:\n  source: {topic: in}\n  destination: {topic: out}\n  dlq: {topic: dead}\nkafka:\n  properties:\n    bootstrap.servers: k:9092\n";

    fn run(text: &str, env: &[(&str, &str)]) -> Result<Loaded, Report> {
        let env = env.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        load("test.yaml", text, &env, 1 << 30)
    }

    fn errors(text: &str, env: &[(&str, &str)]) -> String {
        run(text, env).expect_err("should be rejected").render("config")
    }

    #[test]
    fn minimal_file_gets_the_documented_defaults() {
        let c = run(MINIMAL, &[]).unwrap().config;
        assert_eq!(c.route.tracker, "cesium.app.tracker");
        assert_eq!(c.delay.max, Duration::from_secs(86_400));
        assert_eq!((c.dispatch.batch_max_entries, c.dispatch.batch_max_bytes), (10_000, 33_554_432));
        assert_eq!(c.dispatch.pending_cap(1 << 30), 16_777_216);
        assert_eq!(c.roles, [Role::Ingest, Role::Dispatch]);
    }

    #[test]
    fn environment_wins_and_reaches_property_maps() {
        let c = run(
            MINIMAL,
            &[
                ("CESIUM_ROUTE__SOURCE__TOPIC", "other"),
                ("CESIUM_ROLES", "ingest, "),
                ("CESIUM_KAFKA__PROPERTIES__BOOTSTRAP_SERVERS", "x:1,y:2"),
                ("CESIUM_KAFKA__TRACKER_CONSUMER__PROPERTIES__MAX_POLL_INTERVAL_MS", "600000"),
                ("CESIUM_CONFIG", "ignored"),
                ("CESIUM_KAFKA_OPTS", "-Xmx1g"),
            ],
        )
        .unwrap()
        .config;
        assert_eq!(c.route.source, "other");
        assert_eq!(c.roles, [Role::Ingest]);
        assert_eq!(c.kafka.properties.0["bootstrap.servers"], "x:1,y:2");
        assert_eq!(c.kafka.tracker_consumer.0["max.poll.interval.ms"], "600000");
    }

    #[test]
    fn every_unknown_key_is_reported_with_a_hint() {
        let e = errors(
            "applicationId: x\nrelay: {}\ndispatch:\n  batch: {maxEntries: 1}\nroute.source.topic: t\n",
            &[("CESIUM_ROUTE__SORCE__TOPIC", "x"), ("CESIUM_KAFKA__PROPERTIES", "x"), ("CESIUM_", "x")],
        );
        for part in ["did you mean 'application-id'", "did you mean 'route.relay'", "did you mean 'max-entries'", "route.source.topic: unknown", "'route.sorce.topic'", "7 error(s)"] {
            assert!(e.contains(part), "{part} missing from {e}");
        }
    }

    #[test]
    fn interpolation() {
        let text = format!("{MINIMAL}    sasl.password: \"a${{env:P}}b${{env:P}}$${{env:}}\"\n");
        let c = run(&text, &[("P", "s3${env:P}")]).unwrap().config;
        assert_eq!(c.kafka.properties.0["sasl.password"], "as3${env:P}bs3${env:P}$${env:}");
        assert!(!format!("{c:?}").contains("s3$"));
        assert!(errors(&text, &[]).contains("'P', which is not set"));
    }

    #[test]
    fn bad_values_are_all_reported_and_never_shown() {
        let e = errors(
            "delay: {max: hunter2}\nroles: [hunter2]\nheaders: hunter2\nobservability: {port: 70000}\ndispatch: {batch: {max-entries: 0}, on-unfetchable-payload: hunter2}\n",
            &[],
        );
        assert!(!e.contains("hunter2"), "{e}");
        for path in ["delay.max", "roles", "headers", "observability.port", "dispatch.batch.max-entries", "on-unfetchable-payload"] {
            assert!(e.contains(path), "{path} missing from {e}");
        }
    }

    #[test]
    fn the_java_example_file_loads() {
        let text = include_str!("../../config/cesium-example.yaml");
        run(text, &[]).unwrap();
    }
}
