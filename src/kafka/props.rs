//! Client properties: the engine's defaults, the operator's `properties` maps, and the settings
//! exactly-once delivery depends on, in rising order of precedence.
//!
//! Operators write Kafka's own (Java client) property names or librdkafka's. This module
//! translates the former.

use super::conf::{Check, check_property};
use crate::config::{Config, Finding, GroupProtocol, Properties};
use std::collections::BTreeMap;

/// Settings the engine owns, and why.
const LOCKED: &[(&str, &str)] = &[
    ("group.id", "derived from application-id. Another group would separate offsets from the transactions that commit them."),
    ("group.instance.id", "derived from instance-id, so that a rolling restart moves no partitions."),
    ("transactional.id", "always cesium.<application-id>.<role>.<instance-id>.0, so that a restart fences its predecessor's open transaction at once."),
    ("enable.auto.commit", "always false. Offsets are committed only inside transactions."),
    ("auto.commit.enable", "always false. Offsets are committed only inside transactions."),
    ("enable.auto.offset.store", "always false. Offsets are committed only inside transactions."),
    ("offset.store.method", "always the broker. Offsets are committed only inside transactions."),
    ("isolation.level", "always read_committed. Reading uncommitted data would relay aborted records and break takeover ordering."),
    ("auto.offset.reset", "always none. An automatic reset would silently lose or repeat records once committed offsets expire."),
    ("enable.idempotence", "always true. Transactions need it."),
    ("enable.gapless.guarantee", "not used with transactions."),
    ("enable.partition.eof", "the engine needs its own setting on each consumer."),
    ("delivery.report.only.error", "the engine needs its own setting."),
    ("key.serializer", "keys are relayed as raw bytes."),
    ("value.serializer", "values are relayed as raw bytes."),
    ("key.deserializer", "keys are relayed as raw bytes."),
    ("value.deserializer", "values are relayed as raw bytes."),
    ("plugin.library.paths", "loading code into the relay is not supported."),
    ("interceptor.classes", "loading code into the relay is not supported."),
    ("interceptors", "loading code into the relay is not supported."),
    ("log.queue", "the engine does its own logging."),
    ("enabled_events", "the engine does its own event handling."),
];

/// Java client settings with no counterpart here. They cannot affect safety, so they are accepted
/// with a warning.
const NO_EFFECT: &[&str] = &[
    "max.block.ms",
    "default.api.timeout.ms",
    "socket.connection.setup.timeout.max.ms",
    "bootstrap.resolve.timeout.ms",
    "exclude.internal.topics",
    "metric.reporters",
    "metrics.num.samples",
    "metrics.recording.level",
    "metrics.sample.window.ms",
    "auto.include.jmx.reporter",
    "partitioner.adaptive.partitioning.enable",
    "partitioner.availability.timeout.ms",
    "partitioner.ignore.keys",
    "enable.auto.create.topics",
];

/// Overridden by a typed configuration key.
const TYPED: &[(&str, &str)] =
    &[("transaction.timeout.ms", "kafka.transactions.timeout"), ("group.protocol", "kafka.group-protocol")];

const CONSUMER_ONLY: &[&str] = &[
    "partition.assignment.strategy",
    "session.timeout.ms",
    "heartbeat.interval.ms",
    "group.protocol.type",
    "group.remote.assignor",
    "coordinator.query.interval.ms",
    "max.poll.interval.ms",
    "max.poll.records",
    "auto.commit.interval.ms",
    "queued.min.messages",
    "queued.max.messages.kbytes",
    "fetch.wait.max.ms",
    "fetch.queue.backoff.ms",
    "fetch.message.max.bytes",
    "max.partition.fetch.bytes",
    "fetch.max.bytes",
    "fetch.min.bytes",
    "fetch.error.backoff.ms",
    "check.crcs",
];

const PRODUCER_ONLY: &[&str] = &[
    "queue.buffering.max.messages",
    "queue.buffering.max.kbytes",
    "queue.buffering.max.ms",
    "linger.ms",
    "message.send.max.retries",
    "retries",
    "queue.buffering.backpressure.threshold",
    "compression.codec",
    "compression.type",
    "compression.level",
    "batch.num.messages",
    "batch.size",
    "sticky.partitioning.linger.ms",
    "request.required.acks",
    "acks",
    "request.timeout.ms",
    "message.timeout.ms",
    "delivery.timeout.ms",
    "queuing.strategy",
    "partitioner",
];

const MAX_POLL_RECORDS: &str = "max.poll.records";

struct Translator<'a> {
    input: &'a BTreeMap<String, String>,
    out: Vec<(String, String)>,
    findings: Vec<(bool, String, String)>,
}

impl Translator<'_> {
    fn put(&mut self, key: &str, value: impl Into<String>) {
        self.out.push((key.to_owned(), value.into()));
    }
    fn error(&mut self, key: &str, message: impl Into<String>) {
        self.findings.push((true, key.to_owned(), message.into()));
    }
    fn warn(&mut self, key: &str, message: impl Into<String>) {
        self.findings.push((false, key.to_owned(), message.into()));
    }

    fn property(&mut self, key: &str, value: &str) {
        if let Some((_, why)) = LOCKED.iter().find(|(k, _)| *k == key) {
            return self.error(key, format!("set by cesium and cannot be changed: {why}"));
        }
        if let Some((_, typed)) = TYPED.iter().find(|(k, _)| *k == key) {
            return self.warn(key, format!("has no effect; use {typed}."));
        }
        if NO_EFFECT.contains(&key) {
            return self.warn(key, "has no effect in this implementation.");
        }
        match key {
            "send.buffer.bytes" | "receive.buffer.bytes" => {
                let value = if value == "-1" { "0" } else { value };
                self.put(&format!("socket.{key}"), value);
            }
            "connections.max.idle.ms" if value == "-1" => self.put(key, "0"),
            "fetch.max.wait.ms" => self.put("fetch.wait.max.ms", value),
            "max.request.size" => self.put("message.max.bytes", value),
            "metadata.max.age.ms" => self.put("topic.metadata.refresh.interval.ms", value),
            "request.timeout.ms" => {
                self.put("socket.timeout.ms", value);
                self.put(key, value);
            }
            "buffer.memory" => match value.parse::<u64>() {
                Ok(bytes) => self.put("queue.buffering.max.kbytes", (bytes / 1024).max(1).to_string()),
                Err(_) => self.error(key, "must be a number of bytes."),
            },
            "security.protocol" => self.put(key, value.to_ascii_lowercase()),
            "acks" | "request.required.acks" if !matches!(value, "all" | "-1") => {
                self.error(key, "must be all; transactions need it.");
            }
            "partitioner.class" => self.error(key, "cannot load a Java class. Keyed records already use Kafka's default murmur2 partitioning; librdkafka's `partitioner` property selects another."),
            "partition.assignment.strategy" => self.assignors(key, value),
            "compression.gzip.level" | "compression.lz4.level" | "compression.zstd.level" => {
                self.warn(key, "has no effect; use compression.level, which applies to the compression.type in use.");
            }
            "sasl.jaas.config" => self.jaas(key, value),
            _ if key.starts_with("ssl.") => self.tls(key, value),
            _ if key.ends_with(".class") || key.ends_with(".classes") || key == "security.providers" => {
                self.error(key, "names a Java class, which this implementation cannot load.");
            }
            _ => self.put(key, value),
        }
    }

    fn assignors(&mut self, key: &str, value: &str) {
        let mut names = Vec::new();
        for class in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            names.push(match class.rsplit('.').next().unwrap_or(class) {
                "CooperativeStickyAssignor" | "cooperative-sticky" => "cooperative-sticky",
                "RangeAssignor" | "range" => "range",
                "RoundRobinAssignor" | "roundrobin" => "roundrobin",
                _ => return self.error(key, "must list only the CooperativeSticky, Range or RoundRobin assignors."),
            });
        }
        // The client cannot offer both rebalance protocols at once. Cooperative moves less.
        if names.contains(&"cooperative-sticky") {
            names = vec!["cooperative-sticky"];
        }
        self.put(key, names.join(","));
    }

    fn jaas(&mut self, key: &str, value: &str) {
        let module = value.split_whitespace().next().unwrap_or("");
        let module = module.rsplit('.').next().unwrap_or("");
        let Some(options) = jaas_options(value) else {
            return self.error(key, "could not be read. Set sasl.username and sasl.password instead.");
        };
        let mut need = |from: &str, to: &str| match options.get(from) {
            Some(v) => self.put(to, v),
            None => self.error(key, format!("has no {from} option.")),
        };
        match module {
            "PlainLoginModule" | "ScramLoginModule" => {
                need("username", "sasl.username");
                need("password", "sasl.password");
            }
            "OAuthBearerLoginModule" => {
                need("clientId", "sasl.oauthbearer.client.id");
                need("clientSecret", "sasl.oauthbearer.client.secret");
                if let Some(scope) = options.get("scope") {
                    self.put("sasl.oauthbearer.scope", scope);
                }
                self.put("sasl.oauthbearer.method", "oidc");
            }
            "Krb5LoginModule" => self.error(key, "for Kerberos, set sasl.kerberos.keytab and sasl.kerberos.principal instead."),
            _ => self.error(key, "names an unsupported login module; Plain, Scram and OAuthBearer are supported."),
        }
    }

    fn tls(&mut self, key: &str, value: &str) {
        const PEM_HELP: &str = "must be a PEM file. Convert a Java keystore with: keytool -importkeystore -srckeystore s.jks \
             -destkeystore s.p12 -deststoretype PKCS12, then openssl pkcs12 -in s.p12 -out s.pem";
        let store_type = |kind: &str| {
            let named = self.input.get(&format!("ssl.{kind}.type")).map(|t| t.to_ascii_uppercase());
            named.unwrap_or_else(|| {
                let path = value.to_ascii_lowercase();
                let is = |ends: &[&str]| ends.iter().any(|e| path.ends_with(e));
                if is(&[".pem", ".crt", ".cer"]) { "PEM" } else if is(&[".p12", ".pfx"]) { "PKCS12" } else { "JKS" }.to_owned()
            })
        };
        match key {
            "ssl.truststore.location" => match store_type("truststore").as_str() {
                "PEM" => self.put("ssl.ca.location", value),
                _ => self.error(key, PEM_HELP),
            },
            "ssl.keystore.location" => match store_type("keystore").as_str() {
                "PEM" => {
                    self.put("ssl.certificate.location", value);
                    self.put("ssl.key.location", value);
                }
                "PKCS12" => self.put(key, value),
                _ => self.error(key, format!("{PEM_HELP}. A PKCS12 file also works here.")),
            },
            "ssl.truststore.certificates" => self.put("ssl.ca.pem", value),
            "ssl.keystore.certificate.chain" => self.put("ssl.certificate.pem", value),
            "ssl.keystore.key" => self.put("ssl.key.pem", value),
            "ssl.truststore.type" | "ssl.keystore.type" => {}
            "ssl.truststore.password" => self.warn(key, "has no effect; a PEM file of certificates needs no password."),
            "ssl.endpoint.identification.algorithm" if value.is_empty() || value.eq_ignore_ascii_case("none") => {
                self.put(key, "none");
                self.warn(key, "turns off host name verification, so any certificate from a trusted CA is accepted for any broker.");
            }
            "enable.ssl.certificate.verification" if !value.eq_ignore_ascii_case("true") => {
                self.put(key, value);
                self.warn(key, "turns off certificate verification, so a connection can be intercepted.");
            }
            "ssl.enabled.protocols" | "ssl.protocol" => {
                if !value.split(',').all(|p| matches!(p.trim(), "TLSv1.2" | "TLSv1.3" | "TLS")) {
                    self.error(key, "TLS 1.2 is the minimum and older versions cannot be enabled here.");
                } else if value.trim() == "TLSv1.3" {
                    self.error(key, "requiring TLS 1.3 is not possible here; require it on the brokers.");
                }
            }
            "ssl.keymanager.algorithm" | "ssl.trustmanager.algorithm" | "ssl.provider" | "ssl.secure.random.implementation" => {
                self.warn(key, "has no effect in this implementation.");
            }
            _ if key.ends_with(".class") => self.error(key, "names a Java class, which this implementation cannot load."),
            _ => self.put(key, value),
        }
    }
}

/// The `key="value"` options of a JAAS entry.
fn jaas_options(text: &str) -> Option<BTreeMap<String, String>> {
    let mut rest = text.trim().strip_suffix(';')?.trim();
    // Module class and control flag.
    for _ in 0..2 {
        rest = rest.find(char::is_whitespace).map_or("", |at| rest[at..].trim_start());
    }
    let mut options = BTreeMap::new();
    while !rest.is_empty() {
        let (name, after) = rest.split_once('=')?;
        let after = after.trim_start();
        let mut value = String::new();
        let end;
        if let Some(quote @ ('"' | '\'')) = after.chars().next() {
            let mut chars = after.char_indices().skip(1);
            end = loop {
                match chars.next()? {
                    (at, c) if c == quote => break at + 1,
                    (_, '\\') => value.push(chars.next()?.1),
                    (_, c) => value.push(c),
                }
            };
        } else {
            end = after.find(char::is_whitespace).unwrap_or(after.len());
            value.push_str(&after[..end]);
        }
        options.insert(name.trim().to_owned(), value);
        rest = after[end..].trim_start();
    }
    Some(options)
}

fn translate(input: &Properties) -> (Vec<(String, String)>, Vec<(bool, String, String)>) {
    let mut t = Translator { input: &input.0, out: Vec::new(), findings: Vec::new() };
    for (key, value) in &input.0 {
        t.property(key.trim(), value.trim());
    }
    (t.out, t.findings)
}

/// Reports every property in one map that cannot be used. Values are never shown.
pub fn check(path: &str, properties: &Properties, out: &mut Vec<Finding>) {
    let (translated, findings) = translate(properties);
    for (is_error, key, message) in findings {
        let path = format!("{path}.{key}");
        out.push(if is_error { Finding::error(path, message) } else { Finding::warning(path, message) });
    }
    for (key, value) in translated {
        let path = format!("{path}.{}", crate::util::printable(&key, 100));
        match check_property(&key, &value) {
            Check::Ok => {}
            Check::Unknown => out.push(Finding::error(path, "unknown Kafka client property.")),
            Check::Invalid => out.push(Finding::error(path, "has a value that is out of range or not supported by this build (the value is not shown).")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Client {
    IngestConsumer,
    TrackerConsumer,
    SeekConsumer,
    IngestProducer,
    DispatchProducer,
    Admin,
}

impl Client {
    fn is_producer(self) -> bool {
        matches!(self, Client::IngestProducer | Client::DispatchProducer)
    }
}

/// The complete settings for one client.
#[derive(Clone, PartialEq, Eq)]
pub struct Settings {
    pub client: Client,
    pub properties: BTreeMap<String, String>,
    /// Most records one batch may hold. Consumers only.
    pub max_poll_records: usize,
}

const PRODUCER_DEFAULTS: &[(&str, &str)] = &[
    ("linger.ms", "5"),
    ("batch.size", "262144"),
    ("batch.num.messages", "100000"),
    ("compression.type", "lz4"),
    ("queue.buffering.max.kbytes", "65536"),
    ("queue.buffering.max.messages", "1000000"),
    ("message.max.bytes", "1048576"),
    ("partitioner", "murmur2_random"),
];

const CONSUMER_DEFAULTS: &[(&str, &str)] = &[
    ("check.crcs", "true"),
    ("partition.assignment.strategy", "cooperative-sticky"),
    // How long a partition whose queue was full waits before fetching again.
    ("fetch.queue.backoff.ms", "5"),
];

fn defaults(client: Client) -> &'static [(&'static str, &'static str)] {
    match client {
        Client::IngestConsumer => &[
            ("max.partition.fetch.bytes", "4194304"),
            ("queued.max.messages.kbytes", "32768"),
            ("queued.min.messages", "20000"),
        ],
        Client::TrackerConsumer => &[
            ("max.partition.fetch.bytes", "1048576"),
            ("queued.max.messages.kbytes", "16384"),
            ("queued.min.messages", "50000"),
            // An empty fetch marks the end of a replay, and a seek waits for the fetch before it.
            ("fetch.wait.max.ms", "100"),
        ],
        Client::SeekConsumer => &[
            ("max.partition.fetch.bytes", "4194304"),
            ("queued.max.messages.kbytes", "32768"),
            ("queued.min.messages", "20000"),
            // A fetch with nothing to return yet would delay the seek that follows it.
            ("fetch.wait.max.ms", "10"),
        ],
        _ => &[],
    }
}

/// The instance id with `random` replaced, so that every client of this process agrees on it.
pub fn effective_instance_id(config: &Config) -> std::io::Result<String> {
    if config.instance_id == crate::config::RANDOM_INSTANCE_ID {
        return Ok(format!("random-{}", crate::util::Uuid::random()?));
    }
    Ok(config.instance_id.clone())
}

/// Builds one client's settings. The configuration must have passed validation.
pub fn settings(config: &Config, client: Client, instance_id: &str) -> Settings {
    let k = &config.kafka;
    let mut p: BTreeMap<String, String> = BTreeMap::new();
    let mut set = |key: &str, value: &str| p.insert(key.to_owned(), value.to_owned());

    let base = if client.is_producer() {
        PRODUCER_DEFAULTS
    } else if client == Client::Admin {
        &[]
    } else {
        CONSUMER_DEFAULTS
    };
    for (key, value) in base.iter().chain(defaults(client)) {
        set(key, value);
    }
    let overlay = match client {
        Client::IngestConsumer => &k.ingest_consumer,
        Client::TrackerConsumer => &k.tracker_consumer,
        Client::SeekConsumer => &k.seek_consumer,
        Client::IngestProducer => &k.ingest_producer,
        Client::DispatchProducer => &k.dispatch_producer,
        Client::Admin => &k.admin,
    };
    for map in [&k.properties, overlay] {
        for (key, value) in translate(map).0 {
            let key = canonical(&key);
            let other = if client.is_producer() { CONSUMER_ONLY } else { PRODUCER_ONLY };
            let useless = other.contains(&key) || (client == Client::Admin && CONSUMER_ONLY.contains(&key));
            if !useless {
                set(key, &value);
            }
        }
    }

    let role = match client {
        Client::IngestConsumer | Client::IngestProducer => config.ingest_group(),
        _ => config.dispatch_group(),
    };
    if client.is_producer() {
        let timeout = k.transaction_timeout.as_millis();
        set("transactional.id", &format!("{role}.{instance_id}.0"));
        set("enable.idempotence", "true");
        set("transaction.timeout.ms", &timeout.to_string());
        set("delivery.report.only.error", "true");
        // When every broker has been unreachable, the default strategy discards the known brokers
        // but keeps the discarded one as the cached group coordinator. Adding offsets to a
        // transaction then waits for it forever, whatever the timeout. Bootstrap servers remain
        // known without it, and a producer that keeps failing is replaced anyway.
        set("metadata.recovery.strategy", "none");
        // The client refuses timeouts that outlast the transaction.
        for key in ["socket.timeout.ms", "delivery.timeout.ms", "request.timeout.ms"] {
            if let Some(v) = p.get_mut(key)
                && v.parse::<u128>().is_ok_and(|v| v > timeout) {
                    *v = timeout.to_string();
                }
        }
    } else if client != Client::Admin {
        set("enable.auto.commit", "false");
        set("enable.auto.offset.store", "false");
        set("isolation.level", "read_committed");
        set("auto.offset.reset", "error");
        // The seek consumer names the group only because the client demands one. It never joins.
        set("group.id", &role);
        // The end-of-partition event is the only sign that the reader has passed transaction
        // markers and aborted records, which are never handed out.
        if client != Client::IngestConsumer {
            set("enable.partition.eof", "true");
        }
        if client != Client::SeekConsumer {
            if instance_id == config.instance_id {
                set("group.instance.id", &format!("{role}.{instance_id}"));
            }
            if k.group_protocol == GroupProtocol::Consumer {
                set("group.protocol", "consumer");
                for key in ["partition.assignment.strategy", "session.timeout.ms", "heartbeat.interval.ms"] {
                    p.remove(key);
                }
            }
        }
        // The client insists that the receive limit leaves room for a full fetch.
        let fetch = p.get("fetch.max.bytes").and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        let partition = p.get("max.partition.fetch.bytes").and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        if fetch.max(partition) + 1024 > 100_000_000 && !p.contains_key("receive.message.max.bytes") {
            p.insert("receive.message.max.bytes".into(), (fetch.max(partition) + (1 << 20)).min(i32::MAX as u64).to_string());
        }
    }
    let default_batch = if client == Client::TrackerConsumer { 50_000 } else { 10_000 };
    let max_poll_records =
        p.remove(MAX_POLL_RECORDS).and_then(|v| v.parse().ok()).filter(|n| *n > 0).unwrap_or(default_batch);
    p.entry("client.id".into()).or_insert_with(|| "cesium-kafka".into());
    Settings { client, properties: p, max_poll_records }
}

/// One spelling for properties that have two, so that a later layer replaces an earlier one.
fn canonical(key: &str) -> &str {
    match key {
        "metadata.broker.list" => "bootstrap.servers",
        "compression.codec" => "compression.type",
        "queue.buffering.max.ms" => "linger.ms",
        "message.send.max.retries" => "retries",
        "fetch.message.max.bytes" => "max.partition.fetch.bytes",
        "max.in.flight" => "max.in.flight.requests.per.connection",
        "request.required.acks" => "acks",
        "message.timeout.ms" => "delivery.timeout.ms",
        "sasl.mechanisms" => "sasl.mechanism",
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(pairs: &[(&str, &str)]) -> Properties {
        Properties(pairs.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect())
    }

    fn findings(pairs: &[(&str, &str)]) -> Vec<String> {
        let mut out = Vec::new();
        check("p", &props(pairs), &mut out);
        out.iter().map(ToString::to_string).collect()
    }

    fn translated(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        assert!(!findings(pairs).iter().any(|f| f.starts_with("ERROR")), "{:?}", findings(pairs));
        translate(&props(pairs)).0.into_iter().collect()
    }

    #[test]
    fn java_names_are_translated() {
        let t = translated(&[
            ("buffer.memory", "67108864"),
            ("max.request.size", "2000000"),
            ("security.protocol", "SASL_SSL"),
            ("ssl.truststore.location", "/etc/ca.pem"),
            ("ssl.truststore.type", "PEM"),
            ("partition.assignment.strategy", "org.apache.kafka.clients.consumer.RangeAssignor,org.apache.kafka.clients.consumer.CooperativeStickyAssignor"),
            ("sasl.mechanism", "SCRAM-SHA-512"),
            ("sasl.jaas.config", r#"org.apache.kafka.common.security.scram.ScramLoginModule required username="me" password="p\"; q=1";"#),
        ]);
        assert_eq!(t["queue.buffering.max.kbytes"], "65536");
        assert_eq!(t["message.max.bytes"], "2000000");
        assert_eq!(t["security.protocol"], "sasl_ssl");
        assert_eq!(t["ssl.ca.location"], "/etc/ca.pem");
        assert_eq!(t["partition.assignment.strategy"], "cooperative-sticky");
        assert_eq!((t["sasl.username"].as_str(), t["sasl.password"].as_str()), ("me", "p\"; q=1"));
    }

    #[test]
    fn unusable_properties_are_explained_without_their_values() {
        for (key, value, part) in [
            ("group.id", "x", "cannot be changed"),
            ("plugin.library.paths", "/x.so", "cannot be changed"),
            ("ssl.truststore.location", "/etc/trust.jks", "keytool"),
            ("ssl.enabled.protocols", "TLSv1.1", "TLS 1.2 is the minimum"),
            ("sasl.jaas.config", "com.sun.security.auth.module.Krb5LoginModule required;", "sasl.kerberos.keytab"),
            ("sasl.jaas.config", "hunter2", "could not be read"),
            ("sasl.login.callback.handler.class", "hunter2", "Java class"),
            ("acks", "1", "must be all"),
            ("linger.ms", "hunter2", "not shown"),
            ("no.such.thing", "hunter2", "unknown"),
        ] {
            let f = findings(&[(key, value)]);
            assert!(f.len() == 1 && f[0].starts_with("ERROR") && f[0].contains(part), "{key}: {f:?}");
            assert!(!f[0].contains("hunter2"));
        }
        assert!(findings(&[("ssl.endpoint.identification.algorithm", "")])[0].contains("WARNING"));
    }

    #[test]
    fn layers_and_locks() {
        let env = [
            ("CESIUM_APPLICATION_ID", "a"),
            ("CESIUM_INSTANCE_ID", "i"),
            ("CESIUM_ROUTE__SOURCE__TOPIC", "s"),
            ("CESIUM_ROUTE__DESTINATION__TOPIC", "d"),
            ("CESIUM_ROUTE__DLQ__TOPIC", "q"),
            ("CESIUM_KAFKA__PROPERTIES__BOOTSTRAP_SERVERS", "b:1"),
            ("CESIUM_KAFKA__PROPERTIES__LINGER_MS", "7"),
            ("CESIUM_KAFKA__PROPERTIES__MAX_POLL_RECORDS", "123"),
            ("CESIUM_KAFKA__PROPERTIES__REQUEST_TIMEOUT_MS", "45000"),
            ("CESIUM_KAFKA__DISPATCH_PRODUCER__PROPERTIES__LINGER_MS", "9"),
        ];
        let env = env.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect();
        let c = crate::config::load("f", "", &env, 1 << 30).unwrap().config;
        let of = |client| settings(&c, client, "i");
        let p = of(Client::DispatchProducer).properties;
        assert_eq!((p["linger.ms"].as_str(), p["transactional.id"].as_str()), ("9", "cesium.a.dispatch.i.0"));
        assert_eq!((p["socket.timeout.ms"].as_str(), p["request.timeout.ms"].as_str()), ("30000", "30000"));
        assert_eq!(of(Client::IngestProducer).properties["linger.ms"], "7");
        let s = of(Client::TrackerConsumer);
        assert_eq!((s.max_poll_records, s.properties["group.instance.id"].as_str()), (123, "cesium.a.dispatch.i"));
        assert!(!s.properties.contains_key("linger.ms") && !s.properties.contains_key("request.timeout.ms"));
        assert!(!of(Client::SeekConsumer).properties.contains_key("group.instance.id"));
        assert!(!settings(&c, Client::IngestConsumer, "random-1").properties.contains_key("group.instance.id"));
        for client in [Client::IngestConsumer, Client::TrackerConsumer, Client::SeekConsumer, Client::IngestProducer, Client::DispatchProducer, Client::Admin] {
            for (k, v) in of(client).properties {
                assert!(matches!(check_property(&k, &v), Check::Ok), "{client:?} {k}={v}");
            }
        }
    }
}
