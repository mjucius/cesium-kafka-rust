//! Runs the real binary against a real broker.
//!
//! `CESIUM_TEST_BOOTSTRAP` is the broker's address. `CESIUM_TEST_KAFKA_BIN` is the command prefix
//! that reaches its command line tools, such as `docker exec kafka-it /opt/kafka/bin/`. Without
//! them the tests are skipped, loudly.
#![allow(dead_code)]

use cesium_kafka::kafka::props::{Client, Settings};
use cesium_kafka::kafka::{Admin, Consumer, Headers, Offset, Polled, Producer, Record, Spec};
use cesium_kafka::util::now_ms;
use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct Cluster {
    pub bootstrap: String,
    bin: String,
}

pub fn cluster() -> Option<Cluster> {
    let get = |k| std::env::var(k).ok().filter(|v| !v.is_empty());
    match (get("CESIUM_TEST_BOOTSTRAP"), get("CESIUM_TEST_KAFKA_BIN")) {
        (Some(bootstrap), Some(bin)) => Some(Cluster { bootstrap, bin }),
        _ => {
            eprintln!("SKIPPED: set CESIUM_TEST_BOOTSTRAP and CESIUM_TEST_KAFKA_BIN to run this test");
            None
        }
    }
}

impl Cluster {
    pub fn settings(&self, client: Client, extra: &[(&str, &str)]) -> Settings {
        let mut properties = BTreeMap::from([("bootstrap.servers".to_owned(), self.bootstrap.clone())]);
        properties.extend(extra.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())));
        Settings { client, properties, max_poll_records: 1_000 }
    }

    pub fn admin(&self) -> Admin {
        Admin::new(&self.settings(Client::Admin, &[]), WAIT).unwrap()
    }

    /// Runs one of Kafka's own tools, e.g. `kafka-topics.sh`.
    pub fn tool(&self, tool: &str, args: &[&str], input: &str) -> String {
        let command = format!("{}{tool}", self.bin);
        let mut words = command.split_whitespace();
        let mut child = Command::new(words.next().unwrap())
            .args(words)
            .args(["--bootstrap-server", "localhost:9092"])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success(), "{tool} {args:?}: {text}");
        text
    }

    /// Everything in a topic, as a transactional reader sees it.
    pub fn read_all(&self, topic: &str) -> Vec<Seen> {
        let admin = self.admin();
        let partitions = admin.describe_topic(topic).unwrap().expect("topic").partitions;
        let all: Vec<i32> = (0..partitions).collect();
        let settings = self.settings(
            Client::SeekConsumer,
            &[
                ("group.id", "cesium-test-reader"),
                ("isolation.level", "read_committed"),
                ("enable.partition.eof", "true"),
                ("enable.auto.commit", "false"),
                ("auto.offset.reset", "error"),
            ],
        );
        let consumer = Consumer::new(&settings, false).unwrap();
        let from = admin.offsets(topic, &all, Spec::Earliest, WAIT).unwrap();
        consumer.assign(topic, all.iter().zip(from).map(|(p, o)| Offset::new(*p, o))).unwrap();
        let (mut out, mut left) = (Vec::new(), all.len());
        let started = Instant::now();
        while left > 0 {
            assert!(started.elapsed() < Duration::from_secs(60), "reading {topic} takes too long");
            match consumer.poll(Duration::from_millis(100)) {
                Some(Polled::Message(m)) => out.push(Seen {
                    partition: m.partition(),
                    offset: m.offset(),
                    timestamp: m.timestamp().unwrap(),
                    key: m.key().map(<[u8]>::to_vec),
                    value: m.value().map(<[u8]>::to_vec),
                    headers: m
                        .headers()
                        .unwrap()
                        .into_iter()
                        .flat_map(|h| h.iter())
                        .map(|(k, v)| (k.to_str().unwrap().to_owned(), v.map(|v| String::from_utf8_lossy(v).into_owned())))
                        .collect(),
                }),
                Some(Polled::End(..)) => left -= 1,
                Some(Polled::Error(_, e)) => panic!("{e}"),
                _ => {}
            }
        }
        out
    }
}

#[derive(Debug, Clone)]
pub struct Seen {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<String>)>,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k == name).and_then(|(_, v)| v.as_deref())
    }
    pub fn number(&self, name: &str) -> i64 {
        self.header(name).unwrap_or_else(|| panic!("no {name} in {self:?}")).parse().unwrap()
    }
    /// The record's number, which the tests put at the front of the value.
    pub fn id(&self) -> usize {
        let v = std::str::from_utf8(self.value.as_ref().unwrap()).unwrap();
        v.split(' ').next().unwrap().parse().unwrap()
    }
}

/// One record for the source topic.
#[derive(Clone, Default)]
pub struct Item {
    pub partition: i32,
    pub headers: Vec<(&'static str, String)>,
    pub size: usize,
}

impl Item {
    pub fn plain(partition: i32) -> Self {
        Item { partition, ..Item::default() }
    }
    pub fn delayed(partition: i32, ms: i64) -> Self {
        Item { partition, headers: vec![("cesium-delay-ms", ms.to_string())], size: 0 }
    }
}

/// A way to the broker on which offset lookups by clients with the id `slow` take `delay` longer.
pub fn slow_lookups(cluster: &Cluster, delay: Duration) -> Cluster {
    const LIST_OFFSETS: [u8; 2] = [0, 2];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (host, broker_port) = cluster.bootstrap.rsplit_once(':').unwrap();
    let address = |port: u16| [host.as_bytes(), &i32::from(port).to_be_bytes()].concat();
    let (real, mine) = (address(broker_port.parse().unwrap()), address(port));
    let bootstrap = cluster.bootstrap.clone();
    // Passes on whole requests or responses, after `edit` had a look at them.
    fn relay(mut from: TcpStream, mut to: TcpStream, edit: impl Fn(&mut Vec<u8>)) {
        let mut size = [0; 4];
        while from.read_exact(&mut size).is_ok() {
            let mut body = vec![0; u32::from_be_bytes(size) as usize];
            if from.read_exact(&mut body).is_err() {
                break;
            }
            edit(&mut body);
            if to.write_all(&[&size[..], &body].concat()).is_err() {
                break;
            }
        }
        let _ = (from.shutdown(std::net::Shutdown::Both), to.shutdown(std::net::Shutdown::Both));
    }
    // `localhost` may stand for either address, and a refused attempt costs time.
    let sixth = TcpListener::bind(("::1", port)).ok();
    for listener in std::iter::once(listener).chain(sixth) {
        let (bootstrap, real, mine) = (bootstrap.clone(), real.clone(), mine.clone());
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let (client, broker) = (client.unwrap(), TcpStream::connect(&bootstrap).unwrap());
                let (to_client, from_broker) = (client.try_clone().unwrap(), broker.try_clone().unwrap());
                let (real, mine) = (real.clone(), mine.clone());
                std::thread::spawn(move || {
                    relay(client, broker, |request| {
                        // API key, version, correlation id, client id.
                        if request.starts_with(&LIST_OFFSETS) && request[8..].starts_with(b"\0\x04slow") {
                            std::thread::sleep(delay);
                        }
                    });
                });
                std::thread::spawn(move || {
                    // The broker states its own address, which would lead the client past this.
                    relay(from_broker, to_client, |response| {
                        for at in 0..response.len().saturating_sub(real.len() - 1) {
                            if response[at..].starts_with(&real) {
                                response[at..at + real.len()].copy_from_slice(&mine);
                            }
                        }
                    });
                });
            }
        });
    }
    Cluster { bootstrap: format!("{host}:{port}"), bin: cluster.bin.clone() }
}

/// A set of topics and a configuration of its own.
pub struct Route {
    pub cluster: Cluster,
    pub app: String,
    pub partitions: i32,
    pub settings: String,
    sent: AtomicU32,
    ports: AtomicU32,
}

impl Route {
    pub fn new(cluster: &Cluster, name: &str, partitions: i32) -> Self {
        let route = Route {
            cluster: cluster.clone(),
            app: format!("{name}-{:x}", now_ms()),
            partitions,
            settings: String::new(),
            sent: AtomicU32::new(0),
            ports: AtomicU32::new(0),
        };
        let admin = cluster.admin();
        for topic in ["src", "dst", "dlq"] {
            admin.create_topic(&route.topic(topic), partitions, &[]).unwrap();
        }
        while (["src", "dst", "dlq"].iter()).any(|t| !matches!(admin.describe_topic(&route.topic(t)), Ok(Some(_)))) {
            std::thread::sleep(Duration::from_millis(20));
        }
        route.start_from("--to-earliest");
        route
    }

    pub fn topic(&self, kind: &str) -> String {
        format!("{}-{kind}", self.app)
    }

    pub fn tracker(&self) -> String {
        format!("cesium.{}.tracker", self.app)
    }

    pub fn start_from(&self, position: &str) {
        let group = format!("cesium.{}.ingest", self.app);
        let args = ["--group", &group, "--topic", &self.topic("src"), "--reset-offsets", position, "--execute"];
        self.cluster.tool("kafka-consumer-groups.sh", &args, "");
    }

    /// Adds configuration, as `path: value` lines with dotted paths.
    pub fn with(mut self, settings: &str) -> Self {
        self.settings.push_str(settings);
        self
    }

    /// Sends records, numbered from zero across calls. Returns their source offsets.
    pub fn produce(&self, items: &[Item]) {
        let extra = [("linger.ms", "5"), ("message.max.bytes", "8000000"), ("delivery.report.only.error", "true")];
        let producer = Producer::new(&self.cluster.settings(Client::IngestProducer, &extra)).unwrap();
        let topic = producer.topic(&self.topic("src")).unwrap();
        for item in items {
            let id = self.sent.fetch_add(1, Ordering::SeqCst);
            let (key, mut value) = (format!("k{id}"), format!("{id} "));
            // Hardly compressible, so that sizes mean the same to the client and the broker.
            let mut noise = u64::from(id) + 1;
            value.extend((0..item.size).map(|_| {
                noise = noise.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                char::from(b'!' + (noise >> 57) as u8 % 94)
            }));
            let mut headers = Headers::new(4);
            headers.add("app", format!("h{id}").as_bytes());
            for (k, v) in &item.headers {
                headers.add(k, v.as_bytes());
            }
            let record = Record {
                topic: &topic,
                partition: Some(item.partition),
                key: Some(key.as_bytes()),
                value: Some(value.as_bytes()),
                timestamp: None,
                headers: Some(headers),
                tag: 1,
            };
            producer.send(record, WAIT).unwrap();
        }
        producer.flush(WAIT).unwrap();
        assert!(!producer.has_failures());
    }

    pub fn sent(&self) -> usize {
        self.sent.load(Ordering::SeqCst) as usize
    }

    pub fn config(&self, instance: &str, port: u16) -> PathBuf {
        let mut keys = BTreeMap::new();
        let base = format!(
            "application-id: {app}\ninstance-id: {instance}\nkafka.properties: {{bootstrap.servers: \"{b}\", max.request.size: 2000000}}\n\
             kafka.transactions.timeout: PT10S\nroute.source.topic: {app}-src\nroute.destination.topic: {app}-dst\n\
             route.tracker.bootstrap: CREATE\nroute.dlq.topic: {app}-dlq\ndelay.max: PT1H\nobservability.port: {port}\n\
             observability.bind-address: 127.0.0.1\nstartup-checks.tracker-acl: SKIP\n\
             kafka.ingest-consumer.properties: {{session.timeout.ms: 6000}}\n\
             kafka.tracker-consumer.properties: {{session.timeout.ms: 6000}}\n",
            app = self.app,
            b = self.cluster.bootstrap
        );
        for line in base.lines().chain(self.settings.lines()).filter(|l| !l.trim().is_empty()) {
            let (key, value) = line.trim().split_once(": ").unwrap();
            keys.insert(key.to_owned(), value.to_owned());
        }
        // Dotted paths to nested YAML.
        let (mut out, mut open): (String, Vec<&str>) = (String::new(), Vec::new());
        for (key, value) in &keys {
            let parts: Vec<&str> = key.split('.').collect();
            let (leaf, parents) = parts.split_last().unwrap();
            let same = open.iter().zip(parents).take_while(|(a, b)| a == b).count();
            open.truncate(same);
            for p in &parents[same..] {
                out.push_str(&format!("{}{p}:\n", "  ".repeat(open.len())));
                open.push(p);
            }
            out.push_str(&format!("{}{leaf}: {value}\n", "  ".repeat(open.len())));
        }
        let path = std::env::temp_dir().join(format!("{}-{instance}-{port}.yaml", self.app));
        std::fs::write(&path, out).unwrap();
        path
    }

    pub fn start(&self, instance: &str) -> Instance {
        self.start_with(instance, &[])
    }

    pub fn start_with(&self, instance: &str, env: &[(&str, &str)]) -> Instance {
        self.launch(Command::new(env!("CARGO_BIN_EXE_cesium-kafka")), instance, env)
    }

    /// Starts any implementation that takes the configuration path from `CESIUM_CONFIG`.
    pub fn launch(&self, mut command: Command, instance: &str, env: &[(&str, &str)]) -> Instance {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let run = self.ports.fetch_add(1, Ordering::SeqCst);
        let log = std::env::temp_dir().join(format!("{}-{run}.log", self.app));
        let file = std::fs::File::create(&log).unwrap();
        // An unknown CESIUM_ variable is a configuration error.
        for (name, _) in std::env::vars_os().filter(|(k, _)| k.to_string_lossy().starts_with("CESIUM_TEST_")) {
            command.env_remove(name);
        }
        let child = command
            .env("CESIUM_CONFIG", self.config(instance, port))
            .envs(env.iter().copied())
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .unwrap();
        Instance { child, port, log, done: false }
    }

    /// Waits until the destination and the DLQ together hold `n` records.
    pub fn await_relayed(&self, n: usize, limit: Duration) {
        let admin = self.cluster.admin();
        let all: Vec<i32> = (0..self.partitions).collect();
        let started = Instant::now();
        loop {
            // The end offsets also count transaction markers, so this is only a lower bound.
            let ends: i64 = ["dst", "dlq"]
                .iter()
                .map(|t| admin.offsets(&self.topic(t), &all, Spec::LastStable, WAIT).unwrap().iter().sum::<i64>())
                .sum();
            if ends >= n as i64 {
                let seen = self.cluster.read_all(&self.topic("dst")).len() + self.cluster.read_all(&self.topic("dlq")).len();
                if seen >= n {
                    return;
                }
            }
            assert!(started.elapsed() < limit, "only {ends} offsets of {n} records after {limit:?} for {}", self.app);
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Checks that every record arrived exactly once, none early, with key, value and headers
    /// intact. Returns the destination's records by number.
    pub fn verify(&self) -> HashMap<usize, Seen> {
        let sources: HashMap<usize, Seen> = self.cluster.read_all(&self.topic("src")).into_iter().map(|s| (s.id(), s)).collect();
        let (dst, dlq) = (self.cluster.read_all(&self.topic("dst")), self.cluster.read_all(&self.topic("dlq")));
        let mut count = vec![0; self.sent()];
        for r in dst.iter().chain(&dlq) {
            count[r.id()] += 1;
            let s = &sources[&r.id()];
            assert_eq!((&r.key, &r.value), (&s.key, &s.value));
            assert_eq!(r.header("app"), s.header("app"));
            assert_eq!((r.number("cesium-source-partition"), r.number("cesium-source-offset")), (i64::from(s.partition), s.offset));
        }
        let wrong: Vec<_> = count.iter().enumerate().filter(|(_, n)| **n != 1).take(20).collect();
        assert!(wrong.is_empty(), "{}: records not delivered exactly once: {wrong:?}", self.app);
        for r in &dst {
            assert!(r.header("cesium-delay-ms").is_none() && r.header("cesium-deliver-at").is_none());
            if let Some(delay) = sources[&r.id()].header("cesium-delay-ms").and_then(|d| d.parse::<i64>().ok()) {
                let due = sources[&r.id()].timestamp + delay;
                if r.header("cesium-clamped").is_none() {
                    assert!(r.number("cesium-relayed-at") >= due, "early: {r:?}");
                    assert!(r.header("cesium-scheduled-for").is_none_or(|s| s == due.to_string()));
                }
            }
        }
        dst.into_iter().map(|r| (r.id(), r)).collect()
    }
}

pub struct Instance {
    pub child: Child,
    pub port: u16,
    log: PathBuf,
    done: bool,
}

impl Instance {
    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// Status and body.
    pub fn get(&self, path: &str) -> Option<(u16, String)> {
        let mut s = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes()).ok()?;
        let mut out = String::new();
        s.read_to_string(&mut out).ok()?;
        let (head, body) = out.split_once("\r\n\r\n")?;
        Some((head.split(' ').nth(1)?.parse().ok()?, body.to_owned()))
    }

    pub fn await_ready(&mut self) {
        let started = Instant::now();
        while !self.get("/health/ready").is_some_and(|(status, _)| status == 200) {
            assert!(self.child.try_wait().unwrap().is_none(), "exited:\n{}", self.log());
            assert!(started.elapsed() < Duration::from_secs(60), "not ready:\n{}", self.log());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn metric(&self, series: &str) -> f64 {
        let (_, text) = self.get("/metrics").unwrap();
        let line = text.lines().find(|l| l.strip_prefix(series).is_some_and(|r| r.starts_with(' ')));
        line.unwrap_or_else(|| panic!("no {series} in\n{text}")).rsplit(' ').next().unwrap().parse().unwrap()
    }

    pub fn signal(&self, name: &str) {
        let done = Command::new("kill").args([&format!("-{name}"), &self.child.id().to_string()]).status().unwrap();
        assert!(done.success());
    }

    pub fn await_exit(&mut self, limit: Duration) -> ExitStatus {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                self.done = true;
                return status;
            }
            assert!(started.elapsed() < limit, "still running:\n{}", self.log());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn stop(mut self) {
        self.signal("TERM");
        let status = self.await_exit(Duration::from_secs(40));
        assert!(status.success(), "{status}:\n{}", self.log());
    }

    pub fn kill(mut self) {
        self.child.kill().unwrap();
        self.await_exit(WAIT);
    }
}

impl Drop for Instance {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.child.kill();
            let _ = self.child.wait();
            if std::thread::panicking() {
                eprintln!("--- log of the instance ---\n{}", self.log());
            }
        }
    }
}
