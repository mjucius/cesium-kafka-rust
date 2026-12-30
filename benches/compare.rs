//! Compares implementations of cesium-kafka on one machine. Each runs as a container with the same
//! CPUs, memory limit and configuration, against topics of its own.
//!
//! ```text
//! cargo bench --bench compare -- <scenario> [key=value ...]
//! ```
//!
//! Scenarios: `idle`, `ingest`, `dispatch`, `pending`, `rate`, `failover`. `subjects=name:image,...`
//! names the containers. The broker is found as in the tests. Results are printed as JSON lines.

#[path = "../tests/support/mod.rs"]
mod support;

use cesium_kafka::kafka::props::Client;
use cesium_kafka::kafka::{Consumer, Headers, Offset, Polled, Producer, Record, Spec};
use cesium_kafka::util::now_ms;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};
use support::{Cluster, Route};

struct Args(BTreeMap<String, String>);

impl Args {
    fn text(&self, key: &str, default: &str) -> String {
        self.0.get(key).cloned().unwrap_or(default.to_owned())
    }
    fn number(&self, key: &str, default: i64) -> i64 {
        self.0.get(key).map_or(default, |v| v.replace('_', "").parse().unwrap())
    }
}

#[derive(Clone)]
struct Subject {
    name: String,
    image: String,
}

fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().unwrap();
    assert!(out.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

struct Running {
    container: String,
    pid: String,
    port: u16,
    started: Instant,
}

impl Running {
    fn start(subject: &Subject, route: &Route, args: &Args) -> Self {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = route.config("a", port);
        // Readable by the container's user.
        let _ = Command::new("chmod").arg("644").arg(&config).status();
        let container = format!("bench-{}-{port}", subject.name);
        let (cpus, memory) = (args.text("cpus", "2,3"), args.text("memory", "2g"));
        let mount = format!("{}:/etc/cesium/cesium.yaml:ro", config.display());
        let started = Instant::now();
        let mut command = vec!["run", "-d", "--name", &container, "--network", "host", "--cpuset-cpus", &cpus];
        command.extend(["--memory", &memory, "--memory-swap", &memory, "-e", "CESIUM_CONFIG=/etc/cesium/cesium.yaml"]);
        let env = args.text("env", "");
        command.extend(env.split(';').filter(|e| !e.is_empty()).flat_map(|e| ["-e", e]));
        command.extend(["-v", &mount, &subject.image]);
        docker(&command);
        let pid = docker(&["inspect", "-f", "{{.State.Pid}}", &container]);
        Running { container, pid, port, started }
    }

    fn get(&self, path: &str) -> Option<(u16, String)> {
        let mut s = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes()).ok()?;
        let mut out = String::new();
        s.read_to_string(&mut out).ok()?;
        let (head, body) = out.split_once("\r\n\r\n")?;
        Some((head.split(' ').nth(1)?.parse().ok()?, body.to_owned()))
    }

    fn alive(&self) -> bool {
        docker(&["inspect", "-f", "{{.State.Running}}", &self.container]) == "true"
    }

    /// Waits for readiness. `None` if the process ended instead.
    fn ready(&self, limit: Duration) -> Option<Duration> {
        let mut look = 0;
        while !self.get("/health/ready").is_some_and(|(status, _)| status == 200) {
            look += 1;
            if look % 50 == 0 && !self.alive() {
                return None;
            }
            assert!(self.started.elapsed() < limit, "not ready: {}", self.logs());
            std::thread::sleep(Duration::from_millis(20));
        }
        Some(self.started.elapsed())
    }

    fn logs(&self) -> String {
        let out = Command::new("docker").args(["logs", "--tail", "60", &self.container]).output().unwrap();
        format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr))
    }

    /// The sum of all series of a metric.
    fn sum(&self, metric: &str) -> f64 {
        let Some((_, text)) = self.get("/metrics") else { return 0.0 };
        let mine = text.lines().filter(|l| l.strip_prefix(metric).is_some_and(|r| r.starts_with(['{', ' '])));
        mine.map(|l| l.rsplit(' ').next().unwrap().parse::<f64>().unwrap_or(0.0)).sum()
    }

    /// Resident and peak resident memory in MB.
    fn memory(&self) -> (f64, f64) {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.pid)).unwrap_or_default();
        let field = |name: &str| {
            let line = status.lines().find_map(|l| l.strip_prefix(name)).unwrap_or(": 0 kB");
            line.split_whitespace().find_map(|w| w.parse::<f64>().ok()).unwrap_or(0.0) / 1_024.0
        };
        (field("VmRSS"), field("VmHWM"))
    }

    /// CPU time used, in seconds.
    fn cpu(&self) -> f64 {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.pid)).unwrap_or_default();
        let after = stat.rsplit(") ").next().unwrap_or_default().to_owned();
        let ticks: f64 = after.split(' ').skip(11).take(2).filter_map(|v| v.parse::<f64>().ok()).sum();
        ticks / 100.0
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.logs());
        }
        if std::env::var_os("SHOW_LOGS").is_some() {
            eprintln!("{}", self.logs());
        }
        let _ = Command::new("docker").args(["rm", "-f", &self.container]).output();
    }
}

/// A value that hardly compresses.
fn noise(size: usize) -> Vec<u8> {
    let mut x = 88_172_645_463_325_252_u64;
    let next = |_| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x as u8
    };
    (0..size).map(next).collect()
}

fn producer(cluster: &Cluster) -> Producer {
    let extra = [("linger.ms", "5"), ("delivery.report.only.error", "true"), ("queue.buffering.max.messages", "500000"), ("batch.size", "16384")];
    Producer::new(&cluster.settings(Client::IngestProducer, &extra)).unwrap()
}

/// Writes `n` records. `due` gives each one's delivery time, or `None` for no delay.
fn load(route: &Route, n: i64, size: usize, due: impl Fn(i64) -> Option<i64>) {
    let producer = producer(&route.cluster);
    let topic = producer.topic(&route.topic("src")).unwrap();
    let pool = noise(size + 4_096);
    let started = Instant::now();
    for i in 0..n {
        send(&producer, &topic, route.partitions, &pool, size, i, due(i));
    }
    producer.flush(Duration::from_secs(60)).unwrap();
    assert!(!producer.has_failures());
    eprintln!("loaded {n} records in {:.1} s", started.elapsed().as_secs_f64());
}

fn send(producer: &Producer, topic: &cesium_kafka::kafka::Topic, partitions: i32, pool: &[u8], size: usize, i: i64, due: Option<i64>) {
    let headers = due.map(|at| {
        let mut h = Headers::new(1);
        h.add("cesium-deliver-at", at.to_string().as_bytes());
        h
    });
    // The due time travels in the key, because a record that is already due when ingest gets to it
    // arrives without the header that states it.
    let mut key = [0; 16];
    key[..8].copy_from_slice(&i.to_be_bytes());
    key[8..].copy_from_slice(&due.unwrap_or(0).to_be_bytes());
    let from = (i * 61 % 4_096) as usize;
    let record = Record {
        topic,
        partition: Some((i % i64::from(partitions)) as i32),
        key: Some(&key),
        value: Some(&pool[from..from + size]),
        timestamp: None,
        headers,
        tag: 1,
    };
    producer.send(record, Duration::from_secs(60)).unwrap_or_else(|e| panic!("{e}"));
}

/// Follows a counter from start to `n`. Returns the steady rate, between 10 % and 90 %, and the
/// seconds until `n`.
fn follow(run: &Running, metric: &str, n: i64) -> (f64, f64) {
    let (mut points, mut last) = (Vec::new(), Instant::now());
    loop {
        let done = run.sum(metric);
        let at = run.started.elapsed().as_secs_f64();
        if points.last().is_none_or(|p: &(f64, f64)| p.1 != done) {
            points.push((at, done));
            last = Instant::now();
        }
        if done >= n as f64 {
            break;
        }
        assert!(last.elapsed() < Duration::from_secs(120), "stuck at {done}: {}", run.logs());
        std::thread::sleep(Duration::from_millis(20));
    }
    if std::env::var_os("SHOW_METRICS").is_some() {
        eprintln!("{}", run.get("/metrics").unwrap().1);
    }
    let at = |share: f64| *points.iter().find(|p| p.1 >= share * n as f64).unwrap();
    let (a, b) = (at(0.1), at(0.9));
    let rate = if b.0 > a.0 { (b.1 - a.1) / (b.0 - a.0) } else { f64::NAN };
    (rate, points.last().unwrap().0)
}

fn report(scenario: &str, subject: &Subject, fields: &[(&str, f64)]) {
    let fields: Vec<String> = fields.iter().map(|(k, v)| format!("\"{k}\":{}", if v.is_finite() { format!("{v:.3}") } else { "null".into() })).collect();
    println!("{{\"scenario\":\"{scenario}\",\"subject\":\"{}\",{}}}", subject.name, fields.join(","));
    let _ = std::io::stdout().flush();
}

fn route(cluster: &Cluster, args: &Args, name: &str, extra: &str) -> Route {
    let settings = format!(
        "kafka.properties: {{bootstrap.servers: \"{}\"}}\nkafka.transactions.timeout: PT30S\ndelay.max: PT24H\n\
         kafka.ingest-consumer.properties: {{session.timeout.ms: 45000}}\nkafka.tracker-consumer.properties: {{session.timeout.ms: 45000}}\n\
         dispatch.max-pending-per-partition: {}\n{extra}{}",
        cluster.bootstrap,
        args.number("per-partition", 2_000_000),
        args.text("set", "").replace(';', "\n"),
    );
    Route::new(cluster, name, args.number("partitions", 8) as i32).with(&settings)
}

fn idle(cluster: &Cluster, args: &Args, subject: &Subject) {
    let route = route(cluster, args, "b-idle", "");
    let run = Running::start(subject, &route, args);
    let ready = run.ready(Duration::from_secs(60)).unwrap();
    std::thread::sleep(Duration::from_secs(10));
    let (before, (rss, peak)) = (run.cpu(), run.memory());
    std::thread::sleep(Duration::from_secs(20));
    let cpu = (run.cpu() - before) / 20.0 * 100.0;
    report("idle", subject, &[("ready_ms", ready.as_secs_f64() * 1e3), ("rss_mb", rss), ("peak_mb", peak), ("start_cpu_s", before), ("idle_cpu_percent", cpu)]);
}

/// Records already waiting in the source are scheduled (`delay=1`) or relayed at once.
fn ingest(cluster: &Cluster, args: &Args, subject: &Subject) {
    let (n, size, delay) = (args.number("n", 3_000_000), args.number("size", 200), args.number("delay", 1) == 1);
    let route = route(cluster, args, "b-ingest", "roles: [ingest]\n");
    let at = now_ms() + 20 * 3_600_000;
    load(&route, n, size as usize, |i| delay.then_some(at + i * 7919 % 3_600_000));
    let run = Running::start(subject, &route, args);
    let (rate, seconds) = follow(&run, "cesium_ingest_records_total", n);
    let (cpu, (rss, peak)) = (run.cpu(), run.memory());
    let name = if delay { "ingest-delayed" } else { "ingest-immediate" };
    report(name, subject, &[
        ("size", size as f64), ("records", n as f64), ("rate", rate), ("mb_per_s", rate * size as f64 / 1e6),
        ("seconds_from_start", seconds), ("cpu_us_per_record", cpu / n as f64 * 1e6), ("rss_mb", rss), ("peak_mb", peak),
    ]);
}

/// A backlog that is entirely due when dispatch starts, in source order or scattered.
fn dispatch(cluster: &Cluster, args: &Args, subject: &Subject) {
    let (n, size, scattered) = (args.number("n", 1_000_000), args.number("size", 200), args.number("scattered", 0) == 1);
    let mut route = route(cluster, args, "b-disp", "");
    // Long enough for loading and scheduling to finish before the first record is due.
    let first = now_ms() + args.number("lead", 30_000);
    load(&route, n, size as usize, |i| Some(first + if scattered { i.wrapping_mul(2_654_435_761) % n * 10_000 / n } else { i * 10_000 / n }));
    let common = route.settings.clone();
    route.settings = format!("{common}\nroles: [ingest]\n");
    let loader = Subject { name: "loader".into(), image: args.text("loader", "cesium-kafka-rust") };
    follow(&Running::start(&loader, &route, args), "cesium_ingest_records_total", n);
    assert!(now_ms() < first, "scheduling took too long, raise lead");
    std::thread::sleep(Duration::from_millis((first + 10_500 - now_ms()).max(0) as u64));
    route.settings = format!("{common}\nroles: [dispatch]\n");
    let run = Running::start(subject, &route, args);
    let (rate, seconds) = follow(&run, "cesium_dispatch_records_total", n);
    let (cpu, (rss, peak)) = (run.cpu(), run.memory());
    report(if scattered { "dispatch-scattered" } else { "dispatch-in-order" }, subject, &[
        ("size", size as f64), ("records", n as f64), ("rate", rate), ("seconds_from_start", seconds),
        ("cpu_us_per_record", cpu / n as f64 * 1e6), ("rss_mb", rss), ("peak_mb", peak),
    ]);
}

/// How long it takes to pick up a backlog of pending entries, and what it costs to hold it.
fn pending(cluster: &Cluster, args: &Args, subjects: &[Subject]) {
    let n = args.number("n", 5_000_000);
    let mut route = route(cluster, args, "b-pend", "");
    let at = now_ms() + 20 * 3_600_000;
    load(&route, n, args.number("size", 20) as usize, |i| Some(at + i.wrapping_mul(2_654_435_761) % 10_800_000));
    let common = route.settings.clone();
    route.settings = format!("{common}\nroles: [ingest]\n");
    let loader = Subject { name: "loader".into(), image: args.text("loader", "cesium-kafka-rust") };
    follow(&Running::start(&loader, &route, args), "cesium_ingest_records_total", n);
    route.settings = format!("{common}\nroles: [dispatch]\n");
    for memory in args.text("memories", "2g").split(',') {
        let mut limited = Args(args.0.clone());
        limited.0.insert("memory".into(), memory.into());
        for subject in subjects {
            let run = Running::start(subject, &route, &limited);
            // Both report ready while they still replay, so what counts is having every entry.
            let pending = || run.sum("cesium_store_pending").max(run.sum("cesium_pending_entries"));
            let (mut held, mut since) = (0.0, Instant::now());
            while held < n as f64 && since.elapsed() < Duration::from_secs(30) && run.alive() {
                std::thread::sleep(Duration::from_millis(50));
                let now = pending();
                if now > held {
                    (held, since) = (now, Instant::now());
                }
            }
            let took = since.duration_since(run.started).as_secs_f64();
            if !run.alive() || held < n as f64 {
                let state = docker(&["inspect", "-f", "exit code {{.State.ExitCode}}, killed for memory: {{.State.OOMKilled}}", &run.container]);
                eprintln!("{} with {memory} held at most {held}; running: {}; {state}\n{}", subject.name, run.alive(), run.logs());
                report(&format!("pending-{memory}"), subject, &[("records", n as f64), ("held", held), ("recovered_s", f64::NAN)]);
                continue;
            }
            let cpu = run.cpu();
            std::thread::sleep(Duration::from_secs(5));
            // What the JVM really needs shows only after a collection.
            let mut live = f64::NAN;
            if subject.name.starts_with("java") {
                let _ = Command::new("docker").args(["exec", &run.container, "sh", "-c", "kill -3 1"]).output();
            }
            let (rss, peak) = run.memory();
            let used = run.sum("jvm_memory_used_bytes{area=\"heap\"");
            if used > 0.0 {
                live = used / 1_048_576.0;
            }
            report(&format!("pending-{memory}"), subject, &[
                ("records", n as f64), ("held", held), ("recovered_s", took), ("cpu_s", cpu), ("rss_mb", rss), ("peak_mb", peak), ("heap_used_mb", live),
            ]);
        }
    }
}

/// A steady stream with delays of 1 to 10 s through both loops. Lateness is measured where a
/// consumer would see it: the broker's append time in the destination against the due time.
fn rate(cluster: &Cluster, args: &Args, subject: &Subject) {
    let (per_s, seconds, size) = (args.number("rate", 5_000), args.number("seconds", 40), args.number("size", 200) as usize);
    let route = route(cluster, args, "b-rate", "");
    let dst = route.topic("dst");
    let change = ["--alter", "--entity-type", "topics", "--entity-name", &dst, "--add-config", "message.timestamp.type=LogAppendTime"];
    cluster.tool("kafka-configs.sh", &change, "");
    let run = Running::start(subject, &route, args);
    run.ready(Duration::from_secs(60)).unwrap();
    // The first seconds warm things up and do not count.
    std::thread::sleep(Duration::from_secs(5));
    let warm = now_ms() + args.number("warm", 15) * 1_000;
    let n = per_s * seconds;
    let stop = AtomicBool::new(false);
    let mut most_behind = 0.0_f64;
    let (late, seen, cpu) = std::thread::scope(|scope| {
        let reader = scope.spawn(|| lateness(cluster, &route, n, warm, &stop));
        let producer = producer(cluster);
        let topic = producer.topic(&route.topic("src")).unwrap();
        let pool = noise(size + 4_096);
        let (started, before) = (Instant::now(), run.cpu());
        let mut sent = 0;
        while sent < n {
            let target = ((started.elapsed().as_secs_f64() * per_s as f64) as i64).min(n);
            let now = now_ms();
            for i in sent..target {
                send(&producer, &topic, route.partitions, &pool, size, i, Some(now + 1_000 + i.wrapping_mul(2_654_435_761) % 9_000));
            }
            most_behind = most_behind.max(((started.elapsed().as_secs_f64() * per_s as f64) - target as f64) / per_s as f64);
            sent = target;
            std::thread::sleep(Duration::from_millis(1));
        }
        producer.flush(Duration::from_secs(60)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(args.number("drain", 40) as u64);
        while !reader.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        let cpu = run.cpu() - before;
        stop.store(true, Relaxed);
        let (late, seen) = reader.join().unwrap();
        (late, seen, cpu)
    });
    let at = |q: f64| late.get(((late.len() as f64 - 1.0) * q) as usize).copied().unwrap_or(0) as f64;
    report("rate", subject, &[
        ("offered", per_s as f64), ("size", size as f64), ("delivered_share", seen as f64 / n as f64), ("earliest_ms", at(0.0)),
        ("p50_ms", at(0.5)), ("p90_ms", at(0.9)), ("p99_ms", at(0.99)), ("p999_ms", at(0.999)), ("max_ms", at(1.0)),
        ("cpu_us_per_record", cpu / n as f64 * 1e6), ("cores", cpu / (seconds as f64 + 10.0)), ("rss_mb", run.memory().0), ("peak_mb", run.memory().1),
        ("generator_behind_s", most_behind),
    ]);
}

fn reader(cluster: &Cluster) -> Consumer {
    let extra = [
        ("group.id", "cesium-bench-reader"), ("isolation.level", "read_committed"), ("enable.auto.commit", "false"),
        ("auto.offset.reset", "error"), ("fetch.wait.max.ms", "50"),
    ];
    Consumer::new(&cluster.settings(Client::SeekConsumer, &extra), false).unwrap()
}

/// Sorted lateness of everything that reaches the destination, in ms.
fn lateness(cluster: &Cluster, route: &Route, n: i64, warm: i64, stop: &AtomicBool) -> (Vec<i64>, i64) {
    let consumer = reader(cluster);
    let topic = route.topic("dst");
    let all: Vec<i32> = (0..route.partitions).collect();
    let from = cluster.admin().offsets(&topic, &all, Spec::Earliest, Duration::from_secs(10)).unwrap();
    consumer.assign(&topic, all.iter().zip(from).map(|(p, o)| Offset::new(*p, o))).unwrap();
    let (mut out, mut seen) = (Vec::with_capacity(n as usize), 0);
    while seen < n && !stop.load(Relaxed) {
        if let Some(Polled::Message(m)) = consumer.poll(Duration::from_millis(100)) {
            let due = i64::from_be_bytes(m.key().unwrap()[8..].try_into().unwrap());
            seen += 1;
            if due >= warm {
                if std::env::var_os("SHOW_LATE").is_some() && m.timestamp().unwrap() - due > 700 {
                    eprintln!("late {} ms: partition {} due {due} seen {}", m.timestamp().unwrap() - due, m.partition(), m.timestamp().unwrap());
                }
                out.push(m.timestamp().unwrap() - due);
            }
        }
    }
    out.sort_unstable();
    (out, seen)
}

/// How long deliveries stop when one of two instances is killed.
fn failover(cluster: &Cluster, args: &Args, subject: &Subject) {
    let route = route(cluster, args, "b-fail", "");
    let run = Running::start(subject, &route, args);
    run.ready(Duration::from_secs(60)).unwrap();
    let end = now_ms() + 100_000;
    load(&route, 100_000, 200, |i| Some(end - 100_000 + 5_000 + i * 95_000 / 100_000));
    std::thread::sleep(Duration::from_secs(10));
    docker(&["kill", "-s", "KILL", &run.container]);
    let killed = now_ms();
    drop(run);
    let run = Running::start(subject, &route, args);
    let restarted = run.started;
    run.ready(Duration::from_secs(120)).unwrap();
    let ready = restarted.elapsed();
    while run.sum("cesium_dispatch_records_total") < 1.0 {
        assert!(restarted.elapsed() < Duration::from_secs(120));
        std::thread::sleep(Duration::from_millis(10));
    }
    report("failover", subject, &[("ready_s", ready.as_secs_f64()), ("first_dispatch_s", (now_ms() - killed) as f64 / 1e3)]);
}

fn main() {
    let Some(cluster) = support::cluster() else { return };
    let mut words = std::env::args().skip(1).filter(|a| a != "--bench");
    let scenario = words.next().unwrap_or_default();
    let args = Args(words.map(|w| w.split_once('=').map(|(k, v)| (k.to_owned(), v.to_owned())).unwrap()).collect());
    let subjects = args.text("subjects", "rust:cesium-kafka-rust,java:cesium-java");
    let subjects: Vec<Subject> = subjects.split(',').map(|s| s.split_once(':').map(|(n, i)| Subject { name: n.into(), image: i.into() }).unwrap()).collect();
    if scenario == "pending" {
        return pending(&cluster, &args, &subjects);
    }
    for _ in 0..args.number("rounds", 1) {
        for s in &subjects {
            match scenario.as_str() {
                "idle" => idle(&cluster, &args, s),
                "ingest" => ingest(&cluster, &args, s),
                "dispatch" => dispatch(&cluster, &args, s),
                "rate" => rate(&cluster, &args, s),
                "failover" => failover(&cluster, &args, s),
                other => panic!("unknown scenario {other:?}"),
            }
        }
    }
}
