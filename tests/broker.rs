//! End-to-end behaviour against a real broker. See `support` for how to point it at one.

mod support;

use std::time::Duration;
use support::{Item, Route, cluster};

const LIMIT: Duration = Duration::from_secs(60);

#[test]
fn relays_everything_once_and_never_early() {
    let Some(c) = cluster() else { return };
    let route = Route::new(&c, "all", 3);
    let mut items = Vec::new();
    for i in 0..3_000 {
        items.push(match i % 6 {
            0 => Item::plain(i % 3),
            1 => Item::delayed(i % 3, 0),
            _ => Item::delayed(i % 3, 200 + i64::from(i * 7919 % 4_000)),
        });
    }
    let bad = [("cesium-delay-ms", "soon"), ("cesium-delay-ms", "-1"), ("cesium-deliver-at", ""), ("cesium-delay-ms", "3600001")];
    for (i, (k, v)) in bad.into_iter().enumerate() {
        items.push(Item { partition: i as i32 % 3, headers: vec![(k, v.into())], size: 0 });
    }
    let mut a = route.start("a");
    a.await_ready();
    route.produce(&items);
    route.await_relayed(items.len(), LIMIT);
    let dst = route.verify();
    assert_eq!(dst.len(), 3_000);
    let dlq = c.read_all(&route.topic("dlq"));
    let mut reasons: Vec<_> = dlq.iter().map(|r| r.header("cesium-error-reason").unwrap()).collect();
    reasons.sort_unstable();
    assert_eq!(reasons, ["malformed-header", "malformed-header", "malformed-header", "over-max-delay"]);
    assert!(dlq.iter().all(|r| r.header("cesium-error-detail").is_some()));
    assert_eq!(a.metric("cesium_ingest_records_total{outcome=\"dlq\"}"), 4.0);
    let immediate = a.metric("cesium_ingest_records_total{outcome=\"relayed_immediate\"}");
    // Delays may be over by the time ingest gets to the record, more of them on slow machines.
    assert!((1_000.0..3_000.0).contains(&immediate), "{immediate}");
    assert_eq!(immediate + a.metric("cesium_dispatch_records_total{outcome=\"dispatched\"}"), 3_000.0);
    assert_eq!(a.get("/health/live").unwrap().0, 200);
    a.stop();

    // A clean restart has nothing left to do and repeats nothing.
    let mut a = route.start("a");
    a.await_ready();
    route.produce(&[Item::delayed(0, 300), Item::delayed(1, 1), Item::plain(2)]);
    route.await_relayed(route.sent(), LIMIT);
    route.verify();
    a.stop();
}

#[test]
fn two_instances_share_the_work_and_survive_a_kill() {
    let Some(c) = cluster() else { return };
    let route = Route::new(&c, "share", 6);
    let mut a = route.start("a");
    a.await_ready();
    let items: Vec<Item> = (0..6_000).map(|i| Item::delayed(i % 6, 1_000 + i64::from(i * 7919 % 9_000))).collect();
    route.produce(&items);
    let mut b = route.start("b");
    b.await_ready();
    route.produce(&items);
    std::thread::sleep(Duration::from_secs(4));
    a.kill();
    route.produce(&items);
    route.await_relayed(route.sent(), LIMIT * 2);
    route.verify();
    assert!(b.metric("cesium_dispatch_records_total{outcome=\"dispatched\"}") > 0.0);
    b.stop();
}

#[test]
fn records_the_destination_refuses_go_to_the_dlq() {
    let Some(c) = cluster() else { return };
    let route = Route::new(&c, "refuse", 2);
    let limit = |topic: String, bytes: &str| {
        let bytes = format!("max.message.bytes={bytes}");
        let args = ["--alter", "--entity-type", "topics", "--entity-name", &topic, "--add-config", &bytes];
        c.tool("kafka-configs.sh", &args, "");
    };
    limit(route.topic("src"), "4000000");
    limit(route.topic("dst"), "20000");
    let mut items = Vec::new();
    for i in 0..400 {
        let headers = if i % 2 == 0 { vec![("cesium-delay-ms", "500".to_owned())] } else { vec![] };
        let size = match i % 100 {
            0 | 1 => 3_000_000, // more than the client may send at all
            10 | 11 => 40_000,  // more than the destination takes, but not the DLQ
            _ => 100,
        };
        items.push(Item { partition: i / 2 % 2, headers, size });
    }
    let mut a = route.start("a");
    a.await_ready();
    route.produce(&items);
    route.await_relayed(items.len() - 8, LIMIT);
    std::thread::sleep(Duration::from_secs(1));
    // Neither the destination nor the DLQ can take 3 MB from this client, so those are dropped.
    assert_eq!(a.metric("cesium_unrelayable_dlq_rejected_total"), 8.0);
    let ids = |topic: &str| {
        let mut ids: Vec<usize> = c.read_all(&route.topic(topic)).iter().map(|r| r.id()).collect();
        ids.sort_unstable();
        ids
    };
    assert_eq!(ids("dlq"), [10, 11, 110, 111, 210, 211, 310, 311]);
    assert_eq!(ids("dst"), (0..400).filter(|i| ![0, 1, 10, 11].contains(&(i % 100))).collect::<Vec<_>>());
    a.stop();
}

/// Each crash point, hit on the first and on a later transaction, leaves nothing lost or repeated.
#[cfg(feature = "crashpoints")]
#[test]
fn a_crash_at_any_point_loses_and_repeats_nothing() {
    let Some(c) = cluster() else { return };
    std::thread::scope(|scope| {
        for point in ["I-1", "I-2", "I-3", "I-4", "D-1", "D-2", "D-3"] {
            let c = &c;
            scope.spawn(move || {
                let route = Route::new(c, &format!("crash-{}", point.to_lowercase()), 2);
                for count in ["1", "3"] {
                    let items: Vec<Item> = (0..900)
                        .map(|i| if i % 3 == 0 { Item::plain(i % 2) } else { Item::delayed(i % 2, 200 + i64::from(i * 31 % 1_500)) })
                        .collect();
                    route.produce(&items);
                    let armed = format!("{point}:{count}");
                    let mut a = route.start_with("a", &[("CESIUM_CRASH_POINT", &armed)]);
                    // Keep records coming, so that there are transactions to crash in.
                    while a.child.try_wait().unwrap().is_none() {
                        route.produce(&[Item::plain(0), Item::delayed(1, 100)]);
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    assert!(a.log().contains(&format!("crash point {point}")), "{}", a.log());
                    a.await_exit(LIMIT);
                }
                let mut a = route.start("a");
                a.await_ready();
                route.await_relayed(route.sent(), LIMIT);
                route.verify();
                a.stop();
            });
        }
    });
}

#[test]
fn payloads_deleted_before_their_time_are_reported() {
    let Some(c) = cluster() else { return };
    let route = Route::new(&c, "expired", 2);
    let mut a = route.start("a");
    a.await_ready();
    let produced = std::time::Instant::now();
    route.produce(&(0..200).map(|i| Item::delayed(i % 2, 20_000)).collect::<Vec<_>>());
    std::thread::sleep(Duration::from_secs(1));
    let deletions = format!(
        "{{\"version\":1,\"partitions\":[{{\"topic\":\"{t}\",\"partition\":0,\"offset\":40}},{{\"topic\":\"{t}\",\"partition\":1,\"offset\":100}}]}}",
        t = route.topic("src")
    );
    c.tool("kafka-delete-records.sh", &["--offset-json-file", "/dev/stdin"], &deletions);
    assert!(produced.elapsed() < Duration::from_secs(19), "the deletion took too long for this test to mean anything");
    route.await_relayed(200, LIMIT);
    let dst = c.read_all(&route.topic("dst"));
    let mut left: Vec<_> = dst.iter().map(|r| r.number("cesium-source-offset")).collect();
    left.sort_unstable();
    assert_eq!(left, (40..100).collect::<Vec<_>>());
    let notices = c.read_all(&route.topic("dlq"));
    assert_eq!(notices.len(), 140);
    let text = String::from_utf8(notices[0].value.clone().unwrap()).unwrap();
    assert!(text.contains("\"reason\":\"payload-expired\"") && text.contains("\"scheduledFor\":"), "{text}");
    assert_eq!(a.metric("cesium_dispatch_records_total{outcome=\"payload_expired\"}"), 140.0);
    a.stop();
}

#[test]
fn a_recreated_source_topic_is_refused() {
    let Some(c) = cluster() else { return };
    let route = Route::new(&c, "recreated", 1);
    let mut a = route.start("a");
    a.await_ready();
    route.produce(&[Item::plain(0), Item::delayed(0, 1_000)]);
    route.await_relayed(2, LIMIT);
    a.stop();
    let topic = route.topic("src");
    c.tool("kafka-topics.sh", &["--delete", "--topic", &topic], "");
    std::thread::sleep(Duration::from_secs(1));
    c.tool("kafka-topics.sh", &["--create", "--topic", &topic, "--partitions", "1", "--replication-factor", "1"], "");
    let mut a = route.start("a");
    let status = a.await_exit(LIMIT);
    // The broker may drop the offsets with the topic. Either way it must not just carry on.
    assert_eq!(status.code(), Some(1), "{}", a.log());
}

#[test]
fn a_backlog_larger_than_the_limit_waits_in_the_tracker() {
    let Some(c) = cluster() else { return };
    let route = Route::new(&c, "backlog", 2).with("dispatch.max-pending-per-partition: 200\n");
    let mut a = route.start("a");
    a.await_ready();
    // The series appears once the partition is assigned.
    let is_paused = || a.get("/metrics").unwrap().1.contains("\ncesium_shard_paused{partition=\"0\"} 1\n");
    let mut paused = false;
    // Slow machines must get to see the pause before the first records are due.
    for round in 0..20 {
        route.produce(&(0..300).map(|i| Item::delayed(i % 2, 10_000 + round * 100 + i64::from(i))).collect::<Vec<_>>());
        std::thread::sleep(Duration::from_millis(50));
        paused |= is_paused();
    }
    for _ in 0..200 {
        if paused {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
        paused = is_paused();
    }
    assert!(paused, "the intake never paused");
    route.await_relayed(route.sent(), LIMIT);
    route.verify();
    a.stop();
}

/// The tracker consumer waits at the end of its partitions until it knows where to start. The client
/// repeats a lookup of the end that a seek has overtaken, and then goes there after all.
#[test]
fn a_slow_broker_does_not_make_the_start_skip_entries() {
    let Some(c) = cluster() else { return };
    let c = support::slow_lookups(&c, Duration::from_secs(1));
    let route = Route::new(&c, "slow", 2).with("kafka.tracker-consumer.properties: {client.id: slow, session.timeout.ms: 6000}\n");
    let a = route.start("a");
    for _ in 0..120 {
        route.produce(&[Item::delayed(0, 500), Item::delayed(1, 500)]);
        std::thread::sleep(Duration::from_millis(50));
    }
    route.await_relayed(route.sent(), Duration::from_secs(30));
    route.verify();
    a.stop();
}

/// Kills one implementation in the middle of its work and lets the other carry on, in both
/// directions. Needs `CESIUM_TEST_JAVA`, the start script of the Java application.
#[test]
fn java_and_rust_can_take_over_from_each_other() {
    let Some(c) = cluster() else { return };
    let Ok(java) = std::env::var("CESIUM_TEST_JAVA") else {
        return eprintln!("SKIPPED: set CESIUM_TEST_JAVA to the Java application's start script");
    };
    let route = Route::new(&c, "takeover", 3);
    let items: Vec<Item> = (0..6_000)
        .map(|i| if i % 5 == 0 { Item::plain(i % 3) } else { Item::delayed(i % 3, i64::from(i * 7919 % 20_000)) })
        .collect();
    for turn in ["java", "rust", "java", "rust"] {
        let mut a = match turn {
            "java" => route.launch(std::process::Command::new(&java), "a", &[]),
            _ => route.start("a"),
        };
        a.await_ready();
        route.produce(&items);
        // An open transaction of the predecessor may have to time out first (10 s here).
        let working = || {
            let (_, metrics) = a.get("/metrics").unwrap();
            let done = |l: &str| l.starts_with("cesium_dispatch_records_total{") && l.rsplit(' ').next().unwrap().parse::<f64>().unwrap() > 1_000.0;
            metrics.lines().any(done)
        };
        let started = std::time::Instant::now();
        while !working() {
            assert!(started.elapsed() < Duration::from_secs(40), "{turn} dispatched too little:\n{}", a.log());
            std::thread::sleep(Duration::from_millis(10));
        }
        eprintln!("{turn} dispatched 1,000 records {} ms after it was ready", started.elapsed().as_millis());
        a.kill();
    }
    let mut a = route.start("a");
    a.await_ready();
    route.await_relayed(route.sent(), LIMIT * 2);
    route.verify();
    a.stop();
}

/// Freezes the broker just before a commit request reaches it, for longer than the client waits.
/// The commit then takes effect without the client ever learning of it. Needs
/// `CESIUM_TEST_FREEZE`, e.g. `docker kill -s {} kafka-it`, and has to run alone.
#[cfg(feature = "crashpoints")]
#[test]
#[ignore = "freezes the broker"]
fn commits_without_an_answer_are_settled_from_the_log() {
    let Some(c) = cluster() else { return };
    let freeze = std::env::var("CESIUM_TEST_FREEZE").expect("CESIUM_TEST_FREEZE");
    let signal = |name: &str| {
        let command = freeze.replace("{}", name);
        let mut words = command.split_whitespace();
        assert!(std::process::Command::new(words.next().unwrap()).args(words).output().unwrap().status.success());
    };
    let settings = "kafka.properties: {bootstrap.servers: \"BOOT\", socket.timeout.ms: 1500, request.timeout.ms: 1500}\n\
                    kafka.transactions.timeout: PT2S\nkafka.transactions.commit-retry: 1\n\
                    kafka.ingest-consumer.properties: {session.timeout.ms: 45000}\n\
                    kafka.tracker-consumer.properties: {session.timeout.ms: 45000}\n";
    for (point, name) in [("I-3", "ingest"), ("D-2", "dispatch")] {
        let route = Route::new(&c, &format!("doubt-{name}"), 2).with(&settings.replace("BOOT", &c.bootstrap));
        let mark = std::env::temp_dir().join(format!("{}.held", route.app));
        let mut a = route.start_with("a", &[("CESIUM_CRASH_POINT", &format!("{point}:3:{}", mark.display()))]);
        a.await_ready();
        let mut rounds = 0;
        while !mark.exists() {
            assert!(rounds < 600, "never reached {point}");
            rounds += 1;
            route.produce(&(0..100).map(|i| if i % 2 == 0 { Item::plain(i / 2 % 2) } else { Item::delayed(i / 2 % 2, 50) }).collect::<Vec<_>>());
            std::thread::sleep(Duration::from_millis(100));
        }
        signal("STOP");
        std::fs::remove_file(&mark).unwrap();
        std::thread::sleep(Duration::from_millis(5_000));
        signal("CONT");
        route.await_relayed(route.sent(), LIMIT);
        route.produce(&[Item::plain(0), Item::delayed(1, 500)]);
        route.await_relayed(route.sent(), LIMIT);
        route.verify();
        let (_, metrics) = a.get("/metrics").unwrap();
        let wanted = format!("cesium_transactions_total{{loop=\"{name}\",result=\"in_doubt\"");
        assert!(metrics.lines().any(|l| l.starts_with(&wanted)), "every commit was answered, so this proved nothing");
        a.stop();
    }
}
