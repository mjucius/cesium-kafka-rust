# cesium-kafka-rust

A delayed-message relay for Apache Kafka with exactly-once delivery. This is the Rust implementation
of [cesium-kafka](https://github.com/mjucius/cesium-kafka). It keeps the same guarantees, topics,
headers, configuration file and metrics, and the two can take over from each other.

> **This is an experiment.** It was built to find out what a Rust version could do that the Java version
> can't. It is tested, but it has no production record, and there is no promise of support or further
> releases. The Java version is the supported one. What the experiment showed, and how it led to
> Java 2.2.0, is told in
> [The Rust experiment](https://github.com/mjucius/cesium-kafka/blob/main/docs/rust-experiment.md).

In short, Rust needs about a quarter of the memory, less than half the CPU time per record, and takes in
delayed records at about twice the rate. In dispatch speed and punctuality, Java 2.2.0 is its equal.
[Performance](docs/performance.md) has the numbers.

A producer adds one header to a record:

| Header | Value | Meaning |
|---|---|---|
| `cesium-delay-ms` | milliseconds, as ASCII digits | deliver this long after the record's timestamp |
| `cesium-deliver-at` | epoch milliseconds, as ASCII digits | deliver at this instant |

cesium reads the source topic and writes each record to the destination topic when it is due. A
record without a header, or already due, goes out at once. Key, value and other headers arrive
unchanged.

## What it guarantees

* **Exactly once**, as seen by consumers with `isolation.level=read_committed`.
* **Never early.** Delivery happens at or after the requested time.
* **No silent failure.** Every problem ends in a retry, a dead-letter record, a degraded health
  status, or an exit with an explanation.
* **Payloads stay in Kafka.** Memory holds about 17 bytes per waiting message, whatever its size.

## Run it

You need Kafka 4.0 or later, and a source, a destination and a dead-letter topic.

Each [release](https://github.com/mjucius/cesium-kafka-rust/releases) has a Linux binary for x86-64 and
for ARM64. It needs glibc 2.35 and OpenSSL 3, so Ubuntu 22.04, Debian 12 or later. No container image
is published; build it from the source:

```bash
docker build -t cesium-kafka-rust .
docker run --rm -p 8081:8081 \
  -v "$PWD/config/cesium-example.yaml:/etc/cesium/cesium.yaml:ro" cesium-kafka-rust
```

The first start needs a decision from you: where in the source topic to begin. Until you make it,
cesium refuses to start. To begin with the oldest record:

```bash
kafka-consumer-groups.sh --bootstrap-server <brokers> --group cesium.<application-id>.ingest \
  --topic <source> --reset-offsets --to-earliest --execute
```

`cesium-kafka --check` validates a configuration file without connecting to anything. Exit codes are
0 for a clean stop, 1 for a failure at run time and 78 for a configuration error.

`/health/live`, `/health/ready`, `/metrics` and `/info` are served on port 8081. They have no
authentication, so restrict who can reach them.

## Build it

You need Rust 1.88 or later, CMake, a C++ compiler and the OpenSSL headers.

```bash
cargo build --release
cargo test                      # tests that need a broker are skipped
```

The broker tests run against any disposable Kafka:

```bash
docker run -d --name kafka-it -p 9092:9092 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 apache/kafka:4.3.0
export CESIUM_TEST_BOOTSTRAP=localhost:9092
export CESIUM_TEST_KAFKA_BIN="docker exec -i kafka-it /opt/kafka/bin/"
cargo test --release --features crashpoints --test broker
```

## Documentation

* [Operations](docs/operations.md): first start, sizing, failures and what to do about them
* [Moving from the Java version](docs/migration.md): how, how to go back, and what differs
* [Performance](docs/performance.md): how it compares with the Java version
* [Security](SECURITY.md): permissions, encryption, and how the code is protected
* [Example configuration](config/cesium-example.yaml)

The header contract, the dead-letter format and the reasoning behind the design are the same as in
the Java version, and are documented there:
[headers](https://github.com/mjucius/cesium-kafka/blob/main/docs/header-protocol.md),
[configuration keys](https://github.com/mjucius/cesium-kafka/blob/main/docs/configuration.md),
[delivery semantics](https://github.com/mjucius/cesium-kafka/blob/main/docs/delivery-semantics.md),
[design](https://github.com/mjucius/cesium-kafka/blob/main/docs/design.md).

## How the code is organised

| Path | Contents |
|---|---|
| `src/ingest.rs` | source topic to tracker topic, or straight to the destination |
| `src/dispatch.rs` | due entries to the destination, and recovery of what is pending |
| `src/fetch.rs` | reading payloads back from the source by offset |
| `src/txn.rs` | one transaction from begin to commit, including commits without an answer |
| `src/tracker/` | record format, committed cursor and the in-memory index |
| `src/startup.rs` | checks of the topics and brokers |
| `src/config/` | configuration file, environment and validation |
| `src/kafka/` | the layer over librdkafka, and the only place with `unsafe` code |

## License

[MIT](LICENSE)
