# Changelog

All notable changes to this project are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.1.0] - 2026-12-30

First release, as an experiment. It has the same guarantees, topics, headers, configuration file and
metrics as the Java version, [cesium-kafka](https://github.com/mjucius/cesium-kafka), and either can
take over from the other. It has no production record, and there is no promise of support or further
releases.

- Exactly-once delivery of delayed records, never early, tested against a real broker with crashes,
  frozen brokers and takeovers from and to the Java version.
- About 17 bytes of memory per waiting message. An instance limited to 2 GB accepts 33 million of them.
- [Performance](https://github.com/mjucius/cesium-kafka-rust/blob/main/docs/performance.md) compared
  with the Java version, and
  [what that comparison led to](https://github.com/mjucius/cesium-kafka/blob/main/docs/rust-experiment.md)
  in Java 2.2.0.
- Linux binaries for x86-64 and ARM64. They need glibc 2.35 and OpenSSL 3, so Ubuntu 22.04, Debian 12 or
  later. There is no published container image; the `Dockerfile` builds one.

[0.1.0]: https://github.com/mjucius/cesium-kafka-rust/releases/tag/v0.1.0
