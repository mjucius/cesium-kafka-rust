#!/usr/bin/env bash
# The runs behind docs/performance.md. Usage: benches/results/run.sh first|improvements
# Needs Linux with 4 cores, Docker, and these images: cesium-kafka-rust, cesium-java, java-g1, java-g2
# (see README.md in this directory). Takes one to two hours. It replaces the container "kafka-it".
set -u
cd "$(dirname "$0")/../.."
export CESIUM_TEST_BOOTSTRAP=localhost:9092 CESIUM_TEST_KAFKA_BIN="docker exec -i kafka-it /opt/kafka/bin/"
# The broker and the load generator get cores 0 and 1, cesium gets the others.
broker() {
  docker rm -f kafka-it > /dev/null 2>&1
  docker run -d --name kafka-it --network host --cpuset-cpus 0,1 -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_HEAP_OPTS="-Xms2g -Xmx2g" apache/kafka:4.3.0 > /dev/null
  sleep 6
}
bench() { taskset -c 0,1 cargo bench --bench compare -- "$@"; }

first() {
  local two=subjects=rust:cesium-kafka-rust,java:cesium-java tuned=subjects=java-tuned:cesium-java
  local set='set=kafka.ingest-consumer.properties: {session.timeout.ms: 45000, max.poll.records: 25000};kafka.tracker-consumer.properties: {session.timeout.ms: 45000, max.poll.records: 50000};kafka.seek-consumer.properties: {fetch.max.wait.ms: 10};kafka.ingest-producer.properties: {linger.ms: 5};kafka.dispatch-producer.properties: {linger.ms: 5}'
  three() { bench "$@" $two; bench "$@" $tuned "$set"; }
  broker
  bench idle rounds=3 $two
  for r in 1 2 3; do three ingest delay=1 n=3000000; three ingest delay=0 n=3000000; done
  three ingest delay=1 n=1000000 size=1000; three ingest delay=0 n=1000000 size=1000
  for r in 1 2 3; do three dispatch n=1000000; done
  for r in 1 2; do three dispatch n=300000 scattered=1; done
  for r in 1 2 3; do bench failover $two; done
  for q in 1000 5000 20000 50000 100000; do three rate rate=$q seconds=40; done
  bench dispatch n=1000000 scattered=1 $two
  broker; bench pending n=5000000 per-partition=100000000 memories=512m,1g,2g $two
  broker; bench pending n=20000000 per-partition=100000000 memories=1g,2g,4g,8g $two
  broker; bench pending n=50000000 per-partition=100000000 memories=2g,4g,8g $two
}

improvements() {
  local all=subjects=java:cesium-java,java-step1:java-g1,java-step2:java-g2,rust:cesium-kafka-rust
  broker
  for r in 1 2; do bench failover $all; done
  for r in 1 2 3; do bench dispatch n=1000000 $all; done
  broker
  for r in 1 2; do bench dispatch n=300000 scattered=1 $all; done
  bench dispatch n=1000000 scattered=1 ${all/java:cesium-java,/}
  for q in 1000 5000 20000 50000 100000; do broker; bench rate rate=$q seconds=40 $all; done
  broker
  for r in 1 2; do bench ingest delay=1 n=3000000 $all; bench ingest delay=0 n=3000000 $all; done
  broker
  bench pending n=5000000 per-partition=100000000 memories=2g $all
}

case "${1:-}" in first|improvements) "$1" ;; *) echo "usage: $0 first|improvements" >&2; exit 2 ;; esac
