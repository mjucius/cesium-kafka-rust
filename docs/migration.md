# Moving from the Java version

The configuration file, topics, consumer groups, transactional ids, headers and metric names are the
same. Moving means stopping one and starting the other. A test in this repository does it in both
directions, killing each side in the middle of its work, and checks that every record arrives
exactly once.

## Steps

1. Check the configuration with the new binary: `cesium-kafka --config cesium.yaml --check`. It
   lists what it cannot use. The section below says what to change.
2. Stop the Java instance and start the Rust one with the same `instance-id`. With several
   instances, replace them one at a time.
3. Watch `/health/ready`. It answers 200 once the pending entries have been read back.

Going back works the same way. There is no data to convert in either direction.

## What to change in the configuration

Most files need no change. Kafka client properties keep their Java names and are translated for
librdkafka. These cannot be translated:

| Property | Do this |
|---|---|
| JKS trust and key stores | Convert them to PEM. A PKCS12 key store works as it is. The error message has the commands. |
| `sasl.jaas.config` with Kerberos | Set `sasl.kerberos.keytab` and `sasl.kerberos.principal`, and build with `--features gssapi`. |
| Anything that names a Java class | Remove it. |
| `JAVA_OPTS`, `CESIUM_KAFKA_OPTS` | Remove them. There is no heap to size. |

Any other property that librdkafka does not know is an error, so nothing is ignored silently.

## What behaves differently

* **Memory.** The limit on pending entries comes from the container's memory limit, or the machine's
  memory without one: half of it, at 32 bytes per entry. The Java version uses a quarter of the heap
  at 64 bytes per entry. `dispatch.max-pending-total` overrides both.
* **Batch sizes.** Unless configured, an ingest transaction holds up to 25,000 records (Java 2,000),
  and the producers wait up to 5 ms to fill a batch (Java 10 ms).
* **Backlogs.** When more than one batch is overdue, up to eight batches are planned together and
  dispatched in the order of their source offsets. Records of a large backlog may therefore go out
  slightly out of due order. None goes out early. The Java version does the same since 2.2.0.
* **Read-ahead.** The memory for reading ahead is shared among the partitions rather than fixed for
  each.
* **Stuck calls.** If a loop makes no progress for ten minutes, the process exits with code 1.
* **Long broker freezes.** If the broker stops answering for longer than `session.timeout.ms`, the
  client may find its own static membership fenced. The process then exits with code 1 and has to be
  restarted by its supervisor, as in the Java version.
* **Logs.** The wording differs. Alerts on log text need another look; alerts on metrics do not.
