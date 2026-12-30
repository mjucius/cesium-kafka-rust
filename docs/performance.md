# Performance compared with the Java version

Measured on 30 December 2026 with version 0.1.0 of this implementation. Unless a section says otherwise,
"Java" is the Java version just before its release 2.2.0. `benches/compare.rs` contains the benchmark.

## In short

* **How fast:** with both at their default settings, Rust takes in delayed records at about 2.6 times
  Java's rate, relays immediate ones at 1.6 times and dispatches a backlog that is due at twice the
  rate. If the due records lie scattered across the source topic, the factor is 7 and grows with the
  backlog.
* **How high:** in a 2 GB container, Java recovers at most about 5 million waiting messages and Rust
  33 million. Rust held 50 million in under 900 MB.
* **How punctual:** at 1,000 to 20,000 records per second, 99 % of records were at most 0.1 to 0.2 s
  late with Rust, and 8 to 30 s with Java's defaults.
* **After a crash:** Rust dispatches again within 1 to 2 s, Java after 33 s.
* **Much of the gap in speed is settings, not language.** With larger batches and a shorter fetch
  wait, Java relays immediate records as fast as Rust and is nearly as punctual up to 20,000 records
  per second. It still needs 1.5 to 7 times the CPU time and about ten times the memory.

**Java 2.2.0 has caught up** in dispatch speed and punctuality, because of what this comparison showed.
[The last comparison](#java-220-after-the-improvements-this-comparison-prompted) has its numbers.

## How it was measured

* One virtual machine with four cores and 15 GB. The broker (Kafka 4.3.0, 2 GB heap) and the load
  generator had two cores, cesium the other two. Nothing was replicated and nothing crossed a real
  network, so expect other absolute numbers elsewhere. The ratios are what counts.
* Each version ran in its own container image with a limit of 2 GB, one instance, and 8 partitions
  per topic. Records had 200 bytes and were not compressible unless stated otherwise.
* **Java** has the settings it ships with. **Java, tuned** has the batch sizes of the Rust version
  (`max.poll.records` of 25,000 for ingest and 50,000 for the tracker), `linger.ms` of 5, and
  `fetch.max.wait.ms` of 10 for reading payloads back. All of these can be set in its configuration.
* Rates are records per second between the first and the last tenth of the work, without start-up.
* Where several values are given, they come from repeated runs. Other tenants of the machine cause
  differences of about 10 %.

## Throughput

Records per second, with CPU time per record in brackets.

| Work | Rust | Java | Java, tuned |
|---|---|---|---|
| Take in delayed records | 468,000 / 506,000 / 551,000 (2.4 µs) | 170,000 / 198,000 / 215,000 (7.7 µs) | 353,000 / 382,000 / 331,000 (6.9 µs) |
| Relay immediate records | 268,000 / 261,000 / 258,000 (5.4 µs) | 158,000 / 157,000 / 165,000 (8.9 µs) | 279,000 / 266,000 / 270,000 (8.3 µs) |
| Dispatch 1 million due records, in order | 133,000 / 145,000 / 132,000 (9.8 µs) | 67,000 / 69,000 / 67,000 (31 µs) | 62,000 / 61,000 / 61,000 (33 µs) |
| Dispatch 300,000 due records, scattered | 105,000 / 113,000 (12.6 µs) | 14,500 / 14,500 (67 µs) | 26,000 / 24,000 (83 µs) |
| Dispatch 1 million due records, scattered | 73,000 (18 µs) | 3,200 (78 µs) | not measured |
| Take in delayed records of 1,000 bytes | 305,000 (3.0 µs) | 136,000 (17 µs) | 202,000 (16 µs) |
| Relay immediate records of 1,000 bytes | 221,000 (6.8 µs) | 105,000 (20 µs) | 170,000 (16 µs) |

"Scattered" means that records due at the same time are spread over the whole backlog, so each payload
has to be fetched from a different place. That happens when delays vary widely.

## Memory

| Situation | Rust | Java | Java, tuned |
|---|---|---|---|
| Idle | 19 MB | 145 MB | |
| Taking in delayed records (peak) | 60 MB | 840 MB | 880 MB |
| Dispatching a backlog of 1 million (peak) | 225 MB | 840 MB | 1,040 MB |
| Steady 1,000 records/s | 35 MB | 580 MB | 580 MB |
| Steady 20,000 records/s | 75 MB | 800 MB | 780 MB |
| Image, unpacked | 50 MB | 525 MB | |

Java's heap grows into the limit it is given, so a smaller limit would lower its figures somewhat.

## How many messages can wait

The backlog is loaded beforehand. Then an instance starts and recovers it from Kafka. Both versions
work out from the memory limit how many messages they dare to hold, and stop with an explanation
rather than run out of memory. A dash means that this happened.

| Waiting messages | Limit | Rust: time, memory | Java: time, memory |
|---|---|---|---|
| 5 million | 512 MB | 4.0 s, 163 MB | — |
| 5 million | 1 GB | 4.0 s, 183 MB | — |
| 5 million | 2 GB | 4.3 s, 170 MB | 5.8 s, 827 MB |
| 20 million | 2 GB | 9.7 s, 420 MB | — |
| 20 million | 4 GB | 10.2 s, 435 MB | — |
| 20 million | 8 GB | not measured | 11.0 s, 2,620 MB |
| 50 million | 2 GB | — | — |
| 50 million | 4 GB | 23.4 s, 876 MB | — |
| 50 million | 8 GB | 26.3 s, 865 MB | — |

The highest number each version accepts with its default settings, as it states in its log. For this
test `dispatch.max-pending-per-partition`, which is 2 million by default in both, was raised:

| Memory limit | Rust | Java |
|---|---|---|
| 512 MB | 8.4 million | 1.2 million |
| 1 GB | 16.8 million | 2.4 million |
| 2 GB | 33.5 million | 5.0 million |
| 4 GB | 67 million | 10 million |
| 8 GB | 134 million | 20 million |

Rust reserves 32 bytes per message and uses about 17. Java reserves 64 and uses 40 to 46. More
instances share the load in both versions.

## Punctuality under a steady stream

Records arrive at a constant rate with delays between 1 and 10 s. Lateness is the time from the
requested moment until the record is in the destination topic, in milliseconds. No version ever
delivered early.

| Records/s | | Median | 90 % | 99 % | Worst | CPU cores |
|---|---|---|---|---|---|---|
| 1,000 | Rust | 43 | 60 | 74 | 121 | 0.37 |
| | Java | 34 | 4,599 | 7,520 | 8,042 | 0.84 |
| | Java, tuned | 37 | 82 | 182 | 234 | 0.86 |
| 5,000 | Rust | 57 | 77 | 96 | 129 | 0.73 |
| | Java | 68 | 6,019 | 9,140 | 9,828 | 1.03 |
| | Java, tuned | 72 | 108 | 183 | 233 | 1.11 |
| 20,000 | Rust | 132 | 176 | 203 | 240 | 1.34 |
| | Java | 233 | 6,844 | 29,703 | 30,710 | 1.16 |
| | Java, tuned | 218 | 294 | 375 | 447 | 1.19 |
| 50,000 | Rust | 306 | 456 | 527 | 589 | 1.49 |
| | Java | 4,453 | 9,596 | 12,851 | 16,537 | 1.36 |
| | Java, tuned | 18,421 | 31,099 | 32,436 | 32,573 | 1.90 |
| 100,000 | Rust | 4,183 | 5,553 | 5,970 | 6,242 | 1.50 |
| | Java | 5,876 | 9,897 | 12,285 | 15,105 | 1.32 |
| | Java, tuned | 46,431 | 56,979 | 59,121 | 59,163 | 1.90 |

* At 100,000 records per second neither version keeps up on this machine: records are seconds late.
  Between 50,000 and 100,000 is the limit of one Rust instance with two cores.
* The tuned Java version delivered only 38 % of the records in the time observed at 100,000 per
  second. The settings that help it at low rates hurt it at high ones.

## Start and failover

| | Rust | Java |
|---|---|---|
| Start until ready | 0.30 to 0.42 s | 3.2 to 3.5 s |
| Killed and restarted at once, until the first record goes out | 1.3 to 2.3 s | 33.2 to 33.4 s |

The Java delay is not the killed instance's open transaction, which is resolved at once. The dispatch
loop's first poll may sleep for 30 s (`DEFAULT_MAX_POLL_TIMEOUT`), and partitions that are assigned
during that poll are only recovered when it returns. With that limit at 500 ms in a test build, Java
dispatched again after 2.9 s.

## Java 2.2.0, after the improvements this comparison prompted

The sections above compare with Java as it was. Two steps followed, and both are part of Java 2.2.0. The first caps the dispatch loop's poll at 500 ms, sets `fetch.max.wait.ms` to 10
for reading payloads, and treats a rejected timestamp as permanent. The second reads the payloads of
all partitions at once, plans up to eight batches together and lets tracker intake catch up first.

All versions ran in turns on the same machine, in a faster hour than the runs above, so compare within
this table only. Every version had its default settings. Rates are averages of two or three runs,
the scattered million and the lateness come from one run each.

| | Java before | After step 1 | After step 2 (2.2.0) | Rust |
|---|---|---|---|---|
| Dispatch 1 million due records, in order, per second | 90,000 | 110,000 | 166,000 | 167,000 |
| Dispatch 300,000 due records, scattered, per second | 14,700 | 80,000 | 116,000 | 127,000 |
| Dispatch 1 million due records, scattered, per second | 3,200 (earlier run) | 25,000 | 89,000 | 87,000 |
| Lateness at 1,000/s, 99 % | 7.5 s | 0.17 s | 0.05 s | 0.07 s |
| Lateness at 5,000/s, 99 % | 9.2 s | 0.16 s | 0.08 s | 0.10 s |
| Lateness at 20,000/s, 99 % | 29.7 s | 0.28 s | 0.23 s | 0.24 s |
| Lateness at 50,000/s, 99 % | 16.4 s | 11.1 s | 0.61 s | 0.62 s |
| Lateness at 100,000/s, 99 % | 11.8 s | 11.8 s | 10.2 s | 11.5 s |
| Killed and restarted, until the first record goes out | 32.5 s | 2.8 s | 3.4 s | 1.0 s |
| Take in delayed records, per second | 265,000 | 283,000 | 286,000 | 655,000 |
| Relay immediate records, per second | 225,000 | 219,000 | 235,000 | 379,000 |
| CPU time per record, dispatch in order | 21 µs | 21 µs | 17 µs | 7 µs |
| Peak memory, dispatch in order | 834 MB | 801 MB | 842 MB | 209 MB |

The changes don't touch ingest; its differences between the Java columns are noise. At 1,000 records
per second, Java's step 2 uses 0.81 cores instead of 0.59.

## Run it yourself

You need Docker, a broker on `localhost:9092` and images of both versions.

```bash
docker build -t cesium-kafka-rust .
export CESIUM_TEST_BOOTSTRAP=localhost:9092
export CESIUM_TEST_KAFKA_BIN="docker exec -i kafka-it /opt/kafka/bin/"
cargo bench --bench compare -- rate rate=5000 subjects=rust:cesium-kafka-rust,java:<java image>
```

The raw results and the script that runs everything are in [`benches/results`](../benches/results).

The scenarios are `idle`, `ingest`, `dispatch`, `pending`, `rate` and `failover`. The options are
read at the top of each scenario in `benches/compare.rs`.
