# Raw benchmark results

The output of `benches/compare.rs` behind [docs/performance.md](../../docs/performance.md), one JSON
object per run. Both files are from 2026-12-30, on a Linux cloud VM with 4 virtual cores (Intel Xeon at
2.1 GHz) and 15 GB.

| File | Contents |
|---|---|
| `2026-12-30-first-comparison.jsonl` | Rust 0.1.0 and Java before 2.2.0, with default and with tuned settings |
| `2026-12-30-java-improvements.jsonl` | Java before 2.2.0, after each of the two steps to 2.2.0, and Rust 0.1.0 |
| `run.sh` | the runs, in one script |

The subjects are images built from these commits:

| Subject | Image in `run.sh` | Commit |
|---|---|---|
| `java`, `java-tuned` | `cesium-java` | cesium-kafka `4904119` |
| `java-step1` | `java-g1` | cesium-kafka `2f8ef6e` |
| `java-step2` | `java-g2` | cesium-kafka `264569d`, the same engine code as 2.2.0 |
| `rust` | `cesium-kafka-rust` | this repository, 0.1.0 |

`run.sh` puts the original commands together and has not been run from start to end in this form. The originals ran in several sittings, and a few runs that
were interrupted or repeated appear in the results too. A run whose `recovered_s` is `null` stopped because
the backlog was too large for its memory limit.
