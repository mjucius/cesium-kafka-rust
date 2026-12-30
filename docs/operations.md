# Operations

## Before the first start

Create the source, destination and dead-letter topics. cesium creates its own tracker topic,
`cesium.<application-id>.tracker`, unless `route.tracker.bootstrap` is `FAIL`.

Then choose where in the source topic to begin. cesium never chooses for you, because a wrong guess
loses or repeats records:

```bash
kafka-consumer-groups.sh --bootstrap-server <brokers> --group cesium.<application-id>.ingest \
  --topic <source> --reset-offsets --to-earliest --execute     # or --to-latest
```

The dispatch group needs nothing. A tracker partition without a committed position is replayed from
its beginning.

## Memory

| Part | Size |
|---|---|
| Base | about 20 MB |
| Pending entries | about 17 bytes each |
| Reading ahead | up to about 130 MB with both roles, shared among the partitions |
| Batches being sent | up to 64 MB per role |

By default the process accepts as many pending entries as fit in half of its memory limit at 32
bytes each: 16.8 million per GB. Beyond that it stops reading the tracker and the backlog waits in
Kafka. Entries that are not in memory can be delivered late, so watch `cesium_shard_paused`.

`dispatch.max-pending-per-partition` (2,000,000 by default) applies as well. Raise it for few
partitions with many pending entries.

If the backlog does not fit at startup, the process exits and says so. Give it more memory, or more
instances so that each owns fewer partitions.

## Disk

The tracker topic stores about 70 bytes per pending entry, plus about 64 bytes for every completed
one for as long as `delete.retention.ms`, which is at least twice `delay.max`. At 1,000 messages per
second and a `delay.max` of one day that is about 11 GB per replica. `delay.max` sets the disk bill.

## Health and alerts

| Signal | Meaning |
|---|---|
| `/health/live` is not 200 | A loop has ended or made no progress for 90 s. Restart the process. |
| `/health/ready` is not 200 | Starting, reading back pending entries, or degraded. The body says which. |
| `cesium_degraded` is 1 | A loop has failed five times in a row and keeps retrying. |
| `cesium_revalidation_errors` above 0 | A topic setting has changed so that records could be lost or repeated. The log has the details. |
| `cesium_shard_paused` is 1 for long | More is pending than fits in memory. |
| `cesium_dispatch_lag_seconds` rises | Dispatch does not keep up. Add instances, up to one per partition. |
| `cesium_unrelayable_dlq_rejected_total` rises | Records that neither the destination nor the dead-letter topic accepts are being dropped. |

## When it stops

The process exits when carrying on could lose or repeat records. The last log line has the reason.

### No usable committed offset for a source partition

One of these happened:

* It is the first start. See above.
* The source topic grew. Seed only the new partitions, for example 4 and 5:
  `--topic <source>:4,5 --reset-offsets --to-earliest --execute`.
* cesium was down for longer than the broker's `offsets.retention.minutes`. Find the last position
  in your monitoring, or accept repeated records with `--to-earliest`, or lost ones with
  `--to-latest`. `--to-datetime` is usually the best compromise.
* Records were deleted before they were read. Start from `--to-earliest`. The deleted ones are lost.

Stop all instances first. A group's offsets can only be changed while it has no members, and a
stopped instance counts as one until `session.timeout.ms` has passed.

### A tracker offset no longer exists, or lies outside the log

The tracker topic was truncated or created again, and what was pending in the missing part is gone.
Decide between:

* **Accepting the loss.** Delete the offsets of the dispatch group, so that the tracker is replayed
  from its beginning:
  `kafka-consumer-groups.sh ... --group cesium.<application-id>.dispatch --delete-offsets --topic <tracker>`.
* **Reading the source again** from before the loss, if it still has the records. Set the ingest
  group's offsets back with `--to-datetime`. Records already delivered in that window are delivered
  again.

### The source or tracker topic is not the one it was

A topic was deleted and created again under the same name, or this is another cluster. The stored
offsets mean nothing there. If that was intended, delete the offsets of both groups and seed the
ingest group as for a first start.

### Another instance has taken over

Two processes run with the same `instance-id`. Give each its own. The one that was fenced has done
no harm.

## Growing the source topic

1. Stop the instances that ingest, and wait until the ingest group is empty.
2. Add partitions to the tracker topic, then to the source topic.
3. Seed only the new source partitions, as above.
4. Start the instances.

## Running several instances

Give each a stable `instance-id` of its own, for example the ordinal of a StatefulSet. More
instances than partitions are idle. Use a termination grace period of at least 35 s: a clean stop
finishes the open transaction and takes up to 30 s.

`instance-id: random` gives up the immediate takeover after a crash. The partitions then wait for
the session timeout.
