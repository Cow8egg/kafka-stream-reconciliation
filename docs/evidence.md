# What the replay measured

One local synthetic fixture, JDK 21, Apache Kafka 4.4.0, Beam 2.79.0 and Flink 2.0.1. Each amount below is in cents. The three delivery schedules replay the same business events. Counts across schedules include those repeats.

## Incident trace

A fresh staged source export produced this excerpt with `./run demo`.

```text
FAULT worker exit after sink ACK partition=0 offset=3 before cursor update
RETRY acknowledged offset=3 duplicate sink writes=0
cutoffExclusive=15,12 lag=[0, 12]
BLOCKED missing partition=1. Resuming from stored offsets.
cutoffExclusive=15,12 lag=[0, 0]
schedule-currency-hour   first   +5m   repair   SQL   +180m
delayed-EUR-0           12000 12000    8500  8500    8500
delayed-EUR-1             700   700     700   700     700
delayed-USD-0            3000  3000    3000  3000    3000
fast-EUR-0               8500  8500    8500  8500    8500
reverse-EUR-0            9500  8500    8500  8500    8500
pastGrace=2 duplicateDeliveries=3 unsupportedSchema=3 disputedVersions=3
repair=[delayed-EUR-0] repeatChanges=0 extraRetentionBucketMinutes=1575
firstPaneMs=10287 convergedMs=10482 PASS exact amounts, coverage and revision histories at cutoff
```

[The worker](../src/main/java/reconcile/Worker.java) exits with code 73 after the fourth partition-0 journal write. On reopening, four rows exist but only three offsets have advanced. Replayed offset 3 is identical, so the primary key protects the sink and the cursor advances. With partition 1 deliberately withheld, all 12 of its records remain outstanding. Only the next run drains both partitions. The measured lag is broker end offset minus journal cursor. There is no Kafka consumer-group commit.

## Event-time timeline and baseline

| UTC minute of replay | Delayed EUR window 0 | Five-minute allowance | Three-hour allowance |
|---:|---|---:|---:|
| 4 and 5 | Sale A.1, then another delivery at a distinct offset | 12000 | 12000 |
| 60 | Hour ends | 12000 | 12000 |
| 65 | Short allowance expires | 12000 | 12000 |
| 183 | Refund R.1 for −2500, event minute 7 | 12000 | 9500 |
| 192 | A.2 revises 12000 to 11000, event minute 20 | 12000 | 8500 |
| Cutoff and targeted repair | SQL selects latest accepted versions | 8500 | 8500 |

The short policy misses two physical records. Rebuilding the one discrepant window from the immutable rows recovers A.1, A.2 and R.1 in its history. The longer policy needs no repair. Its nominal additional state lifetime is nine occupied buckets × 175 extra minutes = 1,575 bucket-minutes. This is a policy comparison, not a byte, CPU or cloud cost measurement. The finite replay advances its final watermark to infinity.

## Reproduction and limits

These are single observations on an ARM64 development host with a Linux Docker VM, warm Maven and Docker caches and concurrent work. The durations include cleanup when applicable. They are unsuitable for capacity planning.

| Command | Wall time | First emitted short-policy result | Verified convergence |
|---|---:|---:|---:|
| `./run demo` | 27.976 s | 10.287 s | 10.482 s |
| `./run offline` | 32.024 s | 25.685 s | 26.291 s |
| `./run kind` | 116.58 s | 19.186 s | 19.410 s |

Measure each command with shell `time`. The two internal durations start immediately before seeding Kafka and exclude compilation, infrastructure startup before the application, and cleanup. First emission is timestamped in the in-process Flink sink. Convergence includes comparison with H2 and the repeated repair. The terminal prints the full table after verification. Simulated minutes and elapsed seconds measure different things.

One command per run after prerequisites, zero manual recovery steps. Docker and kind inventories after cleanup showed zero run containers, matching networks or kind clusters. Two review images deliberately prepared for offline testing and build caches remain until separately removed. No participant study was performed.

The standalone `./run compare examples/cutoff.csv examples/producer.csv examples/consumer.csv 5` took 16.554 s including its build and tests. It reported one changed window across four physical offsets. [The negative tests](../src/test/java/reconcile/CompareTest.java) reject a missing partition, changed amount, repeated file, altered manifest, invalid grace and oversized input.

## Regression controls

All ten Java tests passed with no skips. [The Beam tests](../src/test/java/reconcile/WindowsTest.java) advance event time at the grace boundary and compare the Flink runner against the independent SQL result. A bundle size of one is intentional. Larger bundles during development allowed records to cross a watermark before processing.

Run `./run test` once to populate the Maven cache, then `python3 -B ci/mutations.py`. Nine isolated mutations produced nine expected assertion failures. The harness requires an actual failed assertion in the named test. A compilation failure is insufficient.

| Deliberate defect | Detected by |
|---|---|
| Accept unsupported schema, retain conflicting versions, prefer a stale revision, or treat all duplicates as disputed | `revisionOrderConflictAndDuplicate`, four separate runs |
| Ignore equal-total history differences or discard repaired windows | `equalMoneyDifferentHistory`, two runs |
| Count a repeated acknowledged offset as another insert | `journalAckBeforeCheckpoint` |
| Accept changed consumer payloads | `incompleteAlteredAndWrongCutoff` |
| Force the long allowance for both policies | `sqlAgainstFlink` |

The untouched source passed again. Both provider adapters compiled and passed their configuration checks. Hosted jobs and hosted CI results are outside this local evidence.
