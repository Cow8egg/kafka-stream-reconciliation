# Kafka stream reconciliation

A dashboard can show the wrong revenue even when every streaming job is green. This tool traces the difference to late refunds, duplicates or missing events, then repairs the affected reporting windows.

In a local replay, a five-minute grace period left one EUR window **€35 too high**. A €25 refund and a €10 downward revision arrived more than two hours after the window closed. Recomputing one of nine windows brought every amount and revision history into agreement with a separate SQL query. Repeating the repair changed zero rows.

| Same first-hour EUR postings | First estimate | After 5 min grace | Repaired | SQL at cutoff |
|---|---:|---:|---:|---:|
| Prompt delivery | €85 | €85 | €85 | €85 |
| Refund before purchase | €95 | €85 | €85 | €85 |
| Delayed refund and correction | €120 | €120 | €85 | €85 |

The [recorded run](docs/evidence.md) ends at exclusive Kafka offsets 15 and 12 on partitions 0 and 1. Each schedule is a separate replay of the same ledger.

## Check a reporting window

Run from the repository root with Bash, JDK 21, Maven 3.9+ and `shasum`. Initial builds fetch Maven artifacts. This read-only command accepts two independent CSV exports and a partition manifest. It needs no Docker or cloud credentials.

```sh
./run compare examples/cutoff.csv examples/producer.csv examples/consumer.csv 5
```

The corrected report goes to stdout in integer minor units. Diagnostics go to stderr. Replace the three paths with matching [ledger exports](docs/operators.md). A missing or changed offset blocks the report. The command never writes to the source systems.

```csv
bucket,first_cents,grace_cents,corrected_cents,sql_cents,repair,missed,unsupported,conflicts,grace_minutes,partition_ranges
retail-EUR-500000,12000,12000,8500,8500,true,2,0,0,5,0@40-43|1@61-62
retail-USD-500000,3000,3000,3000,3000,false,0,0,0,5,0@40-43|1@61-62
```

## Break and recover a real Kafka consumer

Add Docker with Compose v2 or newer and at least 4 GiB available to the engine. The first build pulls pinned images and applies Alpine security updates.

```sh
./run demo
```

This runs the Java tests, builds both images, starts an isolated broker and deliberately stops a worker immediately after the sink acknowledges offset 3. Expect the following checkpoints. Containers, the private network, volumes and per-run image tags are removed automatically.

```text
FAULT worker exit after sink ACK partition=0 offset=3 before cursor update
RETRY acknowledged offset=3 duplicate sink writes=0
cutoffExclusive=15,12 lag=[0, 12]
BLOCKED missing partition=1. Resuming from stored offsets.
cutoffExclusive=15,12 lag=[0, 0]
repair=[delayed-EUR-0] repeatChanges=0 extraRetentionBucketMinutes=1575
```

## How the checks fit together

```text
producer records ────────────────────────────► independent H2 SQL
      │                                               │
      ▼                                               ▼
Kafka ──► restartable journal ──► Beam on Flink ──► compare by key
                                      │               │
                                  first + late        ▼
                                  estimates       recompute changed
                                                  keys and verify
```

The [Flink replay](src/main/java/reconcile/Windows.java) advances the watermark from recorded ingestion minutes. An hour stays open for the chosen grace period. A longer allowance recovered the delayed refund automatically at the cost of longer state retention. The [SQL query](src/main/resources/reference.sql) ranks revisions independently. Its output identifies dirty windows, while the Java reducer rebuilds them from source rows. Matching money alone could hide an omitted event and an equal offsetting error.

This is a bounded reconciliation tool. The Kafka worker checkpoints to H2 before the deterministic Beam replay starts. The drill exercises process loss during ingestion. It makes no claim about distributed Flink checkpoint recovery, arbitrary transaction semantics or records after the cutoff.

- [Operator guide](docs/operators.md) covers the input contract, offline images, disposable Kubernetes run, exit codes, troubleshooting and cleanup.
- [Verification and measurements](docs/evidence.md) covers the failure trace, time to convergence, test mutations and limitations.
- [Google Cloud and Azure](docs/cloud.md) covers opt-in Dataflow and Event Hubs checks. Hosted execution remains unverified.
- [Security boundaries](docs/security.md) documents the residual advisory in the upstream Beam bundle and the required JVM filter.
