# Kafka stream reconciliation

Finds out why a live revenue number is wrong, to the cent, and repairs it. For teams whose dashboard is fed by a stream and whose books are closed from a database.

![Wrong revenue falls and stream state grows as the grace period gets longer](docs/grace.svg)

One million synthetic postings, hourly totals. With five minutes of grace the stream misreported €705,235 of €35.4 million. Three hours cut that to €66,243, twelve hours to zero, for about twelve times the state. The tool draws this curve from your own exports, so the grace period becomes a decision instead of a guess.

## If SQL has the right answer, why stream?

SQL is right after the last late refund has arrived. The dashboard needs a number now. So the stream publishes early, an independent query over the producer's ledger settles the truth later, and this tool explains the gap: which hours drifted, by how much, why, and how much grace would have prevented it.

## Try it on your data

You need Bash, JDK 21 and Maven 3.9. Swap in your own [CSV exports](docs/operators.md). The first call builds and tests.

```sh
./run explain examples/cutoff.csv examples/producer.csv examples/consumer.csv 5
```

It prints CSV. The important columns:

| Hour | Stream | SQL | Drift | Cause | Grace needed |
|---|---:|---:|---:|---|---:|
| retail EUR 500000 | €120 | €85 | +€35 | late, offsets `0@41` and `0@42` | 133 min |
| retail USD 500000 | $30 | $30 | 0 | | 0 |

The Stream column is modelled from the exports and the grace period. To explain the numbers a real stream published, add [its windows file](docs/operators.md#run-the-stream-on-your-own-topic) as a fifth argument.

`./run compare` rebuilds the wrong hours and certifies the result. `./run grace` prints the curve. `./run stream` publishes totals from your own Kafka topic. One million rows took 17 seconds and under 400 MB on the development Mac.

## Every cent has a cause

Late, missing, conflicting, duplicate, superseded or unsupported. The parts must add up to the drift, checked on 300 random schedules in the tests. Whatever does not fit is reported as **unexplained**, never folded into a plausible cause.

## Killed twice, same totals

```sh
./run demo   # needs Docker with 4 GiB
```

Flink reads 120,027 postings from Kafka while they arrive. The demo kills the task manager with SIGKILL, later the whole cluster, and resumes from checkpoints. The final totals are byte-identical to those predicted for an uninterrupted run.

```mermaid
flowchart LR
  P[Producer ledger] --> K[Kafka] --> F[Beam on Flink<br/>hourly windows + grace] --> W[Published totals]
  P --> S[Independent SQL]
  K --> C[Consumer export]
  W & S & C --> E[explain] --> R[Causes, repair, grace curve]
```

This check found a real bug: after a restart Flink has no watermark yet, so late postings reopened closed hours and overwrote totals. [How it was fixed](docs/streaming.md).

## Limits

- Postings follow a fixed CSV format. The delays behind the chart are invented.
- The largest single window must fit in memory.
- Compacted or transactional topics are refused, because their offsets have gaps.
- One machine, one broker. Losing the checkpoint storage is not covered.
- The [Google Cloud and Azure adapters](docs/cloud.md) compile but have never run there.

More: [operator guide](docs/operators.md), [measurements](docs/evidence.md), [security](docs/security.md)
