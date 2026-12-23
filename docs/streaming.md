# How the stream works and why a restart cannot change it

The job lives in [Stream.java](../src/main/java/reconcile/Stream.java) and [Windows.java](../src/main/java/reconcile/Windows.java). It reads an unbounded Kafka topic with Beam's KafkaIO, runs on Flink with exactly-once checkpoints and publishes a total for each stream, currency and UTC hour.

## Time

A posting belongs to the hour of its event minute. Each Kafka partition has a clock: the highest ingestion minute read so far. [ArrivalClock](../src/main/java/reconcile/ArrivalClock.java) uses it as the watermark. Flink takes the slowest partition. An hour is first published when the watermark passes its end and again for every posting that arrives within the grace period.

In `recorded` mode only records move the clock, which suits replays. In `live` mode a partition with no backlog follows the wall clock, two minutes behind, so a quiet partition does not hold up every total.

## The bug that restarts exposed

An early version let Flink decide what was too late. That worked until the demo killed it. Checkpoints hold window contents but not the watermark, so a restored job starts without one. A posting for an hour closed long ago then looked punctual, opened that hour again and replaced its published total with a fragment. The money of more than a thousand postings vanished from single windows, and `explain` listed them as unexplained.

Now every record carries its partition clock and a filter ahead of the window compares it with the deadline. The clock is part of the source checkpoint. The verdict depends only on the order of records within the partition, so it is the same on every run. The watermark never runs ahead of a partition clock, so Flink never drops what the filter let through. The final totals can therefore be predicted from offsets alone, and the demo compares the published report with that prediction byte for byte. With the filter disabled, the demo fails with `The faults changed a published total`.

## Publishing once

A pane is written only after the checkpoint that produced it has completed (`@RequiresStableInput`). Writes replace whole files by window. A restart may repeat a write but cannot leave behind a pane unknown to the restored state. The price is latency: publication waits for the next checkpoint, 0.5 seconds in the demo and 5 seconds in `./run stream`.

Each published window lists the offsets it counted. This is how `explain` knows exactly which postings are in a total, and how a lost or doubled offset shows up even when the money happens to match.

## Kafka client version

Beam 2.79.0 is built against Kafka client 3.9.2 and calls `Consumer.poll(long)`, which 4.x removed. With a 4.4.0 client the reading thread dies without a log line and the job idles forever. The local profile therefore pins 3.9.2 against the 4.4.0 broker, and a test guards the method. Beam's alternative splittable reader does run with 4.4.0, but it completed far fewer checkpoints and lost postings within their grace period after a restart in this demo.

## Attribution

[Drift.java](../src/main/java/reconcile/Drift.java) walks from the stream's number to the SQL number and records what each step moves:

| Step | Cents attributed to it |
|---|---|
| Drop unsupported schema versions | `schema` |
| Drop versions that contradict each other in the full ledger | `conflict` |
| Collapse repeated deliveries | `duplicate` |
| Keep only the newest revision counted | `superseded` |
| Add offsets the consumer never received | `missing` |
| Add postings that arrived after the deadline | `late` |
| Whatever still separates the result from the SQL | `unexplained` |

The order is fixed, so a missing posting that would also have been late counts as missing. Two totals are explained. `settled` is what this stream reports. `running` is a plain sum of every delivery, as a simple dashboard would show it. Only `running` can contain duplicate, superseded and schema cents.

## Memory

[Ledger.java](../src/main/java/reconcile/Ledger.java) sorts both exports on disk in 24 MiB batches, joins them by offset, sorts again by window and sends whole windows to H2 in batches of about 20,000 postings. Row counts and a checksum confirm that sorting lost nothing. Temporary space of roughly four times one export is needed.
