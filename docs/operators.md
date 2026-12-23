# Operator guide

## Compare existing exports

Three read-only commands share the same inputs. Run them from the repository root.

| Command | Purpose | Incomplete consumer export |
|---|---|---|
| `./run explain CUTOFF PRODUCER CONSUMER GRACE [WINDOWS]` | Attribute the drift of every window | Diagnosed as `missing`, exit 3 |
| `./run compare CUTOFF PRODUCER CONSUMER GRACE` | Rebuild wrong windows and certify the result | Blocked, exit 2 |
| `./run grace CUTOFF PRODUCER CONSUMER` | Errors and state for 15 grace periods | Blocked, exit 2 |

Without WINDOWS the stream is modelled from the offsets and ingestion minutes. With it, the numbers a stream really published are explained. Supply ordinary, independent UTF-8 files. The fourth argument is an integer from 1 through 1440 minutes. Paths are relative to the repository root unless absolute. The process reads the exports locally. Redirect stdout only to a new protected file and check the exit code before promoting a report.

Use a producer-side archive with broker acknowledgements and a consumer-side export for exactly the same interval. The manifest is the declared source of truth for partition membership. Obtain partition ends independently of the consumer. Include all required partitions, even an empty one with equal start and end. An omitted partition in the manifest itself cannot be detected.

- [cutoff.csv](../examples/cutoff.csv) lists `partition,start,end_exclusive`. A row of `0,40,43` requires offsets 40, 41 and 42 exactly once. Counters start at zero or higher. Compacted logs and transactional offsets with gaps are unsupported.
- [producer.csv](../examples/producer.csv) and [consumer.csv](../examples/consumer.csv) use the same fixed header. File ordering can differ. The exact payload at each physical offset must match, including its original ingestion minute. A delivery at another offset is allowed. The same file passed twice is rejected.
- There is no limit on rows or file size. Memory holds the largest single window plus fixed buffers in a 256 MiB heap, and temporary space must hold about four times one export. A payload has at most 192 characters after the partition and offset. The format is a restricted, unquoted CSV dialect. No commas, embedded newlines or free text in fields.

| Field | Contract |
|---|---|
| stream | A letter followed by up to 31 ASCII letters, digits or underscores. Use a non-sensitive ledger label. |
| id, order_id | Up to 40 ASCII letters, digits, hyphens or underscores, starting with a letter or digit. The event identity is scoped to the stream. An order groups related postings. |
| revision | Integer 1–99. A sale or refund starts at 1. A revision replaces the sale amount and has a higher version. A refund is a new, negative event with its own ID. |
| event_minute, ingested_minute | Whole UTC minutes since the Unix epoch. Both nonnegative. Ingestion must be at or after event time and at most 999999999. Both exports retain the same ingestion stamp. |
| schema | Positive integer. Version 1 is supported. A readable envelope with another version is counted and excluded. An unreadable envelope blocks processing. |
| currency, cents | Three uppercase letters and a signed integer between −1,000,000,000 and 1,000,000,000. Use two-decimal currencies only. No conversion. |
| kind | `sale` and `revision` require nonnegative amounts. `refund` requires a negative amount. |

The window key is stream, currency and UTC hour number. Event revisions cannot move between hours or currencies. Revision order need not match arrival order. Within a version, identical business payloads collapse across offsets, even if ingestion minutes differ. A differing event minute, amount, order or kind quarantines that version entirely. The highest remaining accepted version wins. Missing predecessors, over-refunds and order ownership are outside this reconciliation contract.

Lateness is judged by the partition clock: the highest ingestion minute up to and including that offset. An arrival exactly at hour end plus grace is outside the allowance. Empty first or grace fields mean no emitted pane. Zero means an emitted amount of zero. The report carries the grace setting and sorted half-open ranges as `partition@start-end`. Missed and unsupported counts are per delivery and can overlap. Conflicts count disputed versions. Review quarantines before taking accounting action.

For `compare`, exit 0 means the corrected report matches the independent SQL result at the supplied cutoff, including coverage and history. It can still contain repairs or quarantine counts. Exit 2 indicates misuse or rejected data. Other nonzero exits indicate build, storage or runtime failure. No database or Kafka writes occur in these commands.

### Reading an explanation

Each window has two rows, `settled` and `running`, described under [attribution](streaming.md#attribution). The cause columns always sum to `drift_cents`, which is the reported minus the SQL amount. `needed_grace_minutes` is the smallest grace at which every distinct posting of the window would have been in time. `evidence` names each cause with its number of postings and up to three positions as `partition@offset`. Exit 3 means the report was printed but offsets are missing or cents are unexplained. Restore those before acting on it.

## Run the stream on your own topic

```sh
./run stream client.properties TOPIC OUTPUT 5,180 live
./run export client.properties TOPIC OUTPUT EXPORTS
./run explain EXPORTS/cutoff.csv producer.csv EXPORTS/consumer.csv 5 EXPORTS/windows-5.csv
```

`client.properties` holds ordinary Kafka client settings, at least `bootstrap.servers`. Keep it private if it contains credentials. Message values must be the ten posting fields from `stream` to `kind`. A value that cannot be parsed stops the job. Use `recorded` instead of `live` to replay old data.

The stream runs an in-process Flink until you stop it. Checkpoints stay in `OUTPUT/checkpoints`, and a second start with the same directory continues from the newest. `export` reads the topic from its first retained offset to the current end and copies the published windows. Hours the stream has not reached are counted as `openWindows` and left out. Let the stream catch up and wait one checkpoint before exporting, otherwise fresh postings appear as unexplained. The producer file must come from the producing side. Copying the consumer file would only prove that Kafka agrees with itself.

## Run locally

- `./run test` runs JUnit, compiler warnings as errors, runtime hash checks and JavaDoc checks.
- `./run demo` builds both images and runs the fault demonstration on an internal network. `./run generate 1000000 720 DIRECTORY` writes the synthetic exports behind the chart.
- `./run images` builds and retains the two local review images. It replaces the dedicated tags `stream-broker:local` and `stream-reconcile:local`. With both prepared, `./run offline` runs without pulls or Maven on an internal network. Remove those tags with `docker image rm stream-broker:local stream-reconcile:local` when no longer needed.
- `./run kind` requires Docker with platform-specific image export, kind and kubectl. Allocate at least 6 GiB to Docker. The wrapper creates a uniquely named disposable cluster with a private kubeconfig, loads the images and starts a [Job](../lab/job.yaml) with a loopback-only broker sidecar. A failed Job is terminal. A separate cluster avoids any change to a current Kubernetes context. The exit trap deletes it.
- `./run help` lists the commands. For the shared CI checks run `bash ci/test.sh`. A clean full Git checkout is required for `bash ci/guard.sh`. Use a disposable Linux x86-64 executor with Bash, JDK 21, Maven, Python 3, Git, curl, Docker Compose, tar, sha256sum and shasum. GitLab expects the tag `isolated-linux-amd64`. Keep repository secrets and persistent Docker sockets off fork jobs.

## Failure recovery

| Symptom | Action |
|---|---|
| Incomplete partition | Re-export the first missing offset and any remaining gap from the original immutable source. Do not reduce the cutoff to get a passing report. |
| Payload mismatch | Compare the producer acknowledgement and consumer export for the same topic and cutoff. Check that the ingestion stamp was retained and investigate mutation before proceeding. |
| Unexpected dirty windows | Run `explain` on the same files and follow the evidence offsets. Then use `grace` to price a longer allowance. |
| Dependency lock mismatch | Use JDK 21 and a clean Maven cache. Review resolved artifacts and advisories before changing a lock. |
| BLOB server startup or broker timeout | Allow local sockets, check available RAM and inspect Docker engine health. `./run stream` and the demo need loopback ports. The offline commands do not. |
| Interrupted cleanup | The wrapper prints a unique `stream-…` name. Confirm ownership using Docker labels. For that run only, use `docker compose -p NAME down --volumes` or `kind delete cluster --name NAME`, then remove any leftover `stream-broker:NAME` and `stream-reconcile:NAME` tags. |

The wrapper handles ordinary exits and termination signals. Hard kills can leave a private temporary directory, including an ephemeral kind configuration. Inspect and remove only the matching run directory. Maven and Docker build caches survive normal cleanup.
