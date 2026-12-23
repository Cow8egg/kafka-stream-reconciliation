# Measurements

JDK 21, Apache Kafka 4.4.0, Beam 2.79.0 and Flink 2.0.1. All data is synthetic. Offline figures come from an Apple M5 Pro development machine, container figures from its Linux arm64 VM with three CPUs and 3 GiB for the Flink container. Other work ran at the same time. These are single observations, not capacity figures.

## Two faults in mid-stream

`./run demo` first drains a small topic into a journal, then starts the live stream. This excerpt is from one run.

```text
FAULT worker exit after sink ACK partition=0 offset=3 before cursor update
RETRY acknowledged offset=3 duplicate sink writes=0
cutoffExclusive=15,12 lag=[0, 12]
BLOCKED missing partition=1. Resuming from stored offsets.
cutoffExclusive=15,12 lag=[0, 0]
FAULT task manager killed with SIGKILL at posting 42313
RESTORED checkpoint=22 afterMs=6041 feedNowAt=68869
FAULT job manager and task manager killed at posting 84273
RESUBMITTED from chk-36 afterMs=7076 feedNowAt=115389
CAUGHT UP postings=120027 elapsedMs=25863
schedule-currency-hour   first   +5m   repair   SQL   +180m
delayed-EUR-0           12000 12000    8500  8500    8500
reverse-EUR-0            9500  8500    8500  8500    8500
+5m windows=81 drifted=73 lateCents=16889807 conflictCents=7994 missing=0 unexplained=0 sameAsUninterrupted=true
+180m windows=81 drifted=69 lateCents=1476866 conflictCents=0 missing=0 unexplained=0 sameAsUninterrupted=true
```

**Journal.** [The worker](../src/main/java/reconcile/Worker.java) exits after the fourth write on partition 0 and before the cursor moves. On restart the primary key rejects the repeated offset 3. With partition 1 withheld, all 12 of its records stay outstanding and the run is blocked.

**Stream.** [Live](../src/main/java/reconcile/Live.java) starts a job manager and a task manager as separate processes. A feeder sends 120,027 postings and never waits for the job once the narrated hours are through. The first kill takes the task manager, the second takes both processes, and a new cluster resumes from the newest retained checkpoint. `feedNowAt` shows how many postings had been sent when the job was back.

**Verdict.** The published windows list the offsets they counted. `explain` compares them with the producer's acknowledgements and an independent dump of the topic. No posting may be missing or unexplained, and the report must equal, byte for byte, the one predicted from offsets without any stream. Compose, prepared offline images and kind gave the same totals.

| Command | Wall time | Task manager lost to restored | Cluster lost to resubmitted |
|---|---:|---:|---:|
| `./run demo` | 119.8 s | 6.0 s | 7.1 s |
| `./run offline` | 68.5 s | 6.0 s | 10.5 s |
| `./run kind` | 148.8 s | 6.0 s | 8.6 s |

Wall times include building and waiting for a free slot on the shared VM. As a negative control, the demo was run once with the partition clock filter disabled. It failed with `The faults changed a published total`.

## The €35 example

Three schedules deliver the same purchases in a different order. In `delayed`, a €25 refund arrives at minute 183 and a €10 downward revision at minute 192. The hour ended at minute 60.

| Minute | Event | Five minutes of grace | Three hours of grace |
|---:|---|---:|---:|
| 4 and 5 | Sale A.1, then the same sale at another offset | €120 | €120 |
| 60 | Hour ends, first total published | €120 | €120 |
| 183 | Refund R.1 | €120 | €95 |
| 192 | A.2 lowers the sale to €110 | €120 | €85 |
| Repair | Hour rebuilt from the journal | €85 | €85 |

The repair changes one of nine windows and a second repair changes nothing. Three hours of grace need no repair, for 1,575 extra bucket-minutes of retention over the nine windows.

## One million postings

`./run generate 1000000 720 DIRECTORY` produces 2,160 windows over 30 days with a fixed seed. 90% of postings arrive within two minutes and 0.2% take 3 to 12 hours. About 1% are delivered twice, 3% are revised and 0.1% each contradict themselves or use an unknown schema. These rates are invented and determine the curve.

| Command, 256 MiB heap | 100,000 rows | 1,000,000 rows | 4,000,000 rows |
|---|---:|---:|---:|
| `explain` | 2.7 s, 428 MB | 16.9 s, 352 MB | 63.8 s, 365 MB |
| `compare` | 3.7 s, 395 MB | 17.7 s, 373 MB | |
| `grace` | 2.6 s, 399 MB | 17.1 s, 335 MB | |

Memory is the peak resident size of the whole process and does not grow with the input. At five minutes of grace 2,159 of 2,160 windows need a repair, because nearly every hour has at least one straggler. [grace.csv](grace.csv) holds the full curve and CI regenerates it together with the chart. Summed over all hours, EUR revenue by SQL is €35,433,810.17. The wrong amount is the sum of absolute hourly errors, so opposite errors do not cancel.

State is given in postings that must stay in Flink at the peak, computed from arrival times. Bytes depend on the state backend and were not measured.

An in-process Flink with a 1 GiB heap consumed the same million postings from a local two-partition topic in 12.6 seconds including startup. Its published windows were fully explained. That run read a finished backlog, so it says nothing about sustained live load.

## Tests

23 JUnit tests pass with no skips. Beam's TestStream appears only here, where an exact watermark is needed.

- 300 random schedules with gaps, repeats, contradictions and stragglers: the causes sum to the drift, which the test recomputes separately.
- 4 random schedules on a real Flink runner: the offline model predicts every published window.
- Lost, doubled or altered totals must surface as unexplained.
- 40 random schedules: the reported grace is sufficient and one minute less is not.
- A window of 25,000 postings and a sort with hundreds of runs.

`python3 -B ci/mutations.py` plants 20 defects, one at a time, and requires an assertion in the named test to fail. All 20 are detected. CI runs this too.

## Not shown

Loss of the checkpoint storage or of a host, more than one broker, rescaling, sustained throughput and any hosted service.
