package reconcile;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Runs the unbounded job on a real Flink cluster while postings keep arriving, kills it twice and
 * checks that every posting ends up counted once or explained.
 */
final class Live {
  static final String TOPIC = "live-postings";
  static final int SHORT = 5, LONG = 180;
  private static final int CHECKPOINT_MILLIS = 500;

  private final Path dir;
  private final List<String> rows;
  private final Path output;
  private final Path client;
  private final long[] acknowledged = {0, 0};
  private volatile Exception failure;

  Live(Path parent, int count, int hours) throws IOException {
    dir = Files.createDirectory(parent.resolve("live"));
    output = Files.createDirectory(dir.resolve("published"));
    client = dir.resolve("client.properties");
    var data = new ArrayList<>(Fixtures.rows());
    data.addAll(Feed.postings(count, hours, 407));
    rows = Feed.byArrival(data);
  }

  Path output() {
    return output;
  }

  private void awaitFirst(String bucket) throws Exception {
    Path pane = Windows.directory(output, SHORT).resolve(bucket + ".first");
    Cluster.await("first pane of " + bucket, () -> Files.exists(pane));
  }

  private void send(KafkaProducer<String, String> writer, Writer archive, int p, String row) {
    writer.send(
        new ProducerRecord<>(TOPIC, p, Event.parse(row).id(), row),
        (meta, error) -> {
          try {
            if (error != null) throw error;
            if (archive == null) return;
            archive.append(p + "," + meta.offset() + "," + row + "\n");
            acknowledged[p]++;
          } catch (Exception e) {
            failure = e;
          }
        });
  }

  private int sendUntil(
      KafkaProducer<String, String> writer, Writer archive, int from, int minute) {
    int i = from;
    for (; i < rows.size() && Event.parse(rows.get(i)).arrival() <= minute; i++)
      send(writer, archive, Feed.partition(rows.get(i)), rows.get(i));
    writer.flush();
    return i;
  }

  /** Sends the rest at an even pace, whatever happens to the job in the meantime. */
  private Thread pour(
      KafkaProducer<String, String> writer, Writer archive, int from, int[] sent, Duration span) {
    return Thread.ofPlatform()
        .start(
            () -> {
              long start = System.nanoTime();
              int left = rows.size() - from;
              for (int i = from; i < rows.size() && failure == null; ) {
                long due = from + left * (System.nanoTime() - start) / span.toNanos();
                for (; i < Math.min(due + 1, rows.size()); i++)
                  send(writer, archive, Feed.partition(rows.get(i)), rows.get(i));
                sent[0] = i;
                try {
                  Thread.sleep(10);
                } catch (InterruptedException e) {
                  failure = e;
                }
              }
              writer.flush();
            });
  }

  private void awaitSent(int[] sent, double share) throws Exception {
    Cluster.await(
        "feed progress",
        () -> {
          if (failure != null) throw failure;
          return sent[0] >= rows.size() * share;
        });
  }

  /** Runs the faults and leaves the exports and published windows in the working directory. */
  void run() throws Exception {
    var props = Broker.local();
    Broker.create(props, TOPIC);
    var text = new StringBuilder();
    props.forEach((k, v) -> text.append(k).append('=').append(v).append('\n'));
    Files.writeString(client, text);
    props.put("acks", "all");
    props.put("enable.idempotence", true);
    props.put("linger.ms", 5);
    String policies = SHORT + "," + LONG;
    try (var cluster = new Cluster(dir, CHECKPOINT_MILLIS);
        var writer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer());
        var archive =
            Files.newBufferedWriter(dir.resolve("producer.csv"), StandardCharsets.US_ASCII)) {
      archive.append(Ledger.HEADER).append('\n');
      cluster.startJobManager();
      cluster.startTaskManager();
      String job = cluster.submit(client, TOPIC, output, policies, null);
      // The first estimate must be published before anything that arrives later is sent.
      int next = sendUntil(writer, archive, 0, 60);
      awaitFirst("reverse-EUR-0");
      next = sendUntil(writer, archive, next, 179);
      awaitFirst("delayed-EUR-1");
      int[] sent = {next};
      long started = System.nanoTime();
      var feeder = pour(writer, archive, next, sent, Duration.ofSeconds(24));

      awaitSent(sent, 0.35);
      long before = cluster.completed(job);
      cluster.killTaskManager();
      System.out.println("FAULT task manager killed with SIGKILL at posting " + sent[0]);
      long fault = System.nanoTime();
      cluster.startTaskManager();
      String first = job;
      Cluster.await(
          "task manager recovery",
          () -> cluster.restored(first) >= before && cluster.running(first));
      System.out.println(
          "RESTORED checkpoint="
              + cluster.restored(job)
              + " afterMs="
              + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - fault)
              + " feedNowAt="
              + sent[0]);

      long resumed = cluster.completed(job);
      awaitSent(sent, 0.7);
      Cluster.await("checkpoint after recovery", () -> cluster.completed(first) > resumed);
      cluster.killAll();
      System.out.println("FAULT job manager and task manager killed at posting " + sent[0]);
      fault = System.nanoTime();
      Path checkpoint = cluster.retained(job);
      cluster.startJobManager();
      cluster.startTaskManager();
      job = cluster.submit(client, TOPIC, output, policies, checkpoint);
      if (cluster.restored(job) < 0) throw new IllegalStateException("Checkpoint was ignored");
      System.out.println(
          "RESUBMITTED from "
              + checkpoint.getFileName()
              + " afterMs="
              + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - fault)
              + " feedNowAt="
              + sent[0]);
      feeder.join();
      if (failure != null) throw failure;

      // Later traffic closes the last hours. It lies after the cutoff of this comparison.
      int last = Event.parse(rows.getLast()).arrival();
      for (int minute : new int[] {last + 1500, last + 1620, last + 1740})
        for (int p = 0; p < 2; p++)
          send(
              writer,
              null,
              p,
              "clock,c" + minute + p + ",1," + minute + "," + minute + ",1,EUR,0,c,sale");
      writer.flush();
      awaitFirst("clock-EUR-" + (last + 1620) / 60);
      String finalJob = job;
      long now = cluster.completed(job);
      Cluster.await("final checkpoints", () -> cluster.completed(finalJob) >= now + 2);
      System.out.printf(
          "CAUGHT UP postings=%d elapsedMs=%d%n",
          rows.size(), TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
    }
    var cut = new TreeMap<Integer, Ledger.Range>();
    for (int p = 0; p < 2; p++) cut.put(p, new Ledger.Range(0, acknowledged[p]));
    Export.manifest(cut, dir.resolve("cutoff.csv"));
    Export.consumer(Broker.local(), TOPIC, cut, dir.resolve("consumer.csv"));
    for (int grace : new int[] {SHORT, LONG})
      Windows.collect(output, grace, dir.resolve("windows-" + grace + ".csv"));
  }

  private Compare.Outcome report(int grace, Path published, Path file) throws Exception {
    try (var out = Files.newBufferedWriter(file, StandardCharsets.US_ASCII)) {
      return Compare.explain(
          dir.resolve("cutoff.csv"),
          dir.resolve("producer.csv"),
          dir.resolve("consumer.csv"),
          grace,
          published,
          dir,
          out);
    }
  }

  /** Shows the windows that make the run fail. */
  private static void dump(Path report) throws IOException {
    try (var in = Files.lines(report)) {
      in.filter(line -> line.contains("unexplained=") || line.contains("missing="))
          .limit(10)
          .forEach(System.out::println);
    }
  }

  /**
   * Attributes the published windows of one policy. The report must be complete and must equal the
   * one predicted from the offsets alone, as if the job had never been interrupted.
   */
  void explain(int grace) throws Exception {
    Path report = dir.resolve("explained-" + grace + ".csv");
    Path predicted = dir.resolve("predicted-" + grace + ".csv");
    var result = report(grace, dir.resolve("windows-" + grace + ".csv"), report);
    report(grace, null, predicted);
    if (!result.complete()) dump(report);
    if (!result.complete() || result.open() != 0 || result.offsets() != rows.size())
      throw new IllegalStateException("The stream lost or doubled postings: " + result);
    if (Files.mismatch(report, predicted) != -1)
      throw new IllegalStateException("The faults changed a published total");
    long[] cents = new long[Drift.Cause.values().length];
    try (var in = new Lines(report, Compare.EXPLANATION, 1 << 16)) {
      for (String line = in.next(); line != null; line = in.next()) {
        String[] f = line.split(",", -1);
        if (f[1].equals("settled"))
          for (int i = 0; i < cents.length; i++) cents[i] += Math.abs(Long.parseLong(f[5 + i]));
        if (f[0].equals("delayed-EUR-0")) System.out.println(line);
      }
    }
    System.out.printf(
        "+%dm windows=%d drifted=%d lateCents=%d conflictCents=%d missing=%d unexplained=%d"
            + " sameAsUninterrupted=true%n",
        grace,
        result.windows(),
        result.drifted(),
        cents[Drift.Cause.LATE.ordinal()],
        cents[Drift.Cause.CONFLICT.ordinal()],
        result.missing(),
        result.unexplained());
  }
}
