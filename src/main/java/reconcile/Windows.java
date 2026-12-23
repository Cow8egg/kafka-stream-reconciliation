package reconcile;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.transforms.windowing.*;
import org.apache.beam.sdk.values.*;
import org.joda.time.Duration;
import org.joda.time.Instant;

final class Windows {
  static TestStream<String> replay(List<String> rows) {
    var stream = TestStream.create(StringUtf8Coder.of());
    int last = -1;
    for (String line :
        rows.stream().sorted(Comparator.comparingInt(s -> Event.parse(s).arrival())).toList()) {
      Event e = Event.parse(line);
      if (e.arrival() > last) {
        stream = stream.advanceWatermarkTo(new Instant(e.arrival() * 60000L));
        last = e.arrival();
      }
      stream = stream.addElements(TimestampedValue.of(line, new Instant(e.time() * 60000L)));
    }
    return stream.advanceWatermarkToInfinity();
  }

  static PCollection<String> summarize(PCollection<String> input, int grace) {
    return input
        .apply(
            "hour-" + grace,
            Window.<String>into(FixedWindows.of(Duration.standardHours(1)))
                .withAllowedLateness(Duration.standardMinutes(grace))
                .triggering(
                    AfterWatermark.pastEndOfWindow()
                        .withLateFirings(AfterPane.elementCountAtLeast(1)))
                .accumulatingFiredPanes())
        .apply(
            "bucket-" + grace,
            WithKeys.of((String row) -> Event.parse(row).key())
                .withKeyType(TypeDescriptors.strings()))
        .apply("collect-" + grace, GroupByKey.create())
        .apply("resolve-" + grace, ParDo.of(new Reduce()));
  }

  private static final class Reduce extends DoFn<KV<String, Iterable<String>>, String> {
    @ProcessElement
    public void process(ProcessContext ctx) {
      var pair = ctx.element();
      // Flink may send an empty cleanup pane after the last materialized pane.
      if (!pair.getValue().iterator().hasNext()) return;
      ctx.output(
          pair.getKey()
              + ","
              + ctx.pane().getIndex()
              + ","
              + Settlement.resolve(pair.getValue()).csv());
    }
  }

  private static final class Snapshot extends DoFn<String, Void> {
    private final String base;

    Snapshot(String path) {
      base = path;
    }

    @ProcessElement
    public void save(@Element String line) throws IOException {
      String[] fields = line.split(",", 3);
      var dest = Path.of(base, fields[0] + "." + fields[1]);
      var tmp = Files.createTempFile(Path.of(base), "stage", ".tmp");
      Files.writeString(tmp, line + "," + System.nanoTime());
      Files.move(tmp, dest, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
  }

  static void run(List<String> rows, Path dir, int... policies) throws Exception {
    var options =
        PipelineOptionsFactory.fromArgs(
                "--runner=FlinkRunner",
                "--flinkMaster=[local]",
                "--parallelism=1",
                "--streaming=true",
                "--maxBundleSize=1")
            .create();
    var pipeline = Pipeline.create(options);
    var input = pipeline.apply(replay(rows));
    for (int grace : policies) {
      Path output = Files.createDirectory(dir.resolve("grace-" + grace));
      summarize(input, grace).apply("persist-" + grace, ParDo.of(new Snapshot(output.toString())));
    }
    var state = pipeline.run().waitUntilFinish(Duration.standardSeconds(90));
    if (state != org.apache.beam.sdk.PipelineResult.State.DONE)
      throw new IllegalStateException("Flink replay failed to finish");
  }

  // Only for the in-process Flink mini cluster. Monotonic clocks do not span hosts.
  static long firstPane(Path dir, int grace) throws IOException {
    try (var files = Files.list(dir.resolve("grace-" + grace))) {
      long first = Long.MAX_VALUE;
      for (Path file : files.toList())
        first = Math.min(first, Long.parseLong(Files.readString(file).split(",", -1)[5]));
      if (first == Long.MAX_VALUE) throw new IllegalStateException("Missing first pane");
      return first;
    }
  }

  static Map<String, Settlement> read(Path dir, int grace, boolean earliest) throws IOException {
    Map<String, Settlement> data = new TreeMap<>();
    Map<String, Long> indices = new HashMap<>();
    try (var files = Files.list(dir.resolve("grace-" + grace))) {
      for (Path file : files.toList()) {
        String[] parts = Files.readString(file).split(",", -1);
        String key = parts[0];
        long idx = Long.parseLong(parts[1]);
        if (indices.containsKey(key)
            && (earliest ? idx >= indices.get(key) : idx <= indices.get(key))) continue;
        indices.put(key, idx);
        data.put(key, new Settlement(Long.parseLong(parts[2]), parts[3], parts[4]));
      }
    }
    return data;
  }
}
