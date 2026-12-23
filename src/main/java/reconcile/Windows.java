package reconcile;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.transforms.windowing.*;
import org.apache.beam.sdk.values.*;
import org.joda.time.Duration;

/** Hourly event-time windows over {@code partition@offset@clock,posting} lines. */
final class Windows {
  private Windows() {}

  static PCollection<String> summarize(PCollection<String> input, int grace) {
    return input
        .apply("in-time-" + grace, Filter.by((String line) -> inTime(line, grace)))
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
            WithKeys.of((String line) -> posting(line).key())
                .withKeyType(TypeDescriptors.strings()))
        .apply("collect-" + grace, GroupByKey.create())
        .apply("resolve-" + grace, ParDo.of(new Reduce()));
  }

  /**
   * Whether the partition had not yet passed the deadline when it reached this posting. The
   * watermark trails every partition clock, so Flink never drops a posting that passes here.
   */
  static boolean inTime(String line, int grace) {
    long clock = Long.parseLong(line.substring(line.lastIndexOf('@') + 1, line.indexOf(',')));
    return clock < posting(line).deadline(grace);
  }

  static Event posting(String line) {
    return Event.parse(line.substring(line.indexOf(',') + 1));
  }

  private static final class Reduce extends DoFn<KV<String, Iterable<String>>, String> {
    @ProcessElement
    public void process(ProcessContext ctx) {
      var pair = ctx.element();
      List<Event> events = new ArrayList<>();
      List<long[]> positions = new ArrayList<>();
      long running = 0;
      for (String line : pair.getValue()) {
        Event e = posting(line);
        events.add(e);
        running = Math.addExact(running, e.cents());
        String[] position = line.split("@", 3);
        positions.add(new long[] {Long.parseLong(position[0]), Long.parseLong(position[1])});
      }
      // Flink may send an empty cleanup pane after the last materialized pane.
      if (events.isEmpty()) return;
      ctx.output(
          pair.getKey()
              + ","
              + ctx.pane().getIndex()
              + ","
              + Settlement.of(events).amount()
              + ","
              + running
              + ","
              + ranges(positions));
    }
  }

  /** Half-open ranges of the counted offsets. An offset counted twice appears twice. */
  static String ranges(List<long[]> positions) {
    positions.sort(Comparator.<long[]>comparingLong(p -> p[0]).thenComparingLong(p -> p[1]));
    var text = new StringBuilder();
    long partition = -1, end = -1;
    for (long[] p : positions) {
      if (p[0] != partition || p[1] != end) {
        if (partition >= 0) text.append(end).append('|');
        text.append(p[0]).append('@').append(p[1]).append('-');
      }
      partition = p[0];
      end = p[1] + 1;
    }
    return text.append(end).toString();
  }

  /**
   * Publishes the first and the newest pane of each window. Stable input holds a pane back until
   * the checkpoint that produced it has completed, so a restart can repeat a write but can never
   * leave behind a pane that the restored state does not know.
   */
  static final class Publish extends DoFn<String, Void> {
    private final String base;

    Publish(String path) {
      base = path;
    }

    @ProcessElement
    @RequiresStableInput
    public void save(@Element String line) throws IOException {
      String[] f = line.split(",", 3);
      if (f[1].equals("0")) write(f[0] + ".first", line);
      Path newest = Path.of(base, f[0] + ".last");
      if (Files.exists(newest)
          && Long.parseLong(Files.readString(newest).split(",", 3)[1]) > Long.parseLong(f[1]))
        return;
      write(f[0] + ".last", line);
    }

    private void write(String name, String line) throws IOException {
      Path dir = Path.of(base), staged = Files.createTempFile(dir, "stage", ".part");
      Files.writeString(staged, line + "," + System.currentTimeMillis());
      Files.move(
          staged,
          dir.resolve(name),
          StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
    }
  }

  static Path directory(Path output, int grace) {
    return output.resolve("grace-" + grace);
  }

  static Instant publishedAt(Path output, int grace, String bucket) throws IOException {
    String pane = Files.readString(directory(output, grace).resolve(bucket + ".first"));
    return Instant.ofEpochMilli(Long.parseLong(pane.substring(pane.lastIndexOf(',') + 1)));
  }

  /** Settled totals of the first or the newest published panes. */
  static Map<String, Long> read(Path output, int grace, boolean first) throws IOException {
    Map<String, Long> data = new TreeMap<>();
    try (var files =
        Files.newDirectoryStream(directory(output, grace), first ? "*.first" : "*.last")) {
      for (Path file : files) {
        String[] f = Files.readString(file).split(",", 4);
        data.put(f[0], Long.parseLong(f[2]));
      }
    }
    return data;
  }

  /** Writes the newest panes as the published-windows file that the explain command accepts. */
  static void collect(Path output, int grace, Path csv) throws IOException {
    try (var out =
            Files.newBufferedWriter(csv, StandardCharsets.US_ASCII, StandardOpenOption.CREATE_NEW);
        var files = Files.newDirectoryStream(directory(output, grace), "*.last")) {
      out.append(Published.HEADER).append('\n');
      for (Path file : files) {
        String[] f = Files.readString(file).split(",", -1);
        out.append(String.join(",", f[0], f[2], f[3], f[4])).append('\n');
      }
    }
  }
}
