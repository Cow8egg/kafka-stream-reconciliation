package reconcile;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/**
 * Joins a producer archive with a consumer export and hands over one complete window at a time.
 *
 * <p>Both files are sorted on disk. Memory holds one sort batch, one SQL batch and the largest
 * single window, whatever the size of the exports.
 */
final class Ledger {
  static final String HEADER =
      "partition,offset,stream,id,revision,event_minute,ingested_minute,schema,currency,cents,order_id,kind";
  private static final String MANIFEST = "partition,start,end_exclusive";
  private static final int MAX_LINE = 256;
  private static final int POSITION = 29;
  static final long SORT_BYTES = 24 << 20;
  private static final int SQL_BATCH = 20_000;

  record Range(long start, long end) {}

  /**
   * One acknowledged offset.
   *
   * @param copies how often the consumer export holds it. Zero means the consumer never got it.
   * @param clock highest ingestion minute on this partition up to and including this offset. A
   *     stream that reads the partition in order has this watermark when it meets the posting.
   */
  record Delivery(int partition, long offset, int copies, int clock, Event event, String row) {
    /** Minutes after the end of the hour. Negative while the hour was still open. */
    int lateness() {
      return clock - event.deadline(0);
    }

    boolean missed(int grace) {
      return lateness() >= grace;
    }

    String position() {
      return partition + "@" + offset;
    }
  }

  /** Every posting of one reporting window with the SQL answer for the same window. */
  record Window(String key, List<Delivery> rows, Settlement truth) {}

  @FunctionalInterface
  interface Visitor {
    void window(Window window) throws Exception;
  }

  private final TreeMap<Integer, Range> cut;
  private final Visitor visitor;
  private final List<String> keys = new ArrayList<>();
  private final List<List<Delivery>> pending = new ArrayList<>();
  private final List<String> batch = new ArrayList<>();
  private long offsets;
  private long checksum;

  private Ledger(TreeMap<Integer, Range> cut, Visitor visitor) {
    this.cut = cut;
    this.visitor = visitor;
  }

  static TreeMap<Integer, Range> manifest(Path path) throws IOException {
    var cut = new TreeMap<Integer, Range>();
    long count = 0;
    try (var in = new Lines(path, MANIFEST, 64)) {
      for (String row = in.next(); row != null; row = in.next()) {
        String[] f = row.split(",", -1);
        if (f.length != 3) throw new IllegalArgumentException("Invalid partition manifest");
        int p = Integer.parseInt(f[0]);
        long start = Long.parseLong(f[1]), end = Long.parseLong(f[2]);
        if (p < 0 || start < 0 || end < start || cut.put(p, new Range(start, end)) != null)
          throw new IllegalArgumentException("Invalid or repeated partition range");
        count = Math.addExact(count, end - start);
      }
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException("Partition ranges exceed the offset space");
    }
    if (count == 0) throw new IllegalArgumentException("Select at least one offset");
    return cut;
  }

  static String describe(SortedMap<Integer, Range> cut) {
    var text = new StringJoiner("|");
    cut.forEach((partition, r) -> text.add(partition + "@" + r.start + "-" + r.end));
    return text.toString();
  }

  /**
   * Visits the windows in key order. A strict scan rejects any offset the consumer lacks or
   * repeats. Otherwise the gap is passed on for diagnosis. Producer gaps, foreign offsets and
   * changed payloads are always rejected.
   *
   * @return number of offsets verified
   */
  static long scan(
      SortedMap<Integer, Range> cut,
      Path producer,
      Path consumer,
      boolean strict,
      Path tmp,
      Visitor visitor)
      throws Exception {
    if (Files.isSameFile(producer, consumer))
      throw new IllegalArgumentException("Specify independent producer and consumer exports");
    var ledger = new Ledger(new TreeMap<>(cut), visitor);
    try (var windows = new Spill(tmp, SORT_BYTES)) {
      ledger.join(producer, consumer, strict, tmp, windows);
      ledger.group(windows);
    }
    return ledger.offsets;
  }

  private static String pad(long value, int width) {
    String digits = Long.toString(value);
    return "0".repeat(width - digits.length()) + digits;
  }

  private static String position(int partition, long offset) {
    return pad(partition, 10) + pad(offset, 19);
  }

  private void load(Path file, Spill sorted) throws IOException {
    try (var in = new Lines(file, HEADER, MAX_LINE)) {
      for (String line = in.next(); line != null; line = in.next()) {
        String[] fields = line.split(",", 3);
        if (fields.length != 3) throw new IllegalArgumentException("Missing CSV fields");
        int p = Integer.parseInt(fields[0]);
        long offset = Long.parseLong(fields[1]);
        var range = cut.get(p);
        if (range == null || offset < range.start || offset >= range.end)
          throw new IllegalArgumentException("Offset outside manifest");
        // Reject anything outside the restricted alphabet before it reaches an ASCII run file.
        Event.parse(fields[2]);
        sorted.add(position(p, offset) + fields[2]);
      }
    }
  }

  private void join(Path producer, Path consumer, boolean strict, Path tmp, Spill windows)
      throws IOException {
    try (var source = new Spill(tmp, SORT_BYTES);
        var observed = new Spill(tmp, SORT_BYTES);
        var routes = new Spill(tmp, SORT_BYTES)) {
      load(producer, source);
      load(consumer, observed);
      try (var left = source.sorted();
          var right = observed.sorted()) {
        String p = left.next(), c = right.next();
        for (var part : cut.entrySet()) {
          int clock = 0;
          for (long n = part.getValue().start; n < part.getValue().end; n++) {
            String position = position(part.getKey(), n);
            if (p == null || !p.startsWith(position)) throw incomplete("producer", part, n);
            String line = p;
            p = left.next();
            if (p != null && p.startsWith(position))
              throw new IllegalArgumentException("Repeated physical offset");
            int copies = 0;
            for (; c != null && c.startsWith(position); c = right.next()) {
              if (!c.equals(line))
                throw new IllegalArgumentException("Payload mismatch at an acknowledged offset");
              copies++;
            }
            if (strict && copies == 0) throw incomplete("consumer", part, n);
            if (strict && copies > 1)
              throw new IllegalArgumentException("Repeated physical offset");
            String row = line.substring(POSITION);
            Event e = Event.parse(row);
            int seen = Math.max(clock, e.arrival());
            if (copies > 0) clock = seen;
            if (e.schema() == 1) routes.add(e.schedule() + "/" + e.id() + "\t" + e.key());
            windows.add(e.key() + "\t" + position + "\t" + copies + "\t" + seen + "\t" + row);
            offsets++;
            checksum += line.hashCode();
          }
        }
      }
      verifyRoutes(routes);
    }
  }

  private static IllegalArgumentException incomplete(
      String role, Map.Entry<Integer, Range> part, long offset) {
    return new IllegalArgumentException(
        "Incomplete " + role + " partition=" + part.getKey() + " first missing offset=" + offset);
  }

  private static void verifyRoutes(Spill routes) throws IOException {
    try (var sorted = routes.sorted()) {
      String last = "";
      for (String route = sorted.next(); route != null; route = sorted.next()) {
        int tab = route.indexOf('\t');
        if (last.startsWith(route.substring(0, tab + 1)) && !last.equals(route))
          throw new IllegalArgumentException("Event moved across currencies or hours");
        last = route;
      }
    }
  }

  private void group(Spill windows) throws Exception {
    try (var sorted = windows.sorted()) {
      String key = null;
      List<Delivery> rows = null;
      for (String line = sorted.next(); line != null; line = sorted.next()) {
        String[] f = line.split("\t", -1);
        if (!f[0].equals(key)) {
          if (batch.size() >= SQL_BATCH) flush();
          key = f[0];
          rows = new ArrayList<>();
          keys.add(key);
          pending.add(rows);
        }
        rows.add(
            new Delivery(
                Integer.parseInt(f[1], 0, 10, 10),
                Long.parseLong(f[1], 10, POSITION, 10),
                Integer.parseInt(f[2]),
                Integer.parseInt(f[3]),
                Event.parse(f[4]),
                f[4]));
        batch.add(f[4]);
        offsets--;
        checksum -= (f[1] + f[4]).hashCode();
      }
      flush();
    }
    if (offsets != 0 || checksum != 0)
      throw new IllegalStateException("Sorting lost or altered postings");
    for (var r : cut.values()) offsets += r.end - r.start;
  }

  // The producer rows of whole windows, never part of one, go to the independent SQL.
  private void flush() throws Exception {
    var truth = Reference.query(batch);
    if (!truth.keySet().equals(new TreeSet<>(keys)))
      throw new IllegalStateException("SQL and sort disagree about the windows");
    for (int i = 0; i < keys.size(); i++) {
      visitor.window(new Window(keys.get(i), pending.get(i), truth.get(keys.get(i))));
      pending.set(i, List.of());
    }
    keys.clear();
    pending.clear();
    batch.clear();
  }
}
