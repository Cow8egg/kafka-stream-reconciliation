package reconcile;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/**
 * Read-only reconciliation of bounded producer and consumer exports at explicit partition cutoffs.
 */
public final class Compare {
  private Compare() {}

  static final String HEADER =
      "partition,offset,stream,id,revision,event_minute,ingested_minute,schema,currency,cents,order_id,kind";

  private record Position(int partition, long offset) {}

  private record Range(long start, long end) {}

  private static List<String> lines(Path path, String header) throws IOException {
    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
      throw new IllegalArgumentException("Expected a regular CSV file");
    byte[] data;
    try (var input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
      data = input.readNBytes(131073);
    }
    if (data.length > 131072) throw new IllegalArgumentException("Input exceeds 128 KiB");
    var rows = new String(data, java.nio.charset.StandardCharsets.UTF_8).lines().toList();
    if (rows.isEmpty() || !rows.getFirst().equals(header) || rows.size() > 501)
      throw new IllegalArgumentException("Expected exact CSV header and at most 500 records");
    return rows.subList(1, rows.size());
  }

  private static Map<Integer, Range> ranges(Path path) throws IOException {
    var cut = new TreeMap<Integer, Range>();
    long count = 0;
    for (String row : lines(path, "partition,start,end_exclusive")) {
      String[] f = row.split(",", -1);
      if (f.length != 3) throw new IllegalArgumentException("Invalid partition manifest");
      int p = Integer.parseInt(f[0]);
      long start = Long.parseLong(f[1]), end = Long.parseLong(f[2]);
      if (p < 0
          || start < 0
          || end < start
          || end - start > 500
          || cut.put(p, new Range(start, end)) != null)
        throw new IllegalArgumentException("Invalid or repeated partition range");
      count += end - start;
    }
    if (count == 0 || count > 500)
      throw new IllegalArgumentException("Select between one and 500 offsets");
    return cut;
  }

  private static Map<Position, String> read(Path file, Map<Integer, Range> cut, String role)
      throws IOException {
    Map<Position, String> rows = new LinkedHashMap<>();
    Map<String, String> routing = new HashMap<>();
    for (String line : lines(file, HEADER)) {
      String[] fields = line.split(",", 3);
      if (fields.length != 3) throw new IllegalArgumentException("Missing CSV fields");
      int p = Integer.parseInt(fields[0]);
      long offset = Long.parseLong(fields[1]);
      var range = cut.get(p);
      if (range == null || offset < range.start || offset >= range.end)
        throw new IllegalArgumentException("Offset outside manifest");
      Event e = Event.parse(fields[2]);
      if (e.schema() == 1) {
        String original = routing.putIfAbsent(e.schedule() + "/" + e.id(), e.key());
        if (original != null && !original.equals(e.key()))
          throw new IllegalArgumentException("Event moved across currencies or hours");
      }
      if (rows.put(new Position(p, offset), fields[2]) != null)
        throw new IllegalArgumentException("Repeated physical offset");
    }
    for (var entry : cut.entrySet()) {
      for (long n = entry.getValue().start; n < entry.getValue().end; n++) {
        if (!rows.containsKey(new Position(entry.getKey(), n)))
          throw new IllegalArgumentException(
              "Incomplete " + role + " partition=" + entry.getKey() + " first missing offset=" + n);
      }
    }
    return rows;
  }

  static String compare(Path manifest, Path producer, Path consumer, int grace, Path tmp)
      throws Exception {
    if (grace < 1 || grace > 1440)
      throw new IllegalArgumentException("Grace must be 1 to 1440 minutes");
    if (Files.isSameFile(producer, consumer))
      throw new IllegalArgumentException("Specify independent producer and consumer exports");
    var cut = ranges(manifest);
    var source = read(producer, cut, "producer");
    var observed = read(consumer, cut, "consumer");
    if (!source.equals(observed))
      throw new IllegalArgumentException("Payload mismatch at an acknowledged offset");
    var rows = List.copyOf(observed.values());
    var reference = Reference.query(List.copyOf(source.values()));
    Windows.run(rows, tmp, grace);
    var first = Windows.read(tmp, grace, true);
    var accepted = Windows.read(tmp, grace, false);
    var dirty = Repair.differences(accepted, reference);
    var corrected = Repair.replace(accepted, rows, dirty);
    if (!corrected.equals(reference) || !corrected.equals(Repair.replace(corrected, rows, dirty)))
      throw new IllegalStateException("Unresolved discrepancies");
    var cutoff = new StringJoiner("|");
    cut.forEach((partition, r) -> cutoff.add(partition + "@" + r.start + "-" + r.end));
    var csv =
        new StringBuilder(
            "bucket,first_cents,grace_cents,corrected_cents,sql_cents,repair,missed,unsupported,conflicts,grace_minutes,partition_ranges\n");
    for (String key : reference.keySet()) {
      var events = rows.stream().map(Event::parse).filter(e -> e.key().equals(key)).toList();
      Settlement finalValue = corrected.get(key);
      csv.append(
              String.join(
                  ",",
                  key,
                  amount(first.get(key)),
                  amount(accepted.get(key)),
                  amount(finalValue),
                  amount(reference.get(key)),
                  Boolean.toString(dirty.contains(key)),
                  Long.toString(events.stream().filter(e -> e.missed(grace)).count()),
                  Long.toString(events.stream().filter(e -> e.schema() != 1).count()),
                  Integer.toString(
                      finalValue.conflicts().isEmpty()
                          ? 0
                          : finalValue.conflicts().split("[|]").length),
                  Integer.toString(grace),
                  cutoff.toString()))
          .append('\n');
    }
    System.err.println(
        "Explicit cutoff "
            + cut
            + " graceMinutes="
            + grace
            + " verifiedOffsets="
            + rows.size()
            + " changedWindows="
            + dirty.size());
    return csv.toString();
  }

  private static String amount(Settlement s) {
    return s == null ? "" : Long.toString(s.amount());
  }

  /**
   * Prints CSV only after all offsets and histories agree. Fails closed on invalid or incomplete
   * inputs.
   *
   * @param args manifest, producer and consumer files followed by the grace interval in minutes
   */
  public static void main(String[] args) {
    int status = 0;
    try {
      if (args.length != 4)
        throw new IllegalArgumentException("Expected cutoffs, producer, consumer and grace");
      Path tmp = Files.createTempDirectory("compare-");
      String result;
      try {
        result =
            compare(
                Path.of(args[0]),
                Path.of(args[1]),
                Path.of(args[2]),
                Integer.parseInt(args[3]),
                tmp);
      } finally {
        try (var files = Files.walk(tmp)) {
          for (Path p : files.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
        }
      }
      System.out.print(result);
      if (System.out.checkError()) throw new IOException("Report write failed");
    } catch (NumberFormatException e) {
      System.err.println("Invalid integer field or grace interval");
      status = 2;
    } catch (IllegalArgumentException e) {
      System.err.println(e.getMessage());
      status = 2;
    } catch (Exception e) {
      System.err.println(
          "Comparison failed. Check input access, temporary space and Flink startup.");
      status = 1;
    }
    if (status != 0) System.exit(status);
  }
}
