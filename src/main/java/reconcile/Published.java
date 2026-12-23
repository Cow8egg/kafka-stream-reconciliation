package reconcile;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** Reads what a stream published, in key order, next to the ledger windows it is compared with. */
final class Published implements AutoCloseable {
  static final String HEADER = "bucket,settled_cents,running_cents,offsets";
  private static final int MAX_LINE = 1 << 24;

  private final Spill sorted;
  private final Spill.Cursor cursor;
  private final SortedMap<Integer, Ledger.Range> cut;
  private String line;
  private int newest = -1;

  /**
   * One published window.
   *
   * @param counted how often each ledger row was counted, in row order
   */
  record Entry(long settled, long running, int[] counted) {}

  Published(Path file, SortedMap<Integer, Ledger.Range> cut, Path tmp) throws IOException {
    this.cut = cut;
    sorted = new Spill(tmp, Ledger.SORT_BYTES);
    try (var in = new Lines(file, HEADER, MAX_LINE)) {
      for (String row = in.next(); row != null; row = in.next()) {
        if (!row.matches(
            "[A-Za-z][A-Za-z0-9_]{0,31}-[A-Z]{3}-[0-9]{1,8},-?[0-9]{1,18},-?[0-9]{1,18},[0-9@|-]+"))
          throw new IllegalArgumentException("Invalid published window");
        String bucket = row.substring(0, row.indexOf(','));
        newest = Math.max(newest, hour(bucket));
        // A tab sorts before every key character, which keeps this order equal to the ledger order.
        sorted.add(row.replaceFirst(",", "\t"));
      }
    } catch (IOException | IllegalArgumentException e) {
      sorted.close();
      throw e;
    }
    cursor = sorted.sorted();
    line = cursor.next();
  }

  static int hour(String bucket) {
    return Integer.parseInt(bucket.substring(bucket.lastIndexOf('-') + 1));
  }

  /** Whether the stream has not reached the end of this hour yet, so nothing is due. */
  boolean open(String bucket) {
    return hour(bucket) > newest;
  }

  /** The published values for this window. Nothing counted and zero cents if it never fired. */
  Entry take(String key, List<Ledger.Delivery> rows) throws IOException {
    skipBefore(key);
    if (line == null || !line.startsWith(key + "\t")) return new Entry(0, 0, new int[rows.size()]);
    String[] f = line.substring(key.length() + 1).split(",", -1);
    line = cursor.next();
    if (line != null && line.startsWith(key + "\t"))
      throw new IllegalArgumentException("Window published twice: " + key);
    Map<Integer, TreeMap<Long, Integer>> index = new HashMap<>();
    for (int i = 0; i < rows.size(); i++)
      index
          .computeIfAbsent(rows.get(i).partition(), p -> new TreeMap<>())
          .put(rows.get(i).offset(), i);
    int[] counted = new int[rows.size()];
    for (String text : f[2].split("[|]")) {
      long[] r = range(text);
      var hits = index.getOrDefault((int) r[0], new TreeMap<>()).subMap(r[1], r[2]);
      if (hits.size() != r[2] - r[1])
        throw new IllegalArgumentException(
            "Window " + key + " counted offsets that the manifest assigns elsewhere: " + text);
      for (int i : hits.values()) counted[i]++;
    }
    return new Entry(Long.parseLong(f[0]), Long.parseLong(f[1]), counted);
  }

  /** Windows built only from offsets after the cutoff are not part of this comparison. */
  private void skipBefore(String key) throws IOException {
    for (; line != null; line = cursor.next()) {
      String bucket = line.substring(0, line.indexOf('\t'));
      if (key != null && bucket.compareTo(key) >= 0) return;
      for (String text : line.substring(line.lastIndexOf(',') + 1).split("[|]")) {
        long[] r = range(text);
        var known = cut.get((int) r[0]);
        if (known != null && r[1] < known.end() && r[2] > known.start())
          throw new IllegalArgumentException(
              "Published window is absent from the ledger: " + bucket);
      }
    }
  }

  void finish() throws IOException {
    skipBefore(null);
  }

  private static long[] range(String text) {
    String[] f = text.split("[@-]", -1);
    if (f.length != 3) throw new IllegalArgumentException("Invalid offset range");
    long[] r = {Integer.parseInt(f[0]), Long.parseLong(f[1]), Long.parseLong(f[2])};
    if (r[2] <= r[1]) throw new IllegalArgumentException("Invalid offset range");
    return r;
  }

  @Override
  public void close() throws IOException {
    cursor.close();
    sorted.close();
  }
}
