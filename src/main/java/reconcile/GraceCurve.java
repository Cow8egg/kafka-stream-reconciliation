package reconcile;

import java.util.*;

/** Prices every grace period: money still wrong against the postings a stream must keep open. */
final class GraceCurve {
  static final int[] MINUTES = {1, 2, 5, 10, 15, 30, 60, 90, 120, 180, 240, 360, 480, 720, 1440};
  static final String HEADER =
      "grace_minutes,windows,wrong_windows,late_postings,peak_postings_held,peak_windows_open,wrong_cents";

  private final long[] wrong = new long[MINUTES.length];
  private final long[] late = new long[MINUTES.length];
  private final List<TreeMap<String, Long>> cents = new ArrayList<>();
  // Changes in held postings and open windows at each minute of the arrival clock.
  private final TreeMap<Integer, int[]> held = new TreeMap<>();
  private final TreeMap<Integer, int[]> open = new TreeMap<>();
  private long windows;
  private int needed;

  GraceCurve() {
    for (int ignored : MINUTES) cents.add(new TreeMap<>());
  }

  void add(Ledger.Window window) {
    windows++;
    var rows = window.rows();
    int end = (rows.getFirst().event().time() / 60 + 1) * 60;
    String currency = rows.getFirst().event().currency();
    needed = Math.max(needed, Drift.neededGrace(rows));
    int previous = -1;
    long gap = 0;
    for (int i = 0; i < MINUTES.length; i++) {
      int[] counted = Drift.modelled(rows, MINUTES[i]);
      int kept = 0, dropped = 0, first = Integer.MAX_VALUE;
      for (int n = 0; n < counted.length; n++) {
        if (counted[n] == 0) {
          dropped++;
          continue;
        }
        int arrival = rows.get(n).clock();
        kept += counted[n];
        first = Math.min(first, arrival);
        change(held, arrival, i, counted[n]);
      }
      if (kept > 0) {
        change(held, end + MINUTES[i], i, -kept);
        change(open, first, i, 1);
        change(open, end + MINUTES[i], i, -1);
      }
      // Late rows only ever leave the set as grace grows, so an equal count means an equal set.
      if (dropped != previous)
        gap = Settlement.of(Drift.events(rows, counted)).amount() - window.truth().amount();
      previous = dropped;
      late[i] += dropped;
      cents.get(i).merge(currency, Math.abs(gap), Math::addExact);
      if (gap != 0) wrong[i]++;
    }
  }

  private static void change(TreeMap<Integer, int[]> map, int minute, int policy, int delta) {
    map.computeIfAbsent(minute, m -> new int[MINUTES.length])[policy] += delta;
  }

  private static long[] peaks(TreeMap<Integer, int[]> changes) {
    long[] now = new long[MINUTES.length], peak = new long[MINUTES.length];
    for (int[] delta : changes.values())
      for (int i = 0; i < now.length; i++) peak[i] = Math.max(peak[i], now[i] += delta[i]);
    return peak;
  }

  /** Smallest grace at which no window would have needed a repair for lateness. */
  int needed() {
    return needed;
  }

  String csv() {
    long[] postings = peaks(held), buckets = peaks(open);
    var text = new StringBuilder(HEADER).append('\n');
    for (int i = 0; i < MINUTES.length; i++) {
      var money = new StringJoiner("|");
      cents.get(i).forEach((currency, sum) -> money.add(currency + "=" + sum));
      text.append(
              String.join(
                  ",",
                  Integer.toString(MINUTES[i]),
                  Long.toString(windows),
                  Long.toString(wrong[i]),
                  Long.toString(late[i]),
                  Long.toString(postings[i]),
                  Long.toString(buckets[i]),
                  money.toString()))
          .append('\n');
    }
    return text.toString();
  }
}
