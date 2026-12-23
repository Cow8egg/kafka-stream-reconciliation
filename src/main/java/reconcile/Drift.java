package reconcile;

import java.util.*;

/**
 * Splits the gap between a published total and the SQL total into exact causes.
 *
 * <p>The split replaces one set of postings with the next, from what the stream counted to what the
 * ledger holds, and records how many cents each replacement moves. The last total comes from the
 * independent SQL, so any cent this model cannot place lands in UNEXPLAINED instead of vanishing.
 */
final class Drift {
  enum Cause {
    LATE,
    MISSING,
    CONFLICT,
    DUPLICATE,
    SUPERSEDED,
    SCHEMA,
    UNEXPLAINED
  }

  /** SETTLED keeps one accepted revision per event. RUNNING adds every delivery as it comes. */
  enum Total {
    SETTLED,
    RUNNING
  }

  private static final int EXAMPLES = 3;

  final long reported;
  final long truth;
  private final Map<Cause, Long> cents = new EnumMap<>(Cause.class);
  private final Map<Cause, List<String>> examples = new EnumMap<>(Cause.class);
  private final Map<Cause, Integer> records = new EnumMap<>(Cause.class);

  private Drift(long reported, long truth) {
    this.reported = reported;
    this.truth = truth;
  }

  long cents(Cause cause) {
    return cents.getOrDefault(cause, 0L);
  }

  int records(Cause cause) {
    return records.getOrDefault(cause, 0);
  }

  long total() {
    return reported - truth;
  }

  String evidence() {
    var text = new StringJoiner(";");
    examples.forEach(
        (cause, positions) ->
            text.add(
                cause.name().toLowerCase(Locale.ROOT)
                    + "="
                    + records(cause)
                    + ":"
                    + String.join("|", positions)));
    return text.toString();
  }

  private void note(Cause cause, Ledger.Delivery row) {
    records.merge(cause, 1, Integer::sum);
    var list = examples.computeIfAbsent(cause, c -> new ArrayList<>());
    if (list.size() < EXAMPLES) list.add(row.position());
  }

  /** How often a stream with a perfect arrival clock counts each posting. */
  static int[] modelled(List<Ledger.Delivery> rows, int grace) {
    return rows.stream().mapToInt(r -> r.missed(grace) ? 0 : r.copies()).toArray();
  }

  static long running(List<Ledger.Delivery> rows, int[] counted) {
    long sum = 0;
    for (int i = 0; i < counted.length; i++)
      sum = Math.addExact(sum, Math.multiplyExact(rows.get(i).event().cents(), counted[i]));
    return sum;
  }

  static List<Event> events(List<Ledger.Delivery> rows, int[] counted) {
    List<Event> selected = new ArrayList<>();
    for (int i = 0; i < counted.length; i++) if (counted[i] > 0) selected.add(rows.get(i).event());
    return selected;
  }

  /**
   * Attributes one window.
   *
   * @param counted how often the stream counted each posting, in the order of the window rows
   * @param grace allowed lateness of that stream in minutes
   * @param reported the total it published, or zero when it published nothing
   */
  static Drift explain(Ledger.Window window, int[] counted, int grace, Total kind, long reported) {
    var rows = window.rows();
    var drift = new Drift(reported, window.truth().amount());
    String quarantined =
        Settlement.of(rows.stream().map(Ledger.Delivery::event).toList()).conflicts();
    Set<String> disputed = quarantined.isEmpty() ? Set.of() : Set.of(quarantined.split("[|]"));

    long schema = 0;
    long repeated = 0;
    long quarantinedCents = 0;
    long delivered = 0;
    Set<String> seen = new HashSet<>();
    Map<String, Integer> newest = new HashMap<>();
    List<Event> base = new ArrayList<>();
    List<Event> missing = new ArrayList<>();
    List<Event> late = new ArrayList<>();
    for (int i = 0; i < counted.length; i++) {
      var row = rows.get(i);
      Event e = row.event();
      int times = Math.min(counted[i], Math.max(1, row.copies()));
      // Counting an offset more often than it was delivered is a fault of the stream itself.
      if (times < counted[i]) drift.note(Cause.UNEXPLAINED, row);
      long value = Math.multiplyExact(e.cents(), times);
      delivered = Math.addExact(delivered, value);
      boolean supported = e.schema() == 1, contested = disputed.contains(e.version());
      if (times == 0) {
        Cause why =
            row.copies() == 0 ? Cause.MISSING : row.missed(grace) ? Cause.LATE : Cause.UNEXPLAINED;
        drift.note(why, row);
        if (supported && !contested && why == Cause.MISSING) missing.add(e);
        if (supported && !contested && why == Cause.LATE) late.add(e);
      } else if (!supported) {
        schema = Math.addExact(schema, value);
        if (kind == Total.RUNNING) drift.note(Cause.SCHEMA, row);
      } else if (contested) {
        quarantinedCents = Math.addExact(quarantinedCents, value);
        drift.note(Cause.CONFLICT, row);
      } else {
        boolean first = seen.add(e.version());
        if (first) base.add(e);
        repeated = Math.addExact(repeated, first ? value - e.cents() : value);
        if (kind == Total.RUNNING && (!first || times > 1)) drift.note(Cause.DUPLICATE, row);
        newest.merge(e.id(), e.revision(), Math::max);
      }
    }
    if (kind == Total.RUNNING)
      for (int i = 0; i < counted.length; i++) {
        Event e = rows.get(i).event();
        if (counted[i] > 0
            && e.schema() == 1
            && !disputed.contains(e.version())
            && e.revision() < newest.get(e.id())) drift.note(Cause.SUPERSEDED, rows.get(i));
      }

    long accepted = Settlement.of(base).amount();
    long before;
    if (kind == Total.RUNNING) {
      before = delivered;
      drift.cents.put(Cause.SCHEMA, schema);
      drift.cents.put(Cause.CONFLICT, quarantinedCents);
      drift.cents.put(Cause.DUPLICATE, repeated);
      drift.cents.put(
          Cause.SUPERSEDED, delivered - schema - quarantinedCents - repeated - accepted);
    } else {
      before = Settlement.of(events(rows, counted)).amount();
      drift.cents.put(Cause.CONFLICT, before - accepted);
      // The stream had already quarantined these itself, so they explain nothing here.
      if (before == accepted) {
        drift.records.remove(Cause.CONFLICT);
        drift.examples.remove(Cause.CONFLICT);
      }
    }
    base.addAll(missing);
    long complete = Settlement.of(base).amount();
    drift.cents.put(Cause.MISSING, accepted - complete);
    base.addAll(late);
    long settled = Settlement.of(base).amount();
    drift.cents.put(Cause.LATE, complete - settled);
    drift.cents.put(Cause.UNEXPLAINED, (reported - before) + (settled - drift.truth));
    return drift;
  }

  /**
   * Smallest grace that lets every distinct posting of the window in, or zero when none was late.
   */
  static int neededGrace(List<Ledger.Delivery> rows) {
    Map<String, Integer> earliest = new HashMap<>();
    for (var row : rows)
      if (row.event().schema() == 1)
        earliest.merge(row.event().payload(), row.lateness(), Math::min);
    return Math.max(0, earliest.values().stream().mapToInt(n -> n + 1).max().orElse(0));
  }
}
