package reconcile;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Read-only reconciliation of producer and consumer exports at explicit partition cutoffs. Reports
 * are staged on disk and released only after every window has been verified.
 */
public final class Compare {
  private Compare() {}

  static final String REPORT =
      "bucket,first_cents,grace_cents,corrected_cents,sql_cents,repair,missed,unsupported,conflicts,grace_minutes,partition_ranges";
  static final String EXPLANATION =
      "bucket,total,reported_cents,sql_cents,drift_cents,late_cents,missing_cents,conflict_cents,duplicate_cents,superseded_cents,schema_cents,unexplained_cents,needed_grace_minutes,evidence";

  /** What an explanation covered. Only a complete one may be promoted. */
  record Outcome(
      long offsets, long windows, long drifted, long missing, long unexplained, long open) {
    boolean complete() {
      return missing == 0 && unexplained == 0;
    }
  }

  private static void requireGrace(int grace) {
    if (grace < 1 || grace > 1440)
      throw new IllegalArgumentException("Grace must be 1 to 1440 minutes");
  }

  private static Settlement firstPane(List<Ledger.Delivery> rows, int grace) {
    var onTime = rows.stream().filter(r -> r.lateness() < 0).map(Ledger.Delivery::event).toList();
    if (!onTime.isEmpty()) return Settlement.of(onTime);
    return rows.stream()
        .filter(r -> !r.missed(grace))
        .min(Comparator.comparingInt(Ledger.Delivery::clock))
        .map(r -> Settlement.of(List.of(r.event())))
        .orElse(null);
  }

  /**
   * Certifies complete exports: rebuilds each window that a stream with this grace would have got
   * wrong and requires amounts, histories and disputes to equal the SQL.
   */
  static void compare(
      Path manifest, Path producer, Path consumer, int grace, Path tmp, Appendable report)
      throws Exception {
    requireGrace(grace);
    var cut = Ledger.manifest(manifest);
    String cutoff = Ledger.describe(cut);
    long[] changed = {0};
    report.append(REPORT).append('\n');
    long offsets =
        Ledger.scan(
            cut,
            producer,
            consumer,
            true,
            tmp,
            window -> {
              String key = window.key();
              var rows = window.rows();
              var reference = Map.of(key, window.truth());
              var counted = Drift.modelled(rows, grace);
              var kept = Drift.events(rows, counted);
              Map<String, Settlement> accepted =
                  kept.isEmpty() ? Map.of() : Map.of(key, Settlement.of(kept));
              var dirty = Repair.differences(accepted, reference);
              var source = rows.stream().map(Ledger.Delivery::row).toList();
              var corrected = Repair.replace(accepted, source, dirty);
              if (!corrected.equals(reference)
                  || !corrected.equals(Repair.replace(corrected, source, dirty)))
                throw new IllegalStateException("Unresolved discrepancies");
              changed[0] += dirty.size();
              var fixed = corrected.get(key);
              report
                  .append(
                      String.join(
                          ",",
                          key,
                          amount(firstPane(rows, grace)),
                          amount(accepted.get(key)),
                          amount(fixed),
                          amount(window.truth()),
                          Boolean.toString(!dirty.isEmpty()),
                          Long.toString(Arrays.stream(counted).filter(n -> n == 0).count()),
                          Long.toString(rows.stream().filter(r -> r.event().schema() != 1).count()),
                          Integer.toString(
                              fixed.conflicts().isEmpty()
                                  ? 0
                                  : fixed.conflicts().split("[|]").length),
                          Integer.toString(grace),
                          cutoff))
                  .append('\n');
            });
    System.err.println(
        "Explicit cutoff "
            + cutoff
            + " graceMinutes="
            + grace
            + " verifiedOffsets="
            + offsets
            + " changedWindows="
            + changed[0]);
  }

  /**
   * Attributes every cent between the stream and the SQL. Uses the published windows if given.
   * Otherwise models a stream whose watermark follows the recorded ingestion minutes.
   */
  static Outcome explain(
      Path manifest,
      Path producer,
      Path consumer,
      int grace,
      Path published,
      Path tmp,
      Appendable report)
      throws Exception {
    requireGrace(grace);
    var cut = Ledger.manifest(manifest);
    long[] tally = new long[5];
    report.append(EXPLANATION).append('\n');
    try (var stream = published == null ? null : new Published(published, cut, tmp)) {
      long offsets =
          Ledger.scan(
              cut,
              producer,
              consumer,
              false,
              tmp,
              window -> {
                var rows = window.rows();
                var counted = Drift.modelled(rows, grace);
                long settled = Settlement.of(Drift.events(rows, counted)).amount();
                long running = Drift.running(rows, counted);
                if (stream != null && stream.open(window.key())) {
                  tally[4]++;
                  return;
                }
                if (stream != null) {
                  var entry = stream.take(window.key(), rows);
                  counted = entry.counted();
                  settled = entry.settled();
                  running = entry.running();
                }
                int needed = Drift.neededGrace(rows);
                var net = Drift.explain(window, counted, grace, Drift.Total.SETTLED, settled);
                var sum = Drift.explain(window, counted, grace, Drift.Total.RUNNING, running);
                tally[0]++;
                if (net.total() != 0) tally[1]++;
                tally[2] += net.records(Drift.Cause.MISSING);
                if (net.cents(Drift.Cause.UNEXPLAINED) != 0
                    || sum.cents(Drift.Cause.UNEXPLAINED) != 0
                    || net.records(Drift.Cause.UNEXPLAINED) != 0) tally[3]++;
                append(report, window.key(), "settled", net, needed);
                append(report, window.key(), "running", sum, needed);
              });
      if (stream != null) stream.finish();
      return new Outcome(offsets, tally[0], tally[1], tally[2], tally[3], tally[4]);
    }
  }

  private static void append(Appendable out, String key, String total, Drift d, int needed)
      throws IOException {
    var line = new StringJoiner(",", "", "\n");
    line.add(key).add(total);
    line.add(Long.toString(d.reported)).add(Long.toString(d.truth)).add(Long.toString(d.total()));
    long sum = 0;
    for (var cause : Drift.Cause.values()) {
      line.add(Long.toString(d.cents(cause)));
      sum = Math.addExact(sum, d.cents(cause));
    }
    if (sum != d.total()) throw new IllegalStateException("Attribution does not add up");
    line.add(Integer.toString(needed)).add(d.evidence());
    out.append(line.toString());
  }

  static GraceCurve grace(Path manifest, Path producer, Path consumer, Path tmp, Appendable report)
      throws Exception {
    var curve = new GraceCurve();
    Ledger.scan(Ledger.manifest(manifest), producer, consumer, true, tmp, curve::add);
    report.append(curve.csv());
    return curve;
  }

  private static String amount(Settlement s) {
    return s == null ? "" : Long.toString(s.amount());
  }

  private static int dispatch(String[] args, Path tmp, Writer report) throws Exception {
    String mode = args.length == 0 ? "" : args[0];
    if (mode.equals("compare") && args.length == 5) {
      compare(
          Path.of(args[1]),
          Path.of(args[2]),
          Path.of(args[3]),
          Integer.parseInt(args[4]),
          tmp,
          report);
      return 0;
    }
    if (mode.equals("explain") && (args.length == 5 || args.length == 6)) {
      var result =
          explain(
              Path.of(args[1]),
              Path.of(args[2]),
              Path.of(args[3]),
              Integer.parseInt(args[4]),
              args.length == 6 ? Path.of(args[5]) : null,
              tmp,
              report);
      System.err.println(
          "Explained offsets="
              + result.offsets()
              + " windows="
              + result.windows()
              + " driftedWindows="
              + result.drifted()
              + " missingOffsets="
              + result.missing()
              + " unexplainedWindows="
              + result.unexplained()
              + " openWindows="
              + result.open());
      if (!result.complete())
        System.err.println("Diagnosis only. Restore the missing or unexplained postings first.");
      return result.complete() ? 0 : 3;
    }
    if (mode.equals("grace") && args.length == 4) {
      var curve = grace(Path.of(args[1]), Path.of(args[2]), Path.of(args[3]), tmp, report);
      System.err.println("No window is late from graceMinutes=" + curve.needed());
      return 0;
    }
    throw new IllegalArgumentException(
        "Expected compare|explain|grace, a manifest, two exports and the documented options");
  }

  /**
   * Prints CSV only after every window agrees or is fully attributed. Fails closed on invalid
   * inputs. Exit 3 marks an explanation of an incomplete delivery.
   *
   * @param args compare, explain or grace, followed by manifest, producer and consumer files, the
   *     grace interval in minutes and optionally the windows a stream published
   */
  public static void main(String[] args) {
    int status;
    try {
      Path tmp = Files.createTempDirectory("compare-");
      try {
        Path staged = tmp.resolve("report.csv");
        try (var report = Files.newBufferedWriter(staged, StandardCharsets.US_ASCII)) {
          status = dispatch(args, tmp, report);
        }
        Files.copy(staged, System.out);
        if (System.out.checkError()) throw new IOException("Report write failed");
      } finally {
        try (var files = Files.walk(tmp)) {
          for (Path p : files.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
        }
      }
    } catch (NumberFormatException e) {
      System.err.println("Invalid integer field or grace interval");
      status = 2;
    } catch (IllegalArgumentException e) {
      System.err.println(e.getMessage());
      status = 2;
    } catch (Exception e) {
      System.err.println("Comparison failed. Check input access and temporary space.");
      status = 1;
    }
    if (status != 0) System.exit(status);
  }
}
