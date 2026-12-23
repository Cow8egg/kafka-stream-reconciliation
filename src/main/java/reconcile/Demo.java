package reconcile;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Runs the finite, synthetic Kafka reconciliation drill. */
public final class Demo {
  private Demo() {}

  private static void runWorker(Path tmp, String mode, int expected) throws Exception {
    Process child =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@jvm.args",
                "-Xmx192m",
                "-cp",
                System.getProperty("java.class.path"),
                Worker.class.getName(),
                tmp.toString(),
                mode)
            .inheritIO()
            .start();
    try {
      if (!child.waitFor(100, TimeUnit.SECONDS) || child.exitValue() != expected)
        throw new IllegalStateException("Unexpected worker outcome in " + mode);
    } finally {
      if (child.isAlive()) child.destroyForcibly();
    }
  }

  private static long elapsed(long start) {
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
  }

  static String coverage(Journal journal) throws Exception {
    try (var reader = Broker.consumer(Broker.local())) {
      var end = Broker.cutoff(reader);
      var lag = new ArrayList<Long>();
      for (var part : Broker.PARTS) lag.add(end.get(part) - journal.cursor(part.partition()));
      System.out.println(
          "cutoffExclusive="
              + end.get(Broker.PARTS.get(0))
              + ","
              + end.get(Broker.PARTS.get(1))
              + " lag="
              + lag);
      return lag.stream().allMatch(n -> n == 0) ? "ready" : "incomplete";
    }
  }

  static void demonstrate(Path tmp) throws Exception {
    long start = System.nanoTime();
    Broker.seed(Broker.local(), true);
    runWorker(tmp, "crash", 73);
    try (var journal = new Journal(tmp)) {
      if (journal.cursor(0) != 3 || journal.snapshot().size() != 4)
        throw new IllegalStateException("Crash did not straddle ACK and cursor");
    }
    runWorker(tmp, "partial", 0);
    try (var journal = new Journal(tmp)) {
      if (!coverage(journal).equals("incomplete") || journal.cursor(1) != 0)
        throw new IllegalStateException("Partial source was accepted");
      System.out.println("BLOCKED missing partition=1. Resuming from stored offsets.");
    }
    runWorker(tmp, "resume", 0);
    List<String> rows;
    try (var journal = new Journal(tmp)) {
      if (!coverage(journal).equals("ready")) throw new IllegalStateException("Source incomplete");
      rows = journal.snapshot();
    }
    Repair.verifySource(rows);
    long journaled = elapsed(start);

    var live = new Live(tmp, 120_000, 24);
    start = System.nanoTime();
    live.run();
    long streamed = elapsed(start);
    var reference = Reference.query(Fixtures.rows());
    var first = Windows.read(live.output(), Live.SHORT, true);
    var shortPolicy = Windows.read(live.output(), Live.SHORT, false);
    var baseline = Windows.read(live.output(), Live.LONG, false);
    var accepted = new TreeMap<String, Settlement>();
    for (String key : reference.keySet()) accepted.put(key, onTime(rows, key));
    var dirty = Repair.differences(accepted, reference);
    var corrected = Repair.replace(accepted, rows, dirty);
    if (!dirty.equals(Set.of("delayed-EUR-0"))
        || !corrected.equals(reference)
        || !Repair.replace(corrected, rows, dirty).equals(corrected))
      throw new IllegalStateException("Reconciliation failed");
    System.out.println("schedule-currency-hour   first   +5m   repair   SQL   +180m");
    for (String k : reference.keySet()) {
      System.out.printf(
          "%-23s %5d %5d %7d %5d %7d%n",
          k,
          first.get(k),
          shortPolicy.get(k),
          corrected.get(k).amount(),
          reference.get(k).amount(),
          baseline.get(k));
      if (shortPolicy.get(k) != accepted.get(k).amount()
          || baseline.get(k) != reference.get(k).amount())
        throw new IllegalStateException("Published total differs from its policy: " + k);
    }
    for (String key : dirty) {
      System.out.println(
          "history "
              + key
              + " "
              + accepted.get(key).history()
              + " -> "
              + corrected.get(key).history());
    }
    long schemas = rows.stream().map(Event::parse).filter(e -> e.schema() != 1).count();
    long conflicts = corrected.values().stream().filter(s -> !s.conflicts().isEmpty()).count();
    long late = rows.stream().map(Event::parse).filter(e -> e.missed(5)).count();
    long duplicates =
        rows.stream().map(Event::parse).filter(e -> e.schema() == 1).count()
            - rows.stream()
                .map(Event::parse)
                .filter(e -> e.schema() == 1)
                .map(e -> e.key() + e.payload())
                .distinct()
                .count();
    System.out.println(
        "pastGrace="
            + late
            + " duplicateDeliveries="
            + duplicates
            + " unsupportedSchema="
            + schemas
            + " disputedVersions="
            + conflicts);
    System.out.println(
        "repair="
            + dirty
            + " repeatChanges=0 extraRetentionBucketMinutes="
            + reference.size() * (180 - 5));
    live.explain(Live.SHORT);
    live.explain(Live.LONG);
    System.out.println(
        "journalMs="
            + journaled
            + " streamMs="
            + streamed
            + " PASS exact amounts, coverage and revision histories at cutoff");
  }

  private static Settlement onTime(List<String> rows, String key) {
    return Settlement.of(
        rows.stream()
            .map(Event::parse)
            .filter(e -> e.key().equals(key) && !e.missed(Live.SHORT))
            .toList());
  }

  /**
   * Runs against an isolated broker named broker and deletes the temporary journal on exit.
   *
   * @param args no arguments or --help
   * @throws Exception on failed assertions, broker errors, timeouts or failed cleanup
   */
  public static void main(String[] args) throws Exception {
    if (args.length != 0) {
      if (!Arrays.equals(args, new String[] {"--help"}))
        throw new IllegalArgumentException("Expected no arguments or --help");
      System.out.println(
          "Usage: java @jvm.args -cp 'app.jar:lib/*' reconcile.Demo  (disposable broker:9092"
              + " only)");
      return;
    }
    Path tmp = Files.createTempDirectory("reconcile-");
    try {
      demonstrate(tmp);
    } finally {
      try (var files = Files.walk(tmp)) {
        for (Path p : files.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
      }
    }
  }
}
