package reconcile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Seeded synthetic shop traffic. The delays are invented and only shape the test load. */
public final class Feed {
  private Feed() {}

  private static int between(Random random, double low, double high) {
    return (int)
        StrictMath.exp(StrictMath.log(low) + random.nextDouble() * StrictMath.log(high / low));
  }

  // Most tills report at once, some queue for minutes and a few sync hours later.
  private static int delay(Random random) {
    double x = random.nextDouble();
    if (x < 0.90) return random.nextInt(3);
    if (x < 0.98) return between(random, 2, 20);
    if (x < 0.998) return between(random, 20, 180);
    return between(random, 180, 720);
  }

  private static String posting(
      String id, int revision, int time, int arrival, int schema, String currency, long cents) {
    String kind = cents < 0 ? "refund" : revision > 1 ? "revision" : "sale";
    return "shop," + id + "," + revision + "," + time + "," + arrival + "," + schema + ","
        + currency + "," + cents + ",o" + id + "," + kind;
  }

  /** Exactly count postings over the given hours in order of arrival. */
  static List<String> postings(int count, int hours, long seed) {
    var random = new Random(seed);
    List<String> rows = new ArrayList<>(count + 3);
    for (int i = 0; rows.size() < count; i++) {
      int time = random.nextInt(hours * 60), arrival = time + delay(random);
      double pick = random.nextDouble();
      String id = "p" + i, currency = pick < 0.5 ? "EUR" : pick < 0.8 ? "USD" : "GBP";
      boolean refund = random.nextDouble() < 0.04;
      long cents = between(random, 100, 50_000);
      int schema = random.nextDouble() < 0.001 ? 2 : 1;
      rows.add(posting(id, 1, time, arrival, schema, currency, refund ? -cents : cents));
      double fault = random.nextDouble();
      int again = arrival + delay(random);
      if (fault < 0.01) {
        rows.add(posting(id, 1, time, again, schema, currency, refund ? -cents : cents));
      } else if (fault < 0.04 && !refund) {
        rows.add(posting(id, 2, time, again, schema, currency, cents * 9 / 10));
      } else if (fault < 0.041) {
        rows.add(posting(id, 1, time, again, schema, currency, refund ? -cents - 1 : cents + 1));
      }
    }
    while (rows.size() > count) rows.removeLast();
    return byArrival(rows);
  }

  private record Timed(int arrival, String row) {}

  static List<String> byArrival(List<String> rows) {
    return rows.stream()
        .map(row -> new Timed(Event.parse(row).arrival(), row))
        .sorted(Comparator.comparingInt(Timed::arrival))
        .map(Timed::row)
        .toList();
  }

  static int partition(String row) {
    Event e = Event.parse(row);
    return e.schedule().equals("shop")
        ? Math.floorMod(e.id().hashCode(), 2)
        : Fixtures.partition(row);
  }

  /** Writes matching exports. The consumer file lists one partition after the other. */
  static void export(List<String> rows, Path dir) throws IOException {
    Files.createDirectory(dir);
    long[] next = {0, 0};
    var held = List.of(new ArrayList<String>(), new ArrayList<String>());
    try (var producer =
            Files.newBufferedWriter(dir.resolve("producer.csv"), StandardCharsets.US_ASCII);
        var consumer =
            Files.newBufferedWriter(dir.resolve("consumer.csv"), StandardCharsets.US_ASCII)) {
      producer.append(Ledger.HEADER).append('\n');
      consumer.append(Ledger.HEADER).append('\n');
      for (String row : rows) {
        int p = partition(row);
        String line = p + "," + next[p]++ + "," + row + "\n";
        producer.append(line);
        held.get(p).add(line);
      }
      for (var lines : held) for (String line : lines) consumer.append(line);
    }
    Files.writeString(
        dir.resolve("cutoff.csv"),
        "partition,start,end_exclusive\n0,0," + next[0] + "\n1,0," + next[1] + "\n");
  }

  /**
   * Generates exports for trying the tools at scale.
   *
   * @param args posting count, hours covered and a new output directory
   * @throws IOException if the directory exists or cannot be written
   */
  public static void main(String[] args) throws IOException {
    if (args.length != 3) throw new IllegalArgumentException("Expected COUNT HOURS DIRECTORY");
    int count = Integer.parseInt(args[0]), hours = Integer.parseInt(args[1]);
    if (count < 1 || count > 20_000_000 || hours < 1 || hours > 100_000)
      throw new IllegalArgumentException("Choose 1 to 20000000 postings over 1 to 100000 hours");
    export(postings(count, hours, 407), Path.of(args[2]));
  }
}
