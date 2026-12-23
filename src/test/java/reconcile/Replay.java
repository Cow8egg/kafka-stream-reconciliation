package reconcile;

import java.nio.file.*;
import java.util.*;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Instant;

/** Hands the window transform an exact watermark, which a live source cannot do. */
final class Replay {
  private Replay() {}

  /** Numbers the rows as offsets of partition 0 and replays them in order of arrival. */
  static TestStream<String> of(List<String> rows) {
    var stream = TestStream.create(StringUtf8Coder.of());
    int last = -1;
    List<Integer> order = new ArrayList<>();
    for (int i = 0; i < rows.size(); i++) order.add(i);
    order.sort(Comparator.comparingInt(i -> Event.parse(rows.get(i)).arrival()));
    for (int i : order) {
      Event e = Event.parse(rows.get(i));
      if (e.arrival() > last) {
        stream = stream.advanceWatermarkTo(new Instant(e.arrival() * 60000L));
        last = e.arrival();
      }
      stream =
          stream.addElements(
              TimestampedValue.of(
                  "0@" + i + "@" + last + "," + rows.get(i), new Instant(e.time() * 60000L)));
    }
    return stream.advanceWatermarkToInfinity();
  }

  /** Writes a producer archive, a consumer export and a manifest. A copy count of zero is a gap. */
  static Path[] exports(Path dir, List<String> rows, int[] copies) throws Exception {
    var producer = new StringBuilder(Ledger.HEADER).append('\n');
    var consumer = new StringBuilder(Ledger.HEADER).append('\n');
    for (int i = 0; i < rows.size(); i++) {
      producer.append("0,").append(i).append(',').append(rows.get(i)).append('\n');
      for (int n = 0; n < copies[i]; n++)
        consumer.append("0,").append(i).append(',').append(rows.get(i)).append('\n');
    }
    return new Path[] {
      Files.writeString(
          dir.resolve("cut.csv"), "partition,start,end_exclusive\n0,0," + rows.size() + "\n"),
      Files.writeString(dir.resolve("producer.csv"), producer),
      Files.writeString(dir.resolve("consumer.csv"), consumer)
    };
  }

  /** Random postings of three hours with every fault this tool names. */
  static List<String> random(Random random, int size) {
    List<String> rows = new ArrayList<>();
    while (rows.size() < size) {
      String currency = random.nextBoolean() ? "EUR" : "USD";
      int time = random.nextInt(180);
      String id = currency.charAt(0) + "h" + time / 60 + "n" + random.nextInt(6);
      boolean refund = Math.floorMod(id.hashCode(), 4) == 0;
      int revision = refund ? 1 : 1 + random.nextInt(3);
      // Few distinct values make exact duplicates as likely as contradictions.
      long cents = (1 + random.nextInt(2)) * 100L * revision * (refund ? -1 : 1);
      int minute = time / 60 * 60 + (random.nextInt(8) == 0 ? 1 : 0);
      int arrival = minute + random.nextInt(random.nextInt(3) == 0 ? 400 : 60);
      String kind = refund ? "refund" : revision > 1 ? "revision" : "sale";
      rows.add(
          "shop,"
              + String.join(
                  ",",
                  id,
                  "" + revision,
                  "" + minute,
                  "" + arrival,
                  random.nextInt(12) == 0 ? "2" : "1",
                  currency,
                  "" + cents,
                  "o",
                  kind));
    }
    return rows;
  }

  /** The partition clock at each row, as a stream that reads the rows in order would see it. */
  static int[] clocks(List<String> rows, int[] copies) {
    int[] clocks = new int[rows.size()];
    int clock = 0;
    for (int i = 0; i < clocks.length; i++) {
      clocks[i] = Math.max(clock, Event.parse(rows.get(i)).arrival());
      if (copies[i] > 0) clock = clocks[i];
    }
    return clocks;
  }
}
