package reconcile;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DriftTest {
  private static Map<String, String[]> explain(Path dir, List<String> rows, int[] copies, int grace)
      throws Exception {
    var files = Replay.exports(dir, rows, copies);
    var report = new StringBuilder();
    Compare.explain(files[0], files[1], files[2], grace, null, dir, report);
    Map<String, String[]> lines = new HashMap<>();
    for (String line : report.toString().lines().skip(1).toList()) {
      String[] f = line.split(",", -1);
      lines.put(f[0] + "/" + f[1], f);
    }
    return lines;
  }

  private static long[] cents(String[] line) {
    return Arrays.stream(line, 4, 12).mapToLong(Long::parseLong).toArray();
  }

  /** drift, late, missing, conflict, duplicate, superseded, schema, unexplained. */
  @Test
  void everyCauseGetsItsExactCents(@TempDir Path temp) throws Exception {
    var rows =
        List.of(
            "shop,A,1,1,2,1,EUR,1000,A,sale",
            "shop,A,1,1,3,1,EUR,1000,A,sale",
            "shop,A,2,1,4,1,EUR,900,A,revision",
            "shop,B,1,1,2,1,EUR,70,B,sale",
            "shop,C,1,1,2,2,EUR,5,C,sale",
            "shop,E,1,1,2,1,EUR,40,E,sale",
            "shop,B,1,1,80,1,EUR,71,B,sale",
            "shop,D,1,1,90,1,EUR,-300,D,refund");
    int[] copies = {1, 2, 1, 1, 1, 0, 1, 1};
    var lines = explain(temp, rows, copies, 5);
    assertArrayEquals(
        new long[] {330, 300, -40, 70, 0, 0, 0, 0}, cents(lines.get("shop-EUR-0/settled")));
    // Offset 1 was delivered twice on top of the duplicate at offset 0.
    assertArrayEquals(
        new long[] {3335, 300, -40, 70, 2000, 1000, 5, 0}, cents(lines.get("shop-EUR-0/running")));
    assertEquals("31", lines.get("shop-EUR-0/settled")[12]);
    assertEquals(
        "late=2:0@6|0@7;missing=1:0@5;conflict=1:0@3;duplicate=1:0@1;superseded=2:0@0|0@1;schema=1:0@4",
        lines.get("shop-EUR-0/running")[13]);
  }

  /** Recomputes both sides naively and requires the parts to add up for random schedules. */
  @Test
  void causesAlwaysSumToTheDrift(@TempDir Path temp) throws Exception {
    var random = new Random(407);
    int drifted = 0;
    for (int run = 0; run < 300; run++) {
      Path dir = Files.createDirectory(temp.resolve("run-" + run));
      var rows = Replay.random(random, 1 + random.nextInt(80));
      int[] copies = rows.stream().mapToInt(r -> Math.max(0, random.nextInt(12) - 9) + 1).toArray();
      for (int i = 0; i < copies.length; i++) if (random.nextInt(10) == 0) copies[i] = 0;
      int grace = 1 + random.nextInt(300);
      var lines = explain(dir, rows, copies, grace);
      var truth = Reference.query(rows);
      int[] clocks = Replay.clocks(rows, copies);
      assertEquals(2 * truth.size(), lines.size());
      for (String key : truth.keySet()) {
        List<String> kept = new ArrayList<>();
        long running = 0;
        for (int i = 0; i < copies.length; i++) {
          Event e = Event.parse(rows.get(i));
          if (!e.key().equals(key) || copies[i] == 0) continue;
          if (clocks[i] >= e.deadline(grace)) continue;
          kept.add(rows.get(i));
          running += e.cents() * copies[i];
        }
        long[] settled = cents(lines.get(key + "/settled"));
        long[] sum = cents(lines.get(key + "/running"));
        assertEquals(Settlement.resolve(kept).amount() - truth.get(key).amount(), settled[0]);
        assertEquals(running - truth.get(key).amount(), sum[0]);
        for (long[] part : List.of(settled, sum)) {
          assertEquals(part[0], Arrays.stream(part).skip(1).sum());
          assertEquals(0, part[7], "A modelled stream leaves nothing unexplained");
        }
        if (settled[0] != 0) drifted++;
      }
    }
    assertTrue(drifted > 200, "Schedules too tame: " + drifted);
  }

  /** At the reported grace every window is right. One minute less loses a posting. */
  @Test
  void neededGraceIsTight(@TempDir Path temp) throws Exception {
    var random = new Random(9);
    for (int run = 0; run < 40; run++) {
      Path dir = Files.createDirectory(temp.resolve("run-" + run));
      var rows = Replay.random(random, 40);
      int[] once = new int[rows.size()];
      Arrays.fill(once, 1);
      var files = Replay.exports(dir, rows, once);
      Ledger.scan(
          Ledger.manifest(files[0]),
          files[1],
          files[2],
          true,
          dir,
          window -> {
            int needed = Drift.neededGrace(window.rows());
            var enough = Drift.events(window.rows(), Drift.modelled(window.rows(), needed));
            assertEquals(window.truth(), Settlement.of(enough));
            if (needed == 0) return;
            var all = payloads(window.rows().stream().map(Ledger.Delivery::event).toList());
            var less = Drift.events(window.rows(), Drift.modelled(window.rows(), needed - 1));
            assertNotEquals(all, payloads(less));
          });
    }
  }

  private static Set<String> payloads(List<Event> events) {
    var set = new TreeSet<String>();
    for (Event e : events) if (e.schema() == 1) set.add(e.payload());
    return set;
  }

  /** A stream that lost or doubled a posting must not get away with a plausible cause. */
  @Test
  void lossAndDoublingStayUnexplained(@TempDir Path temp) throws Exception {
    var rows =
        List.of(
            "shop,A,1,1,2,1,EUR,1000,A,sale",
            "shop,B,1,1,3,1,EUR,200,B,sale",
            "shop,C,1,61,62,1,EUR,30,C,sale");
    var files = Replay.exports(temp, rows, new int[] {1, 1, 1});
    String[][] cases = {
      {"shop-EUR-0,1200,1200,0@0-2\nshop-EUR-1,30,30,0@2-3\n", "0", "0"},
      {"shop-EUR-0,1000,1000,0@0-1\nshop-EUR-1,30,30,0@2-3\n", "-200", "-200"},
      {"shop-EUR-0,1200,2200,0@0-2|0@0-1\nshop-EUR-1,30,30,0@2-3\n", "0", "1000"},
      {"shop-EUR-0,1207,1200,0@0-2\nshop-EUR-1,30,30,0@2-3\n", "7", "0"},
    };
    for (String[] c : cases) {
      Path windows = Files.writeString(temp.resolve("windows.csv"), Published.HEADER + "\n" + c[0]);
      var report = new StringBuilder();
      var outcome = Compare.explain(files[0], files[1], files[2], 5, windows, temp, report);
      var lines = report.toString().lines().toList();
      assertEquals(c[1], lines.get(1).split(",", -1)[11]);
      assertEquals(c[2], lines.get(2).split(",", -1)[11]);
      assertEquals(c == cases[0], outcome.complete());
    }
    for (String bad :
        List.of(
            "shop-EUR-0,1230,1230,0@0-3\n",
            "shop-GBP-0,1,1,0@0-1\n",
            "shop-EUR-0,1,1,0@0-1\nshop-EUR-0,1,1,0@0-1\n",
            "shop-EUR-0,1,1,0@1-1\n",
            "shop-EUR-0,1,0@0-1\n")) {
      Path windows = Files.writeString(temp.resolve("windows.csv"), Published.HEADER + "\n" + bad);
      assertThrows(
          IllegalArgumentException.class,
          () ->
              Compare.explain(files[0], files[1], files[2], 5, windows, temp, new StringBuilder()));
    }
  }

  @Test
  void curveFallsToZeroAndPricesState(@TempDir Path temp) throws Exception {
    var rows = Feed.postings(20_000, 48, 5);
    int[] once = new int[rows.size()];
    Arrays.fill(once, 1);
    var files = Replay.exports(temp, rows, once);
    var report = new StringBuilder();
    var curve = Compare.grace(files[0], files[1], files[2], temp, report);
    var lines = report.toString().lines().skip(1).map(l -> l.split(",")).toList();
    assertEquals(GraceCurve.MINUTES.length, lines.size());
    long late = Long.MAX_VALUE, held = 0;
    for (String[] f : lines) {
      assertTrue(Long.parseLong(f[3]) <= late && Long.parseLong(f[4]) >= held);
      late = Long.parseLong(f[3]);
      held = Long.parseLong(f[4]);
      if (Integer.parseInt(f[0]) >= curve.needed()) assertEquals("0", f[2]);
    }
    assertTrue(Long.parseLong(lines.getFirst()[2]) > 0);
    assertTrue(held <= rows.size());
  }
}
