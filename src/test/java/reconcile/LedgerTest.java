package reconcile;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LedgerTest {
  @Test
  void spillSortsBeyondItsBudget(@TempDir Path temp) throws Exception {
    var random = new Random(3);
    List<String> expected = new ArrayList<>();
    // A budget of about ten lines forces hundreds of runs and a second merge level.
    try (var spill = new Spill(temp, 800)) {
      for (int i = 0; i < 5000; i++) {
        String line = Integer.toString(random.nextInt(2000));
        expected.add(line);
        spill.add(line);
      }
      Collections.sort(expected);
      List<String> actual = new ArrayList<>();
      try (var sorted = spill.sorted()) {
        for (String line = sorted.next(); line != null; line = sorted.next()) actual.add(line);
      }
      assertEquals(expected, actual);
    }
    try (var left = Files.list(temp)) {
      assertEquals(0, left.count());
    }
  }

  @Test
  void rejectsWhatItCannotVerify(@TempDir Path temp) throws Exception {
    var rows = List.of("shop,A,1,1,2,1,EUR,1000,A,sale", "shop,B,1,1,3,1,EUR,200,B,sale");
    var files = Replay.exports(temp, rows, new int[] {1, 1});
    refuse(files, "Repeated physical offset", 2, Files.readString(files[2]) + "0,1," + rows.get(1));
    refuse(files, "Offset outside manifest", 2, Files.readString(files[2]) + "0,2," + rows.get(1));
    refuse(
        files,
        "Incomplete producer partition=0 first missing offset=1",
        1,
        Ledger.HEADER + "\n0,0," + rows.get(0));
    refuse(files, "Oversize CSV line", 1, Ledger.HEADER + "\n" + "x".repeat(300));
    refuse(files, "Expected exact CSV header", 1, "0,0," + rows.get(0));
    refuse(files, "Select at least one offset", 0, "partition,start,end_exclusive\n0,4,4\n");
    refuse(
        files,
        "Invalid or repeated partition range",
        0,
        "partition,start,end_exclusive\n0,0,1\n0,1,2\n");
    var moved = List.of(rows.get(0), "shop,A,2,70,71,1,EUR,900,A,revision");
    var other =
        Replay.exports(Files.createDirectory(temp.resolve("moved")), moved, new int[] {1, 1});
    refuse(other, "Event moved across currencies or hours", 1, Files.readString(other[1]));
  }

  private static void refuse(Path[] files, String why, int index, String content) throws Exception {
    String original = Files.readString(files[index]);
    Files.writeString(files[index], content);
    var error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                Compare.compare(
                    files[0], files[1], files[2], 5, files[0].getParent(), new StringBuilder()));
    assertEquals(why, error.getMessage());
    Files.writeString(files[index], original);
  }

  /** Far past the old limit of 500 rows, with a hot window larger than one SQL batch. */
  @Test
  void certifiesLargeAndSkewedExports(@TempDir Path temp) throws Exception {
    var rows = new ArrayList<String>();
    for (int i = 0; i < 25_000; i++) rows.add("hot,h" + i + ",1,30,31,1,EUR,3,o,sale");
    rows.addAll(Feed.postings(30_000, 24, 11));
    int[] once = new int[rows.size()];
    Arrays.fill(once, 1);
    var files = Replay.exports(temp, rows, once);
    var report = new StringBuilder();
    Compare.compare(files[0], files[1], files[2], 5, temp, report);
    var lines = report.toString().lines().toList();
    assertTrue(
        lines.stream().anyMatch(l -> l.startsWith("hot-EUR-0,75000,75000,75000,75000,false")));
    var reference = Reference.query(rows);
    assertEquals(reference.size() + 1, lines.size());
    for (String line : lines.subList(1, lines.size())) {
      String[] f = line.split(",", -1);
      assertEquals(Long.toString(reference.get(f[0]).amount()), f[3]);
    }
  }
}
