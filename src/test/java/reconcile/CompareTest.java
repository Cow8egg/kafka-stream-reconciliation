package reconcile;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CompareTest {
  private static String compare(Path cut, Path producer, Path consumer, int grace, Path tmp)
      throws Exception {
    var report = new StringBuilder();
    Compare.compare(cut, producer, consumer, grace, tmp, report);
    return report.toString();
  }

  @Test
  void operatorExport(@TempDir Path temp) throws Exception {
    var cut = Path.of("examples/cutoff.csv");
    var producer = Path.of("examples/producer.csv");
    var consumer = Path.of("examples/consumer.csv");
    String report = compare(cut, producer, consumer, 5, temp);
    assertTrue(
        report.contains("retail-EUR-500000,12000,12000,8500,8500,true,2,0,0,5,0@40-43|1@61-62"));
    assertTrue(report.contains("retail-USD-500000,3000,3000,3000,3000,false,0,0,0"));
    assertFalse(report.contains("order14"));
  }

  @Test
  void incompleteAlteredAndWrongCutoff(@TempDir Path temp) throws Exception {
    var cut = Path.of("examples/cutoff.csv");
    var producer = Path.of("examples/producer.csv");
    var consumer = temp.resolve("incoming.csv");
    var rows = Files.readAllLines(producer);
    Files.write(consumer, rows.subList(0, 4));
    assertTrue(
        assertThrows(
                IllegalArgumentException.class, () -> compare(cut, producer, consumer, 5, temp))
            .getMessage()
            .contains("partition=1 first missing offset=61"));
    Files.writeString(consumer, Files.readString(producer).replace("12000", "12001"));
    assertTrue(
        assertThrows(
                IllegalArgumentException.class, () -> compare(cut, producer, consumer, 5, temp))
            .getMessage()
            .contains("Payload mismatch"));
    assertThrows(IllegalArgumentException.class, () -> compare(cut, producer, producer, 5, temp));
    var other =
        Files.writeString(
            temp.resolve("cut.csv"), "partition,start,end_exclusive\n0,40,44\n1,61,62\n");
    assertThrows(IllegalArgumentException.class, () -> compare(other, producer, consumer, 5, temp));
    assertThrows(IllegalArgumentException.class, () -> compare(cut, producer, consumer, -1, temp));
    Files.writeString(consumer, "x".repeat(131073));
    assertThrows(IllegalArgumentException.class, () -> compare(cut, producer, consumer, 5, temp));
  }
}
