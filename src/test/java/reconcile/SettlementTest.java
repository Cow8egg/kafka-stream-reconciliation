package reconcile;

import static org.junit.jupiter.api.Assertions.*;

import java.io.*;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SettlementTest {
  @Test
  void journalAckBeforeCheckpoint(@TempDir Path temp) throws Exception {
    try (var journal = new Journal(temp)) {
      assertTrue(journal.append(1, 0, "sale"));
    }
    try (var recovered = new Journal(temp)) {
      assertEquals(0, recovered.cursor(1));
      assertFalse(recovered.append(1, 0, "sale"));
      assertThrows(IllegalStateException.class, () -> recovered.append(1, 0, "altered"));
      recovered.advance(1, 1);
      assertEquals(1, recovered.cursor(1));
      assertEquals(List.of("sale"), recovered.snapshot());
    }
  }

  @Test
  void revisionOrderConflictAndDuplicate() {
    var rows =
        new ArrayList<>(
            List.of(
                "fast,A,1,1,2,1,EUR,10,A,sale",
                "fast,A,1,1,3,1,EUR,10,A,sale",
                "fast,A,2,2,4,1,EUR,9,A,revision",
                "fast,X,1,1,1,1,EUR,9,X,sale",
                "fast,X,1,1,1,1,EUR,8,X,sale",
                "fast,Y,1,1,1,2,EUR,30,Y,sale"));
    var expected = new Settlement(9, "A.1@1=10/A/sale|A.2@2=9/A/revision", "X.1");
    var random = new Random(407);
    for (int i = 0; i < 50; i++) {
      Collections.shuffle(rows, random);
      assertEquals(expected, Settlement.resolve(rows));
    }
  }

  @Test
  void validateWireFields() {
    for (String line :
        List.of(
            "",
            "x".repeat(129),
            "fast,A,1,1,0,1,EUR,5,A,sale",
            "fast,A,1,1,1,1,EUR,8,A,refund",
            "fast,A,1,1,1,1,EUR,1000000001,A,sale",
            "fast,A,1,1,1,1,EUR,10,A,sale,"))
      assertThrows(IllegalArgumentException.class, () -> Event.parse(line));
  }

  @Test
  void missingSource() {
    List<String> rows = new ArrayList<>(Fixtures.rows());
    rows.remove(0);
    assertThrows(IllegalStateException.class, () -> Repair.verifySource(rows));
    rows.add(rows.getLast());
    assertThrows(IllegalStateException.class, () -> Repair.verifySource(rows));
  }

  @Test
  void equalMoneyDifferentHistory() throws Exception {
    var rows = Fixtures.rows();
    var reference = Reference.query(rows);
    var damaged = new TreeMap<>(reference);
    damaged.put("fast-EUR-0", new Settlement(8500, "", ""));
    damaged.remove("delayed-EUR-1");
    var dirty = Repair.differences(damaged, reference);
    assertEquals(Set.of("fast-EUR-0", "delayed-EUR-1"), dirty);
    var fixed = Repair.replace(damaged, rows, dirty);
    assertEquals(reference, fixed);
    assertSame(damaged.get("reverse-USD-0"), fixed.get("reverse-USD-0"));
    assertEquals(fixed, Repair.replace(fixed, rows, dirty));
    assertTrue(Repair.differences(fixed, reference).isEmpty());
  }

  @Test
  void rejectRelocatedCollections() throws Exception {
    var filter = ObjectInputFilter.Config.getSerialFilter();
    assertNotNull(filter);
    for (String prefix :
        List.of("org.apache.beam.vendor.grpc.v1p69p0", "org.apache.flink.shaded.guava32")) {
      for (String name :
          List.of(
              "CompactHashMap",
              "CompactHashSet",
              "MapMakerInternalMap",
              "MapMakerInternalMap$SerializationProxy")) {
        var type = Class.forName(prefix + ".com.google.common.collect." + name);
        assertEquals(ObjectInputFilter.Status.REJECTED, filter.checkInput(new Info(type)));
      }
    }
    assertNotEquals(
        ObjectInputFilter.Status.REJECTED, filter.checkInput(new Info(ArrayList.class)));
  }

  private record Info(Class<?> serialClass) implements ObjectInputFilter.FilterInfo {
    public long depth() {
      return 1;
    }

    public long references() {
      return 1;
    }

    public long arrayLength() {
      return -1;
    }

    public long streamBytes() {
      return 1;
    }
  }
}
