package reconcile;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import java.util.*;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WindowsTest {
  @Test
  void testBoundary() {
    var pipeline = Pipeline.create();
    var input =
        pipeline.apply(
            Windows.replay(
                List.of(
                    "fast,A,1,1,10,1,EUR,100,A,sale",
                    "fast,B,1,1,64,1,EUR,10,B,sale",
                    "fast,C,1,1,65,1,EUR,1,C,sale")));
    PAssert.that(Windows.summarize(input, 5))
        .containsInAnyOrder(
            "fast-EUR-0,0,100,A.1@1=100/A/sale,",
            "fast-EUR-0,1,110,A.1@1=100/A/sale|B.1@1=10/B/sale,");
    pipeline.run().waitUntilFinish();
  }

  @Test
  void sqlAgainstFlink(@TempDir Path temp) throws Exception {
    var rows = Fixtures.rows();
    Windows.run(rows, temp, 5, 180);
    var first = Windows.read(temp, 5, true);
    var shortPolicy = Windows.read(temp, 5, false);
    var baseline = Windows.read(temp, 180, false);
    assertEquals(9500, first.get("reverse-EUR-0").amount());
    assertEquals(8500, shortPolicy.get("reverse-EUR-0").amount());
    assertEquals(12000, shortPolicy.get("delayed-EUR-0").amount());
    assertEquals(8500, baseline.get("delayed-EUR-0").amount());
    assertEquals(3000, baseline.get("delayed-USD-0").amount());
    assertEquals("X.1", baseline.get("delayed-USD-0").conflicts());
    assertEquals(Reference.query(rows), baseline);
  }
}
