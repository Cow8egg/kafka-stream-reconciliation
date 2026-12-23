package reconcile;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import java.util.*;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.*;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WindowsTest {
  @Test
  void testBoundary() {
    var pipeline = Pipeline.create();
    var input =
        pipeline.apply(
            Replay.of(
                List.of(
                    "fast,A,1,1,10,1,EUR,100,A,sale",
                    "fast,B,1,1,64,1,EUR,10,B,sale",
                    "fast,C,1,1,65,1,EUR,1,C,sale")));
    PAssert.that(Windows.summarize(input, 5))
        .containsInAnyOrder("fast-EUR-0,0,100,100,0@0-1", "fast-EUR-0,1,110,110,0@0-2");
    pipeline.run().waitUntilFinish();
  }

  /** After a restart Flink has no watermark yet. A closed hour must stay closed regardless. */
  @Test
  void closedHourStaysClosedWithoutWatermark() {
    var pipeline = Pipeline.create();
    var input =
        pipeline.apply(
            Create.of(
                "0@7@65,fast,A,1,1,65,1,EUR,100,A,sale",
                "0@8@65,fast,B,1,2,3,1,USD,5,B,sale",
                "0@9@64,fast,C,1,1,64,1,EUR,40,C,sale"));
    PAssert.that(Windows.summarize(input, 5)).containsInAnyOrder("fast-EUR-0,0,40,40,0@9-10");
    assertDoesNotThrow(() -> pipeline.run().waitUntilFinish());
  }

  /** Runs the published transform on Flink under an exact watermark. */
  static void flink(List<String> rows, Path dir, int... policies) throws Exception {
    var pipeline =
        Pipeline.create(
            PipelineOptionsFactory.fromArgs(
                    "--runner=FlinkRunner",
                    "--flinkMaster=[local]",
                    "--parallelism=1",
                    "--streaming=true",
                    "--checkpointingInterval=60000",
                    "--maxBundleSize=1")
                .create());
    var input = pipeline.apply(Replay.of(rows));
    for (int grace : policies) {
      Path output = Files.createDirectories(Windows.directory(dir, grace));
      Windows.summarize(input, grace).apply("save-" + grace, ParDo.of(new Save(output.toString())));
    }
    assertEquals(
        PipelineResult.State.DONE, pipeline.run().waitUntilFinish(Duration.standardSeconds(90)));
  }

  private static final class Save extends DoFn<String, Void> {
    private final Windows.Publish publish;

    Save(String dir) {
      publish = new Windows.Publish(dir);
    }

    @ProcessElement
    public void save(@Element String line) throws Exception {
      publish.save(line);
    }
  }

  @Test
  void sqlAgainstFlink(@TempDir Path temp) throws Exception {
    var rows = Fixtures.rows();
    flink(rows, temp, 5, 180);
    var first = Windows.read(temp, 5, true);
    var shortPolicy = Windows.read(temp, 5, false);
    var baseline = Windows.read(temp, 180, false);
    assertEquals(9500, first.get("reverse-EUR-0"));
    assertEquals(8500, shortPolicy.get("reverse-EUR-0"));
    assertEquals(12000, shortPolicy.get("delayed-EUR-0"));
    assertEquals(8500, baseline.get("delayed-EUR-0"));
    assertEquals(3000, baseline.get("delayed-USD-0"));
    var reference = new TreeMap<String, Long>();
    Reference.query(rows).forEach((key, value) -> reference.put(key, value.amount()));
    assertEquals(reference, baseline);
  }

  /** The offline model must predict what Flink really emits, or explanations would be guesses. */
  @Test
  void modelPredictsFlink(@TempDir Path temp) throws Exception {
    var random = new Random(20);
    for (int run = 0; run < 4; run++) {
      Path dir = Files.createDirectory(temp.resolve("run-" + run));
      var rows = Feed.byArrival(Replay.random(random, 60));
      int[] once = new int[rows.size()];
      Arrays.fill(once, 1);
      int grace = 1 + random.nextInt(200);
      flink(rows, dir, grace);
      var files = Replay.exports(dir, rows, once);
      Path windows = dir.resolve("windows.csv");
      Windows.collect(dir, grace, windows);
      var modelled = new StringBuilder();
      var real = new StringBuilder();
      Compare.explain(files[0], files[1], files[2], grace, null, dir, modelled);
      var outcome = Compare.explain(files[0], files[1], files[2], grace, windows, dir, real);
      assertEquals(modelled.toString(), real.toString());
      assertTrue(outcome.complete());
    }
  }

  @Test
  void arrivalClockNeverPassesWhatWasRead() {
    var ctx =
        new org.apache.beam.sdk.io.kafka.TimestampPolicy.PartitionContext() {
          @Override
          public long getMessageBacklog() {
            return 0;
          }

          @Override
          public Instant getBacklogCheckTime() {
            return new Instant(600 * 60000L);
          }
        };
    var recorded = new ArrivalClock(false, Optional.of(new Instant(7)));
    assertEquals(new Instant(7), recorded.getWatermark(ctx));
    assertEquals(new Instant(90 * 60000L), recorded.getTimestampForRecord(ctx, record(2, 90)));
    assertEquals(new Instant(90 * 60000L), recorded.getWatermark(ctx));
    assertEquals(new Instant(90 * 60000L), recorded.getTimestampForRecord(ctx, record(3, 80)));
    assertEquals(new Instant(90 * 60000L), recorded.getWatermark(ctx));
    var live = new ArrivalClock(true, Optional.empty());
    assertEquals(new Instant(598 * 60000L), live.getWatermark(ctx));
  }

  private static org.apache.beam.sdk.io.kafka.KafkaRecord<String, String> record(
      int time, int arrival) {
    return new org.apache.beam.sdk.io.kafka.KafkaRecord<>(
        "t",
        0,
        0,
        0,
        org.apache.beam.sdk.io.kafka.KafkaTimestampType.CREATE_TIME,
        null,
        "A",
        "fast,A,1," + time + "," + arrival + ",1,EUR,1,A,sale");
  }

  /** Without this method the reader thread of KafkaIO dies unseen and the job reads nothing. */
  @Test
  void kafkaClientStillFitsBeam() throws Exception {
    assertNotNull(org.apache.kafka.clients.consumer.Consumer.class.getMethod("poll", long.class));
  }

  @Test
  void offsetRangesKeepRepeats() {
    var positions = new ArrayList<long[]>();
    for (long[] p : new long[][] {{1, 5}, {0, 41}, {0, 40}, {0, 40}, {0, 43}}) positions.add(p);
    assertEquals("0@40-41|0@40-42|0@43-44|1@5-6", Windows.ranges(positions));
  }
}
