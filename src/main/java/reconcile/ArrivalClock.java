package reconcile;

import java.util.Optional;
import org.apache.beam.sdk.io.kafka.KafkaRecord;
import org.apache.beam.sdk.io.kafka.TimestampPolicy;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * Clock of one Kafka partition: the highest ingestion minute read so far. It is the watermark and
 * also stamps every record, so the pipeline can tell how late a posting was when it was read. That
 * verdict depends only on the partition order and survives a restart. The watermark inside Flink
 * does not: it starts over and would let postings of long closed hours back in.
 */
final class ArrivalClock extends TimestampPolicy<String, String> {
  /** Ingestion stamps are whole minutes and may trail the broker check a little. */
  static final Duration IDLE_LAG = Duration.standardMinutes(2);

  private final boolean live;
  private Instant watermark;

  /**
   * @param live whether an idle partition follows the wall clock. Recorded minutes must not.
   * @param restored watermark in the checkpoint this partition resumes from
   */
  ArrivalClock(boolean live, Optional<Instant> restored) {
    this.live = live;
    watermark = restored.orElse(BoundedWindow.TIMESTAMP_MIN_VALUE);
  }

  private void advance(Instant to) {
    if (to.isAfter(watermark)) watermark = to;
  }

  @Override
  public Instant getTimestampForRecord(PartitionContext ctx, KafkaRecord<String, String> record) {
    Event e = Event.parse(record.getKV().getValue());
    advance(new Instant(e.arrival() * 60000L));
    return watermark;
  }

  @Override
  public Instant getWatermark(PartitionContext ctx) {
    if (live && ctx.getMessageBacklog() == 0) advance(ctx.getBacklogCheckTime().minus(IDLE_LAG));
    return watermark;
  }
}
