package reconcile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.common.TopicPartition;

/** Captures what a consumer finds in a topic next to the windows a stream has published. */
public final class Export {
  private Export() {}

  /** Writes every record between the given offsets. Gaps and stalled partitions are errors. */
  static void consumer(
      Map<String, Object> client, String topic, SortedMap<Integer, Ledger.Range> cut, Path file)
      throws Exception {
    try (var reader = Broker.consumer(client);
        var out =
            Files.newBufferedWriter(
                file, StandardCharsets.US_ASCII, StandardOpenOption.CREATE_NEW)) {
      out.append(Ledger.HEADER).append('\n');
      for (var part : cut.entrySet())
        Broker.drain(
            reader,
            new TopicPartition(topic, part.getKey()),
            part.getValue().start(),
            part.getValue().end(),
            (p, offset, row) -> out.append(p + "," + offset + "," + row + "\n"));
    }
  }

  static void manifest(SortedMap<Integer, Ledger.Range> cut, Path file) throws IOException {
    var text = new StringBuilder("partition,start,end_exclusive\n");
    cut.forEach((p, r) -> text.append(p + "," + r.start() + "," + r.end() + "\n"));
    Files.writeString(file, text, StandardOpenOption.CREATE_NEW);
  }

  private static SortedMap<Integer, Ledger.Range> offsets(
      Map<String, Object> client, String topic) {
    var cut = new TreeMap<Integer, Ledger.Range>();
    try (var reader = Broker.consumer(client)) {
      var parts =
          reader.partitionsFor(topic).stream()
              .map(info -> new TopicPartition(topic, info.partition()))
              .toList();
      var start = reader.beginningOffsets(parts);
      reader
          .endOffsets(parts)
          .forEach(
              (part, end) -> cut.put(part.partition(), new Ledger.Range(start.get(part), end)));
    }
    return cut;
  }

  /**
   * Reads the topic only. Writes cutoff.csv, consumer.csv and one windows file per grace period.
   *
   * @param args Kafka client properties file, topic, stream output directory and a new directory
   * @throws Exception if the topic cannot be read completely or the directory exists
   */
  public static void main(String[] args) throws Exception {
    if (args.length != 4)
      throw new IllegalArgumentException("Expected PROPERTIES TOPIC STREAM_OUTPUT DIRECTORY");
    var client = Stream.client(Path.of(args[0]));
    Path published = Path.of(args[2]), dir = Files.createDirectory(Path.of(args[3]));
    // Windows first. Anything read from Kafka afterwards can only be newer.
    try (var policies = Files.newDirectoryStream(published, "grace-*")) {
      for (Path policy : policies) {
        String grace = policy.getFileName().toString().substring("grace-".length());
        Windows.collect(
            published, Integer.parseInt(grace), dir.resolve("windows-" + grace + ".csv"));
      }
    }
    var cut = offsets(client, args[1]);
    manifest(cut, dir.resolve("cutoff.csv"));
    consumer(client, args[1], cut, dir.resolve("consumer.csv"));
    System.err.println("Exported " + Ledger.describe(cut));
  }
}
