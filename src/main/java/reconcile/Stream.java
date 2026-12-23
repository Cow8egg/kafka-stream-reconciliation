package reconcile;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.kafka.*;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.joda.time.Duration;
import org.joda.time.Instant;

/** Unbounded Kafka to Flink job that publishes a revenue total for every hour and currency. */
public final class Stream {
  private Stream() {}

  /** Moves the partition clock from the timestamp into the line and restores the event time. */
  private static final class Position extends DoFn<KafkaRecord<String, String>, String> {
    @ProcessElement
    public void name(
        @Element KafkaRecord<String, String> r,
        @Timestamp Instant clock,
        OutputReceiver<String> out) {
      String row = r.getKV().getValue();
      out.outputWithTimestamp(
          r.getPartition() + "@" + r.getOffset() + "@" + clock.getMillis() / 60000 + "," + row,
          new Instant(Event.parse(row).time() * 60000L));
    }

    @Override
    @SuppressWarnings("deprecation") // The only way to move a timestamp back.
    public Duration getAllowedTimestampSkew() {
      return Duration.millis(Long.MAX_VALUE);
    }
  }

  static PCollection<String> source(
      Pipeline pipeline, Map<String, Object> client, String topic, boolean live) {
    var config = new HashMap<>(client);
    String servers = (String) config.remove("bootstrap.servers");
    if (servers == null) throw new IllegalArgumentException("Set bootstrap.servers");
    config.put("auto.offset.reset", "earliest");
    config.put("allow.auto.create.topics", false);
    return pipeline
        .apply(
            "kafka",
            KafkaIO.<String, String>read()
                .withBootstrapServers(servers)
                .withTopic(topic)
                .withKeyDeserializer(StringDeserializer.class)
                .withValueDeserializer(StringDeserializer.class)
                .withConsumerConfigUpdates(config)
                .withTimestampPolicyFactory(
                    (TimestampPolicyFactory<String, String>)
                        (partition, restored) -> new ArrivalClock(live, restored)))
        .apply("position", ParDo.of(new Position()))
        .setCoder(StringUtf8Coder.of());
  }

  static PipelineResult run(
      Map<String, Object> client,
      String topic,
      Path output,
      int[] policies,
      boolean live,
      List<String> flink)
      throws IOException {
    var options = new ArrayList<>(flink);
    options.add("--runner=FlinkRunner");
    options.add("--streaming=true");
    options.add("--checkpointingMode=EXACTLY_ONCE");
    options.add("--externalizedCheckpointsEnabled=true");
    options.add("--retainExternalizedCheckpointsOnCancellation=true");
    options.add("--maxBundleTimeMills=20");
    options.add("--autoWatermarkInterval=20");
    var pipeline =
        Pipeline.create(PipelineOptionsFactory.fromArgs(options.toArray(String[]::new)).create());
    var input = source(pipeline, client, topic, live);
    for (int grace : policies) {
      Path dir = Files.createDirectories(Windows.directory(output, grace));
      Windows.summarize(input, grace)
          .apply("publish-" + grace, ParDo.of(new Windows.Publish(dir.toString())));
    }
    return pipeline.run();
  }

  static Map<String, Object> client(Path file) throws IOException {
    var properties = new Properties();
    try (var in = Files.newBufferedReader(file)) {
      properties.load(in);
    }
    var config = new HashMap<String, Object>();
    for (String name : properties.stringPropertyNames())
      config.put(name, properties.getProperty(name));
    return config;
  }

  /**
   * Settings of an in-process Flink that keeps its checkpoints beside the output. A second start
   * with the same output directory continues from the newest one.
   */
  private static List<String> embedded(Path output) throws IOException {
    Path checkpoints = Files.createDirectories(output.resolve("checkpoints"));
    Optional<Path> resume = Optional.empty();
    try (var jobs = Files.list(checkpoints)) {
      for (Path job :
          jobs.sorted(Comparator.comparingLong((Path p) -> p.toFile().lastModified()).reversed())
              .toList()) {
        resume = Cluster.newestCheckpoint(job);
        if (resume.isPresent()) break;
      }
    }
    Path conf = Files.createDirectories(output.resolve("conf"));
    Files.writeString(
        conf.resolve("config.yaml"),
        "jobmanager.bind-host: 127.0.0.1\ntaskmanager.bind-host: 127.0.0.1\n"
            + "taskmanager.host: 127.0.0.1\nrest.bind-address: 127.0.0.1\n"
            + "execution.checkpointing.storage: filesystem\nexecution.checkpointing.dir: "
            + checkpoints.toUri()
            + resume.map(p -> "\nexecution.state-recovery.path: " + p.toUri()).orElse("")
            + "\n");
    System.err.println(resume.map(p -> "Resuming from " + p).orElse("Starting at offset zero"));
    return List.of(
        "--flinkMaster=[local]", "--flinkConfDir=" + conf, "--checkpointingInterval=5000");
  }

  /**
   * Runs until cancelled. Without Flink options it starts an in-process Flink that resumes by
   * itself.
   *
   * @param args Kafka client properties file, topic, output directory, comma separated grace
   *     minutes, recorded or live clock, then Flink runner options
   * @throws Exception on invalid settings or job failure
   */
  public static void main(String[] args) throws Exception {
    if (args.length < 5 || !Set.of("recorded", "live").contains(args[4]))
      throw new IllegalArgumentException(
          "Expected PROPERTIES TOPIC OUTPUT GRACE[,GRACE] recorded|live [Flink options]");
    int[] policies = Arrays.stream(args[3].split(",")).mapToInt(Integer::parseInt).toArray();
    for (int grace : policies)
      if (grace < 1 || grace > 1440)
        throw new IllegalArgumentException("Grace must be 1 to 1440 minutes");
    Path output = Files.createDirectories(Path.of(args[2]).toAbsolutePath());
    List<String> flink = List.of(args).subList(5, args.length);
    run(
        client(Path.of(args[0])),
        args[1],
        output,
        policies,
        args[4].equals("live"),
        flink.isEmpty() ? embedded(output) : flink);
  }
}
