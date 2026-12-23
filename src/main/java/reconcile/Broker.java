package reconcile;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

final class Broker {
  static final String TOPIC = "synthetic-reconcile";
  static final List<TopicPartition> PARTS =
      List.of(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1));

  static Map<String, Object> local() {
    return new HashMap<>(
        Map.of(
            "bootstrap.servers",
            "broker:9092",
            "default.api.timeout.ms",
            60000,
            "request.timeout.ms",
            15000));
  }

  static void seed(Map<String, Object> props, boolean create) throws Exception {
    if (create) create(props, TOPIC);
    try (var check = consumer(props)) {
      if (check.partitionsFor(TOPIC).size() != 2
          || check.endOffsets(PARTS).values().stream().anyMatch(x -> x != 0))
        throw new IllegalStateException("Use an empty two-partition synthetic topic");
    }
    var config = new HashMap<>(props);
    config.put("acks", "all");
    config.put("enable.idempotence", create);
    config.put("delivery.timeout.ms", 60000);
    try (var writer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
      for (String row : Fixtures.rows()) {
        writer
            .send(new ProducerRecord<>(TOPIC, Fixtures.partition(row), Event.parse(row).id(), row))
            .get(65, TimeUnit.SECONDS);
      }
    }
  }

  static void create(Map<String, Object> props, String topic) throws Exception {
    try (var admin = Admin.create(props)) {
      admin
          .createTopics(List.of(new NewTopic(topic, 2, (short) 1)))
          .all()
          .get(65, TimeUnit.SECONDS);
    }
  }

  static KafkaConsumer<String, String> consumer(Map<String, Object> props) {
    var config = new HashMap<>(props);
    config.put("enable.auto.commit", false);
    config.put("allow.auto.create.topics", false);
    return new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
  }

  @FunctionalInterface
  interface Sink {
    void accept(int partition, long offset, String value) throws Exception;
  }

  static Map<TopicPartition, Long> cutoff(KafkaConsumer<String, String> reader) {
    var end = reader.endOffsets(PARTS);
    for (var part : PARTS) {
      long expected =
          Fixtures.rows().stream()
              .filter(row -> Fixtures.partition(row) == part.partition())
              .count();
      if (end.get(part) != expected)
        throw new IllegalStateException(
            "Unexpected source cutoff for partition " + part.partition());
    }
    return end;
  }

  static void drain(
      KafkaConsumer<String, String> reader, TopicPartition part, long from, long until, Sink sink)
      throws Exception {
    reader.assign(List.of(part));
    reader.seek(part, from);
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (from < until) {
      if (System.nanoTime() > deadline)
        throw new IllegalStateException("Incomplete partition before poll deadline");
      for (var record : reader.poll(Duration.ofMillis(500))) {
        if (from == until) return;
        if (record.offset() != from) throw new IllegalStateException("Offset gap");
        sink.accept(part.partition(), from++, record.value());
      }
    }
  }
}
