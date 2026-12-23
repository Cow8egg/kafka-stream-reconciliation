package reconcile;

import java.util.*;

final class Common {
  static Map<String, Object> oauth(String host, Class<?> handler) {
    var props = Broker.local();
    props.put("bootstrap.servers", host);
    props.put("security.protocol", "SASL_SSL");
    props.put("ssl.endpoint.identification.algorithm", "https");
    props.put("sasl.mechanism", "OAUTHBEARER");
    props.put(
        "sasl.jaas.config",
        "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;");
    props.put("sasl.login.callback.handler.class", handler);
    return props;
  }

  static List<String> snapshot(Map<String, Object> props) throws Exception {
    List<String> records = new ArrayList<>();
    try (var reader = Broker.consumer(props)) {
      var cut = Broker.cutoff(reader);
      for (var p : Broker.PARTS) {
        Broker.drain(
            reader,
            p,
            0,
            cut.get(p),
            (part, offset, row) -> {
              if (Fixtures.partition(row) != part)
                throw new IllegalStateException("Partition mismatch");
              records.add(row);
            });
      }
    }
    Repair.verifySource(records);
    return records;
  }

  static void check(Map<String, Object> config) {
    if (!"SASL_SSL".equals(config.get("security.protocol"))
        || !"OAUTHBEARER".equals(config.get("sasl.mechanism"))
        || !"https".equals(config.get("ssl.endpoint.identification.algorithm")))
      throw new IllegalStateException("TLS/OAuth configuration regression");
  }
}
