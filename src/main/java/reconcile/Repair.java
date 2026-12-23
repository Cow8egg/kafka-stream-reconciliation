package reconcile;

import java.util.*;

final class Repair {
  static Set<String> differences(
      Map<String, Settlement> current, Map<String, Settlement> reference) {
    var keys = new TreeSet<>(reference.keySet());
    keys.addAll(current.keySet());
    keys.removeIf(k -> Objects.equals(current.get(k), reference.get(k)));
    return keys;
  }

  // The SQL oracle identifies the dirty keys but never supplies replacement values.
  static Map<String, Settlement> replace(
      Map<String, Settlement> current, List<String> source, Set<String> keys) {
    var result = new TreeMap<>(current);
    Map<String, List<String>> selected = new HashMap<>();
    for (String row : source) {
      String bucket = Event.parse(row).key();
      if (keys.contains(bucket)) selected.computeIfAbsent(bucket, k -> new ArrayList<>()).add(row);
    }
    for (String key : keys) {
      List<String> slice = selected.getOrDefault(key, List.of());
      if (slice.isEmpty()) result.remove(key);
      else result.put(key, Settlement.resolve(slice));
    }
    return result;
  }

  static void verifySource(List<String> observed) {
    var expected = Fixtures.rows().stream().sorted().toList();
    if (!observed.stream().sorted().toList().equals(expected))
      throw new IllegalStateException("Missing or altered source rows");
  }
}
