package reconcile;

import java.util.*;
import java.util.stream.Collectors;

/**
 * The history records all accepted versions. Only the highest accepted revision contributes money.
 */
record Settlement(long amount, String history, String conflicts) {
  static Settlement resolve(Iterable<String> rows) {
    List<Event> events = new ArrayList<>();
    for (String row : rows) events.add(Event.parse(row));
    return of(events);
  }

  static Settlement of(Iterable<Event> events) {
    Map<String, Event> versions = new TreeMap<>();
    Set<String> disputed = new TreeSet<>();
    for (Event e : events) {
      if (e.schema() != 1) continue;
      Event old = versions.putIfAbsent(e.version(), e);
      if (old != null && !old.payload().equals(e.payload())) disputed.add(e.version());
    }
    disputed.forEach(versions::remove);
    Map<String, Event> latest = new HashMap<>();
    for (Event e : versions.values())
      latest.merge(e.id(), e, (a, b) -> a.revision() > b.revision() ? a : b);
    long amount = latest.values().stream().mapToLong(Event::cents).reduce(0L, Math::addExact);
    return new Settlement(
        amount,
        versions.values().stream().map(Event::payload).collect(Collectors.joining("|")),
        String.join("|", disputed));
  }

  String csv() {
    return amount + "," + history + "," + conflicts;
  }
}
