package reconcile;

import java.util.*;

/** One posting. Times are UTC minutes since the selected epoch. */
record Event(
    String schedule,
    String id,
    int revision,
    int time,
    int arrival,
    int schema,
    String currency,
    long cents,
    String order,
    String kind) {
  Event {
    if (!schedule.matches("[A-Za-z][A-Za-z0-9_]{0,31}")
        || !id.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,39}")
        || !order.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,39}")
        || revision < 1
        || revision > 99
        || time < 0
        || arrival < time
        || arrival > 999999999
        || schema < 1
        || !currency.matches("[A-Z]{3}")
        || cents < -1000000000L
        || cents > 1000000000L
        || !Set.of("sale", "revision", "refund").contains(kind)
        || (kind.equals("refund") != (cents < 0))
        || (kind.equals("revision") != (revision > 1)))
      throw new IllegalArgumentException("Invalid posting");
  }

  static Event parse(String line) {
    if (line.length() > 192) throw new IllegalArgumentException("Oversize posting");
    var f = line.split(",", -1);
    if (f.length != 10) throw new IllegalArgumentException("Expected ten fields");
    return new Event(
        f[0],
        f[1],
        Integer.parseInt(f[2]),
        Integer.parseInt(f[3]),
        Integer.parseInt(f[4]),
        Integer.parseInt(f[5]),
        f[6],
        Long.parseLong(f[7]),
        f[8],
        f[9]);
  }

  String key() {
    return schedule + "-" + currency + "-" + time / 60;
  }

  String version() {
    return id + "." + revision;
  }

  String payload() {
    return version() + "@" + time + "=" + cents + "/" + order + "/" + kind;
  }

  boolean missed(int grace) {
    return arrival >= (time / 60 + 1) * 60 + grace;
  }
}
