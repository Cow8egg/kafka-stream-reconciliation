package reconcile;

import java.util.*;

final class Fixtures {
  static List<String> rows() {
    List<String> data = new ArrayList<>();
    for (String run : List.of("fast", "reverse", "delayed")) {
      int sale = run.equals("reverse") ? 15 : 4;
      int refund = run.equals("delayed") ? 183 : 8;
      int revision =
          switch (run) {
            case "fast" -> 35;
            case "reverse" -> 63;
            default -> 192;
          };
      data.add(run + ",A,1,2," + sale + ",1,EUR,12000,A,sale");
      data.add(run + ",A,1,2," + (sale + 1) + ",1,EUR,12000,A,sale");
      data.add(run + ",R,1,7," + refund + ",1,EUR,-2500,A,refund");
      data.add(run + ",A,2,20," + revision + ",1,EUR,11000,A,revision");
      data.add(run + ",B,1,12,17,1,USD,3000,B,sale");
      data.add(run + ",X,1,23,24,1,USD,400,X,sale");
      data.add(run + ",X,1,23,25,1,USD,410,X,sale");
      data.add(run + ",Y,1,26,27,2,USD,600,Y,sale");
      data.add(run + ",C,1,61,65,1,EUR,700,C,sale");
    }
    data.sort(Comparator.comparingInt(s -> Event.parse(s).arrival()));
    return List.copyOf(data);
  }

  static int partition(String row) {
    return Event.parse(row).currency().equals("EUR") ? 0 : 1;
  }
}
