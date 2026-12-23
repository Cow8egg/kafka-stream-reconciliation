package reconcile;

import java.nio.file.Path;

/** Internal Kafka consumer subprocess for the disposable lab. */
public final class Worker {
  private Worker() {}

  /**
   * Persists the sink before recording progress. Exit 73 emulates loss of the worker at that
   * boundary.
   *
   * @param args temporary journal directory and mode (crash, partial or resume)
   * @throws Exception on storage, broker or cutoff failure
   */
  public static void main(String[] args) throws Exception {
    try (var journal = new Journal(Path.of(args[0]));
        var reader = Broker.consumer(Broker.local())) {
      var end = Broker.cutoff(reader);
      for (var part : Broker.PARTS) {
        if (args[1].equals("partial") && part.partition() == 1) continue;
        Broker.drain(
            reader,
            part,
            journal.cursor(part.partition()),
            end.get(part),
            (p, pos, row) -> {
              boolean inserted = journal.append(p, pos, row);
              if (args[1].equals("crash") && p == 0 && pos == 3) {
                System.out.println(
                    "FAULT worker exit after sink ACK partition=0 offset=3 before cursor update");
                Runtime.getRuntime().halt(73);
              }
              if (!inserted)
                System.out.println("RETRY acknowledged offset=" + pos + " duplicate sink writes=0");
              journal.advance(p, pos + 1);
            });
      }
    }
  }
}
