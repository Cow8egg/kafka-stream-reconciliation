package reconcile;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Sorts more ASCII lines than fit in memory. Ordered runs go to private temporary files and are
 * merged a bounded number at a time, so neither heap nor open files grow with the input.
 */
final class Spill implements AutoCloseable {
  private static final int FAN_IN = 64;
  private static final int LINE_OVERHEAD = 64;

  private final Path dir;
  private final long budget;
  private final Deque<Path> runs = new ArrayDeque<>();
  private List<String> batch = new ArrayList<>();
  private long used;

  Spill(Path parent, long budgetBytes) throws IOException {
    dir = Files.createTempDirectory(parent, "sort-");
    budget = budgetBytes;
  }

  void add(String line) throws IOException {
    batch.add(line);
    used += line.length() + LINE_OVERHEAD;
    if (used >= budget) flush();
  }

  private void flush() throws IOException {
    if (batch.isEmpty()) return;
    batch.sort(null);
    Path run = Files.createTempFile(dir, "run", "");
    try (var out = Files.newBufferedWriter(run, StandardCharsets.US_ASCII)) {
      for (String line : batch) out.append(line).append('\n');
    }
    runs.add(run);
    batch = new ArrayList<>();
    used = 0;
  }

  /** Ends the input. Returns every line, repeats included, in ascending order. */
  Cursor sorted() throws IOException {
    flush();
    while (runs.size() > FAN_IN) {
      List<Path> group = new ArrayList<>();
      while (group.size() < FAN_IN) group.add(runs.remove());
      Path merged = Files.createTempFile(dir, "run", "");
      try (var in = new Cursor(group);
          var out = Files.newBufferedWriter(merged, StandardCharsets.US_ASCII)) {
        for (String line = in.next(); line != null; line = in.next()) out.append(line).append('\n');
      }
      for (Path p : group) Files.delete(p);
      runs.add(merged);
    }
    return new Cursor(runs);
  }

  @Override
  public void close() throws IOException {
    try (var files = Files.list(dir)) {
      for (Path p : files.toList()) Files.delete(p);
    }
    Files.delete(dir);
  }

  private static final class Source {
    final BufferedReader reader;
    String line;

    Source(Path run) throws IOException {
      reader = Files.newBufferedReader(run, StandardCharsets.US_ASCII);
    }
  }

  static final class Cursor implements AutoCloseable {
    private final List<Source> open = new ArrayList<>();
    private final PriorityQueue<Source> heads =
        new PriorityQueue<>(Comparator.comparing((Source s) -> s.line));

    private Cursor(Collection<Path> runs) throws IOException {
      try {
        for (Path run : runs) {
          var source = new Source(run);
          open.add(source);
          advance(source);
        }
      } catch (IOException e) {
        close();
        throw e;
      }
    }

    private void advance(Source source) throws IOException {
      source.line = source.reader.readLine();
      if (source.line != null) heads.add(source);
    }

    /** The next line in order, or null at the end. */
    String next() throws IOException {
      var source = heads.poll();
      if (source == null) return null;
      String line = source.line;
      advance(source);
      return line;
    }

    @Override
    public void close() throws IOException {
      for (var source : open) source.reader.close();
    }
  }
}
