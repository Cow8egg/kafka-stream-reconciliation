package reconcile;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;

/** Streams a headed CSV file while bounding the length of every line it holds in memory. */
final class Lines implements AutoCloseable {
  private final Reader in;
  private final int limit;
  private final StringBuilder line = new StringBuilder();

  Lines(Path path, String header, int maxLine) throws IOException {
    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
      throw new IllegalArgumentException("Expected a regular CSV file");
    limit = maxLine;
    in =
        new BufferedReader(
            new InputStreamReader(
                Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS), StandardCharsets.UTF_8),
            1 << 16);
    try {
      if (!header.equals(next())) throw new IllegalArgumentException("Expected exact CSV header");
    } catch (IOException | IllegalArgumentException e) {
      in.close();
      throw e;
    }
  }

  /** The next line without its terminator, or null at the end. */
  String next() throws IOException {
    line.setLength(0);
    int c = in.read();
    if (c < 0) return null;
    for (; c >= 0 && c != '\n'; c = in.read()) {
      if (line.length() == limit) throw new IllegalArgumentException("Oversize CSV line");
      line.append((char) c);
    }
    int end = line.length();
    if (end > 0 && line.charAt(end - 1) == '\r') line.setLength(end - 1);
    return line.toString();
  }

  @Override
  public void close() throws IOException {
    in.close();
  }
}
