package reconcile;

import java.nio.file.Path;
import java.sql.*;
import java.util.*;

final class Journal implements AutoCloseable {
  private final Connection db;

  Journal(Path path) throws SQLException {
    db =
        DriverManager.getConnection(
            "jdbc:h2:file:" + path.toAbsolutePath().resolve("ledger") + ";WRITE_DELAY=0");
    try (var stmt = db.createStatement()) {
      stmt.execute(
          "CREATE TABLE IF NOT EXISTS sink(part INT, pos BIGINT, payload VARCHAR(128), PRIMARY"
              + " KEY(part,pos))");
      stmt.execute("CREATE TABLE IF NOT EXISTS progress(part INT PRIMARY KEY, next_pos BIGINT)");
    }
  }

  long cursor(int part) throws SQLException {
    try (var stmt = db.prepareStatement("SELECT next_pos FROM progress WHERE part=?")) {
      stmt.setInt(1, part);
      try (var rs = stmt.executeQuery()) {
        return rs.next() ? rs.getLong(1) : 0;
      }
    }
  }

  boolean append(int part, long pos, String row) throws SQLException {
    try (var stmt = db.prepareStatement("SELECT payload FROM sink WHERE part=? AND pos=?")) {
      stmt.setInt(1, part);
      stmt.setLong(2, pos);
      try (var rs = stmt.executeQuery()) {
        if (rs.next()) {
          if (!row.equals(rs.getString(1)))
            throw new IllegalStateException("Changed payload at acknowledged offset");
          return false;
        }
      }
    }
    try (var stmt = db.prepareStatement("INSERT INTO sink VALUES(?,?,?)")) {
      stmt.setInt(1, part);
      stmt.setLong(2, pos);
      stmt.setString(3, row);
      stmt.executeUpdate();
    }
    return true;
  }

  void advance(int part, long next) throws SQLException {
    try (var stmt = db.prepareStatement("MERGE INTO progress KEY(part) VALUES(?,?)")) {
      stmt.setInt(1, part);
      stmt.setLong(2, next);
      stmt.executeUpdate();
    }
  }

  List<String> snapshot() throws SQLException {
    List<String> rows = new ArrayList<>();
    try (var stmt = db.createStatement();
        var rs = stmt.executeQuery("SELECT payload FROM sink ORDER BY part,pos")) {
      while (rs.next()) rows.add(rs.getString(1));
    }
    return rows;
  }

  @Override
  public void close() throws SQLException {
    db.close();
  }
}
