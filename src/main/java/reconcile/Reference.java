package reconcile;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

final class Reference {
  // Read the immutable producer rows, independently of the consumer and Java event reducer.
  static Map<String, Settlement> query(List<String> rows) throws Exception {
    var result = new TreeMap<String, Settlement>();
    try (var conn = DriverManager.getConnection("jdbc:h2:mem:");
        var stmt = conn.createStatement();
        var in = Objects.requireNonNull(Reference.class.getResourceAsStream("/reference.sql"))) {
      stmt.execute(
          "CREATE TABLE source_data(bucket VARCHAR,event_id VARCHAR,revision INT,event_minute"
              + " INT,cents BIGINT,order_id VARCHAR,kind VARCHAR,schema_id INT)");
      try (var put = conn.prepareStatement("INSERT INTO source_data VALUES(?,?,?,?,?,?,?,?)")) {
        for (String row : rows) {
          String[] f = row.split(",");
          put.setString(1, f[0] + "-" + f[6] + "-" + Integer.parseInt(f[3]) / 60);
          int i = 2;
          for (int field : new int[] {1, 2, 3, 7, 8, 9, 5}) put.setString(i++, f[field]);
          put.addBatch();
        }
        put.executeBatch();
      }
      try (var rs = stmt.executeQuery(new String(in.readAllBytes(), StandardCharsets.UTF_8))) {
        String bucket = null;
        long total = 0;
        var history = new StringJoiner("|");
        var conflicts = new StringJoiner("|");
        while (rs.next()) {
          if (!rs.getString(1).equals(bucket)) {
            if (bucket != null)
              result.put(bucket, new Settlement(total, history.toString(), conflicts.toString()));
            bucket = rs.getString(1);
            total = rs.getLong(2);
            history = new StringJoiner("|");
            conflicts = new StringJoiner("|");
          }
          String entry = rs.getString(4);
          if (entry != null) (rs.getBoolean(3) ? conflicts : history).add(entry);
        }
        if (bucket != null)
          result.put(bucket, new Settlement(total, history.toString(), conflicts.toString()));
      }
    }
    return result;
  }
}
