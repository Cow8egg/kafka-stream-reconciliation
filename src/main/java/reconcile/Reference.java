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
        while (rs.next())
          result.put(
              rs.getString(1), new Settlement(rs.getLong(2), rs.getString(3), rs.getString(4)));
      }
    }
    return result;
  }
}
