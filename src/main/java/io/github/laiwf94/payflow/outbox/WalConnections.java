package io.github.laiwf94.payflow.outbox;

import java.sql.DriverManager;
import java.util.Properties;
import org.jspecify.annotations.Nullable;
import org.postgresql.PGProperty;

/** The WAL relay's own connections, outside the pool: they live as long as it streams. */
final class WalConnections {

  private WalConnections() {}

  static WalRelay.Connections of(String url, @Nullable String user, @Nullable String password) {
    return replication -> {
      Properties p = new Properties();
      if (user != null) {
        PGProperty.USER.set(p, user);
      }
      if (password != null) {
        PGProperty.PASSWORD.set(p, password);
      }
      PGProperty.TCP_KEEP_ALIVE.set(p, true);
      if (replication) {
        PGProperty.APPLICATION_NAME.set(p, "payflow-wal-relay");
        PGProperty.REPLICATION.set(p, "database");
        // Replication connections take only the simple query protocol.
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(p, "10");
        PGProperty.PREFER_QUERY_MODE.set(p, "simple");
      } else {
        PGProperty.APPLICATION_NAME.set(p, "payflow-wal-relay-fence");
      }
      return DriverManager.getConnection(url, p);
    };
  }
}
