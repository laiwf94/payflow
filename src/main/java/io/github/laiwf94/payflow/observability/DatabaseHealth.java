package io.github.laiwf94.payflow.observability;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * The {@code db} component of readiness, in place of Spring Boot's own, which asks a pooled
 * connection {@code isValid(0)}: no time limit. A database that stops answering without closing its
 * sockets (a hung primary, a stalled disk, a partition) left that call, and so {@code /readyz},
 * waiting until the database came back, and every probe in the meantime piled up behind it.
 *
 * <p>Here the check is bounded twice: borrowing a connection waits no longer than the pool's {@code
 * connection-timeout}, and the connection then has {@link #TIMEOUT} to answer, which the PostgreSQL
 * driver enforces as a socket timeout. Either way the answer is {@code DOWN} within a few seconds,
 * so the instance leaves rotation while the database is gone and rejoins on the first probe after
 * it returns.
 */
@Component("dbHealthIndicator")
public class DatabaseHealth implements HealthIndicator {

  /** How long a borrowed connection has to answer the check. */
  static final Duration TIMEOUT = Duration.ofSeconds(2);

  private final DataSource dataSource;

  public DatabaseHealth(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  @Override
  public Health health() {
    try (Connection c = dataSource.getConnection()) {
      if (c.isValid((int) TIMEOUT.toSeconds())) {
        return Health.up().build();
      }
      return Health.down()
          .withDetail("reason", "no answer within " + TIMEOUT.toSeconds() + " s")
          .build();
    } catch (SQLException e) {
      return Health.down(e).build();
    }
  }
}
