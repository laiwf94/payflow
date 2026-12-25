package io.github.laiwf94.payflow.support;

import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestPlan;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Takes a last look at the shared database when the suite ends, for the events written after the
 * last {@link Db#truncateAll}, then writes {@link EventContract}'s report. Registered with the
 * JUnit Platform launcher through {@code META-INF/services}, like {@link LogScanListener}.
 */
public final class EventContractListener implements TestExecutionListener {

  @Override
  public void testPlanExecutionFinished(TestPlan testPlan) {
    if (EventContract.used()) {
      SingleConnectionDataSource ds =
          new SingleConnectionDataSource(
              Containers.POSTGRES.getJdbcUrl(),
              Containers.POSTGRES.getUsername(),
              Containers.POSTGRES.getPassword(),
              true);
      try {
        EventContract.scan(JdbcClient.create(ds));
      } finally {
        ds.destroy();
      }
    }
    EventContract.report();
  }
}
