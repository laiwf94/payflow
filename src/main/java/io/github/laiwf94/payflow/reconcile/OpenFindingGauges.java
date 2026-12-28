package io.github.laiwf94.payflow.reconcile;

import io.github.laiwf94.payflow.gateway.PaymentProviders;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Open reconciliation findings as metrics, for the {@code PayflowReconciliationFindingsOpen} alert:
 * per provider with a settlement report, {@code payflow_reconciliation_open_findings} counts the
 * findings {@code GET /ops/reconciliation/findings} lists by default, and {@code
 * payflow_reconciliation_oldest_open_finding_age_seconds} is how long ago the oldest of them was
 * detected.
 *
 * <p>Like {@code StuckOrderGauges}: every instance counts on its own schedule with one aggregate
 * query (over the partial index of open findings), so each reports the same database-wide numbers
 * and the rule takes the {@code max}; the scrape reads the last count. When a count fails the last
 * numbers stay and the age keeps growing, so an outage doesn't make findings look resolved. Every
 * provider has its series from startup, at zero. A resolve or reopen through the operator API
 * counts again at once.
 */
@Component
public class OpenFindingGauges implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(OpenFindingGauges.class);

  private final JdbcClient jdbc;
  private final ReconciliationProperties props;
  private final Clock clock;
  private final Map<String, AtomicLong> open = new TreeMap<>();
  private final Map<String, AtomicReference<Instant>> oldest = new TreeMap<>();
  private ScheduledExecutorService sampler;
  private ScheduledFuture<?> schedule;

  public OpenFindingGauges(
      JdbcClient jdbc,
      PaymentProviders providers,
      ReconciliationProperties props,
      Clock clock,
      MeterRegistry meters) {
    this.jdbc = jdbc;
    this.props = props;
    this.clock = clock;
    for (String provider : providers.settlementReports().keySet()) {
      AtomicLong count = new AtomicLong();
      AtomicReference<Instant> since = new AtomicReference<>();
      open.put(provider, count);
      oldest.put(provider, since);
      Gauge.builder("payflow.reconciliation.open_findings", count, AtomicLong::get)
          .description("reconciliation findings no operator has resolved")
          .tag("provider", provider)
          .register(meters);
      Gauge.builder("payflow.reconciliation.oldest_open_finding_age", since, this::ageSeconds)
          .description("how long ago the oldest open reconciliation finding was detected")
          .tag("provider", provider)
          .baseUnit("seconds")
          .register(meters);
    }
  }

  private double ageSeconds(AtomicReference<Instant> since) {
    Instant at = since.get();
    if (at == null) {
      return 0;
    }
    return Math.max(0, Duration.between(at, clock.instant()).toMillis() / 1e3);
  }

  /** Counts once. Returns false, keeping the last numbers, when the database can't be read. */
  public boolean sample() {
    record Count(String provider, long open, Instant oldest) {}
    try {
      Map<String, Count> found = new HashMap<>();
      jdbc.sql(
              """
              SELECT provider, count(*) AS open, min(detected_at) AS oldest
              FROM reconciliation_findings WHERE resolved_at IS NULL
              GROUP BY provider
              """)
          .query(
              (rs, n) ->
                  new Count(
                      rs.getString("provider"),
                      rs.getLong("open"),
                      rs.getObject("oldest", OffsetDateTime.class).toInstant()))
          .list()
          .forEach(c -> found.put(c.provider(), c));
      for (Map.Entry<String, AtomicLong> e : open.entrySet()) {
        Count c = found.get(e.getKey());
        e.getValue().set(c == null ? 0 : c.open());
        oldest.get(e.getKey()).set(c == null ? null : c.oldest());
      }
      return true;
    } catch (DataAccessException e) {
      log.warn(
          "could not count open reconciliation findings; keeping the last count: {}",
          e.getMessage());
      return false;
    }
  }

  @Override
  public synchronized void start() {
    if (sampler != null) {
      return;
    }
    sampler =
        Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("open-findings").daemon().factory());
    long every = props.findingsSampleInterval().toMillis();
    schedule = sampler.scheduleWithFixedDelay(this::sampleQuietly, 0, every, TimeUnit.MILLISECONDS);
  }

  private void sampleQuietly() {
    try {
      sample();
    } catch (RuntimeException e) {
      // Anything else must not end the schedule, which a thrown exception would.
      log.warn("counting open reconciliation findings failed", e);
    }
  }

  @Override
  public synchronized void stop() {
    if (sampler != null) {
      schedule.cancel(true);
      sampler.shutdownNow();
      sampler = null;
      schedule = null;
    }
  }

  @Override
  public synchronized boolean isRunning() {
    return sampler != null;
  }
}
