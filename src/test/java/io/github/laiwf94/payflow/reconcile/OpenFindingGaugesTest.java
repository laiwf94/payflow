package io.github.laiwf94.payflow.reconcile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import io.github.laiwf94.payflow.gateway.PaymentProviders;
import io.github.laiwf94.payflow.support.Db;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * The open-finding gauges against real Postgres: counts per provider of findings no operator has
 * resolved and the age of each provider's oldest, and through a database outage the last count held
 * and the age still growing, so an outage never makes findings look resolved.
 */
@SpringBootTest
class OpenFindingGaugesTest {

  @Autowired JdbcClient jdbc;
  @Autowired DataSource dataSource;
  @Autowired PaymentProviders providers;

  private final Instant t0 = Instant.now().truncatedTo(ChronoUnit.SECONDS);
  private final AtomicReference<Instant> now = new AtomicReference<>(t0);
  private final Clock clock =
      new Clock() {
        @Override
        public ZoneOffset getZone() {
          return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
          return this;
        }

        @Override
        public Instant instant() {
          return now.get();
        }
      };

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
  }

  private static ReconciliationProperties props(Duration sampleEvery) {
    return new ReconciliationProperties(
        false,
        Duration.ofMinutes(10),
        Duration.ofHours(2),
        Duration.ofMinutes(15),
        7,
        500,
        Duration.ofMinutes(5),
        sampleEvery);
  }

  private UUID extra(String provider, Instant detectedAt, boolean resolved) {
    UUID id = UUID.randomUUID();
    jdbc.sql(
            """
            INSERT INTO reconciliation_findings (id, provider, settlement_date, kind, movement,
                subject, provider_id, payment_reference, settled_minor, currency, detected_at,
                resolved_at, resolved_by, resolution, resolution_reason)
            VALUES (:id, :provider, :day, 'extra', 'capture', :subject, 'pay_1', 'not-ours',
                700, 'EUR', :at, :resolvedAt, :by, :resolution, :reason)
            """)
        .param("id", id)
        .param("provider", provider)
        .param("day", LocalDate.ofInstant(detectedAt, ZoneOffset.UTC))
        .param("subject", id.toString())
        .param("at", OffsetDateTime.ofInstant(detectedAt, ZoneOffset.UTC))
        .param("resolvedAt", resolved ? OffsetDateTime.ofInstant(t0, ZoneOffset.UTC) : null)
        .param("by", resolved ? "ops" : null)
        .param("resolution", resolved ? "not_an_error" : null)
        .param("reason", resolved ? "test traffic" : null)
        .update();
    return id;
  }

  private static double open(SimpleMeterRegistry r, String provider) {
    return r.get("payflow.reconciliation.open_findings").tag("provider", provider).gauge().value();
  }

  private static double age(SimpleMeterRegistry r, String provider) {
    return r.get("payflow.reconciliation.oldest_open_finding_age")
        .tag("provider", provider)
        .gauge()
        .value();
  }

  @Test
  void countsOpenFindingsPerProviderAndHoldsThemThroughAnOutage() {
    DelegatingDataSource db = new DelegatingDataSource(dataSource);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    OpenFindingGauges g =
        new OpenFindingGauges(
            JdbcClient.create(db), providers, props(Duration.ofMinutes(1)), clock, registry);
    assertThat(providers.settlementReports().keySet())
        .containsExactlyInAnyOrder("primary", "secondary");

    // Before the first count, and with nothing found, every provider reads zero.
    assertThat(open(registry, "primary")).isZero();
    assertThat(g.sample()).isTrue();
    assertThat(open(registry, "secondary")).isZero();
    assertThat(age(registry, "secondary")).isZero();

    extra("primary", t0.minus(Duration.ofHours(30)), false);
    extra("primary", t0.minus(Duration.ofHours(3)), false);
    // A resolved finding counts for nothing, however old.
    extra("primary", t0.minus(Duration.ofDays(9)), true);
    extra("secondary", t0.minus(Duration.ofDays(2)), true);
    assertThat(g.sample()).isTrue();
    assertThat(open(registry, "primary")).isEqualTo(2);
    assertThat(age(registry, "primary")).isCloseTo(30 * 3600, within(0.01));
    assertThat(open(registry, "secondary")).isZero();
    assertThat(age(registry, "secondary")).isZero();

    // The database goes away: the count stays and the age keeps growing.
    db.setTargetDataSource(new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/none"));
    now.set(t0.plus(Duration.ofHours(1)));
    assertThat(g.sample()).isFalse();
    assertThat(open(registry, "primary")).isEqualTo(2);
    assertThat(age(registry, "primary")).isCloseTo(31 * 3600, within(0.01));

    // Back again: a finding resolved meanwhile is gone from the next count.
    db.setTargetDataSource(dataSource);
    jdbc.sql(
            """
            UPDATE reconciliation_findings
            SET resolved_at = now(), resolved_by = 'ops', resolution = 'corrected',
                resolution_reason = 'rebooked'
            WHERE detected_at = :at
            """)
        .param("at", OffsetDateTime.ofInstant(t0.minus(Duration.ofHours(30)), ZoneOffset.UTC))
        .update();
    assertThat(g.sample()).isTrue();
    assertThat(open(registry, "primary")).isEqualTo(1);
    assertThat(age(registry, "primary")).isCloseTo(4 * 3600, within(0.01));
  }

  @Test
  void samplesOnItsOwnScheduleUntilStopped() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    OpenFindingGauges g =
        new OpenFindingGauges(jdbc, providers, props(Duration.ofSeconds(1)), clock, registry);
    extra("secondary", t0.minus(Duration.ofMinutes(10)), false);
    assertThat(g.isRunning()).isFalse();
    g.start();
    g.start();
    try {
      assertThat(g.isRunning()).isTrue();
      long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (open(registry, "secondary") == 0 && System.nanoTime() < deadline) {
        Thread.sleep(20);
      }
      assertThat(open(registry, "secondary")).isEqualTo(1);
      extra("secondary", t0.minus(Duration.ofMinutes(20)), false);
      deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (open(registry, "secondary") == 1 && System.nanoTime() < deadline) {
        Thread.sleep(20);
      }
      assertThat(open(registry, "secondary")).isEqualTo(2);
      assertThat(age(registry, "secondary")).isCloseTo(20 * 60, within(0.01));
    } finally {
      g.stop();
    }
    assertThat(g.isRunning()).isFalse();
    g.stop();
  }

  @Test
  void refusesASampleIntervalUnderASecond() {
    assertThatThrownBy(() -> props(Duration.ofMillis(500)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("findings-sample-interval");
  }
}
