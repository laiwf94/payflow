package io.github.laiwf94.payflow.reconcile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.gateway.PaymentProviders;
import io.github.laiwf94.payflow.sim.Fault;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.SettlementType;
import io.github.laiwf94.payflow.sim.Simulated;
import io.github.laiwf94.payflow.sim.SimulatorConfig;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;

/**
 * Reconciliation end to end: orders taken over HTTP and run by the saga and the refund worker
 * against both in-process providers, each provider's settlement report read through its own HTTP
 * adapter, and the comparison in Postgres. Merchant {@code acme} pays through the first provider,
 * {@code globex} through the second.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "payflow.saga.enabled=true",
      "payflow.routing.default-provider=primary",
      "payflow.routing.rules[0].id=globex",
      "payflow.routing.rules[0].provider=secondary",
      "payflow.routing.rules[0].merchants[0]=globex"
    })
@DirtiesContext
class ReconcilerTest {

  @LocalServerPort int port;
  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired Reconciler reconciler;
  @Autowired PaymentProviders providers;
  @Autowired Faults faults;
  @Autowired Clock clock;
  @Autowired MeterRegistry meters;
  @Autowired PaymentProviderSimulator primary;

  @Autowired
  @Qualifier(SimulatorConfig.SECONDARY)
  PaymentProviderSimulator secondary;

  private Api acme;
  private Api globex;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    faults.reset(new SplittableRandom(3));
    primary.reset();
    secondary.reset();
    acme = new Api(port, TestKeys.ACME);
    globex = acme.as(TestKeys.GLOBEX);
  }

  private String order(Api as, String body, String state) {
    Api.Response r = as.post("/v1/orders", body);
    assertThat(r.status()).as(r.body()).isEqualTo(201);
    String id = r.json().get("id").asString();
    await()
        .atMost(Duration.ofSeconds(20))
        .until(() -> as.get("/v1/orders/" + id).json().get("state").asString().equals(state));
    return id;
  }

  private String completed(Api as) {
    return order(as, Api.orderBody(), "COMPLETED");
  }

  private void refunded(Api as, String id, long amount, String state) {
    Api.Response r = as.post("/v1/orders/" + id + "/refunds", "{\"amount\":" + amount + "}");
    assertThat(r.status()).as(r.body()).isEqualTo(202);
    await()
        .atMost(Duration.ofSeconds(20))
        .until(
            () -> {
              JsonNode refunds = as.get("/v1/orders/" + id + "/refunds").json().get("data");
              for (JsonNode refund : refunds) {
                if (refund.get("state").asString().equals("PENDING")) {
                  return false;
                }
              }
              return as.get("/v1/orders/" + id).json().get("state").asString().equals(state);
            });
  }

  /** The provider's id for the order's only tender. */
  private String providerPaymentId(String orderId) {
    return jdbc.sql("SELECT provider_payment_id FROM payments WHERE order_id = :id")
        .param("id", UUID.fromString(orderId))
        .query(String.class)
        .single();
  }

  /**
   * Reconciles every day from the earliest capture to today with {@code provider}: normally just
   * today, but two days if the test ran over midnight. Returns the movements compared.
   */
  private int reconcileAll(Reconciler r, String provider) {
    LocalDate first =
        jdbc.sql("SELECT min(captured_at) FROM payments")
            .query(OffsetDateTime.class)
            .optional()
            .map(t -> t.withOffsetSameInstant(ZoneOffset.UTC).toLocalDate())
            .orElse(LocalDate.now(ZoneOffset.UTC));
    int movements = 0;
    for (LocalDate d = first; !d.isAfter(LocalDate.now(ZoneOffset.UTC)); d = d.plusDays(1)) {
      movements += r.reconcile(provider, d).orElseThrow().movements();
    }
    return movements;
  }

  private List<Map<String, Object>> findings() {
    return jdbc.sql(
            """
            SELECT provider, kind, movement, provider_id, payment_reference, order_id, payment_id,
                   refund_id, expected_minor, settled_minor, currency, settled_currency
            FROM reconciliation_findings ORDER BY provider, movement, kind, settled_minor
            """)
        .query()
        .listOfRows();
  }

  private long count(String sql) {
    return jdbc.sql(sql).query(Long.class).single();
  }

  @Test
  void agreeingBooksFindNothing() {
    String paid = completed(acme);
    String partlyRefunded = completed(acme);
    refunded(acme, partlyRefunded, 300, "PARTIALLY_REFUNDED");
    String fullyRefunded = completed(acme);
    refunded(acme, fullyRefunded, 2000, "PARTIALLY_REFUNDED");
    refunded(acme, fullyRefunded, 500, "REFUNDED");
    String other = completed(globex);
    refunded(globex, other, 1000, "PARTIALLY_REFUNDED");

    assertThat(reconcileAll(reconciler, "primary")).isEqualTo(6);
    assertThat(reconcileAll(reconciler, "secondary")).isEqualTo(2);

    assertThat(findings()).isEmpty();
    assertThat(
            jdbc.sql(
                    """
                    SELECT provider, movement, count(*) FROM settlement_lines
                    GROUP BY provider, movement ORDER BY provider, movement
                    """)
                .query((rs, i) -> rs.getString(1) + " " + rs.getString(2) + " " + rs.getLong(3))
                .list())
        .containsExactly(
            "primary capture 3", "primary refund 3", "secondary capture 1", "secondary refund 1");
    // Every line was read back as payflow's own: its tender, and a refund's refund.
    assertThat(count("SELECT count(*) FROM settlement_lines WHERE order_id IS NULL")).isZero();
    assertThat(
            count(
                "SELECT count(*) FROM settlement_lines WHERE movement = 'refund'"
                    + " AND refund_id IS NULL"))
        .isZero();
    assertThat(
            count(
                "SELECT count(*) FROM reconciliation_runs WHERE finished_at IS NOT NULL"
                    + " AND findings = 0 AND lease_until = finished_at"))
        .isEqualTo(count("SELECT count(*) FROM reconciliation_runs"));
    assertThat(paid).isNotEqualTo(partlyRefunded);
  }

  @Test
  void disagreementsAreFoundOnceEach() {
    String agrees = completed(acme);
    String settledShort = completed(acme);
    String refundedShort = completed(acme);
    refunded(acme, refundedShort, 500, "PARTIALLY_REFUNDED");
    String lost = completed(globex);

    // The first provider's report disagrees with what its API confirmed, twice.
    assertThat(primary.settleAs(providerPaymentId(settledShort), SettlementType.CAPTURE, 2400))
        .isEqualTo(1);
    assertThat(primary.settleAs(providerPaymentId(refundedShort), SettlementType.REFUND, 400))
        .isEqualTo(1);
    // Money payflow never moved: a capture with a reference shaped like an order of payflow's,
    // and a terminal sale with a refund.
    String stray = UUID.randomUUID().toString();
    capture(primary, stray, 700);
    String terminal = capture(primary, "pos-terminal-7", 1200);
    primary.refund(null, terminal, 200, "manual-1");
    // The second provider lost everything it settled.
    secondary.reset();

    reconcileAll(reconciler, "primary");
    reconcileAll(reconciler, "secondary");

    UUID settledShortTender = tender(settledShort);
    UUID refundedShortTender = tender(refundedShort);
    UUID refundId =
        jdbc.sql("SELECT id FROM refunds WHERE order_id = :id")
            .param("id", UUID.fromString(refundedShort))
            .query(UUID.class)
            .single();
    assertThat(findings())
        .extracting(
            f -> f.get("provider"),
            f -> f.get("kind"),
            f -> f.get("movement"),
            f -> f.get("payment_reference"),
            f -> f.get("payment_id"),
            f -> f.get("refund_id"),
            f -> f.get("expected_minor"),
            f -> f.get("settled_minor"))
        .containsExactly(
            tuple("primary", "extra", "capture", stray, null, null, null, 700L),
            tuple("primary", "extra", "capture", "pos-terminal-7", null, null, null, 1200L),
            tuple(
                "primary",
                "mismatched",
                "capture",
                settledShort,
                settledShortTender,
                null,
                2500L,
                2400L),
            tuple("primary", "extra", "refund", "pos-terminal-7", null, null, null, 200L),
            tuple(
                "primary",
                "mismatched",
                "refund",
                refundedShort,
                refundedShortTender,
                refundId,
                500L,
                400L),
            tuple("secondary", "missing", "capture", lost, tender(lost), null, 2500L, null));
    assertThat(findings())
        .filteredOn(f -> "extra".equals(f.get("kind")) && stray.equals(f.get("payment_reference")))
        .extracting(f -> f.get("order_id"))
        .containsExactly(UUID.fromString(stray));
    assertThat(findings())
        .filteredOn(f -> "missing".equals(f.get("kind")))
        .extracting(f -> f.get("provider_id"))
        .containsExactly(providerPaymentId(lost));
    assertThat(agrees).isNotNull();

    // Reconciling again, or the day after, adds nothing: each disagreement is one row.
    for (String provider : List.of("primary", "secondary")) {
      for (int i = 0; i < 2; i++) {
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        assertThat(reconciler.reconcile(provider, today).orElseThrow().findings()).isZero();
        assertThat(reconciler.reconcile(provider, today.plusDays(1)).orElseThrow().findings())
            .isZero();
      }
    }
    assertThat(findings()).hasSize(6);
    assertThat(
            meters
                .get("payflow.reconciliation.findings")
                .tags("provider", "secondary", "kind", "missing")
                .counter()
                .count())
        .isGreaterThanOrEqualTo(1);
  }

  private UUID tender(String orderId) {
    return jdbc.sql("SELECT id FROM payments WHERE order_id = :id")
        .param("id", UUID.fromString(orderId))
        .query(UUID.class)
        .single();
  }

  private static String capture(PaymentProviderSimulator p, String reference, long amount) {
    String id =
        ((Simulated.Answered<PaymentProviderSimulator.Payment>)
                p.authorize(null, reference, amount, "EUR", "pm_card_ok"))
            .value()
            .id();
    p.capture(null, id, amount);
    return id;
  }

  @Test
  void aReversalIsComparedWithItsLine() {
    String failed = order(acme, Api.orderBody("pm_card_ok", "00000"), "FAILED");

    reconcileAll(reconciler, "primary");
    assertThat(findings()).isEmpty();
    assertThat(
            jdbc.sql("SELECT movement, amount_minor FROM settlement_lines ORDER BY settled_at")
                .query((rs, i) -> rs.getString(1) + " " + rs.getLong(2))
                .list())
        .containsExactly("capture 2500", "reversal 2500");

    primary.settleAs(providerPaymentId(failed), SettlementType.REFUND, 100);
    jdbc.sql("DELETE FROM settlement_lines").update();
    reconcileAll(reconciler, "primary");

    assertThat(findings())
        .extracting(
            f -> f.get("kind"),
            f -> f.get("movement"),
            f -> f.get("payment_id"),
            f -> f.get("expected_minor"),
            f -> f.get("settled_minor"))
        .containsExactly(tuple("mismatched", "reversal", tender(failed), 2500L, 100L));
  }

  @Test
  void aLineJustOverMidnightMeetsItsCaptureWithinTheMargin() {
    // The provider books the capture at 00:05; payflow recorded it at 23:58 the day before.
    Instant booked =
        LocalDate.now(ZoneOffset.UTC)
            .plusDays(2)
            .atStartOfDay(ZoneOffset.UTC)
            .toInstant()
            .plus(Duration.ofMinutes(5));
    LocalDate before = LocalDate.ofInstant(booked, ZoneOffset.UTC).minusDays(1);
    primary.useClock(Clock.fixed(booked, ZoneOffset.UTC));
    String id = completed(acme);
    jdbc.sql("UPDATE payments SET captured_at = :t WHERE order_id = :id")
        .param("t", OffsetDateTime.ofInstant(booked.minus(Duration.ofMinutes(7)), ZoneOffset.UTC))
        .param("id", UUID.fromString(id))
        .update();

    // Without a margin the line is outside the day the capture is in: missing.
    Reconciler narrow = reconciler(Duration.ZERO, 7);
    assertThat(narrow.reconcile("primary", before).orElseThrow().found())
        .containsEntry(Reconciler.Kind.MISSING, 1);
    // The line's own day reaches the capture by reference, whenever it was: nothing new.
    assertThat(narrow.reconcile("primary", before.plusDays(1)).orElseThrow().findings()).isZero();

    // Findings are never deleted (V58); a test starting over empties the table.
    jdbc.sql("TRUNCATE reconciliation_findings CASCADE").update();
    jdbc.sql("DELETE FROM settlement_lines").update();
    Reconciler.Result r = reconciler.reconcile("primary", before).orElseThrow();
    assertThat(r.findings()).isZero();
    assertThat(r.linesFetched()).isEqualTo(1);
    assertThat(r.movements()).isEqualTo(1);
  }

  private Reconciler reconciler(Duration margin, int lookbackDays) {
    return new Reconciler(
        jdbc,
        tx,
        providers,
        new ReconciliationProperties(
            false,
            Duration.ofMinutes(10),
            Duration.ofHours(2),
            margin,
            lookbackDays,
            2,
            Duration.ofMinutes(5),
            Duration.ofMinutes(1)),
        clock,
        meters);
  }

  @Test
  void aDayIsReconciledByOneRunAtATime() {
    LocalDate today = LocalDate.now(ZoneOffset.UTC);
    UUID other = UUID.randomUUID();
    jdbc.sql(
            """
            INSERT INTO reconciliation_runs (provider, settlement_date, owner, lease_until,
                                             started_at)
            VALUES ('primary', :day, :owner, now() + interval '1 hour', now())
            """)
        .param("day", today)
        .param("owner", other)
        .update();

    assertThat(reconciler.reconcile("primary", today)).isEmpty();
    assertThat(reconciler.reconcile("secondary", today)).isPresent();
    assertThatThrownBy(() -> reconciler.reconcile("nobody", today))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aReportThatCanNotBeReadFailsTheRunAndFreesTheDay() {
    completed(acme);
    completed(acme);
    completed(acme);
    LocalDate today = LocalDate.now(ZoneOffset.UTC);
    // The first page reads, the second doesn't.
    faults.set(
        "payment.settlements",
        new FaultPlan(0, 0, 0, Duration.ZERO, List.of(Fault.OK, Fault.ERROR)));
    Reconciler paged = reconciler(Duration.ofMinutes(15), 7);

    assertThatThrownBy(() -> paged.reconcile("primary", today))
        .isInstanceOf(Reconciler.ReconciliationException.class)
        .hasMessageContaining("settlement report");
    assertThat(
            count(
                "SELECT count(*) FROM reconciliation_runs WHERE finished_at IS NULL"
                    + " AND lease_until = started_at"))
        .isEqualTo(1);
    assertThat(count("SELECT count(*) FROM settlement_lines")).isEqualTo(2);
    assertThat(findings()).isEmpty();

    // The next run takes the day straight away and reads the rest; the first page is kept once.
    Optional<Reconciler.Result> again = paged.reconcile("primary", today);
    assertThat(again).isPresent();
    assertThat(again.get().linesFetched()).isEqualTo(3);
    assertThat(count("SELECT count(*) FROM settlement_lines")).isEqualTo(3);
    assertThat(findings()).isEmpty();
  }

  @Test
  void aRoundReconcilesEachDueDayOnce() {
    Reconciler r = reconciler(Duration.ofMinutes(15), 1);
    LocalDate latest = r.latestDueDay();

    List<Reconciler.Result> first = r.round();
    assertThat(first)
        .extracting(Reconciler.Result::provider, Reconciler.Result::day)
        .containsExactly(
            tuple("primary", latest.minusDays(1)),
            tuple("primary", latest),
            tuple("secondary", latest.minusDays(1)),
            tuple("secondary", latest));
    assertThat(r.round()).isEmpty();
    assertThat(latest)
        .isEqualTo(
            LocalDate.ofInstant(clock.instant().minus(Duration.ofHours(2)), ZoneOffset.UTC)
                .minusDays(1));
  }
}
