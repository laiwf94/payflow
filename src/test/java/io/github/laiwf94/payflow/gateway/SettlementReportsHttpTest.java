package io.github.laiwf94.payflow.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.sim.Fault;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.SimulatorConfig;
import io.github.laiwf94.payflow.support.MutableClock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Both providers' settlement reports through their adapters, over real sockets: each provider's own
 * wire format and paging in, the same {@link SettlementLine}s out. The properties match {@link
 * GatewayHttpTest}'s, so all three share one application context.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "payflow.simulator.answer-delay=700ms",
      "payflow.dependencies.payment.read-timeout=300ms",
      "payflow.dependencies.secondary.read-timeout=300ms",
      "payflow.dependencies.inventory.read-timeout=300ms",
      "payflow.dependencies.shipping.read-timeout=300ms"
    })
class SettlementReportsHttpTest {

  private static final Instant T0 = Instant.parse("2031-03-04T10:00:00Z");

  @Autowired PaymentProviders providers;
  @Autowired Faults faults;
  @Autowired PaymentProviderSimulator primarySim;

  @Autowired
  @Qualifier(SimulatorConfig.SECONDARY)
  PaymentProviderSimulator secondarySim;

  private final MutableClock clock = new MutableClock(T0);

  @BeforeEach
  void reset() {
    faults.reset(new SplittableRandom(1));
    primarySim.reset();
    secondarySim.reset();
    primarySim.useClock(clock);
    secondarySim.useClock(clock);
  }

  private static <T> T success(CallResult<T> r) {
    assertThat(r).isInstanceOf(CallResult.Success.class);
    return ((CallResult.Success<T>) r).value();
  }

  @ParameterizedTest
  @ValueSource(strings = {"primary", "secondary"})
  void linesComeBackInOrderAcrossPages(String provider) {
    PaymentGateway gateway = providers.get(provider);
    SettlementReports reports = providers.settlementReports().get(provider);
    List<String> paymentIds = new ArrayList<>();
    for (int i = 1; i <= 3; i++) {
      PaymentInfo p =
          success(gateway.authorize("a-" + i, "order-" + i, Money.of(1000L * i, "EUR"), "pm_ok"));
      success(gateway.capture("c-" + i, p.id(), 1000L * i));
      paymentIds.add(p.id());
      clock.advance(Duration.ofMinutes(1));
    }
    RefundInfo refund = success(gateway.refund("r-1", paymentIds.get(1), 500, "refund-1"));
    clock.advance(Duration.ofHours(2));
    success(
        gateway.capture(
            "c-late",
            success(gateway.authorize("a-late", "late", Money.of(1, "EUR"), "pm_ok")).id(),
            1));

    List<SettlementLine> lines = new ArrayList<>();
    String cursor = null;
    int pages = 0;
    do {
      SettlementPage page =
          success(reports.settlements(T0, T0.plus(Duration.ofHours(1)), cursor, 2));
      lines.addAll(page.lines());
      cursor = page.nextCursor();
      pages++;
    } while (cursor != null);

    assertThat(pages).isEqualTo(2);
    assertThat(lines)
        .extracting(
            SettlementLine::kind,
            SettlementLine::paymentId,
            SettlementLine::refundId,
            SettlementLine::paymentReference,
            SettlementLine::refundReference,
            SettlementLine::amount,
            SettlementLine::currency,
            SettlementLine::settledAt)
        .containsExactly(
            tuple(
                SettlementLine.Kind.CAPTURE,
                paymentIds.get(0),
                null,
                "order-1",
                null,
                1000L,
                "EUR",
                T0),
            tuple(
                SettlementLine.Kind.CAPTURE,
                paymentIds.get(1),
                null,
                "order-2",
                null,
                2000L,
                "EUR",
                T0.plus(Duration.ofMinutes(1))),
            tuple(
                SettlementLine.Kind.CAPTURE,
                paymentIds.get(2),
                null,
                "order-3",
                null,
                3000L,
                "EUR",
                T0.plus(Duration.ofMinutes(2))),
            tuple(
                SettlementLine.Kind.REFUND,
                paymentIds.get(1),
                refund.id(),
                "order-2",
                "refund-1",
                500L,
                "EUR",
                T0.plus(Duration.ofMinutes(3))));
    assertThat(lines).extracting(SettlementLine::lineId).doesNotHaveDuplicates();
  }

  @ParameterizedTest
  @ValueSource(strings = {"primary", "secondary"})
  void failuresAreClassifiedAsForAnyCall(String provider) {
    SettlementReports reports = providers.settlementReports().get(provider);
    faults.set(
        provider.equals("primary") ? "payment.settlements" : "secondary.settlements",
        new FaultPlan(0, 0, 0, Duration.ZERO, List.of(Fault.ERROR)));

    assertThat(reports.settlements(T0, T0.plusSeconds(60), null, 10))
        .isInstanceOf(CallResult.Transient.class);
    assertThat(success(reports.settlements(T0, T0.plusSeconds(60), null, 10)).lines()).isEmpty();
    assertThat(reports.settlements(T0, T0, null, 10))
        .isEqualTo(
            new CallResult.Rejected<SettlementPage>("invalid_request", "from must be before to"));
    assertThat(reports.settlements(T0, T0.plusSeconds(60), "no-such-line", 10))
        .isInstanceOfSatisfying(
            CallResult.Rejected.class, r -> assertThat(r.code()).isEqualTo("not_found"));
  }
}
