package io.github.laiwf94.payflow.sim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.Settlement;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.SettlementPage;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.SettlementType;
import io.github.laiwf94.payflow.support.MutableClock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The provider's settlement report: a line per capture and refund, listed by time, in pages. */
class SettlementReportTest {

  private static final Instant T0 = Instant.parse("2027-01-04T23:50:00Z");

  private final MutableClock clock = new MutableClock(T0);
  private Faults faults;
  private PaymentProviderSimulator provider;

  @BeforeEach
  void setUp() {
    faults = new Faults(new SplittableRandom(1));
    provider =
        new PaymentProviderSimulator(
            faults, new SimulatorSettings(Duration.ZERO, Duration.ofDays(7)), clock);
  }

  private static <T> T value(Simulated<T> s) {
    return ((Simulated.Answered<T>) s).value();
  }

  private String captured(String reference, long amount) {
    String id = value(provider.authorize(null, reference, amount, "EUR", "pm_card_ok")).id();
    value(provider.capture(null, id, amount));
    return id;
  }

  private SettlementPage page(Instant from, Instant to, String after, int limit) {
    return value(provider.settlements(from, to, after, limit));
  }

  @Test
  void capturesAndRefundsAreLinesAndNothingElseIs() {
    String paid = captured("order-1", 2500);
    clock.advance(Duration.ofMinutes(20));
    value(provider.refund(null, paid, 300, "refund-a"));
    String held = value(provider.authorize(null, "order-2", 900, "EUR", "pm_card_ok")).id();
    value(provider.voidAuthorization(null, held));
    value(provider.authorize(null, "order-3", 900, "EUR", "pm_card_declined"));

    List<Settlement> all = provider.settled();
    assertThat(all)
        .extracting(
            Settlement::id,
            Settlement::type,
            Settlement::paymentId,
            Settlement::reference,
            Settlement::refundReference,
            Settlement::amount,
            Settlement::currency,
            Settlement::settledAt)
        .containsExactly(
            tuple(
                "pay_st_00000001", SettlementType.CAPTURE, paid, "order-1", null, 2500L, "EUR", T0),
            tuple(
                "pay_st_00000002",
                SettlementType.REFUND,
                paid,
                "order-1",
                "refund-a",
                300L,
                "EUR",
                T0.plus(Duration.ofMinutes(20))));
    assertThat(all.get(0).refundId()).isNull();
    assertThat(all.get(1).refundId()).isEqualTo(provider.refundsFor(paid).get(0).id());
  }

  @Test
  void aRetriedCaptureOrRefundSettlesOnce() {
    String id = value(provider.authorize("a", "order-1", 2500, "EUR", "pm_card_ok")).id();
    value(provider.capture("c", id, 2500));
    value(provider.capture("c", id, 2500));
    value(provider.refund("r", id, 100, "refund-a"));
    value(provider.refund("r", id, 100, "refund-a"));

    assertThat(provider.settled())
        .extracting(Settlement::type)
        .containsExactly(SettlementType.CAPTURE, SettlementType.REFUND);
  }

  @Test
  void theRangeIsHalfOpenAndPagesNeitherRepeatNorSkip() {
    for (int i = 0; i < 7; i++) {
      captured("order-" + i, 100 + i);
      clock.advance(Duration.ofMinutes(5));
    }
    // Lines at 23:50, 23:55, 00:00, ..., 00:20; the day is [00:00, 00:15).
    Instant from = Instant.parse("2027-01-05T00:00:00Z");
    Instant to = Instant.parse("2027-01-05T00:15:00Z");

    List<String> read = new ArrayList<>();
    String cursor = null;
    int pages = 0;
    do {
      SettlementPage p = page(from, to, cursor, 2);
      p.data().forEach(s -> read.add(s.reference()));
      cursor = p.nextCursor();
      pages++;
      // A line settling meanwhile, outside the range, changes nothing.
      captured("late-" + pages, 1);
    } while (cursor != null);

    assertThat(read).containsExactly("order-2", "order-3", "order-4");
    assertThat(pages).isEqualTo(2);
  }

  @Test
  void aFullLastPageHasNoCursor() {
    captured("order-1", 100);
    captured("order-2", 100);

    SettlementPage p = page(T0, T0.plusSeconds(1), null, 2);

    assertThat(p.data()).hasSize(2);
    assertThat(p.nextCursor()).isNull();
  }

  @Test
  void settleAsMakesTheReportDisagreeWithTheApi() {
    String id = captured("order-1", 2500);
    value(provider.refund(null, id, 300, "refund-a"));

    assertThat(provider.settleAs(id, SettlementType.CAPTURE, 2400)).isEqualTo(1);

    assertThat(provider.settled())
        .extracting(Settlement::type, Settlement::amount)
        .containsExactly(tuple(SettlementType.CAPTURE, 2400L), tuple(SettlementType.REFUND, 300L));
    assertThat(provider.paymentsFor("order-1").get(0).captured()).isEqualTo(2500);
    assertThat(provider.settleAs("pay_unknown", SettlementType.REFUND, 1)).isZero();
    assertThatThrownBy(() -> provider.settleAs(id, SettlementType.REFUND, 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void badRequestsAreRefusedAndFaultsApply() {
    captured("order-1", 100);

    assertThatThrownBy(() -> provider.settlements(T0, T0, null, 10))
        .isInstanceOfSatisfying(
            SimulatorException.class, e -> assertThat(e.status()).isEqualTo(400));
    assertThatThrownBy(() -> provider.settlements(T0, T0.plusSeconds(1), null, 0))
        .isInstanceOf(SimulatorException.class);
    assertThatThrownBy(
            () ->
                provider.settlements(
                    T0, T0.plusSeconds(1), null, PaymentProviderSimulator.MAX_SETTLEMENT_PAGE + 1))
        .isInstanceOf(SimulatorException.class);
    assertThatThrownBy(() -> provider.settlements(T0, T0.plusSeconds(1), "pay_st_99", 10))
        .isInstanceOfSatisfying(
            SimulatorException.class, e -> assertThat(e.status()).isEqualTo(404));

    faults.set("payment.settlements", new FaultPlan(0, 0, 0, Duration.ZERO, List.of(Fault.ERROR)));
    assertThat(provider.settlements(T0, T0.plusSeconds(1), null, 10))
        .isInstanceOf(Simulated.Unavailable.class);
    assertThat(page(T0, T0.plusSeconds(1), null, 10).data()).hasSize(1);
  }

  @Test
  void resetEmptiesTheReportAndRestartsItsIds() {
    captured("order-1", 100);
    provider.reset();
    provider.useClock(clock);

    assertThat(provider.settled()).isEmpty();
    captured("order-2", 100);
    assertThat(provider.settled()).extracting(Settlement::id).containsExactly("pay_st_00000001");
  }
}
