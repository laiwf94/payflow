package io.github.laiwf94.payflow.saga.steps;

import static io.github.laiwf94.payflow.order.OrderState.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.saga.Backoff;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.github.laiwf94.payflow.saga.SagaProperties;
import io.github.laiwf94.payflow.saga.SagaStep;
import io.github.laiwf94.payflow.saga.SagaWorker;
import io.github.laiwf94.payflow.sim.Fault;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.InventorySimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.LedgerEntry;
import io.github.laiwf94.payflow.sim.ShippingSimulator;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * A provider's 429 with {@code Retry-After}, over real HTTP to the in-process simulator: the order
 * it refused waits the second it asked for without spending an attempt, and an order that reaches
 * the provider during that second is put back without its call being sent. Inventory, a different
 * dependency, carries on.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ProviderPauseSagaTest {

  @Autowired OrderRepository repo;
  @Autowired OrderTransitions transitions;
  @Autowired List<SagaStep> steps;
  @Autowired SagaProperties props;
  @Autowired JdbcClient jdbc;
  @Autowired Faults faults;
  @Autowired PaymentProviderSimulator payments;
  @Autowired InventorySimulator inventory;
  @Autowired ShippingSimulator shipping;
  @Autowired MeterRegistry appMeters;

  private final MutableClock clock = new MutableClock(Instant.now());
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
  private SagaWorker worker;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    faults.reset(new SplittableRandom(1));
    payments.reset();
    inventory.reset();
    shipping.reset();
    worker =
        new SagaWorker(
            repo,
            transitions,
            steps,
            props,
            clock,
            new Backoff(Duration.ofMillis(10), Duration.ofMillis(100), new SplittableRandom(1)),
            CrashPoints.NONE,
            meters);
  }

  @AfterEach
  void stop() {
    faults.reset(new SplittableRandom(1));
  }

  private double paymentPauseLeft() {
    return appMeters
        .get("payflow.dependency.pause.remaining")
        .tag("dependency", "payment")
        .gauge()
        .value();
  }

  private double paymentCount(String meter) {
    return appMeters.get(meter).tag("dependency", "payment").counter().count();
  }

  private List<String> ledger(Order o) {
    return payments.ledgerFor(o.id().toString()).stream().map(LedgerEntry::operation).toList();
  }

  @Test
  void aRetryAfterPausesThePaymentStepForEveryOrderWithoutSpendingAttempts() {
    double askedBefore = paymentCount("payflow.dependency.retry_after");
    double skippedBefore = paymentCount("payflow.dependency.pause.rejected");
    faults.set(
        "payment.authorize", new FaultPlan(0, 0, 0, Duration.ZERO, List.of(Fault.THROTTLED)));

    Order first = Orders.pending("acme", clock.instant());
    repo.insert(first);
    assertThat(worker.runOnce()).isOne();

    Order refused = repo.findById(first.id()).orElseThrow();
    assertThat(refused.state()).as("stock reserved, payment refused").isEqualTo(INVENTORY_RESERVED);
    assertThat(refused.attempt()).as("no attempt spent").isZero();
    assertThat(refused.nextAttemptAt())
        .as("the second the provider asked for, plus at most a quarter")
        .isAfterOrEqualTo(clock.instant().plusMillis(990))
        .isBefore(clock.instant().plusMillis(1300));
    assertThat(paymentCount("payflow.dependency.retry_after")).isEqualTo(askedBefore + 1);
    assertThat(paymentPauseLeft()).isPositive();

    // The provider would answer now, but it asked for a second: the next order's call isn't sent.
    Order second = Orders.pending("acme", clock.instant());
    repo.insert(second);
    assertThat(worker.runOnce()).isOne();
    Order held = repo.findById(second.id()).orElseThrow();
    assertThat(held.state()).as("inventory was not paused").isEqualTo(INVENTORY_RESERVED);
    assertThat(held.attempt()).isZero();
    assertThat(held.nextAttemptAt())
        .isAfter(clock.instant())
        .isBefore(clock.instant().plusMillis(1300));
    assertThat(ledger(second)).as("never sent").isEmpty();
    assertThat(paymentCount("payflow.dependency.pause.rejected")).isEqualTo(skippedBefore + 1);

    assertThat(meters.counter("payflow.saga.deferrals", "state", "INVENTORY_RESERVED").count())
        .isEqualTo(2);
    assertThat(meters.find("payflow.saga.retries").counter()).as("no retry, no backoff").isNull();

    await().atMost(Duration.ofSeconds(5)).until(() -> paymentPauseLeft() == 0);
    clock.advance(Duration.ofSeconds(2));
    assertThat(worker.runOnce()).isEqualTo(2);
    for (Order o : List.of(first, second)) {
      assertThat(repo.findById(o.id()).orElseThrow().state()).isEqualTo(COMPLETED);
      assertThat(ledger(o)).containsExactly("authorize", "capture");
    }
  }

  /**
   * The other form: a 503 whose {@code Retry-After} is an HTTP date. The simulator names the start
   * of the second after next, so the wait it asks for is between one and two seconds, counted on
   * the adapter's clock from when the answer arrives.
   */
  @Test
  void aRetryAfterDateOnA503PausesThePaymentStepUntilThatTime() {
    double askedBefore = paymentCount("payflow.dependency.retry_after");
    faults.set(
        "payment.authorize",
        new FaultPlan(0, 0, 0, Duration.ZERO, List.of(Fault.UNAVAILABLE_UNTIL)));

    Order order = Orders.pending("acme", clock.instant());
    repo.insert(order);
    assertThat(worker.runOnce()).isOne();

    Order refused = repo.findById(order.id()).orElseThrow();
    assertThat(refused.state()).isEqualTo(INVENTORY_RESERVED);
    assertThat(refused.attempt()).as("no attempt spent").isZero();
    assertThat(refused.nextAttemptAt())
        .as("up to two seconds, plus at most a quarter, and not a 503's backoff")
        .isAfter(clock.instant().plusMillis(500))
        .isBefore(clock.instant().plusMillis(2_600));
    assertThat(paymentCount("payflow.dependency.retry_after")).isEqualTo(askedBefore + 1);
    assertThat(paymentPauseLeft()).isPositive().isLessThanOrEqualTo(2.0);
    assertThat(meters.find("payflow.saga.retries").counter()).as("not a transient 503").isNull();
    assertThat(ledger(order)).as("refused before anything happened").isEmpty();

    await().atMost(Duration.ofSeconds(5)).until(() -> paymentPauseLeft() == 0);
    clock.advance(Duration.ofSeconds(3));
    assertThat(worker.runOnce()).isOne();
    assertThat(repo.findById(order.id()).orElseThrow().state()).isEqualTo(COMPLETED);
    assertThat(ledger(order)).containsExactly("authorize", "capture");
  }
}
