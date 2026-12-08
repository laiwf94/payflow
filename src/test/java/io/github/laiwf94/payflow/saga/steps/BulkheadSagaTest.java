package io.github.laiwf94.payflow.saga.steps;

import static io.github.laiwf94.payflow.order.OrderState.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.gateway.CallResult;
import io.github.laiwf94.payflow.gateway.PaymentGateway;
import io.github.laiwf94.payflow.gateway.PaymentInfo;
import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.saga.Backoff;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.github.laiwf94.payflow.saga.SagaProperties;
import io.github.laiwf94.payflow.saga.SagaStep;
import io.github.laiwf94.payflow.saga.SagaWorker;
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
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The payment provider's bulkhead, over real HTTP to the in-process simulators: while the provider
 * is slow and its two permits are taken, an order still reserves its stock at once, and its payment
 * step is put back for a moment without being sent or spending an attempt.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "payflow.dependencies.payment.max-concurrent-calls=2",
      "payflow.dependencies.payment.busy-retry-delay=40ms",
      "payflow.dependencies.payment.read-timeout=5s"
    })
class BulkheadSagaTest {

  private static final Duration SLOW = Duration.ofMillis(1500);

  @Autowired OrderRepository repo;
  @Autowired OrderTransitions transitions;
  @Autowired List<SagaStep> steps;
  @Autowired SagaProperties props;
  @Autowired JdbcClient jdbc;
  @Autowired Faults faults;
  @Autowired PaymentProviderSimulator payments;
  @Autowired InventorySimulator inventory;
  @Autowired ShippingSimulator shipping;
  @Autowired PaymentGateway gateway;
  @Autowired MeterRegistry appMeters;

  private final MutableClock clock = new MutableClock(Instant.now());
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
  private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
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
    pool.shutdownNow();
    faults.reset(new SplittableRandom(1));
  }

  private double paymentCallsInFlight() {
    return appMeters
        .get("payflow.dependency.in_flight")
        .tag("dependency", "payment")
        .gauge()
        .value();
  }

  private double paymentCallsTurnedAway() {
    return appMeters
        .get("payflow.dependency.bulkhead.rejected")
        .tag("dependency", "payment")
        .counter()
        .count();
  }

  /** Two authorizations the provider sits on for {@link #SLOW}, holding both permits. */
  private List<Future<CallResult<PaymentInfo>>> holdBothPermits() {
    faults.set("payment.authorize", new FaultPlan(0, 0, 0, SLOW, List.of()));
    List<Future<CallResult<PaymentInfo>>> held = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      String ref = "held-" + i;
      held.add(pool.submit(() -> gateway.authorize(ref, ref, Money.of(100, "EUR"), "pm_card_ok")));
    }
    await().atMost(Duration.ofSeconds(5)).until(() -> paymentCallsInFlight() == 2);
    return held;
  }

  private long authorizations(Order o) {
    return payments.ledgerFor(o.id().toString()).stream()
        .map(LedgerEntry::operation)
        .filter("authorize"::equals)
        .count();
  }

  @Test
  void aFullBulkheadDefersThePaymentStepWithoutSendingItOrSpendingAnAttempt() throws Exception {
    Order o = Orders.pending("acme", clock.instant());
    repo.insert(o);
    List<Future<CallResult<PaymentInfo>>> held = holdBothPermits();
    double turnedAway = paymentCallsTurnedAway();

    long started = System.nanoTime();
    assertThat(worker.runOnce()).isOne();
    Duration took = Duration.ofNanos(System.nanoTime() - started);

    Order deferred = repo.findById(o.id()).orElseThrow();
    assertThat(deferred.state())
        .as("stock reserved, payment not yet")
        .isEqualTo(INVENTORY_RESERVED);
    assertThat(deferred.attempt()).isZero();
    assertThat(
            jdbc.sql("SELECT lease_token FROM orders WHERE id = :id")
                .param("id", o.id())
                .query(UUID.class)
                .optional())
        .as("the lease is given back")
        .isEmpty();
    assertThat(deferred.nextAttemptAt())
        .as("at least the 40 ms floor later, and not a backoff")
        .isAfterOrEqualTo(clock.instant().plusMillis(39))
        .isBefore(clock.instant().plusSeconds(10));
    assertThat(took).as("nobody waited for the slow provider").isLessThan(SLOW);
    assertThat(authorizations(o)).as("the call was never sent").isZero();
    assertThat(paymentCallsTurnedAway()).isEqualTo(turnedAway + 1);
    assertThat(meters.counter("payflow.saga.deferrals", "state", "INVENTORY_RESERVED").count())
        .isOne();
    assertThat(meters.find("payflow.saga.retries").counter()).isNull();

    for (Future<CallResult<PaymentInfo>> f : held) {
      assertThat(f.get()).isInstanceOf(CallResult.Success.class);
    }
    assertThat(paymentCallsInFlight()).isZero();
    faults.reset(new SplittableRandom(1));
    clock.advance(Duration.ofSeconds(10));
    assertThat(worker.runOnce()).isOne();

    Order done = repo.findById(o.id()).orElseThrow();
    assertThat(done.state()).isEqualTo(COMPLETED);
    assertThat(authorizations(o)).isOne();
    assertThat(payments.ledgerFor(o.id().toString()))
        .extracting(LedgerEntry::operation)
        .containsExactly("authorize", "capture");
  }

  @Test
  void aCallThatFindsAFreePermitIsSentAsUsual() throws Exception {
    Order o = Orders.pending("acme", clock.instant());
    repo.insert(o);
    faults.set("payment.authorize", new FaultPlan(0, 0, 0, SLOW, List.of()));
    String ref = UUID.randomUUID().toString();
    // One permit taken by a slow call leaves the other for the order.
    Future<CallResult<PaymentInfo>> slow =
        pool.submit(() -> gateway.authorize(ref, ref, Money.of(100, "EUR"), "pm_card_ok"));
    await().atMost(Duration.ofSeconds(5)).until(() -> paymentCallsInFlight() == 1);

    assertThat(worker.runOnce()).isOne();
    assertThat(repo.findById(o.id()).orElseThrow().state()).isEqualTo(COMPLETED);
    assertThat(meters.find("payflow.saga.deferrals").counter()).isNull();
    assertThat(slow.get()).isInstanceOf(CallResult.Success.class);
  }
}
