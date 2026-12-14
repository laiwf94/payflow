package io.github.laiwf94.payflow.saga;

import static io.github.laiwf94.payflow.order.OrderState.*;
import static io.github.laiwf94.payflow.saga.CrashPoints.NONE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.saga.StepOutcome.Fields;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/** The worker's mechanics with scripted steps, against real Postgres. */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = "payflow.saga.enabled=false")
class SagaWorkerTest {

  @Autowired OrderRepository repo;
  @Autowired OrderTransitions transitions;
  @Autowired JdbcClient jdbc;

  private final MutableClock clock = new MutableClock(Instant.now());
  private final Map<OrderState, BiFunction<Order, Boolean, StepOutcome>> script =
      new EnumMap<>(OrderState.class);
  private final List<String> calls = new ArrayList<>();
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    script.put(
        PENDING, (o, r) -> new StepOutcome.Advance(INVENTORY_RESERVED, Fields.reservation("r")));
    script.put(
        INVENTORY_RESERVED,
        (o, r) -> new StepOutcome.Advance(PAYMENT_AUTHORIZED, Fields.payment("p")));
    script.put(
        PAYMENT_AUTHORIZED,
        (o, r) ->
            new StepOutcome.Advance(PAYMENT_CAPTURED, Fields.money(o.amount().minorUnits(), 0)));
    script.put(
        PAYMENT_CAPTURED, (o, r) -> new StepOutcome.Advance(COMPLETED, Fields.shipment("s", "t")));
    script.put(CANCELLING_SHIPMENT, (o, r) -> new StepOutcome.Advance(REVERSING_PAYMENT));
    script.put(
        REVERSING_PAYMENT,
        (o, r) ->
            new StepOutcome.Advance(
                RELEASING_INVENTORY, Fields.money(o.capturedMinor(), o.capturedMinor())));
    script.put(
        RELEASING_INVENTORY,
        (o, r) -> new StepOutcome.Advance(o.cancelRequested() ? CANCELLED : FAILED));
  }

  private SagaProperties props(int maxAttempts, Duration stepTimeout, boolean enabled) {
    return props(maxAttempts, stepTimeout, enabled, Duration.ofSeconds(5));
  }

  private SagaProperties props(
      int maxAttempts, Duration stepTimeout, boolean enabled, Duration shutdownGrace) {
    return new SagaProperties(
        enabled,
        Duration.ofSeconds(30),
        Duration.ofMillis(20),
        64,
        64,
        Duration.ofMillis(100),
        Duration.ofSeconds(5),
        maxAttempts,
        stepTimeout,
        Duration.ofSeconds(2),
        shutdownGrace,
        0);
  }

  /** A background worker with room for {@code maxInFlight} orders, {@code cap} per merchant. */
  private static SagaProperties capped(int maxInFlight, int cap, Duration pollInterval) {
    return new SagaProperties(
        true,
        Duration.ofSeconds(30),
        pollInterval,
        64,
        maxInFlight,
        Duration.ofMillis(100),
        Duration.ofSeconds(5),
        5,
        Duration.ofMinutes(2),
        Duration.ofSeconds(2),
        Duration.ofSeconds(5),
        cap);
  }

  private SagaWorker worker(SagaProperties p, CrashPoints crash) {
    List<SagaStep> steps = new ArrayList<>();
    for (OrderState s : script.keySet()) {
      steps.add(
          new SagaStep() {
            @Override
            public OrderState handles() {
              return s;
            }

            @Override
            public StepOutcome execute(Order order, boolean resumed) {
              synchronized (calls) {
                calls.add(order.id() + ":" + s + ":" + resumed);
              }
              return script.get(s).apply(order, resumed);
            }
          });
    }
    return new SagaWorker(
        repo,
        transitions,
        steps,
        p,
        clock,
        new Backoff(p.backoffBase(), p.backoffCap(), new SplittableRandom(1)),
        crash,
        meters);
  }

  private SagaWorker worker() {
    return worker(props(5, Duration.ofMinutes(2), false), CrashPoints.NONE);
  }

  private Order insert() {
    Order o = Orders.pending("acme", clock.instant());
    repo.insert(o);
    return o;
  }

  private Order load(Order o) {
    return repo.findById(o.id()).orElseThrow();
  }

  @Test
  void runsTheWholeSagaUnderOneLease() {
    Order o = insert();
    assertThat(worker().runOnce()).isEqualTo(1);
    Order done = load(o);
    assertThat(done.state()).isEqualTo(COMPLETED);
    assertThat(done.capturedMinor()).isEqualTo(2500);
    assertThat(done.trackingNumber()).isEqualTo("t");
    assertThat(done.nextAttemptAt()).isNull();
    assertThat(calls).hasSize(4).allMatch(c -> c.endsWith(":false"));
  }

  @Test
  void retriesWithBackoffAndTellsTheStepItIsResumed() {
    AtomicInteger n = new AtomicInteger();
    script.put(
        INVENTORY_RESERVED,
        (o, r) ->
            n.incrementAndGet() == 1
                ? new StepOutcome.Retry("provider busy", Duration.ofSeconds(1))
                : new StepOutcome.Advance(PAYMENT_AUTHORIZED, Fields.payment("p")));
    Order o = insert();
    SagaWorker w = worker();
    w.runOnce();
    Order waiting = load(o);
    assertThat(waiting.state()).isEqualTo(INVENTORY_RESERVED);
    assertThat(waiting.attempt()).isEqualTo(1);
    assertThat(waiting.nextAttemptAt()).isAfterOrEqualTo(clock.instant().plusSeconds(1));
    assertThat(w.runOnce()).as("not due yet").isZero();
    clock.advance(Duration.ofSeconds(2));
    assertThat(w.runOnce()).isEqualTo(1);
    assertThat(load(o).state()).isEqualTo(COMPLETED);
    assertThat(calls).anyMatch(c -> c.endsWith("INVENTORY_RESERVED:true"));
  }

  @Test
  void aForwardStepThatKeepsFailingIsCompensated() {
    script.put(PAYMENT_AUTHORIZED, (o, r) -> new StepOutcome.Retry("still down"));
    Order o = insert();
    SagaWorker w = worker(props(3, Duration.ofMinutes(2), false), CrashPoints.NONE);
    for (int i = 0; i < 5 && !load(o).state().isTerminal(); i++) {
      w.runOnce();
      clock.advance(Duration.ofSeconds(10));
    }
    Order failed = load(o);
    assertThat(failed.state()).isEqualTo(FAILED);
    assertThat(failed.failureCode()).isEqualTo("step_timeout");
    assertThat(failed.failureMessage()).startsWith("payment capture did not succeed in time");
  }

  @Test
  void theStepTimeoutCountsWallTimeAcrossRetries() {
    script.put(PENDING, (o, r) -> new StepOutcome.Retry("inventory down"));
    Order o = insert();
    SagaWorker w = worker(props(100, Duration.ofSeconds(30), false), CrashPoints.NONE);
    w.runOnce();
    clock.advance(Duration.ofSeconds(31));
    w.runOnce();
    assertThat(load(o).state()).isEqualTo(FAILED);
    assertThat(load(o).failureMessage()).contains("inventory reservation");
  }

  @Test
  void compensationsNeverGiveUp() {
    AtomicInteger n = new AtomicInteger();
    script.put(
        PENDING, (o, r) -> new StepOutcome.Fail("out_of_stock", "sold out", RELEASING_INVENTORY));
    script.put(
        RELEASING_INVENTORY,
        (o, r) ->
            n.incrementAndGet() < 12
                ? new StepOutcome.Retry("inventory down")
                : new StepOutcome.Advance(FAILED));
    Order o = insert();
    SagaWorker w = worker(props(2, Duration.ofSeconds(1), false), CrashPoints.NONE);
    for (int i = 0; i < 20 && !load(o).state().isTerminal(); i++) {
      w.runOnce();
      clock.advance(Duration.ofMinutes(1));
    }
    assertThat(load(o).state()).isEqualTo(FAILED);
    assertThat(load(o).failureCode()).isEqualTo("out_of_stock");
    assertThat(n).hasValue(12);
  }

  @Test
  void aDeferralSpendsNoAttemptAndComesBackAfterItsDelay() {
    AtomicInteger n = new AtomicInteger();
    script.put(
        INVENTORY_RESERVED,
        (o, r) ->
            n.incrementAndGet() <= 20
                ? new StepOutcome.Defer("payment has 128 calls in flight", Duration.ofMillis(300))
                : new StepOutcome.Advance(PAYMENT_AUTHORIZED, Fields.payment("p")));
    Order o = insert();
    // Three attempts would be spent long before the twentieth deferral.
    SagaWorker w = worker(props(3, Duration.ofMinutes(2), false), CrashPoints.NONE);
    for (int i = 0; i < 20; i++) {
      assertThat(w.runOnce()).isOne();
      Order deferred = load(o);
      assertThat(deferred.state()).isEqualTo(INVENTORY_RESERVED);
      assertThat(deferred.attempt()).isZero();
      assertThat(deferred.nextAttemptAt())
          .isBetween(clock.instant().plusMillis(299), clock.instant().plusMillis(300));
      assertThat(w.runOnce()).as("not due before its delay").isZero();
      clock.advance(Duration.ofMillis(300));
    }
    assertThat(w.runOnce()).isOne();
    assertThat(load(o).state()).isEqualTo(COMPLETED);
    assertThat(meters.counter("payflow.saga.deferrals", "state", "INVENTORY_RESERVED").count())
        .isEqualTo(20);
    assertThat(meters.find("payflow.saga.retries").counter()).isNull();
    assertThat(calls)
        .filteredOn(c -> c.contains("INVENTORY_RESERVED"))
        .hasSize(21)
        .allMatch(c -> c.endsWith(":false"), "nothing was attempted, so nothing is resumed");
  }

  @Test
  void aDeferralKeepsAnAttemptInDoubtAndItsCount() {
    AtomicInteger n = new AtomicInteger();
    script.put(
        PAYMENT_AUTHORIZED,
        (o, r) ->
            switch (n.incrementAndGet()) {
              case 1 -> new StepOutcome.Retry("capture outcome unknown");
              case 2, 3 -> new StepOutcome.Defer("payment busy", Duration.ofMillis(50));
              default -> new StepOutcome.Advance(PAYMENT_CAPTURED, Fields.money(2500, 0));
            });
    Order o = insert();
    SagaWorker w = worker();
    for (int i = 0; i < 4; i++) {
      w.runOnce();
      if (i == 1 || i == 2) {
        assertThat(load(o).attempt()).as("after deferral %d", i).isOne();
      }
      clock.advance(Duration.ofSeconds(10));
    }
    assertThat(load(o).state()).isEqualTo(COMPLETED);
    assertThat(calls)
        .filteredOn(c -> c.contains(":PAYMENT_AUTHORIZED:"))
        .extracting(c -> c.substring(c.lastIndexOf(':') + 1))
        .containsExactly("false", "true", "true", "true");
  }

  @Test
  void aForwardStepDeferredPastItsTimeoutIsCompensated() {
    script.put(
        PENDING, (o, r) -> new StepOutcome.Defer("inventory has 4 calls in flight", Duration.ZERO));
    Order o = insert();
    SagaWorker w = worker(props(100, Duration.ofSeconds(30), false), CrashPoints.NONE);
    w.runOnce();
    clock.advance(Duration.ofSeconds(29));
    w.runOnce();
    assertThat(load(o).state()).isEqualTo(PENDING);
    clock.advance(Duration.ofSeconds(2));
    w.runOnce();
    Order failed = load(o);
    assertThat(failed.state()).isEqualTo(FAILED);
    assertThat(failed.failureCode()).isEqualTo("step_timeout");
    assertThat(failed.failureMessage())
        .contains("inventory reservation")
        .contains("inventory has 4 calls in flight");
  }

  @Test
  void compensationsDeferPastAnyTimeout() {
    AtomicInteger n = new AtomicInteger();
    script.put(
        PENDING, (o, r) -> new StepOutcome.Fail("out_of_stock", "sold out", RELEASING_INVENTORY));
    script.put(
        RELEASING_INVENTORY,
        (o, r) ->
            n.incrementAndGet() < 30
                ? new StepOutcome.Defer("inventory busy", Duration.ofSeconds(1))
                : new StepOutcome.Advance(FAILED));
    Order o = insert();
    SagaWorker w = worker(props(2, Duration.ofSeconds(1), false), CrashPoints.NONE);
    for (int i = 0; i < 40 && !load(o).state().isTerminal(); i++) {
      w.runOnce();
      clock.advance(Duration.ofSeconds(5));
    }
    assertThat(load(o).state()).isEqualTo(FAILED);
    assertThat(load(o).failureCode()).isEqualTo("out_of_stock");
    assertThat(n).hasValue(30);
  }

  @Test
  void aDeferralNeedsADelay() {
    assertThatThrownBy(() -> new StepOutcome.Defer("x", Duration.ofMillis(-1)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new StepOutcome.Defer("x", null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(new StepOutcome.Defer("x", Duration.ZERO).tenders()).isEmpty();
  }

  @Test
  void anAwaitingStepParksTheOrderUnleasedUntilItsDeadlineAndThenFailsIt() {
    Instant until = clock.instant().plus(Duration.ofHours(1));
    script.put(
        PAYMENT_AUTHORIZED,
        (o, r) ->
            new StepOutcome.Await(
                "waiting",
                until,
                new StepOutcome.Fail("thing_expired", "nobody came", REVERSING_PAYMENT)));
    Order o = insert();
    SagaWorker w = worker();
    assertThat(w.runOnce()).isOne();
    Order parked = load(o);
    assertThat(parked.state()).isEqualTo(PAYMENT_AUTHORIZED);
    assertThat(parked.nextAttemptAt()).isEqualTo(until);
    assertThat(parked.attempt()).isZero();
    assertThat(leaseToken(o)).isNull();
    // Waiting has no step timeout and no attempt limit: the step's deadline is the only one.
    clock.advance(Duration.ofHours(1).minusNanos(1_000));
    assertThat(w.runOnce()).isZero();
    assertThat(load(o)).isEqualTo(parked);
    clock.advance(Duration.ofNanos(1_000));
    assertThat(w.runOnce()).isOne();
    Order failed = load(o);
    assertThat(failed.state()).isEqualTo(FAILED);
    assertThat(failed.failureCode()).isEqualTo("thing_expired");
    assertThat(failed.failureMessage()).isEqualTo("nobody came");
    assertThat(calls)
        .filteredOn(c -> c.contains(":PAYMENT_AUTHORIZED:"))
        .hasSize(2)
        .allMatch(c -> c.endsWith(":false"));
    assertThatThrownBy(() -> new StepOutcome.Await("x", null, null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aChangeMadeWhileTheStepRunsLeavesTheOrderDueInsteadOfWaiting() {
    Instant until = clock.instant().plus(Duration.ofDays(7));
    AtomicInteger n = new AtomicInteger();
    script.put(
        PAYMENT_AUTHORIZED,
        (o, r) -> {
          if (n.incrementAndGet() == 1) {
            // A merchant's request lands after the step read the order and before it writes.
            assertThat(repo.requestCancel("acme", o.id(), clock.instant())).isPresent();
          }
          return new StepOutcome.Await(
              "waiting", until, new StepOutcome.Fail("x", "x", REVERSING_PAYMENT));
        });
    Order o = insert();
    SagaWorker w = worker();
    w.runOnce();
    Order due = load(o);
    assertThat(due.state()).isEqualTo(PAYMENT_AUTHORIZED);
    assertThat(due.cancelRequested()).isTrue();
    assertThat(due.nextAttemptAt()).isEqualTo(clock.instant());
    assertThat(leaseToken(o)).isNull();
    assertThat(w.runOnce()).isOne();
    assertThat(load(o).state()).isEqualTo(CANCELLED);

    // The same holds for a retry: the cancel doesn't wait out the backoff.
    script.put(
        PAYMENT_AUTHORIZED,
        (o2, r) -> {
          assertThat(repo.requestCancel("acme", o2.id(), clock.instant())).isPresent();
          return new StepOutcome.Retry("provider busy", Duration.ofMinutes(5));
        });
    Order other = insert();
    w.runOnce();
    assertThat(load(other).nextAttemptAt()).isEqualTo(clock.instant());
    assertThat(w.runOnce()).isOne();
    assertThat(load(other).state()).isEqualTo(CANCELLED);
  }

  private UUID leaseToken(Order o) {
    return jdbc.sql("SELECT lease_token FROM orders WHERE id = :id")
        .param("id", o.id())
        .query(UUID.class)
        .optional()
        .orElse(null);
  }

  @Test
  void aCancelRequestDivertsTheNextForwardStep() {
    Order o = insert();
    jdbc.sql("UPDATE orders SET cancel_requested = true WHERE id = :id")
        .param("id", o.id())
        .update();
    worker().runOnce();
    assertThat(load(o).state()).isEqualTo(CANCELLED);
    assertThat(calls).noneMatch(c -> c.contains(":PENDING:"));
  }

  @Test
  void anUnexpectedExceptionIsRetried() {
    AtomicInteger n = new AtomicInteger();
    script.put(
        PENDING,
        (o, r) -> {
          if (n.incrementAndGet() == 1) {
            throw new IllegalStateException("bug");
          }
          return new StepOutcome.Advance(INVENTORY_RESERVED, Fields.reservation("r"));
        });
    Order o = insert();
    SagaWorker w = worker();
    w.runOnce();
    assertThat(load(o).attempt()).isEqualTo(1);
    clock.advance(Duration.ofSeconds(10));
    w.runOnce();
    assertThat(load(o).state()).isEqualTo(COMPLETED);
  }

  @Test
  void aMissingStepIsRetriedNotSkipped() {
    script.remove(PAYMENT_CAPTURED);
    Order o = insert();
    worker().runOnce();
    assertThat(load(o).state()).isEqualTo(PAYMENT_CAPTURED);
    assertThat(load(o).attempt()).isEqualTo(1);
  }

  @Test
  void aCrashLeavesTheLeaseAndTheNextWorkerResumes() {
    Order o = insert();
    CrashPoints crashAfterAuthorize =
        p -> {
          if (p.equals("after:INVENTORY_RESERVED")) {
            throw new SimulatedCrash();
          }
        };
    assertThatThrownBy(
            () -> worker(props(5, Duration.ofMinutes(2), false), crashAfterAuthorize).runOnce())
        .isInstanceOf(SimulatedCrash.class);
    assertThat(load(o).state()).isEqualTo(INVENTORY_RESERVED);
    SagaWorker fresh = worker();
    assertThat(fresh.runOnce()).as("lease still held").isZero();
    clock.advance(Duration.ofSeconds(31));
    assertThat(fresh.runOnce()).isEqualTo(1);
    assertThat(load(o).state()).isEqualTo(COMPLETED);
    assertThat(calls)
        .containsSubsequence(
            o.id() + ":INVENTORY_RESERVED:false", o.id() + ":INVENTORY_RESERVED:true");
  }

  @Test
  void aWorkerThatLostItsLeaseCannotWrite() {
    Order o = insert();
    UUID stolen = UUID.randomUUID();
    script.put(
        PENDING,
        (order, r) -> {
          // Another worker takes over while this step is "slow".
          jdbc.sql("UPDATE orders SET lease_token = :t WHERE id = :id")
              .param("t", stolen)
              .param("id", order.id())
              .update();
          return new StepOutcome.Advance(INVENTORY_RESERVED, Fields.reservation("r"));
        });
    worker().runOnce();
    assertThat(load(o).state()).isEqualTo(PENDING);
  }

  @Test
  void concurrentWorkersNeverRunTheSameStepTwice() throws Exception {
    List<Order> orders = new ArrayList<>();
    for (int i = 0; i < 60; i++) {
      orders.add(insert());
    }
    List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < 6; t++) {
      SagaWorker w = worker();
      threads.add(
          Thread.ofPlatform()
              .start(
                  () -> {
                    while (w.runOnce() > 0) {
                      Thread.onSpinWait();
                    }
                  }));
    }
    for (Thread t : threads) {
      t.join();
    }
    Map<String, Integer> perStep = new ConcurrentHashMap<>();
    calls.forEach(c -> perStep.merge(c, 1, Integer::sum));
    assertThat(perStep.values()).allMatch(v -> v == 1);
    assertThat(perStep).hasSize(60 * 4);
    assertThat(orders).allMatch(o -> load(o).state() == COMPLETED);
  }

  @Test
  void theBackgroundDispatcherDrainsWork() {
    SagaWorker w = worker(props(5, Duration.ofMinutes(2), true), CrashPoints.NONE);
    w.start();
    try {
      assertThat(w.isRunning()).isTrue();
      List<Order> orders = new ArrayList<>();
      for (int i = 0; i < 20; i++) {
        orders.add(insert());
      }
      w.wakeUp();
      await()
          .atMost(Duration.ofSeconds(20))
          .until(() -> orders.stream().allMatch(o -> load(o).state() == COMPLETED));
    } finally {
      w.stop();
    }
    assertThat(w.isRunning()).isFalse();
    assertThat(w.getPhase()).isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void oneClaimTakesNoMoreOfAMerchantThanItsCap() {
    for (int i = 0; i < 10; i++) {
      insert();
    }
    Order other = Orders.pending("globex", clock.instant());
    repo.insert(other);
    SagaWorker w = worker(capped(8, 4, Duration.ofMillis(20)), NONE);
    assertThat(w.runOnce()).as("4 of acme's 10, and globex's one").isEqualTo(5);
    assertThat(load(other).state()).isEqualTo(COMPLETED);
    assertThat(w.runningByMerchant()).as("all counted out again").isEmpty();
    assertThat(meters.get("payflow.saga.in_flight").tag("merchant", "acme").gauge().value())
        .isZero();
  }

  /**
   * A merchant whose orders all hang holds only its cap; another merchant's orders still run at
   * once. A minute-long poll means only the wake-up when a merchant drops below its cap can explain
   * the backlog draining after the hang ends.
   */
  @Test
  void aMerchantStuckAtItsCapLeavesRoomForTheOthers() {
    CountDownLatch hang = new CountDownLatch(1);
    AtomicInteger acmeNow = new AtomicInteger();
    AtomicInteger acmeMost = new AtomicInteger();
    script.put(
        PENDING,
        (o, r) -> {
          if (o.merchantId().equals("acme")) {
            acmeMost.accumulateAndGet(acmeNow.incrementAndGet(), Math::max);
            awaitUninterruptibly(hang);
            acmeNow.decrementAndGet();
          }
          return new StepOutcome.Advance(INVENTORY_RESERVED, Fields.reservation("r"));
        });
    SagaWorker w = worker(capped(8, 3, Duration.ofMinutes(1)), NONE);
    w.start();
    try {
      List<Order> acme = new ArrayList<>();
      for (int i = 0; i < 20; i++) {
        acme.add(insert());
      }
      w.wakeUp();
      await().atMost(Duration.ofSeconds(10)).until(() -> acmeNow.get() == 3);
      List<Order> globex = new ArrayList<>();
      for (int i = 0; i < 10; i++) {
        Order o = Orders.pending("globex", clock.instant());
        repo.insert(o);
        globex.add(o);
      }
      w.wakeUp();
      await()
          .atMost(Duration.ofSeconds(10))
          .until(() -> globex.stream().allMatch(o -> load(o).state() == COMPLETED));
      assertThat(acmeMost.get()).isEqualTo(3);
      assertThat(w.runningByMerchant()).containsExactlyEntriesOf(Map.of("acme", 3));
      assertThat(meters.get("payflow.saga.in_flight").tag("merchant", "acme").gauge().value())
          .isEqualTo(3.0);
      assertThat(acme).filteredOn(o -> load(o).state() == PENDING).hasSize(20);

      hang.countDown();
      await()
          .atMost(Duration.ofSeconds(20))
          .until(() -> acme.stream().allMatch(o -> load(o).state() == COMPLETED));
      assertThat(acmeMost.get()).as("never past the cap").isEqualTo(3);
      await().atMost(Duration.ofSeconds(5)).until(() -> w.runningByMerchant().isEmpty());
    } finally {
      hang.countDown();
      w.stop();
    }
  }

  @Test
  void theMerchantCapDefaultsToASixteenthAndMustFit() {
    assertThat(props(5, Duration.ofMinutes(1), false).merchantMaxInFlight()).isEqualTo(4);
    assertThat(capped(256, 0, Duration.ofMillis(10)).merchantMaxInFlight()).isEqualTo(16);
    assertThat(capped(15, 0, Duration.ofMillis(10)).merchantMaxInFlight()).isEqualTo(1);
    assertThat(capped(1, 0, Duration.ofMillis(10)).merchantMaxInFlight()).isEqualTo(1);
    assertThat(capped(8, 8, Duration.ofMillis(10)).merchantMaxInFlight()).isEqualTo(8);
    assertThatThrownBy(() -> capped(8, 9, Duration.ofMillis(10)))
        .hasMessageContaining("merchant max in flight");
    assertThatThrownBy(() -> capped(8, -1, Duration.ofMillis(10)))
        .hasMessageContaining("merchant max in flight");
  }

  @Test
  void stopLetsTheRunningStepFinishThenHandsTheOrderBack() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch answer = new CountDownLatch(1);
    script.put(
        PENDING,
        (o, r) -> {
          entered.countDown();
          awaitUninterruptibly(answer);
          return new StepOutcome.Advance(INVENTORY_RESERVED, Fields.reservation("r"));
        });
    SagaWorker w = worker(props(5, Duration.ofMinutes(2), true, Duration.ofSeconds(20)), NONE);
    w.start();
    Order o = insert();
    w.wakeUp();
    assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
    long started = System.nanoTime();
    Thread stopping = Thread.ofPlatform().start(w::stop);
    await().atMost(Duration.ofSeconds(5)).until(() -> !w.isRunning());
    answer.countDown();
    stopping.join(10_000);
    assertThat(stopping.isAlive()).isFalse();
    assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));

    // The reservation committed, then the order was given back instead of moving on.
    assertThat(load(o).state()).isEqualTo(INVENTORY_RESERVED);
    assertThat(leaseOf(o)).isEqualTo("none");
    assertThat(calls).noneMatch(c -> c.contains(":INVENTORY_RESERVED:"));

    // The next instance claims it on its first poll, with no lease to wait out, and since the
    // last step committed it is a plain continuation, not a recovery.
    assertThat(worker().runOnce()).isEqualTo(1);
    assertThat(load(o).state()).isEqualTo(COMPLETED);
    assertThat(calls)
        .containsExactly(
            o.id() + ":PENDING:false",
            o.id() + ":INVENTORY_RESERVED:false",
            o.id() + ":PAYMENT_AUTHORIZED:false",
            o.id() + ":PAYMENT_CAPTURED:false");
  }

  @Test
  void aStepStillRunningAtTheDeadlineIsHandedBackAsACrashWould() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    AtomicInteger interrupted = new AtomicInteger();
    script.put(
        PAYMENT_AUTHORIZED,
        (o, r) -> {
          if (!r) {
            entered.countDown();
            try {
              new CountDownLatch(1).await();
            } catch (InterruptedException e) {
              // The provider's answer arrives after all, too late to be written.
              interrupted.incrementAndGet();
            }
          }
          return new StepOutcome.Advance(
              PAYMENT_CAPTURED, Fields.money(o.amount().minorUnits(), 0));
        });
    SagaWorker w = worker(props(5, Duration.ofMinutes(2), true, Duration.ofMillis(300)), NONE);
    w.start();
    Order o = insert();
    w.wakeUp();
    assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
    long started = System.nanoTime();
    w.stop();
    assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(3));

    assertThat(interrupted).hasValue(1);
    assertThat(load(o).state()).as("the late capture was fenced out").isEqualTo(PAYMENT_AUTHORIZED);
    assertThat(leaseOf(o)).isEqualTo("abandoned");

    // No waiting for the 30 s lease: the next poll takes it, told the capture may have happened.
    assertThat(worker().runOnce()).isEqualTo(1);
    assertThat(load(o).state()).isEqualTo(COMPLETED);
    assertThat(calls)
        .containsSubsequence(
            o.id() + ":PAYMENT_AUTHORIZED:false", o.id() + ":PAYMENT_AUTHORIZED:true");
  }

  @Test
  void nothingIsClaimedOnceStopBegins() {
    SagaWorker w = worker(props(5, Duration.ofMinutes(2), true), NONE);
    w.start();
    w.stop();
    Order o = insert();
    w.wakeUp();
    await()
        .during(Duration.ofMillis(300))
        .atMost(Duration.ofSeconds(2))
        .until(() -> leaseOf(o).equals("none") && load(o).state() == PENDING);
    assertThat(calls).isEmpty();
  }

  @Test
  void aClaimMadeWhileStoppingIsHandedBackAndARecoveryStaysARecovery() {
    Order fresh = insert();
    Order crashed = insert();
    jdbc.sql(
            "UPDATE orders SET lease_token = gen_random_uuid(), lease_until = :past WHERE id = :id")
        .param("past", clock.instant().minusSeconds(60).atOffset(java.time.ZoneOffset.UTC))
        .param("id", crashed.id())
        .update();
    SagaWorker stopping = worker();
    stopping.stop();
    assertThat(stopping.runOnce()).isEqualTo(2);
    assertThat(calls).isEmpty();
    assertThat(leaseOf(fresh)).isEqualTo("none");
    assertThat(leaseOf(crashed)).as("still marked as left by a crash").isEqualTo("abandoned");

    assertThat(worker().runOnce()).isEqualTo(2);
    assertThat(load(fresh).state()).isEqualTo(COMPLETED);
    assertThat(load(crashed).state()).isEqualTo(COMPLETED);
    assertThat(calls).contains(fresh.id() + ":PENDING:false", crashed.id() + ":PENDING:true");
  }

  /** "none", "abandoned" (expired for every clock) or "held". */
  private String leaseOf(Order o) {
    return jdbc.sql(
            """
            SELECT CASE WHEN lease_token IS NULL THEN 'none'
                        WHEN lease_until = '-infinity' THEN 'abandoned' ELSE 'held' END
            FROM orders WHERE id = :id
            """)
        .param("id", o.id())
        .query(String.class)
        .single();
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    boolean interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void disabledWorkerDoesNotStartAndTwoStepsForOneStateAreRefused() {
    SagaWorker w = worker();
    w.start();
    assertThat(w.isRunning()).isFalse();
    w.stop();
    SagaStep a =
        new SagaStep() {
          @Override
          public OrderState handles() {
            return PENDING;
          }

          @Override
          public StepOutcome execute(Order order, boolean resumed) {
            return new StepOutcome.Retry("x");
          }
        };
    SagaProperties p = props(5, Duration.ofMinutes(1), false);
    assertThatThrownBy(
            () ->
                new SagaWorker(
                    repo,
                    transitions,
                    List.of(a, a),
                    p,
                    clock,
                    new Backoff(p.backoffBase(), p.backoffCap(), new SplittableRandom()),
                    CrashPoints.NONE,
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry()))
        .hasMessageContaining("two steps");
  }

  @Test
  void productionWiringRefusesToStartWithAStateNobodyHandles() {
    assertThatThrownBy(() -> SagaConfig.requireEveryStep(List.of()))
        .hasMessageContaining("PENDING")
        .hasMessageContaining("RELEASING_INVENTORY");
  }

  @Test
  void propertiesAreValidated() {
    assertThatThrownBy(() -> props(0, Duration.ofSeconds(1), false))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                new SagaProperties(
                    true,
                    Duration.ofMillis(10),
                    Duration.ofMillis(10),
                    1,
                    1,
                    Duration.ofMillis(1),
                    Duration.ofMillis(1),
                    1,
                    Duration.ofSeconds(1),
                    Duration.ZERO,
                    Duration.ZERO,
                    0))
        .hasMessageContaining("lease");
    assertThatThrownBy(
            () ->
                new SagaProperties(
                    true,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(10),
                    0,
                    1,
                    Duration.ofMillis(1),
                    Duration.ofMillis(1),
                    1,
                    Duration.ofSeconds(1),
                    Duration.ZERO,
                    Duration.ZERO,
                    0))
        .hasMessageContaining("batch size");
  }

  /** Stands in for the process dying: an Error, so no step or worker code catches it. */
  static final class SimulatedCrash extends Error {
    private static final long serialVersionUID = 1L;
  }
}
