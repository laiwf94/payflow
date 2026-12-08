package io.github.laiwf94.payflow.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The permits, the wait a full bulkhead asks for, and the metrics. */
class BulkheadTest {

  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

  private double rejected() {
    return meters
        .get("payflow.dependency.bulkhead.rejected")
        .tag("dependency", "payment")
        .counter()
        .count();
  }

  private double inFlight() {
    return meters.get("payflow.dependency.in_flight").tag("dependency", "payment").gauge().value();
  }

  @Test
  void letsThroughUpToItsLimitAndTurnsAwayTheRest() {
    Bulkhead b = new Bulkhead("payment", 3, Duration.ofMillis(50), meters);
    assertThat(b.tryAcquire()).isTrue();
    assertThat(b.tryAcquire()).isTrue();
    assertThat(b.tryAcquire()).isTrue();
    assertThat(inFlight()).isEqualTo(3);
    assertThat(b.tryAcquire()).isFalse();
    assertThat(b.tryAcquire()).isFalse();
    assertThat(rejected()).isEqualTo(2);
    assertThat(inFlight()).as("a refusal takes nothing").isEqualTo(3);
    b.release(1_000_000);
    assertThat(inFlight()).isEqualTo(2);
    assertThat(b.tryAcquire()).isTrue();
    assertThat(b.limit()).isEqualTo(3);
  }

  @Test
  void neverHasMoreThanItsLimitInFlightUnderContention() throws Exception {
    Bulkhead b = new Bulkhead("payment", 8, Duration.ofMillis(1), meters);
    AtomicInteger now = new AtomicInteger();
    AtomicInteger most = new AtomicInteger();
    AtomicInteger through = new AtomicInteger();
    CountDownLatch go = new CountDownLatch(1);
    List<Future<Void>> callers = new ArrayList<>();
    try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int i = 0; i < 200; i++) {
        callers.add(
            pool.submit(
                () -> {
                  go.await();
                  for (int j = 0; j < 50; j++) {
                    if (b.tryAcquire()) {
                      most.accumulateAndGet(now.incrementAndGet(), Math::max);
                      through.incrementAndGet();
                      Thread.onSpinWait();
                      now.decrementAndGet();
                      b.release(1000);
                    }
                  }
                  return null;
                }));
      }
      go.countDown();
      for (Future<Void> f : callers) {
        f.get(30, TimeUnit.SECONDS);
      }
    }
    assertThat(most.get()).isBetween(1, 8);
    assertThat(through.get() + (long) rejected()).isEqualTo(200 * 50);
    assertThat(b.inFlight()).isZero();
  }

  @Test
  void aFullBulkheadAsksForTheFloorWithJitterBeforeAnyCallEnds() {
    Bulkhead b = new Bulkhead("payment", 1, Duration.ofMillis(50), meters);
    assertThat(b.averageCall()).isZero();
    long shortest = Long.MAX_VALUE;
    long longest = 0;
    for (int i = 0; i < 2000; i++) {
      long d = b.retryDelay().toNanos();
      shortest = Math.min(shortest, d);
      longest = Math.max(longest, d);
    }
    assertThat(shortest)
        .isBetween(Duration.ofMillis(50).toNanos(), Duration.ofMillis(55).toNanos());
    assertThat(longest)
        .isBetween(Duration.ofMillis(95).toNanos(), Duration.ofMillis(100).toNanos());
  }

  @Test
  void theWaitFollowsTheAverageCallOfASlowDependency() {
    Bulkhead b = new Bulkhead("payment", 1, Duration.ofMillis(50), meters);
    b.tryAcquire();
    b.release(Duration.ofSeconds(2).toNanos());
    assertThat(b.averageCall()).as("the first call sets it").isEqualTo(Duration.ofSeconds(2));
    for (int i = 0; i < 2000; i++) {
      assertThat(b.retryDelay()).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(4));
    }
    // Each later call moves it an eighth of the way: fast calls bring it down to the floor.
    b.tryAcquire();
    b.release(Duration.ofMillis(400).toNanos());
    assertThat(b.averageCall()).isEqualTo(Duration.ofMillis(1800));
    for (int i = 0; i < 200; i++) {
      b.tryAcquire();
      b.release(Duration.ofMillis(1).toNanos());
    }
    assertThat(b.averageCall()).isLessThan(Duration.ofMillis(5));
    assertThat(b.retryDelay()).isBetween(Duration.ofMillis(50), Duration.ofMillis(100));
    // A clock that went backwards counts as an instant call, not a negative one.
    b.tryAcquire();
    b.release(-5);
    assertThat(b.averageCall().isNegative()).isFalse();
  }

  @Test
  void needsAPermitAndAPositiveFloor() {
    assertThatThrownBy(() -> new Bulkhead("payment", 0, Duration.ofMillis(1), meters))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Bulkhead("payment", 1, Duration.ZERO, meters))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Bulkhead("payment", 1, Duration.ofMillis(-1), meters))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
