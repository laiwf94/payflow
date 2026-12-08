package io.github.laiwf94.payflow.gateway;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A cap on the calls to one dependency that are in flight at once on this instance.
 *
 * <p>Every saga step, refund attempt and API lookup calls its dependencies on the caller's own
 * thread. Without a cap, a provider that answers slowly holds each thread that reaches it for the
 * whole read timeout, and soon every slot in the saga worker is waiting on that one provider while
 * orders that only need the others wait behind them. With the cap, a call that finds it full is not
 * sent at all: the caller gets {@link CallResult.Throttled} straight away and gives its slot back.
 *
 * <p>Nothing waits for a permit. A caller that blocked for one would still hold its own slot, which
 * is the thing the bulkhead exists to protect, so a full bulkhead answers at once with how long to
 * wait before trying again: the recent average length of a call to this dependency, but no less
 * than the configured floor, times a random factor from 1 to 2 so the callers that were turned away
 * together don't all come back together. A permit frees up when a call ends, so a slow provider
 * gets fewer, later retries than a fast one that is briefly busy, and an order waiting on it costs
 * a write per average call rather than one every few milliseconds.
 */
final class Bulkhead {

  /** Weight of the newest call in the running average, as a shift: 1/8. */
  private static final int AVERAGE_SHIFT = 3;

  private final int limit;
  private final Semaphore permits;
  private final long floorNanos;
  private final AtomicLong averageNanos = new AtomicLong();
  private final Counter rejected;

  /**
   * @param name the dependency's name, used as the {@code dependency} tag on the metrics
   * @param limit calls in flight at once, at least 1
   * @param floor the shortest wait a full bulkhead asks for, more than zero
   */
  Bulkhead(String name, int limit, Duration floor, MeterRegistry meters) {
    if (limit < 1) {
      throw new IllegalArgumentException(name + " bulkhead needs at least one call in flight");
    }
    if (floor.isNegative() || floor.isZero()) {
      throw new IllegalArgumentException(name + " bulkhead retry delay must be positive");
    }
    this.limit = limit;
    this.permits = new Semaphore(limit);
    this.floorNanos = floor.toNanos();
    Gauge.builder("payflow.dependency.in_flight", this, Bulkhead::inFlight)
        .description("Calls in flight to a dependency on this instance")
        .tag("dependency", name)
        .register(meters);
    this.rejected =
        Counter.builder("payflow.dependency.bulkhead.rejected")
            .description("Calls not sent because the dependency's bulkhead was full")
            .tag("dependency", name)
            .register(meters);
  }

  /** Takes a permit if one is free. A caller that gets one must {@link #release} it. */
  boolean tryAcquire() {
    if (permits.tryAcquire()) {
      return true;
    }
    rejected.increment();
    return false;
  }

  /** Gives a permit back after a call that took {@code elapsedNanos}, sent or not. */
  void release(long elapsedNanos) {
    long sample = Math.max(0, elapsedNanos);
    averageNanos.accumulateAndGet(
        sample, (avg, x) -> avg == 0 ? x : avg + ((x - avg) >> AVERAGE_SHIFT));
    permits.release();
  }

  /** How long a caller turned away now should wait: see the class comment. */
  Duration retryDelay() {
    long base = Math.max(floorNanos, averageNanos.get());
    return Duration.ofNanos(base + ThreadLocalRandom.current().nextLong(base + 1));
  }

  int limit() {
    return limit;
  }

  int inFlight() {
    return limit - permits.availablePermits();
  }

  /** The running average call length; zero before the first call ends. */
  Duration averageCall() {
    return Duration.ofNanos(averageNanos.get());
  }
}
