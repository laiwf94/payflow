package io.github.laiwf94.payflow.gateway;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A pause on calls to one dependency, set when it answers 429 or 503 with a {@code Retry-After}.
 *
 * <p>A provider that says "slow down, come back in 5 s" means all of us, not just the one call it
 * refused. Without a pause every other order would keep sending calls the provider has already said
 * it will refuse, each one spending a step attempt and making the overload worse. With it, a call
 * made while the pause lasts is not sent: the caller gets {@link CallResult.Throttled} at once and
 * comes back when the pause is over.
 *
 * <p>The wait honoured is what the provider asked for, but at least the dependency's {@code
 * busy-retry-delay}, so {@code Retry-After: 0} can't turn into a tight loop, and at most its {@code
 * max-retry-after}, so a provider can't park our orders for a day. A second answer can lengthen the
 * pause but never shorten it. Callers turned away are told to come back when the pause ends plus a
 * random quarter of it again, so they don't all return in the same millisecond.
 *
 * <p>The pause is per instance and in memory, like the bulkhead: each instance finds out for itself
 * with one refused call.
 */
final class ProviderPause {

  private final Duration floor;
  private final Duration ceiling;
  private final Clock clock;

  /** Epoch milliseconds the pause lasts until; zero or past means not paused. */
  private final AtomicLong untilMillis = new AtomicLong();

  private final Counter asked;
  private final Counter rejected;

  /**
   * @param name the dependency's name, used as the {@code dependency} tag on the metrics
   * @param floor the shortest pause, more than zero
   * @param ceiling the longest pause, at least {@code floor}
   */
  ProviderPause(String name, Duration floor, Duration ceiling, Clock clock, MeterRegistry meters) {
    if (floor.isNegative() || floor.isZero() || ceiling.compareTo(floor) < 0) {
      throw new IllegalArgumentException(name + " pause needs 0 < floor <= ceiling");
    }
    this.floor = floor;
    this.ceiling = ceiling;
    this.clock = clock;
    Gauge.builder("payflow.dependency.pause.remaining", this, p -> p.remaining().toMillis() / 1e3)
        .description("Seconds left of the pause a dependency asked for with Retry-After")
        .baseUnit("seconds")
        .tag("dependency", name)
        .register(meters);
    this.asked =
        Counter.builder("payflow.dependency.retry_after")
            .description(
                "Answers of 429 or 503 with a Retry-After, each starting or extending a pause")
            .tag("dependency", name)
            .register(meters);
    this.rejected =
        Counter.builder("payflow.dependency.pause.rejected")
            .description("Calls not sent because the dependency asked us to pause")
            .tag("dependency", name)
            .register(meters);
  }

  /**
   * Pauses calls for {@code wait}, kept between the floor and the ceiling, unless a pause already
   * lasts longer. Returns the pause now in force.
   */
  Duration pauseFor(Duration wait) {
    Duration clamped =
        wait.compareTo(floor) < 0 ? floor : wait.compareTo(ceiling) > 0 ? ceiling : wait;
    long now = clock.millis();
    untilMillis.accumulateAndGet(now + clamped.toMillis(), Math::max);
    asked.increment();
    return remaining();
  }

  /** How long the pause still lasts; zero when calls may be sent. */
  Duration remaining() {
    return Duration.ofMillis(Math.max(0, untilMillis.get() - clock.millis()));
  }

  /**
   * Whether a call may be sent now. A call refused here is counted; the caller should answer with
   * {@link #retryDelay()}.
   */
  boolean allows() {
    if (remaining().isZero()) {
      return true;
    }
    rejected.increment();
    return false;
  }

  /** When a caller turned away now should come back: see the class comment. */
  Duration retryDelay() {
    long left = remaining().toMillis();
    return Duration.ofMillis(left + ThreadLocalRandom.current().nextLong(left / 4 + 1));
  }
}
