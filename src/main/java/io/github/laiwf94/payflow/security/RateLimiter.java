package io.github.laiwf94.payflow.security;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * A token bucket per merchant, kept in memory on this instance.
 *
 * <p>Each bucket holds {@code burst} tokens and refills at {@code rate} tokens a second; a request
 * takes one token or is refused. It is implemented as the generic cell rate algorithm: a bucket is
 * a single {@code long}, the time at which it would be empty again if nothing else arrived (its
 * theoretical arrival time), moved forward by one emission interval per request with a
 * compare-and-set. That is exactly a token bucket, with no refill thread, no lock and eight bytes
 * of state per merchant, and the set of merchants is bounded by the configured API keys.
 *
 * <p>Time comes from a monotonic nanosecond source ({@link System#nanoTime} in production), so a
 * wall clock step never refills or drains a bucket. Each instance limits on its own: behind a load
 * balancer that spreads a merchant over n instances, the merchant gets up to n times the rate.
 */
public final class RateLimiter {

  /** The most tokens a bucket can hold. */
  public static final int MAX_BURST = 1_000_000;

  /** The slowest refill: one token every 1,000 seconds. */
  public static final double MIN_RATE = 0.001;

  /** The fastest refill: a token per microsecond. */
  public static final double MAX_RATE = 1_000_000;

  private static final long NANOS_PER_SECOND = 1_000_000_000L;

  /**
   * One merchant's limit.
   *
   * @param rate tokens added per second, {@link #MIN_RATE} to {@link #MAX_RATE}
   * @param burst tokens the bucket holds when full, 1 to {@link #MAX_BURST}
   */
  public record Limit(double rate, int burst) {
    public Limit {
      if (!(rate >= MIN_RATE && rate <= MAX_RATE)) {
        throw new IllegalArgumentException(
            "rate limit rate must be " + MIN_RATE + " to " + MAX_RATE + " a second, not " + rate);
      }
      if (burst < 1 || burst > MAX_BURST) {
        throw new IllegalArgumentException(
            "rate limit burst must be 1 to " + MAX_BURST + ", not " + burst);
      }
    }

    /** Nanoseconds between tokens. At most 10^12, so a full bucket stays far below overflow. */
    long intervalNanos() {
      return Math.max(1, Math.round(NANOS_PER_SECOND / rate));
    }
  }

  /**
   * The answer to one request.
   *
   * @param allowed whether the request took a token
   * @param limit the bucket's size
   * @param remaining tokens left after this request
   * @param resetNanos how long until the bucket is full again
   * @param retryAfterNanos when refused, how long until a token is free; 0 when allowed
   */
  public record Decision(
      boolean allowed, int limit, int remaining, long resetNanos, long retryAfterNanos) {

    /** {@link #resetNanos} in whole seconds, rounded up. */
    public long resetSeconds() {
      return ceilSeconds(resetNanos);
    }

    /** {@link #retryAfterNanos} in whole seconds, rounded up and at least 1. */
    public long retryAfterSeconds() {
      return Math.max(1, ceilSeconds(retryAfterNanos));
    }

    private static long ceilSeconds(long nanos) {
      return Math.ceilDiv(nanos, NANOS_PER_SECOND);
    }
  }

  private static final class Bucket {
    final long interval;
    final long tolerance;
    final int burst;
    final AtomicLong emptyAt;

    Bucket(Limit limit, long now) {
      this.interval = limit.intervalNanos();
      this.burst = limit.burst();
      this.tolerance = interval * burst;
      this.emptyAt = new AtomicLong(now);
    }
  }

  private final Limit defaults;
  private final Map<String, Limit> overrides;
  private final LongSupplier nanos;
  private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

  /**
   * @param defaults the limit of every merchant without an override
   * @param overrides limits by merchant id
   * @param nanos a monotonic clock in nanoseconds
   */
  public RateLimiter(Limit defaults, Map<String, Limit> overrides, LongSupplier nanos) {
    this.defaults = defaults;
    this.overrides = Map.copyOf(overrides);
    this.nanos = nanos;
  }

  /** The limit that applies to {@code merchant}. */
  public Limit limitOf(String merchant) {
    return overrides.getOrDefault(merchant, defaults);
  }

  /** Takes a token from {@code merchant}'s bucket if one is there. */
  public Decision acquire(String merchant) {
    long now = nanos.getAsLong();
    Bucket b = buckets.computeIfAbsent(merchant, m -> new Bucket(limitOf(m), now));
    while (true) {
      long emptyAt = b.emptyAt.get();
      // Compared by difference, as nanoTime values must be.
      long base = emptyAt - now > 0 ? emptyAt : now;
      long ahead = base - now + b.interval;
      if (ahead > b.tolerance) {
        return new Decision(false, b.burst, 0, base - now, ahead - b.tolerance);
      }
      if (b.emptyAt.compareAndSet(emptyAt, now + ahead)) {
        int remaining = (int) ((b.tolerance - ahead) / b.interval);
        return new Decision(true, b.burst, remaining, ahead, 0);
      }
    }
  }
}
