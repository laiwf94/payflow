package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The token bucket against a clock the test moves by hand. */
class RateLimiterTest {

  private static final long MS = 1_000_000L;
  private static final long S = 1_000_000_000L;

  // Starts near the top of the long range, so arithmetic that compares nanoTime values directly
  // rather than by difference would break when the clock wraps.
  private final AtomicLong now = new AtomicLong(Long.MAX_VALUE - 5 * S);

  private RateLimiter limiter(double rate, int burst) {
    return new RateLimiter(new RateLimiter.Limit(rate, burst), Map.of(), now::get);
  }

  @Test
  void aFullBucketAllowsTheBurstThenRefusesWithTheTimeUntilTheNextToken() {
    RateLimiter l = limiter(10, 5);
    for (int i = 4; i >= 0; i--) {
      RateLimiter.Decision d = l.acquire("acme");
      assertThat(d.allowed()).isTrue();
      assertThat(d.limit()).isEqualTo(5);
      assertThat(d.remaining()).isEqualTo(i);
      assertThat(d.retryAfterNanos()).isZero();
    }
    RateLimiter.Decision refused = l.acquire("acme");
    assertThat(refused.allowed()).isFalse();
    assertThat(refused.remaining()).isZero();
    assertThat(refused.retryAfterNanos()).isEqualTo(100 * MS);
    assertThat(refused.retryAfterSeconds()).isEqualTo(1);
    assertThat(refused.resetNanos()).isEqualTo(500 * MS);
    assertThat(refused.resetSeconds()).isEqualTo(1);
    // Refusals take nothing: the wait doesn't grow with each one.
    assertThat(l.acquire("acme").retryAfterNanos()).isEqualTo(100 * MS);
  }

  @Test
  void tokensComeBackAtTheRateAndNeverPastTheBurst() {
    RateLimiter l = limiter(10, 5);
    for (int i = 0; i < 5; i++) {
      l.acquire("acme");
    }
    now.addAndGet(99 * MS);
    assertThat(l.acquire("acme").allowed()).isFalse();
    now.addAndGet(MS);
    RateLimiter.Decision one = l.acquire("acme");
    assertThat(one.allowed()).isTrue();
    assertThat(one.remaining()).isZero();
    assertThat(l.acquire("acme").allowed()).isFalse();

    now.addAndGet(250 * MS);
    assertThat(l.acquire("acme").remaining()).isEqualTo(1);
    assertThat(l.acquire("acme").remaining()).isZero();
    assertThat(l.acquire("acme").allowed()).isFalse();

    // An hour idle fills the bucket to its size and no further.
    now.addAndGet(3600 * S);
    RateLimiter.Decision rested = l.acquire("acme");
    assertThat(rested.remaining()).isEqualTo(4);
    assertThat(rested.resetNanos()).isEqualTo(100 * MS);
  }

  @Test
  void aSteadyClientAtTheRateIsNeverRefused() {
    RateLimiter l = limiter(50, 1);
    for (int i = 0; i < 10_000; i++) {
      assertThat(l.acquire("acme").allowed()).as("request %d", i).isTrue();
      now.addAndGet(20 * MS);
    }
    // A little faster than the rate, with a burst of one: every other request comes before the
    // token it needs and is refused.
    int refused = 0;
    for (int i = 0; i < 100; i++) {
      if (!l.acquire("acme").allowed()) {
        refused++;
      }
      now.addAndGet(19 * MS);
    }
    assertThat(refused).isEqualTo(50);
  }

  @Test
  void overTimeAMerchantGetsTheBurstPlusTheRateAndNoMore() {
    RateLimiter l = limiter(100, 20);
    int allowed = 0;
    // A request every millisecond for ten seconds: ten times the rate.
    for (int i = 0; i < 10_000; i++) {
      if (l.acquire("acme").allowed()) {
        allowed++;
      }
      now.addAndGet(MS);
    }
    assertThat(allowed).isBetween(20 + 999, 20 + 1000);
  }

  @Test
  void merchantsHaveTheirOwnBucketsAndTheirOwnLimits() {
    RateLimiter l =
        new RateLimiter(
            new RateLimiter.Limit(10, 2), Map.of("globex", new RateLimiter.Limit(1, 1)), now::get);
    assertThat(l.limitOf("acme")).isEqualTo(new RateLimiter.Limit(10, 2));
    assertThat(l.limitOf("globex")).isEqualTo(new RateLimiter.Limit(1, 1));
    assertThat(l.acquire("acme").allowed()).isTrue();
    assertThat(l.acquire("acme").allowed()).isTrue();
    assertThat(l.acquire("acme").allowed()).isFalse();
    // acme's empty bucket doesn't touch globex's or initech's.
    RateLimiter.Decision g = l.acquire("globex");
    assertThat(g.allowed()).isTrue();
    assertThat(g.limit()).isEqualTo(1);
    RateLimiter.Decision refused = l.acquire("globex");
    assertThat(refused.allowed()).isFalse();
    assertThat(refused.retryAfterNanos()).isEqualTo(S);
    assertThat(l.acquire("initech").remaining()).isEqualTo(1);
  }

  @Test
  void slowRatesRoundTheWaitUpToWholeSeconds() {
    RateLimiter l = limiter(0.001, 1);
    assertThat(l.acquire("acme").allowed()).isTrue();
    now.addAndGet(1);
    RateLimiter.Decision d = l.acquire("acme");
    assertThat(d.allowed()).isFalse();
    assertThat(d.retryAfterNanos()).isEqualTo(1000 * S - 1);
    assertThat(d.retryAfterSeconds()).isEqualTo(1000);
    assertThat(d.resetSeconds()).isEqualTo(1000);
  }

  @Test
  void theLargestBucketAtTheSlowestRateDoesNotOverflow() {
    RateLimiter l = limiter(RateLimiter.MIN_RATE, RateLimiter.MAX_BURST);
    RateLimiter.Decision d = l.acquire("acme");
    assertThat(d.allowed()).isTrue();
    assertThat(d.remaining()).isEqualTo(RateLimiter.MAX_BURST - 1);
    assertThat(d.resetNanos()).isEqualTo(1000 * S);
  }

  @Test
  void limitsOutOfRangeAreRefused() {
    for (double rate : new double[] {0, -1, 0.0009, 1_000_001, Double.NaN}) {
      assertThatThrownBy(() -> new RateLimiter.Limit(rate, 1))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("rate");
    }
    for (int burst : new int[] {0, -1, RateLimiter.MAX_BURST + 1}) {
      assertThatThrownBy(() -> new RateLimiter.Limit(1, burst))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("burst");
    }
    assertThat(new RateLimiter.Limit(RateLimiter.MAX_RATE, 1).intervalNanos()).isEqualTo(1000);
  }

  @Test
  void concurrentRequestsNeverTakeMoreThanTheBucketHolds() throws Exception {
    RateLimiter l = limiter(RateLimiter.MIN_RATE, 1000);
    AtomicInteger allowed = new AtomicInteger();
    CountDownLatch start = new CountDownLatch(1);
    List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < 8; t++) {
      threads.add(
          Thread.ofPlatform()
              .start(
                  () -> {
                    try {
                      start.await();
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      return;
                    }
                    for (int i = 0; i < 1000; i++) {
                      if (l.acquire("acme").allowed()) {
                        allowed.incrementAndGet();
                      }
                    }
                  }));
    }
    start.countDown();
    for (Thread t : threads) {
      t.join();
    }
    assertThat(allowed.get()).isEqualTo(1000);
  }
}
