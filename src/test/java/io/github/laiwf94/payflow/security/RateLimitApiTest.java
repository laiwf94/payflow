package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The rate limit through the whole HTTP stack, on a nanosecond clock the test moves by hand: globex
 * may make 3 requests at once and 2 a second after that. Each step of the clock is exact, so refill
 * and burst are checked to the token rather than to a scheduler's timing.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "payflow.rate-limit.merchants.globex.rate=2",
      "payflow.rate-limit.merchants.globex.burst=3"
    })
class RateLimitApiTest {

  private static final long MS = 1_000_000L;

  /** Starts near the end of the long range, so the limiter must compare times by difference. */
  static final AtomicLong NOW = new AtomicLong(Long.MAX_VALUE - 60_000 * MS);

  /** The configured limits, on the test's clock instead of {@link System#nanoTime}. */
  @TestConfiguration
  static class ManualClock {
    @Bean
    @Primary
    RateLimiter manualRateLimiter(
        RateLimitProperties props, ApiKeyStore store, MerchantKeys loaded) {
      return new RateLimiter(props.defaults(), props.overrides(store.merchants()), NOW::get);
    }
  }

  @LocalServerPort int port;
  @Autowired JdbcClient jdbc;

  private Api globex;
  private Api acme;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    globex = new Api(port, TestKeys.GLOBEX);
    acme = new Api(port, TestKeys.ACME);
    // An hour idle fills every bucket, whatever the test before left in it.
    NOW.addAndGet(3_600_000 * MS);
  }

  private long orders(String merchant) {
    return jdbc.sql("SELECT count(*) FROM orders WHERE merchant_id = :m")
        .param("m", merchant)
        .query(Long.class)
        .single();
  }

  private Api.Response create(String... headers) {
    return globex.post("/v1/orders", Api.orderBody(), headers);
  }

  private static void assertRefused(Api.Response r, String retryAfter, String reset) {
    assertThat(r.status()).as(r.body()).isEqualTo(429);
    assertThat(r.errorCode()).isEqualTo("rate_limited");
    assertThat(r.header("Retry-After")).isEqualTo(retryAfter);
    assertThat(r.header("RateLimit-Limit")).isEqualTo("3");
    assertThat(r.header("RateLimit-Remaining")).isEqualTo("0");
    assertThat(r.header("RateLimit-Reset")).isEqualTo(reset);
  }

  @Test
  void theBurstGoesThroughAtOnceThenTokensComeBackAtTheRate() {
    for (int left = 2; left >= 0; left--) {
      Api.Response r = create();
      assertThat(r.status()).as(r.body()).isEqualTo(201);
      assertThat(r.header("RateLimit-Limit")).isEqualTo("3");
      assertThat(r.header("RateLimit-Remaining")).isEqualTo(String.valueOf(left));
      assertThat(r.header("Retry-After")).isNull();
    }
    // The next token is 500 ms away and the bucket full again in 1.5 s; both round up.
    assertRefused(create(), "1", "2");
    assertThat(orders("globex")).as("a refused request creates nothing").isEqualTo(3);

    NOW.addAndGet(499 * MS);
    assertRefused(create(), "1", "2");
    NOW.addAndGet(MS);
    assertThat(create().status()).as("the token is back to the nanosecond").isEqualTo(201);
    assertRefused(create(), "1", "2");

    // A second brings two tokens, and a refusal in between takes none of them.
    NOW.addAndGet(1_000 * MS);
    assertThat(create().status()).isEqualTo(201);
    assertThat(globex.get("/v1/orders").status()).as("reads count too").isEqualTo(200);
    assertRefused(globex.get("/v1/orders"), "1", "2");

    // Idle far longer than it takes to fill: the bucket holds the burst and no more.
    NOW.addAndGet(600_000 * MS);
    for (int i = 0; i < 3; i++) {
      assertThat(create().status()).isEqualTo(201);
    }
    assertRefused(create(), "1", "2");
    assertThat(orders("globex")).isEqualTo(3 + 1 + 1 + 3);
  }

  @Test
  void aClientThatWaitsTheRetryAfterItIsGivenIsLetThroughNextTime() {
    int created = 0;
    int refused = 0;
    // As fast as it can for 60 simulated seconds, sleeping only when told to.
    long end = NOW.get() + 60_000 * MS;
    boolean lastRefused = false;
    while (NOW.get() - end < 0) {
      Api.Response r = create();
      if (r.status() == 429) {
        assertThat(lastRefused).as("refused straight after waiting as told").isFalse();
        refused++;
        lastRefused = true;
        NOW.addAndGet(Long.parseLong(r.header("Retry-After")) * 1_000 * MS);
      } else {
        assertThat(r.status()).as(r.body()).isEqualTo(201);
        created++;
        lastRefused = false;
        NOW.addAndGet(MS);
      }
    }
    // The burst, then two a second: Retry-After rounds the 500 ms wait up to a second.
    assertThat(created).isBetween(3 + 2 * 59, 3 + 2 * 60);
    assertThat(refused).isBetween(59, 61);
    assertThat(orders("globex")).isEqualTo(created);
  }

  @Test
  void aRefusedRequestIsNotRememberedUnderItsIdempotencyKey() {
    for (int i = 0; i < 3; i++) {
      create();
    }
    String key = "rate-limited-then-retried";
    assertRefused(create("Idempotency-Key", key), "1", "2");

    // Retrying with the same key after the wait creates the order: the 429 was never stored.
    NOW.addAndGet(500 * MS);
    Api.Response first = create("Idempotency-Key", key);
    assertThat(first.status()).as(first.body()).isEqualTo(201);
    assertThat(first.header("Idempotent-Replayed")).isNull();

    // A replay is still a request: it waits for a token like any other, then replays.
    assertRefused(create("Idempotency-Key", key), "1", "2");
    NOW.addAndGet(500 * MS);
    Api.Response replay = create("Idempotency-Key", key);
    assertThat(replay.status()).isEqualTo(201);
    assertThat(replay.header("Idempotent-Replayed")).isEqualTo("true");
    assertThat(replay.json().get("id")).isEqualTo(first.json().get("id"));
    assertThat(orders("globex")).isEqualTo(4);
  }

  @Test
  void anotherMerchantIsNotSlowedByAnEmptyBucket() {
    for (int i = 0; i < 3; i++) {
      create();
    }
    assertRefused(create(), "1", "2");
    for (int i = 0; i < 20; i++) {
      Api.Response r = acme.post("/v1/orders", Api.orderBody());
      assertThat(r.status()).as(r.body()).isEqualTo(201);
      assertThat(r.header("RateLimit-Limit")).isEqualTo("1000000");
    }
    assertRefused(create(), "1", "2");
  }
}
