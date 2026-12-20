package io.github.laiwf94.payflow.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderRepository.StuckCount;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.TestKeys;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;

/**
 * The stuck-order gauges count exactly what {@code GET /ops/orders/stuck} lists with its defaults,
 * so the alert built on them leads an operator to the orders the operator API then shows.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class StuckOrderGaugesTest {

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired JdbcClient jdbc;
  @Autowired StuckOrderGauges gauges;
  @Autowired MeterRegistry meters;

  private UUID newOrder() {
    Api.Response r = new Api(port, TestKeys.ACME).post("/v1/orders", Api.orderBody());
    assertThat(r.status()).isEqualTo(201);
    return UUID.fromString(r.json().get("id").asString());
  }

  private void set(UUID id, String assignments) {
    jdbc.sql("UPDATE orders SET " + assignments + " WHERE id = :id").param("id", id).update();
  }

  private double stuck(OrderState s) {
    return meters.get("payflow.orders.stuck").tag("state", s.name()).gauge().value();
  }

  private double oldestAge(OrderState s) {
    return meters.get("payflow.orders.oldest_step_age").tag("state", s.name()).gauge().value();
  }

  /** What the operator API lists with its defaults, per state. */
  private Map<OrderState, Long> listed() {
    Api.Response r = new Api(managementPort, TestKeys.OPERATOR).get("/ops/orders/stuck?limit=500");
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    JsonNode data = r.json().get("data");
    assertThat(data.size()).as("more stuck orders than one page").isLessThan(500);
    Map<OrderState, Long> out = new EnumMap<>(OrderState.class);
    data.forEach(
        o ->
            out.merge(
                OrderState.valueOf(o.get("state").asString().toUpperCase(java.util.Locale.ROOT)),
                1L,
                Long::sum));
    return out;
  }

  @Test
  void everyLiveStateHasItsSeriesFromStartupAndNoFinishedStateHasOne() {
    for (OrderState s : OrderState.values()) {
      boolean present =
          meters.find("payflow.orders.stuck").tag("state", s.name()).gauge() != null
              && meters.find("payflow.orders.oldest_step_age").tag("state", s.name()).gauge()
                  != null;
      assertThat(present).as(s.name()).isEqualTo(!s.isTerminal());
    }
  }

  @Test
  void countsWhatTheOperatorApiListsPerState() {
    UUID young = newOrder();
    UUID old = newOrder();
    UUID compensating = newOrder();
    UUID done = newOrder();
    UUID parked = newOrder();
    set(young, "step_started_at = now() - interval '1 minute'");
    set(old, "step_started_at = now() - interval '40 days'");
    set(
        compensating,
        "state = 'RELEASING_INVENTORY', step_started_at = now() - interval '2 hours'");
    // Finished: never stuck however old its last step.
    set(done, "state = 'RELEASING_INVENTORY'");
    set(
        done,
        "state = 'FAILED', next_attempt_at = NULL, step_started_at = now() - interval '9 days'");
    // A manual-capture order waiting for the merchant: live, but not stuck.
    set(parked, "state = 'INVENTORY_RESERVED'");
    set(parked, "state = 'PAYMENT_AUTHORIZED'");
    set(
        parked,
        "capture_mode = 'manual', authorization_expires_at = now() + interval '6 days',"
            + " step_started_at = now() - interval '3 days'");

    assertThat(gauges.sample()).isTrue();
    Map<OrderState, Long> listed = listed();
    for (OrderState s : OrderState.values()) {
      if (!s.isTerminal()) {
        assertThat(stuck(s)).as(s.name()).isEqualTo((double) listed.getOrDefault(s, 0L));
      }
    }
    assertThat(stuck(OrderState.PENDING)).isGreaterThanOrEqualTo(1);
    assertThat(stuck(OrderState.RELEASING_INVENTORY)).isGreaterThanOrEqualTo(1);
    // The oldest step in a state is its age however many stuck orders it has.
    assertThat(oldestAge(OrderState.PENDING))
        .isGreaterThanOrEqualTo((double) (Duration.ofDays(40).toSeconds() - 60));

    // Once an operator's retry gives the order a fresh step clock, it is no longer counted.
    double before = stuck(OrderState.PENDING);
    set(old, "step_started_at = now()");
    assertThat(gauges.sample()).isTrue();
    assertThat(stuck(OrderState.PENDING)).isEqualTo(before - 1);
    assertThat(oldestAge(OrderState.PENDING)).isLessThan((double) Duration.ofDays(40).toSeconds());
  }

  @Test
  void anUnreadableDatabaseKeepsTheLastCountAndTheAgeKeepsGrowing() {
    OrderRepository repo = mock(OrderRepository.class);
    Instant t0 = Instant.parse("2026-12-21T10:00:00Z");
    AtomicReference<Instant> now = new AtomicReference<>(t0);
    Clock clock =
        new Clock() {
          @Override
          public ZoneOffset getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(java.time.ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return now.get();
          }
        };
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    StuckOrderGauges g =
        new StuckOrderGauges(
            repo,
            new OpsProperties(Duration.ofMinutes(15), Duration.ofSeconds(30)),
            clock,
            registry);
    when(repo.countStuck(t0.minus(Duration.ofMinutes(15))))
        .thenReturn(
            List.of(
                new StuckCount(OrderState.REVERSING_PAYMENT, 2, t0.minus(Duration.ofHours(1))),
                new StuckCount(OrderState.PENDING, 0, t0.minusSeconds(5))));
    assertThat(g.sample()).isTrue();
    double reversing =
        registry.get("payflow.orders.stuck").tag("state", "REVERSING_PAYMENT").gauge().value();
    assertThat(reversing).isEqualTo(2);
    assertThat(registry.get("payflow.orders.stuck").tag("state", "PENDING").gauge().value())
        .isZero();
    assertThat(age(registry, "REVERSING_PAYMENT")).isCloseTo(3600, within(0.01));
    assertThat(age(registry, "PENDING")).isCloseTo(5, within(0.01));
    // A state with no live order has no age.
    assertThat(age(registry, "PAYMENT_CAPTURED")).isZero();

    now.set(t0.plusSeconds(60));
    when(repo.countStuck(t0.plusSeconds(60).minus(Duration.ofMinutes(15))))
        .thenThrow(new DataAccessResourceFailureException("connection refused"));
    assertThat(g.sample()).isFalse();
    assertThat(
            registry.get("payflow.orders.stuck").tag("state", "REVERSING_PAYMENT").gauge().value())
        .isEqualTo(2);
    assertThat(age(registry, "REVERSING_PAYMENT")).isCloseTo(3660, within(0.01));

    // And a state that empties out goes back to zero on the next count that works.
    now.set(t0.plusSeconds(120));
    when(repo.countStuck(t0.plusSeconds(120).minus(Duration.ofMinutes(15)))).thenReturn(List.of());
    assertThat(g.sample()).isTrue();
    assertThat(
            registry.get("payflow.orders.stuck").tag("state", "REVERSING_PAYMENT").gauge().value())
        .isZero();
    assertThat(age(registry, "REVERSING_PAYMENT")).isZero();
  }

  private static double age(SimpleMeterRegistry registry, String state) {
    return registry.get("payflow.orders.oldest_step_age").tag("state", state).gauge().value();
  }

  @Test
  void refusesSettingsThatCouldNotWork() {
    assertThatThrownBy(() -> new OpsProperties(Duration.ZERO, Duration.ofSeconds(30)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new OpsProperties(Duration.ofMinutes(15), Duration.ofMillis(500)))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
