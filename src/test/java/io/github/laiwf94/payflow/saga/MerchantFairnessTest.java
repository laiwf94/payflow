package io.github.laiwf94.payflow.saga;

import static io.github.laiwf94.payflow.order.OrderState.*;
import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * A noisy neighbour on a clock the test moves by hand: acme has 1,000 orders waiting, all older
 * than anything else, while three quiet merchants keep sending a few. Each poll is one claim of 16
 * with a cap of 12 per merchant, run to the end before the clock moves on 100 ms, so the share each
 * merchant gets is decided by the claim alone and can be checked exactly, poll by poll.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = "payflow.saga.enabled=false")
class MerchantFairnessTest {

  private static final int BATCH = 16;
  private static final int CAP = 12;
  private static final Duration POLL = Duration.ofMillis(100);
  private static final int BACKLOG = 1_000;

  @Autowired OrderRepository repo;
  @Autowired OrderTransitions transitions;
  @Autowired JdbcClient jdbc;

  private final MutableClock clock = new MutableClock(Instant.now());
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

  /** The orders whose first step ran, in the order they ran. */
  private final List<Order> started = new ArrayList<>();

  @BeforeEach
  void clean() {
    Db.truncateAll(jdbc);
  }

  private SagaWorker worker() {
    Map<OrderState, Function<Order, StepOutcome>> script = new LinkedHashMap<>();
    script.put(
        PENDING,
        o -> {
          synchronized (started) {
            started.add(o);
          }
          return new StepOutcome.Advance(INVENTORY_RESERVED, Fields.reservation("r"));
        });
    script.put(
        INVENTORY_RESERVED, o -> new StepOutcome.Advance(PAYMENT_AUTHORIZED, Fields.payment("p")));
    script.put(
        PAYMENT_AUTHORIZED,
        o -> new StepOutcome.Advance(PAYMENT_CAPTURED, Fields.money(o.amount().minorUnits(), 0)));
    script.put(
        PAYMENT_CAPTURED, o -> new StepOutcome.Advance(COMPLETED, Fields.shipment("s", "t")));
    script.put(CANCELLING_SHIPMENT, o -> new StepOutcome.Advance(REVERSING_PAYMENT));
    script.put(REVERSING_PAYMENT, o -> new StepOutcome.Advance(RELEASING_INVENTORY));
    script.put(RELEASING_INVENTORY, o -> new StepOutcome.Advance(FAILED));
    List<SagaStep> steps = new ArrayList<>();
    script.forEach(
        (state, fn) ->
            steps.add(
                new SagaStep() {
                  @Override
                  public OrderState handles() {
                    return state;
                  }

                  @Override
                  public StepOutcome execute(Order order, boolean resumed) {
                    return fn.apply(order);
                  }
                }));
    SagaProperties props =
        new SagaProperties(
            true,
            Duration.ofSeconds(30),
            POLL,
            BATCH,
            BATCH,
            Duration.ofMillis(100),
            Duration.ofSeconds(5),
            5,
            Duration.ofMinutes(2),
            Duration.ofSeconds(2),
            Duration.ofSeconds(5),
            CAP);
    return new SagaWorker(
        repo,
        transitions,
        steps,
        props,
        clock,
        new Backoff(props.backoffBase(), props.backoffCap(), new SplittableRandom(1)),
        CrashPoints.NONE,
        meters);
  }

  /** Who sends what in poll {@code p}, besides acme's backlog. */
  private static Map<String, Integer> arrivals(int p) {
    Map<String, Integer> in = new TreeMap<>();
    if (p < 60) {
      in.put("globex", 1);
    }
    if (p < 60 && p % 7 == 0) {
      in.put("initech", 1);
    }
    if (p == 10) {
      in.put("hooli", 20);
    }
    return in;
  }

  @Test
  void aThousandOrderBacklogAtOneMerchantDoesNotHoldUpTheOthers() {
    // acme's backlog, oldest first, a microsecond apart and a minute old when polling starts.
    Map<String, ArrayDeque<UUID>> waiting = new TreeMap<>();
    Map<UUID, Integer> arrivedInPoll = new HashMap<>();
    Instant backlogStart = clock.instant().minusSeconds(60);
    for (int i = 0; i < BACKLOG; i++) {
      Order o = Orders.pending("acme", backlogStart.plusNanos(i * 1_000L));
      repo.insert(o);
      waiting.computeIfAbsent("acme", m -> new ArrayDeque<>()).add(o.id());
      arrivedInPoll.put(o.id(), 0);
    }

    SagaWorker w = worker();
    Map<String, Integer> longestWait = new TreeMap<>();
    int aloneAtCap = 0;
    int p = 0;
    while (waiting.values().stream().anyMatch(q -> !q.isEmpty()) || p < 60) {
      for (Map.Entry<String, Integer> a : arrivals(p).entrySet()) {
        for (int i = 0; i < a.getValue(); i++) {
          // A microsecond apart, so "oldest" is the order they arrived in, and all due now.
          Order o =
              Orders.pending(a.getKey(), clock.instant().minusNanos((a.getValue() - i) * 1_000L));
          repo.insert(o);
          waiting.computeIfAbsent(a.getKey(), m -> new ArrayDeque<>()).add(o.id());
          arrivedInPoll.put(o.id(), p);
        }
      }
      Map<String, Integer> due = new TreeMap<>();
      waiting.forEach((m, q) -> due.put(m, q.size()));
      due.values().removeIf(n -> n == 0);

      int claimed = w.runOnce();

      Map<String, List<UUID>> ranIds = new TreeMap<>();
      synchronized (started) {
        for (Order o : started) {
          ranIds.computeIfAbsent(o.merchantId(), m -> new ArrayList<>()).add(o.id());
          longestWait.merge(o.merchantId(), p - arrivedInPoll.get(o.id()), Math::max);
        }
        started.clear();
      }
      Map<String, Integer> ran = new TreeMap<>();
      for (Map.Entry<String, List<UUID>> e : ranIds.entrySet()) {
        // A claim runs its orders in any order, but they are the merchant's oldest waiting ones.
        ArrayDeque<UUID> queue = waiting.get(e.getKey());
        List<UUID> oldest = new ArrayList<>();
        for (int i = 0; i < e.getValue().size() && !queue.isEmpty(); i++) {
          oldest.add(queue.poll());
        }
        assertThat(e.getValue())
            .as("poll %d: %s's oldest waiting orders, each once", p, e.getKey())
            .containsExactlyInAnyOrderElementsOf(oldest);
        ran.put(e.getKey(), e.getValue().size());
      }
      int finalP = p;
      assertThat(claimed).isEqualTo(ran.values().stream().mapToInt(Integer::intValue).sum());

      // Work-conserving: the batch is as full as the cap allows.
      int canRun = due.values().stream().mapToInt(n -> Math.min(n, CAP)).sum();
      assertThat(claimed).as("poll %d: %s due", p, due).isEqualTo(Math.min(BATCH, canRun));
      // Nobody past the cap, and everyone with work gets at least an equal share of the batch.
      int share = due.isEmpty() ? 0 : BATCH / due.size();
      due.forEach(
          (m, n) -> {
            int got = ran.getOrDefault(m, 0);
            assertThat(got).as("poll %d: %s of %s", finalP, m, due).isLessThanOrEqualTo(CAP);
            assertThat(got)
                .as("poll %d: %s's share of %s", finalP, m, due)
                .isGreaterThanOrEqualTo(Math.min(Math.min(n, share), CAP));
          });
      if (due.keySet().equals(Set.of("acme")) && due.get("acme") >= CAP) {
        assertThat(ran).containsExactlyEntriesOf(Map.of("acme", CAP));
        aloneAtCap++;
      }
      assertThat(w.runningByMerchant()).as("each poll runs to the end").isEmpty();

      clock.advance(POLL);
      p++;
      assertThat(p).as("the backlog drains").isLessThan(500);
    }

    // Every order ran exactly once, each merchant's oldest first, and all of them completed.
    assertThat(jdbc.sql("SELECT state, count(*) FROM orders GROUP BY state").query().listOfRows())
        .singleElement()
        .satisfies(
            row -> {
              assertThat(row.get("state")).isEqualTo("COMPLETED");
              assertThat(((Number) row.get("count")).intValue()).isEqualTo(BACKLOG + 60 + 9 + 20);
            });

    // The bound, in polls of 100 ms: one order at a time never waits behind the backlog, and a
    // burst of 20 among four busy merchants gets at least 16 / 4 a poll, so 5 polls at most.
    assertThat(longestWait.get("globex")).isZero();
    assertThat(longestWait.get("initech")).isZero();
    assertThat(longestWait.get("hooli")).isLessThanOrEqualTo(Math.ceilDiv(20, BATCH / 4) - 1);
    assertThat(aloneAtCap).as("acme alone runs at its cap, not at the batch").isPositive();
    assertThat(meters.get("payflow.saga.in_flight").tag("merchant", "acme").gauge().value())
        .isZero();
  }
}
