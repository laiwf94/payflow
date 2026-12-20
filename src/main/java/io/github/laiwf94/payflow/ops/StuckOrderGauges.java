package io.github.laiwf94.payflow.ops;

import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderRepository.StuckCount;
import io.github.laiwf94.payflow.order.OrderState;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

/**
 * Stuck orders as metrics, for the {@code PayflowOrdersStuck} alert: per live state, {@code
 * payflow_orders_stuck} counts the orders {@code GET /ops/orders/stuck} would list with its
 * defaults, and {@code payflow_orders_oldest_step_age_seconds} is how long that state's oldest live
 * step has been running.
 *
 * <p>Every instance counts on its own schedule with one aggregate query, so each reports the same
 * database-wide numbers and the rules take the {@code max} across instances. The scrape reads the
 * last count; it never queries the database. When a count fails (the database is unreachable) the
 * last numbers stay, and the age keeps growing from the oldest step start last seen, so an outage
 * does not make stuck orders look recovered.
 *
 * <p>Every live state has its series from startup, at zero, so a rule sees the first stuck order as
 * a change rather than as a new series.
 */
@Component
public class StuckOrderGauges implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(StuckOrderGauges.class);

  private final OrderRepository orders;
  private final OpsProperties props;
  private final Clock clock;
  private final Map<OrderState, AtomicLong> stuck = new EnumMap<>(OrderState.class);
  private final Map<OrderState, AtomicReference<Instant>> oldest = new EnumMap<>(OrderState.class);
  private ScheduledExecutorService sampler;
  private ScheduledFuture<?> schedule;

  public StuckOrderGauges(
      OrderRepository orders, OpsProperties props, Clock clock, MeterRegistry meters) {
    this.orders = orders;
    this.props = props;
    this.clock = clock;
    for (OrderState s : OrderState.values()) {
      if (s.isTerminal()) {
        continue;
      }
      AtomicLong count = new AtomicLong();
      AtomicReference<Instant> since = new AtomicReference<>();
      stuck.put(s, count);
      oldest.put(s, since);
      Gauge.builder("payflow.orders.stuck", count, AtomicLong::get)
          .description("live orders whose current step started more than stuck-after ago")
          .tag("state", s.name())
          .register(meters);
      Gauge.builder("payflow.orders.oldest_step_age", since, this::ageSeconds)
          .description("how long the oldest live step in this state has been running")
          .tag("state", s.name())
          .baseUnit("seconds")
          .register(meters);
    }
  }

  private double ageSeconds(AtomicReference<Instant> since) {
    Instant at = since.get();
    if (at == null) {
      return 0;
    }
    return Math.max(0, Duration.between(at, clock.instant()).toMillis() / 1e3);
  }

  /** Counts once. Returns false, keeping the last numbers, when the database can't be read. */
  public boolean sample() {
    try {
      Map<OrderState, StuckCount> found = new EnumMap<>(OrderState.class);
      for (StuckCount c : orders.countStuck(clock.instant().minus(props.stuckAfter()))) {
        found.put(c.state(), c);
      }
      for (Map.Entry<OrderState, AtomicLong> e : stuck.entrySet()) {
        StuckCount c = found.get(e.getKey());
        e.getValue().set(c == null ? 0 : c.stuck());
        oldest.get(e.getKey()).set(c == null ? null : c.oldestStepStartedAt());
      }
      return true;
    } catch (DataAccessException e) {
      log.warn("could not count stuck orders; keeping the last count: {}", e.getMessage());
      return false;
    }
  }

  @Override
  public synchronized void start() {
    if (sampler != null) {
      return;
    }
    sampler =
        Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("stuck-orders").daemon().factory());
    long every = props.stuckSampleInterval().toMillis();
    schedule = sampler.scheduleWithFixedDelay(this::sampleQuietly, 0, every, TimeUnit.MILLISECONDS);
  }

  private void sampleQuietly() {
    try {
      sample();
    } catch (RuntimeException e) {
      // Anything else must not end the schedule, which a thrown exception would.
      log.warn("counting stuck orders failed", e);
    }
  }

  @Override
  public synchronized void stop() {
    if (sampler != null) {
      schedule.cancel(true);
      sampler.shutdownNow();
      sampler = null;
      schedule = null;
    }
  }

  @Override
  public synchronized boolean isRunning() {
    return sampler != null;
  }
}
