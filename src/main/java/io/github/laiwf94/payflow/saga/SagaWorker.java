package io.github.laiwf94.payflow.saga;

import io.github.laiwf94.payflow.order.Claim;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.OrderTransitions.Claimed;
import io.github.laiwf94.payflow.order.StateChange;
import io.github.laiwf94.payflow.payment.Payment;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.SmartLifecycle;

/**
 * Drives orders through their saga.
 *
 * <p>A dispatcher thread leases due orders from Postgres and hands each to a virtual thread, which
 * runs steps until the order is terminal, has to wait for a retry, or the lease is lost. No
 * database transaction is open while a step talks to a dependency: the lease token, checked on
 * every write, is what keeps two workers from acting on one order.
 *
 * <p>Each write is one transaction: the fenced transition that records the step's outcome also
 * extends the lease and makes the next step due now, and the worker goes straight on to that step
 * with the row the write returned. The order's tenders are read once, with the claim, and kept
 * current from the worker's own writes, so a payment step reads nothing before it calls the
 * provider. A happy-path order costs the claim plus one commit per step.
 *
 * <p>If the process dies mid-step the lease simply expires. The next worker to claim the order is
 * told the work was {@code resumed}, so the step checks what already happened before acting.
 *
 * <p>A clean stop doesn't make anyone wait for that expiry. The dispatcher stops claiming, each
 * in-flight order finishes the step it is in and gives its lease back at the next step boundary,
 * and whatever is still mid-step when {@link SagaProperties#shutdownGrace()} runs out is handed
 * back the way a crash would leave it, only already expired: see {@link OrderRepository#abandon}.
 */
public class SagaWorker implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(SagaWorker.class);

  /** Compensation retries past this many attempts are logged as errors: someone should look. */
  static final int COMPENSATION_ALERT_ATTEMPTS = 10;

  private final OrderRepository repo;
  private final OrderTransitions transitions;
  private final Map<OrderState, SagaStep> steps = new EnumMap<>(OrderState.class);
  private final SagaProperties props;
  private final Clock clock;
  private final Backoff backoff;
  private final CrashPoints crash;
  private final MeterRegistry meters;
  private final Semaphore permits;
  private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
  private final Object signal = new Object();

  /** Orders being processed right now, by id, with the lease token each holds. */
  private final Map<UUID, UUID> inFlight = new ConcurrentHashMap<>();

  private boolean woken;
  private volatile boolean running;

  /** Set once {@link #stop()} begins: no new step starts, finished steps give their lease back. */
  private volatile boolean draining;

  private Thread dispatcher;

  public SagaWorker(
      OrderRepository repo,
      OrderTransitions transitions,
      List<SagaStep> stepList,
      SagaProperties props,
      Clock clock,
      Backoff backoff,
      CrashPoints crash,
      MeterRegistry meters) {
    this.repo = repo;
    this.transitions = transitions;
    this.props = props;
    this.clock = clock;
    this.backoff = backoff;
    this.crash = crash;
    this.meters = meters;
    this.permits = new Semaphore(props.maxInFlight());
    for (SagaStep s : stepList) {
      if (steps.put(s.handles(), s) != null) {
        throw new IllegalStateException("two steps handle " + s.handles());
      }
    }
  }

  /** Wakes the dispatcher, e.g. right after a new order commits, instead of waiting for a poll. */
  public void wakeUp() {
    synchronized (signal) {
      woken = true;
      signal.notifyAll();
    }
  }

  /**
   * Claims one batch and processes it on the calling thread. Returns the number claimed. A
   * non-empty claim passes the crash point {@code claimed} once it has committed, before its first
   * step.
   */
  public int runOnce() {
    List<Claimed> claims =
        transitions.claimDue(clock.instant(), props.lease(), props.batchSize(), crash);
    if (!claims.isEmpty()) {
      crash.at("claimed");
    }
    claims.forEach(this::process);
    return claims.size();
  }

  /**
   * An order as this worker holds it between steps: the row its last write returned and its tenders
   * as that write left them.
   */
  private record Held(Order order, List<Payment> tenders) {}

  void process(Claimed claimed) {
    Claim claim = claimed.claim();
    Held held = new Held(claim.order(), claimed.tenders());
    UUID token = claim.leaseToken();
    boolean resumed = claim.recovered() || claim.order().attempt() > 0;
    boolean pendingRecovery = claim.recovered();
    MDC.put("order_id", claim.order().id().toString());
    MDC.put("correlation_id", claim.order().correlationId());
    inFlight.put(claim.order().id(), token);
    try {
      if (claim.recovered()) {
        log.info("resuming order in {} after a lease that was not released", claim.order().state());
      }
      while (held != null && !held.order().state().isTerminal()) {
        if (draining) {
          handBack(held.order(), token, pendingRecovery);
          return;
        }
        held = step(held, token, resumed);
        resumed = false;
        pendingRecovery = false;
      }
    } finally {
      inFlight.remove(claim.order().id());
      MDC.remove("order_id");
      MDC.remove("correlation_id");
    }
  }

  /**
   * Gives an order back between steps while stopping. Its last step committed, so a plain release
   * is exact, with one exception: a claim that recovered an expired lease hasn't run its resumed
   * step yet, and releasing would hide that the step before the crash may have half happened. That
   * one is abandoned instead, so the next worker is still told it is resuming.
   */
  private void handBack(Order order, UUID token, boolean pendingRecovery) {
    boolean handed =
        pendingRecovery ? repo.abandon(order.id(), token) : repo.release(order.id(), token);
    if (handed) {
      log.info("handed order in {} back at shutdown", order.state());
      meters.counter("payflow.saga.handed_back", "how", "between_steps").increment();
    }
  }

  /** Runs one step. Returns the order to continue with, or null to stop. */
  private Held step(Held held, UUID token, boolean resumed) {
    Order order = held.order();
    OrderState state = order.state();
    if (order.cancelRequested() && isForward(state)) {
      return move(
          held, token, state.compensation(), StepOutcome.Fields.NONE, List.of(), null, null);
    }
    SagaStep step = steps.get(state);
    StepOutcome outcome;
    if (step == null) {
      log.error("no step handles {}", state);
      outcome = new StepOutcome.Retry("no step handles " + state);
    } else {
      crash.at("before:" + state);
      long started = System.nanoTime();
      try {
        outcome = step.execute(order, held.tenders(), resumed);
      } catch (RuntimeException e) {
        log.warn("step {} failed unexpectedly", state, e);
        outcome = new StepOutcome.Retry("unexpected " + e.getClass().getSimpleName());
      }
      Timer.builder("payflow.saga.step")
          .tag("state", state.name())
          .tag("outcome", outcome.getClass().getSimpleName().toLowerCase(java.util.Locale.ROOT))
          .register(meters)
          .record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
      crash.at("after:" + state);
    }
    return switch (outcome) {
      case StepOutcome.Advance a ->
          move(held, token, a.next(), a.fields(), a.tenders(), null, null);
      case StepOutcome.Fail f ->
          move(held, token, f.compensateTo(), f.fields(), f.tenders(), f.code(), f.message());
      case StepOutcome.Progress p -> progress(held, token, p);
      case StepOutcome.Retry r -> retry(held, token, r);
      case StepOutcome.Await a -> await(held, token, a);
    };
  }

  /**
   * Records part of a step's work and keeps the lease, so the same step runs again at once from
   * where this left off. The attempt count and the step's start stay as they are: progress is not a
   * new attempt, and the step's timeout covers all of its parts.
   */
  private Held progress(Held held, UUID token, StepOutcome.Progress p) {
    Order order = held.order();
    Instant now = clock.instant();
    OrderState state = order.state();
    StateChange.Builder b =
        StateChange.to(state)
            .attempt(order.attempt())
            .nextAttemptAt(now)
            .keepLeaseUntil(now.plus(props.lease()));
    record(b, p.fields());
    Optional<Order> updated = transitions.apply(order, token, b.build(), p.tenders(), now, crash);
    if (updated.isEmpty()) {
      log.warn("lost the lease on order in {}; another worker has it", state);
      return null;
    }
    meters.counter("payflow.saga.progress", "state", state.name()).increment();
    crash.at("committed:" + state);
    return new Held(updated.get(), Payment.saved(held.tenders(), p.tenders(), now));
  }

  /**
   * Parks the order until {@code a.until()}, giving the lease back, or fails it once that has
   * passed. The write is made against the version this worker read, so a request that changed the
   * order while the step ran leaves it due now instead of parked (see {@link
   * OrderRepository#update(UUID, UUID, OrderState, Long, StateChange, Instant)}).
   */
  private Held await(Held held, UUID token, StepOutcome.Await a) {
    Order order = held.order();
    Instant now = clock.instant();
    OrderState state = order.state();
    if (!now.isBefore(a.until())) {
      StepOutcome.Fail f = a.onDeadline();
      log.warn("{} waited until {} with nothing to do: {}", state, a.until(), f.message());
      List<Payment> tenders = new ArrayList<>(a.tenders());
      tenders.addAll(f.tenders());
      return move(held, token, f.compensateTo(), f.fields(), tenders, f.code(), f.message());
    }
    StateChange.Builder wait = StateChange.to(state).attempt(0).nextAttemptAt(a.until());
    if (a.fields().authorizationExpiresAt() != null) {
      wait.authorizationExpiresAt(a.fields().authorizationExpiresAt());
    }
    if (a.fields().reauthorizedAt() != null) {
      wait.reauthorizedAt(a.fields().reauthorizedAt());
    }
    Optional<Order> parked = transitions.apply(order, token, wait.build(), a.tenders(), now, crash);
    if (parked.isPresent()) {
      log.info("{} waits until {}: {}", state, a.until(), a.reason());
      meters.counter("payflow.saga.waits", "state", state.name()).increment();
    }
    crash.at("committed:" + state);
    return null;
  }

  private Held retry(Held held, UUID token, StepOutcome.Retry r) {
    Order order = held.order();
    Instant now = clock.instant();
    OrderState state = order.state();
    int next = order.attempt() + 1;
    if (isForward(state)
        && (next >= props.maxAttempts()
            || !now.isBefore(order.stepStartedAt().plus(props.stepTimeout())))) {
      log.warn("{} gave up after {} attempts: {}", state, next, r.reason());
      return move(
          held,
          token,
          state.compensation(),
          StepOutcome.Fields.NONE,
          List.of(),
          "step_timeout",
          stepName(state) + " did not succeed in time: " + r.reason());
    }
    Duration delay = backoff.delay(order.attempt());
    if (delay.compareTo(r.minDelay()) < 0) {
      delay = r.minDelay();
    }
    meters.counter("payflow.saga.retries", "state", state.name()).increment();
    if (state.isCompensating() && next >= COMPENSATION_ALERT_ATTEMPTS) {
      log.error("compensation {} still failing after {} attempts: {}", state, next, r.reason());
    } else {
      log.info("{} will retry in {} ms: {}", state, delay.toMillis(), r.reason());
    }
    transitions.apply(
        order,
        token,
        StateChange.to(state).attempt(next).nextAttemptAt(now.plus(delay)).build(),
        List.of(),
        now,
        crash);
    crash.at("committed:" + state);
    return null;
  }

  /**
   * Moves the order to {@code next}. Unless {@code next} is terminal the same write keeps the lease
   * and makes the order due now, so the worker runs the next step at once, inside this claim. The
   * tenders it returns are {@code held} with {@code tenders} saved over them; a move to {@code
   * FAILED} or {@code CANCELLED} also cancels tenders still pending, which the returned list does
   * not show, but nothing runs after a terminal state.
   */
  private Held move(
      Held held,
      UUID token,
      OrderState next,
      StepOutcome.Fields f,
      List<Payment> tenders,
      String failureCode,
      String failureMessage) {
    Order order = held.order();
    Instant now = clock.instant();
    StateChange.Builder b = StateChange.to(next).attempt(0).stepStartedAt(now);
    if (!next.isTerminal()) {
      b.nextAttemptAt(now).keepLeaseUntil(now.plus(props.lease()));
    }
    record(b, f);
    if (failureCode != null) {
      b.failure(failureCode, failureMessage);
    }
    Optional<Order> updated = transitions.apply(order, token, b.build(), tenders, now, crash);
    if (updated.isEmpty()) {
      log.warn("lost the lease on order in {}; another worker has it", order.state());
      return null;
    }
    log.info("order {} -> {}", order.state(), next);
    meters
        .counter("payflow.saga.transitions", "from", order.state().name(), "to", next.name())
        .increment();
    crash.at("committed:" + order.state());
    return new Held(updated.get(), Payment.saved(held.tenders(), tenders, now));
  }

  /** Puts what a step learned from its dependencies into the write. */
  private static void record(StateChange.Builder b, StepOutcome.Fields f) {
    if (f.reservationId() != null) {
      b.reservationId(f.reservationId());
    }
    if (f.paymentId() != null) {
      b.paymentId(f.paymentId());
    }
    if (f.shipmentId() != null) {
      b.shipment(f.shipmentId(), f.trackingNumber());
    }
    if (f.capturedMinor() != null) {
      b.capturedMinor(f.capturedMinor());
    }
    if (f.refundedMinor() != null) {
      b.refundedMinor(f.refundedMinor());
    }
    if (f.authorizationExpiresAt() != null) {
      b.authorizationExpiresAt(f.authorizationExpiresAt());
    }
    if (f.reauthorizedAt() != null) {
      b.reauthorizedAt(f.reauthorizedAt());
    }
  }

  private static boolean isForward(OrderState s) {
    return !s.isTerminal() && !s.isCompensating();
  }

  private static String stepName(OrderState s) {
    return switch (s) {
      case PENDING -> "inventory reservation";
      case INVENTORY_RESERVED -> "payment authorization";
      case PAYMENT_AUTHORIZED -> "payment capture";
      case PAYMENT_CAPTURED -> "shipment";
      default -> s.name().toLowerCase(java.util.Locale.ROOT);
    };
  }

  private void dispatch() {
    while (running) {
      try {
        int free = Math.min(permits.availablePermits(), props.batchSize());
        List<Claimed> claims =
            free == 0
                ? List.of()
                : transitions.claimDue(clock.instant(), props.lease(), free, crash);
        // A claim that lands after stop() began is handed straight back by process().
        claims.forEach(this::submit);
        if (claims.size() < free || free == 0) {
          awaitSignal();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } catch (RuntimeException e) {
        // Usually the database is unreachable. Keep polling; orders wait in Postgres.
        log.error("saga dispatcher poll failed", e);
        try {
          awaitSignal();
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private void submit(Claimed c) {
    // Never blocks: the dispatcher is the only acquirer and claimed no more than were free.
    permits.acquireUninterruptibly();
    try {
      executor.execute(
          () -> {
            try {
              process(c);
            } catch (RuntimeException e) {
              log.error("order processing failed", e);
            } finally {
              permits.release();
              if (permits.availablePermits() == 1) {
                wakeUp();
              }
            }
          });
    } catch (RejectedExecutionException e) {
      // stop() gave up waiting for this poll and shut the executor down under it.
      permits.release();
      handBack(c.claim().order(), c.claim().leaseToken(), c.claim().recovered());
    }
  }

  private void awaitSignal() throws InterruptedException {
    long deadline = System.nanoTime() + Math.max(1, props.pollInterval().toNanos());
    synchronized (signal) {
      long left;
      while (!woken && running && (left = deadline - System.nanoTime()) > 0) {
        TimeUnit.NANOSECONDS.timedWait(signal, left);
      }
      woken = false;
    }
  }

  @Override
  public void start() {
    if (!props.enabled() || running) {
      return;
    }
    running = true;
    dispatcher = Thread.ofPlatform().daemon().name("saga-dispatcher").start(this::dispatch);
  }

  /**
   * Stops claiming, lets in-flight steps finish for up to {@link SagaProperties#shutdownGrace()},
   * and hands every order back so the next instance picks it up on its first poll rather than after
   * the lease runs out. Orders between steps are released; orders still mid-step at the deadline
   * are abandoned (fenced and expired), and their threads interrupted.
   */
  @Override
  public void stop() {
    long started = System.nanoTime();
    long deadline = started + props.shutdownGrace().toNanos();
    running = false;
    draining = true;
    wakeUp();
    int abandoned = 0;
    try {
      if (dispatcher != null) {
        dispatcher.join(Math.max(1, remainingMillis(deadline)));
        if (dispatcher.isAlive()) {
          // Stuck in a poll, most likely on an unreachable database: it claims nothing more.
          dispatcher.interrupt();
          dispatcher.join(1_000);
        }
      }
      executor.shutdown();
      if (!executor.awaitTermination(
          Math.max(0, remainingMillis(deadline)), TimeUnit.MILLISECONDS)) {
        for (Map.Entry<UUID, UUID> e : Map.copyOf(inFlight).entrySet()) {
          if (abandon(e.getKey(), e.getValue())) {
            abandoned++;
          }
        }
        executor.shutdownNow();
        if (!executor.awaitTermination(1, TimeUnit.SECONDS)) {
          log.warn("saga steps still running after their orders were handed back");
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    log.info(
        "saga worker stopped in {} ms; orders handed back mid-step: {}",
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
        abandoned);
  }

  /** Stops on its own thread, so the grace runs alongside the refund worker's, not before it. */
  @Override
  public void stop(Runnable callback) {
    Thread.ofPlatform()
        .name("saga-worker-stop")
        .start(
            () -> {
              try {
                stop();
              } finally {
                callback.run();
              }
            });
  }

  private boolean abandon(UUID orderId, UUID token) {
    try {
      if (repo.abandon(orderId, token)) {
        log.warn("order {} still mid-step at shutdown; handed back for the next worker", orderId);
        meters.counter("payflow.saga.handed_back", "how", "mid_step").increment();
        return true;
      }
    } catch (RuntimeException e) {
      // The lease expires on its own; this only costs the next worker the wait.
      log.error("could not hand back order {} at shutdown", orderId, e);
    }
    return false;
  }

  private static long remainingMillis(long deadlineNanos) {
    return TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  /** After the web server, so the in-process simulators are reachable before the first step. */
  @Override
  public int getPhase() {
    return Integer.MAX_VALUE;
  }
}
