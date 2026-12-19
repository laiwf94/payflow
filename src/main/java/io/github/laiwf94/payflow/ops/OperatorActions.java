package io.github.laiwf94.payflow.ops;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.observability.Traces;
import io.github.laiwf94.payflow.order.Claim;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.StateChange;
import io.github.laiwf94.payflow.order.StuckOrder;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * What an operator can do to a stuck order, each fenced the way the saga's own writes are.
 *
 * <p>Every action names the order's {@code version} as the operator last saw it, and is refused
 * when the order has moved on since: an operator never acts on a stale picture. Every action is
 * also refused while a worker holds a live lease, because that worker's step may be talking to a
 * provider right now; once the lease is released or runs out the action goes through, and a worker
 * whose lease ran out can no longer write over it.
 *
 * <ul>
 *   <li><b>Retry now</b> makes a live order due immediately with a fresh attempt count and step
 *       clock ({@link OrderRepository#retryNow}). It changes nothing else, so it is always safe:
 *       the saga runs the same step it would have run anyway, only sooner.
 *   <li><b>Resolve</b> gives up on a forward step and sends the order down its compensation path,
 *       exactly as a step that ran out of attempts would be ({@code state.compensation()}), with
 *       failure code {@code operator_resolved}. Compensations look before they act, so a step that
 *       half happened is undone correctly. Orders already compensating can't be resolved: skipping
 *       a compensation could keep a customer's money or stock, so the fix there is to repair the
 *       dependency and retry.
 * </ul>
 *
 * <p>Every action that goes through is recorded by {@link OperatorActionLog} in its own
 * transaction: an {@code operator_actions} row with who, why and what changed, and an {@value
 * OperatorActionLog#ACTION_TAKEN} event. The action is a span in the order's trace, and its log
 * line, row and event carry it.
 */
@Service
public class OperatorActions {

  private static final Logger log = LoggerFactory.getLogger(OperatorActions.class);

  /** The failure code an order resolved by an operator carries, on the order and its events. */
  public static final String RESOLVED_CODE = "operator_resolved";

  /** What the merchant reads as the failure message; the operator's reason stays internal. */
  static final String RESOLVED_MESSAGE = "stopped by an operator and compensated";

  /** The {@code action} of a retry, as {@link OperatorActionLog} records it. */
  public static final String RETRY = "retry";

  /** The {@code action} of a resolve, as {@link OperatorActionLog} records it. */
  public static final String RESOLVE = "resolve";

  /** Forward states, the only ones an operator can resolve. */
  static final Set<OrderState> RESOLVABLE =
      EnumSet.of(
          OrderState.PENDING,
          OrderState.INVENTORY_RESERVED,
          OrderState.PAYMENT_AUTHORIZED,
          OrderState.PAYMENT_CAPTURED);

  /** How long an operator's lease lasts; it is released in the same transaction that takes it. */
  private static final Duration OPERATOR_LEASE = Duration.ofSeconds(30);

  private final OrderRepository repo;
  private final OrderTransitions transitions;
  private final OperatorActionLog audit;
  private final Clock clock;

  public OperatorActions(
      OrderRepository repo, OrderTransitions transitions, OperatorActionLog audit, Clock clock) {
    this.repo = repo;
    this.transitions = transitions;
    this.audit = audit;
    this.clock = clock;
  }

  /** Who asked for an action and why: the operator's name, their reason and the request's id. */
  public record Request(String operator, String reason, String requestId) {}

  /** What an operator's action came to: the order as it now is, or why nothing was written. */
  public sealed interface Outcome {
    /**
     * The action was written; {@code order} is the row as it committed and {@code entry} its audit
     * record.
     */
    record Done(Order order, OperatorActionLog.Entry entry) implements Outcome {}

    /** Nothing was written, for the reason {@code error} names. */
    record Refused(OpsError error, String message) implements Outcome {}
  }

  /**
   * Stuck orders, as {@link OrderRepository#findStuck} finds them, with the time they were read.
   */
  public record Stuck(Instant asOf, List<StuckOrder> orders) {}

  /**
   * Live orders whose step has run for at least {@code olderThan} with at least {@code minAttempts}
   * tries, in any of {@code states} (all when empty), longest-running first.
   */
  @Transactional(readOnly = true)
  public Stuck stuck(Duration olderThan, int minAttempts, Set<OrderState> states, int limit) {
    Instant now = clock.instant();
    return new Stuck(now, repo.findStuck(now.minus(olderThan), minAttempts, states, limit));
  }

  /** Makes the order due now with a fresh attempt budget; see the class comment. */
  @Transactional
  public Outcome retryNow(UUID id, long expectedVersion, Request request) {
    Instant now = clock.instant();
    Optional<Order> after = repo.retryNow(id, expectedVersion, now);
    if (after.isEmpty()) {
      return refusal(id, expectedVersion, now, false);
    }
    Order o = after.get();
    Traces.Scope span = Traces.openChildOf(o.traceparent());
    try {
      OperatorActionLog.Entry entry =
          audit.record(RETRY, request, expectedVersion, o.state(), o, spanHeader(), now);
      log.info(
          "operator {} retried order {} in {} now: {}",
          request.operator(),
          o.id(),
          o.state(),
          oneLine(request.reason()));
      return new Outcome.Done(o, entry);
    } finally {
      span.close();
    }
  }

  /** Compensates the order's forward step; see the class comment. */
  @Transactional
  public Outcome resolve(UUID id, long expectedVersion, Request request) {
    Instant now = clock.instant();
    Optional<Claim> claim =
        repo.claimForOperator(id, expectedVersion, RESOLVABLE, now, OPERATOR_LEASE);
    if (claim.isEmpty()) {
      return refusal(id, expectedVersion, now, true);
    }
    Order before = claim.get().order();
    OrderState next = before.state().compensation();
    StateChange change =
        StateChange.to(next)
            .attempt(0)
            .stepStartedAt(now)
            .nextAttemptAt(now)
            .failure(RESOLVED_CODE, RESOLVED_MESSAGE)
            .build();
    // The lease was taken in this transaction, so the fenced write can't miss it.
    Order after =
        transitions
            .apply(before, claim.get().leaseToken(), change, now)
            .orElseThrow(() -> new IllegalStateException("lost an operator lease mid-transaction"));
    Traces.Scope span = Traces.openChildOf(after.traceparent());
    try {
      OperatorActionLog.Entry entry =
          audit.record(RESOLVE, request, expectedVersion, before.state(), after, spanHeader(), now);
      log.info(
          "operator {} resolved order {}: {} -> {}: {}",
          request.operator(),
          after.id(),
          before.state(),
          next,
          oneLine(request.reason()));
      return new Outcome.Done(after, entry);
    } finally {
      span.close();
    }
  }

  /** The span the action runs in, opened by the caller. */
  private static String spanHeader() {
    return Traces.current().map(TraceContext::header).orElseThrow();
  }

  /** Why a fenced write found nothing to change, from the row as it is now. */
  private Outcome refusal(UUID id, long expectedVersion, Instant now, boolean resolving) {
    Optional<StuckOrder> found = repo.findWithLease(id);
    if (found.isEmpty()) {
      return new Outcome.Refused(OpsError.ORDER_NOT_FOUND, "no order " + id);
    }
    Order o = found.get().order();
    if (o.version() != expectedVersion) {
      return new Outcome.Refused(
          OpsError.VERSION_CONFLICT,
          "the order is at version "
              + o.version()
              + ", not "
              + expectedVersion
              + "; read it again");
    }
    if (o.state().isTerminal()) {
      return new Outcome.Refused(
          resolving ? OpsError.NOT_RESOLVABLE : OpsError.NOT_RETRYABLE,
          "the order is " + o.state() + " and has nothing left to do");
    }
    if (resolving && !RESOLVABLE.contains(o.state())) {
      return new Outcome.Refused(
          OpsError.NOT_RESOLVABLE,
          "the order is already compensating in "
              + o.state()
              + "; fix what it is waiting on and retry it instead");
    }
    if (found.get().leasedAt(now)) {
      return new Outcome.Refused(
          OpsError.ORDER_LEASED,
          "a worker holds the order until " + found.get().leaseUntil() + "; try again after");
    }
    // Every condition holds now, so the order changed between the write and this read.
    return new Outcome.Refused(
        OpsError.VERSION_CONFLICT, "the order changed while the action ran; read it again");
  }

  /** A reason on one line, so a log line can't be forged with a newline in it. */
  static String oneLine(String reason) {
    return reason.replaceAll("\\p{Cntrl}", " ");
  }
}
