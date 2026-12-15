package io.github.laiwf94.payflow.order;

import io.github.laiwf94.payflow.money.InvalidMoneyException;
import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.observability.Traces;
import io.github.laiwf94.payflow.order.OrderTransitions.Tender;
import io.github.laiwf94.payflow.saga.SagaWorker;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** The merchant-facing operations on orders. */
@Service
public class OrderService {

  private static final Logger log = LoggerFactory.getLogger(OrderService.class);
  private static final Set<String> COUNTRIES = Set.of(Locale.getISOCountries());

  /** The most tenders one order can be paid with. */
  public static final int MAX_TENDERS = 16;

  /** Another merchant's order is reported exactly like a missing one. */
  public static final class NotFound extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public NotFound() {
      super("order not found");
    }
  }

  /** The order exists but is in a state where the request can't apply. */
  public static final class WrongState extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;

    public WrongState(String code, String message) {
      super(message);
      this.code = code;
    }

    public String code() {
      return code;
    }
  }

  /** The merchant already has an order with this {@code merchant_reference}. */
  public static final class ReferenceInUse extends RuntimeException {
    private static final long serialVersionUID = 1L;

    ReferenceInUse(String message) {
      super(message);
    }
  }

  private final OrderRepository repo;
  private final OrderTransitions transitions;
  private final SagaWorker worker;
  private final Clock clock;

  public OrderService(
      OrderRepository repo, OrderTransitions transitions, SagaWorker worker, Clock clock) {
    this.repo = repo;
    this.transitions = transitions;
    this.worker = worker;
    this.clock = clock;
  }

  /**
   * Creates an order in {@code PENDING}. The saga starts once the transaction commits.
   *
   * <p>The order is paid with {@code paymentMethod} for the whole total, or with {@code tenders},
   * authorized in the order given: exactly one of the two is non-null. Tenders must all be in the
   * order's currency and add up to its total.
   *
   * @throws InvalidMoneyException when the total overflows the per-charge cap
   * @throws IllegalArgumentException when the country isn't an ISO 3166 code, when neither or both
   *     of {@code paymentMethod} and {@code tenders} are given, or when the tenders are not in the
   *     order's currency or don't add up to its total
   * @throws ReferenceInUse when {@code merchantReference} names another of the merchant's orders
   */
  // A refused request writes nothing, and the caller (the idempotency filter) still has to commit
  // the stored error response in the same transaction, so refusals must not mark it rollback-only.
  @Transactional(noRollbackFor = {IllegalArgumentException.class, ReferenceInUse.class})
  public Order create(
      String merchantId,
      String merchantReference,
      CaptureMode captureMode,
      List<LineItem> items,
      String currency,
      ShippingAddress address,
      String paymentMethod,
      List<Tender> tenders,
      String correlationId) {
    if ((paymentMethod == null) == (tenders == null)) {
      throw new IllegalArgumentException(
          "payment_method: give exactly one of payment_method and tenders");
    }
    if (!COUNTRIES.contains(address.country())) {
      throw new IllegalArgumentException("shipping_address.country: unknown country code");
    }
    Money total = null;
    for (LineItem i : items) {
      Money line = Money.of(i.unitAmount(), currency).times(i.quantity());
      total = total == null ? line : total.plus(line);
    }
    List<Tender> split =
        tenders == null ? List.of(new Tender(paymentMethod, total)) : checked(tenders, total);
    Order order =
        Order.create(
            UUID.randomUUID(),
            merchantId,
            merchantReference,
            captureMode,
            total,
            items,
            address,
            split.getFirst().method(),
            correlationId,
            Traces.current().map(TraceContext::header).orElse(null),
            clock.instant());
    if (!transitions.create(order, split)) {
      throw new ReferenceInUse(
          repo.findByReference(merchantId, merchantReference)
              .map(o -> "merchant_reference is already used by order " + o.id())
              .orElse("merchant_reference is already used by another order"));
    }
    wakeWorkerAfterCommit();
    log.info("order {} created for {} {}", order.id(), total.minorUnits(), currency);
    return order;
  }

  /**
   * {@code tenders} when they are all in {@code total}'s currency and add up to it. The messages
   * name the field the way the API spells it.
   */
  private static List<Tender> checked(List<Tender> tenders, Money total) {
    if (tenders.isEmpty() || tenders.size() > MAX_TENDERS) {
      throw new IllegalArgumentException(
          "tenders: an order has 1 to " + MAX_TENDERS + " tenders, not " + tenders.size());
    }
    long sum = 0;
    for (int i = 0; i < tenders.size(); i++) {
      Money amount = tenders.get(i).amount();
      if (!amount.currencyCode().equals(total.currencyCode())) {
        throw new IllegalArgumentException(
            "tenders[%d].currency: must be the order's currency %s, not %s"
                .formatted(i, total.currencyCode(), amount.currencyCode()));
      }
      sum += amount.minorUnits();
    }
    if (sum != total.minorUnits()) {
      throw new IllegalArgumentException(
          "tenders: amounts add up to %d, not the order's total of %d %s"
              .formatted(sum, total.minorUnits(), total.currencyCode()));
    }
    return List.copyOf(tenders);
  }

  /**
   * Up to {@code limit} of the merchant's orders that match {@code filter}, newest first, after
   * {@code after} (null for the first page). One extra row is read to learn whether more follow.
   */
  public OrderPage list(String merchantId, OrderFilter filter, OrderPosition after, int limit) {
    List<Order> rows = repo.list(merchantId, filter, after, limit + 1);
    return rows.size() > limit
        ? new OrderPage(rows.subList(0, limit), true)
        : new OrderPage(rows, false);
  }

  public Order get(String merchantId, UUID id) {
    return repo.findForMerchant(merchantId, id).orElseThrow(NotFound::new);
  }

  @Transactional(noRollbackFor = {NotFound.class, WrongState.class})
  public Order cancel(String merchantId, UUID id) {
    Optional<Order> o = transitions.requestCancel(merchantId, id, clock.instant());
    if (o.isPresent()) {
      wakeWorkerAfterCommit();
      return o.get();
    }
    Order current = get(merchantId, id);
    if (current.cancelRequested() && !current.state().isTerminal()) {
      return current;
    }
    throw new WrongState(
        "order_not_cancellable",
        "order is "
            + current.state().name().toLowerCase(Locale.ROOT)
            + "; only orders not yet"
            + " captured can be cancelled, use refund after completion");
  }

  /**
   * Asks for the capture of a manual-capture order that is waiting in {@code PAYMENT_AUTHORIZED}.
   * The saga takes the money at once. Asking again while the capture is still on its way answers
   * with the order as it is; anything else that can't be captured is {@link WrongState}.
   */
  @Transactional(noRollbackFor = {NotFound.class, WrongState.class})
  public Order capture(String merchantId, UUID id) {
    Instant now = clock.instant();
    Optional<Order> o = transitions.requestCapture(merchantId, id, now);
    if (o.isPresent()) {
      wakeWorkerAfterCommit();
      return o.get();
    }
    Order current = get(merchantId, id);
    if (current.captureRequested() && !current.state().isTerminal()) {
      return current;
    }
    throw new WrongState("order_not_capturable", notCapturable(current, now));
  }

  private static String notCapturable(Order o, Instant now) {
    if (o.captureMode() != CaptureMode.MANUAL) {
      return "order captures automatically; only orders created with capture_mode manual are"
          + " captured on request";
    }
    if (o.captureRequested()) {
      return "order is "
          + o.state().name().toLowerCase(Locale.ROOT)
          + "; its capture was requested";
    }
    if (o.state() != OrderState.PAYMENT_AUTHORIZED) {
      return "order is "
          + o.state().name().toLowerCase(Locale.ROOT)
          + "; only payment_authorized orders can be captured";
    }
    if (o.cancelRequested()) {
      return "order is being cancelled";
    }
    if (o.authorizationExpiresAt() != null && !now.isBefore(o.authorizationExpiresAt())) {
      return "the authorization expired at " + o.authorizationExpiresAt();
    }
    return "order can't be captured now";
  }

  private void wakeWorkerAfterCommit() {
    TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
          @Override
          public void afterCommit() {
            worker.wakeUp();
          }
        });
  }
}
