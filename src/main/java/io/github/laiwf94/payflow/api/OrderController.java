package io.github.laiwf94.payflow.api;

import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.order.CaptureMode;
import io.github.laiwf94.payflow.order.LineItem;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderPosition;
import io.github.laiwf94.payflow.order.OrderRedactions;
import io.github.laiwf94.payflow.order.OrderService;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.ShippingAddress;
import io.github.laiwf94.payflow.refund.OrderRefunds;
import io.github.laiwf94.payflow.refund.Refund;
import io.github.laiwf94.payflow.refund.RefundLine;
import io.github.laiwf94.payflow.refund.RefundService;
import io.github.laiwf94.payflow.security.ApiKeyFilter;
import io.github.laiwf94.payflow.timeline.TimelineEntry;
import io.github.laiwf94.payflow.timeline.TimelineProjection;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** The merchant API for orders. Every route is scoped to the authenticated merchant. */
@RestController
@RequestMapping(path = "/v1/orders", produces = MediaType.APPLICATION_JSON_VALUE)
class OrderController {

  private final OrderService orders;
  private final OrderRedactions redactions;
  private final OrderViews views;
  private final RefundService refunds;
  private final TimelineProjection timeline;
  private final ListCursors cursors;

  OrderController(
      OrderService orders,
      OrderRedactions redactions,
      OrderViews views,
      RefundService refunds,
      TimelineProjection timeline,
      ListCursors cursors) {
    this.orders = orders;
    this.redactions = redactions;
    this.views = views;
    this.refunds = refunds;
    this.timeline = timeline;
    this.cursors = cursors;
  }

  /**
   * The merchant's orders, newest first, a page at a time. {@code next_cursor} continues the same
   * listing; it is signed over the merchant and the filters, so it can't be used with others.
   */
  @GetMapping
  OrderList list(HttpServletRequest http) {
    String merchant = merchant(http);
    OrderListRequest req = OrderListRequest.parse(http.getParameterMap());
    OrderPosition after =
        req.cursor() == null ? null : cursors.decode(merchant, req.filter(), req.cursor());
    OrderViews.Page page = views.list(merchant, req.filter(), after, req.limit());
    OrderPosition next = page.next();
    return new OrderList(
        page.orders(),
        page.hasMore(),
        next == null ? null : cursors.encode(merchant, req.filter(), next));
  }

  /** A page of orders. {@code next_cursor} is present exactly when {@code has_more} is true. */
  record OrderList(List<OrderResponse> data, boolean hasMore, String nextCursor) {}

  @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<OrderResponse> create(
      @Valid @RequestBody CreateOrderRequest req, HttpServletRequest http) {
    CreateOrderRequest.Address a = req.shippingAddress();
    Order o =
        orders.create(
            merchant(http),
            req.merchantReference(),
            req.captureMode() == null
                ? CaptureMode.AUTOMATIC
                : CaptureMode.fromCode(req.captureMode()),
            req.items().stream()
                .map(i -> new LineItem(i.sku(), i.quantity(), i.unitAmount()))
                .toList(),
            req.currency(),
            new ShippingAddress(
                a.name(), a.line1(), a.line2(), a.city(), a.postalCode(), a.country()),
            req.paymentMethod(),
            req.tenders() == null
                ? null
                : req.tenders().stream()
                    .map(
                        t ->
                            new OrderTransitions.Tender(
                                t.paymentMethod(),
                                Money.of(
                                    t.amount(),
                                    t.currency() == null ? req.currency() : t.currency())))
                    .toList(),
            RequestIds.of(http));
    return ResponseEntity.created(URI.create("/v1/orders/" + o.id())).body(views.of(o));
  }

  @GetMapping("/{id}")
  OrderResponse get(@PathVariable String id, HttpServletRequest http) {
    return views.get(merchant(http), parse(id));
  }

  /** Only an order not yet captured can be cancelled, so it has no refunds to show. */
  @PostMapping("/{id}/cancel")
  ResponseEntity<OrderResponse> cancel(@PathVariable String id, HttpServletRequest http) {
    return ResponseEntity.accepted().body(views.of(orders.cancel(merchant(http), parse(id))));
  }

  /**
   * Takes the money of a manual-capture order waiting in {@code PAYMENT_AUTHORIZED}. The capture
   * runs in the background; the order shows {@code PAYMENT_CAPTURED} and then {@code COMPLETED}.
   */
  @PostMapping("/{id}/capture")
  ResponseEntity<OrderResponse> capture(@PathVariable String id, HttpServletRequest http) {
    return ResponseEntity.accepted().body(views.of(orders.capture(merchant(http), parse(id))));
  }

  /**
   * Refunds whatever is left of a completed order's capture. The refund runs in the background; the
   * order shows {@code REFUNDED} once the provider has returned the money.
   */
  @PostMapping("/{id}/refund")
  ResponseEntity<OrderResponse> refund(@PathVariable String id, HttpServletRequest http) {
    OrderRefunds r = refunds.refundRemaining(merchant(http), parse(id));
    return ResponseEntity.accepted().body(views.of(r.order(), r.refunds()));
  }

  /**
   * Erases the customer's personal data from an order that has ended: its shipping address keeps
   * only its country, everywhere payflow keeps it. Done at once; asking again answers the same.
   */
  @PostMapping("/{id}/redact")
  OrderResponse redact(@PathVariable String id, HttpServletRequest http) {
    String merchant = merchant(http);
    UUID orderId = parse(id);
    redactions.redact(merchant, orderId);
    return views.get(merchant, orderId);
  }

  /**
   * Starts one refund of an amount or of some of the order's goods. It runs in the background: the
   * answer is the refund, {@code PENDING}, and the order changes once the provider has returned the
   * money.
   */
  @PostMapping(path = "/{id}/refunds", consumes = MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<RefundResponse> createRefund(
      @PathVariable String id,
      @Valid @RequestBody CreateRefundRequest req,
      HttpServletRequest http) {
    UUID orderId = parse(id);
    String merchant = merchant(http);
    if ((req.amount() == null) == (req.lines() == null)) {
      throw new IllegalArgumentException("give either amount or lines, not both");
    }
    Refund r =
        req.amount() != null
            ? refunds.create(merchant, orderId, req.amount(), List.of())
            : refunds.refundLines(
                merchant,
                orderId,
                req.lines().stream().map(l -> new RefundLine(l.sku(), l.quantity())).toList());
    // The currency never changes, so reading it after the refund can't disagree with it.
    String currency = orders.get(merchant, orderId).amount().currencyCode();
    return ResponseEntity.accepted().body(RefundResponse.of(r, currency));
  }

  /** The order's refunds, oldest first, in every state. */
  @GetMapping("/{id}/refunds")
  Map<String, List<RefundResponse>> refunds(@PathVariable String id, HttpServletRequest http) {
    UUID orderId = parse(id);
    String merchant = merchant(http);
    String currency = orders.get(merchant, orderId).amount().currencyCode();
    return Map.of(
        "data",
        refunds.list(merchant, orderId).stream().map(r -> RefundResponse.of(r, currency)).toList());
  }

  /**
   * The order's event history as the consumer has recorded it so far. It trails the order itself by
   * however long the outbox relay and the consumer take.
   */
  @GetMapping("/{id}/events")
  Map<String, List<TimelineEntry>> events(@PathVariable String id, HttpServletRequest http) {
    UUID orderId = parse(id);
    String merchant = merchant(http);
    orders.get(merchant, orderId);
    return Map.of("data", timeline.forOrder(merchant, orderId));
  }

  private static String merchant(HttpServletRequest http) {
    return (String) http.getAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE);
  }

  /** A malformed id can't name an order, so it is simply not found. */
  private static UUID parse(String id) {
    try {
      if (id.length() == 36) {
        return UUID.fromString(id);
      }
    } catch (IllegalArgumentException e) {
      // fall through
    }
    throw new OrderNotFound();
  }

  static final class OrderNotFound extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }
}
