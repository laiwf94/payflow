package io.github.laiwf94.payflow.api;

import io.github.laiwf94.payflow.order.LineItem;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.ShippingAddress;
import io.github.laiwf94.payflow.payment.Payment;
import io.github.laiwf94.payflow.refund.RefundSummary;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * An order as the API returns it. Saga bookkeeping (leases, attempts) stays internal. {@code
 * cancelReason} says why a cancel was requested ({@code requested}, {@code reservation_expired} or
 * {@code payment_expired}). {@code captureMode} is {@code automatic} or {@code manual}, and {@code
 * captureRequested} says a manual order's capture was asked for. {@code refunds} holds the order's
 * newest refunds and what its pending ones are returning. {@code tenders} are the order's {@link
 * Payment} rows by position; {@code paymentMethod} is the first tender's method, and {@code
 * payment} sums the money across tenders, so both read as before for an order paid one way. {@code
 * redactedAt} is set once the order's personal data was redacted, and its {@code shippingAddress}
 * then has only its country.
 */
public record OrderResponse(
    UUID id,
    String merchantReference,
    String state,
    long amount,
    String currency,
    List<LineItem> items,
    ShippingAddress shippingAddress,
    String paymentMethod,
    String captureMode,
    boolean captureRequested,
    boolean cancelRequested,
    String cancelReason,
    PaymentSummary payment,
    List<TenderView> tenders,
    Shipment shipment,
    Failure failure,
    Refunds refunds,
    Instant redactedAt,
    Instant createdAt,
    Instant updatedAt) {

  /**
   * The payment once authorized. {@code authorizationExpiresAt} is when the hold on the card lapses
   * (absent on orders authorized before it was recorded); {@code reauthorizedAt} is when the
   * authorization was extended, on a manual-capture order that waited long enough for that.
   */
  public record PaymentSummary(
      String id,
      long capturedAmount,
      long refundedAmount,
      Instant authorizationExpiresAt,
      Instant reauthorizedAt) {}

  /**
   * One tender: how much of the order it pays, with which method, through which provider (and the
   * routing rule that chose it), and where its money is. {@code paymentId} is the provider's id
   * once the tender is authorized; {@code authorizationExpiresAt} and {@code reauthorizedAt} are
   * the tender's own hold.
   */
  public record TenderView(
      int position,
      String paymentMethod,
      long amount,
      String provider,
      String routingRule,
      String state,
      String paymentId,
      long capturedAmount,
      long refundedAmount,
      Instant authorizationExpiresAt,
      Instant reauthorizedAt) {

    static TenderView of(Payment p) {
      return new TenderView(
          p.position(),
          p.method(),
          p.amount().minorUnits(),
          p.provider(),
          p.routingRule(),
          p.state().code(),
          p.providerPaymentId(),
          p.capturedMinor(),
          p.refundedMinor(),
          p.authorizationExpiresAt(),
          p.reauthorizedAt());
    }
  }

  public record Shipment(String id, String trackingNumber) {}

  public record Failure(String code, String message) {}

  /**
   * The newest refunds, newest first; {@code hasMore} when the order has older ones, which {@code
   * GET /v1/orders/{id}/refunds} lists. {@code pendingAmount} is what refunds still {@code PENDING}
   * are returning, on top of the payment's {@code refundedAmount}.
   */
  public record Refunds(List<RefundResponse> data, boolean hasMore, long pendingAmount) {}

  /**
   * The order's payment once its first tender is authorized: that tender's provider id, the money
   * captured and refunded across all tenders, the earliest hold and the latest extension. For one
   * tender these are that tender's own values.
   */
  private static PaymentSummary summary(List<Payment> payments) {
    Payment first = payments.getFirst();
    if (first.providerPaymentId() == null) {
      return null;
    }
    long captured = 0;
    long refunded = 0;
    Instant expires = null;
    Instant reauthorized = null;
    for (Payment p : payments) {
      captured += p.capturedMinor();
      refunded += p.refundedMinor();
      Instant e = p.authorizationExpiresAt();
      if (e != null && (expires == null || e.isBefore(expires))) {
        expires = e;
      }
      Instant r = p.reauthorizedAt();
      if (r != null && (reauthorized == null || r.isAfter(reauthorized))) {
        reauthorized = r;
      }
    }
    return new PaymentSummary(first.providerPaymentId(), captured, refunded, expires, reauthorized);
  }

  /**
   * An order that has no refunds: a new one, or one not yet completed.
   *
   * @param payments the order's tenders by position, as {@code PaymentRepository} reads them
   */
  public static OrderResponse of(Order o, List<Payment> payments) {
    return of(o, payments, RefundSummary.NONE);
  }

  /**
   * The order with its tenders and refunds.
   *
   * @throws IllegalStateException when {@code payments} is empty or belongs to another order
   */
  public static OrderResponse of(Order o, List<Payment> payments, RefundSummary refunds) {
    if (payments.isEmpty()) {
      throw new IllegalStateException("order " + o.id() + " has no payment row");
    }
    for (Payment p : payments) {
      if (!p.orderId().equals(o.id())) {
        throw new IllegalStateException(
            "payment " + p.id() + " belongs to order " + p.orderId() + ", not " + o.id());
      }
    }
    Payment tender = payments.getFirst();
    return new OrderResponse(
        o.id(),
        o.merchantReference(),
        o.state().name(),
        o.amount().minorUnits(),
        o.amount().currencyCode(),
        o.items(),
        o.shippingAddress(),
        tender.method(),
        o.captureMode().code(),
        o.captureRequested(),
        o.cancelRequested(),
        o.cancelReason() == null ? null : o.cancelReason().code(),
        summary(payments),
        payments.stream().map(TenderView::of).toList(),
        o.shipmentId() == null ? null : new Shipment(o.shipmentId(), o.trackingNumber()),
        o.failureCode() == null ? null : new Failure(o.failureCode(), o.failureMessage()),
        new Refunds(
            refunds.recent().stream()
                .map(r -> RefundResponse.of(r, o.amount().currencyCode()))
                .toList(),
            refunds.hasMore(),
            refunds.pendingMinor()),
        o.redactedAt(),
        o.createdAt(),
        o.updatedAt());
  }
}
