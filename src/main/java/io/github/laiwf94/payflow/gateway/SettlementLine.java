package io.github.laiwf94.payflow.gateway;

import java.time.Instant;

/**
 * One line of a provider's settlement report: money a capture took or a refund gave back, as the
 * provider booked it.
 *
 * @param lineId the provider's id for the line
 * @param kind which way the money moved
 * @param paymentId the provider's id for the payment
 * @param refundId the provider's id for the refund; null on a capture line
 * @param paymentReference the reference the payment was authorized with
 * @param refundReference the caller's reference for the refund; null on a capture line
 * @param amount minor units, always positive
 * @param currency ISO 4217 code
 * @param settledAt when the provider booked the line
 */
public record SettlementLine(
    String lineId,
    Kind kind,
    String paymentId,
    String refundId,
    String paymentReference,
    String refundReference,
    long amount,
    String currency,
    Instant settledAt) {

  /** A capture takes money in; a refund gives it back. */
  public enum Kind {
    CAPTURE,
    REFUND
  }

  public SettlementLine {
    if (lineId == null || lineId.isBlank() || paymentId == null || paymentId.isBlank()) {
      throw new IllegalArgumentException("a settlement line names itself and its payment");
    }
    if (kind == Kind.REFUND && (refundId == null || refundId.isBlank())) {
      throw new IllegalArgumentException("a refund line names its refund");
    }
    if (paymentReference == null || currency == null || settledAt == null || amount <= 0) {
      throw new IllegalArgumentException(
          "a settlement line has a reference, a positive amount, a currency and a time");
    }
  }
}
