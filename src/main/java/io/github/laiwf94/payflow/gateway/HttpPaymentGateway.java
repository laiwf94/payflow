package io.github.laiwf94.payflow.gateway;

import io.github.laiwf94.payflow.money.Money;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpMethod;
import tools.jackson.databind.JsonNode;

/** {@link PaymentGateway} and {@link SettlementReports} over the provider's HTTP API. */
final class HttpPaymentGateway implements PaymentGateway, SettlementReports {

  private final HttpDependency http;

  HttpPaymentGateway(HttpDependency http) {
    this.http = http;
  }

  @Override
  public CallResult<PaymentInfo> authorize(
      String idempotencyKey, String reference, Money amount, String paymentMethod) {
    return http.call(
        HttpMethod.POST,
        Map.of(
            "reference",
            reference,
            "amount",
            amount.minorUnits(),
            "currency",
            amount.currencyCode(),
            "payment_method",
            paymentMethod),
        Map.of("Idempotency-Key", idempotencyKey),
        u -> u.pathSegment("authorizations"),
        (status, body) -> {
          if (status == 402) {
            JsonNode err = body.path("error");
            return new CallResult.Rejected<>(
                err.path("decline_code").asString("card_declined"),
                err.path("message").asString(""));
          }
          return payment(status, body);
        });
  }

  @Override
  public CallResult<PaymentInfo> capture(String idempotencyKey, String paymentId, long amount) {
    return http.call(
        HttpMethod.POST,
        Map.of("amount", amount),
        Map.of("Idempotency-Key", idempotencyKey),
        u -> u.pathSegment(paymentId, "capture"),
        this::payment);
  }

  @Override
  public CallResult<PaymentInfo> reauthorize(String idempotencyKey, String paymentId) {
    return http.call(
        HttpMethod.POST,
        null,
        Map.of("Idempotency-Key", idempotencyKey),
        u -> u.pathSegment(paymentId, "reauthorize"),
        this::payment);
  }

  @Override
  public CallResult<PaymentInfo> voidAuthorization(String idempotencyKey, String paymentId) {
    return http.call(
        HttpMethod.POST,
        null,
        Map.of("Idempotency-Key", idempotencyKey),
        u -> u.pathSegment(paymentId, "void"),
        this::payment);
  }

  @Override
  public CallResult<RefundInfo> refund(
      String idempotencyKey, String paymentId, long amount, String reference) {
    return http.call(
        HttpMethod.POST,
        Map.of("amount", amount, "reference", reference),
        Map.of("Idempotency-Key", idempotencyKey),
        u -> u.pathSegment(paymentId, "refunds"),
        (status, body) ->
            status >= 300
                ? HttpDependency.rejected(body, "refund_error")
                : new CallResult.Success<>(http.read(body, RefundInfo.class)));
  }

  @Override
  public CallResult<List<RefundInfo>> findRefunds(String paymentId) {
    return http.call(
        HttpMethod.GET,
        null,
        Map.of(),
        u -> u.pathSegment(paymentId, "refunds"),
        (status, body) -> {
          if (status >= 300) {
            return HttpDependency.rejected(body, "lookup_failed");
          }
          List<RefundInfo> out = new ArrayList<>();
          for (JsonNode n : body.path("data")) {
            out.add(http.read(n, RefundInfo.class));
          }
          return new CallResult.Success<>(List.copyOf(out));
        });
  }

  @Override
  public CallResult<List<PaymentInfo>> findByReference(String reference) {
    return http.call(
        HttpMethod.GET,
        null,
        Map.of(),
        u -> u.queryParam("reference", reference),
        (status, body) -> {
          if (status >= 300) {
            return HttpDependency.rejected(body, "lookup_failed");
          }
          List<PaymentInfo> out = new ArrayList<>();
          for (JsonNode n : body.path("data")) {
            out.add(http.read(n, PaymentInfo.class));
          }
          return new CallResult.Success<>(List.copyOf(out));
        });
  }

  @Override
  public CallResult<SettlementPage> settlements(
      Instant from, Instant to, String cursor, int limit) {
    return http.call(
        HttpMethod.GET,
        null,
        Map.of(),
        u -> {
          u.pathSegment("settlements")
              .queryParam("from", from.toString())
              .queryParam("to", to.toString())
              .queryParam("limit", limit);
          return cursor == null ? u : u.queryParam("starting_after", cursor);
        },
        (status, body) -> {
          if (status >= 300) {
            return HttpDependency.rejected(body, "settlements_failed");
          }
          List<SettlementLine> lines = new ArrayList<>();
          try {
            for (JsonNode n : body.path("data")) {
              String type = n.path("type").asString("");
              SettlementLine.Kind kind =
                  switch (type) {
                    case "CAPTURE" -> SettlementLine.Kind.CAPTURE;
                    case "REFUND" -> SettlementLine.Kind.REFUND;
                    default -> throw new IllegalArgumentException("settlement type " + type);
                  };
              lines.add(
                  new SettlementLine(
                      n.path("id").asString(null),
                      kind,
                      n.path("payment_id").asString(null),
                      text(n, "refund_id"),
                      n.path("reference").asString(null),
                      text(n, "refund_reference"),
                      n.path("amount").asLong(0),
                      n.path("currency").asString(null),
                      Instant.parse(n.path("settled_at").asString(""))));
            }
          } catch (IllegalArgumentException | DateTimeParseException e) {
            // A line we can't read is a report we can't trust; reading it again may help, and
            // skipping it would hide money.
            return new CallResult.Unknown<>("payment returned an unreadable settlement line");
          }
          String next = body.path("has_more").asBoolean(false) ? text(body, "next_cursor") : null;
          if (body.path("has_more").asBoolean(false) && next == null) {
            return new CallResult.Unknown<>("payment returned has_more without a cursor");
          }
          return new CallResult.Success<>(new SettlementPage(lines, next));
        });
  }

  /** A text field, or null when it is absent or JSON null. */
  private static String text(JsonNode n, String field) {
    JsonNode v = n.path(field);
    return v.isString() ? v.asString() : null;
  }

  private CallResult<PaymentInfo> payment(int status, JsonNode body) {
    if (status >= 300) {
      return HttpDependency.rejected(body, "payment_error");
    }
    return new CallResult.Success<>(http.read(body, PaymentInfo.class));
  }
}
