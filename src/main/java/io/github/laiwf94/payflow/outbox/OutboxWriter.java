package io.github.laiwf94.payflow.outbox;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.observability.Traces;
import io.github.laiwf94.payflow.order.CaptureMode;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderState;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Writes order events into the outbox. It refuses to run outside a transaction: an event written on
 * its own could describe a change that then rolls back, or a change could commit without it.
 */
@Component
public class OutboxWriter {

  /**
   * The prefix of operator events. They are about what an operator did, not about an order's
   * contract with its merchant: the relay sends them to a topic of their own and webhooks never
   * carry them.
   */
  public static final String OPS_PREFIX = "ops.";

  /**
   * The schema version every event carries as {@code event_version}. Each type's schema is {@code
   * static/events/v<version>/<type>.json}, published at {@code /events/v<version>/<type>.json}. A
   * version only ever gains fields; a change a consumer could not ignore needs a new version of
   * that type, written beside the old one, and CI ({@code scripts/event_contract.py}) refuses any
   * other change to a published version.
   */
  public static final int EVENT_VERSION = 1;

  private final JdbcClient jdbc;
  private final ObjectMapper json;
  private final OutboxSignal signal;

  public OutboxWriter(JdbcClient jdbc, ObjectMapper json, OutboxSignal signal) {
    this.jdbc = jdbc;
    this.json = json;
    this.signal = signal;
  }

  /**
   * What a refund event says about its refund, as it is after the change. {@code lines} is empty
   * for a refund of an amount; {@code failureCode} is set only for a refused one, and {@code
   * returned} (published as {@code refunded}) only for one that partly failed.
   */
  public record RefundDetails(
      UUID id, long amount, List<?> lines, String state, String failureCode, Long returned) {
    public RefundDetails {
      lines = lines == null ? List.of() : List.copyOf(lines);
    }
  }

  /**
   * Records that {@code order} (as it is after the change) went through {@code type}. The order's
   * version becomes the event's sequence number within the order.
   */
  @Transactional(propagation = Propagation.MANDATORY)
  public UUID write(String type, Order order, OrderState previous, Instant now) {
    return write(type, order, previous, null, now);
  }

  /**
   * Records an event about one of {@code order}'s refunds. It goes into the order's stream, under
   * the order's version, so a consumer sees refunds and the order changes they cause in the order
   * they happened.
   */
  @Transactional(propagation = Propagation.MANDATORY)
  public UUID writeRefund(String type, Order order, RefundDetails refund, Instant now) {
    return write(type, order, null, refund, now);
  }

  /** Whether {@code eventType} is an operator event; see {@link #OPS_PREFIX}. */
  public static boolean isOps(String eventType) {
    return eventType.startsWith(OPS_PREFIX);
  }

  /**
   * Records an operator event about {@code order}. It is a stream of its own, keyed by {@code
   * aggregateId} (the action's id) at sequence 1, so it never takes a place in the order's own
   * sequence. {@code fields} follow {@code event_id} and {@code event_type} in the payload, and
   * {@code occurred_at} follows them. Carries the order's correlation id and {@code traceparent},
   * the span the event belongs to.
   */
  @Transactional(propagation = Propagation.MANDATORY)
  public UUID writeOps(
      String type,
      UUID aggregateId,
      Order order,
      Map<String, Object> fields,
      String traceparent,
      Instant now) {
    if (!isOps(type)) {
      throw new IllegalArgumentException(type + " is not an operator event");
    }
    UUID eventId = UUID.randomUUID();
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event_id", eventId);
    payload.put("event_type", type);
    payload.put("event_version", EVENT_VERSION);
    payload.putAll(fields);
    payload.put("occurred_at", timestamp(now));
    insert(eventId, aggregateId, 1, type, payload, order.correlationId(), traceparent, now);
    return eventId;
  }

  private UUID write(
      String type, Order order, OrderState previous, RefundDetails refund, Instant now) {
    UUID eventId = UUID.randomUUID();
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event_id", eventId);
    payload.put("event_type", type);
    payload.put("event_version", EVENT_VERSION);
    payload.put("order_id", order.id());
    payload.put("merchant_id", order.merchantId());
    if (order.merchantReference() != null) {
      payload.put("merchant_reference", order.merchantReference());
    }
    payload.put("seq", order.version());
    payload.put("state", order.state());
    if (previous != null) {
      payload.put("previous_state", previous);
    }
    if (order.captureMode() == CaptureMode.MANUAL) {
      payload.put("capture_mode", order.captureMode().code());
    }
    payload.put("amount", order.amount().minorUnits());
    payload.put("currency", order.amount().currencyCode());
    if (order.failureCode() != null) {
      payload.put("failure_code", order.failureCode());
    }
    if (order.cancelReason() != null) {
      payload.put("cancel_reason", order.cancelReason().code());
    }
    if (order.reauthorizedAt() != null && order.state() == OrderState.PAYMENT_AUTHORIZED) {
      payload.put("authorization_expires_at", timestamp(order.authorizationExpiresAt()));
    }
    if (refund != null) {
      Map<String, Object> r = new LinkedHashMap<>();
      r.put("id", refund.id());
      r.put("amount", refund.amount());
      if (!refund.lines().isEmpty()) {
        r.put("lines", refund.lines());
      }
      r.put("state", refund.state());
      if (refund.returned() != null) {
        r.put("refunded", refund.returned());
      }
      if (refund.failureCode() != null) {
        r.put("failure_code", refund.failureCode());
      }
      payload.put("refund", r);
    }
    payload.put("occurred_at", timestamp(now));
    insert(
        eventId,
        order.id(),
        order.version(),
        type,
        payload,
        order.correlationId(),
        traceparent(order),
        now);
    return eventId;
  }

  private void insert(
      UUID eventId,
      UUID aggregateId,
      long seq,
      String type,
      Map<String, Object> payload,
      String correlationId,
      String traceparent,
      Instant now) {
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, traceparent, created_at)
            VALUES (:eventId, :aggregateId, :seq, :type, CAST(:payload AS jsonb), :correlationId,
                :traceparent, :now)
            """)
        .param("eventId", eventId)
        .param("aggregateId", aggregateId)
        .param("seq", seq)
        .param("type", type)
        .param("payload", write(payload))
        .param("correlationId", correlationId)
        .param("traceparent", traceparent)
        .param("now", now.atOffset(ZoneOffset.UTC))
        .update();
    TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
          @Override
          public void afterCommit() {
            signal.wakeUp();
          }
        });
  }

  /**
   * The event's own span in the order's trace, whoever writes it: the saga, the refund worker, or a
   * request about the order. An order created before trace context was recorded has none, and its
   * event goes in the current one, if any.
   */
  static String traceparent(Order order) {
    return TraceContext.parse(order.traceparent())
        .or(Traces::current)
        .map(c -> c.child().header())
        .orElse(null);
  }

  /**
   * An instant as events write it: RFC 3339 in UTC, always with seconds, and with as many fraction
   * digits as it has, in groups of three. {@code OffsetDateTime.toString()} leaves the seconds out
   * on a whole minute ({@code 2026-11-15T07:00Z}), which RFC 3339 parsers refuse (#99).
   */
  static String timestamp(Instant instant) {
    return instant.toString();
  }

  private String write(Object value) {
    try {
      return json.writeValueAsString(value);
    } catch (JacksonException e) {
      throw new IllegalStateException("can't serialise event", e);
    }
  }
}
