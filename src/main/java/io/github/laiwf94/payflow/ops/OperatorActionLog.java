package io.github.laiwf94.payflow.ops;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.outbox.OutboxWriter;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * The audit trail of operator actions: one {@code operator_actions} row and one {@value
 * #ACTION_TAKEN} outbox event per action, written in the transaction that makes the action's own
 * change, so all three commit together or not at all. The table is append-only (V43).
 */
@Repository
public class OperatorActionLog {

  /** The outbox event every operator action writes. */
  public static final String ACTION_TAKEN = OutboxWriter.OPS_PREFIX + "action_taken";

  /** At most this many actions are listed for one order. */
  public static final int MAX_LISTED = 100;

  private final JdbcClient jdbc;
  private final OutboxWriter outbox;

  public OperatorActionLog(JdbcClient jdbc, OutboxWriter outbox) {
    this.jdbc = jdbc;
    this.outbox = outbox;
  }

  /** What an operator did to an order, as recorded. */
  public record Entry(
      UUID id,
      UUID orderId,
      String merchantId,
      String operator,
      String action,
      String reason,
      long expectedVersion,
      long versionAfter,
      OrderState stateBefore,
      OrderState stateAfter,
      String requestId,
      String traceparent,
      UUID eventId,
      Instant createdAt) {}

  /**
   * Records that {@code request}'s operator took {@code action} on the order, which was in {@code
   * before} at {@code expectedVersion} and is now {@code after}. {@code traceparent} is the
   * action's span; the event is a child of it. Must run inside the action's transaction.
   */
  @Transactional(propagation = Propagation.MANDATORY)
  public Entry record(
      String action,
      OperatorActions.Request request,
      long expectedVersion,
      OrderState before,
      Order after,
      String traceparent,
      Instant now) {
    UUID id = UUID.randomUUID();
    String operator = request.operator();
    String reason = request.reason();
    String requestId = request.requestId();
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("action_id", id);
    fields.put("action", action);
    fields.put("operator", operator);
    fields.put("reason", reason);
    fields.put("order_id", after.id());
    fields.put("merchant_id", after.merchantId());
    fields.put("expected_version", expectedVersion);
    fields.put("version", after.version());
    fields.put("previous_state", before);
    fields.put("state", after.state());
    if (after.failureCode() != null) {
      fields.put("failure_code", after.failureCode());
    }
    if (requestId != null) {
      fields.put("request_id", requestId);
    }
    String eventSpan = TraceContext.parse(traceparent).map(c -> c.child().header()).orElse(null);
    UUID eventId = outbox.writeOps(ACTION_TAKEN, id, after, fields, eventSpan, now);
    jdbc.sql(
            """
            INSERT INTO operator_actions (id, order_id, merchant_id, operator, action, reason,
                expected_version, version_after, state_before, state_after, request_id,
                traceparent, event_id, created_at)
            VALUES (:id, :orderId, :merchantId, :operator, :action, :reason, :expectedVersion,
                :versionAfter, :stateBefore, :stateAfter, :requestId, :traceparent, :eventId, :now)
            """)
        .param("id", id)
        .param("orderId", after.id())
        .param("merchantId", after.merchantId())
        .param("operator", operator)
        .param("action", action)
        .param("reason", reason)
        .param("expectedVersion", expectedVersion)
        .param("versionAfter", after.version())
        .param("stateBefore", before.name())
        .param("stateAfter", after.state().name())
        .param("requestId", requestId)
        .param("traceparent", traceparent)
        .param("eventId", eventId)
        .param("now", now.atOffset(ZoneOffset.UTC))
        .update();
    return new Entry(
        id,
        after.id(),
        after.merchantId(),
        operator,
        action,
        reason,
        expectedVersion,
        after.version(),
        before,
        after.state(),
        requestId,
        traceparent,
        eventId,
        now);
  }

  /** The actions taken on one order, newest first, at most {@value #MAX_LISTED}. */
  @Transactional(readOnly = true)
  public List<Entry> forOrder(UUID orderId) {
    return jdbc.sql(
            """
            SELECT * FROM operator_actions WHERE order_id = :orderId
            ORDER BY created_at DESC, id LIMIT :limit
            """)
        .param("orderId", orderId)
        .param("limit", MAX_LISTED)
        .query((rs, n) -> map(rs))
        .list();
  }

  private static Entry map(ResultSet rs) throws SQLException {
    return new Entry(
        rs.getObject("id", UUID.class),
        rs.getObject("order_id", UUID.class),
        rs.getString("merchant_id"),
        rs.getString("operator"),
        rs.getString("action"),
        rs.getString("reason"),
        rs.getLong("expected_version"),
        rs.getLong("version_after"),
        OrderState.valueOf(rs.getString("state_before")),
        OrderState.valueOf(rs.getString("state_after")),
        rs.getString("request_id"),
        rs.getString("traceparent"),
        rs.getObject("event_id", UUID.class),
        rs.getObject("created_at", OffsetDateTime.class).toInstant());
  }
}
