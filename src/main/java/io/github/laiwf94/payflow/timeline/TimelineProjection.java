package io.github.laiwf94.payflow.timeline;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Builds and reads the order timeline from order events, deduplicating through the inbox. */
@Component
public class TimelineProjection {

  static final String CONSUMER = "timeline";

  /** Longer than the outbox keeps events, so no redelivery can outlive its inbox entry. */
  static final Duration INBOX_RETENTION = Duration.ofDays(14);

  private final JdbcClient jdbc;
  private final Clock clock;
  private final Counter duplicates;

  public TimelineProjection(JdbcClient jdbc, Clock clock, MeterRegistry meters) {
    this.jdbc = jdbc;
    this.clock = clock;
    this.duplicates = meters.counter("payflow.inbox.duplicates", "consumer", CONSUMER);
  }

  /** Applies the event once. Returns false when it was already applied. */
  public boolean apply(OrderEvent e) {
    return !applyAll(List.of(e)).isEmpty();
  }

  /**
   * Applies a batch of events in one statement, and so one commit: the inbox rows are inserted with
   * {@code ON CONFLICT DO NOTHING}, and only the events whose inbox row is new reach the timeline.
   * An event repeated within the batch counts once. Returns the ids of the events applied now; the
   * rest were applied before. If the statement fails, nothing in the batch is applied.
   */
  public Set<UUID> applyAll(List<OrderEvent> events) {
    Map<UUID, OrderEvent> unique = LinkedHashMap.newLinkedHashMap(events.size());
    for (OrderEvent e : events) {
      unique.putIfAbsent(e.eventId(), e);
    }
    if (unique.isEmpty()) {
      return Set.of();
    }
    int n = unique.size();
    UUID[] ids = new UUID[n];
    UUID[] orders = new UUID[n];
    String[] merchants = new String[n];
    Long[] seqs = new Long[n];
    String[] types = new String[n];
    String[] states = new String[n];
    String[] failures = new String[n];
    UUID[] refunds = new UUID[n];
    Long[] refundAmounts = new Long[n];
    String[] refundFailures = new String[n];
    String[] occurred = new String[n];
    int i = 0;
    for (OrderEvent e : unique.values()) {
      OrderEvent.Refund refund = e.refund();
      ids[i] = e.eventId();
      orders[i] = e.orderId();
      merchants[i] = e.merchantId();
      seqs[i] = e.seq();
      types[i] = e.eventType();
      states[i] = e.state();
      failures[i] = e.failureCode();
      refunds[i] = refund == null ? null : refund.id();
      refundAmounts[i] = refund == null ? null : refund.amount();
      refundFailures[i] = refund == null ? null : refund.failureCode();
      occurred[i] = e.occurredAt().toString();
      i++;
    }
    OffsetDateTime now = clock.instant().atOffset(ZoneOffset.UTC);
    // Data-modifying CTEs all run, referenced or not, in the statement's one snapshot: the inbox
    // insert decides which events are new and the timeline insert takes exactly those.
    List<UUID> fresh =
        jdbc.sql(
                """
                WITH batch AS (
                    SELECT * FROM unnest(CAST(:ids AS uuid[]), CAST(:orders AS uuid[]),
                        CAST(:merchants AS text[]), CAST(:seqs AS bigint[]),
                        CAST(:types AS text[]), CAST(:states AS text[]),
                        CAST(:failures AS text[]), CAST(:refunds AS uuid[]),
                        CAST(:refundAmounts AS bigint[]), CAST(:refundFailures AS text[]),
                        CAST(:occurred AS timestamptz[]))
                        AS b(event_id, order_id, merchant_id, seq, event_type, state,
                            failure_code, refund_id, refund_amount, refund_failure_code,
                            occurred_at)
                ), fresh AS (
                    INSERT INTO inbox (consumer, event_id, received_at)
                    SELECT :consumer, event_id, :now FROM batch
                    ON CONFLICT DO NOTHING
                    RETURNING event_id
                ), timeline AS (
                    INSERT INTO order_timeline (order_id, merchant_id, seq, event_id, event_type,
                        state, failure_code, refund_id, refund_amount, refund_failure_code,
                        occurred_at, recorded_at)
                    SELECT b.order_id, b.merchant_id, b.seq, b.event_id, b.event_type, b.state,
                        b.failure_code, b.refund_id, b.refund_amount, b.refund_failure_code,
                        b.occurred_at, :now
                    FROM batch b JOIN fresh f ON f.event_id = b.event_id
                    ORDER BY b.order_id, b.seq
                    ON CONFLICT DO NOTHING
                )
                SELECT event_id FROM fresh
                """)
            .param("ids", ids)
            .param("orders", orders)
            .param("merchants", merchants)
            .param("seqs", seqs)
            .param("types", types)
            .param("states", states)
            .param("failures", failures)
            .param("refunds", refunds)
            .param("refundAmounts", refundAmounts)
            .param("refundFailures", refundFailures)
            .param("occurred", occurred)
            .param("consumer", CONSUMER)
            .param("now", now)
            .query(UUID.class)
            .list();
    int repeats = events.size() - fresh.size();
    if (repeats > 0) {
      duplicates.increment(repeats);
    }
    return Set.copyOf(fresh);
  }

  /** The order's events in sequence, for one merchant. */
  public List<TimelineEntry> forOrder(String merchantId, UUID orderId) {
    return jdbc.sql(
            """
            SELECT seq, event_type, state, failure_code, refund_id, refund_amount,
                refund_failure_code, occurred_at
            FROM order_timeline
            WHERE order_id = :order AND merchant_id = :merchant
            ORDER BY seq
            LIMIT 1000
            """)
        .param("order", orderId)
        .param("merchant", merchantId)
        .query(
            (rs, i) ->
                new TimelineEntry(
                    rs.getLong("seq"),
                    rs.getString("event_type"),
                    rs.getString("state"),
                    rs.getString("failure_code"),
                    refund(rs),
                    rs.getObject("occurred_at", OffsetDateTime.class).toInstant()))
        .list();
  }

  private static TimelineEntry.Refund refund(ResultSet rs) throws SQLException {
    UUID id = rs.getObject("refund_id", UUID.class);
    return id == null
        ? null
        : new TimelineEntry.Refund(
            id, rs.getLong("refund_amount"), rs.getString("refund_failure_code"));
  }

  @Scheduled(fixedDelay = 1, timeUnit = java.util.concurrent.TimeUnit.HOURS)
  public int cleanupInbox() {
    return jdbc.sql(
            """
            DELETE FROM inbox WHERE (consumer, event_id) IN (
                SELECT consumer, event_id FROM inbox WHERE received_at < :cutoff LIMIT 10000)
            """)
        .param("cutoff", clock.instant().minus(INBOX_RETENTION).atOffset(ZoneOffset.UTC))
        .update();
  }
}
