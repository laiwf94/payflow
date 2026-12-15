package io.github.laiwf94.payflow.timeline;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.observability.Traces;
import io.github.laiwf94.payflow.outbox.OutboxRelay;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;

/**
 * Consumes order events into the timeline, a polled batch at a time. Delivery is at least once;
 * {@link TimelineProjection} makes repeats harmless.
 *
 * <p>The events of a batch are applied in one statement, so a batch costs one commit rather than
 * one per event. Failures still land on single records: a record that can't be parsed, or that the
 * database refuses, is named to the error handler with a {@link BatchListenerFailedException} after
 * the records before it have been applied. The handler commits the offsets up to it, retries or
 * dead-letters that one record, and delivers the rest again.
 */
@Component
class TimelineConsumer {

  private static final Logger log = LoggerFactory.getLogger(TimelineConsumer.class);

  private final TimelineProjection projection;
  private final ObjectMapper json;

  TimelineConsumer(TimelineProjection projection, ObjectMapper json) {
    this.projection = projection;
    this.json = json.rebuild().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();
  }

  @KafkaListener(
      id = "timeline",
      topics = "${payflow.outbox.topic:payflow.order-events}",
      groupId = "payflow-timeline",
      batch = "true",
      autoStartup = "${payflow.timeline.enabled:true}")
  void onEvents(List<ConsumerRecord<String, String>> records) {
    List<OrderEvent> events = new ArrayList<>(records.size());
    MalformedEventException malformed = null;
    for (ConsumerRecord<String, String> record : records) {
      try {
        events.add(parse(record.value()));
      } catch (MalformedEventException e) {
        malformed = e;
        break;
      }
    }
    apply(records, events);
    if (malformed != null) {
      throw new BatchListenerFailedException(
          "record " + events.size() + " of the batch is not an order event",
          malformed,
          events.size());
    }
  }

  /**
   * Applies {@code events}, the parsed head of {@code records}, in one statement. If that fails,
   * applies them one at a time to find the record at fault, keeping the ones before it.
   */
  private void apply(List<ConsumerRecord<String, String>> records, List<OrderEvent> events) {
    if (events.isEmpty()) {
      return;
    }
    Set<UUID> applied;
    try {
      applied = projection.applyAll(events);
    } catch (RuntimeException batchFailed) {
      log.debug("batch of {} events failed, applying them one at a time", events.size());
      applied = new HashSet<>();
      for (int i = 0; i < events.size(); i++) {
        OrderEvent e = events.get(i);
        try {
          if (projection.apply(e)) {
            applied.add(e.eventId());
          }
        } catch (RuntimeException failed) {
          logApplied(records.subList(0, i), events.subList(0, i), applied);
          throw new BatchListenerFailedException(
              "could not apply record " + i + " of the batch", failed, i);
        }
      }
    }
    logApplied(records, events, applied);
  }

  private static void logApplied(
      List<ConsumerRecord<String, String>> records, List<OrderEvent> events, Set<UUID> applied) {
    if (!log.isDebugEnabled()) {
      return;
    }
    Set<UUID> logged = new HashSet<>();
    for (int i = 0; i < events.size(); i++) {
      OrderEvent e = events.get(i);
      String correlationId = header(records.get(i), OutboxRelay.HEADER_CORRELATION_ID);
      if (correlationId != null) {
        MDC.put("correlation_id", correlationId);
      }
      MDC.put("order_id", e.orderId().toString());
      Traces.Scope trace =
          Traces.open(
              TraceContext.parse(header(records.get(i), TraceContext.HEADER))
                  .map(TraceContext::child)
                  .orElseGet(TraceContext::root));
      try {
        // An event repeated within the batch was applied by its first copy only.
        boolean fresh = applied.contains(e.eventId()) && logged.add(e.eventId());
        log.debug("{} {} for order", fresh ? "applied" : "skipped duplicate", e.eventType());
      } finally {
        trace.close();
        MDC.remove("correlation_id");
        MDC.remove("order_id");
      }
    }
  }

  OrderEvent parse(String value) {
    if (value == null) {
      throw new MalformedEventException("empty record");
    }
    OrderEvent e;
    try {
      e = json.readValue(value, OrderEvent.class);
    } catch (JacksonException ex) {
      throw new MalformedEventException("not an order event");
    }
    if (e == null || !e.complete()) {
      throw new MalformedEventException("order event is missing fields");
    }
    return e;
  }

  private static String header(ConsumerRecord<String, String> record, String name) {
    Header h = record.headers().lastHeader(name);
    return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
  }
}
