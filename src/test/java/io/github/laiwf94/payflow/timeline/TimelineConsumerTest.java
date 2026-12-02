package io.github.laiwf94.payflow.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.support.CommitCounter;
import io.github.laiwf94.payflow.support.Containers;
import io.github.laiwf94.payflow.support.Db;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = {"payflow.timeline.enabled=true", "payflow.outbox.enabled=true"})
// Its relay and consumer keep running while the context is cached; close it so they stop.
@DirtiesContext
class TimelineConsumerTest {

  static final String TOPIC = "payflow.order-events";

  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired TimelineProjection projection;
  @Autowired TimelineConsumer consumer;
  @Autowired OrderTransitions transitions;
  @Autowired JdbcClient jdbc;
  @Autowired MeterRegistry meters;
  @Autowired CommitCounter commits;

  @TestConfiguration
  static class Counting {
    @Bean
    static CommitCounter commitCounter() {
      return new CommitCounter();
    }
  }

  @BeforeEach
  void clean() {
    Db.truncateAll(jdbc);
  }

  private static String event(UUID eventId, UUID order, long seq, String state) {
    return """
        {"event_id":"%s","event_type":"order.%s","order_id":"%s","merchant_id":"acme","seq":%d,
         "state":"%s","amount":2500,"currency":"EUR","occurred_at":"2030-01-01T00:00:0%dZ",
         "added_later":"ignored"}
        """
        .formatted(eventId, state.toLowerCase(java.util.Locale.ROOT), order, seq, state, seq);
  }

  private void send(String key, String value, String correlationId) throws Exception {
    ProducerRecord<String, String> r = new ProducerRecord<>(TOPIC, key, value);
    if (correlationId != null) {
      r.headers().add("correlation-id", correlationId.getBytes(StandardCharsets.UTF_8));
    }
    kafka.send(r).get();
  }

  private int timelineRows(UUID order) {
    return jdbc.sql("SELECT count(*) FROM order_timeline WHERE order_id = :o")
        .param("o", order)
        .query(Integer.class)
        .single();
  }

  @Test
  void everyEventDeliveredTwiceIsAppliedOnce() throws Exception {
    UUID order = UUID.randomUUID();
    List<String> events = new ArrayList<>();
    String[] states = {"PENDING", "INVENTORY_RESERVED", "PAYMENT_AUTHORIZED"};
    for (int i = 0; i < 3; i++) {
      events.add(event(UUID.randomUUID(), order, i, states[i]));
    }
    double before = meters.counter("payflow.inbox.duplicates", "consumer", "timeline").count();
    for (String e : events) {
      send(order.toString(), e, "corr-dup");
      send(order.toString(), e, "corr-dup");
    }
    await().atMost(Duration.ofSeconds(20)).until(() -> timelineRows(order) == 3);
    await()
        .atMost(Duration.ofSeconds(10))
        .until(
            () ->
                meters.counter("payflow.inbox.duplicates", "consumer", "timeline").count()
                    >= before + 3);
    assertThat(projection.forOrder("acme", order))
        .extracting(TimelineEntry::state)
        .containsExactly(states);
    assertThat(projection.forOrder("globex", order)).isEmpty();
  }

  @Test
  void malformedRecordsGoToTheDeadLetterTopicAndTheConsumerMovesOn() throws Exception {
    UUID order = UUID.randomUUID();
    send(order.toString(), "not json at all", null);
    send(order.toString(), "{\"event_id\":\"" + UUID.randomUUID() + "\"}", null);
    send(order.toString(), event(UUID.randomUUID(), order, 0, "PENDING"), null);
    await().atMost(Duration.ofSeconds(20)).until(() -> timelineRows(order) == 1);

    List<String> dead = deadLettered(order, 2);
    assertThat(dead).hasSize(2).contains("not json at all");
  }

  /** Reads the dead-letter topic until {@code count} of the order's records are there. */
  private static List<String> deadLettered(UUID order, int count) {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.REDPANDA.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    List<String> dead = new ArrayList<>();
    try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
      c.subscribe(List.of(TOPIC + "-dlt"));
      long deadline = System.currentTimeMillis() + 20_000;
      while (System.currentTimeMillis() < deadline && dead.size() < count) {
        for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(300))) {
          if (order.toString().equals(r.key())) {
            dead.add(r.value());
          }
        }
      }
    }
    return dead;
  }

  private static ConsumerRecord<String, String> record(long offset, UUID order, String value) {
    return new ConsumerRecord<>(TOPIC, 0, offset, order.toString(), value);
  }

  /** An event the parser accepts and Postgres refuses: text can't hold a NUL character. */
  private static String refusedEvent(UUID eventId, UUID order, long seq) {
    return event(eventId, order, seq, "PENDING")
        .replace("\"merchant_id\":\"acme\"", "\"merchant_id\":\"ac\\u0000me\"");
  }

  private double duplicates() {
    return meters.counter("payflow.inbox.duplicates", "consumer", "timeline").count();
  }

  @Test
  void aBatchIsAppliedInOneCommitAndRepeatsAreSkipped() {
    UUID order = UUID.randomUUID();
    OrderEvent before = consumer.parse(event(UUID.randomUUID(), order, 0, "PENDING"));
    assertThat(projection.apply(before)).isTrue();
    assertThat(projection.apply(before)).as("a repeat on its own").isFalse();
    OrderEvent reserved = consumer.parse(event(UUID.randomUUID(), order, 1, "INVENTORY_RESERVED"));
    OrderEvent authorized =
        consumer.parse(event(UUID.randomUUID(), order, 2, "PAYMENT_AUTHORIZED"));
    double duplicatesBefore = duplicates();

    CommitCounter.Recorded<Set<UUID>> applied =
        commits.record(() -> projection.applyAll(List.of(reserved, before, authorized, reserved)));

    assertThat(applied.value()).containsExactlyInAnyOrder(reserved.eventId(), authorized.eventId());
    assertThat(applied.transactions()).as("one statement, one commit").hasSize(1);
    assertThat(duplicates() - duplicatesBefore)
        .as("one applied before the batch, one repeated within it")
        .isEqualTo(2);
    assertThat(projection.forOrder("acme", order))
        .extracting(TimelineEntry::state)
        .containsExactly("PENDING", "INVENTORY_RESERVED", "PAYMENT_AUTHORIZED");
    assertThat(
            jdbc.sql("SELECT count(*) FROM inbox WHERE event_id = ANY(:ids)")
                .param(
                    "ids", new UUID[] {before.eventId(), reserved.eventId(), authorized.eventId()})
                .query(Integer.class)
                .single())
        .isEqualTo(3);
    assertThat(projection.applyAll(List.of())).isEmpty();
  }

  @Test
  void aMalformedRecordIsNamedOnceTheRecordsBeforeItAreApplied() {
    UUID order = UUID.randomUUID();
    UUID first = UUID.randomUUID();
    List<ConsumerRecord<String, String>> batch =
        List.of(
            record(0, order, event(first, order, 0, "PENDING")),
            record(1, order, "{\"event_id\":\"" + UUID.randomUUID() + "\"}"),
            record(2, order, event(UUID.randomUUID(), order, 1, "INVENTORY_RESERVED")));

    assertThatThrownBy(() -> consumer.onEvents(batch))
        .isInstanceOfSatisfying(
            BatchListenerFailedException.class, e -> assertThat(e.getIndex()).isEqualTo(1))
        .hasCauseInstanceOf(MalformedEventException.class);
    assertThat(projection.forOrder("acme", order))
        .as("the record before it is applied; the one after waits for redelivery")
        .extracting(TimelineEntry::seq)
        .containsExactly(0L);
  }

  @Test
  void aRecordTheDatabaseRefusesIsNamedAndTheRecordsBeforeItAreKept() {
    UUID order = UUID.randomUUID();
    UUID[] ids = {UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID()};
    List<ConsumerRecord<String, String>> batch =
        List.of(
            record(0, order, event(ids[0], order, 0, "PENDING")),
            record(1, order, refusedEvent(ids[1], order, 1)),
            record(2, order, event(ids[2], order, 2, "PAYMENT_AUTHORIZED")));

    assertThatThrownBy(() -> consumer.onEvents(batch))
        .isInstanceOfSatisfying(
            BatchListenerFailedException.class, e -> assertThat(e.getIndex()).isEqualTo(1))
        .hasCauseInstanceOf(DataAccessException.class);
    assertThat(projection.forOrder("acme", order))
        .extracting(TimelineEntry::seq)
        .containsExactly(0L);
    assertThat(
            jdbc.sql("SELECT event_id FROM inbox WHERE event_id = ANY(:ids)")
                .param("ids", ids)
                .query(UUID.class)
                .list())
        .as("only the applied record left an inbox row")
        .containsExactly(ids[0]);

    // Redelivered from the record after the one that was dead-lettered.
    consumer.onEvents(batch.subList(2, 3));
    assertThat(projection.forOrder("acme", order))
        .extracting(TimelineEntry::seq)
        .containsExactly(0L, 2L);
  }

  @Test
  void aRefusedRecordIsRetriedThenDeadLetteredAndTheRestOfItsBatchIsApplied() throws Exception {
    UUID order = UUID.randomUUID();
    UUID refused = UUID.randomUUID();
    send(order.toString(), event(UUID.randomUUID(), order, 0, "PENDING"), null);
    send(order.toString(), refusedEvent(refused, order, 1), null);
    send(order.toString(), event(UUID.randomUUID(), order, 2, "INVENTORY_RESERVED"), null);
    await().atMost(Duration.ofSeconds(30)).until(() -> timelineRows(order) == 2);
    assertThat(projection.forOrder("acme", order))
        .extracting(TimelineEntry::seq)
        .containsExactly(0L, 2L);
    assertThat(deadLettered(order, 1)).singleElement().asString().contains(refused.toString());
  }

  @Test
  void outboxToKafkaToTimeline() {
    Order o = Orders.pending("acme", Instant.now());
    transitions.create(o);
    await().atMost(Duration.ofSeconds(20)).until(() -> timelineRows(o.id()) == 1);
    assertThat(projection.forOrder("acme", o.id()))
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.eventType()).isEqualTo("order.created");
              assertThat(e.state()).isEqualTo("PENDING");
              assertThat(e.seq()).isZero();
            });
  }

  @Test
  void parsingRejectsWhatCanNeverBeApplied() {
    assertThatThrownBy(() -> consumer.parse(null)).isInstanceOf(MalformedEventException.class);
    assertThatThrownBy(() -> consumer.parse("null")).isInstanceOf(MalformedEventException.class);
    assertThatThrownBy(() -> consumer.parse("[1]")).isInstanceOf(MalformedEventException.class);
  }

  private static String refundEvent(
      UUID eventId, UUID order, long seq, String type, String state, String refund) {
    return """
        {"event_id":"%s","event_type":"%s","order_id":"%s","merchant_id":"acme","seq":%d,
         "state":"%s","amount":2500,"currency":"EUR","occurred_at":"2030-01-01T00:00:0%dZ"%s}
        """
        .formatted(eventId, type, order, seq, state, seq, refund == null ? "" : "," + refund);
  }

  @Test
  void refundEventsKeepTheirRefundOnTheTimeline() throws Exception {
    UUID order = UUID.randomUUID();
    UUID ok = UUID.randomUUID();
    UUID refused = UUID.randomUUID();
    send(
        order.toString(),
        refundEvent(
            UUID.randomUUID(),
            order,
            5,
            "refund.created",
            "COMPLETED",
            "\"refund\":{\"id\":\"%s\",\"amount\":1000,\"lines\":[{\"sku\":\"mug\",\"quantity\":1}],\"state\":\"PENDING\"}"
                .formatted(ok)),
        null);
    send(
        order.toString(),
        refundEvent(
            UUID.randomUUID(),
            order,
            6,
            "refund.succeeded",
            "COMPLETED",
            "\"refund\":{\"id\":\"%s\",\"amount\":1000,\"state\":\"SUCCEEDED\",\"later\":1}"
                .formatted(ok)),
        null);
    send(
        order.toString(),
        refundEvent(
            UUID.randomUUID(), order, 7, "order.partially_refunded", "PARTIALLY_REFUNDED", null),
        null);
    send(
        order.toString(),
        refundEvent(
            UUID.randomUUID(),
            order,
            8,
            "refund.failed",
            "PARTIALLY_REFUNDED",
            "\"refund\":{\"id\":\"%s\",\"amount\":300,\"state\":\"FAILED\",\"failure_code\":\"provider_refused\"}"
                .formatted(refused)),
        null);
    await().atMost(Duration.ofSeconds(20)).until(() -> timelineRows(order) == 4);
    assertThat(projection.forOrder("acme", order))
        .extracting(TimelineEntry::eventType, TimelineEntry::state, TimelineEntry::refund)
        .containsExactly(
            tuple("refund.created", "COMPLETED", new TimelineEntry.Refund(ok, 1000, null)),
            tuple("refund.succeeded", "COMPLETED", new TimelineEntry.Refund(ok, 1000, null)),
            tuple("order.partially_refunded", "PARTIALLY_REFUNDED", null),
            tuple(
                "refund.failed",
                "PARTIALLY_REFUNDED",
                new TimelineEntry.Refund(refused, 300, "provider_refused")));
  }

  @Test
  void aRefundEventWithoutItsRefundIsMalformed() {
    UUID order = UUID.randomUUID();
    assertThatThrownBy(
            () ->
                consumer.parse(
                    refundEvent(UUID.randomUUID(), order, 1, "refund.created", "COMPLETED", null)))
        .isInstanceOf(MalformedEventException.class);
    assertThatThrownBy(
            () ->
                consumer.parse(
                    refundEvent(
                        UUID.randomUUID(),
                        order,
                        1,
                        "refund.created",
                        "COMPLETED",
                        "\"refund\":{\"amount\":1000}")))
        .isInstanceOf(MalformedEventException.class);
    assertThatThrownBy(
            () ->
                consumer.parse(
                    refundEvent(
                        UUID.randomUUID(),
                        order,
                        1,
                        "refund.created",
                        "COMPLETED",
                        "\"refund\":{\"id\":\"%s\"}".formatted(UUID.randomUUID()))))
        .isInstanceOf(MalformedEventException.class);
    assertThat(
            consumer
                .parse(
                    refundEvent(UUID.randomUUID(), order, 1, "order.completed", "COMPLETED", null))
                .refund())
        .as("an order event needs no refund")
        .isNull();
  }

  @Test
  void theTimelineRefusesAHalfRecordedRefund() {
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        INSERT INTO order_timeline (order_id, merchant_id, seq, event_id,
                            event_type, state, refund_id, occurred_at, recorded_at)
                        VALUES (gen_random_uuid(), 'acme', 1, gen_random_uuid(),
                            'refund.created', 'COMPLETED', gen_random_uuid(), now(), now())
                        """)
                    .update())
        .hasMessageContaining("order_timeline_refund_pair");
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        INSERT INTO order_timeline (order_id, merchant_id, seq, event_id,
                            event_type, state, refund_failure_code, occurred_at, recorded_at)
                        VALUES (gen_random_uuid(), 'acme', 1, gen_random_uuid(),
                            'refund.failed', 'COMPLETED', 'provider_refused', now(), now())
                        """)
                    .update())
        .hasMessageContaining("order_timeline_refund_failure");
  }

  @Test
  void inboxCleanupKeepsRecentEntries() {
    UUID order = UUID.randomUUID();
    projection.apply(consumer.parse(event(UUID.randomUUID(), order, 0, "PENDING")));
    jdbc.sql(
            "INSERT INTO inbox (consumer, event_id, received_at) "
                + "VALUES ('timeline', gen_random_uuid(), now() - interval '30 days')")
        .update();
    assertThat(projection.cleanupInbox()).isEqualTo(1);
    assertThat(jdbc.sql("SELECT count(*) FROM inbox").query(Integer.class).single()).isEqualTo(1);
  }
}
