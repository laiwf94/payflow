package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.order.StateChange;
import io.github.laiwf94.payflow.outbox.WalRelayProperties.Mode;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.github.laiwf94.payflow.support.Containers;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The outbox against real Postgres, at wal_level=logical, and Redpanda. What a relay promises (each
 * order's events in sequence, a crash or a Kafka outage sends again rather than skips, the backlog
 * gauges, cleanup of what was sent) is checked in both relay modes: {@code polling}, which marks
 * rows published, and {@code wal}, which streams them from a replication slot and records a
 * snapshot instead. {@link WalRelayTest} covers what only the WAL relay does.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class OutboxRelayTest {

  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired OutboxSignal signal;
  @Autowired OrderRepository repo;
  @Autowired OrderTransitions transitions;
  @Autowired OutboxWriter writer;
  @Autowired ObjectMapper json;

  private final MutableClock clock = new MutableClock(Instant.now());
  private final List<Relay> relays = new ArrayList<>();
  private String topic;
  private String slot;

  @BeforeEach
  void setUp() throws Exception {
    Db.truncateAll(jdbc);
    topic = "test-events-" + UUID.randomUUID();
    slot = "relay_test_" + UUID.randomUUID().toString().replace("-", "");
    // Created up front: letting the first send auto-create it races the consumer's subscription.
    try (AdminClient admin =
        AdminClient.create(
            Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                Containers.REDPANDA.getBootstrapServers()))) {
      admin
          .createTopics(
              List.of(
                  new NewTopic(topic, 3, (short) 1), new NewTopic(topic + "-ops", 1, (short) 1)))
          .all()
          .get();
    }
  }

  @AfterEach
  void tearDown() {
    relays.forEach(Relay::stop);
    // A slot left behind would hold back the server's log for every later test.
    await()
        .atMost(Duration.ofSeconds(20))
        .until(
            () ->
                jdbc.sql(
                                """
                            SELECT count(pg_drop_replication_slot(slot_name)) FROM pg_replication_slots
                            WHERE slot_name = :slot AND NOT active
                            """)
                            .param("slot", slot)
                            .query(Integer.class)
                            .single()
                        == 1
                    || !slotExists());
  }

  private OutboxProperties props() {
    return new OutboxProperties(
        true,
        topic,
        topic + "-ops",
        3,
        (short) 1,
        Duration.ofMillis(10),
        7,
        Duration.ofSeconds(10),
        Duration.ofDays(7),
        3,
        Duration.ofMillis(200));
  }

  private WalRelayProperties walProps() {
    return new WalRelayProperties(
        Mode.WAL,
        slot,
        "payflow_outbox",
        50,
        Duration.ofMillis(5),
        Duration.ofSeconds(1),
        Duration.ofMillis(50));
  }

  /** What counts as sent: {@code published_at}, or in WAL mode this test's slot's snapshot. */
  private OutboxSent sent() {
    return new OutboxSent(jdbc, slot);
  }

  /**
   * A relay in {@code mode}, wired as {@link OutboxConfig} wires it. In WAL mode the polling relay
   * only keeps house (the gauges, cleanup), and the WAL relay is started at once and waited for
   * until it streams its slot, so that every event a test writes afterwards goes through the stream
   * rather than the drain of events from before the slot.
   */
  private Relay relay(
      Mode mode, KafkaTemplate<String, String> via, CrashPoints crash, MeterRegistry meters) {
    boolean polls = mode == Mode.POLLING;
    OutboxRelay polling =
        new OutboxRelay(
            jdbc,
            tx,
            via,
            props(),
            new OutboxPartitions(jdbc, tx, props(), sent()),
            signal,
            clock,
            crash,
            RelayListener.NONE,
            sent(),
            polls,
            meters);
    if (polls) {
      return new Relay(polling, null);
    }
    WalRelay wal =
        new WalRelay(
            WalConnections.of(
                Containers.POSTGRES.getJdbcUrl(),
                Containers.POSTGRES.getUsername(),
                Containers.POSTGRES.getPassword()),
            tx,
            via,
            props(),
            walProps(),
            polling::relayOnce,
            clock,
            crash,
            RelayListener.NONE,
            sent(),
            meters);
    Relay r = new Relay(polling, wal);
    relays.add(r);
    wal.start();
    await().atMost(Duration.ofSeconds(20)).until(this::streaming);
    return r;
  }

  private Relay relay(Mode mode) {
    return relay(mode, kafka, CrashPoints.NONE, new SimpleMeterRegistry());
  }

  /** The relay under test, in either mode. */
  private final class Relay {
    /** Publishes in polling mode; in WAL mode only keeps house. */
    final OutboxRelay polling;

    final @Nullable WalRelay wal;

    Relay(OutboxRelay polling, @Nullable WalRelay wal) {
      this.polling = polling;
      this.wal = wal;
    }

    /**
     * Sends everything written so far and returns once it all counts as sent: polling, by batches
     * until none is left; WAL, by waiting for the relay to record a snapshot that covers it.
     */
    void drain() {
      if (wal == null) {
        while (polling.relayOnce() > 0) {}
      } else {
        wal.start();
        await().atMost(Duration.ofSeconds(20)).until(() -> unsent() == 0);
      }
    }

    /** Stops sending: the WAL relay stops streaming; the polling one only sends when drained. */
    void pause() {
      if (wal != null) {
        wal.stop();
      }
    }

    /** Relays in the background as the application does. */
    void background() {
      if (wal == null) {
        polling.start();
      } else {
        wal.start();
      }
    }

    void stop() {
      polling.stop();
      if (wal != null) {
        wal.stop();
      }
    }
  }

  /** Whether a relay streams this test's slot. */
  private boolean streaming() {
    return jdbc.sql(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = :slot AND active_pid IS NOT NULL")
            .param("slot", slot)
            .query(Integer.class)
            .single()
        == 1;
  }

  private boolean slotExists() {
    return jdbc.sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name = :slot")
            .param("slot", slot)
            .query(Integer.class)
            .single()
        == 1;
  }

  /** Writes {@code n} events for one order through the real writer, one transaction each. */
  private Order eventsFor(int n) {
    Order o = Orders.pending("acme", clock.instant());
    transitions.create(o);
    for (int seq = 1; seq < n; seq++) {
      Order bumped = withVersion(o, seq);
      tx.executeWithoutResult(s -> writer.write("order.test", bumped, null, clock.instant()));
    }
    return o;
  }

  static Order withVersion(Order o, long v) {
    return new Order(
        o.id(),
        o.merchantId(),
        o.merchantReference(),
        o.state(),
        o.amount(),
        o.items(),
        o.shippingAddress(),
        o.paymentMethod(),
        o.captureMode(),
        o.cancelRequested(),
        o.cancelReason(),
        o.captureRequested(),
        o.reservationId(),
        o.paymentId(),
        o.shipmentId(),
        o.trackingNumber(),
        o.capturedMinor(),
        o.refundedMinor(),
        o.authorizationExpiresAt(),
        o.reauthorizationRequested(),
        o.reauthorizedAt(),
        o.failureCode(),
        o.failureMessage(),
        o.attempt(),
        o.stepStartedAt(),
        o.nextAttemptAt(),
        o.correlationId(),
        o.traceparent(),
        o.redactedAt(),
        v,
        o.createdAt(),
        o.updatedAt());
  }

  private List<ConsumerRecord<String, String>> consumeAll(int atLeast) {
    return consumeAll(topic, atLeast);
  }

  private List<ConsumerRecord<String, String>> consumeAll(String from, int atLeast) {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.REDPANDA.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    List<ConsumerRecord<String, String>> out = new ArrayList<>();
    try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
      c.subscribe(List.of(from));
      long deadline = System.currentTimeMillis() + 20_000;
      int quiet = 0;
      while (System.currentTimeMillis() < deadline && (out.size() < atLeast || quiet < 3)) {
        int before = out.size();
        c.poll(Duration.ofMillis(300)).forEach(out::add);
        quiet = out.size() == before ? quiet + 1 : 0;
      }
    }
    return out;
  }

  private long seq(ConsumerRecord<String, String> r) {
    try {
      JsonNode n = json.readTree(r.value());
      return n.get("seq").asLong();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static String header(ConsumerRecord<String, String> r, String name) {
    return new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  /** Rows not sent yet, by {@link OutboxSent}'s rule, which holds in either mode. */
  private int unsent() {
    return jdbc.sql(
            "SELECT count(*) FROM ("
                + OutboxSent.unsentRows("outbox", "id", sent().snapshot())
                + ") u")
        .query(Integer.class)
        .single();
  }

  /** Rows sent, by {@link OutboxSent}'s rule. */
  private int sentRows() {
    return jdbc.sql(
            "SELECT count(*) FROM outbox o WHERE " + OutboxSent.sent("o", sent().snapshot()))
        .query(Integer.class)
        .single();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void operatorEventsGoToTheirOwnTopicKeyedByTheAction(Mode mode) throws Exception {
    Relay r = relay(mode);
    Order o = eventsFor(2);
    UUID action = UUID.randomUUID();
    UUID eventId =
        tx.execute(
            s ->
                writer.writeOps(
                    "ops.action_taken",
                    action,
                    withVersion(o, 2),
                    Map.of(
                        "action_id",
                        action,
                        "action",
                        "retry",
                        "operator",
                        "ops",
                        "reason",
                        "relay test",
                        "order_id",
                        o.id(),
                        "merchant_id",
                        o.merchantId(),
                        "expected_version",
                        1,
                        "version",
                        2,
                        "previous_state",
                        o.state(),
                        "state",
                        o.state()),
                    null,
                    clock.instant()));
    assertThatThrownBy(
            () ->
                tx.execute(
                    s -> writer.writeOps("order.test", action, o, Map.of(), null, clock.instant())))
        .hasMessageContaining("not an operator event");
    assertThat(r.polling.topic("ops.action_taken")).isEqualTo(topic + "-ops");
    assertThat(r.polling.topic("order.created")).isEqualTo(topic);
    r.drain();
    assertThat(unsent()).isZero();

    List<ConsumerRecord<String, String>> ops = consumeAll(topic + "-ops", 1);
    assertThat(ops).hasSize(1);
    ConsumerRecord<String, String> rec = ops.get(0);
    assertThat(rec.key()).isEqualTo(action.toString());
    assertThat(header(rec, "event-type")).isEqualTo("ops.action_taken");
    assertThat(header(rec, "event-id")).isEqualTo(eventId.toString());
    assertThat(header(rec, "correlation-id")).isEqualTo(o.correlationId());
    JsonNode payload = json.readTree(rec.value());
    assertThat(payload.get("event_id").asString()).isEqualTo(eventId.toString());
    assertThat(payload.get("order_id").asString()).isEqualTo(o.id().toString());
    assertThat(payload.has("occurred_at")).isTrue();
    // The order's own stream has its two events and nothing else.
    List<ConsumerRecord<String, String>> orderEvents = consumeAll(2);
    assertThat(orderEvents).hasSize(2);
    assertThat(orderEvents).noneMatch(e -> header(e, "event-type").startsWith("ops."));
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void threeConcurrentRelaysKeepEachOrdersEventsInSequence(Mode mode) throws Exception {
    List<Relay> three = new ArrayList<>();
    for (int t = 0; t < 3; t++) {
      three.add(relay(mode));
    }
    for (int i = 0; i < 40; i++) {
      eventsFor(5);
    }
    if (mode == Mode.POLLING) {
      // Three polling relays side by side, each taking batches until none is left.
      List<Thread> threads = new ArrayList<>();
      for (Relay r : three) {
        threads.add(
            Thread.ofPlatform()
                .start(
                    () -> {
                      while (r.polling.relayOnce() > 0) {
                        Thread.onSpinWait();
                      }
                    }));
      }
      for (Thread t : threads) {
        t.join();
      }
    } else {
      // Three WAL relays: one holds the lock and streams, two stand by.
      three.getFirst().drain();
      assertThat(three).filteredOn(r -> r.wal != null && r.wal.isLeader()).hasSize(1);
    }
    assertThat(unsent()).isZero();

    List<ConsumerRecord<String, String>> records = consumeAll(200);
    assertThat(records).hasSize(200);
    Map<String, List<Long>> perOrder = new HashMap<>();
    for (ConsumerRecord<String, String> r : records) {
      perOrder.computeIfAbsent(r.key(), k -> new ArrayList<>()).add(seq(r));
      assertThat(header(r, OutboxRelay.HEADER_CORRELATION_ID)).startsWith("corr-");
      assertThat(header(r, OutboxRelay.HEADER_EVENT_ID)).isNotBlank();
    }
    assertThat(perOrder).hasSize(40);
    perOrder.values().forEach(seqs -> assertThat(seqs).containsExactly(0L, 1L, 2L, 3L, 4L));
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void aCrashAfterSendingRepublishesButNeverSkips(Mode mode) {
    // The process dies after Kafka acknowledged a batch and before it was recorded as sent, for as
    // long as `dead` holds: polling never marks the rows, WAL never confirms the position.
    String point = mode == Mode.POLLING ? "relay:sent" : "wal:sent";
    AtomicBoolean dead = new AtomicBoolean(true);
    AtomicInteger deaths = new AtomicInteger();
    Relay r =
        relay(
            mode,
            kafka,
            p -> {
              if (p.equals(point) && dead.get()) {
                deaths.incrementAndGet();
                throw new IllegalStateException("process died before recording the batch");
              }
            },
            new SimpleMeterRegistry());
    Order o = eventsFor(3);
    if (mode == Mode.POLLING) {
      assertThatThrownBy(r.polling::relayOnce).hasMessageContaining("died");
    } else {
      await().atMost(Duration.ofSeconds(20)).until(() -> deaths.get() >= 2);
    }
    assertThat(unsent()).isEqualTo(3);
    dead.set(false);
    r.drain();
    assertThat(unsent()).isZero();

    List<ConsumerRecord<String, String>> records = consumeAll(4);
    // Polling sends the one batch twice; WAL at least the first transaction twice.
    if (mode == Mode.POLLING) {
      assertThat(records).hasSize(6);
    } else {
      assertThat(records.size()).isGreaterThan(3);
    }
    Map<String, Long> firstSeen = new LinkedHashMap<>();
    for (ConsumerRecord<String, String> rec : records) {
      firstSeen.putIfAbsent(header(rec, OutboxRelay.HEADER_EVENT_ID), seq(rec));
      assertThat(rec.key()).isEqualTo(o.id().toString());
    }
    assertThat(firstSeen.values()).as("deduplicated by event id").containsExactly(0L, 1L, 2L);
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void whenKafkaIsDownNothingCountsAsSentAndNothingIsLost(Mode mode) {
    Map<String, Object> cfg = new HashMap<>();
    cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:1");
    cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    cfg.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 300);
    DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(cfg);
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    try {
      Relay down = relay(mode, new KafkaTemplate<>(factory), CrashPoints.NONE, meters);
      Order o = eventsFor(2);
      if (mode == Mode.POLLING) {
        assertThatThrownBy(down.polling::relayOnce).isInstanceOf(RuntimeException.class);
      } else {
        // The WAL relay keeps trying; its lag shows the events waiting.
        clock.advance(Duration.ofSeconds(60));
        await()
            .atMost(Duration.ofSeconds(20))
            .until(() -> meters.get("payflow.outbox.wal.lag").gauge().value() >= 30);
      }
      down.stop();
      assertThat(unsent()).isEqualTo(2);
      assertThat(meters.get("payflow.outbox.published").counter().count()).isZero();

      // A relay that can reach Kafka sends both.
      relay(mode).drain();
      Set<Long> seqs = new HashSet<>();
      consumeAll(2).forEach(rec -> seqs.add(seq(rec)));
      assertThat(seqs).containsExactlyInAnyOrder(0L, 1L);
      assertThat(o.id()).isNotNull();
    } finally {
      factory.destroy();
    }
  }

  @Test
  void stateChangesAndTheirEventsCommitTogether() {
    Order o = Orders.pending("acme", clock.instant());
    transitions.create(o);
    var claim = repo.claimDue(clock.instant(), Duration.ofSeconds(30), 1).get(0);
    transitions.apply(
        o,
        claim.leaseToken(),
        StateChange.to(OrderState.INVENTORY_RESERVED)
            .stepStartedAt(clock.instant())
            .nextAttemptAt(clock.instant())
            .keepLeaseUntil(clock.instant().plusSeconds(30))
            .build(),
        clock.instant());
    // A retry in the same state is not an event.
    Order reserved = repo.findById(o.id()).orElseThrow();
    transitions.apply(
        reserved,
        claim.leaseToken(),
        StateChange.to(OrderState.INVENTORY_RESERVED)
            .attempt(1)
            .nextAttemptAt(clock.instant())
            .build(),
        clock.instant());
    assertThatThrownBy(
            () ->
                tx.executeWithoutResult(
                    s -> {
                      transitions.requestCancel("acme", o.id(), clock.instant());
                      throw new IllegalStateException("rolled back");
                    }))
        .hasMessage("rolled back");
    List<String> types =
        jdbc.sql("SELECT event_type FROM outbox WHERE aggregate_id = :id ORDER BY aggregate_seq")
            .param("id", o.id())
            .query(String.class)
            .list();
    assertThat(types).containsExactly("order.created", "order.inventory_reserved");
    assertThat(repo.findById(o.id()).orElseThrow().cancelRequested()).isFalse();
  }

  @Test
  void theWriterRefusesToRunOutsideATransaction() {
    Order o = Orders.pending("acme", clock.instant());
    assertThatThrownBy(() -> writer.write("order.created", o, null, clock.instant()))
        .hasMessageContaining("transaction");
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void cleanupDeletesOnlyOldSentEventsFromTheDefaultPartition(Mode mode) {
    Relay r = relay(mode);
    // Today's events are in today's partition, which is dropped whole, never deleted from.
    eventsFor(2);
    r.drain();
    // A thousand days on, no partition exists: these go to the default partition.
    clock.advance(Duration.ofDays(1000));
    eventsFor(2);
    r.drain();
    r.pause();
    eventsFor(1);
    assertThat(r.polling.cleanup()).isZero();
    clock.advance(Duration.ofDays(8));
    assertThat(r.polling.cleanup()).isEqualTo(2);
    assertThat(unsent()).isEqualTo(1);
    assertThat(sentRows()).isEqualTo(2);
    assertThat(jdbc.sql("SELECT count(*) FROM outbox_default").query(Integer.class).single())
        .isEqualTo(1);
    if (mode == Mode.WAL) {
      assertThat(
              jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL")
                  .query(Integer.class)
                  .single())
          .as("the WAL relay updated no row")
          .isZero();
    }
  }

  @Test
  void theHorizonIsTheDayBeforeTheOldestUnpublishedEvent() {
    Instant now = Instant.parse("2041-03-10T15:00:00Z");
    assertThat(OutboxRelay.horizon(null, now)).isEqualTo(Instant.parse("2041-03-09T00:00:00Z"));
    assertThat(OutboxRelay.horizon(Instant.parse("2041-03-02T23:59:59Z"), now))
        .isEqualTo(Instant.parse("2041-03-01T00:00:00Z"));
    // An event dated after now (another instance's clock runs ahead) doesn't move it past now.
    assertThat(OutboxRelay.horizon(Instant.parse("2041-03-12T00:00:00Z"), now))
        .isEqualTo(Instant.parse("2041-03-09T00:00:00Z"));
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void theHorizonFollowsTheOldestUnsentEvent(Mode mode) {
    Relay r = relay(mode);
    r.pause();
    assertThat(r.polling.horizon()).isEqualTo(Instant.EPOCH);
    Instant first = clock.instant();
    eventsFor(2);
    clock.advance(Duration.ofDays(3));
    r.polling.refreshBacklog();
    assertThat(r.polling.horizon()).isEqualTo(OutboxRelay.horizon(first, clock.instant()));
    // The backlog sent, the horizon moves up to the day before today.
    r.drain();
    r.polling.refreshBacklog();
    assertThat(r.polling.horizon()).isEqualTo(OutboxRelay.horizon(null, clock.instant()));
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void theBackgroundRelaySendsWhatIsWritten(Mode mode) {
    Relay r = relay(mode);
    r.background();
    try {
      if (mode == Mode.POLLING) {
        assertThat(r.polling.isRunning()).isTrue();
      }
      eventsFor(4);
      await().atMost(Duration.ofSeconds(15)).until(() -> unsent() == 0);
    } finally {
      r.stop();
    }
    assertThat(r.polling.isRunning()).isFalse();
    Set<Long> seqs = new HashSet<>();
    consumeAll(4).forEach(rec -> seqs.add(seq(rec)));
    assertThat(seqs).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void backlogGaugesTrackUnsentEvents(Mode mode) {
    var meters = new SimpleMeterRegistry();
    Relay r = relay(mode, kafka, CrashPoints.NONE, meters);
    r.pause();
    eventsFor(3);
    clock.advance(Duration.ofSeconds(42));
    r.polling.refreshBacklog();
    assertThat(meters.get("payflow.outbox.pending").gauge().value()).isEqualTo(3);
    assertThat(meters.get("payflow.outbox.oldest.age").gauge().value()).isEqualTo(42);
    r.drain();
    r.polling.refreshBacklog();
    assertThat(meters.get("payflow.outbox.pending").gauge().value()).isZero();
    assertThat(meters.get("payflow.outbox.oldest.age").gauge().value()).isZero();
    assertThat(meters.get("payflow.outbox.published").counter().count()).isEqualTo(3);
  }

  @Test
  void propertiesAreValidated() {
    assertThatThrownBy(
            () ->
                new OutboxProperties(
                    true,
                    "t",
                    "t-ops",
                    1,
                    (short) 1,
                    Duration.ZERO,
                    0,
                    Duration.ZERO,
                    Duration.ZERO,
                    3,
                    Duration.ofMillis(200)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                new OutboxProperties(
                    true,
                    "t",
                    "t-ops",
                    1,
                    (short) 1,
                    Duration.ZERO,
                    1,
                    Duration.ZERO,
                    Duration.ZERO,
                    0,
                    Duration.ofMillis(200)))
        .hasMessageContaining("ahead");
    assertThatThrownBy(
            () ->
                new OutboxProperties(
                    true,
                    "t",
                    "t-ops",
                    1,
                    (short) 1,
                    Duration.ZERO,
                    1,
                    Duration.ZERO,
                    Duration.ZERO,
                    3,
                    Duration.ZERO))
        .hasMessageContaining("lock timeout");
    assertThatThrownBy(
            () ->
                new OutboxProperties(
                    true,
                    "t",
                    "t",
                    1,
                    (short) 1,
                    Duration.ZERO,
                    1,
                    Duration.ZERO,
                    Duration.ZERO,
                    3,
                    Duration.ofMillis(200)))
        .hasMessageContaining("topic of their own");
  }
}
