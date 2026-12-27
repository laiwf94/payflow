package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.github.laiwf94.payflow.support.Containers;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/** The WAL relay against real Postgres, at wal_level=logical, and Redpanda. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class WalRelayTest {

  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired OutboxSignal signal;
  @Autowired OrderTransitions transitions;
  @Autowired OutboxWriter writer;
  @Autowired ObjectMapper json;

  private final MutableClock clock = new MutableClock(Instant.now());
  private final List<WalRelay> started = new ArrayList<>();
  private String topic;
  private String slot;

  @BeforeEach
  void setUp() throws Exception {
    Db.truncateAll(jdbc);
    topic = "wal-events-" + UUID.randomUUID();
    slot = "wal_test_" + UUID.randomUUID().toString().replace("-", "");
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
    started.forEach(WalRelay::stop);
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
                    || slotRow() == null);
  }

  private OutboxProperties outboxProps(Duration sendTimeout) {
    return new OutboxProperties(
        true,
        topic,
        topic + "-ops",
        3,
        (short) 1,
        Duration.ofMillis(10),
        7,
        sendTimeout,
        Duration.ofDays(7),
        3,
        Duration.ofMillis(200));
  }

  private WalRelayProperties props(int batchSize) {
    return new WalRelayProperties(
        WalRelayProperties.Mode.WAL,
        slot,
        "payflow_outbox",
        batchSize,
        Duration.ofMillis(5),
        Duration.ofSeconds(1),
        Duration.ofMillis(50));
  }

  /** What counts as sent for this test's slot. */
  private OutboxSent sent() {
    return new OutboxSent(jdbc, slot);
  }

  private OutboxRelay polling(KafkaTemplate<String, String> via) {
    return new OutboxRelay(
        jdbc,
        tx,
        via,
        outboxProps(Duration.ofSeconds(10)),
        new OutboxPartitions(jdbc, tx, outboxProps(Duration.ofSeconds(10)), sent()),
        signal,
        clock,
        CrashPoints.NONE,
        RelayListener.NONE,
        sent(),
        new SimpleMeterRegistry());
  }

  private WalRelay relay(
      KafkaTemplate<String, String> via,
      Duration sendTimeout,
      int batchSize,
      CrashPoints crash,
      RelayListener listener,
      SimpleMeterRegistry meters) {
    WalRelay r =
        new WalRelay(
            WalConnections.of(
                Containers.POSTGRES.getJdbcUrl(),
                Containers.POSTGRES.getUsername(),
                Containers.POSTGRES.getPassword()),
            tx,
            via,
            outboxProps(sendTimeout),
            props(batchSize),
            polling(via)::relayOnce,
            clock,
            crash,
            listener,
            sent(),
            meters);
    started.add(r);
    return r;
  }

  private WalRelay relay() {
    return relay(
        kafka,
        Duration.ofSeconds(10),
        50,
        CrashPoints.NONE,
        RelayListener.NONE,
        new SimpleMeterRegistry());
  }

  /** Writes {@code n} events for a new order through the real writer, one transaction each. */
  private Order eventsFor(int n) {
    Order o = Orders.pending("acme", clock.instant());
    transitions.create(o);
    for (int seq = 1; seq < n; seq++) {
      Order bumped = OutboxRelayTest.withVersion(o, seq);
      tx.executeWithoutResult(s -> writer.write("order.test", bumped, null, clock.instant()));
    }
    return o;
  }

  /** The slot's (active pid, confirmed position), or null if it doesn't exist. */
  private Map<String, Object> slotRow() {
    return jdbc
        .sql(
            """
            SELECT active_pid, (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint AS confirmed
            FROM pg_replication_slots WHERE slot_name = :slot
            """)
        .param("slot", slot)
        .query()
        .listOfRows()
        .stream()
        .findFirst()
        .orElse(null);
  }

  /** Waits until a relay streams the slot, and returns the streaming backend's pid. */
  private int streaming() {
    await()
        .atMost(Duration.ofSeconds(20))
        .until(() -> slotRow() != null && slotRow().get("active_pid") != null);
    return ((Number) slotRow().get("active_pid")).intValue();
  }

  private long confirmedLsn() {
    return ((Number) slotRow().get("confirmed")).longValue();
  }

  private List<ConsumerRecord<String, String>> consume(String from, int atLeast) {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.REDPANDA.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    List<ConsumerRecord<String, String>> out = new ArrayList<>();
    try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
      c.subscribe(List.of(from));
      long deadline = System.currentTimeMillis() + 30_000;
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
    return json.readTree(r.value()).get("seq").asLong();
  }

  private static String header(ConsumerRecord<String, String> r, String name) {
    return new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  /** Each order's sequence numbers in the order they first arrived, duplicates dropped. */
  private Map<String, List<Long>> firstSeen(List<ConsumerRecord<String, String>> records) {
    Map<String, Map<String, Long>> byOrder = new LinkedHashMap<>();
    for (ConsumerRecord<String, String> r : records) {
      byOrder
          .computeIfAbsent(r.key(), k -> new LinkedHashMap<>())
          .putIfAbsent(header(r, OutboxRelay.HEADER_EVENT_ID), seq(r));
    }
    Map<String, List<Long>> out = new HashMap<>();
    byOrder.forEach((k, v) -> out.put(k, List.copyOf(v.values())));
    return out;
  }

  private int marked() {
    return jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL")
        .query(Integer.class)
        .single();
  }

  @Test
  void publishesEachOrdersEventsInSequenceWithoutUpdatingTheOutbox() throws Exception {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    WalRelay r =
        relay(kafka, Duration.ofSeconds(10), 50, CrashPoints.NONE, RelayListener.NONE, meters);
    r.start();
    streaming();
    assertThat(r.isLeader()).isTrue();
    // Four writers at once, so the orders' transactions interleave in the log.
    List<Thread> writers = new ArrayList<>();
    for (int t = 0; t < 4; t++) {
      writers.add(
          Thread.ofPlatform()
              .start(
                  () -> {
                    for (int i = 0; i < 10; i++) {
                      eventsFor(5);
                    }
                  }));
    }
    for (Thread t : writers) {
      t.join();
    }
    List<ConsumerRecord<String, String>> records = consume(topic, 200);
    assertThat(records).hasSize(200);
    Map<String, List<Long>> perOrder = firstSeen(records);
    assertThat(perOrder).hasSize(40);
    perOrder.values().forEach(seqs -> assertThat(seqs).containsExactly(0L, 1L, 2L, 3L, 4L));
    for (ConsumerRecord<String, String> rec : records) {
      assertThat(header(rec, OutboxRelay.HEADER_CORRELATION_ID)).startsWith("corr-");
      assertThat(header(rec, OutboxRelay.HEADER_EVENT_TYPE)).startsWith("order.");
      assertThat(json.readTree(rec.value()).get("order_id").asString()).isEqualTo(rec.key());
    }
    // The payloads are the stored ones, byte for byte.
    Map<String, String> stored = new HashMap<>();
    jdbc.sql("SELECT event_id::text, payload::text FROM outbox")
        .query((rs, i) -> stored.put(rs.getString(1), rs.getString(2)))
        .list();
    for (ConsumerRecord<String, String> rec : records) {
      assertThat(rec.value()).isEqualTo(stored.get(header(rec, OutboxRelay.HEADER_EVENT_ID)));
    }
    assertThat(marked()).as("no outbox row was updated").isZero();
    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(
            () -> {
              assertThat(meters.get("payflow.outbox.published").counter().count()).isEqualTo(200);
              assertThat(meters.get("payflow.outbox.wal.lag").gauge().value()).isZero();
            });
    long confirmed = confirmedLsn();
    assertThat(confirmed).isPositive();
    // Idle, the relay still confirms what the server sends, so the slot holds nothing back.
    jdbc.sql("CREATE TABLE wal_noise AS SELECT generate_series(1, 1000) AS n").update();
    jdbc.sql("DROP TABLE wal_noise").update();
    await().atMost(Duration.ofSeconds(10)).until(() -> confirmedLsn() > confirmed);
  }

  /** Rows the recorded snapshot doesn't cover and nothing has marked, as the gauges count them. */
  private int unsent() {
    return jdbc.sql(
            "SELECT count(*) FROM ("
                + OutboxSent.unsentRows("outbox", "1", sent().snapshot())
                + ") u")
        .query(Integer.class)
        .single();
  }

  private OutboxRelay housekeeping(SimpleMeterRegistry meters) {
    return new OutboxRelay(
        jdbc,
        tx,
        kafka,
        outboxProps(Duration.ofSeconds(10)),
        new OutboxPartitions(jdbc, tx, outboxProps(Duration.ofSeconds(10)), sent()),
        signal,
        clock,
        CrashPoints.NONE,
        RelayListener.NONE,
        sent(),
        false,
        meters);
  }

  @Test
  void theRecordedSnapshotCoversWhatWasSentSoTheBacklogEmptiesWithoutMarkingRows() {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    OutboxRelay gauges = housekeeping(meters);
    WalRelay r = relay();
    r.start();
    streaming();
    Order a = eventsFor(3);
    Order b = eventsFor(4);
    consume(topic, 7);
    // The relay writes a marker once events have arrived, and records its snapshot once everything
    // before it is confirmed: within a second or two, with nothing else written.
    await().atMost(Duration.ofSeconds(10)).until(() -> unsent() == 0);
    assertThat(r.recorded()).isEqualTo(sent().snapshot());
    gauges.refreshBacklog();
    assertThat(meters.get("payflow.outbox.pending").gauge().value()).isZero();
    assertThat(meters.get("payflow.outbox.oldest.age").gauge().value()).isZero();
    assertThat(marked()).as("no outbox row was updated").isZero();
    assertThat(
            jdbc.sql("SELECT count(*) FROM outbox WHERE xid IS NULL").query(Integer.class).single())
        .isZero();

    // A replay of the range finds every event sent and waits for none.
    EventReplayStore store = new EventReplayStore(jdbc, sent());
    EventReplayStore.Replay replay =
        store.create(
            new EventReplayStore.NewReplay(
                topic + "-replay",
                clock.instant().minusSeconds(60),
                clock.instant().plusSeconds(60),
                10,
                0,
                "ops",
                "check",
                null),
            clock.instant());
    assertThat(store.events(replay, 0, 100))
        .hasSize(7)
        .allSatisfy(e -> assertThat(e.sent()).isTrue());

    // With the relay stopped, new events stay unsent and the gauges show them.
    r.stop();
    eventsFor(2);
    gauges.refreshBacklog();
    assertThat(meters.get("payflow.outbox.pending").gauge().value()).isEqualTo(2);
    assertThat(a.id()).isNotEqualTo(b.id());
  }

  @Test
  void switchingBackToPollingHandsTheSlotBackAndSendsOnlyWhatTheWalRelayDidNot() {
    WalRelay r = relay();
    r.start();
    streaming();
    eventsFor(3);
    eventsFor(3);
    await().atMost(Duration.ofSeconds(20)).until(() -> unsent() == 0);
    OutboxRelay polling = polling(kafka);
    polling.start();
    try {
      // While the WAL relay holds its lock, the polling relay publishes nothing.
      eventsFor(1);
      signal.wakeUp();
      await()
          .during(Duration.ofMillis(1500))
          .atMost(Duration.ofSeconds(3))
          .until(() -> marked() == 0 && sent().hasSlots());
      r.stop();
      eventsFor(2);
      signal.wakeUp();
      await().atMost(Duration.ofSeconds(20)).until(() -> !sent().hasSlots() && marked() == 9);
      assertThat(slotRow()).as("the slot is dropped").isNull();
      List<ConsumerRecord<String, String>> records = consume(topic, 9);
      // The event written while both ran may come from either relay, or both; nothing else twice.
      Set<String> ids = new java.util.HashSet<>();
      records.forEach(rec -> ids.add(header(rec, OutboxRelay.HEADER_EVENT_ID)));
      assertThat(ids).hasSize(9);
      assertThat(records).hasSizeBetween(9, 10);
    } finally {
      polling.stop();
    }
  }

  @Test
  void aSlotCreatedAgainDoesNotSendWhatTheOldSlotSent() {
    WalRelay first = relay();
    first.start();
    streaming();
    eventsFor(3);
    await().atMost(Duration.ofSeconds(20)).until(() -> unsent() == 0);
    first.stop();
    await()
        .atMost(Duration.ofSeconds(20))
        .until(
            () ->
                jdbc.sql(
                            """
                            SELECT count(pg_drop_replication_slot(slot_name))
                            FROM pg_replication_slots WHERE slot_name = :slot AND NOT active
                            """)
                        .param("slot", slot)
                        .query(Integer.class)
                        .single()
                    == 1);
    eventsFor(2);
    WalRelay second = relay();
    second.start();
    streaming();
    // Three marked as the old slot's, two drained the polling way.
    await().atMost(Duration.ofSeconds(20)).until(() -> marked() == 5);
    eventsFor(1);
    List<ConsumerRecord<String, String>> records = consume(topic, 6);
    assertThat(records).hasSize(6);
    assertThat(firstSeen(records).values().stream().mapToInt(List::size).sum()).isEqualTo(6);
  }

  @Test
  void aNewSessionResumesRightAfterTheLastConfirmedPosition() {
    WalRelay first = relay();
    first.start();
    streaming();
    Order a = eventsFor(3);
    await().atMost(Duration.ofSeconds(20)).until(() -> first.confirmed() > 0);
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> confirmedLsn() >= first.confirmed() && consume(topic, 3).size() == 3);
    first.stop();
    long before = confirmedLsn();
    // Written while no relay runs: the slot keeps them.
    Order b = eventsFor(2);
    WalRelay second = relay();
    second.start();
    streaming();
    List<ConsumerRecord<String, String>> records = consume(topic, 5);
    assertThat(records).as("each event exactly once").hasSize(5);
    Map<String, List<Long>> perOrder = firstSeen(records);
    assertThat(perOrder.get(a.id().toString())).containsExactly(0L, 1L, 2L);
    assertThat(perOrder.get(b.id().toString())).containsExactly(0L, 1L);
    await().atMost(Duration.ofSeconds(10)).until(() -> confirmedLsn() > before);
    assertThat(marked()).as("nothing was drained a second time").isZero();
  }

  @Test
  void aRelayThatDiesBeforeConfirmingSendsTheBatchAgainButSkipsNothing() {
    AtomicBoolean died = new AtomicBoolean();
    WalRelay r =
        relay(
            kafka,
            Duration.ofSeconds(10),
            50,
            p -> {
              if (p.equals("wal:sent") && died.compareAndSet(false, true)) {
                throw new IllegalStateException("process died before confirming");
              }
            },
            RelayListener.NONE,
            new SimpleMeterRegistry());
    r.start();
    streaming();
    long before = confirmedLsn();
    Order o = eventsFor(3);
    await().atMost(Duration.ofSeconds(20)).until(died::get);
    Order later = eventsFor(2);
    List<ConsumerRecord<String, String>> records = consume(topic, 6);
    assertThat(died).isTrue();
    // The first batch went out twice, at least its first event; nothing was lost.
    assertThat(records.size()).isGreaterThan(5);
    Map<String, List<Long>> perOrder = firstSeen(records);
    assertThat(perOrder.get(o.id().toString())).containsExactly(0L, 1L, 2L);
    assertThat(perOrder.get(later.id().toString())).containsExactly(0L, 1L);
    await().atMost(Duration.ofSeconds(10)).until(() -> confirmedLsn() > before);
  }

  @Test
  void onlyTheLockHolderRelaysAndAStandbyTakesOver() throws Exception {
    SimpleMeterRegistry standbyMeters = new SimpleMeterRegistry();
    WalRelay a = relay();
    a.start();
    streaming();
    WalRelay b =
        relay(
            kafka, Duration.ofSeconds(10), 50, CrashPoints.NONE, RelayListener.NONE, standbyMeters);
    b.start();
    Order first = eventsFor(3);
    assertThat(consume(topic, 3)).hasSize(3);
    assertThat(a.isLeader()).isTrue();
    assertThat(b.isLeader()).isFalse();
    assertThat(standbyMeters.get("payflow.outbox.wal.lag.bytes").gauge().value())
        .isGreaterThanOrEqualTo(0);
    a.stop();
    await().atMost(Duration.ofSeconds(20)).until(b::isLeader);
    Order second = eventsFor(2);
    List<ConsumerRecord<String, String>> records = consume(topic, 5);
    Map<String, List<Long>> perOrder = firstSeen(records);
    assertThat(perOrder.get(first.id().toString())).containsExactly(0L, 1L, 2L);
    assertThat(perOrder.get(second.id().toString())).containsExactly(0L, 1L);
  }

  @Test
  void losingTheFenceEndsTheSessionAndANewOneCarriesOn() {
    WalRelay r = relay();
    r.start();
    int pid = streaming();
    Order before = eventsFor(2);
    assertThat(consume(topic, 2)).hasSize(2);
    // The fence's session ends, as when its connection drops: the lock is free.
    jdbc.sql(
            """
            SELECT pg_terminate_backend(pid) FROM pg_stat_activity
            WHERE application_name = 'payflow-wal-relay-fence'
            """)
        .query()
        .listOfRows();
    await()
        .atMost(Duration.ofSeconds(20))
        .until(
            () -> {
              Object active = slotRow().get("active_pid");
              return active != null && ((Number) active).intValue() != pid;
            });
    Order after = eventsFor(3);
    Map<String, List<Long>> perOrder = firstSeen(consume(topic, 5));
    assertThat(perOrder.get(before.id().toString())).containsExactly(0L, 1L);
    assertThat(perOrder.get(after.id().toString())).containsExactly(0L, 1L, 2L);
  }

  @Test
  void eventsFromBeforeTheSlotArePublishedThePollingWayFirst() {
    Order old1 = eventsFor(3);
    Order old2 = eventsFor(2);
    WalRelay r = relay();
    r.start();
    streaming();
    await().atMost(Duration.ofSeconds(20)).until(() -> marked() == 5);
    Order fresh = eventsFor(2);
    Map<String, List<Long>> perOrder = firstSeen(consume(topic, 7));
    assertThat(perOrder.get(old1.id().toString())).containsExactly(0L, 1L, 2L);
    assertThat(perOrder.get(old2.id().toString())).containsExactly(0L, 1L);
    assertThat(perOrder.get(fresh.id().toString())).containsExactly(0L, 1L);
    assertThat(marked()).as("only the five from before the slot").isEqualTo(5);
    assertThat(
            jdbc.sql("SELECT drained_at IS NOT NULL FROM outbox_wal_slots WHERE slot = :slot")
                .param("slot", slot)
                .query(Boolean.class)
                .single())
        .isTrue();
  }

  @Test
  void theListenerHearsEveryEventAndOperatorEventsGoToTheirOwnTopic() {
    List<Long> heard = new CopyOnWriteArrayList<>();
    Set<Instant> oldest = ConcurrentHashMap.newKeySet();
    WalRelay r =
        relay(
            kafka,
            Duration.ofSeconds(10),
            2,
            CrashPoints.NONE,
            (ids, from, at) -> {
              heard.addAll(ids);
              oldest.add(from);
            },
            new SimpleMeterRegistry());
    r.start();
    streaming();
    Order o = eventsFor(3);
    UUID action = UUID.randomUUID();
    tx.execute(
        s ->
            writer.writeOps(
                "ops.action_taken",
                action,
                OutboxRelayTest.withVersion(o, 3),
                Map.of(
                    "action_id",
                    action,
                    "action",
                    "retry",
                    "operator",
                    "ops",
                    "reason",
                    "wal relay test",
                    "order_id",
                    o.id(),
                    "merchant_id",
                    o.merchantId(),
                    "expected_version",
                    2,
                    "version",
                    3,
                    "previous_state",
                    o.state(),
                    "state",
                    o.state()),
                null,
                clock.instant()));
    List<ConsumerRecord<String, String>> ops = consume(topic + "-ops", 1);
    assertThat(ops).hasSize(1);
    assertThat(ops.get(0).key()).isEqualTo(action.toString());
    assertThat(header(ops.get(0), OutboxRelay.HEADER_EVENT_TYPE)).isEqualTo("ops.action_taken");
    assertThat(consume(topic, 3)).hasSize(3);
    List<Long> ids = jdbc.sql("SELECT id FROM outbox ORDER BY id").query(Long.class).list();
    await().atMost(Duration.ofSeconds(10)).until(() -> heard.size() == 4);
    assertThat(heard).containsExactlyElementsOf(ids);
    Instant created = jdbc.sql("SELECT min(created_at) FROM outbox").query(Instant.class).single();
    assertThat(oldest).allSatisfy(t -> assertThat(t).isAfterOrEqualTo(created));
    assertThat(oldest).contains(created);
  }

  @Test
  void whenKafkaIsDownNothingIsConfirmedAndTheLagShows() {
    WalRelay prepare = relay();
    prepare.start();
    streaming();
    prepare.stop();

    Map<String, Object> cfg = new HashMap<>();
    cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:1");
    cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    cfg.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 300);
    DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(cfg);
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    try {
      Order o = eventsFor(3);
      long written =
          jdbc.sql("SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint")
              .query(Long.class)
              .single();
      clock.advance(Duration.ofSeconds(60));
      WalRelay down =
          relay(
              new KafkaTemplate<>(factory),
              Duration.ofSeconds(1),
              50,
              CrashPoints.NONE,
              RelayListener.NONE,
              meters);
      down.start();
      await()
          .atMost(Duration.ofSeconds(20))
          .untilAsserted(
              () -> {
                assertThat(meters.get("payflow.outbox.wal.lag").gauge().value())
                    .isGreaterThanOrEqualTo(30);
                assertThat(meters.get("payflow.outbox.wal.lag.bytes").gauge().value()).isPositive();
              });
      down.stop();
      // The server may have been told it can forget log ahead of these events, never past them.
      assertThat(confirmedLsn()).isLessThan(written);
      assertThat(meters.get("payflow.outbox.published").counter().count()).isZero();

      // Nothing was lost: a relay that can reach Kafka sends it all.
      relay().start();
      assertThat(firstSeen(consume(topic, 3)).get(o.id().toString())).containsExactly(0L, 1L, 2L);
    } finally {
      factory.destroy();
    }
  }

  @Test
  void aMissingPublicationOrAForeignSlotIsRefused() throws Exception {
    WalRelay r =
        new WalRelay(
            WalConnections.of(
                Containers.POSTGRES.getJdbcUrl(),
                Containers.POSTGRES.getUsername(),
                Containers.POSTGRES.getPassword()),
            tx,
            kafka,
            outboxProps(Duration.ofSeconds(10)),
            new WalRelayProperties(
                WalRelayProperties.Mode.WAL,
                slot,
                "no_such_publication",
                10,
                Duration.ofMillis(5),
                Duration.ofSeconds(1),
                Duration.ofMillis(50)),
            () -> 0,
            clock,
            CrashPoints.NONE,
            RelayListener.NONE,
            sent(),
            new SimpleMeterRegistry());
    assertThatThrownBy(r::session).hasMessageContaining("publication no_such_publication");
    assertThat(r.isLeader()).isFalse();

    jdbc.sql("SELECT pg_create_logical_replication_slot(:slot, 'test_decoding')")
        .param("slot", slot)
        .query()
        .listOfRows();
    WalRelay foreign = relay();
    assertThatThrownBy(foreign::session).hasMessageContaining("test_decoding, not pgoutput");
  }

  @Test
  void thePollingRelayOnlyKeepsHouseWhileTheWalRelayPublishes() {
    OutboxRelay housekeeping =
        new OutboxRelay(
            jdbc,
            tx,
            kafka,
            outboxProps(Duration.ofSeconds(10)),
            new OutboxPartitions(jdbc, tx, outboxProps(Duration.ofSeconds(10)), sent()),
            signal,
            clock,
            CrashPoints.NONE,
            RelayListener.NONE,
            sent(),
            false,
            new SimpleMeterRegistry());
    housekeeping.start();
    try {
      eventsFor(2);
      signal.wakeUp();
      await()
          .during(Duration.ofMillis(500))
          .atMost(Duration.ofSeconds(2))
          .until(() -> marked() == 0);
    } finally {
      housekeeping.stop();
    }
  }

  @Test
  void startsOnlyInWalModeWithTheOutboxEnabled() {
    WalRelayProperties polling =
        new WalRelayProperties(
            WalRelayProperties.Mode.POLLING,
            slot,
            "payflow_outbox",
            10,
            Duration.ofMillis(5),
            Duration.ofSeconds(1),
            Duration.ofMillis(50));
    WalRelay r =
        new WalRelay(
            replication -> {
              throw new AssertionError("no connection is opened");
            },
            tx,
            kafka,
            outboxProps(Duration.ofSeconds(10)),
            polling,
            () -> 0,
            clock,
            CrashPoints.NONE,
            RelayListener.NONE,
            sent(),
            new SimpleMeterRegistry());
    r.start();
    assertThat(r.isRunning()).isFalse();
    r.stop();
  }

  @Test
  void propertiesAreValidated() {
    assertThat(
            new WalRelayProperties(
                    WalRelayProperties.Mode.WAL,
                    "payflow_outbox",
                    "payflow_outbox",
                    500,
                    Duration.ofMillis(10),
                    Duration.ofSeconds(10),
                    Duration.ofSeconds(1))
                .mode())
        .isEqualTo(WalRelayProperties.Mode.WAL);
    record Bad(String slot, String publication, int batch, long idle, long status, long retry) {
      WalRelayProperties build() {
        return new WalRelayProperties(
            WalRelayProperties.Mode.WAL,
            slot,
            publication,
            batch,
            Duration.ofMillis(idle),
            Duration.ofMillis(status),
            Duration.ofMillis(retry));
      }
    }
    Map<Bad, String> cases = new LinkedHashMap<>();
    cases.put(new Bad("Payflow", "p", 1, 10, 1000, 100), "slot");
    cases.put(new Bad("p;drop", "p", 1, 10, 1000, 100), "slot");
    cases.put(new Bad("p", "p-x", 1, 10, 1000, 100), "publication");
    cases.put(new Bad("p", "p", 0, 10, 1000, 100), "batch size");
    cases.put(new Bad("p", "p", 10_001, 10, 1000, 100), "batch size");
    cases.put(new Bad("p", "p", 1, 0, 1000, 100), "idle wait");
    cases.put(new Bad("p", "p", 1, 2000, 1000, 100), "idle wait");
    cases.put(new Bad("p", "p", 1, 10, 50, 100), "status interval");
    cases.put(new Bad("p", "p", 1, 10, 61_000, 100), "status interval");
    cases.put(new Bad("p", "p", 1, 10, 1000, 5), "retry interval");
    cases.put(new Bad("p", "p", 1, 10, 1000, 61_000), "retry interval");
    cases.forEach(
        (bad, message) ->
            assertThatThrownBy(bad::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message));
  }
}
