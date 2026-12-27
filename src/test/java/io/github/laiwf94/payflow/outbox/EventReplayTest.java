package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.outbox.EventReplayStore.Claimed;
import io.github.laiwf94.payflow.outbox.EventReplayStore.NewReplay;
import io.github.laiwf94.payflow.outbox.EventReplayStore.Replay;
import io.github.laiwf94.payflow.outbox.EventReplayStore.State;
import io.github.laiwf94.payflow.outbox.EventReplayer.Step;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.github.laiwf94.payflow.support.Containers;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/**
 * Event replays against real Postgres and Redpanda: the range, the order, the headers, the pace,
 * the stop in front of the live stream, and the cursor that a replayer taking over or a resume goes
 * on from.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class EventReplayTest {

  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired KafkaAdmin admin;
  @Autowired OutboxSignal signal;
  @Autowired OrderTransitions transitions;
  @Autowired OutboxWriter writer;
  @Autowired ObjectMapper json;

  /** Events are written three hours ago, so a range ending before now has settled. */
  private final MutableClock clock =
      new MutableClock(Instant.now().minus(3, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MILLIS));

  private String live;
  private EventReplayStore store;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    live = "test-live-" + UUID.randomUUID();
    store = new EventReplayStore(jdbc, new OutboxSent(jdbc, "payflow_outbox"));
  }

  private OutboxProperties outbox() {
    return new OutboxProperties(
        true,
        live,
        live + "-ops",
        3,
        (short) 1,
        Duration.ofMillis(10),
        100,
        Duration.ofSeconds(10),
        Duration.ofDays(7),
        3,
        Duration.ofMillis(200));
  }

  private static ReplayProperties props(boolean enabled) {
    return new ReplayProperties(
        enabled, Duration.ofMillis(10), Duration.ofSeconds(30), 500, 5000, Duration.ofMinutes(1));
  }

  private EventReplayer replayer(CrashPoints crash, boolean enabled) {
    return new EventReplayer(
        store,
        kafka,
        ReplayTopics.kafka(admin, outbox()),
        props(enabled),
        outbox(),
        clock,
        crash,
        new SimpleMeterRegistry());
  }

  private EventReplays replays() {
    return new EventReplays(store, outbox(), props(false), clock);
  }

  private OutboxRelay relay() {
    return relay(clock);
  }

  private OutboxRelay relay(Clock on) {
    return new OutboxRelay(
        jdbc,
        tx,
        kafka,
        outbox(),
        new OutboxPartitions(jdbc, tx, outbox(), new OutboxSent(jdbc, "payflow_outbox")),
        signal,
        on,
        CrashPoints.NONE,
        RelayListener.NONE,
        new OutboxSent(jdbc, "payflow_outbox"),
        new SimpleMeterRegistry());
  }

  private void publishAll() {
    OutboxRelay relay = relay();
    while (relay.relayOnce() > 0) {}
  }

  /** A new order: its {@code order.created} event, through the real writer. */
  private Order order() {
    Order o = Orders.pending("acme", clock.instant());
    transitions.create(o);
    return o;
  }

  /** One more event for {@code o}, at sequence {@code seq}, a millisecond after the last. */
  private void event(Order o, long seq) {
    clock.advance(Duration.ofMillis(1));
    Order bumped = withVersion(o, seq);
    tx.executeWithoutResult(s -> writer.write("order.test", bumped, null, clock.instant()));
  }

  private Replay replay(String topic, Instant from, Instant to, int rate) {
    return store.create(
        new NewReplay(topic, from, to, rate, 0, "ops", "rebuild a projection", "req-1"),
        clock.instant());
  }

  private static String topic() {
    return "test-replay-" + UUID.randomUUID();
  }

  /** Runs {@code claimed} step by step until it is completed or stopped; every step taken. */
  private static List<Step> drain(EventReplayer r, Claimed claimed) {
    List<Step> steps = new ArrayList<>();
    for (int i = 0; i < 10_000; i++) {
      Step s = r.step(claimed);
      steps.add(s);
      if (s instanceof Step.Completed || s instanceof Step.Stopped || s instanceof Step.Waiting) {
        return steps;
      }
    }
    throw new AssertionError("the replay never finished: " + steps.getLast());
  }

  private List<String> outboxEventIds(Instant from, Instant to) {
    return jdbc.sql(
            "SELECT event_id::text FROM outbox WHERE created_at >= :from AND created_at < :to"
                + " AND event_type NOT LIKE 'ops.%' ORDER BY id")
        .param("from", from.atOffset(ZoneOffset.UTC))
        .param("to", to.atOffset(ZoneOffset.UTC))
        .query(String.class)
        .list();
  }

  @Test
  void aReplaySendsTheOrderEventsOfItsRangeInOrderIntoItsOwnTopic() throws Exception {
    Order early = order();
    clock.advance(Duration.ofSeconds(10));
    Instant from = clock.instant();
    Order a = order();
    Order b = order();
    for (long seq = 1; seq <= 6; seq++) {
      event(a, seq);
      event(b, seq);
    }
    // An operator event inside the range: it belongs to the operator topic and is never replayed.
    tx.executeWithoutResult(
        s ->
            writer.writeOps(
                "ops.test",
                UUID.randomUUID(),
                a,
                Map.of("action", "retry"),
                null,
                clock.instant()));
    clock.advance(Duration.ofSeconds(10));
    Instant to = clock.instant();
    event(early, 1);
    event(a, 7);
    publishAll();
    clock.advance(Duration.ofHours(2));

    String topic = topic();
    Replay created = replay(topic, from, to, 1000);
    EventReplayer replayer = replayer(CrashPoints.NONE, false);
    Claimed claimed = replayer.claim().orElseThrow();
    assertThat(claimed.replay().id()).isEqualTo(created.id());
    assertThat(replayer.claim()).as("one replayer at a time").isEmpty();
    List<Step> steps = drain(replayer, claimed);
    assertThat(steps).last().isInstanceOf(Step.Completed.class);

    List<String> expected = outboxEventIds(from, to);
    assertThat(expected).hasSize(2 + 12);
    List<ConsumerRecord<String, String>> got = consume(topic, expected.size());
    assertThat(got)
        .extracting(r -> header(r, "event-id"))
        .containsExactlyInAnyOrderElementsOf(expected);
    // Per order, the events arrive in the order they happened, keyed like the live stream.
    Map<String, List<Long>> seqs = new HashMap<>();
    for (ConsumerRecord<String, String> r : got) {
      assertThat(header(r, "replay-id")).isEqualTo(created.id().toString());
      assertThat(header(r, "event-type")).isIn("order.created", "order.test");
      assertThat(header(r, "correlation-id")).isNotBlank();
      seqs.computeIfAbsent(r.key(), k -> new ArrayList<>())
          .add(json.readTree(r.value()).get("seq").asLong());
    }
    assertThat(seqs).containsOnlyKeys(a.id().toString(), b.id().toString());
    assertThat(seqs.get(a.id().toString())).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L);
    assertThat(seqs.get(b.id().toString())).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L);

    Replay done = store.find(created.id()).orElseThrow();
    assertThat(done.state()).isEqualTo(State.COMPLETED);
    assertThat(done.replayed()).isEqualTo(14);
    assertThat(done.finishedAt()).isEqualTo(clock.instant().truncatedTo(ChronoUnit.MICROS));
    assertThat(done.leaseUntil()).isNull();
    long lastId =
        jdbc.sql("SELECT id FROM outbox WHERE event_id = CAST(:e AS uuid)")
            .param("e", expected.getLast())
            .query(Long.class)
            .single();
    assertThat(done.cursor()).isEqualTo(lastId);
    // The live topic was never written: nothing in the test published to it but the relay.
    assertThat(replayer.claim()).isEmpty();
  }

  @Test
  void aReplayStopsInFrontOfAnEventTheRelayHasNotSentAndGoesOnOnceItIs() throws Exception {
    Instant from = clock.instant();
    Order a = order();
    event(a, 1);
    publishAll();
    Order b = order();
    event(a, 2);
    clock.advance(Duration.ofSeconds(1));
    Instant to = clock.instant();
    clock.advance(Duration.ofMinutes(5));

    String topic = topic();
    replay(topic, from, to, 1000);
    EventReplayer replayer = replayer(CrashPoints.NONE, false);
    Claimed claimed = replayer.claim().orElseThrow();
    List<Step> steps = drain(replayer, claimed);
    assertThat(steps.getFirst()).isEqualTo(new Step.Sent(2));
    assertThat(steps.getLast()).isInstanceOf(Step.Waiting.class);
    assertThat(((Step.Waiting) steps.getLast()).why()).contains("isn't sent yet");
    // Still waiting while it isn't: the cursor doesn't move past it.
    assertThat(replayer.step(claimed)).isInstanceOf(Step.Waiting.class);
    assertThat(store.find(claimed.replay().id()).orElseThrow().replayed()).isEqualTo(2);

    publishAll();
    assertThat(replayer.step(claimed)).isEqualTo(new Step.Sent(2));
    assertThat(replayer.step(claimed)).isInstanceOf(Step.Completed.class);
    List<ConsumerRecord<String, String>> got = consume(topic, 4);
    assertThat(got)
        .extracting(r -> header(r, "event-id"))
        .containsExactlyInAnyOrderElementsOf(outboxEventIds(from, to));
    assertThat(got).extracting(ConsumerRecord::key).contains(b.id().toString());
  }

  @Test
  void aReplayWaitsUntilItsRangeHasSettled() {
    Instant from = clock.instant();
    Order a = order();
    event(a, 1);
    publishAll();
    clock.advance(Duration.ofSeconds(1));
    Instant to = clock.instant();
    clock.advance(Duration.ofSeconds(30));

    replay(topic(), from, to, 1000);
    EventReplayer replayer = replayer(CrashPoints.NONE, false);
    Claimed claimed = replayer.claim().orElseThrow();
    Step s = replayer.step(claimed);
    assertThat(s).isInstanceOf(Step.Waiting.class);
    assertThat(((Step.Waiting) s).why()).contains("the range ends at " + to);
    // Waiting renews the lease, so no other replayer takes it meanwhile.
    clock.advance(Duration.ofSeconds(31));
    assertThat(replayer.step(claimed)).isInstanceOf(Step.Sent.class);
    assertThat(replayer.step(claimed)).isInstanceOf(Step.Completed.class);
  }

  @Test
  void aReplayerThatDiesMidReplayIsTakenOverFromTheCursorWithNothingMissed() throws Exception {
    Instant from = clock.instant();
    List<Order> orders = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      orders.add(order());
    }
    for (long seq = 1; seq <= 5; seq++) {
      for (Order o : orders) {
        event(o, seq);
      }
    }
    clock.advance(Duration.ofSeconds(1));
    Instant to = clock.instant();
    publishAll();
    clock.advance(Duration.ofMinutes(5));

    String topic = topic();
    // 20 a second: batches of 2.
    Replay created = replay(topic, from, to, 20);
    AtomicInteger sends = new AtomicInteger();
    CrashPoints dieOnThird =
        point -> {
          if (point.equals("replay:sent") && sends.incrementAndGet() == 3) {
            throw new IllegalStateException("killed after Kafka acknowledged batch 3");
          }
        };
    EventReplayer first = replayer(dieOnThird, false);
    Claimed claimed = first.claim().orElseThrow();
    assertThat(first.step(claimed)).isEqualTo(new Step.Sent(2));
    assertThat(first.step(claimed)).isEqualTo(new Step.Sent(2));
    assertThatThrownBy(() -> first.step(claimed)).hasMessageContaining("killed");
    Replay mid = store.find(created.id()).orElseThrow();
    assertThat(mid.replayed()).isEqualTo(4);
    assertThat(mid.leasedAt(clock.instant())).isTrue();

    EventReplayer second = replayer(CrashPoints.NONE, false);
    assertThat(second.claim()).as("the dead replayer's lease is still live").isEmpty();
    clock.advance(Duration.ofSeconds(31));
    Claimed taken = second.claim().orElseThrow();
    assertThat(taken.replay().cursor()).isEqualTo(mid.cursor());
    assertThat(drain(second, taken)).last().isInstanceOf(Step.Completed.class);
    // The first replayer's lease is gone: it can't move the cursor any more.
    assertThat(first.step(claimed)).isInstanceOf(Step.Stopped.class);

    List<String> expected = outboxEventIds(from, to);
    // Batch 3 went out twice, at least once like the live stream; nothing is missing.
    List<ConsumerRecord<String, String>> got = consume(topic, expected.size() + 2);
    assertThat(got).hasSize(expected.size() + 2);
    LinkedHashSet<String> firstSeen = new LinkedHashSet<>();
    got.forEach(r -> firstSeen.add(header(r, "event-id")));
    assertThat(firstSeen).containsExactlyInAnyOrderElementsOf(expected);
    // Deduplicated by event id, each order's events are still in order.
    Map<String, List<Long>> seqs = new LinkedHashMap<>();
    Map<String, Boolean> seen = new HashMap<>();
    for (ConsumerRecord<String, String> r : got) {
      if (seen.putIfAbsent(header(r, "event-id"), true) == null) {
        seqs.computeIfAbsent(r.key(), k -> new ArrayList<>())
            .add(json.readTree(r.value()).get("seq").asLong());
      }
    }
    assertThat(seqs.values()).allSatisfy(s -> assertThat(s).isSorted().hasSize(6));
    Replay done = store.find(created.id()).orElseThrow();
    assertThat(done.state()).isEqualTo(State.COMPLETED);
    assertThat(done.replayed()).isEqualTo(expected.size());
  }

  @Test
  void pausingStopsAReplayWhereItIsAndResumingGoesOnFromItsCursor() throws Exception {
    Instant from = clock.instant();
    Order a = order();
    for (long seq = 1; seq <= 5; seq++) {
      event(a, seq);
    }
    clock.advance(Duration.ofSeconds(1));
    Instant to = clock.instant();
    publishAll();
    clock.advance(Duration.ofMinutes(5));

    String topic = topic();
    EventReplays replays = replays();
    Replay created = replay(topic, from, to, 20);
    EventReplayer replayer = replayer(CrashPoints.NONE, false);
    Claimed claimed = replayer.claim().orElseThrow();
    assertThat(replayer.step(claimed)).isEqualTo(new Step.Sent(2));

    EventReplays.Outcome paused = replays.pause(created.id(), "ops2");
    assertThat(paused).isInstanceOf(EventReplays.Outcome.Done.class);
    Replay p = ((EventReplays.Outcome.Done) paused).replay();
    assertThat(p.state()).isEqualTo(State.PAUSED);
    assertThat(p.updatedBy()).isEqualTo("ops2");
    // The replayer sees the pause before it sends another batch, and lets go.
    Step stopped = replayer.step(claimed);
    assertThat(stopped).isEqualTo(new Step.Stopped("the replay is paused"));
    Replay afterPause = store.find(created.id()).orElseThrow();
    assertThat(afterPause.replayed()).isEqualTo(2);
    assertThat(afterPause.leaseUntil()).isNull();
    assertThat(replayer.claim()).as("a paused replay isn't claimed").isEmpty();
    assertThat(replays.pause(created.id(), "ops"))
        .isEqualTo(
            new EventReplays.Outcome.Refused(
                EventReplays.Problem.WRONG_STATE, "the replay is paused; it can't be made paused"));

    assertThat(replays.resume(created.id(), "ops")).isInstanceOf(EventReplays.Outcome.Done.class);
    Claimed resumed = replayer.claim().orElseThrow();
    assertThat(resumed.replay().cursor()).isEqualTo(afterPause.cursor());
    assertThat(drain(replayer, resumed)).last().isInstanceOf(Step.Completed.class);
    List<ConsumerRecord<String, String>> got = consume(topic, 6);
    assertThat(got)
        .extracting(r -> header(r, "event-id"))
        .containsExactlyElementsOf(outboxEventIds(from, to));

    assertThat(replays.cancel(created.id(), "ops"))
        .isEqualTo(
            new EventReplays.Outcome.Refused(
                EventReplays.Problem.WRONG_STATE,
                "the replay is completed; it can't be made cancelled"));
    UUID missing = UUID.randomUUID();
    assertThat(replays.resume(missing, "ops"))
        .isEqualTo(
            new EventReplays.Outcome.Refused(
                EventReplays.Problem.NOT_FOUND, "no event replay " + missing));
  }

  @Test
  void aCancelledReplayIsFinishedAndNoReplayerTakesItAgain() {
    Instant from = clock.instant();
    event(order(), 1);
    clock.advance(Duration.ofSeconds(1));
    Instant to = clock.instant();
    publishAll();
    clock.advance(Duration.ofMinutes(5));
    Replay created = replay(topic(), from, to, 20);
    EventReplayer replayer = replayer(CrashPoints.NONE, false);
    Claimed claimed = replayer.claim().orElseThrow();

    EventReplays.Outcome cancelled = replays().cancel(created.id(), "ops");
    Replay c = ((EventReplays.Outcome.Done) cancelled).replay();
    assertThat(c.state()).isEqualTo(State.CANCELLED);
    assertThat(c.finishedAt()).isNotNull();
    assertThat(c.leaseUntil()).isNull();
    assertThat(replayer.step(claimed)).isInstanceOf(Step.Stopped.class);
    assertThat(replayer.claim()).isEmpty();
    assertThat(store.find(created.id()).orElseThrow().replayed()).isZero();
  }

  @Test
  void theBackgroundReplayerKeepsToTheRate() throws Exception {
    Instant from = clock.instant();
    List<Order> orders = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      orders.add(order());
    }
    for (long seq = 1; seq < 30; seq++) {
      for (Order o : orders) {
        event(o, seq);
      }
    }
    clock.advance(Duration.ofSeconds(1));
    Instant to = clock.instant();
    publishAll();
    clock.advance(Duration.ofMinutes(5));
    assertThat(outboxEventIds(from, to)).hasSize(300);

    String topic = topic();
    Replay slow = replay(topic, from, to, 100);
    EventReplayer replayer = replayer(CrashPoints.NONE, true);
    long started = System.nanoTime();
    replayer.start();
    try {
      Replay done = awaitFinished(slow.id(), Duration.ofSeconds(30));
      Duration took = Duration.ofNanos(System.nanoTime() - started);
      assertThat(done.state()).isEqualTo(State.COMPLETED);
      assertThat(done.replayed()).isEqualTo(300);
      // 300 events at 100 a second: three seconds, never less.
      assertThat(took).isGreaterThanOrEqualTo(Duration.ofSeconds(3));
      assertThat(took).isLessThan(Duration.ofSeconds(15));
      assertThat(consume(topic, 300)).hasSize(300);

      // The same range at 3,000 a second is ten times faster or more.
      String fast = topic();
      Replay quick = replay(fast, from, to, 3000);
      long again = System.nanoTime();
      assertThat(awaitFinished(quick.id(), Duration.ofSeconds(30)).replayed()).isEqualTo(300);
      assertThat(Duration.ofNanos(System.nanoTime() - again)).isLessThan(Duration.ofSeconds(2));
    } finally {
      replayer.stop();
    }
    assertThat(replayer.isRunning()).isFalse();
  }

  @Test
  void aStoppingReplayerHandsItsReplayBackAtOnce() throws Exception {
    Instant from = clock.instant();
    Order a = order();
    for (long seq = 1; seq < 100; seq++) {
      event(a, seq);
    }
    clock.advance(Duration.ofSeconds(1));
    Instant to = clock.instant();
    publishAll();
    clock.advance(Duration.ofMinutes(5));

    // Ten a second: the hundred events take ten seconds, so the stop lands mid-replay.
    Replay created = replay(topic(), from, to, 10);
    EventReplayer replayer = replayer(CrashPoints.NONE, true);
    replayer.start();
    long deadline = System.currentTimeMillis() + 20_000;
    while (store.find(created.id()).orElseThrow().replayed() == 0
        && System.currentTimeMillis() < deadline) {
      Thread.sleep(20);
    }
    replayer.stop();
    Replay after = store.find(created.id()).orElseThrow();
    assertThat(after.state()).isEqualTo(State.RUNNING);
    assertThat(after.replayed()).isBetween(1L, 99L);
    assertThat(after.leaseUntil()).as("handed back, not left to run out").isNull();
    Optional<Claimed> next = replayer(CrashPoints.NONE, false).claim();
    assertThat(next).isPresent();
    assertThat(next.get().replay().cursor()).isEqualTo(after.cursor());
  }

  @Test
  void cleanupKeepsDefaultPartitionEventsAnUnfinishedReplayCovers() {
    Instant longAgo = Instant.now().minus(Duration.ofDays(400)).truncatedTo(ChronoUnit.MILLIS);
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, created_at, published_at)
            VALUES (gen_random_uuid(), gen_random_uuid(), 1, 'order.test', '{}', 'corr', :at, :at)
            """)
        .param("at", longAgo.atOffset(ZoneOffset.UTC))
        .update();
    Replay covering =
        store.create(
            new NewReplay(
                topic(),
                longAgo.minusSeconds(1),
                longAgo.plusSeconds(1),
                10,
                0,
                "ops",
                "old range",
                null),
            Instant.now());
    // On the real clock, for the retention cutoff.
    OutboxRelay relay = relay(Clock.systemUTC());
    assertThat(relay.cleanup()).isZero();
    store.transition(
        covering.id(), EnumSet.of(State.RUNNING), State.CANCELLED, "ops", Instant.now());
    assertThat(relay.cleanup()).isEqualTo(1);
  }

  private Replay awaitFinished(UUID id, Duration within) throws InterruptedException {
    long deadline = System.nanoTime() + within.toNanos();
    while (System.nanoTime() < deadline) {
      Replay r = store.find(id).orElseThrow();
      if (r.state().finished()) {
        return r;
      }
      Thread.sleep(10);
    }
    throw new AssertionError("replay " + id + " didn't finish in " + within);
  }

  private static List<ConsumerRecord<String, String>> consume(String topic, int atLeast) {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.REDPANDA.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    List<ConsumerRecord<String, String>> out = new ArrayList<>();
    try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
      c.subscribe(List.of(topic));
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

  private static String header(ConsumerRecord<String, String> r, String name) {
    return new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  private static Order withVersion(Order o, long v) {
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
}
