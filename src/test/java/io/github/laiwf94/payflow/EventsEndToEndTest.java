package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.SettlementType;
import io.github.laiwf94.payflow.sim.SimulatorApplication;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.EventContract;
import io.github.laiwf94.payflow.support.LogScan;
import io.github.laiwf94.payflow.support.TestKeys;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Week 10's events and reconciliation end to end, on the packaged jar in a child process with the
 * WAL relay, against a Postgres and a Redpanda of its own (Redpanda is paused part way through):
 *
 * <ol>
 *   <li>A week of order events is replayed through the operator API into a topic of its own, at a
 *       throttled rate, paused and resumed half way, and a consumer group that never saw the live
 *       stream reads exactly the week's events, each once, each order's in sequence, byte for byte
 *       what the live stream carried.
 *   <li>The process is killed with SIGKILL while the WAL relay holds a batch Kafka hasn't
 *       acknowledged. The next process resumes from the last position the relay confirmed: nothing
 *       confirmed is sent twice, nothing is lost, and each order's events stay in sequence.
 *   <li>The provider's settlement report books one of yesterday's captures short. The next
 *       process's reconciler finds exactly that mismatch, an operator resolves it through the
 *       operator API, and the open findings gauge falls back to zero.
 * </ol>
 *
 * <p>The week is the real events of orders the service ran, given new order and event ids and dated
 * across the last seven days: the service can only write events at the present time, and a replay
 * selects by the time an event was written. They go through the WAL relay like any others.
 */
class EventsEndToEndTest {

  private static final String SIM_KEY = "events-e2e-simulator-key-0123";
  private static final String SLOT = "payflow_outbox";
  private static final int BATCH = 100;

  static {
    LogScan.secret(SIM_KEY);
  }

  private final ObjectMapper json = JsonMapper.builder().build();
  private final String live = "e2e-live-" + UUID.randomUUID();
  private final List<ConsumerRecord<String, String>> liveRecords = new ArrayList<>();

  private PostgreSQLContainer postgres;
  private RedpandaContainer redpanda;
  private JdbcClient jdbc;
  private ConfigurableApplicationContext simulators;
  private Process app;
  private int appPort;
  private int managementPort;
  private Thread collector;
  private volatile boolean collecting;

  @BeforeEach
  void start() {
    postgres =
        new PostgreSQLContainer(DockerImageName.parse("postgres:17.10-alpine"))
            .withDatabaseName("payflow")
            .withUsername("payflow")
            .withPassword("payflow")
            .withCommand("postgres", "-c", "wal_level=logical", "-c", "max_connections=100");
    redpanda = new RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v25.2.9");
    postgres.start();
    redpanda.start();
    jdbc =
        JdbcClient.create(
            new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
    simulators =
        SimulatorApplication.start("--server.port=0", "--payflow.simulator.key=" + SIM_KEY);
  }

  @AfterEach
  void stop() throws InterruptedException {
    collecting = false;
    if (collector != null) {
      collector.join(10_000);
    }
    if (app != null) {
      app.destroyForcibly();
      app.waitFor(10, TimeUnit.SECONDS);
    }
    simulators.close();
    unpause();
    redpanda.stop();
    postgres.stop();
  }

  @Test
  void aWeekIsReplayedTheRelaySurvivesAKillAndAMismatchIsResolved() throws Exception {
    PaymentProviderSimulator payments = simulators.getBean(PaymentProviderSimulator.class);
    appPort = freePort();
    managementPort = freePort();
    Path firstLog = log("first");
    startApp(firstLog, "--payflow.reconciliation.enabled=false");
    assertThat(Files.readString(firstLog)).contains("created replication slot " + SLOT);
    startCollector();

    // Real orders, run by the saga and published by the WAL relay. Their events are the templates
    // for the week and for the burst below; the first is the one the provider will settle short.
    // The provider books them yesterday, and payflow's captures are moved to yesterday below, so
    // the
    // reconciler has a finished day to compare: a day is only due once it has ended.
    payments.useClock(Clock.offset(Clock.systemUTC(), Duration.ofDays(-1)));
    Api api = new Api(appPort, TestKeys.ACME);
    List<String> orders = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      orders.add(api.post("/v1/orders", Api.orderBody()).json().get("id").asString());
    }
    await()
        .atMost(Duration.ofSeconds(60))
        .until(() -> orders.stream().allMatch(id -> "COMPLETED".equals(state(id))));
    for (String id : orders) {
      assertThat(
              jdbc.sql(
                      "UPDATE payments SET captured_at = captured_at - interval '1 day'"
                          + " WHERE order_id = :id AND captured_at IS NOT NULL")
                  .param("id", UUID.fromString(id))
                  .update())
          .isEqualTo(1);
    }
    List<List<Template>> templates = new ArrayList<>();
    for (String id : orders) {
      templates.add(templates(id));
    }
    assertThat(templates).allSatisfy(t -> assertThat(t).hasSizeGreaterThanOrEqualTo(5));

    // 1. A week of events, then a replay of it into a fresh consumer group.
    Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    List<UUID> outside = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      // Older than the replay window: published, but no replay can reach back to them.
      outside.addAll(seed(templates.get(i), now.minus(Duration.ofHours(7 * 24 + 2 + i))));
    }
    int slots = 0;
    for (long hoursAgo = 166; hoursAgo >= 1; hoursAgo -= 3) {
      for (int k = 0; k < 4; k++) {
        seed(
            templates.get(k % templates.size()),
            now.minus(Duration.ofHours(hoursAgo)).plusSeconds(k));
      }
      slots++;
    }
    assertThat(slots).isEqualTo(56);
    Api ops = new Api(managementPort, TestKeys.OPERATOR);
    // The window's start moves on with the clock: a minute inside it is still inside when asked.
    Instant from =
        Instant.parse(ops.get("/ops/event-replays").json().get("window_start").asString())
            .plus(Duration.ofMinutes(1));
    Instant to = Instant.now().minusSeconds(1);
    List<String> week = eventIds(from, to);
    // 56 slots of 4 seeded orders and the 6 real ones, every event of each.
    assertThat(week).hasSizeGreaterThanOrEqualTo((56 * 4 + 6) * 5);
    await().atMost(Duration.ofSeconds(60)).until(() -> liveIds().containsAll(week));
    assertThat(liveIds()).containsAll(outside.stream().map(UUID::toString).toList());

    String replayTopic = "e2e-replay-" + UUID.randomUUID();
    int rate = 400;
    long started = System.nanoTime();
    Api.Response created =
        ops.post(
            "/ops/event-replays",
            "{\"topic\":\""
                + replayTopic
                + "\",\"from\":\""
                + from
                + "\",\"to\":\""
                + to
                + "\",\"rate\":"
                + rate
                + ",\"reason\":\"rebuild the order search index from the last week\"}");
    assertThat(created.status()).as(created.body()).isEqualTo(201);
    String replay = "/ops/event-replays/" + created.json().get("id").asString();
    // Paused part way, the replay holds its cursor; resumed, it carries on from it.
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(50))
        .until(() -> ops.get(replay).json().get("replayed").asLong() >= rate / 2);
    assertThat(ops.post(replay + "/pause", null).status()).isEqualTo(200);
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> !ops.get(replay).json().get("leased").asBoolean());
    JsonNode paused = ops.get(replay).json();
    long cursor = Long.parseLong(paused.get("cursor").asString());
    assertThat(paused.get("replayed").asLong()).isBetween((long) rate / 2, week.size() - 1L);
    Thread.sleep(1500);
    assertThat(ops.get(replay).json().get("cursor").asString()).isEqualTo(Long.toString(cursor));
    assertThat(ops.post(replay + "/resume", null).status()).isEqualTo(200);
    await()
        .atMost(Duration.ofSeconds(60))
        .until(() -> "completed".equals(ops.get(replay).json().get("state").asString()));
    double seconds = (System.nanoTime() - started) / 1e9;
    JsonNode done = ops.get(replay).json();
    assertThat(done.get("replayed").asLong()).isEqualTo(week.size());
    // Throttled: at most a second's worth of events ahead of the rate.
    assertThat(seconds).isGreaterThanOrEqualTo((week.size() - rate) / (double) rate);

    List<ConsumerRecord<String, String>> replayed = consume(replayTopic, week.size());
    assertThat(replayed.stream().map(r -> header(r, "event-id")).toList())
        .doesNotHaveDuplicates()
        .containsExactlyInAnyOrderElementsOf(week);
    Map<String, ConsumerRecord<String, String>> liveById = new HashMap<>();
    for (ConsumerRecord<String, String> r : liveSnapshot()) {
      liveById.putIfAbsent(header(r, "event-id"), r);
    }
    for (ConsumerRecord<String, String> r : replayed) {
      ConsumerRecord<String, String> original = liveById.get(header(r, "event-id"));
      assertThat(r.value()).isEqualTo(original.value());
      assertThat(r.key()).isEqualTo(original.key());
      assertThat(header(r, "event-type")).isEqualTo(header(original, "event-type"));
      assertThat(header(r, "replay-id")).isEqualTo(done.get("id").asString());
    }
    assertInSequence(firstSeen(replayed));

    // 2. A burst, and a kill while the relay holds a batch Kafka hasn't acknowledged.
    List<UUID> firstHalf = burst(templates, 150);
    String confirmedFirst = currentLsn();
    await()
        .atMost(Duration.ofSeconds(60))
        .until(
            () ->
                liveIds().containsAll(firstHalf.stream().map(UUID::toString).toList())
                    && lsnAtLeast(slotConfirmed(), confirmedFirst));
    pause();
    // A batch's worth first, so the server has streamed at least that much to the relay before
    // the kill: the relay holds it, Kafka hasn't acknowledged it, and none of it is confirmed.
    List<UUID> secondHalf = new ArrayList<>(burst(templates, 20));
    assertThat(secondHalf).hasSizeGreaterThanOrEqualTo(BATCH);
    String batchWritten = currentLsn();
    secondHalf.addAll(burst(templates, 130));
    await().atMost(Duration.ofSeconds(20)).until(() -> lsnAtLeast(walSenderSent(), batchWritten));
    assertThat(lsnAtLeast(slotConfirmed(), batchWritten)).isFalse();
    Set<String> before = liveIds();
    assertThat(secondHalf).noneMatch(id -> before.contains(id.toString()));
    killApp();
    unpause();

    // 3. The provider books the first order's capture short; the next process reconciles
    // yesterday: six captures against six lines.
    String target = orders.getFirst();
    String providerPayment = payments.ledgerFor(target).getFirst().paymentId();
    assertThat(payments.settleAs(providerPayment, SettlementType.CAPTURE, 2400)).isEqualTo(1);
    Path secondLog = log("second");
    startApp(
        secondLog,
        "--payflow.reconciliation.enabled=true",
        "--payflow.reconciliation.interval=1s",
        "--payflow.reconciliation.settle-after=0s",
        "--payflow.reconciliation.margin=0s",
        "--payflow.reconciliation.findings-sample-interval=1s");

    // The relay picks up where it confirmed: same slot, no second drain, the rest delivered.
    await()
        .atMost(Duration.ofSeconds(60))
        .until(() -> liveIds().containsAll(secondHalf.stream().map(UUID::toString).toList()));
    String second = Files.readString(secondLog);
    assertThat(second).contains("WAL relay holds the lock; streaming slot " + SLOT);
    assertThat(second)
        .doesNotContain("created replication slot")
        .doesNotContain("from before slot");
    List<ConsumerRecord<String, String>> all = liveSnapshot();
    Map<String, Integer> sends = new HashMap<>();
    for (ConsumerRecord<String, String> r : all) {
      sends.merge(header(r, "event-id"), 1, Integer::sum);
    }
    Set<String> resent = new HashSet<>();
    sends.forEach(
        (id, n) -> {
          if (n > 1) {
            resent.add(id);
          }
        });
    Set<String> secondIds = new HashSet<>();
    secondHalf.forEach(id -> secondIds.add(id.toString()));
    // Only what the relay never confirmed can come twice, and every event comes.
    assertThat(secondIds).containsAll(resent);
    List<String> everything = eventIds(Instant.EPOCH, Instant.now().plusSeconds(1));
    assertThat(sends.keySet()).containsAll(everything);
    assertInSequence(firstSeen(all));
    System.out.printf(
        "events e2e: week %d events replayed at %d/s in %.1f s; burst %d+%d events, %d sent again"
            + " after the kill; %d events in all%n",
        week.size(),
        rate,
        seconds,
        firstHalf.size(),
        secondHalf.size(),
        resent.size(),
        everything.size());

    await()
        .atMost(Duration.ofSeconds(60))
        .until(() -> ops.get("/ops/reconciliation/findings").json().get("data").size() == 1);
    JsonNode finding = ops.get("/ops/reconciliation/findings").json().get("data").get(0);
    assertThat(finding.get("provider").asString()).isEqualTo("primary");
    assertThat(finding.get("kind").asString()).isEqualTo("mismatched");
    assertThat(finding.get("movement").asString()).isEqualTo("capture");
    assertThat(finding.get("order_id").asString()).isEqualTo(target);
    assertThat(finding.get("provider_id").asString()).isEqualTo(providerPayment);
    assertThat(finding.get("expected_minor").asLong()).isEqualTo(2500);
    assertThat(finding.get("settled_minor").asLong()).isEqualTo(2400);
    assertThat(finding.get("settlement_date").asString())
        .isEqualTo(LocalDate.now(ZoneOffset.UTC).minusDays(1).toString());
    await().atMost(Duration.ofSeconds(10)).until(() -> openFindingsGauge() == 1.0);

    String path = "/ops/reconciliation/findings/" + finding.get("id").asString();
    Api.Response resolved =
        ops.post(
            path + "/resolve",
            "{\"resolution\":\"corrected\",\"reason\":\"the provider rebooked the capture at"
                + " 25.00\"}",
            "X-Request-Id",
            "e2e-resolve-1");
    assertThat(resolved.status()).as(resolved.body()).isEqualTo(200);
    JsonNode trail = ops.get(path).json();
    assertThat(trail.get("status").asString()).isEqualTo("resolved");
    assertThat(trail.get("resolution").asString()).isEqualTo("corrected");
    assertThat(trail.get("resolved_by").asString()).isEqualTo("ops");
    assertThat(trail.get("actions").size()).isEqualTo(1);
    assertThat(trail.get("actions").get(0).get("request_id").asString()).isEqualTo("e2e-resolve-1");
    assertThat(ops.get("/ops/reconciliation/findings").json().get("data").size()).isZero();
    await().atMost(Duration.ofSeconds(10)).until(() -> openFindingsGauge() == 0.0);
    // Later rounds leave the day alone: it was reconciled, and its finding stays resolved.
    Thread.sleep(2500);
    assertThat(ops.get("/ops/reconciliation/findings?status=all").json().get("data").size())
        .isEqualTo(1);

    terminateApp();
    // Every event written, seeded or not, meets its published schema.
    EventContract.failOn(EventContract.scan(jdbc));
  }

  /** One event of a real order: what a seeded copy keeps. */
  private record Template(long seq, String type, String payload) {}

  private List<Template> templates(String orderId) {
    return jdbc.sql(
            "SELECT aggregate_seq, event_type, payload::text FROM outbox"
                + " WHERE aggregate_id = :id ORDER BY aggregate_seq")
        .param("id", UUID.fromString(orderId))
        .query((rs, n) -> new Template(rs.getLong(1), rs.getString(2), rs.getString(3)))
        .list();
  }

  /**
   * Writes a copy of an order's events under a new order id, one transaction per event as the
   * service writes them, a millisecond apart from {@code at}. Returns the new event ids.
   */
  private List<UUID> seed(List<Template> order, Instant at) {
    UUID orderId = UUID.randomUUID();
    String correlation = "corr-" + UUID.randomUUID();
    List<UUID> ids = new ArrayList<>();
    Instant t = at;
    for (Template e : order) {
      ids.add(insert(orderId, correlation, e, t));
      t = t.plusMillis(1);
    }
    return ids;
  }

  /**
   * Writes {@code orders} copies of the templates, interleaved: every order's first event, then
   * every order's second, so each order's events are spread over many transactions and batches.
   */
  private List<UUID> burst(List<List<Template>> templates, int orders) {
    List<UUID> orderIds = new ArrayList<>();
    for (int i = 0; i < orders; i++) {
      orderIds.add(UUID.randomUUID());
    }
    List<UUID> ids = new ArrayList<>();
    int longest = templates.stream().mapToInt(List::size).max().orElseThrow();
    for (int step = 0; step < longest; step++) {
      for (int i = 0; i < orders; i++) {
        List<Template> t = templates.get(i % templates.size());
        if (step < t.size()) {
          ids.add(insert(orderIds.get(i), "corr-" + orderIds.get(i), t.get(step), Instant.now()));
        }
      }
    }
    return ids;
  }

  private UUID insert(UUID orderId, String correlation, Template e, Instant at) {
    UUID eventId = UUID.randomUUID();
    ObjectNode payload = (ObjectNode) json.readTree(e.payload());
    payload.put("event_id", eventId.toString());
    payload.put("order_id", orderId.toString());
    payload.put("occurred_at", at.toString());
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, created_at)
            VALUES (:eventId, :orderId, :seq, :type, CAST(:payload AS jsonb), :correlation, :at)
            """)
        .param("eventId", eventId)
        .param("orderId", orderId)
        .param("seq", e.seq())
        .param("type", e.type())
        .param("payload", json.writeValueAsString(payload))
        .param("correlation", correlation)
        .param("at", at.atOffset(ZoneOffset.UTC))
        .update();
    return eventId;
  }

  /** The order events written in {@code [from, to)}, in outbox order. */
  private List<String> eventIds(Instant from, Instant to) {
    return jdbc.sql(
            "SELECT event_id::text FROM outbox WHERE created_at >= :from AND created_at < :to"
                + " AND event_type NOT LIKE 'ops.%' ORDER BY id")
        .param("from", from.atOffset(ZoneOffset.UTC))
        .param("to", to.atOffset(ZoneOffset.UTC))
        .query(String.class)
        .list();
  }

  private String state(String id) {
    return jdbc.sql("SELECT state FROM orders WHERE id = :id")
        .param("id", UUID.fromString(id))
        .query(String.class)
        .optional()
        .orElse(null);
  }

  private String currentLsn() {
    return jdbc.sql("SELECT pg_current_wal_lsn()::text").query(String.class).single();
  }

  private String slotConfirmed() {
    return jdbc.sql(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = :slot")
        .param("slot", SLOT)
        .query(String.class)
        .single();
  }

  /** How far the server has streamed the slot to the relay, or 0/0 while nobody streams it. */
  private String walSenderSent() {
    return jdbc.sql(
            """
            SELECT coalesce((SELECT s.sent_lsn::text FROM pg_stat_replication s
                JOIN pg_replication_slots r ON r.active_pid = s.pid
                WHERE r.slot_name = :slot), '0/0')
            """)
        .param("slot", SLOT)
        .query(String.class)
        .single();
  }

  private boolean lsnAtLeast(String lsn, String than) {
    return jdbc.sql("SELECT CAST(:a AS pg_lsn) >= CAST(:b AS pg_lsn)")
        .param("a", lsn)
        .param("b", than)
        .query(Boolean.class)
        .single();
  }

  private double openFindingsGauge() {
    String metrics = new Api(managementPort, null).get("/actuator/prometheus").body();
    Matcher m =
        Pattern.compile(
                "(?m)^payflow_reconciliation_open_findings\\{[^}]*provider=\"primary\"[^}]*\\}"
                    + " (\\S+)$")
            .matcher(metrics);
    return m.find() ? Double.parseDouble(m.group(1)) : -1;
  }

  /** Reads the live topic in the background for the whole test, Redpanda's pause included. */
  private void startCollector() {
    Properties p = consumerProperties();
    collecting = true;
    collector =
        Thread.ofPlatform()
            .daemon()
            .name("e2e-live-consumer")
            .start(
                () -> {
                  try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
                    c.subscribe(List.of(live));
                    while (collecting) {
                      for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(200))) {
                        synchronized (liveRecords) {
                          liveRecords.add(r);
                        }
                      }
                    }
                  }
                });
  }

  private List<ConsumerRecord<String, String>> liveSnapshot() {
    synchronized (liveRecords) {
      return List.copyOf(liveRecords);
    }
  }

  private Set<String> liveIds() {
    Set<String> ids = new HashSet<>();
    for (ConsumerRecord<String, String> r : liveSnapshot()) {
      ids.add(header(r, "event-id"));
    }
    return ids;
  }

  /** A consumer group of its own reads {@code topic} from the start until it has seen enough. */
  private List<ConsumerRecord<String, String>> consume(String topic, int atLeast) {
    List<ConsumerRecord<String, String>> out = new ArrayList<>();
    try (KafkaConsumer<String, String> c = new KafkaConsumer<>(consumerProperties())) {
      c.subscribe(List.of(topic));
      long deadline = System.currentTimeMillis() + 60_000;
      int quiet = 0;
      while (System.currentTimeMillis() < deadline && (out.size() < atLeast || quiet < 5)) {
        int before = out.size();
        c.poll(Duration.ofMillis(300)).forEach(out::add);
        quiet = out.size() == before ? quiet + 1 : 0;
      }
    }
    return out;
  }

  private Properties consumerProperties() {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    return p;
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
          .putIfAbsent(header(r, "event-id"), json.readTree(r.value()).get("seq").asLong());
    }
    Map<String, List<Long>> out = new HashMap<>();
    byOrder.forEach((k, v) -> out.put(k, List.copyOf(v.values())));
    return out;
  }

  private static void assertInSequence(Map<String, List<Long>> byOrder) {
    assertThat(byOrder).isNotEmpty();
    byOrder.forEach((order, seqs) -> assertThat(seqs).as(order).isSorted().doesNotHaveDuplicates());
  }

  private void pause() {
    DockerClientFactory.instance().client().pauseContainerCmd(redpanda.getContainerId()).exec();
  }

  private void unpause() {
    if (redpanda == null || redpanda.getContainerId() == null) {
      return;
    }
    var state =
        DockerClientFactory.instance()
            .client()
            .inspectContainerCmd(redpanda.getContainerId())
            .exec();
    if (Boolean.TRUE.equals(state.getState().getPaused())) {
      DockerClientFactory.instance().client().unpauseContainerCmd(redpanda.getContainerId()).exec();
    }
  }

  private static Path log(String run) {
    return Path.of("build", "events-e2e-" + run + "-" + UUID.randomUUID() + ".log");
  }

  private void startApp(Path log, String... extra) throws IOException {
    int simPort = ((WebServerApplicationContext) simulators).getWebServer().getPort();
    String sim = "http://127.0.0.1:" + simPort + "/sim";
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.add("-jar");
    cmd.add(System.getProperty("payflow.bootJar"));
    cmd.add("--server.port=" + appPort);
    cmd.add("--management.server.port=" + managementPort);
    cmd.add("--spring.datasource.url=" + postgres.getJdbcUrl());
    cmd.add("--spring.datasource.username=" + postgres.getUsername());
    cmd.add("--spring.datasource.password=" + postgres.getPassword());
    cmd.add("--spring.kafka.bootstrap-servers=" + redpanda.getBootstrapServers());
    // Long enough that a batch held up by the paused broker is still waiting when the kill comes.
    cmd.add("--spring.kafka.producer.properties.delivery.timeout.ms=60000");
    cmd.add("--payflow.simulator.enabled=false");
    for (String dep :
        List.of(
            "payment:payments",
            "inventory:inventory/reservations",
            "shipping:shipping/shipments")) {
      String[] p = dep.split(":", 2);
      cmd.add("--payflow.dependencies." + p[0] + ".base-url=" + sim + "/" + p[1]);
      cmd.add("--payflow.dependencies." + p[0] + ".api-key=" + SIM_KEY);
    }
    cmd.add("--payflow.outbox.topic=" + live);
    cmd.add("--payflow.outbox.ops-topic=" + live + "-ops");
    cmd.add("--payflow.outbox.send-timeout=60s");
    cmd.add("--payflow.outbox.relay.mode=wal");
    cmd.add("--payflow.outbox.relay.slot=" + SLOT);
    cmd.add("--payflow.outbox.relay.batch-size=" + BATCH);
    // The seeded orders exist only as events; the timeline has no orders to put them under.
    cmd.add("--payflow.timeline.enabled=false");
    cmd.add("--payflow.replay.poll-interval=200ms");
    cmd.add("--payflow.replay.settle=1s");
    cmd.add("--payflow.secret-keys=test1:yJmprKpoQ1GsL8d4WYey467o5e3NX9aIimve8VXr3UQ=");
    cmd.add("--payflow.api-keys=acme:" + ApiKeys.hash(TestKeys.ACME));
    cmd.add("--payflow.operator-keys=ops:" + ApiKeys.hash(TestKeys.OPERATOR));
    cmd.addAll(List.of(extra));
    app =
        new ProcessBuilder(cmd)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()))
            .start();
    Api health = new Api(appPort, null);
    await()
        .atMost(Duration.ofSeconds(90))
        .pollInterval(Duration.ofMillis(200))
        .ignoreExceptions()
        .until(() -> health.get("/readyz").status() == 200);
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> Files.readString(log).contains("WAL relay holds the lock"));
  }

  private void killApp() throws InterruptedException {
    app.destroyForcibly();
    assertThat(app.waitFor(10, TimeUnit.SECONDS)).isTrue();
    assertThat(app.exitValue()).isEqualTo(137);
  }

  private void terminateApp() throws InterruptedException {
    app.destroy();
    assertThat(app.waitFor(60, TimeUnit.SECONDS)).isTrue();
    assertThat(app.exitValue()).isEqualTo(143);
  }

  private static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }
}
