package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.security.ResponseHeaders;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.InventorySimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.ShippingSimulator;
import io.github.laiwf94.payflow.sim.SimulatorApplication;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.LogScan;
import io.github.laiwf94.payflow.support.TestKeys;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Freezes the database and then the broker for 30 s each while orders keep arriving, and checks
 * afterwards that nothing was charged, shipped, held or told twice or not at all.
 *
 * <p>The packaged jar runs as a child process against a Postgres and a Redpanda of its own, so
 * pausing them can't disturb the containers every other test shares. {@code docker pause} freezes
 * the server's processes without closing a socket: connections stay open and silent, which is what
 * a hung primary, a stalled disk or a network partition looks like to the client, and harder on it
 * than a refused connection.
 *
 * <p>A load generator places 25 orders a second for the whole run, as a merchant's checkout would:
 * each order under its own Idempotency-Key, sent again with the same key after a 503, a time-out or
 * a 409 for a key still in use, until it gets its answer. A tenth are declined, a tenth can't be
 * shipped (so the capture is refunded), a tenth are cancelled straight after they are accepted and
 * a tenth are refunded once they complete, so compensations, cancels and the refund worker are all
 * running when each pause lands. The payment provider takes 100 ms over every authorization and
 * capture, so calls are in flight then too.
 *
 * <p>After both outages every order the merchant asked for exists exactly once and has settled
 * where its kind says it should, and the chaos invariants hold against the simulators' own books:
 * each completed order was authorized and captured once for its amount, each failed or cancelled
 * one keeps no money and no open hold, each refunded one was refunded once in full; stock is
 * conserved and held exactly for the orders that keep their goods; only those have a live shipment;
 * and every order's events reached the timeline through Kafka once each, in order, as a legal path
 * that ends in the order's state, with nothing left in the outbox.
 */
class DependencyOutageTest {

  private static final String SIM_KEY = "outage-test-simulator-key-0123";

  static {
    LogScan.secret(SIM_KEY);
  }

  private static final Duration OUTAGE = Duration.ofSeconds(30);
  private static final Duration ORDER_EVERY = Duration.ofMillis(40);
  private static final long AMOUNT = 2500;

  private enum Kind {
    PAID,
    DECLINED,
    UNDELIVERABLE,
    CANCELLED,
    REFUNDED
  }

  /** One order the merchant asked for, and what the API told it along the way. */
  private static final class Intent {
    final int n;
    final Kind kind;
    final String key = UUID.randomUUID().toString();
    volatile String id;
    volatile int followUpStatus;

    Intent(int n) {
      this.n = n;
      this.kind =
          switch (n % 10) {
            case 1 -> Kind.DECLINED;
            case 3 -> Kind.UNDELIVERABLE;
            case 5 -> Kind.CANCELLED;
            case 7 -> Kind.REFUNDED;
            default -> Kind.PAID;
          };
    }

    String reference() {
      return "outage-" + n;
    }

    String body() {
      String body =
          Api.orderBody(
              kind == Kind.DECLINED ? "pm_card_declined" : "pm_card_ok",
              kind == Kind.UNDELIVERABLE ? ShippingSimulator.UNDELIVERABLE_POSTAL_CODE : "12345");
      return "{\"merchant_reference\":\"" + reference() + "\"," + body.strip().substring(1);
    }
  }

  /**
   * What one answer to POST /v1/orders was, when it came, and whether it carried every header of
   * {@link ResponseHeaders}.
   */
  private record Answer(long at, int status, String code, boolean hardened) {}

  private PostgreSQLContainer postgres;
  private RedpandaContainer redpanda;
  private ConfigurableApplicationContext simulators;
  private Process app;
  private int appPort;
  private Path log;
  private ExecutorService clients;

  private final Queue<Answer> answers = new ConcurrentLinkedQueue<>();
  private final Queue<String> unexpected = new ConcurrentLinkedQueue<>();

  @BeforeEach
  void start() {
    postgres =
        new PostgreSQLContainer(DockerImageName.parse("postgres:17.10-alpine"))
            .withDatabaseName("payflow")
            .withUsername("payflow")
            .withPassword("payflow");
    redpanda = new RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v25.2.9");
    postgres.start();
    redpanda.start();
    simulators =
        SimulatorApplication.start("--server.port=0", "--payflow.simulator.key=" + SIM_KEY);
    clients = Executors.newVirtualThreadPerTaskExecutor();
  }

  @AfterEach
  void stop() {
    clients.shutdownNow();
    if (app != null) {
      app.destroyForcibly();
    }
    simulators.close();
    for (GenericContainer<?> c : List.<GenericContainer<?>>of(redpanda, postgres)) {
      unpause(c);
      c.stop();
    }
  }

  @Test
  void ordersPlacedThroughADatabaseAndABrokerOutageSettleWithLedgersIntact() throws Exception {
    Faults faults = simulators.getBean(Faults.class);
    faults.reset(new SplittableRandom(8));
    FaultPlan slow = new FaultPlan(0, 0, 0, Duration.ofMillis(100), List.of());
    faults.set("payment.authorize", slow);
    faults.set("payment.capture", slow);
    InventorySimulator inventory = simulators.getBean(InventorySimulator.class);
    inventory.setStock("sku-1", 1_000_000);
    inventory.setStock("sku-2", 1_000_000);

    appPort = freePort();
    log = Path.of("build", "outage-test-" + UUID.randomUUID() + ".log");
    startApp();
    Api api = new Api(appPort, TestKeys.ACME);
    Api health = new Api(appPort, null);

    List<Intent> intents = new ArrayList<>();
    List<Future<?>> placed = new ArrayList<>();
    AtomicBoolean loading = new AtomicBoolean(true);
    long origin = System.nanoTime();
    Future<?> load =
        clients.submit(
            () -> {
              for (int n = 0; loading.get(); n++) {
                Intent intent = new Intent(n);
                synchronized (intents) {
                  intents.add(intent);
                  placed.add(clients.submit(() -> place(api, intent)));
                }
                sleep(ORDER_EVERY);
              }
              return null;
            });

    // Warm: orders flow end to end before anything breaks.
    await().atMost(Duration.ofSeconds(30)).until(() -> count("state = 'COMPLETED'") >= 25);

    // The database freezes mid-load.
    long dbDown = System.nanoTime();
    pause(postgres);
    List<Integer> readyDuringDbOutage = new ArrayList<>();
    while (System.nanoTime() - dbDown < OUTAGE.toNanos()) {
      readyDuringDbOutage.add(probe(health, "/readyz"));
      sleep(Duration.ofSeconds(2));
    }
    unpause(postgres);
    long dbUp = System.nanoTime();
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(200))
        .until(() -> probe(health, "/readyz") == 200);
    long dbReadyAgain = System.nanoTime();

    // Once orders are completing again, the broker freezes.
    long completedBefore = count("state = 'COMPLETED'");
    await()
        .atMost(Duration.ofSeconds(60))
        .until(() -> count("state = 'COMPLETED'") >= completedBefore + 25);
    long kafkaDown = System.nanoTime();
    long completedAtKafkaDown = count("state = 'COMPLETED'");
    pause(redpanda);
    List<Integer> readyDuringKafkaOutage = new ArrayList<>();
    while (System.nanoTime() - kafkaDown < OUTAGE.toNanos()) {
      readyDuringKafkaOutage.add(probe(health, "/readyz"));
      sleep(Duration.ofSeconds(2));
    }
    long completedDuringKafkaOutage = count("state = 'COMPLETED'") - completedAtKafkaDown;
    long backlogAtKafkaUp = unpublished();
    unpause(redpanda);
    long kafkaUp = System.nanoTime();

    // A little more load on the recovered stack, then the merchant stops placing orders.
    sleep(Duration.ofSeconds(5));
    loading.set(false);
    load.get(10, TimeUnit.SECONDS);
    List<Future<?>> all;
    synchronized (intents) {
      all = List.copyOf(placed);
    }
    for (Future<?> f : all) {
      f.get(3, TimeUnit.MINUTES);
    }
    assertThat(unexpected).as("answers no client should get").isEmpty();

    // The database outage was visible: readiness went down and orders were answered 503
    // unavailable, and nothing else went wrong.
    assertThat(readyDuringDbOutage).as("readiness while the database is frozen").contains(503);
    assertThat(between(dbDown, dbUp)).extracting(Answer::code).contains("unavailable");
    // Including the 503s written after the idempotency filter reset the response, which drops
    // every header set before it.
    assertThat(answers)
        .filteredOn(a -> a.status() != 0)
        .as("answers without the cache, sniffing and framing headers")
        .allMatch(Answer::hardened);
    assertThat(Duration.ofNanos(dbReadyAgain - dbUp)).isLessThan(Duration.ofSeconds(30));
    // The broker outage was not: the API stayed ready and answered every order, the saga kept
    // completing them, and their events waited in the outbox.
    assertThat(readyDuringKafkaOutage).as("readiness while the broker is frozen").containsOnly(200);
    List<Answer> duringKafka = between(kafkaDown, kafkaUp);
    assertThat(duringKafka).isNotEmpty().allMatch(a -> a.status() == 201);
    assertThat(completedDuringKafkaOutage).isGreaterThan(100);
    assertThat(backlogAtKafkaUp).isGreaterThan(100);

    // Every order settles, its events all reach the timeline and the outbox empties.
    await()
        .atMost(Duration.ofMinutes(3))
        .pollInterval(Duration.ofSeconds(1))
        .until(() -> settled(intents));
    await()
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(1))
        .until(() -> unpublished() == 0 && timelineBehind() == 0);

    checkInvariants(intents, inventory);
    System.out.printf(
        "outage test: %d orders over %d s; db back %d ms after unpause; %d completed and %d events"
            + " queued during the broker outage%n",
        intents.size(),
        Duration.ofNanos(System.nanoTime() - origin).toSeconds(),
        Duration.ofNanos(dbReadyAgain - dbUp).toMillis(),
        completedDuringKafkaOutage,
        backlogAtKafkaUp);
  }

  /** Places one order as a client would, then cancels or refunds it if that is its kind. */
  private Void place(Api api, Intent intent) {
    Api.Response created =
        untilAnswered(
            () -> api.post("/v1/orders", intent.body(), "Idempotency-Key", intent.key), true);
    if (created.status() != 201) {
      unexpected.add(intent.reference() + ": " + created.status() + " " + created.body());
      return null;
    }
    intent.id = created.json().get("id").asString();
    String followUpKey = UUID.randomUUID().toString();
    if (intent.kind == Kind.CANCELLED) {
      intent.followUpStatus =
          untilAnswered(
                  () ->
                      api.post(
                          "/v1/orders/" + intent.id + "/cancel",
                          null,
                          "Idempotency-Key",
                          followUpKey),
                  false)
              .status();
    } else if (intent.kind == Kind.REFUNDED) {
      long deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
      while (!"COMPLETED".equals(stateOf(api, intent.id))) {
        if (System.nanoTime() > deadline) {
          unexpected.add(intent.reference() + ": never completed");
          return null;
        }
        sleep(Duration.ofMillis(250));
      }
      intent.followUpStatus =
          untilAnswered(
                  () ->
                      api.post(
                          "/v1/orders/" + intent.id + "/refund",
                          null,
                          "Idempotency-Key",
                          followUpKey),
                  false)
              .status();
    }
    return null;
  }

  /**
   * Sends a request until it gets an answer a client acts on: again after a 503, a 409 for a key
   * still in use, or a time-out, with the same key.
   */
  private Api.Response untilAnswered(Supplier<Api.Response> request, boolean record) {
    long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
    while (true) {
      try {
        Api.Response r = request.get();
        if (record) {
          answers.add(
              new Answer(
                  System.nanoTime(),
                  r.status(),
                  r.errorCode(),
                  ResponseHeaders.HEADERS.entrySet().stream()
                      .allMatch(h -> h.getValue().equals(r.header(h.getKey())))));
        }
        boolean retry =
            r.status() == 503
                || (r.status() == 409 && "idempotency_key_in_use".equals(r.errorCode()));
        if (!retry) {
          return r;
        }
      } catch (IllegalStateException timedOut) {
        if (record) {
          answers.add(new Answer(System.nanoTime(), 0, "timeout", false));
        }
      }
      if (System.nanoTime() > deadline) {
        throw new AssertionError("no answer within 2 minutes");
      }
      sleep(Duration.ofMillis(500));
    }
  }

  private static String stateOf(Api api, String id) {
    try {
      Api.Response r = api.get("/v1/orders/" + id);
      return r.status() == 200 ? r.json().get("state").asString() : null;
    } catch (IllegalStateException timedOut) {
      return null;
    }
  }

  private List<Answer> between(long from, long to) {
    return answers.stream().filter(a -> a.at() >= from && a.at() <= to).toList();
  }

  private boolean settled(List<Intent> intents) throws SQLException {
    for (Intent i : intents) {
      String state = query("SELECT state FROM orders WHERE id = ?", UUID.fromString(i.id));
      if (state == null || !OrderState.valueOf(state).isTerminal()) {
        return false;
      }
      boolean refundPending =
          i.kind == Kind.REFUNDED
              && !"0"
                  .equals(
                      query(
                          "SELECT count(*)::text FROM refunds WHERE order_id = ?"
                              + " AND state = 'PENDING'",
                          UUID.fromString(i.id)));
      if (refundPending) {
        return false;
      }
    }
    return true;
  }

  private void checkInvariants(List<Intent> intents, InventorySimulator inventory)
      throws SQLException {
    PaymentProviderSimulator payments = simulators.getBean(PaymentProviderSimulator.class);
    ShippingSimulator shipping = simulators.getBean(ShippingSimulator.class);

    // Exactly the orders the merchant asked for, once each.
    assertThat(count("true")).isEqualTo(intents.size());
    assertThat(
            count(
                "merchant_reference IN (SELECT 'outage-' || g FROM generate_series(0, "
                    + (intents.size() - 1)
                    + ") g)"))
        .isEqualTo(intents.size());

    Map<String, Integer> byState = new HashMap<>();
    long keepGoods = 0;
    for (Intent i : intents) {
      UUID id = UUID.fromString(i.id);
      String ref = i.id;
      OrderState state = OrderState.valueOf(query("SELECT state FROM orders WHERE id = ?", id));
      byState.merge(i.kind + "->" + state, 1, Integer::sum);
      OrderState expected =
          switch (i.kind) {
            case PAID -> OrderState.COMPLETED;
            case DECLINED, UNDELIVERABLE -> OrderState.FAILED;
            case CANCELLED -> i.followUpStatus == 202 ? OrderState.CANCELLED : OrderState.COMPLETED;
            case REFUNDED -> OrderState.REFUNDED;
          };
      assertThat(state).as("%s (%s) ends", i.reference(), i.kind).isEqualTo(expected);
      if (i.kind == Kind.CANCELLED) {
        assertThat(i.followUpStatus).as("cancel of %s", i.reference()).isIn(202, 409);
      }
      if (i.kind == Kind.REFUNDED) {
        assertThat(i.followUpStatus).as("refund of %s", i.reference()).isEqualTo(202);
      }

      // Money, against the provider's own books.
      List<String> ops =
          payments.ledgerFor(ref).stream()
              .map(PaymentProviderSimulator.LedgerEntry::operation)
              .toList();
      long captured =
          payments.ledgerFor(ref).stream()
              .filter(e -> e.operation().equals("capture"))
              .mapToLong(PaymentProviderSimulator.LedgerEntry::amount)
              .sum();
      long refunded =
          payments.ledgerFor(ref).stream()
              .filter(e -> e.operation().equals("refund"))
              .mapToLong(PaymentProviderSimulator.LedgerEntry::amount)
              .sum();
      assertThat(ops.stream().filter(o -> o.equals("authorize") || o.equals("decline")).count())
          .as("authorizations of %s: %s", ref, ops)
          .isLessThanOrEqualTo(1);
      assertThat(ops.stream().filter(o -> o.equals("capture")).count())
          .as("captures of %s: %s", ref, ops)
          .isLessThanOrEqualTo(1);
      assertThat(payments.paymentsFor(ref))
          .as("open holds of %s", ref)
          .noneMatch(
              p ->
                  p.status() == PaymentProviderSimulator.Status.AUTHORIZED
                      && state != OrderState.COMPLETED);
      switch (state) {
        case COMPLETED -> {
          assertThat(ops).as("ledger of %s", ref).containsExactly("authorize", "capture");
          assertThat(captured).isEqualTo(AMOUNT);
        }
        case REFUNDED -> {
          assertThat(ops).as("ledger of %s", ref).containsExactly("authorize", "capture", "refund");
          assertThat(refunded).isEqualTo(captured).isEqualTo(AMOUNT);
        }
        default -> assertThat(captured - refunded).as("kept from %s: %s", ref, ops).isZero();
      }
      if (i.kind == Kind.DECLINED) {
        assertThat(ops).as("ledger of %s", ref).containsExactly("decline");
      }
      assertThat(query("SELECT captured_minor::text FROM orders WHERE id = ?", id))
          .as("recorded capture of %s", ref)
          .isEqualTo(Long.toString(captured));
      assertThat(query("SELECT refunded_minor::text FROM orders WHERE id = ?", id))
          .as("recorded refund of %s", ref)
          .isEqualTo(Long.toString(refunded));

      // Goods: only an order that keeps them has a live shipment and holds stock.
      boolean keeps = state == OrderState.COMPLETED || state == OrderState.REFUNDED;
      if (keeps) {
        keepGoods++;
      }
      assertThat(
              shipping
                  .shipment(ref)
                  .filter(s -> s.status() == ShippingSimulator.Status.LABEL_CREATED)
                  .isPresent())
          .as("live shipment of %s in %s", ref, state)
          .isEqualTo(keeps);
      assertThat(query("SELECT count(*)::text FROM timers WHERE subject_id = ?", id))
          .as("timers left for %s", ref)
          .isEqualTo("0");

      checkEvents(id, state);
    }
    assertThat(byState).containsKeys("PAID->COMPLETED", "CANCELLED->CANCELLED");
    assertThat(count("lease_token IS NOT NULL")).as("leases left").isZero();
    for (String sku : List.of("sku-1", "sku-2")) {
      assertThat(inventory.stock(sku) + inventory.heldFor(sku))
          .as("%s conserved", sku)
          .isEqualTo(inventory.initialStock(sku));
    }
    assertThat(inventory.heldFor("sku-1")).isEqualTo(2 * keepGoods);
    assertThat(inventory.heldFor("sku-2")).isEqualTo(keepGoods);
  }

  /**
   * The order's events in the outbox, all published, are exactly its timeline, which the consumer
   * built from Kafka: the same events in the same order under the same sequence numbers, starting
   * at PENDING, each state the last one or a legal step from it, ending in the order's state.
   */
  private void checkEvents(UUID id, OrderState state) throws SQLException {
    List<String> outbox =
        column(
            "SELECT event_id::text FROM outbox WHERE aggregate_id = ? ORDER BY aggregate_seq", id);
    List<String> timeline =
        column("SELECT event_id::text FROM order_timeline WHERE order_id = ? ORDER BY seq", id);
    assertThat(timeline).as("timeline of %s", id).isEqualTo(outbox);
    List<String> seqs =
        column("SELECT seq::text FROM order_timeline WHERE order_id = ? ORDER BY seq", id);
    // The order's version at each event: the same numbers the outbox gave them.
    assertThat(seqs)
        .as("sequence numbers of %s", id)
        .isEqualTo(
            column(
                "SELECT aggregate_seq::text FROM outbox WHERE aggregate_id = ?"
                    + " ORDER BY aggregate_seq",
                id));
    List<String> states =
        column("SELECT state FROM order_timeline WHERE order_id = ? ORDER BY seq", id);
    assertThat(states).as("states of %s", id).startsWith("PENDING").endsWith(state.name());
    for (int k = 1; k < states.size(); k++) {
      OrderState from = OrderState.valueOf(states.get(k - 1));
      OrderState to = OrderState.valueOf(states.get(k));
      assertThat(from == to || from.canTransitionTo(to))
          .as("%s: %s -> %s in %s", id, from, to, states)
          .isTrue();
    }
  }

  private void startApp() throws IOException {
    int simPort = ((WebServerApplicationContext) simulators).getWebServer().getPort();
    String sim = "http://127.0.0.1:" + simPort + "/sim";
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.add("-jar");
    cmd.add(System.getProperty("payflow.bootJar"));
    cmd.add("--server.port=" + appPort);
    cmd.add("--management.server.port=0");
    cmd.add("--spring.datasource.url=" + postgres.getJdbcUrl());
    cmd.add("--spring.datasource.username=" + postgres.getUsername());
    cmd.add("--spring.datasource.password=" + postgres.getPassword());
    cmd.add("--spring.kafka.bootstrap-servers=" + redpanda.getBootstrapServers());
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
    // One merchant placing 25 orders a second plus its follow-ups and polls.
    cmd.add("--payflow.rate-limit.rate=1000");
    cmd.add("--payflow.rate-limit.burst=1000");
    cmd.add("--payflow.api-keys=acme:" + ApiKeys.hash(TestKeys.ACME));
    File out = log.toFile();
    app =
        new ProcessBuilder(cmd)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.appendTo(out))
            .start();
    Api health = new Api(appPort, null);
    await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofMillis(200))
        .ignoreExceptions()
        .until(() -> health.get("/readyz").status() == 200);
  }

  /** The status of a GET, or 0 if it timed out. */
  private static int probe(Api api, String path) {
    try {
      return api.get(path).status();
    } catch (IllegalStateException timedOut) {
      return 0;
    }
  }

  private static void pause(GenericContainer<?> c) {
    DockerClientFactory.instance().client().pauseContainerCmd(c.getContainerId()).exec();
  }

  private static void unpause(GenericContainer<?> c) {
    if (c.getContainerId() == null) {
      return;
    }
    var state =
        DockerClientFactory.instance().client().inspectContainerCmd(c.getContainerId()).exec();
    if (Boolean.TRUE.equals(state.getState().getPaused())) {
      DockerClientFactory.instance().client().unpauseContainerCmd(c.getContainerId()).exec();
    }
  }

  private long count(String where) throws SQLException {
    return Long.parseLong(query("SELECT count(*)::text FROM orders WHERE " + where));
  }

  private long unpublished() throws SQLException {
    return Long.parseLong(query("SELECT count(*)::text FROM outbox WHERE published_at IS NULL"));
  }

  /** Published order events the timeline doesn't have yet. */
  private long timelineBehind() throws SQLException {
    return Long.parseLong(
        query(
            """
            SELECT count(*)::text FROM outbox o
            WHERE o.event_type LIKE 'order.%'
              AND NOT EXISTS (SELECT 1 FROM order_timeline t WHERE t.event_id = o.event_id)
            """));
  }

  private String query(String sql, Object... args) throws SQLException {
    List<String> rows = column(sql, args);
    return rows.isEmpty() ? null : rows.getFirst();
  }

  private List<String> column(String sql, Object... args) throws SQLException {
    try (Connection c =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        PreparedStatement ps = c.prepareStatement(sql)) {
      for (int k = 0; k < args.length; k++) {
        ps.setObject(k + 1, args[k]);
      }
      List<String> rows = new ArrayList<>();
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          rows.add(rs.getString(1));
        }
      }
      return rows;
    }
  }

  private static void sleep(Duration d) {
    try {
      Thread.sleep(d);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }
}
