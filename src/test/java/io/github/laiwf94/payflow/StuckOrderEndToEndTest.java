package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.observability.Traces;
import io.github.laiwf94.payflow.ops.OperatorActionLog;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.InventorySimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.SimulatorApplication;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.LogScan;
import io.github.laiwf94.payflow.support.TestKeys;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The operator's whole loop, end to end: an order gets stuck, Prometheus raises the alert from the
 * real rules, the alert leads the operator to the order, the operator resolves it through the
 * operator API, and the order's one trace tells the story from the merchant's request to the last
 * event the consumer read.
 *
 * <p>The packaged jar runs as a child process against a Postgres and a Redpanda of its own, so its
 * stuck-order count is only ever this test's order. A Prometheus container, the same pinned image
 * CI runs promtool from, loads {@code monitoring/prometheus/alerts.yml} unchanged and scrapes the
 * instance's management port with the job of {@code monitoring/prometheus/prometheus.yml}; only the
 * intervals are shortened to a second and the target is the test's host.
 *
 * <p>The payment provider answers every authorization with a 503, so the order reaches {@code
 * INVENTORY_RESERVED} and keeps retrying there, as it would during a long provider outage. Three
 * settings make that fit in a test: {@code payflow.ops.stuck-after} is 5 s rather than 15 minutes,
 * and the saga's attempt and time budgets are raised so it keeps retrying instead of compensating
 * by itself. {@code PayflowOrdersStuck} holds for 5 minutes before it fires; the test takes the
 * alert while it is pending, which Prometheus shows with the same labels and annotations, and the
 * hold itself is covered by the promtool tests in {@code alerts.test.yml}.
 */
class StuckOrderEndToEndTest {

  private static final String SIM_KEY = "stuck-e2e-simulator-key-012345";

  static {
    LogScan.secret(SIM_KEY);
  }

  private static final String PROMETHEUS_IMAGE =
      "prom/prometheus:v3.5.0@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996";
  private static final Path RULES = Path.of("monitoring/prometheus/alerts.yml");
  private static final Path SCRAPE_CONFIG = Path.of("monitoring/prometheus/prometheus.yml");
  private static final Path RUNBOOK = Path.of("docs/runbook.md");
  private static final String ALERT = "PayflowOrdersStuck";
  private static final String STUCK_STATE = "INVENTORY_RESERVED";
  private static final String REASON = "provider outage INC-1207; customer asked to stop waiting";
  private static final Pattern LISTING = Pattern.compile("GET (/ops/orders/stuck\\?\\S+)");
  private static final ObjectMapper JSON = new ObjectMapper();

  private PostgreSQLContainer postgres;
  private RedpandaContainer redpanda;
  private GenericContainer<?> prometheus;
  private ConfigurableApplicationContext simulators;
  private Process app;
  private Path log;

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
  }

  @AfterEach
  void stop() {
    if (app != null) {
      app.destroyForcibly();
    }
    simulators.close();
    for (GenericContainer<?> c : new GenericContainer<?>[] {prometheus, redpanda, postgres}) {
      if (c != null) {
        c.stop();
      }
    }
  }

  @Test
  void anOperatorFindsAStuckOrderFromItsAlertResolvesItAndFollowsItsTrace() throws Exception {
    Faults faults = simulators.getBean(Faults.class);
    faults.reset(new SplittableRandom(30));
    faults.set("payment.authorize", new FaultPlan(1, 0, 0, Duration.ZERO, List.of()));
    InventorySimulator inventory = simulators.getBean(InventorySimulator.class);
    PaymentProviderSimulator payments = simulators.getBean(PaymentProviderSimulator.class);
    long sku1 = inventory.stock("sku-1");
    long sku2 = inventory.stock("sku-2");

    int appPort = freePort();
    int managementPort = freePort();
    log = Path.of("build", "stuck-e2e-" + UUID.randomUUID() + ".log");
    startApp(appPort, managementPort);
    startPrometheus(managementPort);
    Api merchant = new Api(appPort, TestKeys.ACME);
    Api ops = new Api(managementPort, TestKeys.OPERATOR);

    // The merchant's checkout places the order inside a trace of its own.
    TraceContext checkout = TraceContext.root();
    Api.Response placed =
        merchant.post(
            "/v1/orders",
            Api.orderBody("e2e-stuck-1"),
            "Idempotency-Key",
            UUID.randomUUID().toString(),
            TraceContext.HEADER,
            checkout.header());
    assertThat(placed.status()).as(placed.body()).isEqualTo(201);
    String id = placed.json().get("id").asString();

    // 1. The order gets stuck: inventory is held, every authorization is refused, and it retries.
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(250))
        .until(
            () -> {
              JsonNode o = ops.get("/ops/orders/" + id).json();
              return o.get("state").asString().equals("inventory_reserved")
                  && o.get("attempt").asInt() >= 3;
            });
    assertThat(payments.paymentsFor(id)).isEmpty();
    assertThat(inventory.heldFor("sku-1")).isEqualTo(2);

    // 2. Prometheus raises PayflowOrdersStuck for the state, from the shipped rule.
    JsonNode alert =
        await()
            .atMost(Duration.ofSeconds(60))
            .pollInterval(Duration.ofMillis(500))
            .until(() -> stuckAlert(STUCK_STATE), Optional::isPresent)
            .orElseThrow();
    assertThat(alert.get("state").asString()).isIn("pending", "firing");
    assertThat(alert.at("/labels/severity").asString()).isEqualTo("warning");
    assertThat(Double.parseDouble(alert.get("value").asString())).isEqualTo(1.0);

    // 3. The alert says where to look: its runbook entry, and the listing on the management port.
    String runbook = alert.at("/annotations/runbook_url").asString();
    assertThat(runbook).endsWith("/docs/runbook.md#payflowordersstuck");
    assertThat(Files.readString(RUNBOOK)).contains("\n## " + ALERT + "\n");
    Matcher listing = LISTING.matcher(alert.at("/annotations/description").asString());
    assertThat(listing.find()).as(alert.toString()).isTrue();
    assertThat(listing.group(1)).isEqualTo("/ops/orders/stuck?state=" + STUCK_STATE);
    Api.Response found = ops.get(listing.group(1));
    assertThat(found.status()).as(found.body()).isEqualTo(200);
    assertThat(found.json().get("data")).hasSize(1);
    JsonNode stuck = found.json().get("data").get(0);
    assertThat(stuck.get("id").asString()).isEqualTo(id);
    assertThat(stuck.get("merchant_reference").asString()).isEqualTo("e2e-stuck-1");
    assertThat(stuck.get("step_age_seconds").asLong()).isGreaterThanOrEqualTo(5);
    assertThat(stuck.get("attempt").asInt()).isGreaterThanOrEqualTo(3);
    String traceparent = stuck.get("traceparent").asString();
    TraceContext order = TraceContext.parse(traceparent).orElseThrow();
    assertThat(order.traceId()).isEqualTo(checkout.traceId());

    // 4. The operator resolves it. A worker may be mid-step, which the API refuses with 409
    // order_leased, and every attempt moves the version on; the runbook says to read it again and
    // act on what is there now.
    Api.Response resolved =
        await()
            .atMost(Duration.ofSeconds(30))
            .pollInterval(Duration.ofMillis(100))
            .until(
                () -> {
                  long version = ops.get("/ops/orders/" + id).json().get("version").asLong();
                  Api.Response r =
                      ops.post(
                          "/ops/orders/" + id + "/resolve",
                          "{\"expected_version\":" + version + ",\"reason\":\"" + REASON + "\"}",
                          "X-Request-Id",
                          "e2e-resolve-1");
                  if (r.status() == 409) {
                    assertThat(r.errorCode()).isIn("order_leased", "version_conflict");
                  }
                  return r;
                },
                r -> r.status() == 200);
    JsonNode action = resolved.json().get("action");
    // Compensations look before they act: the provider is asked whether any authorization half
    // happened before the stock is released.
    assertThat(resolved.json().get("state").asString()).isEqualTo("reversing_payment");
    assertThat(action.get("action").asString()).isEqualTo("resolve");
    assertThat(action.get("operator").asString()).isEqualTo("ops");
    assertThat(action.get("previous_state").asString()).isEqualTo("inventory_reserved");
    assertThat(action.get("request_id").asString()).isEqualTo("e2e-resolve-1");

    // 5. It compensates: the stock comes back and the merchant sees why the order failed, but not
    // the operator's internal reason.
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(250))
        .until(
            () -> merchant.get("/v1/orders/" + id).json().get("state").asString(),
            "FAILED"::equals);
    Api.Response done = merchant.get("/v1/orders/" + id);
    assertThat(done.json().at("/failure/code").asString()).isEqualTo("operator_resolved");
    assertThat(done.body()).doesNotContain("INC-1207");
    assertThat(inventory.heldFor("sku-1")).isZero();
    assertThat(inventory.heldFor("sku-2")).isZero();
    assertThat(inventory.stock("sku-1")).isEqualTo(sku1);
    assertThat(inventory.stock("sku-2")).isEqualTo(sku2);
    assertThat(payments.ledgerFor(id)).isEmpty();
    assertThat(payments.paymentsFor(id)).isEmpty();

    // 6. And the alert clears.
    await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofMillis(500))
        .until(() -> stuckAlert(STUCK_STATE).isEmpty());

    // 7. The audit trail names who did it, why, and the span the action was.
    JsonNode audit = ops.get("/ops/orders/" + id + "/actions").json().get("data");
    assertThat(audit).hasSize(1);
    assertThat(audit.get(0).get("reason").asString()).isEqualTo(REASON);
    assertThat(audit.get(0).get("id").asString()).isEqualTo(action.get("id").asString());
    TraceContext actionSpan =
        TraceContext.parse(audit.get(0).get("traceparent").asString()).orElseThrow();
    assertThat(actionSpan.traceId()).isEqualTo(checkout.traceId());
    assertThat(actionSpan.spanId()).isNotEqualTo(order.spanId());

    // 8. Every event reaches the outbox and the consumer, all in the order's trace, the operator's
    // event included: it is filed under the action's id rather than the order's, so it never takes
    // a place in the order's own sequence.
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(250))
        .until(
            () ->
                count("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0
                    && merchant.get("/v1/orders/" + id + "/events").json().get("data").size()
                        == count(
                            "SELECT count(*) FROM outbox WHERE aggregate_id = ?::uuid"
                                + " AND event_type LIKE 'order.%'",
                            id));
    Map<String, String> events = new LinkedHashMap<>();
    for (List<String> row :
        rows(
            "SELECT event_id::text, event_type, traceparent FROM outbox"
                + " WHERE aggregate_id IN (?::uuid, ?::uuid) ORDER BY created_at, aggregate_seq",
            id,
            action.get("id").asString())) {
      assertThat(TraceContext.parse(row.get(2)).orElseThrow().traceId())
          .as("trace of %s", row.get(1))
          .isEqualTo(checkout.traceId());
      events.put(row.get(0), row.get(1));
    }
    assertThat(events).containsValue(OperatorActionLog.ACTION_TAKEN);
    assertThat(events.get(audit.get(0).get("event_id").asString()))
        .isEqualTo(OperatorActionLog.ACTION_TAKEN);
    List<String> states = new ArrayList<>();
    merchant
        .get("/v1/orders/" + id + "/events")
        .json()
        .get("data")
        .forEach(e -> states.add(e.get("state").asString()));
    assertThat(states)
        .containsExactly(
            "PENDING", "INVENTORY_RESERVED", "REVERSING_PAYMENT", "RELEASING_INVENTORY", "FAILED");

    // 9. Following the trace through the instance's log tells the whole story: the merchant's
    // request, the retries against the refusing provider, the operator's action with its reason,
    // the compensation, and the consumer reading each event.
    List<JsonNode> traced =
        logLines().stream()
            .filter(l -> checkout.traceId().equals(l.path(Traces.TRACE_ID).asString("")))
            .toList();
    Map<String, List<String>> byLogger =
        traced.stream()
            .collect(
                Collectors.groupingBy(
                    l -> simpleName(l.path("logger_name").asString("")),
                    LinkedHashMap::new,
                    Collectors.mapping(l -> l.path("message").asString(""), Collectors.toList())));
    assertThat(byLogger.keySet())
        .contains("OrderService", "SagaWorker", "OperatorActions", "TimelineConsumer");
    assertThat(byLogger.get("OrderService")).anyMatch(m -> m.contains("order " + id + " created"));
    assertThat(byLogger.get("SagaWorker"))
        .anyMatch(m -> m.startsWith(STUCK_STATE + " will retry") && m.contains("503"))
        .contains(
            "order PENDING -> INVENTORY_RESERVED",
            "order REVERSING_PAYMENT -> RELEASING_INVENTORY",
            "order RELEASING_INVENTORY -> FAILED");
    assertThat(byLogger.get("OperatorActions"))
        .containsExactly(
            "operator ops resolved order "
                + id
                + ": INVENTORY_RESERVED -> REVERSING_PAYMENT: "
                + REASON);
    assertThat(traced)
        .filteredOn(l -> simpleName(l.path("logger_name").asString("")).equals("OperatorActions"))
        .allMatch(l -> actionSpan.spanId().equals(l.path(Traces.SPAN_ID).asString("")));
    assertThat(byLogger.get("TimelineConsumer")).hasSize(states.size());
    // The order's request span is where the trace enters payflow, and only the request logs in it.
    Set<String> requestSpanLoggers =
        traced.stream()
            .filter(l -> order.spanId().equals(l.path(Traces.SPAN_ID).asString("")))
            .map(l -> simpleName(l.path("logger_name").asString("")))
            .collect(Collectors.toSet());
    assertThat(requestSpanLoggers).containsExactly("OrderService");
    // No other order's work was logged in this trace.
    assertThat(traced)
        .filteredOn(l -> l.has("order_id"))
        .allMatch(l -> id.equals(l.path("order_id").asString("")));
  }

  /** The {@value #ALERT} alert Prometheus holds for {@code state}, pending or firing, if any. */
  private Optional<JsonNode> stuckAlert(String state) throws IOException, InterruptedException {
    URI uri =
        URI.create(
            "http://"
                + prometheus.getHost()
                + ":"
                + prometheus.getMappedPort(9090)
                + "/api/v1/alerts");
    HttpResponse<String> r;
    try (HttpClient http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build()) {
      r =
          http.send(
              HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
              HttpResponse.BodyHandlers.ofString());
    }
    assertThat(r.statusCode()).as(r.body()).isEqualTo(200);
    for (JsonNode a : JSON.readTree(r.body()).at("/data/alerts")) {
      if (ALERT.equals(a.at("/labels/alertname").asString())
          && state.equals(a.at("/labels/state").asString())) {
        return Optional.of(a);
      }
    }
    return Optional.empty();
  }

  /**
   * Prometheus with the shipped rules, scraping the instance the way the compose profile does but
   * every second, through the port Testcontainers forwards from the container to this host.
   */
  @SuppressWarnings("unchecked")
  private void startPrometheus(int managementPort) throws IOException {
    Testcontainers.exposeHostPorts(managementPort);
    Map<String, Object> config = new Yaml().load(Files.readString(SCRAPE_CONFIG));
    Map<String, Object> global = (Map<String, Object>) config.get("global");
    global.put("scrape_interval", "1s");
    global.put("evaluation_interval", "1s");
    List<Map<String, Object>> jobs = (List<Map<String, Object>>) config.get("scrape_configs");
    assertThat(jobs).hasSize(1);
    Map<String, Object> job = jobs.getFirst();
    assertThat(job.get("job_name")).isEqualTo("payflow");
    job.remove("dns_sd_configs");
    job.remove("relabel_configs");
    job.put(
        "static_configs",
        List.of(
            Map.of(
                "targets",
                List.of("host.testcontainers.internal:" + managementPort),
                "labels",
                Map.of("instance", "app:8081"))));
    assertThat((List<String>) config.get("rule_files"))
        .containsExactly("/etc/prometheus/alerts.yml");
    prometheus =
        new GenericContainer<>(DockerImageName.parse(PROMETHEUS_IMAGE))
            .withCopyToContainer(
                Transferable.of(new Yaml().dump(config), 0644), "/etc/prometheus/prometheus.yml")
            .withCopyFileToContainer(
                MountableFile.forHostPath(RULES, 0644), "/etc/prometheus/alerts.yml")
            .withExposedPorts(9090)
            .waitingFor(Wait.forHttp("/-/ready").forPort(9090));
    prometheus.start();
  }

  private void startApp(int appPort, int managementPort) throws IOException {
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
    cmd.add("--payflow.api-keys=acme:" + ApiKeys.hash(TestKeys.ACME));
    cmd.add("--payflow.operator-keys=ops:" + ApiKeys.hash(TestKeys.OPERATOR));
    // Stuck after 5 s instead of 15 minutes, counted every second, and a saga that keeps retrying
    // the refused authorization rather than giving up after 8 attempts or 2 minutes.
    cmd.add("--payflow.ops.stuck-after=5s");
    cmd.add("--payflow.ops.stuck-sample-interval=1s");
    cmd.add("--payflow.saga.max-attempts=100000");
    cmd.add("--payflow.saga.step-timeout=1h");
    cmd.add("--payflow.saga.backoff-cap=1s");
    // The consumer logs each event it applies at DEBUG.
    cmd.add("--logging.level.io.github.laiwf94.payflow.timeline=DEBUG");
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

  /** The instance's structured log records, in the order it wrote them. */
  private List<JsonNode> logLines() throws IOException {
    List<JsonNode> out = new ArrayList<>();
    for (String line : Files.readAllLines(log)) {
      if (line.startsWith("{")) {
        out.add(JSON.readTree(line));
      }
    }
    return out;
  }

  private static String simpleName(String logger) {
    return logger.substring(logger.lastIndexOf('.') + 1);
  }

  private long count(String sql, Object... args) throws SQLException {
    return Long.parseLong(rows(sql, args).getFirst().getFirst());
  }

  private List<List<String>> rows(String sql, Object... args) throws SQLException {
    try (Connection c =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        PreparedStatement ps = c.prepareStatement(sql)) {
      for (int k = 0; k < args.length; k++) {
        ps.setObject(k + 1, args[k]);
      }
      List<List<String>> rows = new ArrayList<>();
      try (ResultSet rs = ps.executeQuery()) {
        int columns = rs.getMetaData().getColumnCount();
        while (rs.next()) {
          List<String> row = new ArrayList<>();
          for (int k = 1; k <= columns; k++) {
            row.add(rs.getString(k));
          }
          rows.add(row);
        }
      }
      return rows;
    }
  }

  private static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }
}
