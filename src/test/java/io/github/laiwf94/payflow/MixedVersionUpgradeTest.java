package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.saga.SagaStep;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.ShippingSimulator;
import io.github.laiwf94.payflow.sim.SimulatorApplication;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Containers;
import io.github.laiwf94.payflow.support.LogScan;
import io.github.laiwf94.payflow.support.TestKeys;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * A rolling upgrade from the previous release to this build, with both as child processes on one
 * database and orders arriving the whole time. The previous release's jar is built from source by
 * the {@code previousBootJar} Gradle task: the newest release tag before this commit, or the parent
 * commit while there is none.
 *
 * <p>The steps are a rolling deploy's: the previous release runs alone on the schema it knows; this
 * build's {@code payflow migrate} applies the new migrations under it while it serves; this build
 * starts beside it without migrating, and both take orders and run saga steps; then the previous
 * release is stopped with SIGTERM while steps and requests are in flight, and this build finishes
 * everything. The fake providers run in this JVM, so their ledgers see both processes.
 *
 * <p>The invariants are the chaos properties' money and stock rules: every order reaches COMPLETED,
 * is authorized and captured exactly once for its amount, ships once, and has its five events once
 * each in the timeline; a request retried on the other instance with the same key never makes a
 * second order; and no order is left leased or below this build's {@link SagaStep#VERSION}.
 */
class MixedVersionUpgradeTest {

  private static final String SIM_KEY = "mixed-version-simulator-key-01";
  private static final String SECRET_KEY = secretKey();
  private static final Pattern TRANSITION = Pattern.compile("order [A-Z_]+ -> [A-Z_]+");

  /** Orders each phase creates before the test moves on. */
  private static final int PER_PHASE = 60;

  static {
    LogScan.secret(SIM_KEY);
    LogScan.secret(SECRET_KEY.substring(SECRET_KEY.indexOf(':') + 1));
  }

  private ConfigurableApplicationContext simulators;
  private final List<Process> processes = new ArrayList<>();
  private String url;
  private String topic;
  private Thread load;
  private volatile boolean loading;
  private final AtomicReference<Throwable> loadFailure = new AtomicReference<>();

  /** The instances the load sends to, in turn; a request that fails on one goes to the next. */
  private final List<Integer> live = new CopyOnWriteArrayList<>();

  /** Every order the load created, by id, with the port of the instance that answered first. */
  private final Map<String, Integer> created = new ConcurrentHashMap<>();

  @BeforeEach
  void start() throws SQLException {
    simulators =
        SimulatorApplication.start("--server.port=0", "--payflow.simulator.key=" + SIM_KEY);
    String id = UUID.randomUUID().toString().replace("-", "");
    String db = "mixed_" + id;
    try (Connection c = connect(Containers.POSTGRES.getJdbcUrl())) {
      c.createStatement().execute("CREATE DATABASE " + db);
    }
    url = Containers.POSTGRES.getJdbcUrl().replaceFirst("/payflow(?=\\?|$)", "/" + db);
    topic = "payflow.mixed-" + id;
  }

  @AfterEach
  void stop() throws InterruptedException {
    loading = false;
    if (load != null) {
      load.join(10_000);
    }
    processes.forEach(Process::destroyForcibly);
    simulators.close();
  }

  @Test
  void ordersKeepFlowingThroughARollingUpgradeFromThePreviousRelease() throws Exception {
    Faults faults = simulators.getBean(Faults.class);
    PaymentProviderSimulator payments = simulators.getBean(PaymentProviderSimulator.class);
    ShippingSimulator shipping = simulators.getBean(ShippingSimulator.class);
    faults.reset(new SplittableRandom(11));
    // Slow money calls, so steps are mid-flight on the previous release when it is stopped.
    FaultPlan slow = new FaultPlan(0, 0, 0, Duration.ofMillis(150), List.of());
    faults.set("payment.authorize", slow);
    faults.set("payment.capture", slow);

    String run = UUID.randomUUID().toString();
    Path oldLog = Path.of("build", "mixed-version-previous-" + run + ".log");
    Path newLog = Path.of("build", "mixed-version-current-" + run + ".log");
    Path migrateLog = Path.of("build", "mixed-version-migrate-" + run + ".log");

    // 1. The previous release alone, migrating the empty database to the schema it knows.
    String previousJar = System.getProperty("payflow.previousJar");
    assertThat(Path.of(previousJar))
        .as("the previous release's jar; ./gradlew previousBootJar builds it")
        .isRegularFile();
    int oldPort = freePort();
    Process old = startApp(previousJar, oldPort, true, oldLog);
    List<String> before = applied();
    assertThat(before).as("the previous release migrated its own schema").isNotEmpty();
    assertThat(hasColumn("orders", "step_version"))
        .as("the previous release predates the step version")
        .isFalse();
    live.add(oldPort);
    startLoad();
    awaitCreated(oldPort, PER_PHASE);

    // 2. This build's migrations, applied while the previous release serves on the schema.
    List<String> shipped = shippedVersions();
    Process migrate = migrate(migrateLog);
    assertThat(migrate.waitFor(90, TimeUnit.SECONDS)).isTrue();
    String migrated = Files.readString(migrateLog, StandardCharsets.UTF_8);
    assertThat(migrate.exitValue()).as(migrated).isZero();
    assertThat(migrated)
        .contains("database migrated: " + (shipped.size() - before.size()) + " migrations applied")
        .contains("schema at version " + shipped.getLast());
    assertThat(applied()).isEqualTo(shipped);
    assertThat(old.isAlive()).as("the previous release is still running").isTrue();

    // 3. This build beside it, checking the schema rather than migrating it, both under load.
    int newPort = freePort();
    Process current = startApp(System.getProperty("payflow.bootJar"), newPort, false, newLog);
    assertThat(applied()).as("this build only checked the schema").isEqualTo(shipped);
    long oldSteps = transitions(oldLog);
    live.add(newPort);
    awaitCreated(newPort, PER_PHASE);
    await()
        .atMost(Duration.ofSeconds(60))
        .until(() -> transitions(oldLog) > oldSteps + 20 && transitions(newLog) > 20);
    int createdByOld = count(oldPort);

    // 4. The previous release stopped mid-load: requests to it fail over, its steps hand back.
    long stopping = System.nanoTime();
    old.destroy();
    assertThat(old.waitFor(30, TimeUnit.SECONDS)).isTrue();
    assertThat(old.exitValue()).isEqualTo(143);
    live.remove(Integer.valueOf(oldPort));
    assertThat(Duration.ofNanos(System.nanoTime() - stopping)).isLessThan(Duration.ofSeconds(20));
    assertThat(Files.readString(oldLog, StandardCharsets.UTF_8)).contains("saga worker stopped");
    int createdByNew = count(newPort);
    awaitCreated(newPort, createdByNew + PER_PHASE);
    loading = false;
    load.join(30_000);
    assertThat(loadFailure.get()).as("the load ran without a failed order").isNull();
    assertThat(createdByOld).isGreaterThanOrEqualTo(PER_PHASE);

    // 5. Everything finishes on this build, exactly once.
    List<String> ids = List.copyOf(created.keySet());
    assertThat(ids.size()).isGreaterThanOrEqualTo(3 * PER_PHASE);
    await()
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofMillis(500))
        .until(() -> scalar("SELECT count(*) FROM orders WHERE state <> 'COMPLETED'") == 0);
    assertThat(scalar("SELECT count(*) FROM orders"))
        .as("a retry on the other instance made no second order")
        .isEqualTo(ids.size());
    assertThat(scalar("SELECT count(*) FROM orders WHERE lease_token IS NOT NULL")).isZero();
    assertThat(scalar("SELECT count(*) FROM orders WHERE captured_minor <> amount_minor")).isZero();
    assertThat(
            scalar(
                "SELECT count(*) FROM orders WHERE step_version <> " + SagaStep.VERSION + "::int"))
        .isZero();
    for (String id : ids) {
      assertThat(payments.ledgerFor(id))
          .as("ledger of %s", id)
          .extracting(PaymentProviderSimulator.LedgerEntry::operation)
          .containsExactly("authorize", "capture");
      assertThat(payments.ledgerFor(id))
          .allSatisfy(e -> assertThat(e.amount()).as("amount for %s", id).isEqualTo(2500));
      assertThat(shipping.shipment(id)).as("shipment of %s", id).isPresent();
    }
    // The previous release's consumer left the group cleanly, so the timeline catches up quickly.
    await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofMillis(500))
        .until(
            () ->
                scalar(
                        """
                        SELECT count(*) FROM orders o
                        WHERE (SELECT count(*) FROM order_timeline t WHERE t.order_id = o.id) <> 5
                        """)
                    == 0);
    assertThat(
            scalar(
                """
                SELECT count(*) FROM (SELECT order_id, event_type FROM order_timeline
                                      GROUP BY 1, 2 HAVING count(*) > 1) d
                """))
        .as("each event once")
        .isZero();
    current.destroy();
    assertThat(current.waitFor(30, TimeUnit.SECONDS)).isTrue();
  }

  /** Sends orders at about 40 a second, each under one idempotency key across every retry. */
  private void startLoad() {
    loading = true;
    load =
        Thread.ofVirtual()
            .name("mixed-version-load")
            .start(
                () -> {
                  int turn = 0;
                  try {
                    while (loading) {
                      create(turn++);
                      Thread.sleep(25);
                    }
                  } catch (Throwable t) {
                    loadFailure.set(t);
                  }
                });
  }

  /**
   * Creates one order, trying the live instances in turn from {@code turn}. A connection refused, a
   * reset from an instance going down, or a 5xx, moves on to the next with the same key.
   */
  private void create(int turn) throws InterruptedException {
    String key = UUID.randomUUID().toString();
    String last = "no instance";
    for (int attempt = 0; attempt < 100; attempt++) {
      List<Integer> ports = List.copyOf(live);
      int port = ports.get(Math.floorMod(turn + attempt, ports.size()));
      try {
        Api.Response r =
            new Api(port, TestKeys.ACME)
                .post("/v1/orders", Api.orderBody(), "Idempotency-Key", key);
        if (r.status() == 201) {
          created.putIfAbsent(r.json().get("id").asString(), port);
          return;
        }
        last = r.status() + " " + r.body();
        if (r.status() < 500 && r.status() != 409 && r.status() != 429) {
          throw new AssertionError("order refused: " + last);
        }
      } catch (IllegalStateException e) {
        last = String.valueOf(e.getCause());
      }
      Thread.sleep(100);
    }
    throw new AssertionError("no instance took the order: " + last);
  }

  private void awaitCreated(int port, int atLeast) {
    await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofMillis(100))
        .until(
            () -> {
              if (loadFailure.get() != null) {
                throw new AssertionError("the load failed", loadFailure.get());
              }
              return count(port) >= atLeast;
            });
  }

  private int count(int port) {
    return (int) created.values().stream().filter(p -> p == port).count();
  }

  private static long transitions(Path log) throws IOException {
    Matcher m = TRANSITION.matcher(Files.readString(log, StandardCharsets.UTF_8));
    long n = 0;
    while (m.find()) {
      n++;
    }
    return n;
  }

  /** Runs one instance on the shared database and waits for it to be ready. */
  private Process startApp(String jar, int port, boolean migrateOnStart, Path log)
      throws IOException {
    int simPort = ((WebServerApplicationContext) simulators).getWebServer().getPort();
    String sim = "http://127.0.0.1:" + simPort + "/sim";
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.add("-Xmx384m");
    cmd.add("-jar");
    cmd.add(jar);
    cmd.add("--server.port=" + port);
    cmd.add("--management.server.port=0");
    cmd.add("--spring.datasource.url=" + url);
    cmd.add("--spring.datasource.username=" + Containers.POSTGRES.getUsername());
    cmd.add("--spring.datasource.password=" + Containers.POSTGRES.getPassword());
    cmd.add("--spring.kafka.bootstrap-servers=" + Containers.REDPANDA.getBootstrapServers());
    cmd.add("--payflow.outbox.topic=" + topic);
    cmd.add("--payflow.outbox.ops-topic=" + topic + "-ops");
    cmd.add("--payflow.schema.migrate-on-start=" + migrateOnStart);
    cmd.add("--payflow.simulator.enabled=false");
    // One key for both, so either can open the addresses the other sealed.
    cmd.add("--payflow.secret-keys=" + SECRET_KEY);
    cmd.add("--payflow.rate-limit.enabled=false");
    for (String dep :
        List.of(
            "payment:payments",
            "inventory:inventory/reservations",
            "shipping:shipping/shipments")) {
      String[] p = dep.split(":", 2);
      cmd.add("--payflow.dependencies." + p[0] + ".base-url=" + sim + "/" + p[1]);
      cmd.add("--payflow.dependencies." + p[0] + ".api-key=" + SIM_KEY);
    }
    cmd.add("--payflow.saga.lease=5s");
    cmd.add("--payflow.saga.shutdown-grace=5s");
    cmd.add("--payflow.api-keys=acme:" + ApiKeys.hash(TestKeys.ACME));
    Process p =
        new ProcessBuilder(cmd)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()))
            .start();
    processes.add(p);
    Api health = new Api(port, null);
    await()
        .atMost(Duration.ofSeconds(90))
        .pollInterval(Duration.ofMillis(200))
        .ignoreExceptions()
        .until(
            () -> {
              if (!p.isAlive()) {
                throw new AssertionError(
                    "exited at start:\n" + Files.readString(log, StandardCharsets.UTF_8));
              }
              return health.get("/readyz").status() == 200;
            });
    return p;
  }

  /** This build's {@code payflow migrate}, configured from the environment as the Job is. */
  private Process migrate(Path log) throws IOException {
    ProcessBuilder pb =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar",
                System.getProperty("payflow.bootJar"),
                "migrate")
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.to(log.toFile()));
    pb.environment().keySet().removeIf(k -> k.startsWith("PAYFLOW_"));
    pb.environment()
        .putAll(
            Map.of(
                "PAYFLOW_DB_URL", url,
                "PAYFLOW_DB_USER", Containers.POSTGRES.getUsername(),
                "PAYFLOW_DB_PASSWORD", Containers.POSTGRES.getPassword()));
    Process p = pb.start();
    processes.add(p);
    return p;
  }

  /** Every migration the build ships, as Flyway versions, in order. */
  private static List<String> shippedVersions() throws IOException {
    try (Stream<Path> files = Files.list(Path.of("src/main/resources/db/migration"))) {
      return files
          .map(f -> f.getFileName().toString())
          .filter(n -> n.matches("V\\d+__.+\\.sql"))
          .map(n -> n.substring(1, n.indexOf("__")))
          .sorted(Comparator.comparingInt(Integer::parseInt))
          .toList();
    }
  }

  /** The versions of the successful migrations in the database, in the order they ran. */
  private List<String> applied() throws SQLException {
    List<String> versions = new ArrayList<>();
    try (Connection c = connect(url);
        ResultSet rs =
            c.createStatement()
                .executeQuery(
                    """
                    SELECT version FROM flyway_schema_history
                    WHERE success AND version IS NOT NULL ORDER BY installed_rank
                    """)) {
      while (rs.next()) {
        versions.add(rs.getString(1));
      }
    }
    return versions;
  }

  private boolean hasColumn(String table, String column) throws SQLException {
    return scalar(
            "SELECT count(*) FROM information_schema.columns WHERE table_name = '"
                + table
                + "' AND column_name = '"
                + column
                + "'")
        > 0;
  }

  private long scalar(String sql) throws SQLException {
    try (Connection c = connect(url);
        ResultSet rs = c.createStatement().executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static Connection connect(String jdbcUrl) throws SQLException {
    return DriverManager.getConnection(
        jdbcUrl, Containers.POSTGRES.getUsername(), Containers.POSTGRES.getPassword());
  }

  private static String secretKey() {
    byte[] key = new byte[32];
    new SecureRandom().nextBytes(key);
    return "mixed:" + Base64.getEncoder().encodeToString(key);
  }

  private static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }
}
