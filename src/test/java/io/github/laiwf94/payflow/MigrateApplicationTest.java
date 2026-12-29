package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.schema.MigrateApplication;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.support.Containers;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.flywaydb.core.api.output.MigrateResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * {@code payflow migrate} and {@code PAYFLOW_MIGRATE_ON_START=false}: the split the Kubernetes
 * manifests rely on, where a Job migrates and the instances only check.
 */
class MigrateApplicationTest {

  @TempDir Path tmp;

  /** Every migration the build ships, as Flyway versions ("58"), in order. */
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

  /** A new, empty database on the shared server. */
  private static String freshDatabase() throws SQLException {
    String db = "migrate_" + UUID.randomUUID().toString().replace("-", "");
    try (Connection c = connect(Containers.POSTGRES.getJdbcUrl())) {
      c.createStatement().execute("CREATE DATABASE " + db);
    }
    return Containers.POSTGRES.getJdbcUrl().replaceFirst("/payflow(?=\\?|$)", "/" + db);
  }

  private static Connection connect(String url) throws SQLException {
    return DriverManager.getConnection(url, "payflow", "payflow");
  }

  private static long count(String url, String sql) throws SQLException {
    try (Connection c = connect(url);
        var rs = c.createStatement().executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static boolean hasTable(String url, String table) throws SQLException {
    return count(url, "SELECT count(*) FROM pg_tables WHERE tablename = '" + table + "'") > 0;
  }

  private static String[] db(String url, String... more) {
    List<String> args =
        new ArrayList<>(
            List.of(
                "--spring.datasource.url=" + url,
                "--spring.datasource.username=payflow",
                "--spring.datasource.password=payflow"));
    args.addAll(List.of(more));
    return args.toArray(String[]::new);
  }

  /** The service without its web server and background jobs, on the given database. */
  private static ConfigurableApplicationContext service(String url, String... more) {
    List<String> args =
        new ArrayList<>(
            List.of(
                "--spring.config.location=classpath:/application.yml",
                "--spring.main.web-application-type=none",
                "--payflow.saga.enabled=false",
                "--payflow.outbox.enabled=false",
                "--payflow.timeline.enabled=false",
                "--payflow.webhooks.enabled=false",
                "--payflow.timers.enabled=false",
                "--payflow.archive.enabled=false",
                "--payflow.reencrypt.enabled=false",
                "--payflow.reconciliation.enabled=false",
                "--payflow.api-keys=migrate:" + ApiKeys.hash(ApiKeys.generate())));
    args.addAll(List.of(more));
    return PayflowApplication.start(db(url, args.toArray(String[]::new)));
  }

  @Test
  void migratesAnEmptyDatabaseToTheLastShippedVersionAndThenHasNothingToDo() throws Exception {
    List<String> versions = shippedVersions();
    String url = freshDatabase();

    MigrateResult first = MigrateApplication.run(db(url));
    assertThat(first.migrationsExecuted).isEqualTo(versions.size());
    assertThat(MigrateApplication.schemaVersion(first)).isEqualTo(versions.getLast());
    assertThat(count(url, "SELECT count(*) FROM flyway_schema_history WHERE success"))
        .isEqualTo(versions.size());
    // Only the schema: the service's own start-up work, such as importing API keys, didn't run.
    assertThat(count(url, "SELECT count(*) FROM api_keys")).isZero();

    MigrateResult again = MigrateApplication.run(db(url));
    assertThat(again.migrationsExecuted).isZero();
    assertThat(MigrateApplication.schemaVersion(again)).isEqualTo(versions.getLast());
  }

  @Test
  void anInstanceThatDoesNotMigrateRefusesAnOldSchemaAndStartsOnACurrentOne() throws Exception {
    String url = freshDatabase();
    assertThatThrownBy(() -> service(url, "--payflow.schema.migrate-on-start=false"))
        .rootCause()
        .hasMessageContaining("run `payflow migrate`")
        .hasMessageContaining("PAYFLOW_MIGRATE_ON_START=false");
    assertThat(hasTable(url, "orders")).as("nothing was migrated").isFalse();

    // Part way: the first migrations only, as an older release would have left it.
    MigrateApplication.run(db(url, "--spring.flyway.target=10"));
    assertThatThrownBy(() -> service(url, "--payflow.schema.migrate-on-start=false"))
        .rootCause()
        .hasMessageContaining("run `payflow migrate`");
    assertThat(count(url, "SELECT max(installed_rank) FROM flyway_schema_history"))
        .as("the check applied nothing")
        .isEqualTo(10);

    MigrateApplication.run(db(url));
    try (var app = service(url, "--payflow.schema.migrate-on-start=false")) {
      assertThat(app.isRunning()).isTrue();
      assertThat(count(url, "SELECT count(*) FROM api_keys WHERE merchant_id = 'migrate'"))
          .isEqualTo(1);
    }
  }

  @Test
  void anInstanceThatDoesNotMigrateStartsOnASchemaANewerVersionMigrated() throws Exception {
    String url = freshDatabase();
    MigrateApplication.run(db(url));
    // What the next release's expand migration leaves behind, as this version sees it: an applied
    // migration it doesn't know. The previous version keeps running during a rolling upgrade.
    try (Connection c = connect(url)) {
      c.createStatement()
          .execute(
              """
              ALTER TABLE orders ADD COLUMN next_release_note text;
              INSERT INTO flyway_schema_history (installed_rank, version, description, type,
                  script, checksum, installed_by, execution_time, success)
              SELECT max(installed_rank) + 1, '100000', 'next release', 'SQL',
                  'V100000__next_release.sql', 1, current_user, 1, true
              FROM flyway_schema_history
              """);
    }
    try (var app = service(url, "--payflow.schema.migrate-on-start=false")) {
      assertThat(app.isRunning()).isTrue();
    }
    // The default still migrates on start, and is just as happy with a newer schema.
    try (var app = service(url)) {
      assertThat(app.isRunning()).isTrue();
    }
  }

  /** The packaged jar, configured the way the Kubernetes Job configures it: environment only. */
  private Process jar(Map<String, String> env, Path log, String... args) throws IOException {
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.add("-jar");
    cmd.add(System.getProperty("payflow.bootJar"));
    cmd.addAll(List.of(args));
    ProcessBuilder pb =
        new ProcessBuilder(cmd)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.to(log.toFile()));
    // Only what the Job's environment gives it: nothing the service would need to start.
    pb.environment().keySet().removeIf(k -> k.startsWith("PAYFLOW_"));
    pb.environment().putAll(env);
    return pb.start();
  }

  private static int exit(Process p, Path log) throws Exception {
    if (!p.waitFor(60, TimeUnit.SECONDS)) {
      p.destroyForcibly();
      throw new AssertionError(
          "payflow migrate still running after 60 s:\n"
              + Files.readString(log, StandardCharsets.UTF_8));
    }
    return p.exitValue();
  }

  @Test
  void thePackagedJarMigratesFromTheEnvironmentAndExitsWithAStatusThatSaysHowItWent()
      throws Exception {
    List<String> versions = shippedVersions();
    String url = freshDatabase();
    Path log = tmp.resolve("migrate.log");

    long started = System.nanoTime();
    int status =
        exit(
            jar(
                Map.of(
                    "PAYFLOW_DB_URL", url,
                    "PAYFLOW_DB_USER", "payflow",
                    "PAYFLOW_DB_PASSWORD", "payflow"),
                log,
                "migrate"),
            log);
    Duration took = Duration.ofNanos(System.nanoTime() - started);
    String out = Files.readString(log, StandardCharsets.UTF_8);
    assertThat(status).as(out).isZero();
    assertThat(out)
        .contains("database migrated: " + versions.size() + " migrations applied")
        .contains("schema at version " + versions.getLast())
        // Only the pool and Flyway: no web server, no Kafka client, not the service itself.
        .doesNotContain("Tomcat")
        .doesNotContain("org.apache.kafka")
        .doesNotContain("BuildVersion");
    assertThat(count(url, "SELECT count(*) FROM flyway_schema_history WHERE success"))
        .isEqualTo(versions.size());
    assertThat(took).as("migrating an empty database").isLessThan(Duration.ofSeconds(45));

    // A database it can't reach: a port nothing listens on.
    int closed;
    try (ServerSocket s = new ServerSocket(0)) {
      closed = s.getLocalPort();
    }
    Path failed = tmp.resolve("unreachable.log");
    int refused =
        exit(
            jar(
                Map.of(
                    "PAYFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:" + closed + "/payflow",
                    "PAYFLOW_DB_USER", "payflow",
                    "PAYFLOW_DB_PASSWORD", "payflow"),
                failed,
                "migrate"),
            failed);
    assertThat(refused).as(Files.readString(failed, StandardCharsets.UTF_8)).isNotZero();
  }
}
