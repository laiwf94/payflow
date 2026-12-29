package io.github.laiwf94.payflow.schema;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.flywaydb.core.api.output.MigrateResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration;
import org.springframework.boot.flyway.autoconfigure.FlywayMigrationStrategy;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.MapPropertySource;

/**
 * {@code payflow migrate}: applies the database migrations and exits, with status 0 once the schema
 * is current and non-zero if a migration failed or the database could not be reached.
 *
 * <p>It reads the same {@code application.yml} and {@code PAYFLOW_DB_*} settings as the service but
 * starts only a connection pool and Flyway: no web server, no Kafka client, no background job, and
 * none of the service's other settings are needed or checked. Kubernetes runs it as a Job before
 * the Deployment rolls (deploy/kubernetes); instances then run with {@code
 * PAYFLOW_MIGRATE_ON_START=false} (see {@link SchemaConfig}). Two runs at once are safe: Flyway's
 * lock makes the second wait and then find nothing to do.
 *
 * <p>Deliberately not a {@code @Configuration}, so the service's component scan doesn't pick it up.
 */
@ImportAutoConfiguration({DataSourceAutoConfiguration.class, FlywayAutoConfiguration.class})
public class MigrateApplication {

  private static final Logger log = LoggerFactory.getLogger(MigrateApplication.class);

  private final AtomicReference<MigrateResult> result = new AtomicReference<>();

  @Bean
  FlywayMigrationStrategy flywayMigrationStrategy() {
    return flyway -> result.set(flyway.migrate());
  }

  /** Migrates, logs what was applied, and closes everything it opened. */
  public static MigrateResult run(String... args) {
    SpringApplication app = new SpringApplication(MigrateApplication.class);
    app.setWebApplicationType(WebApplicationType.NONE);
    app.setDefaultProperties(Map.of("spring.application.name", "payflow-migrate"));
    app.addInitializers(
        ctx ->
            ctx.getEnvironment()
                .getPropertySources()
                .addFirst(
                    new MapPropertySource(
                        "migrate",
                        // Migrating is the whole point here, whatever the service's setting is.
                        Map.of("spring.flyway.enabled", "true"))));
    try (ConfigurableApplicationContext context = app.run(args)) {
      MigrateResult migrated = context.getBean(MigrateApplication.class).result.get();
      if (migrated == null) {
        throw new IllegalStateException("Flyway did not run");
      }
      String now = schemaVersion(migrated);
      log.atInfo()
          .addKeyValue("migrations_executed", migrated.migrationsExecuted)
          .addKeyValue("schema_version_before", version(migrated.initialSchemaVersion))
          .addKeyValue("schema_version", now)
          .log(
              "database migrated: {} migrations applied, schema at version {}",
              migrated.migrationsExecuted,
              now);
      return migrated;
    }
  }

  /** The version the schema is at now: Flyway leaves the target empty when nothing ran. */
  public static String schemaVersion(MigrateResult migrated) {
    return version(
        migrated.targetSchemaVersion != null
            ? migrated.targetSchemaVersion
            : migrated.initialSchemaVersion);
  }

  /** Flyway reports {@code null} for an empty database. */
  private static String version(String v) {
    return v == null ? "none" : v;
  }
}
