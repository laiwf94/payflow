package io.github.laiwf94.payflow.schema;

import org.flywaydb.core.api.output.ValidateResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.flyway.autoconfigure.FlywayMigrationStrategy;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Whether the service migrates the database as it starts.
 *
 * <p>By default it does, which suits one instance or {@code docker compose}. Where a separate step
 * migrates first ({@code payflow migrate}, run by the Kubernetes Job in deploy/kubernetes), {@code
 * PAYFLOW_MIGRATE_ON_START=false} makes each instance only check that every migration it knows has
 * been applied, and refuse to start if one has not. Instances then never hold Flyway's lock or run
 * DDL while serving, and a new version can't serve on a schema that isn't ready for it. A schema
 * that is newer than the instance (an older version during a rolling upgrade) passes: migrations
 * are written so that the previous version still runs on them.
 */
@Configuration(proxyBeanMethods = false)
public class SchemaConfig {

  private static final Logger log = LoggerFactory.getLogger(SchemaConfig.class);

  @Bean
  FlywayMigrationStrategy flywayMigrationStrategy(
      @Value("${payflow.schema.migrate-on-start:true}") boolean migrateOnStart) {
    if (migrateOnStart) {
      return flyway -> flyway.migrate();
    }
    return flyway -> {
      ValidateResult result = flyway.validateWithResult();
      if (!result.validationSuccessful) {
        throw new IllegalStateException(
            "the database schema is not the one this version needs, and"
                + " PAYFLOW_MIGRATE_ON_START=false: run `payflow migrate` with this version first ("
                + result.getAllErrorMessages()
                + ")");
      }
      var current = flyway.info().current();
      log.atInfo()
          .addKeyValue("schema_version", current == null ? "none" : current.getVersion().toString())
          .log("database schema checked, not migrated (PAYFLOW_MIGRATE_ON_START=false)");
    };
  }
}
