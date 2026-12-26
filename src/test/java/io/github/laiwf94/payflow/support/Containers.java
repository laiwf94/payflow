package io.github.laiwf94.payflow.support;

import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

/** Containers shared by every test in the JVM. Started once, stopped by Testcontainers' reaper. */
public final class Containers {

  public static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer(DockerImageName.parse("postgres:17.10-alpine"))
          .withDatabaseName("payflow")
          .withUsername("payflow")
          .withPassword("payflow")
          // Every cached Spring test context keeps its own pool. The WAL relay's tests stream
          // logical replication slots.
          .withCommand(
              "postgres",
              "-c",
              "max_connections=300",
              "-c",
              "wal_level=logical",
              "-c",
              "max_replication_slots=20",
              "-c",
              "max_wal_senders=20")
          .withSharedMemorySize(512L * 1024 * 1024);

  public static final RedpandaContainer REDPANDA =
      new RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v25.2.9");

  static {
    POSTGRES.start();
    REDPANDA.start();
  }

  private Containers() {}
}
