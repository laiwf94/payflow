package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.outbox.OutboxPartitions.Drop;
import io.github.laiwf94.payflow.outbox.OutboxPartitions.Partition;
import io.github.laiwf94.payflow.support.Containers;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * V38 and V39 on a database an older release left with events in its outbox: the old table becomes
 * the first partition without a row being copied, ids carry on from the same sequence, events after
 * today go to their own days, and the old table is dropped like any other day once its events are
 * published. Runs on a database of its own, migrated step by step.
 */
class OutboxPartitionMigrationTest {

  private final String database = "migrate_" + UUID.randomUUID().toString().replace("-", "");
  private String url;

  @BeforeEach
  void createDatabase() throws SQLException {
    try (Connection c = admin();
        Statement s = c.createStatement()) {
      s.execute("CREATE DATABASE " + database);
    }
    String base = Containers.POSTGRES.getJdbcUrl();
    url = base.substring(0, base.lastIndexOf('/') + 1) + database;
  }

  @AfterEach
  void dropDatabase() throws SQLException {
    try (Connection c = admin();
        Statement s = c.createStatement()) {
      s.execute("DROP DATABASE IF EXISTS " + database + " WITH (FORCE)");
    }
  }

  private static Connection admin() throws SQLException {
    return DriverManager.getConnection(
        Containers.POSTGRES.getJdbcUrl(),
        Containers.POSTGRES.getUsername(),
        Containers.POSTGRES.getPassword());
  }

  private Flyway flyway(String target) {
    return Flyway.configure()
        .dataSource(url, Containers.POSTGRES.getUsername(), Containers.POSTGRES.getPassword())
        .locations("classpath:db/migration")
        .configuration(Map.of("flyway.postgresql.transactional.lock", "false"))
        .target(target)
        .load();
  }

  @Test
  void theOldTableBecomesTheFirstPartitionAndIsDroppedOnceItsEventsArePublished() {
    flyway("37").migrate();
    DriverManagerDataSource ds =
        new DriverManagerDataSource(
            url, Containers.POSTGRES.getUsername(), Containers.POSTGRES.getPassword());
    JdbcClient jdbc = JdbcClient.create(ds);
    TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    // Two events published ten days ago and one still waiting, as an older release leaves them.
    UUID order = UUID.randomUUID();
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, created_at, published_at)
            VALUES (gen_random_uuid(), :o, 1, 'order.created', '{}', 'c', now() - interval '10 days',
                       now() - interval '10 days'),
                   (gen_random_uuid(), :o, 2, 'order.completed', '{}', 'c',
                       now() - interval '10 days', now() - interval '10 days'),
                   (gen_random_uuid(), :o, 3, 'order.refunded', '{}', 'c', now(), NULL)
            """)
        .param("o", order)
        .update();
    long lastOldId = jdbc.sql("SELECT max(id) FROM outbox").query(Long.class).single();

    flyway("latest").migrate();

    LocalDate today =
        jdbc.sql("SELECT (now() AT TIME ZONE 'UTC')::date").query(LocalDate.class).single();
    OutboxProperties props =
        new OutboxProperties(
            true,
            "t",
            "t-ops",
            1,
            (short) 1,
            Duration.ofMillis(10),
            10,
            Duration.ofSeconds(1),
            Duration.ofDays(7),
            3,
            Duration.ofMillis(200));
    OutboxPartitions partitions =
        new OutboxPartitions(jdbc, tx, props, new OutboxSent(jdbc, "payflow_outbox"));
    List<Partition> all = partitions.partitions();
    assertThat(all)
        .extracting(Partition::name)
        .containsExactly(
            "outbox_legacy",
            OutboxPartitions.name(today.plusDays(1)),
            OutboxPartitions.name(today.plusDays(2)),
            OutboxPartitions.name(today.plusDays(3)),
            OutboxPartitions.DEFAULT);
    assertThat(all.getFirst().from()).isNull();
    assertThat(all.getFirst().to()).isEqualTo(OutboxPartitions.start(today.plusDays(1)));
    // Nothing was copied: the rows are where they were, under the same ids.
    assertThat(jdbc.sql("SELECT count(*) FROM outbox_legacy").query(Integer.class).single())
        .isEqualTo(3);
    assertThat(
            jdbc.sql("SELECT array_agg(aggregate_seq ORDER BY id)::text FROM outbox")
                .query(String.class)
                .single())
        .isEqualTo("{1,2,3}");

    // A new event of today still goes to the old table, tomorrow's to its own day; ids go on.
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, created_at)
            VALUES (gen_random_uuid(), :o, 4, 't', '{}', 'c', now()),
                   (gen_random_uuid(), :o, 5, 't', '{}', 'c', now() + interval '1 day')
            """)
        .param("o", order)
        .update();
    assertThat(
            jdbc.sql(
                    """
                    SELECT string_agg(tableoid::regclass::text, ',' ORDER BY aggregate_seq)
                    FROM outbox WHERE aggregate_seq >= 4
                    """)
                .query(String.class)
                .single())
        .isEqualTo("outbox_legacy," + OutboxPartitions.name(today.plusDays(1)));
    assertThat(
            jdbc.sql("SELECT min(id) FROM outbox WHERE aggregate_seq >= 4")
                .query(Long.class)
                .single())
        .isGreaterThan(lastOldId);

    // Maintenance fills in yesterday and today only where nothing covers them: the old table does.
    partitions.maintain();
    assertThat(partitions.partitions()).extracting(Partition::name).contains("outbox_legacy");
    assertThat(partitions.partitions())
        .extracting(Partition::name)
        .doesNotContain(OutboxPartitions.name(today), OutboxPartitions.name(today.minusDays(1)));

    // The old table goes like any other day once nothing in it waits for Kafka.
    assertThat(partitions.drop("outbox_legacy")).isEqualTo(Drop.HOLDS_UNPUBLISHED);
    jdbc.sql("UPDATE outbox SET published_at = now() WHERE published_at IS NULL").update();
    assertThat(partitions.drop("outbox_legacy")).isEqualTo(Drop.DROPPED);
    assertThat(jdbc.sql("SELECT count(*) FROM outbox").query(Integer.class).single()).isEqualTo(1);
    // The sequence belongs to the new table and survived the drop.
    assertThat(
            jdbc.sql("SELECT pg_get_serial_sequence('outbox', 'id')").query(String.class).single())
        .isEqualTo("public.outbox_id_seq");
  }
}
