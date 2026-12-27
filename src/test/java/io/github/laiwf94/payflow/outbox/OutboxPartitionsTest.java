package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.outbox.OutboxPartitions.Drop;
import io.github.laiwf94.payflow.outbox.OutboxPartitions.Partition;
import io.github.laiwf94.payflow.support.Db;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The outbox's daily partitions against real Postgres: what maintenance creates and drops, that it
 * never holds writers up for longer than its lock timeout, and that the relay's queries read only
 * the partitions at or after the relay's horizon.
 *
 * <p>Other test contexts may run partition maintenance in the background. These tests work on days
 * that maintenance leaves alone (well after today), or hold maintenance's advisory lock while they
 * set up a day it would otherwise drop.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class OutboxPartitionsTest {

  private static final Pattern RELATION = Pattern.compile("\"Relation Name\": \"([^\"]+)\"");

  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;
  @Autowired OutboxPartitions partitions;

  private LocalDate today;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    today = jdbc.sql("SELECT (now() AT TIME ZONE 'UTC')::date").query(LocalDate.class).single();
  }

  /** Days this class creates beyond what maintenance keeps, removed again after each test. */
  @AfterEach
  void dropFarDays() {
    Db.truncateAll(jdbc);
    for (Partition p : partitions.partitions()) {
      if (p.from() != null && p.from().isAfter(OutboxPartitions.start(today.plusDays(5)))) {
        assertThat(partitions.drop(p.name())).isEqualTo(Drop.DROPPED);
      }
    }
  }

  private Set<String> names() {
    Set<String> out = new HashSet<>();
    partitions.partitions().forEach(p -> out.add(p.name()));
    return out;
  }

  private void insert(Instant createdAt, boolean published) {
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, created_at, published_at)
            VALUES (gen_random_uuid(), gen_random_uuid(), 1, 'order.test', '{}', 'corr', :at,
                CASE WHEN :published THEN :at END)
            """)
        .param("at", createdAt.atOffset(ZoneOffset.UTC))
        .param("published", published)
        .update();
  }

  private String partitionOf(UUID aggregate) {
    return jdbc.sql("SELECT tableoid::regclass::text FROM outbox WHERE aggregate_id = :a")
        .param("a", aggregate)
        .query(String.class)
        .single();
  }

  @Test
  void maintenanceKeepsYesterdayTodayAndTheDaysAheadWithADefaultForEverythingElse() {
    partitions.maintain();
    Set<String> names = names();
    for (int d = -1; d <= 3; d++) {
      assertThat(names).contains(OutboxPartitions.name(today.plusDays(d)));
    }
    assertThat(names).contains(OutboxPartitions.DEFAULT);
    List<Partition> all = partitions.partitions();
    assertThat(all.getLast().name()).isEqualTo(OutboxPartitions.DEFAULT);
    Partition day =
        all.stream()
            .filter(p -> p.name().equals(OutboxPartitions.name(today)))
            .findAny()
            .orElseThrow();
    assertThat(day.from()).isEqualTo(OutboxPartitions.start(today));
    assertThat(day.to()).isEqualTo(OutboxPartitions.start(today.plusDays(1)));
    // A second round has nothing to do.
    assertThat(partitions.maintain().created()).isEmpty();

    // Events go to their day; an event on a day with no partition goes to the default.
    UUID now = UUID.randomUUID();
    UUID far = UUID.randomUUID();
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, created_at)
            VALUES (gen_random_uuid(), :now, 1, 't', '{}', 'c', now()),
                   (gen_random_uuid(), :far, 1, 't', '{}', 'c', now() + interval '400 days')
            """)
        .param("now", now)
        .param("far", far)
        .update();
    assertThat(partitionOf(now)).isEqualTo(OutboxPartitions.name(today));
    assertThat(partitionOf(far)).isEqualTo(OutboxPartitions.DEFAULT);
  }

  @Test
  void aDayPastRetentionIsDroppedOnlyOnceEveryEventInItIsPublished() {
    LocalDate old = today.minusDays(30);
    String name = OutboxPartitions.name(old);
    // Under maintenance's own lock, so a background round can't drop the day before it has rows.
    tx.executeWithoutResult(
        s -> {
          jdbc.sql("SELECT 1 FROM pg_advisory_xact_lock(:k)")
              .param("k", OutboxPartitions.LOCK_KEY)
              .query(Integer.class)
              .single();
          assertThat(partitions.create(old)).isTrue();
          insert(OutboxPartitions.start(old).plusSeconds(60), true);
          insert(OutboxPartitions.start(old).plusSeconds(120), false);
        });
    assertThat(names()).contains(name);
    assertThat(partitions.drop(name)).isEqualTo(Drop.HOLDS_UNPUBLISHED);

    partitions.maintain();
    assertThat(names()).contains(name);
    assertThat(jdbc.sql("SELECT count(*) FROM " + name).query(Integer.class).single()).isEqualTo(2);

    jdbc.sql("UPDATE outbox SET published_at = now() WHERE published_at IS NULL").update();
    partitions.maintain();
    assertThat(names()).doesNotContain(name);
    assertThat(jdbc.sql("SELECT count(*) FROM outbox").query(Integer.class).single()).isZero();
    assertThat(partitions.drop(name)).isEqualTo(Drop.NOT_A_PARTITION);
    assertThat(partitions.drop(OutboxPartitions.DEFAULT)).isEqualTo(Drop.NOT_A_PARTITION);
    assertThat(partitions.drop("outbox; DROP TABLE orders")).isEqualTo(Drop.NOT_A_PARTITION);
  }

  @Test
  void aDayPastRetentionIsKeptWhileAnUnfinishedReplayCoversItAndDroppedOnceItIsDone() {
    LocalDate old = today.minusDays(20);
    String name = OutboxPartitions.name(old);
    EventReplayStore replays = new EventReplayStore(jdbc, new OutboxSent(jdbc, "payflow_outbox"));
    Instant from = OutboxPartitions.start(old).plusSeconds(3600);
    // Created with the replay, under maintenance's own lock, so no background round sees the day
    // without the replay that keeps it.
    EventReplayStore.Replay replay =
        tx.execute(
            s -> {
              jdbc.sql("SELECT 1 FROM pg_advisory_xact_lock(:k)")
                  .param("k", OutboxPartitions.LOCK_KEY)
                  .query(Integer.class)
                  .single();
              assertThat(partitions.create(old)).isTrue();
              insert(from.plusSeconds(60), true);
              return replays.create(
                  new EventReplayStore.NewReplay(
                      "rebuild", from, from.plusSeconds(600), 10, 0, "ops", "old day", null),
                  Instant.now());
            });
    OutboxPartitions.Result kept = partitions.maintain();
    assertThat(kept.replaying()).contains(name);
    assertThat(kept.dropped()).doesNotContain(name);
    assertThat(names()).contains(name);

    // Paused still keeps it: resuming goes on from the cursor and must find the events.
    replays.transition(
        replay.id(),
        Set.of(EventReplayStore.State.RUNNING),
        EventReplayStore.State.PAUSED,
        "ops",
        Instant.now());
    assertThat(partitions.maintain().replaying()).contains(name);

    replays.transition(
        replay.id(),
        Set.of(EventReplayStore.State.PAUSED),
        EventReplayStore.State.CANCELLED,
        "ops",
        Instant.now());
    OutboxPartitions.Result done = partitions.maintain();
    assertThat(done.replaying()).doesNotContain(name);
    assertThat(names()).doesNotContain(name);
  }

  @Test
  void aDayTheDefaultPartitionAlreadyHoldsIsLeftThere() {
    LocalDate day = today.plusDays(40);
    insert(OutboxPartitions.start(day).plusSeconds(3600), false);
    assertThat(partitions.create(day)).isFalse();
    assertThat(names()).doesNotContain(OutboxPartitions.name(day));
    // The next day is free; and an existing day isn't created twice.
    assertThat(partitions.create(day.plusDays(1))).isTrue();
    assertThat(partitions.create(day.plusDays(1))).isFalse();
    assertThat(partitions.create(today)).isFalse();
  }

  /**
   * A long transaction reading the outbox stops maintenance detaching a day, but maintenance gives
   * up after its lock timeout, and a writer queued behind it waits no longer than that. Creating a
   * day goes ahead alongside an open writer.
   */
  @Test
  void maintenanceNeverHoldsWritersUpForLongerThanItsLockTimeout() throws Exception {
    LocalDate day = today.plusDays(20);
    String name = OutboxPartitions.name(day);
    assertThat(partitions.create(day)).isTrue();

    try (Connection reader = dataSource.getConnection()) {
      reader.setAutoCommit(false);
      try (Statement s = reader.createStatement()) {
        s.executeQuery("SELECT count(*) FROM outbox").close();
      }

      long started = System.nanoTime();
      CompletableFuture<Drop> drop = CompletableFuture.supplyAsync(() -> partitions.drop(name));
      Thread.sleep(50);
      long writerStarted = System.nanoTime();
      CompletableFuture<Void> writer =
          CompletableFuture.runAsync(() -> insert(Instant.now(), false));
      writer.get();
      Duration writerWaited = Duration.ofNanos(System.nanoTime() - writerStarted);
      assertThat(drop.get()).isEqualTo(Drop.BUSY);
      Duration dropTook = Duration.ofNanos(System.nanoTime() - started);

      assertThat(dropTook).isLessThan(Duration.ofSeconds(2));
      assertThat(writerWaited).isLessThan(Duration.ofSeconds(2));
      assertThat(names()).contains(name);
      reader.commit();
    }

    // A writer's open transaction doesn't stop a day being created.
    LocalDate next = day.plusDays(1);
    try (Connection writer = dataSource.getConnection()) {
      writer.setAutoCommit(false);
      try (PreparedStatement s =
          writer.prepareStatement(
              """
              INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                  correlation_id, created_at)
              VALUES (gen_random_uuid(), gen_random_uuid(), 1, 't', '{}', 'c', now())
              """)) {
        s.executeUpdate();
      }
      long started = System.nanoTime();
      assertThat(partitions.create(next)).isTrue();
      assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(2));
      writer.commit();
    }

    // Nothing in the way now.
    jdbc.sql("UPDATE outbox SET published_at = now() WHERE published_at IS NULL").update();
    assertThat(partitions.drop(name)).isEqualTo(Drop.DROPPED);
    assertThat(names()).doesNotContain(name).contains(OutboxPartitions.name(next));
  }

  private Set<String> scanned(String sql, Map<String, Object> params, boolean generic) {
    String plan =
        tx.execute(
            s -> {
              if (generic) {
                jdbc.sql("SET LOCAL plan_cache_mode = force_generic_plan").update();
              }
              return jdbc.sql("EXPLAIN (FORMAT JSON) " + sql)
                  .params(params)
                  .query(String.class)
                  .single();
            });
    Set<String> out = new HashSet<>();
    Matcher m = RELATION.matcher(plan);
    while (m.find()) {
      // The parent itself is named as an UPDATE's target; only its partitions are read.
      if (!m.group(1).equals("outbox")) {
        out.add(m.group(1));
      }
    }
    return out;
  }

  @Test
  void theRelaysQueriesReadOnlyThePartitionsFromTheHorizonOn() {
    for (int d = 10; d <= 13; d++) {
      assertThat(partitions.create(today.plusDays(d))).isTrue();
    }
    Instant horizon = OutboxPartitions.start(today.plusDays(12));
    String before = OutboxPartitions.name(today.plusDays(11));
    String older = OutboxPartitions.name(today.plusDays(10));
    String at = OutboxPartitions.name(today.plusDays(12));
    String after = OutboxPartitions.name(today.plusDays(13));
    String current = OutboxPartitions.name(today);

    for (boolean generic : List.of(false, true)) {
      Map<String, Object> heads = Map.of("horizon", horizon.atOffset(ZoneOffset.UTC), "limit", 100);
      assertThat(scanned(OutboxRelay.HEADS_SQL, heads, generic))
          .contains(at, after, OutboxPartitions.DEFAULT)
          .doesNotContain(before, older, current);

      Map<String, Object> backlog =
          Map.of(
              "horizon", horizon.atOffset(ZoneOffset.UTC), "heads", new UUID[] {UUID.randomUUID()});
      assertThat(scanned(OutboxRelay.BACKLOG_SQL, backlog, generic))
          .contains(at, after, OutboxPartitions.DEFAULT)
          .doesNotContain(before, older, current);

      // Marking a batch reads only the days its events are from.
      Map<String, Object> mark =
          Map.of(
              "now",
              Instant.now().atOffset(ZoneOffset.UTC),
              "ids",
              new Long[] {1L, 2L},
              "oldest",
              horizon.plusSeconds(60).atOffset(ZoneOffset.UTC),
              "newest",
              horizon.plusSeconds(7200).atOffset(ZoneOffset.UTC));
      assertThat(scanned(OutboxRelay.MARK_SQL, mark, generic)).containsExactly(at);
    }
  }
}
