package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.outbox.OutboxPartitions.Drop;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * What counts as sent when the WAL relay recorded a snapshot, against real Postgres: the backlog
 * gauges, replays, partition drops, default-partition cleanup and the hand-back to polling all
 * agree, and a transaction still running when the snapshot was taken is not covered by it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class OutboxSentTest {

  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired OutboxProperties props;
  @Autowired OutboxSignal signal;

  private final MutableClock clock = new MutableClock(Instant.now());
  private String slot;
  private OutboxSent sent;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    slot = "sent_test_" + UUID.randomUUID().toString().replace("-", "");
    sent = new OutboxSent(jdbc, slot);
  }

  @AfterEach
  void tearDown() {
    jdbc.sql(
            """
            SELECT count(pg_drop_replication_slot(slot_name)) FROM pg_replication_slots
            WHERE slot_name = :slot AND NOT active
            """)
        .param("slot", slot)
        .query(Integer.class)
        .single();
    Db.truncateAll(jdbc);
  }

  /** Writes one event created at {@code at}, in a transaction of its own; returns its type. */
  private String insert(String type, Instant at) {
    jdbc.sql(
            """
            INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                correlation_id, created_at)
            VALUES (gen_random_uuid(), gen_random_uuid(), 1, :type, '{}', 'corr', :at)
            """)
        .param("type", type)
        .param("at", at.atOffset(ZoneOffset.UTC))
        .update();
    return type;
  }

  private String currentSnapshot() {
    return jdbc.sql("SELECT pg_current_snapshot()::text").query(String.class).single();
  }

  /** Records {@code snapshot} as the test slot's, as the WAL relay does. */
  private void record(String snapshot) {
    jdbc.sql(
            """
            INSERT INTO outbox_wal_slots (slot, created_at, drained_at, sent_snapshot, sent_at)
            VALUES (:slot, now(), now(), CAST(:s AS pg_snapshot), now())
            """)
        .param("slot", slot)
        .param("s", snapshot)
        .update();
  }

  /** Each event type with whether it counts as sent. */
  private Map<String, Boolean> sentByType() {
    Map<String, Boolean> out = new HashMap<>();
    jdbc.sql(
            "SELECT event_type, "
                + OutboxSent.sent("outbox", sent.snapshot())
                + " FROM outbox ORDER BY id")
        .query((rs, i) -> out.put(rs.getString(1), rs.getBoolean(2)))
        .list();
    return out;
  }

  private OutboxRelay housekeeping(SimpleMeterRegistry meters) {
    return new OutboxRelay(
        jdbc,
        tx,
        kafka,
        props,
        new OutboxPartitions(jdbc, tx, props, sent),
        signal,
        clock,
        CrashPoints.NONE,
        RelayListener.NONE,
        sent,
        false,
        meters);
  }

  /**
   * Writes: {@code before} (committed before the snapshot), {@code running} (written before the
   * snapshot, committed after it), {@code after} (begun after it) and {@code marked} (after it, but
   * marked published), then records the snapshot.
   */
  private void covered(Instant at) throws Exception {
    insert("order.before", at);
    try (Connection c = dataSource.getConnection()) {
      c.setAutoCommit(false);
      try (PreparedStatement s =
          c.prepareStatement(
              """
              INSERT INTO outbox (event_id, aggregate_id, aggregate_seq, event_type, payload,
                  correlation_id, created_at)
              VALUES (gen_random_uuid(), gen_random_uuid(), 1, 'order.running', '{}', 'corr', ?)
              """)) {
        s.setObject(1, at.atOffset(ZoneOffset.UTC));
        s.executeUpdate();
      }
      String snapshot = currentSnapshot();
      c.commit();
      insert("order.after", at);
      insert("order.marked", at);
      jdbc.sql("UPDATE outbox SET published_at = now() WHERE event_type = 'order.marked'").update();
      record(snapshot);
    }
  }

  @Test
  void aRowIsSentWhenMarkedOrItsTransactionIsVisibleInTheRecordedSnapshot() throws Exception {
    insert("order.legacy", clock.instant());
    // Written before xid existed: only published_at can say it was sent.
    jdbc.sql("UPDATE outbox SET xid = NULL").update();
    assertThat(sent.snapshot()).isNull();
    covered(clock.instant());
    assertThat(sent.snapshot()).matches("\\d+:\\d+:\\d*");
    assertThat(sentByType())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "order.legacy", false,
                "order.before", true,
                "order.running", false,
                "order.after", false,
                "order.marked", true));

    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    housekeeping(meters).refreshBacklog();
    assertThat(meters.get("payflow.outbox.pending").gauge().value()).isEqualTo(3);

    // A replay of the range waits only for what isn't sent.
    EventReplayStore store = new EventReplayStore(jdbc, sent);
    EventReplayStore.Replay replay =
        store.create(
            new EventReplayStore.NewReplay(
                "rebuild",
                clock.instant().minusSeconds(60),
                clock.instant().plusSeconds(60),
                10,
                0,
                "ops",
                "check",
                null),
            clock.instant());
    Map<String, Boolean> replayed = new HashMap<>();
    store.events(replay, 0, 100).forEach(e -> replayed.put(e.type(), e.sent()));
    assertThat(replayed).isEqualTo(sentByType());

    // A later snapshot covers everything committed by then.
    jdbc.sql("UPDATE outbox_wal_slots SET sent_snapshot = pg_current_snapshot() WHERE slot = :s")
        .param("s", slot)
        .update();
    SimpleMeterRegistry later = new SimpleMeterRegistry();
    housekeeping(later).refreshBacklog();
    assertThat(later.get("payflow.outbox.pending").gauge().value()).isEqualTo(1);
    assertThat(sentByType())
        .containsEntry("order.legacy", false)
        .containsEntry("order.running", true);
  }

  @Test
  void theBacklogIsFoundThroughTheTransactionIndexNotByReadingEverySentRow() {
    insert("order.one", clock.instant());
    record(currentSnapshot());
    String plan =
        tx.execute(
            s -> {
              jdbc.sql("SET LOCAL enable_seqscan = off").update();
              return String.join(
                  "\n",
                  jdbc.sql(
                          "EXPLAIN SELECT count(*), min(created_at) FROM ("
                              + OutboxSent.unsentRows("outbox", "created_at", sent.snapshot())
                              + ") u")
                      .query(String.class)
                      .list());
            });
    // Each partition's unsent rows are read through its xid index from the snapshot's xmin up
    // (folded to a constant), never by reading all the rows left unmarked. The other branch, rows
    // with no xid, only ever holds rows written before the column existed.
    int partitions =
        jdbc.sql("SELECT count(*) FROM pg_inherits WHERE inhparent = 'outbox'::regclass")
            .query(Integer.class)
            .single();
    assertThat(plan).doesNotContain("Seq Scan");
    assertThat(plan.lines().filter(l -> l.contains("Index Cond: (xid >= '")).count())
        .isEqualTo(partitions);
    assertThat(plan).doesNotContain("Filter: ((xid IS NULL) OR");
  }

  @Test
  void aDayPastRetentionIsDroppedOnceTheSnapshotCoversEveryEventInIt() throws Exception {
    LocalDate today =
        jdbc.sql("SELECT (now() AT TIME ZONE 'UTC')::date").query(LocalDate.class).single();
    LocalDate old = today.minusDays(25);
    String name = OutboxPartitions.name(old);
    OutboxPartitions partitions = new OutboxPartitions(jdbc, tx, props, sent);
    // Under maintenance's own lock, so a background round can't drop the day before it has rows.
    tx.executeWithoutResult(
        s -> {
          jdbc.sql("SELECT 1 FROM pg_advisory_xact_lock(:k)")
              .param("k", OutboxPartitions.LOCK_KEY)
              .query(Integer.class)
              .single();
          assertThat(partitions.create(old)).isTrue();
        });
    covered(OutboxPartitions.start(old).plusSeconds(60));
    assertThat(partitions.drop(name)).isEqualTo(Drop.HOLDS_UNPUBLISHED);
    jdbc.sql("UPDATE outbox_wal_slots SET sent_snapshot = pg_current_snapshot() WHERE slot = :s")
        .param("s", slot)
        .update();
    assertThat(partitions.drop(name)).isEqualTo(Drop.DROPPED);
    assertThat(jdbc.sql("SELECT count(*) FROM outbox").query(Integer.class).single()).isZero();
  }

  @Test
  void cleanupDeletesOldEventsTheSnapshotCoversFromTheDefaultPartition() throws Exception {
    // No partition covers a day this old: its events land in the default partition.
    Instant old = clock.instant().minus(45, ChronoUnit.DAYS);
    covered(old);
    insert("order.recent", clock.instant().plus(400, ChronoUnit.DAYS));
    jdbc.sql("UPDATE outbox_wal_slots SET sent_snapshot = pg_current_snapshot() WHERE slot = :s")
        .param("s", slot)
        .update();
    insert("order.unsent", old);
    jdbc.sql("UPDATE outbox SET published_at = :at WHERE event_type = 'order.marked'")
        .param("at", old.atOffset(ZoneOffset.UTC))
        .update();
    assertThat(jdbc.sql("SELECT count(*) FROM outbox_default").query(Integer.class).single())
        .isEqualTo(6);
    // before, running, after (covered now) and marked go; recent is too new, unsent isn't sent.
    assertThat(housekeeping(new SimpleMeterRegistry()).cleanup()).isEqualTo(4);
    assertThat(
            jdbc.sql("SELECT event_type FROM outbox_default ORDER BY event_type")
                .query(String.class)
                .list())
        .containsExactly("order.recent", "order.unsent");
  }

  @Test
  void handingBackMarksWhatTheSnapshotCoversDropsTheSlotAndForgetsIt() throws Exception {
    covered(clock.instant());
    jdbc.sql("SELECT pg_create_logical_replication_slot(:slot, 'pgoutput')")
        .param("slot", slot)
        .query()
        .rowSet();
    assertThat(sent.hasSlots()).isTrue();

    // While a WAL relay holds its lock, nothing is handed back.
    try (Connection walRelay = dataSource.getConnection();
        Statement s = walRelay.createStatement()) {
      s.execute("SELECT pg_advisory_lock(" + WalRelay.LOCK_KEY + ")");
      assertThat(sent.handBack(tx, clock.instant())).isFalse();
      assertThat(sentByType()).containsEntry("order.before", true);
      assertThat(marked()).containsExactly("order.marked");
      s.execute("SELECT pg_advisory_unlock(" + WalRelay.LOCK_KEY + ")");
    }

    assertThat(sent.handBack(tx, clock.instant())).isTrue();
    assertThat(marked()).containsExactlyInAnyOrder("order.before", "order.marked");
    assertThat(sent.hasSlots()).isFalse();
    assertThat(sent.snapshot()).isNull();
    assertThat(
            jdbc.sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name = :slot")
                .param("slot", slot)
                .query(Integer.class)
                .single())
        .isZero();
    // Nothing left to hand back.
    assertThat(sent.handBack(tx, clock.instant())).isTrue();
  }

  @Test
  void handingBackMarksInBatchesAndCopesWithASlotAlreadyGone() {
    for (int i = 0; i < 25; i++) {
      insert("order.n" + i, clock.instant());
    }
    record(currentSnapshot());
    assertThat(sent.markSent(sent.snapshot(), clock.instant(), 10)).isEqualTo(10);
    assertThat(sent.markAllSent(slot, clock.instant())).isEqualTo(15);
    assertThat(sent.markAllSent("no_such_slot", clock.instant())).isZero();
    assertThat(sent.handBack(tx, clock.instant())).isTrue();
    assertThat(marked()).hasSize(25);
    assertThat(sent.hasSlots()).isFalse();
  }

  @Test
  void onlyASnapshotsTextFormIsPutIntoAStatement() {
    assertThat(OutboxSent.literal("10:20:12,15")).isEqualTo("'10:20:12,15'::pg_snapshot");
    assertThat(OutboxSent.literal("10:10:")).isEqualTo("'10:10:'::pg_snapshot");
    for (String bad : List.of("", "10:20", "1:2:3'; DROP TABLE orders; --", "a:b:", "1:2:3,")) {
      assertThatThrownBy(() -> OutboxSent.literal(bad))
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThat(OutboxSent.unsentRows("o", "1", null))
        .isEqualTo("SELECT 1 FROM o WHERE o.published_at IS NULL");
    assertThat(OutboxSent.sent("o", null)).isEqualTo("(o.published_at IS NOT NULL)");
  }

  private List<String> marked() {
    return jdbc.sql("SELECT event_type FROM outbox WHERE published_at IS NOT NULL")
        .query(String.class)
        .list();
  }
}
