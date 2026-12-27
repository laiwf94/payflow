package io.github.laiwf94.payflow.outbox;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Which outbox rows have been sent to Kafka, whichever relay sent them.
 *
 * <p>The polling relay marks each row it sends with {@code published_at}. The WAL relay never
 * updates the outbox; instead every row records the transaction that wrote it ({@code xid}), and
 * the relay records in {@code outbox_wal_slots.sent_snapshot} a snapshot whose committed
 * transactions it has all sent and confirmed. A row has been sent when {@code published_at} is set
 * or its {@code xid} is visible in that snapshot. A row sent but not yet covered by a recorded
 * snapshot counts as unsent for a second or two: the gauges read a little high and a partition is
 * dropped a round later, never early.
 *
 * <p>The snapshot is put into the statements as a literal, after checking its form, so the planner
 * sees the transaction ids it compares with: the unsent rows are found through {@code
 * outbox_unpublished_xid} at or above the snapshot's {@code xmin} ({@link #unsentRows}), not by
 * reading every row the WAL relay left unmarked.
 *
 * <p>{@link #handBack} is the switch back to polling: it marks every row the snapshot covers as
 * published, so the polling relay doesn't send the whole retention window again, then drops the
 * slot, which would otherwise hold back the server's log for ever.
 */
public class OutboxSent {

  private static final Logger log = LoggerFactory.getLogger(OutboxSent.class);

  /** The prefix of the logical messages that carry the WAL relay's snapshots. */
  static final String MARKER_PREFIX = "payflow.outbox.sent";

  /** How many rows one statement of the hand-back marks. */
  static final int HAND_BACK_BATCH = 10_000;

  /** {@code pg_snapshot}'s text form: {@code xmin:xmax:xip,...}. */
  private static final Pattern SNAPSHOT =
      Pattern.compile("\\d{1,20}:\\d{1,20}:(\\d{1,20}(,\\d{1,20})*)?");

  private final JdbcClient jdbc;
  private final String slot;

  /**
   * @param slot the WAL relay's slot ({@code payflow.outbox.relay.slot}), whose snapshot counts
   */
  public OutboxSent(JdbcClient jdbc, String slot) {
    this.jdbc = jdbc;
    this.slot = slot;
  }

  /** The snapshot the WAL relay last recorded for its slot, or null if it has none. */
  public @Nullable String snapshot() {
    return snapshot(slot);
  }

  private @Nullable String snapshot(String slotName) {
    List<String> rows =
        jdbc.sql(
                "SELECT sent_snapshot::text FROM outbox_wal_slots"
                    + " WHERE slot = :slot AND sent_snapshot IS NOT NULL")
            .param("slot", slotName)
            .query(String.class)
            .list();
    return rows.isEmpty() ? null : rows.getFirst();
  }

  /**
   * A query selecting {@code columns} of the rows of {@code table} not yet sent, given the WAL
   * relay's {@code snapshot}. Every branch includes {@code published_at IS NULL}, so the outbox's
   * partial indexes apply. With a snapshot it is two branches, so that neither needs an {@code OR}
   * and each has an index condition: rows from before {@code xid} existed, which only {@code
   * published_at} can mark, and rows whose transaction the snapshot doesn't show committed, all at
   * or above its {@code xmin}.
   */
  static String unsentRows(String table, String columns, @Nullable String snapshot) {
    String select = "SELECT " + columns + " FROM " + table + " WHERE " + table;
    if (snapshot == null) {
      return select + ".published_at IS NULL";
    }
    String s = literal(snapshot);
    return select
        + ".published_at IS NULL AND "
        + table
        + ".xid IS NULL UNION ALL "
        + select
        + ".published_at IS NULL AND %1$s.xid >= pg_snapshot_xmin(%2$s)".formatted(table, s)
        + " AND NOT pg_visible_in_snapshot(%1$s.xid, %2$s)".formatted(table, s);
  }

  /** A boolean expression, never null, true for the rows of {@code table} already sent. */
  static String sent(String table, @Nullable String snapshot) {
    if (snapshot == null) {
      return "(" + table + ".published_at IS NOT NULL)";
    }
    return "(%1$s.published_at IS NOT NULL OR coalesce(pg_visible_in_snapshot(%1$s.xid, %2$s), false))"
        .formatted(table, literal(snapshot));
  }

  /** The snapshot as an SQL literal, refusing anything that isn't a snapshot's text form. */
  static String literal(String snapshot) {
    if (!SNAPSHOT.matcher(snapshot).matches()) {
      throw new IllegalArgumentException("not a pg_snapshot: " + snapshot);
    }
    return "'" + snapshot + "'::pg_snapshot";
  }

  /**
   * Marks up to {@code limit} rows that {@code snapshot} covers and nothing has marked yet as
   * published at {@code now}. Returns how many it marked.
   */
  int markSent(String snapshot, Instant now, int limit) {
    String s = literal(snapshot);
    return jdbc.sql(
            """
            UPDATE outbox SET published_at = :now
            WHERE (id, created_at) IN (
                SELECT id, created_at FROM outbox
                WHERE published_at IS NULL AND xid < pg_snapshot_xmax(%1$s)
                  AND pg_visible_in_snapshot(xid, %1$s)
                LIMIT :limit)
            """
                .formatted(s))
        .param("now", now.atOffset(ZoneOffset.UTC))
        .param("limit", limit)
        .update();
  }

  /**
   * Marks everything the snapshot of {@code slotName} covers as published, a batch per transaction.
   * The caller holds the WAL relay's lock, so the snapshot can't move meanwhile. Returns how many
   * rows it marked.
   */
  int markAllSent(String slotName, Instant now) {
    String s = snapshot(slotName);
    if (s == null) {
      return 0;
    }
    int total = 0;
    for (int n; (n = markSent(s, now, HAND_BACK_BATCH)) > 0; ) {
      total += n;
    }
    return total;
  }

  /** Whether a WAL relay has a slot recorded, which the polling relay must hand back first. */
  boolean hasSlots() {
    return Boolean.TRUE.equals(
        jdbc.sql("SELECT EXISTS (SELECT 1 FROM outbox_wal_slots)").query(Boolean.class).single());
  }

  /** What one step of a hand-back came to. */
  private enum Step {
    /** A WAL relay holds the lock, or the slot is being streamed: not now. */
    BUSY,
    /** A batch was marked; there may be more. */
    MORE,
    /** The slot is gone and forgotten. */
    DONE
  }

  /**
   * Hands every slot the WAL relay left back to the polling relay: marks the rows its snapshot
   * covers as published, drops the slot and forgets it. Each step runs in its own transaction under
   * the WAL relay's lock, taken for the transaction only, so no WAL relay streams meanwhile; if one
   * holds the lock, the WAL relay is still publishing and this returns false at once.
   *
   * <p>Rows the WAL relay sent after its last recorded snapshot are sent again by the polling
   * relay: duplicates, as after any crash, never a gap.
   *
   * @return true when no slot is left, so the polling relay may publish
   */
  public boolean handBack(TransactionTemplate tx, Instant now) {
    List<String> slots =
        jdbc.sql("SELECT slot FROM outbox_wal_slots ORDER BY slot").query(String.class).list();
    for (String s : slots) {
      while (true) {
        Step step = tx.execute(status -> handBackStep(s, now));
        if (step == Step.DONE) {
          break;
        }
        if (step != Step.MORE) {
          return false;
        }
      }
    }
    return true;
  }

  private Step handBackStep(String slotName, Instant now) {
    if (!Boolean.TRUE.equals(
        jdbc.sql("SELECT pg_try_advisory_xact_lock(:k)")
            .param("k", WalRelay.LOCK_KEY)
            .query(Boolean.class)
            .single())) {
      return Step.BUSY;
    }
    String s = snapshot(slotName);
    if (s != null && markSent(s, now, HAND_BACK_BATCH) > 0) {
      return Step.MORE;
    }
    List<Boolean> active =
        jdbc.sql(
                """
                SELECT active FROM pg_replication_slots
                WHERE slot_name = :slot AND database = current_database()
                """)
            .param("slot", slotName)
            .query(Boolean.class)
            .list();
    if (!active.isEmpty() && active.getFirst()) {
      log.warn("WAL slot {} is still being streamed; the polling relay waits", slotName);
      return Step.BUSY;
    }
    if (!active.isEmpty()) {
      jdbc.sql("SELECT pg_drop_replication_slot(:slot)").param("slot", slotName).query().rowSet();
    }
    jdbc.sql("DELETE FROM outbox_wal_slots WHERE slot = :slot").param("slot", slotName).update();
    log.info(
        "handed WAL slot {} back to the polling relay{}",
        slotName,
        active.isEmpty() ? " (the slot was already gone)" : " and dropped it");
    return Step.DONE;
  }
}
