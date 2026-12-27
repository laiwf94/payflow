package io.github.laiwf94.payflow.outbox;

import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Keeps the outbox's daily partitions: creates partitions for yesterday, today and the next few
 * days, and drops partitions that are past retention once every event in them is published.
 *
 * <p>Neither holds a lock that stops the outbox being written or read for longer than {@code
 * partitionLockTimeout}:
 *
 * <ul>
 *   <li>A day is created as a plain table and then attached, which takes {@code SHARE UPDATE
 *       EXCLUSIVE} on the outbox and so runs alongside writers and the relay ({@code CREATE TABLE
 *       ... PARTITION OF} would take {@code ACCESS EXCLUSIVE}). It does lock the default partition
 *       while checking that no row there belongs to the new day.
 *   <li>A day is dropped by detaching it, which takes {@code ACCESS EXCLUSIVE} on the outbox for a
 *       catalog change, then dropping the detached table. {@code DETACH CONCURRENTLY} would avoid
 *       the exclusive lock but can't be used while a default partition exists.
 * </ul>
 *
 * Each runs in its own transaction with {@code lock_timeout} set, so a long transaction on the
 * outbox makes maintenance give up and try again next round rather than queue every writer behind
 * it. An advisory lock keeps two instances from maintaining at once.
 *
 * <p>Unpublished means not yet sent by either relay ({@link OutboxSent}): marked by the polling
 * relay, or covered by the WAL relay's recorded snapshot.
 *
 * <p>Days follow the database's clock, not the service's: the outbox's partitions are shared by
 * every instance, and one instance with a wrong clock must not create or drop the wrong days. An
 * event whose time falls on a day with no partition goes to the default partition, which {@link
 * OutboxRelay#cleanup()} empties row by row.
 */
public class OutboxPartitions {

  private static final Logger log = LoggerFactory.getLogger(OutboxPartitions.class);

  /** The advisory lock key, "outbox" in ASCII. */
  static final long LOCK_KEY = 0x6f7574626f78L;

  static final String DEFAULT = "outbox_default";

  /** SQLSTATE {@code lock_not_available}, raised when {@code lock_timeout} runs out. */
  private static final String LOCK_NOT_AVAILABLE = "55P03";

  static final String DAY_PREFIX = "outbox_p";

  private static final DateTimeFormatter DAY = DateTimeFormatter.BASIC_ISO_DATE;
  private static final Pattern NAME = Pattern.compile("[a-z0-9_]{1,63}");

  /**
   * One partition of the outbox, covering {@code [from, to)}. A null {@code from} is {@code
   * MINVALUE}; the default partition has neither.
   */
  public record Partition(String name, @Nullable Instant from, @Nullable Instant to) {

    boolean isDefault() {
      return from == null && to == null && name.equals(DEFAULT);
    }

    boolean overlaps(Instant start, Instant end) {
      if (isDefault()) {
        return false;
      }
      return (from == null || from.isBefore(end)) && (to == null || to.isAfter(start));
    }
  }

  /**
   * What one round did: partitions created, dropped, kept because they still hold unpublished
   * events, and kept because an unfinished event replay still covers them.
   */
  public record Result(
      List<String> created, List<String> dropped, List<String> kept, List<String> replaying) {}

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final OutboxProperties props;
  private final OutboxSent sent;

  public OutboxPartitions(
      JdbcClient jdbc, TransactionTemplate tx, OutboxProperties props, OutboxSent sent) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.props = props;
    this.sent = sent;
  }

  /** The partition's name for {@code day}. */
  static String name(LocalDate day) {
    return DAY_PREFIX + DAY.format(day);
  }

  /** The outbox's partitions, oldest first, with the default partition (if any) last. */
  public List<Partition> partitions() {
    return jdbc.sql(
            """
            SELECT c.relname,
                   (regexp_match(pg_get_expr(c.relpartbound, c.oid), 'FROM \\(''([^'']*)''\\)'))[1]
                       ::timestamptz AS from_ts,
                   (regexp_match(pg_get_expr(c.relpartbound, c.oid), 'TO \\(''([^'']*)''\\)'))[1]
                       ::timestamptz AS to_ts
            FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
            WHERE i.inhparent = 'outbox'::regclass
            ORDER BY c.relname = 'outbox_default', 2 NULLS FIRST, c.relname
            """)
        .query(
            (rs, i) ->
                new Partition(
                    rs.getString("relname"),
                    instant(rs.getObject("from_ts", OffsetDateTime.class)),
                    instant(rs.getObject("to_ts", OffsetDateTime.class))))
        .list();
  }

  /**
   * One round: creates any missing day from yesterday to {@code partitionsAhead} days after today,
   * and drops each partition whose end is at least {@code retention} ago.
   */
  public Result maintain() {
    Instant now = jdbc.sql("SELECT now()").query(OffsetDateTime.class).single().toInstant();
    LocalDate today = LocalDate.ofInstant(now, ZoneOffset.UTC);
    List<Partition> existing = partitions();
    List<String> created = new ArrayList<>();
    for (LocalDate d = today.minusDays(1);
        !d.isAfter(today.plusDays(props.partitionsAhead()));
        d = d.plusDays(1)) {
      Instant start = start(d);
      Instant end = start(d.plusDays(1));
      if (existing.stream().noneMatch(p -> p.overlaps(start, end)) && create(d)) {
        created.add(name(d));
      }
    }
    Instant cutoff = now.minus(props.retention());
    List<Instant[]> replays = unfinishedReplays();
    List<String> dropped = new ArrayList<>();
    List<String> kept = new ArrayList<>();
    List<String> replaying = new ArrayList<>();
    for (Partition p : existing) {
      if (p.to() != null && !p.to().isAfter(cutoff)) {
        if (replays.stream().anyMatch(r -> p.overlaps(r[0], r[1]))) {
          replaying.add(p.name());
          continue;
        }
        Drop outcome = drop(p.name());
        if (outcome == Drop.DROPPED) {
          dropped.add(p.name());
        } else if (outcome == Drop.HOLDS_UNPUBLISHED) {
          kept.add(p.name());
        }
      }
    }
    if (!created.isEmpty() || !dropped.isEmpty()) {
      log.info("outbox partitions created {} dropped {}", created, dropped);
    }
    if (!kept.isEmpty()) {
      log.warn("outbox partitions past retention still hold unpublished events: {}", kept);
    }
    if (!replaying.isEmpty()) {
      log.info("outbox partitions past retention kept for unfinished event replays: {}", replaying);
    }
    return new Result(
        List.copyOf(created), List.copyOf(dropped), List.copyOf(kept), List.copyOf(replaying));
  }

  /**
   * The {@code [from, to)} ranges of running and paused event replays: their events must stay until
   * the replay completes or is cancelled, however old they get.
   */
  private List<Instant[]> unfinishedReplays() {
    return jdbc.sql("SELECT from_at, to_at FROM event_replays WHERE state IN ('running', 'paused')")
        .query(
            (rs, i) ->
                new Instant[] {
                  rs.getObject(1, OffsetDateTime.class).toInstant(),
                  rs.getObject(2, OffsetDateTime.class).toInstant()
                })
        .list();
  }

  /**
   * Creates and attaches the partition for {@code day}. Returns false, changing nothing, when
   * another instance is maintaining, a partition already covers part of the day, the default
   * partition holds rows of that day, or a lock wasn't granted in time.
   */
  public boolean create(LocalDate day) {
    String name = name(day);
    Instant start = start(day);
    Instant end = start(day.plusDays(1));
    try {
      return Boolean.TRUE.equals(
          tx.execute(
              status -> {
                if (!lockedForMaintenance()) {
                  return false;
                }
                if (partitions().stream().anyMatch(p -> p.overlaps(start, end))) {
                  return false;
                }
                if (defaultHolds(start, end)) {
                  log.warn(
                      "outbox day {} not partitioned: the default partition holds its events", day);
                  return false;
                }
                jdbc.sql("CREATE TABLE " + name + " (LIKE outbox INCLUDING DEFAULTS)").update();
                jdbc.sql(
                        "ALTER TABLE outbox ATTACH PARTITION "
                            + name
                            + " FOR VALUES FROM ('"
                            + start
                            + "') TO ('"
                            + end
                            + "')")
                    .update();
                return true;
              }));
    } catch (DataAccessException e) {
      if (!lockTimedOut(e)) {
        throw e;
      }
      log.info("outbox partition {} not created this round: a lock wasn't granted in time", name);
      return false;
    }
  }

  /** What became of a partition maintenance tried to drop. */
  public enum Drop {
    DROPPED,
    /** It holds events not yet published; they must reach Kafka first. */
    HOLDS_UNPUBLISHED,
    /** Another instance is maintaining, or a lock wasn't granted in time. */
    BUSY,
    /** It isn't (or is no longer) a dated partition of the outbox. */
    NOT_A_PARTITION
  }

  /**
   * Detaches and drops partition {@code name} unless it still holds unpublished events. It is
   * checked again after the detach, under its exclusive lock, so an event written to it in the
   * meantime can't be lost.
   */
  public Drop drop(String name) {
    if (!NAME.matcher(name).matches() || name.equals(DEFAULT)) {
      return Drop.NOT_A_PARTITION;
    }
    try {
      Drop outcome =
          tx.execute(
              status -> {
                if (!lockedForMaintenance()) {
                  return Drop.BUSY;
                }
                if (partitions().stream().noneMatch(p -> p.name().equals(name))) {
                  return Drop.NOT_A_PARTITION;
                }
                // Cheap check first, through the partial index, so a busy day isn't locked for
                // nothing.
                if (holdsUnpublished(name)) {
                  return Drop.HOLDS_UNPUBLISHED;
                }
                jdbc.sql("ALTER TABLE outbox DETACH PARTITION " + name).update();
                if (holdsUnpublished(name)) {
                  status.setRollbackOnly();
                  return Drop.HOLDS_UNPUBLISHED;
                }
                jdbc.sql("DROP TABLE " + name).update();
                return Drop.DROPPED;
              });
      return outcome == null ? Drop.BUSY : outcome;
    } catch (DataAccessException e) {
      if (!lockTimedOut(e)) {
        throw e;
      }
      log.info("outbox partition {} not dropped this round: a lock wasn't granted in time", name);
      return Drop.BUSY;
    }
  }

  /**
   * Takes this transaction's maintenance lock if no other instance holds it, and limits how long
   * any of its statements wait for a table lock.
   */
  private boolean lockedForMaintenance() {
    jdbc.sql("SELECT set_config('lock_timeout', :t, true)")
        .param("t", props.partitionLockTimeout().toMillis() + "ms")
        .query(String.class)
        .single();
    return Boolean.TRUE.equals(
        jdbc.sql("SELECT pg_try_advisory_xact_lock(:k)")
            .param("k", LOCK_KEY)
            .query(Boolean.class)
            .single());
  }

  /** Whether {@code e} is Postgres giving up on a lock after {@code lock_timeout}. */
  static boolean lockTimedOut(DataAccessException e) {
    return e.getMostSpecificCause() instanceof SQLException s
        && LOCK_NOT_AVAILABLE.equals(s.getSQLState());
  }

  private boolean defaultHolds(Instant start, Instant end) {
    if (partitions().stream().noneMatch(Partition::isDefault)) {
      return false;
    }
    return Boolean.TRUE.equals(
        jdbc.sql(
                "SELECT EXISTS (SELECT 1 FROM "
                    + DEFAULT
                    + " WHERE created_at >= :start AND created_at < :end)")
            .param("start", start.atOffset(ZoneOffset.UTC))
            .param("end", end.atOffset(ZoneOffset.UTC))
            .query(Boolean.class)
            .single());
  }

  /** Whether partition {@code name} holds an event not yet sent, by either relay. */
  private boolean holdsUnpublished(String name) {
    return Boolean.TRUE.equals(
        jdbc.sql("SELECT EXISTS (" + OutboxSent.unsentRows(name, "1", sent.snapshot()) + ")")
            .query(Boolean.class)
            .single());
  }

  static Instant start(LocalDate day) {
    return day.atStartOfDay(ZoneOffset.UTC).toInstant();
  }

  private static @Nullable Instant instant(@Nullable OffsetDateTime t) {
    return t == null ? null : t.toInstant();
  }
}
