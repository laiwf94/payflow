package io.github.laiwf94.payflow.outbox;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes outbox rows to Kafka, at least once and in order per order id.
 *
 * <p>Each poll locks the <em>head</em> of each order's queue (its oldest unpublished event) with
 * {@code FOR UPDATE SKIP LOCKED}, then publishes that order's whole backlog in sequence. Another
 * relay can't pick a later event of the same order meanwhile: the {@code NOT EXISTS} makes only
 * heads eligible, and the head is locked and still unpublished. Several relays can run side by side
 * without reordering anything.
 *
 * <p>The row locks are held while Kafka acknowledges, bounded by {@code sendTimeout}. If the send
 * or the commit fails the rows stay unpublished and go out again: duplicates are possible, gaps are
 * not. Consumers deduplicate by event id.
 *
 * <p>Operator events ({@code ops.*}) go to {@link OutboxProperties#opsTopic()} instead, keyed by
 * the action's id, so consumers of the order stream never see them.
 *
 * <p>A {@link RelayListener} hears about each batch in the same transaction; that is how merchant
 * webhooks get their deliveries.
 *
 * <p>The outbox is partitioned by day of {@code created_at}. Every relay query is bounded below by
 * a horizon, the start of the day before the oldest unpublished event (or before today), so
 * Postgres reads only the partitions that can hold unpublished events, and not the days of
 * published ones kept for retention. The day's margin covers an event whose transaction began
 * before the horizon was taken and committed after it, and instances whose clocks differ. The
 * horizon is recomputed with the backlog gauges; until then it is the epoch, which reads every
 * partition.
 *
 * <p>What counts as sent, for the gauges and cleanup, is {@link OutboxSent}'s: marked here, or
 * covered by the WAL relay's recorded snapshot. When this relay publishes and a WAL relay has left
 * a slot behind (the relay mode was switched back to polling), it first hands the slot back ({@link
 * OutboxSent#handBack}) and publishes nothing until that is done; while a WAL relay still holds its
 * lock, during a rolling switch, that relay keeps publishing and this one waits.
 */
public class OutboxRelay implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

  static final String HEADER_EVENT_ID = "event-id";
  static final String HEADER_EVENT_TYPE = "event-type";
  public static final String HEADER_CORRELATION_ID = "correlation-id";

  /** How often the relay creates and drops outbox partitions; the first round runs at start. */
  static final Duration MAINTENANCE_INTERVAL = Duration.ofMinutes(10);

  /** How often a relay waiting to publish tries again to hand a WAL slot back. */
  static final Duration HAND_BACK_INTERVAL = Duration.ofSeconds(1);

  /** Locks the head of each order's queue; only heads are eligible. */
  static final String HEADS_SQL =
      """
      SELECT o.aggregate_id FROM outbox o
      WHERE o.published_at IS NULL AND o.created_at >= :horizon
        AND NOT EXISTS (
            SELECT 1 FROM outbox p
            WHERE p.aggregate_id = o.aggregate_id
              AND p.published_at IS NULL AND p.created_at >= :horizon
              AND p.aggregate_seq < o.aggregate_seq)
      ORDER BY o.id
      LIMIT :limit
      FOR UPDATE SKIP LOCKED
      """;

  /** Each locked order's whole backlog, in sequence. */
  static final String BACKLOG_SQL =
      """
      SELECT id, event_id, aggregate_id, aggregate_seq, event_type, payload::text AS payload,
             correlation_id, traceparent, created_at
      FROM outbox
      WHERE published_at IS NULL AND created_at >= :horizon AND aggregate_id = ANY(:heads)
      ORDER BY aggregate_id, aggregate_seq
      """;

  /** Marks a batch published; bounded by the batch's own oldest and newest events. */
  static final String MARK_SQL =
      """
      UPDATE outbox SET published_at = :now
      WHERE id = ANY(:ids) AND created_at >= :oldest AND created_at <= :newest
      """;

  private record Row(
      long id,
      UUID eventId,
      UUID aggregateId,
      long seq,
      String type,
      String payload,
      String correlationId,
      @Nullable String traceparent,
      Instant createdAt) {}

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final KafkaTemplate<String, String> kafka;
  private final OutboxProperties props;
  private final OutboxPartitions partitions;
  private final OutboxSignal signal;
  private final Clock clock;
  private final CrashPoints crash;
  private final RelayListener listener;
  private final OutboxSent sent;
  private final boolean publishes;
  private final Counter published;
  private final AtomicLong pending = new AtomicLong();
  private final AtomicLong oldestAgeSeconds = new AtomicLong();
  private volatile Instant horizon = Instant.EPOCH;
  private volatile boolean running;
  private Thread thread;
  private Instant lastCleanup = Instant.EPOCH;
  private Instant lastBacklog = Instant.EPOCH;
  private Instant lastMaintenance = Instant.EPOCH;
  private long lastHandBack = System.nanoTime() - HAND_BACK_INTERVAL.toNanos();
  private volatile boolean handedBack;

  public OutboxRelay(
      JdbcClient jdbc,
      TransactionTemplate tx,
      KafkaTemplate<String, String> kafka,
      OutboxProperties props,
      OutboxPartitions partitions,
      OutboxSignal signal,
      Clock clock,
      CrashPoints crash,
      RelayListener listener,
      OutboxSent sent,
      MeterRegistry meters) {
    this(jdbc, tx, kafka, props, partitions, signal, clock, crash, listener, sent, true, meters);
  }

  /**
   * @param publishes whether the background loop publishes; when {@link WalRelay} publishes
   *     instead, the loop only keeps the outbox: the backlog gauges, cleanup and partitions
   */
  public OutboxRelay(
      JdbcClient jdbc,
      TransactionTemplate tx,
      KafkaTemplate<String, String> kafka,
      OutboxProperties props,
      OutboxPartitions partitions,
      OutboxSignal signal,
      Clock clock,
      CrashPoints crash,
      RelayListener listener,
      OutboxSent sent,
      boolean publishes,
      MeterRegistry meters) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.kafka = kafka;
    this.props = props;
    this.partitions = partitions;
    this.signal = signal;
    this.clock = clock;
    this.crash = crash;
    this.listener = listener;
    this.sent = sent;
    this.publishes = publishes;
    this.published = meters.counter("payflow.outbox.published");
    // Read by the scrape; refreshed by the relay loop so a scrape never queries the database.
    Gauge.builder("payflow.outbox.pending", pending, AtomicLong::get)
        .description("unpublished events")
        .register(meters);
    Gauge.builder("payflow.outbox.oldest.age", oldestAgeSeconds, AtomicLong::get)
        .description("age of the oldest unpublished event")
        .baseUnit("seconds")
        .register(meters);
  }

  /** Operator events go to a topic of their own; every other event is about an order. */
  String topic(String eventType) {
    return topic(props, eventType);
  }

  /** Operator events go to a topic of their own; every other event is about an order. */
  static String topic(OutboxProperties props, String eventType) {
    return OutboxWriter.isOps(eventType) ? props.opsTopic() : props.topic();
  }

  /** One outbox event as a record of the live stream, keyed by its aggregate's id. */
  static ProducerRecord<String, String> record(
      String topic,
      UUID aggregateId,
      String payload,
      UUID eventId,
      String type,
      String correlationId,
      @Nullable String traceparent) {
    ProducerRecord<String, String> record =
        new ProducerRecord<>(topic, aggregateId.toString(), payload);
    record.headers().add(HEADER_EVENT_ID, bytes(eventId.toString()));
    record.headers().add(HEADER_EVENT_TYPE, bytes(type));
    record.headers().add(HEADER_CORRELATION_ID, bytes(correlationId));
    if (traceparent != null) {
      record.headers().add(TraceContext.HEADER, bytes(traceparent));
    }
    return record;
  }

  /** Publishes one batch. Returns the number of events published. */
  public int relayOnce() {
    Integer n = tx.execute(status -> publishBatch());
    return n == null ? 0 : n;
  }

  private int publishBatch() {
    OffsetDateTime from = horizon.atOffset(ZoneOffset.UTC);
    List<UUID> heads =
        jdbc.sql(HEADS_SQL)
            .param("horizon", from)
            .param("limit", props.batchSize())
            .query(UUID.class)
            .list();
    if (heads.isEmpty()) {
      return 0;
    }
    List<Row> rows =
        jdbc.sql(BACKLOG_SQL)
            .param("horizon", from)
            .param("heads", heads.toArray(UUID[]::new))
            .query(
                (rs, i) ->
                    new Row(
                        rs.getLong("id"),
                        rs.getObject("event_id", UUID.class),
                        rs.getObject("aggregate_id", UUID.class),
                        rs.getLong("aggregate_seq"),
                        rs.getString("event_type"),
                        rs.getString("payload"),
                        rs.getString("correlation_id"),
                        rs.getString("traceparent"),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant()))
            .list();
    List<CompletableFuture<?>> sends = new ArrayList<>(rows.size());
    for (Row r : rows) {
      sends.add(
          kafka.send(
              record(
                  topic(r.type()),
                  r.aggregateId(),
                  r.payload(),
                  r.eventId(),
                  r.type(),
                  r.correlationId(),
                  r.traceparent())));
    }
    try {
      CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new))
          .get(props.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while publishing", e);
    } catch (ExecutionException | TimeoutException e) {
      throw new IllegalStateException("Kafka did not acknowledge the batch", e);
    }
    crash.at("relay:sent");
    Instant now = clock.instant();
    List<Long> ids = rows.stream().map(Row::id).toList();
    Instant oldest = rows.stream().map(Row::createdAt).min(Instant::compareTo).orElseThrow();
    Instant newest = rows.stream().map(Row::createdAt).max(Instant::compareTo).orElseThrow();
    jdbc.sql(MARK_SQL)
        .param("now", now.atOffset(ZoneOffset.UTC))
        .param("ids", ids.toArray(Long[]::new))
        .param("oldest", oldest.atOffset(ZoneOffset.UTC))
        .param("newest", newest.atOffset(ZoneOffset.UTC))
        .update();
    listener.relayed(ids, oldest, now);
    published.increment(rows.size());
    return rows.size();
  }

  /**
   * Recomputes the backlog gauges and the horizon below which the relay doesn't look. Unsent is
   * {@link OutboxSent}'s: in WAL mode, rows its snapshot doesn't cover yet.
   */
  public void refreshBacklog() {
    Instant now = clock.instant();
    jdbc.sql(
            "SELECT count(*), min(created_at) FROM ("
                + OutboxSent.unsentRows("outbox", "created_at", sent.snapshot())
                + ") unsent")
        .query(
            rs -> {
              rs.next();
              pending.set(rs.getLong(1));
              OffsetDateTime oldest = rs.getObject(2, OffsetDateTime.class);
              oldestAgeSeconds.set(
                  oldest == null ? 0 : Math.max(0, now.getEpochSecond() - oldest.toEpochSecond()));
              horizon = horizon(oldest == null ? null : oldest.toInstant(), now);
              return Boolean.TRUE;
            });
  }

  /**
   * The start of the day before {@code oldestUnpublished}, or before {@code now} when nothing is
   * waiting or the oldest event is dated later than now.
   */
  static Instant horizon(@Nullable Instant oldestUnpublished, Instant now) {
    Instant base =
        oldestUnpublished == null || oldestUnpublished.isAfter(now) ? now : oldestUnpublished;
    return base.truncatedTo(ChronoUnit.DAYS).minus(1, ChronoUnit.DAYS);
  }

  /** The current horizon; see the class comment. */
  Instant horizon() {
    return horizon;
  }

  /**
   * Deletes published events older than the retention from the default partition, a bounded batch
   * at a time, except those an unfinished event replay still covers. Dated partitions aren't
   * touched: they are dropped whole by {@link OutboxPartitions}. An event the WAL relay sent has no
   * publication time, so it goes once it was created longer ago than the retention.
   */
  public int cleanup() {
    String snapshot = sent.snapshot();
    String old =
        snapshot == null
            ? "d.published_at < :cutoff"
            : "(d.published_at < :cutoff OR (d.published_at IS NULL AND d.created_at < :cutoff AND "
                + OutboxSent.sent("d", snapshot)
                + "))";
    return jdbc.sql(
            """
            DELETE FROM outbox_default WHERE id IN (
                SELECT d.id FROM outbox_default d
                WHERE %s
                  AND NOT EXISTS (
                      SELECT 1 FROM event_replays r
                      WHERE r.state IN ('running', 'paused')
                        AND d.created_at >= r.from_at AND d.created_at < r.to_at)
                ORDER BY %s LIMIT 10000)
            """
                .formatted(old, snapshot == null ? "d.published_at" : "d.id"))
        .param("cutoff", clock.instant().minus(props.retention()).atOffset(ZoneOffset.UTC))
        .update();
  }

  /**
   * Whether this relay may publish: once no WAL slot is left, checked again every second until
   * then. See {@link OutboxSent#handBack}.
   */
  boolean handedBack() {
    // Paced apart from the clock, which only dates what it marks.
    if (!handedBack && System.nanoTime() - lastHandBack >= HAND_BACK_INTERVAL.toNanos()) {
      lastHandBack = System.nanoTime();
      handedBack = sent.handBack(tx, clock.instant());
    }
    return handedBack;
  }

  private void loop() {
    while (running) {
      try {
        int n = publishes && handedBack() ? relayOnce() : 0;
        Instant now = clock.instant();
        if (now.isAfter(lastBacklog.plusSeconds(5))) {
          lastBacklog = now;
          refreshBacklog();
          if (publishes && handedBack) {
            // A WAL relay may have started meanwhile, during a rolling switch to it.
            handedBack = !sent.hasSlots();
          }
        }
        if (now.isAfter(lastCleanup.plusSeconds(60))) {
          lastCleanup = now;
          cleanup();
        }
        if (now.isAfter(lastMaintenance.plus(MAINTENANCE_INTERVAL))) {
          lastMaintenance = now;
          partitions.maintain();
        }
        if (n == 0) {
          // Without publishing, only the housekeeping above is left, and it runs every 5 s at most.
          signal.await(publishes ? props.pollInterval() : Duration.ofSeconds(1));
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } catch (RuntimeException e) {
        // Kafka or Postgres is unavailable. Events wait in the outbox; orders keep flowing.
        log.warn("outbox relay failed, will retry: {}", e.getMessage());
        try {
          signal.await(props.pollInterval().multipliedBy(20));
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public void start() {
    if (!props.enabled() || running) {
      return;
    }
    running = true;
    thread = Thread.ofPlatform().daemon().name("outbox-relay").start(this::loop);
  }

  @Override
  public void stop() {
    running = false;
    signal.wakeUp();
    if (thread != null) {
      try {
        thread.join(props.sendTimeout().toMillis() + 1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }
}
