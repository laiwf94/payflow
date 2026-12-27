package io.github.laiwf94.payflow.outbox;

import io.github.laiwf94.payflow.outbox.PgOutput.Begin;
import io.github.laiwf94.payflow.outbox.PgOutput.Commit;
import io.github.laiwf94.payflow.outbox.PgOutput.Insert;
import io.github.laiwf94.payflow.outbox.PgOutput.LogicalMessage;
import io.github.laiwf94.payflow.outbox.PgOutput.Message;
import io.github.laiwf94.payflow.outbox.PgOutput.Other;
import io.github.laiwf94.payflow.outbox.PgOutput.Relation;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntSupplier;
import org.jspecify.annotations.Nullable;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes outbox rows to Kafka from the write-ahead log, without ever updating the outbox: the
 * relay of {@code payflow.outbox.relay.mode=wal}.
 *
 * <p>It reads a logical replication slot through pgjdbc's replication API with PostgreSQL's
 * built-in {@code pgoutput} plugin, decoding the publication that holds the outbox's inserts. The
 * server sends each transaction whole, after it commits, in commit order. One order's events are
 * written by transactions that each see the one before committed (every event takes the order's
 * next version), so commit order keeps each order's events in sequence, and one producer sending in
 * that order, keyed by order id, keeps them in sequence in Kafka.
 *
 * <p>Events go out in batches of whole transactions. Only once Kafka has acknowledged every event
 * of a batch, and the {@link RelayListener} has written what it writes in its own transaction, does
 * the relay confirm the end of the batch's last commit to the server; the slot keeps that position
 * across restarts, and the next session starts right after it. A relay that dies before confirming
 * sends the batch again: duplicates are possible, gaps are not, exactly as with {@link
 * OutboxRelay}. Consumers deduplicate by event id.
 *
 * <p>Only one instance relays. It holds a session advisory lock on a connection of its own (the
 * fence) for as long as it streams, and checks that connection before each batch is sent and
 * confirmed; the others wait for the lock. If the fence's session ends, the lock is free for the
 * next instance, and this one stops before it sends anything more. A slot can only be streamed by
 * one session anyway; the lock keeps the instances from racing for it and lets a standby report the
 * slot's lag.
 *
 * <p>The slot is created on first use. Events committed before that are not in its stream, so the
 * relay first publishes every row still unpublished the polling way ({@code drain}), and records
 * that it has in {@code outbox_wal_slots}; a relay that dies before that finishes drains again.
 *
 * <p>The relay never marks a row sent. Every outbox row records the transaction that wrote it
 * ({@code xid}), and while events flow the leader writes, at most once per {@link #CHECK_INTERVAL},
 * a non-transactional logical message (a marker) holding {@code pg_current_snapshot()}. Every
 * transaction visible in that snapshot had written its commit record before the marker was written,
 * so the stream carries all of them before the marker. Once the relay has confirmed everything up
 * to a marker, it records the marker's snapshot in {@code outbox_wal_slots.sent_snapshot}: a row
 * whose {@code xid} is visible in it has been sent ({@link OutboxSent}). The marker also wakes an
 * idle stream, so the last events before a quiet spell are covered within a second or two.
 *
 * <p>When the slot is created again (it was dropped while its row in {@code outbox_wal_slots}
 * stayed), the rows the old slot's snapshot covers are first marked published, so the drain of what
 * the new slot can't see sends only what was never sent.
 *
 * <p>Two gauges show the lag: {@code payflow.outbox.wal.lag} is how long ago the oldest transaction
 * received but not yet confirmed committed, and {@code payflow.outbox.wal.lag.bytes} is how much
 * write-ahead log the slot still holds back, read from {@code pg_replication_slots}.
 */
public class WalRelay implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(WalRelay.class);

  /** The session advisory lock that fences the relay, "walrelay" in ASCII. */
  static final long LOCK_KEY = 0x77616c72656c6179L;

  /** How often the leader checks its fence and the lag in bytes while nothing is arriving. */
  static final Duration CHECK_INTERVAL = Duration.ofSeconds(1);

  /** Opens connections to the outbox's database. */
  @FunctionalInterface
  public interface Connections {
    /**
     * Opens a plain connection, or with {@code replication} one in replication mode that can only
     * stream a slot.
     */
    Connection open(boolean replication) throws SQLException;
  }

  /** An outbox row as the stream carries it. */
  private record Event(
      long id,
      UUID eventId,
      UUID aggregateId,
      String type,
      String payload,
      String correlationId,
      @Nullable String traceparent,
      Instant createdAt) {}

  /** The positions of the outbox's columns in the latest {@link Relation} for it. */
  private record Columns(
      int id,
      int eventId,
      int aggregateId,
      int type,
      int payload,
      int correlationId,
      int traceparent,
      int createdAt) {

    static Columns of(Relation r) {
      return new Columns(
          r.index("id"),
          r.index("event_id"),
          r.index("aggregate_id"),
          r.index("event_type"),
          r.index("payload"),
          r.index("correlation_id"),
          r.index("traceparent"),
          r.index("created_at"));
    }

    Event event(Insert insert) {
      List<@Nullable String> v = insert.values();
      return new Event(
          Long.parseLong(required(v, id)),
          UUID.fromString(required(v, eventId)),
          UUID.fromString(required(v, aggregateId)),
          required(v, type),
          required(v, payload),
          required(v, correlationId),
          v.get(traceparent),
          PgOutput.timestamptz(required(v, createdAt)));
    }

    private static String required(List<@Nullable String> values, int i) {
      String s = values.get(i);
      if (s == null) {
        throw new IllegalStateException("outbox column " + i + " is null in the stream");
      }
      return s;
    }
  }

  /** The fence's session ended: another instance may be relaying already. */
  static final class FenceLost extends RuntimeException {
    private static final long serialVersionUID = 1L;

    FenceLost(@Nullable Throwable cause) {
      super("the relay's fence connection is gone", cause);
    }
  }

  private final Connections connections;
  private final TransactionTemplate tx;
  private final KafkaTemplate<String, String> kafka;
  private final OutboxProperties outbox;
  private final WalRelayProperties props;
  private final IntSupplier drain;
  private final Clock clock;
  private final CrashPoints crash;
  private final RelayListener listener;
  private final OutboxSent sent;
  private final Counter published;
  private final AtomicLong lagMillis = new AtomicLong();
  private final AtomicLong lagBytes = new AtomicLong();
  private volatile boolean leader;
  private volatile boolean running;
  private volatile long confirmed;
  private volatile @Nullable String recorded;
  private @Nullable Thread thread;

  /**
   * @param drain publishes one batch of unpublished rows the polling way and returns how many it
   *     published: {@link OutboxRelay#relayOnce()}
   */
  public WalRelay(
      Connections connections,
      TransactionTemplate tx,
      KafkaTemplate<String, String> kafka,
      OutboxProperties outbox,
      WalRelayProperties props,
      IntSupplier drain,
      Clock clock,
      CrashPoints crash,
      RelayListener listener,
      OutboxSent sent,
      MeterRegistry meters) {
    this.connections = connections;
    this.tx = tx;
    this.kafka = kafka;
    this.outbox = outbox;
    this.props = props;
    this.drain = drain;
    this.clock = clock;
    this.crash = crash;
    this.listener = listener;
    this.sent = sent;
    this.published = meters.counter("payflow.outbox.published");
    Gauge.builder("payflow.outbox.wal.lag", lagMillis, l -> l.get() / 1000.0)
        .description("how long ago the oldest transaction the WAL relay hasn't confirmed committed")
        .baseUnit("seconds")
        .register(meters);
    Gauge.builder("payflow.outbox.wal.lag.bytes", lagBytes, AtomicLong::get)
        .description("write-ahead log the WAL relay's slot holds back")
        .baseUnit("bytes")
        .register(meters);
  }

  /** Whether this instance holds the lock and relays. */
  public boolean isLeader() {
    return leader;
  }

  /** The last snapshot this relay recorded as sent, null before the first. */
  @Nullable String recorded() {
    return recorded;
  }

  /** The last position this relay confirmed to the server, 0 before the first. */
  long confirmed() {
    return confirmed;
  }

  private void loop() {
    while (running) {
      try {
        session();
      } catch (RuntimeException | SQLException e) {
        log.warn("WAL relay failed, will retry: {}", e.getMessage());
      }
      if (!running) {
        return;
      }
      try {
        Thread.sleep(props.retryInterval());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  /**
   * Waits for the lock, then streams until stopped or until something fails. Returns when it lets
   * go of the lock.
   */
  void session() throws SQLException {
    try (Connection fence = connections.open(false)) {
      fence.setAutoCommit(true);
      while (!tryLock(fence)) {
        // Another instance relays: its lag is its own to report, the slot's is everyone's.
        lagMillis.set(0);
        refreshLagBytes(fence);
        if (!sleep(props.retryInterval())) {
          return;
        }
      }
      leader = true;
      log.info("WAL relay holds the lock; streaming slot {}", props.slot());
      try {
        prepareSlot(fence);
        refreshLagBytes(fence);
        try (Connection replication = connections.open(true)) {
          PGReplicationStream stream =
              replication
                  .unwrap(PGConnection.class)
                  .getReplicationAPI()
                  .replicationStream()
                  .logical()
                  .withSlotName(props.slot())
                  .withSlotOption("proto_version", "1")
                  .withSlotOption("publication_names", props.publication())
                  .withSlotOption("messages", "true")
                  .withStatusInterval(
                      (int) props.statusInterval().toMillis(), TimeUnit.MILLISECONDS)
                  .start();
          // Closing the connection ends the stream without waiting for the server to agree, which
          // a session that failed half way may never get. What was confirmed is already reported.
          stream(stream, fence);
        }
      } finally {
        // The lag stays as it was: until another instance takes the lock, it is still this one's.
        leader = false;
      }
    }
  }

  private boolean tryLock(Connection fence) throws SQLException {
    try (PreparedStatement s = fence.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
      s.setLong(1, LOCK_KEY);
      try (ResultSet rs = s.executeQuery()) {
        rs.next();
        return rs.getBoolean(1);
      }
    }
  }

  /**
   * Creates the slot if it doesn't exist yet, and publishes what the slot can't see the polling way
   * unless that was done for this slot already.
   */
  private void prepareSlot(Connection fence) throws SQLException {
    try (PreparedStatement s =
        fence.prepareStatement("SELECT 1 FROM pg_publication WHERE pubname = ?")) {
      s.setString(1, props.publication());
      try (ResultSet rs = s.executeQuery()) {
        if (!rs.next()) {
          throw new IllegalStateException("publication " + props.publication() + " is missing");
        }
      }
    }
    String plugin = null;
    try (PreparedStatement s =
        fence.prepareStatement(
            """
            SELECT plugin FROM pg_replication_slots
            WHERE slot_name = ? AND database = current_database()
            """)) {
      s.setString(1, props.slot());
      try (ResultSet rs = s.executeQuery()) {
        if (rs.next()) {
          plugin = rs.getString(1);
        }
      }
    }
    if (plugin == null) {
      // A slot of this name existed before: what its snapshot covers was sent, and the drain below
      // must not send it all again.
      int marked = sent.markAllSent(props.slot(), clock.instant());
      if (marked > 0) {
        log.info("marked {} events the old slot {} had sent as published", marked, props.slot());
      }
      // Waits for transactions that are running to finish; whatever commits after it is streamed.
      try (PreparedStatement s =
          fence.prepareStatement("SELECT pg_create_logical_replication_slot(?, 'pgoutput')")) {
        s.setString(1, props.slot());
        s.execute();
      }
      try (PreparedStatement s =
          fence.prepareStatement(
              """
              INSERT INTO outbox_wal_slots (slot, created_at) VALUES (?, now())
              ON CONFLICT (slot) DO UPDATE
              SET created_at = now(), drained_at = NULL, sent_snapshot = NULL, sent_at = NULL
              """)) {
        s.setString(1, props.slot());
        s.executeUpdate();
      }
      log.info("created replication slot {}", props.slot());
    } else if (!plugin.equals("pgoutput")) {
      throw new IllegalStateException(
          "replication slot " + props.slot() + " decodes with " + plugin + ", not pgoutput");
    }
    boolean drained;
    try (PreparedStatement s =
        fence.prepareStatement(
            "SELECT drained_at IS NOT NULL FROM outbox_wal_slots WHERE slot = ?")) {
      s.setString(1, props.slot());
      try (ResultSet rs = s.executeQuery()) {
        drained = rs.next() && rs.getBoolean(1);
      }
    }
    if (!drained) {
      int n = 0;
      for (int batch; (batch = drain.getAsInt()) > 0; ) {
        checkFence(fence);
        n += batch;
      }
      try (PreparedStatement s =
          fence.prepareStatement(
              """
              INSERT INTO outbox_wal_slots (slot, created_at, drained_at) VALUES (?, now(), now())
              ON CONFLICT (slot) DO UPDATE SET drained_at = now()
              """)) {
        s.setString(1, props.slot());
        s.executeUpdate();
      }
      log.info("published {} events from before slot {} the polling way", n, props.slot());
    }
  }

  private void stream(PGReplicationStream stream, Connection fence) throws SQLException {
    // What an earlier session confirmed may not have reached the server; the server resends from
    // the slot's position, and this session counts from there.
    confirmed = 0;
    Map<Integer, Relation> relations = new HashMap<>();
    @Nullable Columns columns = null;
    int outboxOid = -1;
    @Nullable List<Event> open = null;
    List<Event> batch = new ArrayList<>();
    long batchEnd = 0;
    @Nullable Instant oldestCommit = null;
    // Measured apart from the clock, which only dates commits.
    long lastCheck = System.nanoTime() - CHECK_INTERVAL.toNanos();
    // The snapshot of the latest marker, to record once everything before it is confirmed.
    @Nullable String marker = null;
    // Whether events arrived since the last marker was written; at the start, an earlier session's
    // last events may not be covered yet.
    boolean uncovered = true;
    long lastMarker = System.nanoTime() - CHECK_INTERVAL.toNanos();
    while (running) {
      ByteBuffer raw = stream.readPending();
      if (raw == null) {
        if (batchEnd > confirmed) {
          // Everything the server had sent is in: whole transactions, none half read.
          flush(stream, fence, batch, batchEnd);
          batch = new ArrayList<>();
          oldestCommit = null;
          marker = record(fence, marker);
        } else if (open == null && batch.isEmpty()) {
          // Nothing of ours is in flight, so the server can forget all it sent, even transactions
          // that touched nothing in the publication; otherwise the slot holds back their log.
          LogSequenceNumber received = stream.getLastReceiveLSN();
          if (received.asLong() > confirmed) {
            stream.setAppliedLSN(received);
            stream.setFlushedLSN(received);
            confirmed = received.asLong();
          }
        }
        Instant now = clock.instant();
        lagMillis.set(oldestCommit == null ? 0 : lagMillis(oldestCommit, now));
        if (System.nanoTime() - lastCheck >= CHECK_INTERVAL.toNanos()) {
          lastCheck = System.nanoTime();
          checkFence(fence);
          refreshLagBytes(fence);
        }
        if (uncovered && System.nanoTime() - lastMarker >= CHECK_INTERVAL.toNanos()) {
          lastMarker = System.nanoTime();
          uncovered = false;
          writeMarker(fence);
        }
        if (!sleep(props.idleWait())) {
          return;
        }
        continue;
      }
      Message m = PgOutput.decode(raw);
      switch (m) {
        case Begin _ -> open = new ArrayList<>();
        case Relation r -> {
          relations.put(r.oid(), r);
          if (r.namespace().equals("public") && r.name().equals("outbox")) {
            columns = Columns.of(r);
            outboxOid = r.oid();
          }
        }
        case Insert i -> {
          if (open == null) {
            throw new IllegalStateException("an insert outside a transaction");
          }
          if (i.relation() == outboxOid && columns != null) {
            open.add(columns.event(i));
          } else if (!relations.containsKey(i.relation())) {
            throw new IllegalStateException("an insert into relation " + i.relation() + " unseen");
          }
        }
        case Commit c -> {
          if (open == null) {
            throw new IllegalStateException("a commit outside a transaction");
          }
          uncovered |= !open.isEmpty();
          batch.addAll(open);
          open = null;
          batchEnd = c.endLsn();
          if (oldestCommit == null) {
            oldestCommit = c.commitTime();
          }
          lagMillis.set(lagMillis(oldestCommit, clock.instant()));
          if (batch.size() >= props.batchSize()) {
            flush(stream, fence, batch, batchEnd);
            batch = new ArrayList<>();
            oldestCommit = null;
            marker = record(fence, marker);
            // Busy, the stream may never fall idle: markers are written from here too.
            if (uncovered && System.nanoTime() - lastMarker >= CHECK_INTERVAL.toNanos()) {
              lastMarker = System.nanoTime();
              uncovered = false;
              writeMarker(fence);
            }
          }
        }
        case LogicalMessage l -> {
          if (!l.transactional() && l.prefix().equals(OutboxSent.MARKER_PREFIX)) {
            if (open != null) {
              throw new IllegalStateException("a marker inside a transaction");
            }
            // Every transaction the snapshot shows committed is in the batch or confirmed. Any
            // instance's marker will do: what it says holds for every slot.
            marker = l.text();
            if (batch.isEmpty()) {
              marker = record(fence, marker);
            }
          }
        }
        case Other _ -> {}
      }
    }
  }

  /**
   * Writes a marker: a logical message holding the current snapshot, which the stream carries after
   * every transaction the snapshot shows committed.
   */
  private static void writeMarker(Connection fence) throws SQLException {
    try (PreparedStatement s =
        fence.prepareStatement(
            "SELECT pg_logical_emit_message(false, ?, pg_current_snapshot()::text)")) {
      s.setString(1, OutboxSent.MARKER_PREFIX);
      s.execute();
    }
  }

  /**
   * Records {@code snapshot}, whose transactions are all sent and confirmed, as what the slot has
   * sent, unless a later one is recorded already. Returns null, the marker it has used up.
   */
  private @Nullable String record(Connection fence, @Nullable String snapshot) throws SQLException {
    if (snapshot == null) {
      return null;
    }
    String literal = OutboxSent.literal(snapshot);
    try (PreparedStatement s =
        fence.prepareStatement(
            "UPDATE outbox_wal_slots SET sent_snapshot = "
                + literal
                + ", sent_at = now() WHERE slot = ? AND (sent_snapshot IS NULL"
                + " OR pg_snapshot_xmax(sent_snapshot) <= pg_snapshot_xmax("
                + literal
                + "))")) {
      s.setString(1, props.slot());
      s.executeUpdate();
    }
    recorded = snapshot;
    return null;
  }

  private static long lagMillis(Instant oldestCommit, Instant now) {
    return Math.max(0, Duration.between(oldestCommit, now).toMillis());
  }

  /**
   * Sends a batch, waits for Kafka, hands it to the listener, then confirms {@code end}: the end of
   * the batch's last commit.
   */
  private void flush(PGReplicationStream stream, Connection fence, List<Event> batch, long end)
      throws SQLException {
    if (!batch.isEmpty()) {
      checkFence(fence);
      List<CompletableFuture<?>> sends = new ArrayList<>(batch.size());
      for (Event e : batch) {
        sends.add(
            kafka.send(
                OutboxRelay.record(
                    OutboxRelay.topic(outbox, e.type()),
                    e.aggregateId(),
                    e.payload(),
                    e.eventId(),
                    e.type(),
                    e.correlationId(),
                    e.traceparent())));
      }
      try {
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new))
            .get(outbox.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted while publishing", e);
      } catch (ExecutionException | TimeoutException e) {
        throw new IllegalStateException("Kafka did not acknowledge the batch", e);
      }
      crash.at("wal:sent");
      List<Long> ids = batch.stream().map(Event::id).toList();
      Instant oldest = batch.stream().map(Event::createdAt).min(Instant::compareTo).orElseThrow();
      Instant now = clock.instant();
      tx.executeWithoutResult(s -> listener.relayed(ids, oldest, now));
      checkFence(fence);
    }
    LogSequenceNumber lsn = LogSequenceNumber.valueOf(end);
    stream.setAppliedLSN(lsn);
    stream.setFlushedLSN(lsn);
    stream.forceUpdateStatus();
    confirmed = end;
    published.increment(batch.size());
  }

  private static void checkFence(Connection fence) {
    try {
      if (!fence.isValid(2)) {
        throw new FenceLost(null);
      }
    } catch (SQLException e) {
      throw new FenceLost(e);
    }
  }

  private void refreshLagBytes(Connection fence) {
    try (PreparedStatement s =
        fence.prepareStatement(
            """
            SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
            FROM pg_replication_slots WHERE slot_name = ? AND database = current_database()
            """)) {
      s.setString(1, props.slot());
      try (ResultSet rs = s.executeQuery()) {
        lagBytes.set(rs.next() ? Math.max(0, rs.getLong(1)) : 0);
      }
    } catch (SQLException e) {
      log.debug("could not read the slot's lag: {}", e.getMessage());
    }
  }

  /** Sleeps unless stopped; false if stopped. */
  private boolean sleep(Duration d) {
    if (!running) {
      return false;
    }
    try {
      Thread.sleep(d);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
    return running;
  }

  @Override
  public void start() {
    if (!outbox.enabled() || props.mode() != WalRelayProperties.Mode.WAL || running) {
      return;
    }
    running = true;
    thread = Thread.ofPlatform().daemon().name("outbox-wal-relay").start(this::loop);
  }

  @Override
  public void stop() {
    running = false;
    Thread t = thread;
    if (t != null) {
      try {
        t.join(outbox.sendTimeout().toMillis() + props.retryInterval().toMillis() + 2000);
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
