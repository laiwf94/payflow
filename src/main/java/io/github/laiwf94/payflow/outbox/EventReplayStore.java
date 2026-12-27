package io.github.laiwf94.payflow.outbox;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The {@code event_replays} table, and the outbox reads a replay makes.
 *
 * <p>Every write the replayer makes is fenced on the lease token it claimed the replay with, so a
 * replayer whose lease ran out and was taken over can no longer move the cursor. Operator changes
 * (pause, resume, cancel) are fenced on the state they start from instead, and leave the lease
 * alone: a replayer in the middle of a batch still records how far it got, then sees the new state
 * and lets go.
 */
public class EventReplayStore {

  /** Where a replay is. Running and paused replays are unfinished; the other two are final. */
  public enum State {
    RUNNING,
    PAUSED,
    COMPLETED,
    CANCELLED;

    public String code() {
      return name().toLowerCase(Locale.ROOT);
    }

    public boolean finished() {
      return this == COMPLETED || this == CANCELLED;
    }

    static State of(String code) {
      return valueOf(code.toUpperCase(Locale.ROOT));
    }
  }

  /** One replay as stored. {@code cursor} is the outbox id of the last event it replayed. */
  public record Replay(
      UUID id,
      String topic,
      Instant from,
      Instant to,
      int rate,
      State state,
      long cursor,
      long replayed,
      String requestedBy,
      String reason,
      @Nullable String requestId,
      String updatedBy,
      @Nullable Instant leaseUntil,
      Instant createdAt,
      Instant updatedAt,
      @Nullable Instant finishedAt) {

    public boolean leasedAt(Instant now) {
      return leaseUntil != null && leaseUntil.isAfter(now);
    }
  }

  /** What an operator asks for; {@code after} is the cursor to start after (0 for the start). */
  public record NewReplay(
      String topic,
      Instant from,
      Instant to,
      int rate,
      long after,
      String operator,
      String reason,
      @Nullable String requestId) {}

  /** A replay this replayer holds, and the token that proves it. */
  public record Claimed(Replay replay, UUID token) {}

  /**
   * One event to send again. {@code sent} is false for an event the relay hasn't published yet: a
   * replay stops in front of it rather than overtake the live stream.
   */
  public record Event(
      long id,
      UUID eventId,
      UUID aggregateId,
      String type,
      String payload,
      String correlationId,
      @Nullable String traceparent,
      boolean sent) {}

  private static final String COLUMNS =
      """
      id, topic, from_at, to_at, rate, state, cursor_id, replayed, requested_by, reason,
      request_id, updated_by, lease_until, created_at, updated_at, finished_at
      """;

  private final JdbcClient jdbc;
  private final OutboxSent sent;

  public EventReplayStore(JdbcClient jdbc, OutboxSent sent) {
    this.jdbc = jdbc;
    this.sent = sent;
  }

  public Replay create(NewReplay r, Instant now) {
    return jdbc.sql(
            "INSERT INTO event_replays (id, topic, from_at, to_at, rate, state, cursor_id,"
                + " requested_by, reason, request_id, updated_by, created_at, updated_at)"
                + " VALUES (:id, :topic, :from, :to, :rate, 'running', :after, :operator, :reason,"
                + " :requestId, :operator, :now, :now) RETURNING "
                + COLUMNS)
        .param("id", UUID.randomUUID())
        .param("topic", r.topic())
        .param("from", ts(r.from()))
        .param("to", ts(r.to()))
        .param("rate", r.rate())
        .param("after", r.after())
        .param("operator", r.operator())
        .param("reason", r.reason())
        .param("requestId", r.requestId())
        .param("now", ts(now))
        .query(EventReplayStore::map)
        .single();
  }

  public Optional<Replay> find(UUID id) {
    return jdbc.sql("SELECT " + COLUMNS + " FROM event_replays WHERE id = :id")
        .param("id", id)
        .query(EventReplayStore::map)
        .optional();
  }

  /** The newest {@code limit} replays, newest first. */
  public List<Replay> list(int limit) {
    return jdbc.sql(
            "SELECT "
                + COLUMNS
                + " FROM event_replays ORDER BY created_at DESC, id DESC LIMIT :limit")
        .param("limit", limit)
        .query(EventReplayStore::map)
        .list();
  }

  /**
   * Leases the oldest running replay no live replayer holds, for {@code lease}. A replay whose
   * replayer died is claimed again once its lease has run out, from its cursor.
   */
  public Optional<Claimed> claim(Instant now, Duration lease) {
    UUID token = UUID.randomUUID();
    return jdbc.sql(
            "UPDATE event_replays SET lease_token = :token, lease_until = :until WHERE id = ("
                + " SELECT id FROM event_replays"
                + " WHERE state = 'running' AND (lease_until IS NULL OR lease_until <= :now)"
                + " ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING "
                + COLUMNS)
        .param("token", token)
        .param("until", ts(now.plus(lease)))
        .param("now", ts(now))
        .query(EventReplayStore::map)
        .optional()
        .map(r -> new Claimed(r, token));
  }

  /**
   * The order events after {@code cursor} created inside the replay's range, in outbox id order,
   * which is the order each order's events were written in. Operator events are never replayed:
   * they belong to another topic. Whether each was sent is {@link OutboxSent}'s, whichever relay
   * sent it.
   */
  public List<Event> events(Replay r, long cursor, int limit) {
    return jdbc.sql(
            """
            SELECT id, event_id, aggregate_id, event_type, payload::text AS payload,
                   correlation_id, traceparent, %s AS sent
            FROM outbox
            WHERE created_at >= :from AND created_at < :to AND id > :cursor
              AND event_type NOT LIKE 'ops.%%'
            ORDER BY id
            LIMIT :limit
            """
                .formatted(OutboxSent.sent("outbox", sent.snapshot())))
        .param("from", ts(r.from()))
        .param("to", ts(r.to()))
        .param("cursor", cursor)
        .param("limit", limit)
        .query(
            (rs, i) ->
                new Event(
                    rs.getLong("id"),
                    rs.getObject("event_id", UUID.class),
                    rs.getObject("aggregate_id", UUID.class),
                    rs.getString("event_type"),
                    rs.getString("payload"),
                    rs.getString("correlation_id"),
                    rs.getString("traceparent"),
                    rs.getBoolean("sent")))
        .list();
  }

  /**
   * Records that every event up to {@code cursor} was sent, {@code count} of them in this batch,
   * and renews the lease. Returns the replay's state afterwards, or empty when the lease is no
   * longer this replayer's.
   */
  public Optional<State> advance(
      UUID id, UUID token, long cursor, int count, Instant now, Duration lease) {
    return jdbc.sql(
            """
            UPDATE event_replays
            SET cursor_id = :cursor, replayed = replayed + :count, lease_until = :until,
                updated_at = :now
            WHERE id = :id AND lease_token = :token
            RETURNING state
            """)
        .param("cursor", cursor)
        .param("count", count)
        .param("until", ts(now.plus(lease)))
        .param("now", ts(now))
        .param("id", id)
        .param("token", token)
        .query((rs, i) -> State.of(rs.getString(1)))
        .optional();
  }

  /** Renews the lease without moving the cursor; the state afterwards, or empty if lost. */
  public Optional<State> renew(UUID id, UUID token, Instant now, Duration lease) {
    return jdbc.sql(
            """
            UPDATE event_replays SET lease_until = :until
            WHERE id = :id AND lease_token = :token
            RETURNING state
            """)
        .param("until", ts(now.plus(lease)))
        .param("id", id)
        .param("token", token)
        .query((rs, i) -> State.of(rs.getString(1)))
        .optional();
  }

  /** Marks a running replay completed and lets it go. False if the lease or state moved on. */
  public boolean complete(UUID id, UUID token, Instant now) {
    return jdbc.sql(
                """
                UPDATE event_replays
                SET state = 'completed', finished_at = :now, updated_at = :now,
                    lease_token = NULL, lease_until = NULL
                WHERE id = :id AND lease_token = :token AND state = 'running'
                """)
            .param("now", ts(now))
            .param("id", id)
            .param("token", token)
            .update()
        == 1;
  }

  /** Lets a replay go, so the next claim (here or elsewhere) can take it at once. */
  public void release(UUID id, UUID token) {
    jdbc.sql(
            """
            UPDATE event_replays SET lease_token = NULL, lease_until = NULL
            WHERE id = :id AND lease_token = :token
            """)
        .param("id", id)
        .param("token", token)
        .update();
  }

  /**
   * Moves a replay from one of {@code from} to {@code to} on an operator's word. Empty when the
   * replay is in none of {@code from} (or doesn't exist).
   */
  public Optional<Replay> transition(
      UUID id, Set<State> from, State to, String operator, Instant now) {
    return jdbc.sql(
            "UPDATE event_replays SET state = :to, updated_by = :operator, updated_at = :now,"
                + " finished_at = CASE WHEN :finished THEN CAST(:now AS timestamptz) END,"
                + " lease_token = CASE WHEN :finished THEN NULL ELSE lease_token END,"
                + " lease_until = CASE WHEN :finished THEN NULL ELSE lease_until END"
                + " WHERE id = :id AND state = ANY(:from) RETURNING "
                + COLUMNS)
        .param("to", to.code())
        .param("operator", operator)
        .param("now", ts(now))
        .param("finished", to.finished())
        .param("id", id)
        .param("from", from.stream().map(State::code).toArray(String[]::new))
        .query(EventReplayStore::map)
        .optional();
  }

  private static Replay map(ResultSet rs, int row) throws SQLException {
    return new Replay(
        rs.getObject("id", UUID.class),
        rs.getString("topic"),
        instant(rs, "from_at"),
        instant(rs, "to_at"),
        rs.getInt("rate"),
        State.of(rs.getString("state")),
        rs.getLong("cursor_id"),
        rs.getLong("replayed"),
        rs.getString("requested_by"),
        rs.getString("reason"),
        rs.getString("request_id"),
        rs.getString("updated_by"),
        instant(rs, "lease_until"),
        instant(rs, "created_at"),
        instant(rs, "updated_at"),
        instant(rs, "finished_at"));
  }

  private static Instant instant(ResultSet rs, String column) throws SQLException {
    OffsetDateTime t = rs.getObject(column, OffsetDateTime.class);
    return t == null ? null : t.toInstant();
  }

  private static OffsetDateTime ts(Instant i) {
    return i.atOffset(ZoneOffset.UTC);
  }
}
