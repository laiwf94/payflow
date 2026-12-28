package io.github.laiwf94.payflow.reconcile;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Reconciliation findings as operators work them: list them, oldest first, and resolve or reopen
 * one. Each resolve and reopen changes the finding and appends a {@code
 * reconciliation_finding_actions} row in one transaction (V58), so the trail holds every decision
 * and who made it. What a finding says is never changed, and a finding is never deleted.
 */
@Repository
public class Findings {

  /** At most this many findings are listed on one page. */
  public static final int MAX_LISTED = 500;

  /** What an operator decided about a finding, as {@code resolution} spells it. */
  public enum Resolution {
    /** The money was put right, by the provider or by payflow. */
    CORRECTED,
    /** The difference is accepted as it is. */
    WRITTEN_OFF,
    /** The finding is wrong: test traffic, a reference that was never payflow's. */
    NOT_AN_ERROR;

    public String code() {
      return name().toLowerCase(Locale.ROOT);
    }

    public static Optional<Resolution> of(String code) {
      for (Resolution r : values()) {
        if (r.code().equals(code)) {
          return Optional.of(r);
        }
      }
      return Optional.empty();
    }
  }

  /** Which findings a listing shows. */
  public enum Status {
    OPEN,
    RESOLVED,
    ALL;

    public static Optional<Status> of(String code) {
      for (Status s : values()) {
        if (s.name().toLowerCase(Locale.ROOT).equals(code)) {
          return Optional.of(s);
        }
      }
      return Optional.empty();
    }
  }

  /** One finding as recorded, with its resolution when it has one. */
  public record Finding(
      UUID id,
      String provider,
      LocalDate settlementDate,
      String kind,
      String movement,
      String subject,
      String providerId,
      String paymentReference,
      UUID orderId,
      UUID paymentId,
      UUID refundId,
      Long expectedMinor,
      Long settledMinor,
      String currency,
      String settledCurrency,
      Instant detectedAt,
      Instant resolvedAt,
      String resolvedBy,
      Resolution resolution,
      String resolutionReason) {

    public boolean resolved() {
      return resolvedAt != null;
    }
  }

  /** One resolve or reopen, as the audit trail keeps it. */
  public record Action(
      UUID id,
      UUID findingId,
      String action,
      Resolution resolution,
      String operator,
      String reason,
      String requestId,
      Instant createdAt) {}

  /**
   * What to list: findings in {@code status}, of one provider and kind when given, after the
   * finding {@code startingAfter} in (detected_at, id) order when given.
   */
  public record Filter(
      Status status, Optional<String> provider, Optional<String> kind, Optional<UUID> after) {}

  /** A page of findings, and whether more follow it. */
  public record Page(List<Finding> findings, boolean hasMore) {}

  /** Who acts on a finding, and why. */
  public record Request(String operator, String reason, String requestId) {}

  /** The result of a resolve or reopen. */
  public sealed interface Outcome {
    /** The finding as it is now, and the action recorded. */
    record Done(Finding finding, Action action) implements Outcome {}

    /** No finding has that id. */
    record NotFound() implements Outcome {}

    /** The finding is already in the state the action would put it in. */
    record WrongState(Finding finding) implements Outcome {}
  }

  private final JdbcClient jdbc;
  private final Clock clock;

  public Findings(JdbcClient jdbc, Clock clock) {
    this.jdbc = jdbc;
    this.clock = clock;
  }

  /**
   * Up to {@code limit} findings, oldest detected first; empty when {@code filter.after()} names no
   * finding.
   */
  @Transactional(readOnly = true)
  public Optional<Page> list(Filter filter, int limit) {
    if (limit < 1 || limit > MAX_LISTED) {
      throw new IllegalArgumentException("limit is 1 to " + MAX_LISTED);
    }
    StringBuilder sql = new StringBuilder("SELECT * FROM reconciliation_findings f WHERE true");
    switch (filter.status()) {
      case OPEN -> sql.append(" AND f.resolved_at IS NULL");
      case RESOLVED -> sql.append(" AND f.resolved_at IS NOT NULL");
      case ALL -> {}
    }
    filter.provider().ifPresent(p -> sql.append(" AND f.provider = :provider"));
    filter.kind().ifPresent(k -> sql.append(" AND f.kind = :kind"));
    Optional<OffsetDateTime> afterAt = Optional.empty();
    if (filter.after().isPresent()) {
      afterAt =
          jdbc.sql("SELECT detected_at FROM reconciliation_findings WHERE id = :id")
              .param("id", filter.after().get())
              .query(OffsetDateTime.class)
              .optional();
      if (afterAt.isEmpty()) {
        return Optional.empty();
      }
      sql.append(" AND (f.detected_at, f.id) > (:afterAt, :afterId)");
    }
    sql.append(" ORDER BY f.detected_at, f.id LIMIT :limit");
    JdbcClient.StatementSpec q = jdbc.sql(sql.toString()).param("limit", limit + 1);
    if (filter.provider().isPresent()) {
      q = q.param("provider", filter.provider().get());
    }
    if (filter.kind().isPresent()) {
      q = q.param("kind", filter.kind().get());
    }
    if (afterAt.isPresent()) {
      q = q.param("afterAt", afterAt.get()).param("afterId", filter.after().get());
    }
    List<Finding> rows = new ArrayList<>(q.query((rs, n) -> map(rs)).list());
    boolean more = rows.size() > limit;
    return Optional.of(new Page(more ? rows.subList(0, limit) : rows, more));
  }

  @Transactional(readOnly = true)
  public Optional<Finding> find(UUID id) {
    return jdbc.sql("SELECT * FROM reconciliation_findings WHERE id = :id")
        .param("id", id)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /** The finding's resolves and reopens, oldest first. */
  @Transactional(readOnly = true)
  public List<Action> actions(UUID findingId) {
    return jdbc.sql(
            """
            SELECT * FROM reconciliation_finding_actions WHERE finding_id = :id
            ORDER BY created_at, id
            """)
        .param("id", findingId)
        .query((rs, n) -> mapAction(rs))
        .list();
  }

  /** Resolves an open finding; a resolved one is left as it is ({@link Outcome.WrongState}). */
  @Transactional
  public Outcome resolve(UUID id, Resolution resolution, Request request) {
    Instant now = now();
    Optional<Finding> updated =
        jdbc.sql(
                """
                UPDATE reconciliation_findings
                SET resolved_at = :now, resolved_by = :operator, resolution = :resolution,
                    resolution_reason = :reason
                WHERE id = :id AND resolved_at IS NULL
                RETURNING *
                """)
            .param("now", ts(now))
            .param("operator", request.operator())
            .param("resolution", resolution.code())
            .param("reason", request.reason())
            .param("id", id)
            .query((rs, n) -> map(rs))
            .optional();
    return outcome(id, updated, "resolve", resolution, request, now);
  }

  /** Opens a resolved finding again; an open one is left as it is ({@link Outcome.WrongState}). */
  @Transactional
  public Outcome reopen(UUID id, Request request) {
    Instant now = now();
    Optional<Finding> updated =
        jdbc.sql(
                """
                UPDATE reconciliation_findings
                SET resolved_at = NULL, resolved_by = NULL, resolution = NULL,
                    resolution_reason = NULL
                WHERE id = :id AND resolved_at IS NOT NULL
                RETURNING *
                """)
            .param("id", id)
            .query((rs, n) -> map(rs))
            .optional();
    return outcome(id, updated, "reopen", null, request, now);
  }

  private Outcome outcome(
      UUID id,
      Optional<Finding> updated,
      String action,
      Resolution resolution,
      Request request,
      Instant now) {
    if (updated.isEmpty()) {
      return find(id).<Outcome>map(Outcome.WrongState::new).orElseGet(Outcome.NotFound::new);
    }
    Action a =
        new Action(
            UUID.randomUUID(),
            id,
            action,
            resolution,
            request.operator(),
            request.reason(),
            request.requestId(),
            now);
    jdbc.sql(
            """
            INSERT INTO reconciliation_finding_actions (id, finding_id, action, resolution,
                operator, reason, request_id, created_at)
            VALUES (:id, :finding, :action, :resolution, :operator, :reason, :requestId, :now)
            """)
        .param("id", a.id())
        .param("finding", id)
        .param("action", action)
        .param("resolution", resolution == null ? null : resolution.code())
        .param("operator", a.operator())
        .param("reason", a.reason())
        .param("requestId", a.requestId())
        .param("now", ts(now))
        .update();
    return new Outcome.Done(updated.get(), a);
  }

  /** To the microsecond, as the database keeps it, so a response reads like a later fetch. */
  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private static OffsetDateTime ts(Instant i) {
    return OffsetDateTime.ofInstant(i, ZoneOffset.UTC);
  }

  private static Instant instant(ResultSet rs, String column) throws SQLException {
    OffsetDateTime t = rs.getObject(column, OffsetDateTime.class);
    return t == null ? null : t.toInstant();
  }

  private static Long nullableLong(ResultSet rs, String column) throws SQLException {
    long v = rs.getLong(column);
    return rs.wasNull() ? null : v;
  }

  private static Finding map(ResultSet rs) throws SQLException {
    String resolution = rs.getString("resolution");
    return new Finding(
        rs.getObject("id", UUID.class),
        rs.getString("provider"),
        rs.getObject("settlement_date", LocalDate.class),
        rs.getString("kind"),
        rs.getString("movement"),
        rs.getString("subject"),
        rs.getString("provider_id"),
        rs.getString("payment_reference"),
        rs.getObject("order_id", UUID.class),
        rs.getObject("payment_id", UUID.class),
        rs.getObject("refund_id", UUID.class),
        nullableLong(rs, "expected_minor"),
        nullableLong(rs, "settled_minor"),
        rs.getString("currency"),
        rs.getString("settled_currency"),
        instant(rs, "detected_at"),
        instant(rs, "resolved_at"),
        rs.getString("resolved_by"),
        resolution == null ? null : Resolution.of(resolution).orElseThrow(),
        rs.getString("resolution_reason"));
  }

  private static Action mapAction(ResultSet rs) throws SQLException {
    String resolution = rs.getString("resolution");
    return new Action(
        rs.getObject("id", UUID.class),
        rs.getObject("finding_id", UUID.class),
        rs.getString("action"),
        resolution == null ? null : Resolution.of(resolution).orElseThrow(),
        rs.getString("operator"),
        rs.getString("reason"),
        rs.getString("request_id"),
        instant(rs, "created_at"));
  }
}
