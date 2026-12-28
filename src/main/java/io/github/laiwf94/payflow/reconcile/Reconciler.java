package io.github.laiwf94.payflow.reconcile;

import io.github.laiwf94.payflow.gateway.CallResult;
import io.github.laiwf94.payflow.gateway.PaymentProviders;
import io.github.laiwf94.payflow.gateway.SettlementLine;
import io.github.laiwf94.payflow.gateway.SettlementPage;
import io.github.laiwf94.payflow.gateway.SettlementReports;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Compares payflow's record of the money it moved with each provider's settlement report, one UTC
 * day at a time, and writes every disagreement to {@code reconciliation_findings}.
 *
 * <p>A day's run:
 *
 * <ol>
 *   <li>Claims the day in {@code reconciliation_runs} with a lease, so two instances never read the
 *       same report at once. The lease is renewed after every page; a run that dies frees the day
 *       when it runs out.
 *   <li>Reads the provider's report for the day, widened by {@link
 *       ReconciliationProperties#margin()} at each end, and stores its lines in {@code
 *       settlement_lines}. A line read before (the margin of the day next to it, or an earlier run)
 *       is kept once.
 *   <li>Compares, in one transaction, three kinds of movement, each matched by the provider's id
 *       and the reference payflow sent, never by amount or time:
 *       <ul>
 *         <li>captures: a tender's {@code captured_minor} with the capture lines of its reference
 *             and provider payment id;
 *         <li>refunds: each succeeded refund share's amount with the refund lines of its refund id
 *             and provider refund id;
 *         <li>reversals: what the saga gave back undoing a failed order (the tender's {@code
 *             refunded_minor} less its succeeded shares) with the lines of reference {@code
 *             reverse-<provider payment id>}.
 *       </ul>
 *       A movement payflow made that day with no line is {@code missing}; a line of that day that
 *       no movement of payflow's explains is {@code extra}; a movement whose lines add up to a
 *       different amount, or carry another currency, is {@code mismatched}, whichever of the two
 *       sides fell on the day.
 *   <li>Records the run as done with what it compared and found.
 * </ol>
 *
 * <p>Each disagreement is one row, keyed by the movement it is about, so a day reconciled again and
 * a movement reached from two days add nothing new. A reversal is compared on the day its tender
 * was captured, since the saga undoes a capture within its own run.
 */
@Component
@EnableConfigurationProperties(ReconciliationProperties.class)
public class Reconciler {

  private static final Logger log = LoggerFactory.getLogger(Reconciler.class);

  /** What a run compared and found. */
  public record Result(
      String provider, LocalDate day, int linesFetched, int movements, Map<Kind, Integer> found) {

    public int findings() {
      return found.values().stream().mapToInt(Integer::intValue).sum();
    }
  }

  /** The kinds of disagreement, as {@code reconciliation_findings.kind} spells them. */
  public enum Kind {
    MISSING,
    EXTRA,
    MISMATCHED;

    String code() {
      return name().toLowerCase(java.util.Locale.ROOT);
    }
  }

  /** A run that could not finish: the report could not be read, or the day was taken over. */
  public static final class ReconciliationException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    ReconciliationException(String message) {
      super(message);
    }
  }

  /** A canonical UUID as payflow writes one: what a tender's and a refund's references start as. */
  private static final Pattern UUID_TEXT =
      Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

  /** The reference prefix of the saga's reversals ({@code Keys.reverse}). */
  static final String REVERSAL_PREFIX = "reverse-";

  /** The tender a payment reference names: its order and position, or null if not payflow's. */
  record TenderRef(UUID orderId, int position) {}

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final PaymentProviders providers;
  private final ReconciliationProperties props;
  private final Clock clock;
  private final MeterRegistry meters;

  public Reconciler(
      JdbcClient jdbc,
      TransactionTemplate tx,
      PaymentProviders providers,
      ReconciliationProperties props,
      Clock clock,
      MeterRegistry meters) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.providers = providers;
    this.props = props;
    this.clock = clock;
    this.meters = meters;
  }

  /** One round in the background, unless {@code payflow.reconciliation.enabled} is false. */
  @Scheduled(
      initialDelayString = "${payflow.reconciliation.interval:10m}",
      fixedDelayString = "${payflow.reconciliation.interval:10m}")
  public void scheduled() {
    if (!props.enabled()) {
      return;
    }
    round();
  }

  /**
   * Reconciles every due day not yet done, for every provider with a settlement report, oldest
   * first: the latest day whose {@link ReconciliationProperties#settleAfter()} has passed and
   * {@link ReconciliationProperties#lookbackDays()} before it. A day another instance holds is left
   * to it; a day that fails is tried again next round. Returns the runs that finished.
   */
  public List<Result> round() {
    LocalDate latest = latestDueDay();
    List<Result> done = new ArrayList<>();
    for (String provider : providers.settlementReports().keySet()) {
      for (LocalDate day = latest.minusDays(props.lookbackDays());
          !day.isAfter(latest);
          day = day.plusDays(1)) {
        try {
          run(provider, day, false).ifPresent(done::add);
        } catch (RuntimeException e) {
          log.warn("reconciling {} for {} failed, trying again next round", provider, day, e);
        }
      }
    }
    return done;
  }

  /** The latest day that is due: it ended at least {@code settleAfter} ago. */
  LocalDate latestDueDay() {
    return LocalDate.ofInstant(clock.instant().minus(props.settleAfter()), ZoneOffset.UTC)
        .minusDays(1);
  }

  /**
   * Reconciles {@code day} with {@code provider}'s report now, done before or not, unless another
   * run holds it (empty). Findings already recorded stay; only new disagreements are added.
   *
   * @throws IllegalArgumentException for a provider without a settlement report
   * @throws ReconciliationException when the report can't be read or the day is taken over
   */
  public Optional<Result> reconcile(String provider, LocalDate day) {
    if (!providers.settlementReports().containsKey(provider)) {
      throw new IllegalArgumentException("provider " + provider + " has no settlement report");
    }
    return run(provider, day, true);
  }

  private Optional<Result> run(String provider, LocalDate day, boolean again) {
    SettlementReports reports = providers.settlementReports().get(provider);
    UUID owner = UUID.randomUUID();
    if (!claim(provider, day, owner, again)) {
      return Optional.empty();
    }
    try {
      Result r = compare(provider, day, owner, fetch(reports, provider, day, owner));
      meters
          .counter("payflow.reconciliation.runs", "provider", provider, "outcome", "done")
          .increment();
      if (r.findings() > 0) {
        log.warn(
            "reconciling {} for {}: {} new findings {} over {} lines and {} movements",
            provider,
            day,
            r.findings(),
            r.found(),
            r.linesFetched(),
            r.movements());
      } else {
        log.info(
            "reconciled {} for {}: {} lines, {} movements, nothing new",
            provider,
            day,
            r.linesFetched(),
            r.movements());
      }
      return Optional.of(r);
    } catch (RuntimeException e) {
      meters
          .counter("payflow.reconciliation.runs", "provider", provider, "outcome", "failed")
          .increment();
      release(provider, day, owner);
      throw e;
    }
  }

  /**
   * Takes the day for {@code owner}: a new row, or one whose lease has run out and, unless {@code
   * again}, that isn't done.
   */
  private boolean claim(String provider, LocalDate day, UUID owner, boolean again) {
    Instant now = clock.instant();
    return jdbc.sql(
            """
            INSERT INTO reconciliation_runs (provider, settlement_date, owner, lease_until,
                                             started_at)
            VALUES (:p, :day, :owner, :until, :now)
            ON CONFLICT (provider, settlement_date) DO UPDATE
                SET owner = EXCLUDED.owner, lease_until = EXCLUDED.lease_until,
                    started_at = EXCLUDED.started_at, finished_at = NULL, lines_fetched = NULL,
                    movements = NULL, findings = NULL
                WHERE reconciliation_runs.lease_until <= EXCLUDED.started_at
                  AND (:again OR reconciliation_runs.finished_at IS NULL)
            RETURNING owner
            """)
        .param("p", provider)
        .param("day", day)
        .param("owner", owner)
        .param("until", ts(now.plus(props.lease())))
        .param("now", ts(now))
        .param("again", again)
        .query(UUID.class)
        .optional()
        .isPresent();
  }

  /** Keeps the day for another lease, or fails the run if another instance took it over. */
  private void renew(String provider, LocalDate day, UUID owner) {
    int n =
        jdbc.sql(
                """
                UPDATE reconciliation_runs SET lease_until = :until
                WHERE provider = :p AND settlement_date = :day AND owner = :owner
                  AND finished_at IS NULL
                """)
            .param("until", ts(clock.instant().plus(props.lease())))
            .param("p", provider)
            .param("day", day)
            .param("owner", owner)
            .update();
    if (n == 0) {
      throw new ReconciliationException(
          "reconciling " + provider + " for " + day + " was taken over by another run");
    }
  }

  /** Lets another run take the day at once after this one failed. */
  private void release(String provider, LocalDate day, UUID owner) {
    try {
      jdbc.sql(
              """
              UPDATE reconciliation_runs SET lease_until = started_at
              WHERE provider = :p AND settlement_date = :day AND owner = :owner
                AND finished_at IS NULL
              """)
          .param("p", provider)
          .param("day", day)
          .param("owner", owner)
          .update();
    } catch (RuntimeException e) {
      log.debug("could not release reconciliation of {} for {}", provider, day, e);
    }
  }

  /** Reads the day's report, with its margins, into settlement_lines. Returns the lines read. */
  private int fetch(SettlementReports reports, String provider, LocalDate day, UUID owner) {
    Instant start = day.atStartOfDay(ZoneOffset.UTC).toInstant();
    Instant from = start.minus(props.margin());
    Instant to = start.plus(java.time.Duration.ofDays(1)).plus(props.margin());
    String cursor = null;
    int read = 0;
    Counter lines = meters.counter("payflow.reconciliation.lines", "provider", provider);
    do {
      CallResult<SettlementPage> answer = reports.settlements(from, to, cursor, props.pageSize());
      if (!(answer instanceof CallResult.Success<SettlementPage> ok)) {
        throw new ReconciliationException(
            "reading " + provider + "'s settlement report for " + day + " failed: " + answer);
      }
      SettlementPage page = ok.value();
      if (page.nextCursor() != null && page.nextCursor().equals(cursor)) {
        throw new ReconciliationException(provider + "'s settlement report repeated its cursor");
      }
      Instant fetched = clock.instant();
      tx.executeWithoutResult(
          status -> {
            renew(provider, day, owner);
            for (SettlementLine line : page.lines()) {
              store(provider, line, fetched);
            }
          });
      read += page.lines().size();
      lines.increment(page.lines().size());
      cursor = page.nextCursor();
    } while (cursor != null);
    return read;
  }

  private void store(String provider, SettlementLine line, Instant fetched) {
    String movement = movement(line);
    TenderRef tender = tender(line.paymentReference());
    UUID refundId = "refund".equals(movement) ? uuid(line.refundReference()) : null;
    jdbc.sql(
            """
            INSERT INTO settlement_lines (id, provider, line_id, movement, provider_payment_id,
                provider_refund_id, payment_reference, refund_reference, order_id, position,
                refund_id, amount_minor, currency, settled_at, fetched_at)
            VALUES (:id, :p, :line, :movement, :payment, :refund, :ref, :refundRef, :order,
                :position, :refundId, :amount, :currency, :settled, :fetched)
            ON CONFLICT (provider, line_id, payment_reference) DO NOTHING
            """)
        .param("id", UUID.randomUUID())
        .param("p", provider)
        .param("line", line.lineId())
        .param("movement", movement)
        .param("payment", line.paymentId())
        .param("refund", line.refundId())
        .param("ref", line.paymentReference())
        .param("refundRef", line.refundReference())
        .param("order", tender == null ? null : tender.orderId())
        .param("position", tender == null ? null : tender.position())
        .param("refundId", refundId)
        .param("amount", line.amount())
        .param("currency", line.currency())
        .param("settled", ts(line.settledAt()))
        .param("fetched", ts(fetched))
        .update();
  }

  /** {@code capture}, {@code refund} (a merchant refund's share) or {@code reversal}. */
  static String movement(SettlementLine line) {
    if (line.kind() == SettlementLine.Kind.CAPTURE) {
      return "capture";
    }
    String ref = line.refundReference();
    return ref != null && ref.startsWith(REVERSAL_PREFIX) ? "reversal" : "refund";
  }

  /**
   * The tender a payment reference names: {@code <order id>} for the first tender, {@code <order
   * id>-<position>} for the others ({@code Payment.providerReference}); null for anything else.
   */
  static TenderRef tender(String reference) {
    if (reference == null || reference.length() < 36) {
      return null;
    }
    UUID order = uuid(reference.substring(0, 36));
    if (order == null) {
      return null;
    }
    if (reference.length() == 36) {
      return new TenderRef(order, 1);
    }
    String rest = reference.substring(36);
    if (!rest.matches("-([2-9]|1[0-6])")) {
      return null;
    }
    return new TenderRef(order, Integer.parseInt(rest.substring(1)));
  }

  /** A canonical lower-case UUID, or null. */
  static UUID uuid(String text) {
    return text != null && UUID_TEXT.matcher(text).matches() ? UUID.fromString(text) : null;
  }

  /** Live and archived tenders, read as one table; inlined, so each use's conditions reach both. */
  private static final String TENDERS =
      """
      all_tenders AS NOT MATERIALIZED (
          SELECT id, order_id, position, provider, provider_payment_id, captured_minor,
                 refunded_minor, currency, captured_at FROM payments
          UNION ALL
          SELECT id, order_id, position, provider, provider_payment_id, captured_minor,
                 refunded_minor, currency, captured_at FROM payments_archive),
      all_shares AS NOT MATERIALIZED (
          SELECT refund_id, payment_id, state, provider_refund_id, amount_minor, updated_at
          FROM refund_allocations
          UNION ALL
          SELECT refund_id, payment_id, state, provider_refund_id, amount_minor, updated_at
          FROM refund_allocations_archive),
      reversals AS NOT MATERIALIZED (
          SELECT t.id, t.order_id, t.position, t.provider, t.provider_payment_id, t.currency,
                 t.captured_at,
                 t.refunded_minor - coalesce((SELECT sum(a.amount_minor) FROM all_shares a
                     WHERE a.payment_id = t.id AND a.state = 'SUCCEEDED'), 0) AS expected
          FROM all_tenders t)
      """;

  /** A tender's payment reference, from its order id and position. */
  private static final String REFERENCE =
      "CASE WHEN position = 1 THEN order_id::text ELSE order_id::text || '-' || position END";

  private static final String INSERT_FINDINGS =
      """
      INSERT INTO reconciliation_findings (id, provider, settlement_date, kind, movement, subject,
          provider_id, payment_reference, order_id, payment_id, refund_id, expected_minor,
          settled_minor, currency, settled_currency, detected_at)
      """;

  /**
   * The rows {@code c} (one per movement: {@code n} lines adding up to {@code total}, in {@code
   * cur}, or {@code other_cur} where one differs from the movement's) become findings.
   */
  private static String findingsFrom(String movement, String subject, String refundId) {
    return INSERT_FINDINGS
        + """
        SELECT gen_random_uuid(), :p, :day, CASE WHEN n = 0 THEN 'missing' ELSE 'mismatched' END,
               '%s', %s, coalesce(provider_id, line_provider_id), %s, order_id, payment_id, %s,
               expected, CASE WHEN n > 0 THEN total END, currency,
               CASE WHEN n > 0 THEN coalesce(other_cur, cur) END, :now
        FROM c WHERE n = 0 OR total <> expected OR other_cur IS NOT NULL
        ON CONFLICT (provider, movement, kind, subject) DO NOTHING
        RETURNING kind
        """
            .formatted(movement, subject, REFERENCE, refundId);
  }

  private static final String LINE_TOTALS =
      """
      count(*) AS n, sum(l.amount_minor) AS total, min(l.currency) AS cur,
      min(l.currency) FILTER (WHERE l.currency <> m.currency) AS other_cur,
      min(coalesce(l.provider_refund_id, l.provider_payment_id)) AS line_provider_id
      """;

  private static final String CAPTURES =
      "WITH "
          + TENDERS
          + """
          , m AS (
              SELECT t.id AS payment_id, t.order_id, t.position, t.provider_payment_id AS provider_id,
                     t.captured_minor AS expected, t.currency
              FROM all_tenders t
              WHERE t.provider = :p AND t.captured_at >= :start AND t.captured_at < :end
              UNION
              SELECT t.id, t.order_id, t.position, t.provider_payment_id, t.captured_minor,
                     t.currency
              FROM settlement_lines l
              JOIN all_tenders t ON t.order_id = l.order_id AND t.position = l.position
              WHERE l.provider = :p AND l.movement = 'capture'
                AND l.settled_at >= :start AND l.settled_at < :end
                AND t.provider = :p AND t.captured_minor > 0
                AND (t.provider_payment_id IS NULL OR t.provider_payment_id = l.provider_payment_id)),
          c AS (
              SELECT m.*, s.* FROM m CROSS JOIN LATERAL (
                  SELECT
          """
          + LINE_TOTALS
          + """
                  FROM settlement_lines l
                  WHERE l.provider = :p AND l.movement = 'capture'
                    AND l.order_id = m.order_id AND l.position = m.position
                    AND (m.provider_id IS NULL OR l.provider_payment_id = m.provider_id)) s)
          """
          + findingsFrom("capture", "payment_id::text", "NULL::uuid");

  private static final String REFUNDS =
      "WITH "
          + TENDERS
          + """
          , m AS (
              SELECT a.refund_id, a.payment_id, a.provider_refund_id AS provider_id,
                     a.amount_minor AS expected, t.currency, t.order_id, t.position
              FROM all_shares a JOIN all_tenders t ON t.id = a.payment_id
              WHERE a.state = 'SUCCEEDED' AND a.updated_at >= :start AND a.updated_at < :end
                AND t.provider = :p
              UNION
              SELECT a.refund_id, a.payment_id, a.provider_refund_id, a.amount_minor, t.currency,
                     t.order_id, t.position
              FROM settlement_lines l
              JOIN all_shares a ON a.refund_id = l.refund_id
                               AND a.provider_refund_id = l.provider_refund_id
              JOIN all_tenders t ON t.id = a.payment_id
              WHERE l.provider = :p AND l.movement = 'refund'
                AND l.settled_at >= :start AND l.settled_at < :end
                AND a.state = 'SUCCEEDED' AND t.provider = :p),
          c AS (
              SELECT m.*, s.* FROM m CROSS JOIN LATERAL (
                  SELECT
          """
          + LINE_TOTALS
          + """
                  FROM settlement_lines l
                  WHERE l.provider = :p AND l.movement = 'refund'
                    AND l.refund_id = m.refund_id AND l.provider_refund_id = m.provider_id) s)
          """
          + findingsFrom("refund", "refund_id::text || ':' || payment_id::text", "refund_id");

  private static final String REVERSALS =
      "WITH "
          + TENDERS
          + """
          , m AS (
              SELECT r.id AS payment_id, r.order_id, r.position, r.provider_payment_id AS tender_pid,
                     NULL::text AS provider_id, r.expected, r.currency
              FROM reversals r
              WHERE r.provider = :p AND r.captured_at >= :start AND r.captured_at < :end
                AND r.expected > 0
              UNION
              SELECT r.id, r.order_id, r.position, r.provider_payment_id, NULL::text, r.expected,
                     r.currency
              FROM settlement_lines l
              JOIN reversals r ON r.order_id = l.order_id AND r.position = l.position
              WHERE l.provider = :p AND l.movement = 'reversal'
                AND l.settled_at >= :start AND l.settled_at < :end
                AND r.provider = :p AND r.expected > 0
                AND (r.provider_payment_id IS NULL
                     OR l.provider_payment_id = r.provider_payment_id)),
          c AS (
              SELECT m.*, s.* FROM m CROSS JOIN LATERAL (
                  SELECT
          """
          + LINE_TOTALS
          + """
                  FROM settlement_lines l
                  WHERE l.provider = :p AND l.movement = 'reversal'
                    AND l.order_id = m.order_id AND l.position = m.position
                    AND (m.tender_pid IS NULL OR l.provider_payment_id = m.tender_pid)) s)
          """
          + findingsFrom("reversal", "payment_id::text", "NULL::uuid");

  /** Lines of the day that no movement of payflow's explains. */
  private static final String EXTRAS =
      "WITH "
          + TENDERS
          + INSERT_FINDINGS
          + """
          SELECT gen_random_uuid(), :p, :day, 'extra', movement,
                 provider_id || '|' || coalesce(refund_reference, payment_reference),
                 provider_id, payment_reference, order_id, NULL, refund_id, NULL, total, cur, cur,
                 :now
          FROM (
              SELECT l.movement, coalesce(l.provider_refund_id, l.provider_payment_id) AS provider_id,
                     l.payment_reference, l.refund_reference, l.order_id, l.refund_id,
                     sum(l.amount_minor) AS total, min(l.currency) AS cur
              FROM settlement_lines l
              WHERE l.provider = :p AND l.settled_at >= :start AND l.settled_at < :end
                AND NOT CASE l.movement
                  WHEN 'capture' THEN EXISTS (
                      SELECT 1 FROM all_tenders t
                      WHERE t.order_id = l.order_id AND t.position = l.position
                        AND t.provider = :p AND t.captured_minor > 0
                        AND (t.provider_payment_id IS NULL
                             OR t.provider_payment_id = l.provider_payment_id))
                  WHEN 'refund' THEN EXISTS (
                      SELECT 1 FROM all_shares a JOIN all_tenders t ON t.id = a.payment_id
                      WHERE a.refund_id = l.refund_id
                        AND a.provider_refund_id = l.provider_refund_id
                        AND a.state = 'SUCCEEDED' AND t.provider = :p)
                  ELSE EXISTS (
                      SELECT 1 FROM reversals r
                      WHERE r.order_id = l.order_id AND r.position = l.position
                        AND r.provider = :p AND r.expected > 0
                        AND (r.provider_payment_id IS NULL
                             OR r.provider_payment_id = l.provider_payment_id))
                  END
              GROUP BY 1, 2, 3, 4, 5, 6) x
          ON CONFLICT (provider, movement, kind, subject) DO NOTHING
          RETURNING kind
          """;

  /** How many movements of payflow's fell on the day. */
  private static final String MOVEMENTS =
      "WITH "
          + TENDERS
          + """
          SELECT (SELECT count(*) FROM all_tenders t
                  WHERE t.provider = :p AND t.captured_at >= :start AND t.captured_at < :end)
               + (SELECT count(*) FROM all_shares a JOIN all_tenders t ON t.id = a.payment_id
                  WHERE a.state = 'SUCCEEDED' AND a.updated_at >= :start AND a.updated_at < :end
                    AND t.provider = :p)
               + (SELECT count(*) FROM reversals r
                  WHERE r.provider = :p AND r.captured_at >= :start AND r.captured_at < :end
                    AND r.expected > 0)
          """;

  private Result compare(String provider, LocalDate day, UUID owner, int linesFetched) {
    Instant start = day.atStartOfDay(ZoneOffset.UTC).toInstant();
    Instant end = start.plus(java.time.Duration.ofDays(1));
    Result r =
        tx.execute(
            status -> {
              renew(provider, day, owner);
              Instant now = clock.instant();
              Map<Kind, Integer> found = new EnumMap<>(Kind.class);
              for (Kind k : Kind.values()) {
                found.put(k, 0);
              }
              for (String sql : List.of(CAPTURES, REFUNDS, REVERSALS, EXTRAS)) {
                for (String kind :
                    jdbc.sql(sql)
                        .param("p", provider)
                        .param("day", day)
                        .param("start", ts(start))
                        .param("end", ts(end))
                        .param("now", ts(now))
                        .query(String.class)
                        .list()) {
                  found.merge(
                      Kind.valueOf(kind.toUpperCase(java.util.Locale.ROOT)), 1, Integer::sum);
                }
              }
              long movements =
                  jdbc.sql(MOVEMENTS)
                      .param("p", provider)
                      .param("start", ts(start))
                      .param("end", ts(end))
                      .query(Long.class)
                      .single();
              Result res =
                  new Result(
                      provider, day, linesFetched, Math.toIntExact(movements), Map.copyOf(found));
              int n =
                  jdbc.sql(
                          """
                          UPDATE reconciliation_runs
                          SET finished_at = :now, lease_until = :now, lines_fetched = :lines,
                              movements = :movements, findings = :findings
                          WHERE provider = :p AND settlement_date = :day AND owner = :owner
                          """)
                      .param("now", ts(now))
                      .param("lines", res.linesFetched())
                      .param("movements", res.movements())
                      .param("findings", res.findings())
                      .param("p", provider)
                      .param("day", day)
                      .param("owner", owner)
                      .update();
              if (n != 1) {
                throw new ReconciliationException(
                    "reconciling " + provider + " for " + day + " was taken over by another run");
              }
              return res;
            });
    if (r == null) {
      throw new IllegalStateException("reconciliation transaction returned nothing");
    }
    r.found()
        .forEach(
            (kind, n) ->
                meters
                    .counter(
                        "payflow.reconciliation.findings",
                        "provider",
                        provider,
                        "kind",
                        kind.code())
                    .increment(n));
    return r;
  }

  private static OffsetDateTime ts(Instant i) {
    return i == null ? null : OffsetDateTime.ofInstant(i, ZoneOffset.UTC);
  }
}
