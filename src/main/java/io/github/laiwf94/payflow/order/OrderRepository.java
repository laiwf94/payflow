package io.github.laiwf94.payflow.order;

import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.saga.SagaStep;
import io.github.laiwf94.payflow.security.FieldCipher;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * Orders in Postgres. Every saga write is a compare-and-set on {@code (id, lease_token, state)}, so
 * a worker whose lease was taken over can't overwrite the new owner's progress.
 *
 * <p>Times are passed in from the caller's clock rather than taken from {@code now()} in SQL, which
 * keeps scheduling testable with a controlled clock.
 *
 * <p>Every statement that changes an order's money, payment id, hold times, state or failure also
 * runs {@code set_config('payflow.payment_writer', 'tenders', true)}, as a condition that is always
 * true. It tells the database that this transaction writes the order's tenders itself, so the
 * mirror trigger kept for older binaries must not (see {@code V32__payments_owned.sql}); set inside
 * the statement it costs no round trip, and it holds until the transaction ends. Callers write the
 * tenders with {@code PaymentRepository} in the same transaction.
 *
 * <p>The shipping address is encrypted at rest: a new order stores it whole in {@code
 * shipping_address_sealed}, a {@link FieldCipher} field bound to the order's merchant and id, and
 * keeps only the country in {@code shipping_address}. Every read of an order goes through {@link
 * #map}, which opens it. An order stored before encryption, or while {@code
 * payflow.fields.seal-addresses} is false, has its whole address in {@code shipping_address} until
 * the re-encryption job seals it; reads take it from there.
 */
@Repository
public class OrderRepository {

  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(OrderRepository.class);

  private static final TypeReference<List<LineItem>> ITEMS = new TypeReference<>() {};
  private static final TypeReference<ShippingAddress> ADDRESS = new TypeReference<>() {};

  /** The states {@link OrderState#isTerminal()} names, as stored. */
  private static final List<String> FINISHED =
      java.util.Arrays.stream(OrderState.values())
          .filter(OrderState::isTerminal)
          .map(Enum::name)
          .sorted()
          .toList();

  private final JdbcClient jdbc;
  private final ObjectMapper json;
  private final FieldCipher cipher;
  private final boolean sealAddresses;

  /**
   * @param sealAddresses encrypt the address of each new order. Leave it on, except while instances
   *     of a version that can't read encrypted addresses still run beside this one: during a
   *     rolling upgrade from such a version, deploy with it off, then turn it on once every
   *     instance runs this one. Ignored, with a warning, when {@code PAYFLOW_SECRET_KEYS} is unset:
   *     an address sealed with a per-process key couldn't be read after a restart.
   */
  public OrderRepository(
      JdbcClient jdbc,
      ObjectMapper json,
      FieldCipher cipher,
      @Value("${payflow.fields.seal-addresses:true}") boolean sealAddresses) {
    this.jdbc = jdbc;
    this.json = json;
    this.cipher = cipher;
    this.sealAddresses = sealAddresses && cipher.durable();
    if (sealAddresses && !cipher.durable()) {
      log.warn(
          "PAYFLOW_SECRET_KEYS is not set: shipping addresses are stored in the clear, since an"
              + " address sealed with a per-process key couldn't be read after a restart");
    }
  }

  /**
   * Whether new orders get their address sealed: {@code payflow.fields.seal-addresses}, and keys
   * that outlive the process.
   */
  public boolean sealsAddresses() {
    return sealAddresses;
  }

  /** What an order's sealed address is bound to: the field, the merchant and the order. */
  public static String addressContext(String merchantId, UUID id) {
    return "orders.shipping_address\n" + merchantId + "\n" + id;
  }

  /** The address as stored in the clear beside its sealed copy: only its country. */
  private String countryOnly(ShippingAddress a) {
    return write(Map.of("country", a.country()));
  }

  /**
   * Stores a new order. Returns false, writing nothing, when the merchant already has an order with
   * the same {@code merchant_reference}. The database gives it one tender, {@code pending}, for its
   * whole amount with its payment method (see {@code V30__payments.sql}); {@link
   * OrderTransitions#create(Order, List)} splits that into several when asked to.
   *
   * <p>{@code ON CONFLICT DO NOTHING} rather than catching the unique violation: an error would
   * abort the surrounding transaction, and the idempotency filter must still commit the 409 in that
   * same transaction so a retry with the same key replays it. A concurrent insert of the same
   * reference waits for the first transaction and then conflicts, or inserts if that one rolled
   * back.
   *
   * <p>An archived order keeps its reference too, and the unique index can't see across tables. So
   * an order with a reference first takes the reference's advisory lock (see {@link
   * #referenceLockKey}), which the archiver also takes, without waiting, for each order with a
   * reference that it moves; then the insert, a statement whose snapshot starts after the lock is
   * held, checks the archive. A move in progress makes the insert wait for it and then see the
   * moved order; a move back (a refund of an archived order) needs no lock, because its order is in
   * one table or the other in every snapshot.
   */
  public boolean insert(Order o) {
    if (o.merchantReference() != null) {
      jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")
          .param("key", referenceLockKey(o.merchantId(), o.merchantReference()))
          .query((rs, n) -> 1)
          .single();
    }
    return jdbc.sql(
                """
                INSERT INTO orders (id, merchant_id, merchant_reference, state, amount_minor,
                    currency, items, shipping_address, shipping_address_sealed, payment_method,
                    capture_mode, step_started_at, next_attempt_at, correlation_id, traceparent,
                    step_version, created_at, updated_at)
                SELECT :id, :merchant, :reference, :state, :amount, :currency,
                    CAST(:items AS jsonb), CAST(:address AS jsonb), :sealed, :method,
                    :captureMode, :stepStartedAt, :nextAttemptAt, :correlationId, :traceparent,
                    :stepVersion, :createdAt, :updatedAt
                WHERE CAST(:reference AS text) IS NULL OR NOT EXISTS (
                    SELECT 1 FROM orders_archive
                    WHERE merchant_id = :merchant AND merchant_reference = :reference)
                ON CONFLICT (merchant_id, merchant_reference) DO NOTHING
                """)
            .param("id", o.id())
            .param("merchant", o.merchantId())
            .param("reference", o.merchantReference())
            .param("state", o.state().name())
            .param("amount", o.amount().minorUnits())
            .param("currency", o.amount().currencyCode())
            .param("items", write(o.items()))
            .param(
                "address",
                sealAddresses ? countryOnly(o.shippingAddress()) : write(o.shippingAddress()))
            .param(
                "sealed",
                sealAddresses
                    ? cipher.encrypt(
                        write(o.shippingAddress()), addressContext(o.merchantId(), o.id()))
                    : null)
            .param("method", o.paymentMethod())
            .param("captureMode", o.captureMode().code())
            .param("stepStartedAt", ts(o.stepStartedAt()))
            .param("nextAttemptAt", ts(o.nextAttemptAt()))
            .param("correlationId", o.correlationId())
            .param("traceparent", o.traceparent())
            .param("stepVersion", SagaStep.VERSION)
            .param("createdAt", ts(o.createdAt()))
            .param("updatedAt", ts(o.updatedAt()))
            .update()
        == 1;
  }

  /**
   * The order, live or archived. Like every lookup here it reads both tables in one statement, so
   * one snapshot finds an order that the archiver is moving exactly once.
   */
  public Optional<Order> findById(UUID id) {
    return jdbc.sql(
            """
            SELECT * FROM orders WHERE id = :id
            UNION ALL SELECT * FROM orders_archive WHERE id = :id
            """)
        .param("id", id)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /** Looks an order up for a merchant. Another merchant's order is indistinguishable from none. */
  public Optional<Order> findForMerchant(String merchantId, UUID id) {
    return jdbc.sql(
            """
            SELECT * FROM orders WHERE id = :id AND merchant_id = :merchant
            UNION ALL SELECT * FROM orders_archive WHERE id = :id AND merchant_id = :merchant
            """)
        .param("id", id)
        .param("merchant", merchantId)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /** The merchant's order with this {@code merchant_reference}, if there is one. */
  public Optional<Order> findByReference(String merchantId, String reference) {
    return jdbc.sql(
            """
            SELECT * FROM orders WHERE merchant_id = :merchant AND merchant_reference = :reference
            UNION ALL SELECT * FROM orders_archive
            WHERE merchant_id = :merchant AND merchant_reference = :reference
            """)
        .param("merchant", merchantId)
        .param("reference", reference)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * The text whose 64-bit hash is the advisory lock on a merchant's reference while an order takes
   * it or the archiver moves the order holding it. A collision between two references only makes
   * one wait for the other.
   */
  static String referenceLockKey(String merchantId, String reference) {
    return "order-reference:" + merchantId + ":" + reference;
  }

  /**
   * Moves the merchant's archived order back into the live tables with its tenders, refunds and
   * refund shares, for a write that needs it there (see {@link #lockForRefund} and {@link
   * #redact}); with {@code unlessRedacted}, only an order not yet redacted. False when there is no
   * such archived order, which includes one another transaction has just moved back: the archive
   * row is locked first, so two moves of one order queue, and the second finds it gone and the
   * order live. Rows come back exactly as they were, and the database's insert triggers leave them
   * so for this order only (see {@code V46__archive.sql}). The archiver may move the order out
   * again once it has been finished and unchanged for long enough.
   */
  public boolean restore(String merchantId, UUID id, boolean unlessRedacted) {
    boolean found =
        jdbc.sql(
                """
                SELECT set_config('payflow.archive', 'restore:' || id, true)
                FROM orders_archive
                WHERE id = :id AND merchant_id = :merchant
                  AND (NOT :unlessRedacted OR redacted_at IS NULL)
                FOR UPDATE
                """)
            .param("id", id)
            .param("merchant", merchantId)
            .param("unlessRedacted", unlessRedacted)
            .query(String.class)
            .optional()
            .isPresent();
    if (!found) {
      return false;
    }
    jdbc.sql(
            """
            WITH o AS (INSERT INTO orders SELECT * FROM orders_archive WHERE id = :id),
                 p AS (INSERT INTO payments SELECT * FROM payments_archive WHERE order_id = :id),
                 r AS (INSERT INTO refunds SELECT * FROM refunds_archive WHERE order_id = :id)
            INSERT INTO refund_allocations
            SELECT a.* FROM refund_allocations_archive a
            JOIN refunds_archive r ON r.id = a.refund_id
            WHERE r.order_id = :id
            """)
        .param("id", id)
        .update();
    jdbc.sql(
            """
            WITH a AS (DELETE FROM refund_allocations_archive a USING refunds_archive r
                       WHERE r.id = a.refund_id AND r.order_id = :id),
                 r AS (DELETE FROM refunds_archive WHERE order_id = :id),
                 p AS (DELETE FROM payments_archive WHERE order_id = :id)
            DELETE FROM orders_archive WHERE id = :id
            """)
        .param("id", id)
        .update();
    return true;
  }

  /**
   * One page of the merchant's orders that match {@code filter}, newest first by {@code
   * (created_at, id)}, starting strictly after {@code after} (or at the newest when it is null).
   *
   * <p>Keyset rather than OFFSET: the row comparison {@code (created_at, id) < (:c, :i)} is an
   * index condition on {@code (merchant_id, created_at, id)}, so a deep page costs the same as the
   * first, and an order inserted or changed while a client pages can't shift the ones after it.
   * Every order that matched when paging began and still matches is returned exactly once.
   *
   * <p>Archived orders are listed with live ones: the same conditions run on both tables, each an
   * index range scan on its own {@code (merchant_id, created_at, id)} that stops after {@code
   * limit} rows, and the page is the first {@code limit} of the two (see {@link #listQuery}). An
   * order is in one table or the other in each statement's snapshot, and its key never changes, so
   * moving it between pages can't make it repeat or go missing.
   */
  public List<Order> list(String merchantId, OrderFilter filter, OrderPosition after, int limit) {
    if (limit < 1) {
      throw new IllegalArgumentException("limit must be positive: " + limit);
    }
    StringBuilder sql = new StringBuilder(" WHERE merchant_id = :merchant");
    Map<String, Object> params = new HashMap<>();
    params.put("merchant", merchantId);
    if (!filter.states().isEmpty()) {
      sql.append(" AND state IN (:states)");
      params.put("states", filter.states().stream().map(Enum::name).sorted().toList());
    }
    if (filter.createdFrom() != null) {
      sql.append(" AND created_at >= :createdFrom");
      params.put("createdFrom", ts(filter.createdFrom()));
    }
    if (filter.createdBefore() != null) {
      sql.append(" AND created_at < :createdBefore");
      params.put("createdBefore", ts(filter.createdBefore()));
    }
    if (filter.currency() != null) {
      sql.append(" AND currency = :currency");
      params.put("currency", filter.currency());
    }
    if (filter.merchantReference() != null) {
      sql.append(" AND merchant_reference = :reference");
      params.put("reference", filter.merchantReference());
    }
    if (after != null) {
      sql.append(" AND (created_at, id) < (:afterCreated, :afterId)");
      params.put("afterCreated", ts(after.createdAt()));
      params.put("afterId", after.id());
    }
    params.put("limit", limit);
    return jdbc.sql(listQuery(sql.toString())).params(params).query((rs, n) -> map(rs)).list();
  }

  /**
   * The listing's statement for the conditions in {@code where}, on both tables. Each table gives
   * its own first {@code limit} rows from a backward scan of its index, so neither is read past the
   * page whatever plan the planner picks, and at most twice the page is merged.
   */
  static String listQuery(String where) {
    String order = " ORDER BY created_at DESC, id DESC LIMIT :limit";
    return "(SELECT * FROM orders"
        + where
        + order
        + ") UNION ALL (SELECT * FROM orders_archive"
        + where
        + order
        + ")"
        + order;
  }

  /**
   * The claim, shared between merchants; see {@link #claimDue(Instant, Duration, int, int, Map)}.
   */
  static final String CLAIM_DUE =
      """
      WITH RECURSIVE merchants AS (
          (SELECT merchant_id FROM orders
           WHERE next_attempt_at IS NOT NULL
           ORDER BY merchant_id LIMIT 1)
          UNION ALL
          SELECT (SELECT o.merchant_id FROM orders o
                  WHERE o.next_attempt_at IS NOT NULL AND o.merchant_id > m.merchant_id
                  ORDER BY o.merchant_id LIMIT 1)
          FROM merchants m
          WHERE m.merchant_id IS NOT NULL
      ),
      candidates AS (
          SELECT c.id, c.next_attempt_at,
                 COALESCE(r.n, 0) + row_number() OVER (
                     PARTITION BY m.merchant_id ORDER BY c.next_attempt_at, c.id) AS slot
          FROM merchants m
          LEFT JOIN unnest(CAST(:merchants AS text[]), CAST(:counts AS int[]))
              AS r(merchant_id, n) ON r.merchant_id = m.merchant_id
          CROSS JOIN LATERAL (
              SELECT o.id, o.next_attempt_at
              FROM orders o
              WHERE o.merchant_id = m.merchant_id
                AND o.next_attempt_at IS NOT NULL
                AND o.next_attempt_at <= :now
                AND (o.lease_until IS NULL OR o.lease_until < :now)
                AND o.step_version <= :stepVersion
              ORDER BY o.next_attempt_at
              LIMIT GREATEST(LEAST(:cap - COALESCE(r.n, 0), :offer), 0)
          ) c
          WHERE m.merchant_id IS NOT NULL
      ),
      picked AS (
          SELECT ARRAY(SELECT id FROM candidates
                       ORDER BY slot, next_attempt_at, id LIMIT :offer) AS ids
      ),
      due AS (
          SELECT o.id, o.lease_token AS expired_token
          FROM orders o
          WHERE o.id = ANY ((SELECT ids FROM picked)::uuid[])
            AND o.next_attempt_at <= :now
            AND (o.lease_until IS NULL OR o.lease_until < :now)
            AND o.step_version <= :stepVersion
          ORDER BY array_position((SELECT ids FROM picked)::uuid[], o.id)
          LIMIT :limit
          FOR UPDATE SKIP LOCKED
      )
      UPDATE orders o
      SET lease_token = gen_random_uuid(), lease_until = :leaseUntil
      FROM due
      WHERE o.id = due.id
      RETURNING o.*, due.expired_token IS NOT NULL AS recovered
      """;

  /**
   * Leases up to {@code limit} due orders with no share per merchant: {@link #claimDue(Instant,
   * Duration, int, int, Map)} with no cap and nothing running.
   */
  public List<Claim> claimDue(Instant now, Duration lease, int limit) {
    return claimDue(now, lease, limit, Integer.MAX_VALUE, Map.of());
  }

  /**
   * Leases up to {@code limit} due orders of {@link SagaStep#VERSION} or older, sharing them
   * between merchants. An order a newer release has driven is never offered: that release's workers
   * finish it (see {@code V59__orders_step_version.sql}). {@code running} is how many orders of
   * each merchant the caller already has in flight; no merchant is given more than {@code
   * merchantCap} less that, and the batch goes first to the merchants with the fewest in flight, so
   * a merchant with a backlog of thousands takes turns with one that has a single order waiting.
   * Within a merchant, the oldest due order goes first.
   *
   * <p>The query walks the distinct merchants with live orders one index probe at a time (a loose
   * index scan over {@code orders_merchant_due}), then reads each merchant's oldest due orders from
   * the same index. The best twice-the-batch of those, in turn order, are then locked by primary
   * key: the planner can't know how many candidates the per-merchant limits allow, and joining them
   * back to {@code orders} would let it hash every due order instead. So the cost grows with the
   * number of merchants that have live orders, not with the size of anyone's backlog. Offering
   * twice the batch lets two instances polling at once both fill their batch: {@code SKIP LOCKED}
   * passes over the rows the other one is taking. The lease (not the row lock) is what protects an
   * order while its step runs, because no transaction stays open across an external call.
   */
  public List<Claim> claimDue(
      Instant now, Duration lease, int limit, int merchantCap, Map<String, Integer> running) {
    if (limit < 1 || merchantCap < 1) {
      throw new IllegalArgumentException("limit and merchant cap must be at least 1");
    }
    String[] merchants = running.keySet().toArray(String[]::new);
    Integer[] counts = new Integer[merchants.length];
    for (int i = 0; i < merchants.length; i++) {
      counts[i] = Math.max(0, running.get(merchants[i]));
    }
    return jdbc.sql(CLAIM_DUE)
        .param("now", ts(now))
        .param("leaseUntil", ts(now.plus(lease)))
        .param("limit", limit)
        .param("cap", merchantCap)
        .param("offer", Math.multiplyExact(limit, 2))
        .param("merchants", merchants)
        .param("counts", counts)
        .param("stepVersion", SagaStep.VERSION)
        .query(
            (rs, n) ->
                new Claim(
                    map(rs), rs.getObject("lease_token", UUID.class), rs.getBoolean("recovered")))
        .list();
  }

  /**
   * Applies {@code change} if this worker still holds the lease and the order is still in {@code
   * expected}. Returns the updated order, or empty when the write was fenced out.
   */
  public Optional<Order> update(
      UUID id, UUID leaseToken, OrderState expected, StateChange change, Instant now) {
    return update(id, leaseToken, expected, null, change, now);
  }

  /**
   * {@link #update}, made by a worker that last read the order at {@code seenVersion}. If the row
   * has moved on since, someone changed it without the lease (a merchant's capture or cancel
   * request, an expiry), and that change may need the saga's attention sooner than {@code change}
   * schedules it: the order is made due now rather than at {@code change.nextAttemptAt()}. Without
   * this, a step that decided to wait just before a capture request landed would write its wait
   * over the request's "due now", and the capture would sit until the wait ran out. {@code null}
   * skips the check.
   */
  public Optional<Order> update(
      UUID id,
      UUID leaseToken,
      OrderState expected,
      Long seenVersion,
      StateChange change,
      Instant now) {
    if (change.state().isTerminal() != (change.nextAttemptAt() == null)) {
      throw new IllegalArgumentException(
          "terminal states have no next attempt, other states need one: " + change);
    }
    return jdbc.sql(
            """
            UPDATE orders SET
                state = :state,
                attempt = :attempt,
                step_started_at = COALESCE(CAST(:stepStartedAt AS timestamptz), step_started_at),
                next_attempt_at = CASE
                    WHEN CAST(:nextAttemptAt AS timestamptz) IS NULL THEN NULL
                    WHEN version <> CAST(:seenVersion AS bigint)
                        THEN LEAST(CAST(:nextAttemptAt AS timestamptz), CAST(:now AS timestamptz))
                    ELSE CAST(:nextAttemptAt AS timestamptz) END,
                lease_token = CASE WHEN CAST(:keepUntil AS timestamptz) IS NULL
                                   THEN NULL ELSE lease_token END,
                lease_until = CAST(:keepUntil AS timestamptz),
                reservation_id = COALESCE(CAST(:reservationId AS text), reservation_id),
                payment_id = COALESCE(CAST(:paymentId AS text), payment_id),
                shipment_id = COALESCE(CAST(:shipmentId AS text), shipment_id),
                tracking_number = COALESCE(CAST(:trackingNumber AS text), tracking_number),
                captured_minor = COALESCE(CAST(:captured AS bigint), captured_minor),
                refunded_minor = COALESCE(CAST(:refunded AS bigint), refunded_minor),
                authorization_expires_at = COALESCE(
                    CAST(:authorizationExpiresAt AS timestamptz), authorization_expires_at),
                reauthorized_at = COALESCE(CAST(:reauthorizedAt AS timestamptz), reauthorized_at),
                failure_code = COALESCE(CAST(:failureCode AS text), failure_code),
                failure_message = COALESCE(CAST(:failureMessage AS text), failure_message),
                step_version = GREATEST(step_version, :stepVersion),
                version = version + 1,
                updated_at = :now
            WHERE id = :id AND lease_token = :token AND state = :expected
                AND set_config('payflow.payment_writer', 'tenders', true) = 'tenders'
            RETURNING *
            """)
        .param("state", change.state().name())
        .param("attempt", change.attempt())
        .param("stepStartedAt", ts(change.stepStartedAt()))
        .param("nextAttemptAt", ts(change.nextAttemptAt()))
        .param("keepUntil", ts(change.keepLeaseUntil()))
        .param("reservationId", change.reservationId())
        .param("paymentId", change.paymentId())
        .param("shipmentId", change.shipmentId())
        .param("trackingNumber", change.trackingNumber())
        .param("captured", change.capturedMinor())
        .param("refunded", change.refundedMinor())
        .param("authorizationExpiresAt", ts(change.authorizationExpiresAt()))
        .param("reauthorizedAt", ts(change.reauthorizedAt()))
        .param("seenVersion", seenVersion)
        .param("failureCode", change.failureCode())
        .param("failureMessage", change.failureMessage())
        .param("now", ts(now))
        .param("id", id)
        .param("token", leaseToken)
        .param("expected", expected.name())
        .param("stepVersion", SagaStep.VERSION)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Flags a cancel if the order hasn't been captured yet, and makes it due now so a pending retry
   * doesn't delay the cancellation. The worker honours the flag at its next decision point.
   */
  public Optional<Order> requestCancel(String merchantId, UUID id, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET cancel_requested = true,
                cancel_reason = COALESCE(cancel_reason, 'requested'),
                next_attempt_at = LEAST(next_attempt_at, :now),
                version = version + 1, updated_at = :now
            WHERE id = :id AND merchant_id = :merchant
              AND state IN ('PENDING', 'INVENTORY_RESERVED', 'PAYMENT_AUTHORIZED')
            RETURNING *
            """)
        .param("now", ts(now))
        .param("id", id)
        .param("merchant", merchantId)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Records the merchant's capture request on a manual-capture order that is authorized, not being
   * cancelled, not already asked to capture, and whose authorization is still live at {@code now},
   * and makes it due now. Like a cancel it needs no lease: a worker holding the order is fenced
   * from writing a wait over it (see {@link #update(UUID, UUID, OrderState, Long, StateChange,
   * Instant)}). The step clock restarts, so a capture asked for days after the authorization gets
   * the whole step timeout rather than none. Empty, writing nothing, when any condition fails.
   */
  public Optional<Order> requestCapture(String merchantId, UUID id, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET capture_requested = true,
                step_started_at = :now, next_attempt_at = :now,
                version = version + 1, updated_at = :now
            WHERE id = :id AND merchant_id = :merchant
              AND capture_mode = 'manual' AND state = 'PAYMENT_AUTHORIZED'
              AND NOT cancel_requested AND NOT capture_requested
              AND authorization_expires_at > :now
            RETURNING *
            """)
        .param("now", ts(now))
        .param("id", id)
        .param("merchant", merchantId)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Asks the saga to extend the authorization of a manual-capture order that is still waiting for
   * its capture: authorized, not asked to capture or cancel, and not asked to re-authorize before.
   * The order is made due now with a fresh step clock, as a capture request does, and like one it
   * needs no lease. Empty, writing nothing, when any condition fails.
   */
  public Optional<Order> requestReauthorization(UUID id, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET reauthorization_requested = true,
                attempt = 0, step_started_at = :now, next_attempt_at = :now,
                version = version + 1, updated_at = :now
            WHERE id = :id
              AND capture_mode = 'manual' AND state = 'PAYMENT_AUTHORIZED'
              AND NOT cancel_requested AND NOT capture_requested
              AND NOT reauthorization_requested
            RETURNING *
            """)
        .param("now", ts(now))
        .param("id", id)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Flags a cancel for {@code reason} if nothing asked for one first and the order is still in one
   * of the states the reason {@linkplain CancelReason#appliesTo applies to}, and makes it due now.
   * Like a merchant's cancel it needs no lease: a worker holding the order sees the flag in the row
   * its next write returns and compensates at the next step boundary. Empty, writing nothing, when
   * the order has moved on, is already being cancelled, or doesn't exist.
   */
  public Optional<Order> expire(UUID id, CancelReason reason, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET cancel_requested = true, cancel_reason = :reason,
                next_attempt_at = LEAST(next_attempt_at, :now),
                version = version + 1, updated_at = :now
            WHERE id = :id AND NOT cancel_requested AND state IN (:states)
            RETURNING *
            """)
        .param("reason", reason.code())
        .param("now", ts(now))
        .param("id", id)
        .param("states", reason.appliesTo().stream().map(Enum::name).sorted().toList())
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Locks the merchant's order against other refunds for the rest of the transaction and returns
   * it. The lock is the one the refunds trigger takes ({@code FOR NO KEY UPDATE}), so a refund
   * sized from what this transaction then reads can't race another one. An archived order is moved
   * back first (see {@link #restore}), so its refund runs on live rows like any other.
   */
  public Optional<Order> lockForRefund(String merchantId, UUID id) {
    Optional<Order> live = lockLive(merchantId, id);
    if (live.isPresent()) {
      return live;
    }
    // Moved back here, or by a transaction this one queued behind: live now either way.
    restore(merchantId, id, false);
    return lockLive(merchantId, id);
  }

  private Optional<Order> lockLive(String merchantId, UUID id) {
    return jdbc.sql(
            "SELECT * FROM orders WHERE id = :id AND merchant_id = :merchant FOR NO KEY UPDATE")
        .param("id", id)
        .param("merchant", merchantId)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Adds a succeeded refund of {@code amount} to the order: {@code PARTIALLY_REFUNDED} while some
   * of the capture is left, {@code REFUNDED} when none is. Completed orders are never leased, so
   * this write needs no lease; it is one atomic increment, so refunds settling at the same moment
   * add up instead of overwriting each other. Empty when the order is not refundable.
   */
  public Optional<Order> addRefunded(UUID id, long amount, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET
                refunded_minor = refunded_minor + :amount,
                state = CASE WHEN refunded_minor + :amount = captured_minor
                             THEN 'REFUNDED' ELSE 'PARTIALLY_REFUNDED' END,
                version = version + 1, updated_at = :now
            WHERE id = :id AND state IN ('COMPLETED', 'PARTIALLY_REFUNDED')
                AND set_config('payflow.payment_writer', 'tenders', true) = 'tenders'
            RETURNING *
            """)
        .param("amount", amount)
        .param("now", ts(now))
        .param("id", id)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Gives the order a new version without changing anything else, for an event about it that is not
   * a change of its own: a refund of it being started or settled. The version is the event's
   * sequence number, so each such event gets a place in the order's stream. Completed orders are
   * never leased, so this needs no lease; the row lock it takes is the one the refunds trigger
   * takes anyway. Empty when the order doesn't exist.
   */
  public Optional<Order> touch(UUID id, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET version = version + 1, updated_at = :now
            WHERE id = :id
            RETURNING *
            """)
        .param("now", ts(now))
        .param("id", id)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Redacts the personal data of the merchant's finished order: the shipping address keeps only its
   * country, and {@code redacted_at} records when. The order gets a new version, the sequence
   * number of its {@code order.redacted} event. A finished order is never leased and no step reads
   * its address again, so this needs no lease. Empty, writing nothing, when the order doesn't exist
   * for this merchant, is still in the saga, or was redacted before. An archived order not yet
   * redacted is moved back first (see {@link #restore}), so the redaction is one write to the live
   * row, and the archive never holds the address once this commits.
   */
  public Optional<Order> redact(String merchantId, UUID id, Instant now) {
    Optional<Order> live = redactLive(merchantId, id, now);
    if (live.isPresent()) {
      return live;
    }
    restore(merchantId, id, true);
    return redactLive(merchantId, id, now);
  }

  private Optional<Order> redactLive(String merchantId, UUID id, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET
                shipping_address = jsonb_build_object('country', shipping_address -> 'country'),
                shipping_address_sealed = NULL, redacted_at = :now, version = version + 1, updated_at = :now
            WHERE id = :id AND merchant_id = :merchant AND redacted_at IS NULL
              AND state IN (:states)
            RETURNING *
            """)
        .param("now", ts(now))
        .param("id", id)
        .param("merchant", merchantId)
        .param("states", FINISHED)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * An order's address as the re-encryption job finds it: sealed with a retired key, or (with
   * {@code sealed} null) still whole in the clear.
   */
  public record StoredAddress(UUID id, String merchantId, String clear, String sealed) {

    /** What the sealed value is bound to; see {@link #addressContext}. */
    public String context() {
      return addressContext(merchantId, id);
    }
  }

  /**
   * Addresses not redacted that are sealed with one of {@code :keys}, or with {@code :unsealed} not
   * sealed: conditions on the expression {@code orders_address_key} (V50) indexes.
   */
  private static final String STALE_ADDRESS =
      """
       WHERE redacted_at IS NULL
        AND (split_part(shipping_address_sealed, ':', 3) = ANY (CAST(:keys AS text[]))
             OR (:unsealed AND split_part(shipping_address_sealed, ':', 3) IS NULL))
      """;

  /** How many addresses {@link #lockStaleAddresses} would find, locked or not, with no skips. */
  public long countStaleAddresses(boolean archive, List<String> keyIds, boolean unsealed) {
    return jdbc.sql(
            "SELECT count(*) FROM " + (archive ? "orders_archive" : "orders") + STALE_ADDRESS)
        .param("keys", keyIds.toArray(String[]::new))
        .param("unsealed", unsealed)
        .query(Long.class)
        .single();
  }

  /**
   * Locks up to {@code limit} orders not redacted, in {@code orders} or with {@code archive} in
   * {@code orders_archive}, whose address is sealed with one of {@code keyIds} or, with {@code
   * unsealed}, not sealed at all, skipping orders in {@code skip} and rows another transaction
   * holds. {@code FOR NO KEY UPDATE SKIP LOCKED}: the saga's writes to a leased order, a refund, a
   * redaction or the archiver moving the order keep it, and the job takes it on a later pass. The
   * partial index {@code orders_address_key} (V50) makes this read only the rows it returns.
   */
  public List<StoredAddress> lockStaleAddresses(
      boolean archive,
      List<String> keyIds,
      boolean unsealed,
      java.util.Collection<UUID> skip,
      int limit) {
    return jdbc.sql(
            "SELECT id, merchant_id, shipping_address, shipping_address_sealed FROM "
                + (archive ? "orders_archive" : "orders")
                + STALE_ADDRESS
                + """
                 AND NOT (id = ANY (CAST(:skip AS uuid[])))
                LIMIT :limit
                FOR NO KEY UPDATE SKIP LOCKED
                """)
        .param("keys", keyIds.toArray(String[]::new))
        .param("unsealed", unsealed)
        .param("skip", skip.toArray(UUID[]::new))
        .param("limit", limit)
        .query(
            (rs, n) ->
                new StoredAddress(
                    rs.getObject("id", UUID.class),
                    rs.getString("merchant_id"),
                    rs.getString("shipping_address"),
                    rs.getString("shipping_address_sealed")))
        .list();
  }

  /**
   * Stores freshly sealed addresses for orders {@link #lockStaleAddresses} locked, in one
   * statement: each gets its sealed value, and {@code shipping_address} keeps only the country.
   * Nothing else on the row changes, not even its version or {@code updated_at}, since the order
   * itself hasn't; that is also the one update {@code orders_archive} accepts (V48). Returns how
   * many rows changed.
   */
  public int storeSealedAddresses(boolean archive, Map<UUID, String> sealed) {
    if (sealed.isEmpty()) {
      return 0;
    }
    return jdbc.sql(
            "UPDATE "
                + (archive ? "orders_archive" : "orders")
                + """
                 o SET
                    shipping_address = jsonb_build_object('country', o.shipping_address -> 'country'),
                    shipping_address_sealed = v.sealed
                FROM unnest(CAST(:ids AS uuid[]), CAST(:sealed AS text[])) AS v(id, sealed)
                WHERE o.id = v.id AND o.redacted_at IS NULL
                """)
        .param("ids", sealed.keySet().toArray(UUID[]::new))
        .param("sealed", sealed.values().toArray(String[]::new))
        .update();
  }

  /**
   * Live orders whose current step started before {@code startedBefore} and has been tried at least
   * {@code minAttempts} times, in any of {@code states} (all when empty), longest-running first.
   * Manual-capture orders parked until the merchant captures them are waiting, not stuck, and are
   * left out. Live orders are exactly those with a next attempt, so the scan stays on the {@code
   * orders_merchant_due} partial index however many finished orders there are.
   */
  public List<StuckOrder> findStuck(
      Instant startedBefore, int minAttempts, java.util.Set<OrderState> states, int limit) {
    if (limit < 1 || minAttempts < 0) {
      throw new IllegalArgumentException("limit must be positive and attempts non-negative");
    }
    StringBuilder sql =
        new StringBuilder(
                """
            SELECT * FROM orders
            WHERE next_attempt_at IS NOT NULL
              AND step_started_at < :startedBefore
              AND attempt >= :minAttempts
            """)
            .append(" AND NOT ")
            .append(PARKED);
    Map<String, Object> params = new HashMap<>();
    params.put("startedBefore", ts(startedBefore));
    params.put("minAttempts", minAttempts);
    if (!states.isEmpty()) {
      sql.append(" AND state IN (:states)");
      params.put("states", states.stream().map(Enum::name).sorted().toList());
    }
    sql.append(" ORDER BY step_started_at, id LIMIT :limit");
    params.put("limit", limit);
    return jdbc.sql(sql.toString())
        .params(params)
        .query((rs, n) -> new StuckOrder(map(rs), instant(rs, "lease_until")))
        .list();
  }

  /**
   * A manual-capture order parked until the merchant captures or cancels it: live, but waiting on
   * the merchant rather than on a step, so never counted as stuck.
   */
  private static final String PARKED =
      "(state = 'PAYMENT_AUTHORIZED' AND capture_mode = 'manual' AND attempt = 0"
          + " AND NOT capture_requested AND NOT cancel_requested)";

  /** Per state: how many live orders {@link #findStuck} would list, and the oldest step start. */
  public record StuckCount(OrderState state, long stuck, Instant oldestStepStartedAt) {}

  /**
   * What {@link #findStuck} would find with no attempt or state filter, counted per state in one
   * aggregate over the {@code orders_merchant_due} partial index, with the start of each state's
   * oldest live step. States with no live order are left out.
   */
  public List<StuckCount> countStuck(Instant startedBefore) {
    return jdbc.sql(
            """
            SELECT state, count(*) FILTER (WHERE step_started_at < :startedBefore) AS stuck,
                   min(step_started_at) AS oldest
            FROM orders
            WHERE next_attempt_at IS NOT NULL AND NOT
            """
                + PARKED
                + " GROUP BY state")
        .param("startedBefore", ts(startedBefore))
        .query(
            (rs, n) ->
                new StuckCount(
                    OrderState.valueOf(rs.getString("state")),
                    rs.getLong("stuck"),
                    instant(rs, "oldest")))
        .list();
  }

  /** The order with its lease, for an operator; see {@link StuckOrder}. */
  public Optional<StuckOrder> findWithLease(UUID id) {
    return jdbc.sql("SELECT * FROM orders WHERE id = :id")
        .param("id", id)
        .query((rs, n) -> new StuckOrder(map(rs), instant(rs, "lease_until")))
        .optional();
  }

  /**
   * An operator's "retry now": makes a live order due at {@code now} with a fresh attempt count and
   * step clock, so its step runs on the next poll with its whole budget, and a compensation that
   * backed off to minutes between tries starts again from the shortest wait. Written only when the
   * order is still at {@code expectedVersion} (the operator acted on what they saw) and no worker
   * holds a live lease on it (a step in flight is never second-guessed).
   *
   * <p>A lease that ran out is kept expired but given a new token, as {@link #abandon} does: the
   * worker that let it run out can no longer write, and the next claim is still told it is
   * recovering, because the step that worker was in may have half happened. Empty, writing nothing,
   * when any condition fails.
   */
  public Optional<Order> retryNow(UUID id, long expectedVersion, Instant now) {
    return jdbc.sql(
            """
            UPDATE orders SET
                next_attempt_at = :now, attempt = 0, step_started_at = :now,
                lease_token = CASE WHEN lease_token IS NULL THEN NULL ELSE gen_random_uuid() END,
                version = version + 1, updated_at = :now
            WHERE id = :id AND version = :version AND next_attempt_at IS NOT NULL
              AND (lease_until IS NULL OR lease_until < :now)
            RETURNING *
            """)
        .param("now", ts(now))
        .param("id", id)
        .param("version", expectedVersion)
        .query((rs, n) -> map(rs))
        .optional();
  }

  /**
   * Leases one order to an operator, under the same fence as a worker's claim: only while no worker
   * holds a live lease, and only if the order is still at {@code expectedVersion} and in one of
   * {@code states}. The operator's change then goes through the usual fenced {@link #update} with
   * the token this returns, in the same transaction, and releases it. A worker polling meanwhile
   * skips the locked row. Empty, writing nothing, when any condition fails.
   */
  public Optional<Claim> claimForOperator(
      UUID id,
      long expectedVersion,
      java.util.Set<OrderState> states,
      Instant now,
      Duration lease) {
    return jdbc.sql(
            """
            WITH before AS (SELECT id, lease_token FROM orders WHERE id = :id FOR UPDATE)
            UPDATE orders o SET lease_token = gen_random_uuid(), lease_until = :leaseUntil
            FROM before
            WHERE o.id = before.id AND o.version = :version AND o.state IN (:states)
              AND (o.lease_until IS NULL OR o.lease_until < :now)
            RETURNING o.*, before.lease_token IS NOT NULL AS recovered
            """)
        .param("id", id)
        .param("version", expectedVersion)
        .param("states", states.stream().map(Enum::name).sorted().toList())
        .param("now", ts(now))
        .param("leaseUntil", ts(now.plus(lease)))
        .query(
            (rs, n) ->
                new Claim(
                    map(rs), rs.getObject("lease_token", UUID.class), rs.getBoolean("recovered")))
        .optional();
  }

  /** Gives the lease back without changing anything else. */
  public boolean release(UUID id, UUID leaseToken) {
    return jdbc.sql(
                """
                UPDATE orders SET lease_token = NULL, lease_until = NULL
                WHERE id = :id AND lease_token = :token
                """)
            .param("id", id)
            .param("token", leaseToken)
            .update()
        == 1;
  }

  /**
   * Hands back a lease whose step may still be running, as if this worker had died: the token is
   * replaced, so any late write from the old step is fenced out, and the lease is expired for every
   * clock, so the next poll on any instance claims the order and is told it was {@code recovered}.
   * Returns false when the lease was no longer ours (the step finished or another worker has it).
   */
  public boolean abandon(UUID id, UUID leaseToken) {
    return jdbc.sql(
                """
                UPDATE orders SET lease_token = gen_random_uuid(), lease_until = '-infinity'
                WHERE id = :id AND lease_token = :token
                """)
            .param("id", id)
            .param("token", leaseToken)
            .update()
        == 1;
  }

  private Order map(ResultSet rs) throws SQLException {
    return new Order(
        rs.getObject("id", UUID.class),
        rs.getString("merchant_id"),
        rs.getString("merchant_reference"),
        OrderState.valueOf(rs.getString("state")),
        Money.of(rs.getLong("amount_minor"), rs.getString("currency")),
        read(rs.getString("items"), ITEMS),
        address(rs),
        rs.getString("payment_method"),
        CaptureMode.fromCode(rs.getString("capture_mode")),
        rs.getBoolean("cancel_requested"),
        CancelReason.fromCode(rs.getString("cancel_reason")),
        rs.getBoolean("capture_requested"),
        rs.getString("reservation_id"),
        rs.getString("payment_id"),
        rs.getString("shipment_id"),
        rs.getString("tracking_number"),
        rs.getLong("captured_minor"),
        rs.getLong("refunded_minor"),
        instant(rs, "authorization_expires_at"),
        rs.getBoolean("reauthorization_requested"),
        instant(rs, "reauthorized_at"),
        rs.getString("failure_code"),
        rs.getString("failure_message"),
        rs.getInt("attempt"),
        instant(rs, "step_started_at"),
        instant(rs, "next_attempt_at"),
        rs.getString("correlation_id"),
        rs.getString("traceparent"),
        instant(rs, "redacted_at"),
        rs.getLong("version"),
        instant(rs, "created_at"),
        instant(rs, "updated_at"));
  }

  /** The order's address: opened when it is sealed, as stored otherwise. */
  private ShippingAddress address(ResultSet rs) throws SQLException {
    String sealed = rs.getString("shipping_address_sealed");
    String clear =
        sealed == null
            ? rs.getString("shipping_address")
            : cipher.decrypt(
                sealed,
                addressContext(rs.getString("merchant_id"), rs.getObject("id", UUID.class)));
    return read(clear, ADDRESS);
  }

  static OffsetDateTime ts(Instant i) {
    return i == null ? null : i.atOffset(ZoneOffset.UTC);
  }

  static Instant instant(ResultSet rs, String column) throws SQLException {
    OffsetDateTime t = rs.getObject(column, OffsetDateTime.class);
    return t == null ? null : t.toInstant();
  }

  private String write(Object value) {
    try {
      return json.writeValueAsString(value);
    } catch (JacksonException e) {
      throw new IllegalStateException("can't serialise order field", e);
    }
  }

  private <T> T read(String value, TypeReference<T> type) {
    try {
      return json.readValue(value, type);
    } catch (JacksonException e) {
      throw new IllegalStateException("stored order field is not valid JSON", e);
    }
  }
}
