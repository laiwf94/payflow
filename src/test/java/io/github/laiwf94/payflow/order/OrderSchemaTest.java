package io.github.laiwf94.payflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.support.Db;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Drives orders through raw SQL, bypassing the repository, to show the database itself refuses
 * illegal transitions and broken money invariants.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class OrderSchemaTest {

  @Autowired JdbcClient jdbc;
  @Autowired OrderRepository repo;

  @BeforeEach
  void clean() {
    Db.truncateAll(jdbc);
  }

  @Test
  void databaseAcceptsExactlyTheTransitionsTheCodeAllows() {
    Map<OrderState, List<OrderState>> paths = pathsFromPending();
    int accepted = 0;
    for (OrderState from : OrderState.values()) {
      for (OrderState to : OrderState.values()) {
        if (from == to) {
          continue;
        }
        UUID id = insertPending();
        for (OrderState step : paths.get(from)) {
          move(id, step);
        }
        if (from.canTransitionTo(to)) {
          move(id, to);
          assertThat(state(id)).isEqualTo(to.name());
          accepted++;
        } else {
          assertThatThrownBy(() -> move(id, to))
              .as("%s -> %s", from, to)
              .isInstanceOf(DataIntegrityViolationException.class)
              .hasMessageContaining("orders_legal_transition");
        }
      }
    }
    assertThat(accepted).isEqualTo(16);
  }

  @Test
  void newOrdersMustStartPendingEvenWithAForgedPreviousState() {
    assertThatThrownBy(
            () ->
                jdbc.sql(insertSql("INVENTORY_RESERVED", "now()", 2500))
                    .param("id", UUID.randomUUID())
                    .update())
        .hasMessageContaining("orders_legal_transition");
    UUID id = insertPending();
    jdbc.sql("UPDATE orders SET previous_state = 'RELEASING_INVENTORY' WHERE id = :id")
        .param("id", id)
        .update();
    assertThat(previous(id)).isNull();
    assertThatThrownBy(() -> move(id, OrderState.FAILED))
        .hasMessageContaining("orders_legal_transition");
  }

  @Test
  void updatesThatKeepTheStateKeepThePreviousState() {
    UUID id = insertPending();
    move(id, OrderState.INVENTORY_RESERVED);
    jdbc.sql("UPDATE orders SET attempt = 3 WHERE id = :id").param("id", id).update();
    assertThat(previous(id)).isEqualTo("PENDING");
  }

  @Test
  void completedOrdersMustBeFullyCaptured() {
    UUID id = insertPending();
    move(id, OrderState.INVENTORY_RESERVED);
    move(id, OrderState.PAYMENT_AUTHORIZED);
    move(id, OrderState.PAYMENT_CAPTURED);
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        UPDATE orders SET state = 'COMPLETED', next_attempt_at = NULL,
                          captured_minor = amount_minor - 1 WHERE id = :id
                        """)
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_completed_fully_captured");
  }

  @Test
  void partiallyRefundedOrdersAreFullyCapturedAndRefundedInPartOnly() {
    UUID id = insertPending();
    for (OrderState s :
        List.of(
            OrderState.INVENTORY_RESERVED,
            OrderState.PAYMENT_AUTHORIZED,
            OrderState.PAYMENT_CAPTURED,
            OrderState.COMPLETED)) {
      move(id, s);
    }
    for (String money :
        List.of(
            "refunded_minor = 0",
            "refunded_minor = captured_minor",
            "captured_minor = amount_minor - 1, refunded_minor = 1")) {
      assertThatThrownBy(
              () ->
                  jdbc.sql(
                          "UPDATE orders SET state = 'PARTIALLY_REFUNDED', "
                              + money
                              + " WHERE id = :id")
                      .param("id", id)
                      .update())
          .as(money)
          .isInstanceOf(DataIntegrityViolationException.class)
          .hasMessageMatching(
              "(?s).*(orders_partially_refunded_in_part|orders_completed_fully_captured).*");
    }
    move(id, OrderState.PARTIALLY_REFUNDED);
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET next_attempt_at = now() WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_terminal_unscheduled");
    move(id, OrderState.REFUNDED);
    assertThat(state(id)).isEqualTo("REFUNDED");
  }

  @Test
  void refundingIsNoLongerAState() {
    UUID id = insertPending();
    for (OrderState s :
        List.of(
            OrderState.INVENTORY_RESERVED,
            OrderState.PAYMENT_AUTHORIZED,
            OrderState.PAYMENT_CAPTURED,
            OrderState.COMPLETED)) {
      move(id, s);
    }
    // Refunds in progress live on refund rows; the order has no state for them.
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        "UPDATE orders SET state = 'REFUNDING', next_attempt_at = now() WHERE id = :id")
                    .param("id", id)
                    .update())
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("orders_known_state");
    assertThat(state(id)).isEqualTo("COMPLETED");
  }

  @Test
  void failedOrdersMustNotKeepMoney() {
    UUID id = insertPending();
    move(id, OrderState.INVENTORY_RESERVED);
    move(id, OrderState.REVERSING_PAYMENT);
    jdbc.sql("UPDATE orders SET captured_minor = 2500 WHERE id = :id").param("id", id).update();
    move(id, OrderState.RELEASING_INVENTORY);
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        UPDATE orders SET state = 'FAILED', next_attempt_at = NULL,
                          captured_minor = 2500, refunded_minor = 2000 WHERE id = :id
                        """)
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_failed_net_zero");
  }

  @Test
  void refundsCannotExceedCapturesAndCapturesCannotExceedTheAmount() {
    UUID id = insertPending();
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET captured_minor = 2501 WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_money_bounds");
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET refunded_minor = 1 WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_money_bounds");
  }

  @Test
  void terminalOrdersAreNeitherScheduledNorLeased() {
    UUID id = insertPending();
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET next_attempt_at = NULL WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_terminal_unscheduled");
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET lease_token = gen_random_uuid() WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_lease_pair");
  }

  @Test
  void aStoredTraceparentIsAVersion00HeaderInLowerCase() {
    UUID id = insertPending();
    String valid = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    for (String bad :
        List.of(
            valid.toUpperCase(java.util.Locale.ROOT),
            "01" + valid.substring(2),
            valid + "-00",
            valid.substring(0, 54),
            "")) {
      assertThatThrownBy(
              () ->
                  jdbc.sql("UPDATE orders SET traceparent = :t WHERE id = :id")
                      .param("t", bad)
                      .param("id", id)
                      .update())
          .as(bad)
          .hasMessageContaining("orders_traceparent");
    }
    assertThat(
            jdbc.sql("UPDATE orders SET traceparent = :t WHERE id = :id")
                .param("t", valid)
                .param("id", id)
                .update())
        .isEqualTo(1);
    assertThat(repo.findById(id).orElseThrow().traceparent()).isEqualTo(valid);
  }

  @Test
  void rejectsMalformedColumns() {
    assertThatThrownBy(
            () ->
                jdbc.sql(insertSql("PENDING", "now()", 0)).param("id", UUID.randomUUID()).update())
        .hasMessageContaining("orders_amount_range");
    assertThatThrownBy(
            () ->
                jdbc.sql(insertSql("PENDING", "now()", 100).replace("'acme'", "'Acme Corp'"))
                    .param("id", UUID.randomUUID())
                    .update())
        .hasMessageContaining("orders_merchant_format");
    assertThatThrownBy(
            () ->
                jdbc.sql(insertSql("PENDING", "now()", 100).replace("'EUR'", "'eur'"))
                    .param("id", UUID.randomUUID())
                    .update())
        .hasMessageContaining("orders_currency_format");
    assertThatThrownBy(
            () ->
                jdbc.sql(insertSql("SHIPPED", "now()", 100))
                    .param("id", UUID.randomUUID())
                    .update())
        .hasMessageContaining("orders_known_state");
  }

  @Test
  void aCancelReasonNeedsACancelAndAKnownValue() {
    UUID id = insertPending();
    String set =
        "UPDATE orders SET cancel_requested = :flag, cancel_reason = :reason WHERE id = :id";
    assertThatThrownBy(
            () ->
                jdbc.sql(set)
                    .param("flag", false)
                    .param("reason", "requested")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_cancel_reason");
    assertThatThrownBy(
            () ->
                jdbc.sql(set)
                    .param("flag", true)
                    .param("reason", "expired")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_cancel_reason");
    for (CancelReason r : CancelReason.values()) {
      assertThat(
              jdbc.sql(set).param("flag", true).param("reason", r.code()).param("id", id).update())
          .isOne();
      assertThat(repo.findById(id).orElseThrow().cancelReason()).isEqualTo(r);
    }
    // A cancel without a reason is what orders cancelled before reasons existed look like.
    assertThat(
            jdbc.sql("UPDATE orders SET cancel_reason = NULL WHERE id = :id")
                .param("id", id)
                .update())
        .isOne();
    assertThat(repo.findById(id).orElseThrow().cancelReason()).isNull();
  }

  @Test
  void onlyAManualOrderCanBeAskedToCaptureAndModesAreKnown() {
    UUID id = insertPending();
    assertThat(repo.findById(id).orElseThrow().captureMode()).isEqualTo(CaptureMode.AUTOMATIC);
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET capture_requested = true WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_capture_requested_manual");
    for (String bad : List.of("Manual", "later", "")) {
      assertThatThrownBy(
              () ->
                  jdbc.sql("UPDATE orders SET capture_mode = :m WHERE id = :id")
                      .param("m", bad)
                      .param("id", id)
                      .update())
          .as(bad)
          .hasMessageContaining("orders_capture_mode");
    }
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET authorization_expires_at = 'infinity' WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_authorization_expiry_finite");
    assertThat(
            jdbc.sql(
                    """
                    UPDATE orders SET capture_mode = 'manual', capture_requested = true,
                        authorization_expires_at = now() WHERE id = :id
                    """)
                .param("id", id)
                .update())
        .isOne();
    Order o = repo.findById(id).orElseThrow();
    assertThat(o.captureMode()).isEqualTo(CaptureMode.MANUAL);
    assertThat(o.captureRequested()).isTrue();
    assertThat(o.authorizationExpiresAt()).isNotNull();
  }

  @Test
  void merchantReferencesAreUniquePerMerchantAndWellFormed() {
    UUID first = insertPending();
    setReference(first, "acme", "cart-1");
    assertThatThrownBy(() -> setReference(insertPending(), "acme", "cart-1"))
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("orders_merchant_reference");
    UUID other = insertPending();
    jdbc.sql("UPDATE orders SET merchant_id = 'globex' WHERE id = :id").param("id", other).update();
    setReference(other, "globex", "cart-1");
    insertPending();
    insertPending();
    for (String bad : List.of("", "has space", "x".repeat(129), "caf\u00e9", "tab\tref")) {
      assertThatThrownBy(() -> setReference(insertPending(), "acme", bad))
          .as(bad)
          .hasMessageContaining("orders_merchant_reference_format");
    }
  }

  @Test
  void theMerchantIndexesAreValidAndTheOldOneIsGone() {
    Map<String, String> defs = new java.util.TreeMap<>();
    jdbc.sql(
            """
            SELECT c.relname, pg_get_indexdef(i.indexrelid) AS def
            FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
            WHERE i.indrelid = 'orders'::regclass AND i.indisvalid AND i.indisready
            """)
        .query((rs, n) -> defs.put(rs.getString("relname"), rs.getString("def")))
        .list();
    assertThat(defs.get("orders_merchant_reference"))
        .isEqualTo(
            "CREATE UNIQUE INDEX orders_merchant_reference ON public.orders USING btree"
                + " (merchant_id, merchant_reference)");
    assertThat(defs.get("orders_merchant_created_id"))
        .isEqualTo(
            "CREATE INDEX orders_merchant_created_id ON public.orders USING btree"
                + " (merchant_id, created_at, id)");
    assertThat(defs).doesNotContainKey("orders_merchant_created");
  }

  @Test
  void everyOrdersConstraintIsValidated() {
    assertThat(
            jdbc.sql(
                    """
                    SELECT conname FROM pg_constraint
                    WHERE conrelid = 'orders'::regclass AND NOT convalidated
                    """)
                .query(String.class)
                .list())
        .isEmpty();
    assertThat(
            jdbc.sql(
                    """
                    SELECT count(*) FROM pg_constraint
                    WHERE conrelid = 'orders'::regclass AND contype = 'c'
                      AND conname IN ('orders_merchant_reference_format',
                        'orders_partially_refunded_in_part', 'orders_legal_transition',
                        'orders_cancel_reason', 'orders_capture_mode',
                        'orders_capture_requested_manual', 'orders_authorization_expiry_finite',
                        'orders_reauthorization_manual', 'orders_reauthorized_requested')
                    """)
                .query(Integer.class)
                .single())
        .isEqualTo(9);
  }

  @Test
  void onlyAManualOrderAskedToReauthorizeCanBeReauthorized() {
    UUID id = insertPending();
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET reauthorization_requested = true WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_reauthorization_manual");
    jdbc.sql("UPDATE orders SET capture_mode = 'manual' WHERE id = :id").param("id", id).update();
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET reauthorized_at = now() WHERE id = :id")
                    .param("id", id)
                    .update())
        .as("not asked")
        .hasMessageContaining("orders_reauthorized_requested");
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        UPDATE orders SET reauthorization_requested = true,
                            reauthorized_at = 'infinity' WHERE id = :id
                        """)
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_reauthorized_requested");
    assertThat(
            jdbc.sql(
                    """
                    UPDATE orders SET reauthorization_requested = true, reauthorized_at = now()
                    WHERE id = :id
                    """)
                .param("id", id)
                .update())
        .isOne();
    Order o = repo.findById(id).orElseThrow();
    assertThat(o.reauthorizationRequested()).isTrue();
    assertThat(o.reauthorizedAt()).isNotNull();
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET capture_mode = 'automatic' WHERE id = :id")
                    .param("id", id)
                    .update())
        .hasMessageContaining("orders_reauthorization_manual");
  }

  private void setReference(UUID id, String merchant, String reference) {
    jdbc.sql("UPDATE orders SET merchant_reference = :ref WHERE id = :id AND merchant_id = :m")
        .param("ref", reference)
        .param("id", id)
        .param("m", merchant)
        .update();
  }

  private UUID insertPending() {
    UUID id = UUID.randomUUID();
    repo.insert(
        new Order(
            id,
            "acme",
            null,
            OrderState.PENDING,
            io.github.laiwf94.payflow.money.Money.of(2500, "EUR"),
            Orders.pending("acme", Instant.now()).items(),
            Orders.ADDRESS,
            "pm_card_ok",
            CaptureMode.AUTOMATIC,
            false,
            null,
            false,
            null,
            null,
            null,
            null,
            0,
            0,
            null,
            false,
            null,
            null,
            null,
            0,
            Instant.now(),
            Instant.now(),
            "corr",
            null,
            null,
            0,
            Instant.now(),
            Instant.now()));
    return id;
  }

  /** Moves the row with whatever money columns the target state requires. */
  private void move(UUID id, OrderState to) {
    boolean captured =
        to == OrderState.COMPLETED
            || to == OrderState.PARTIALLY_REFUNDED
            || to == OrderState.REFUNDED;
    jdbc.sql(
            """
            UPDATE orders SET state = :state,
              next_attempt_at = CASE WHEN :terminal THEN NULL ELSE now() END,
              captured_minor = CASE WHEN :captured THEN amount_minor ELSE 0 END,
              refunded_minor = CASE :refunded WHEN 'all' THEN amount_minor
                WHEN 'part' THEN amount_minor / 2 ELSE 0 END
            WHERE id = :id
            """)
        .param("state", to.name())
        .param("terminal", to.isTerminal())
        .param("captured", captured)
        .param(
            "refunded",
            switch (to) {
              case REFUNDED -> "all";
              case PARTIALLY_REFUNDED -> "part";
              default -> "none";
            })
        .param("id", id)
        .update();
  }

  private String state(UUID id) {
    return jdbc.sql("SELECT state FROM orders WHERE id = :id")
        .param("id", id)
        .query(String.class)
        .single();
  }

  private String previous(UUID id) {
    return jdbc.sql("SELECT previous_state FROM orders WHERE id = :id")
        .param("id", id)
        .query(String.class)
        .optional()
        .orElse(null);
  }

  private static String insertSql(String state, String nextAttempt, long amount) {
    return """
        INSERT INTO orders (id, merchant_id, state, previous_state, amount_minor, currency, items,
          shipping_address, payment_method, step_started_at, next_attempt_at, correlation_id,
          created_at, updated_at, captured_minor)
        VALUES (:id, 'acme', '%s', 'PAYMENT_CAPTURED', %d, 'EUR', '[]', '{}', 'pm_card_ok', now(),
          %s, 'corr', now(), now(), 0)
        """
        .formatted(state, amount, nextAttempt);
  }

  private static Map<OrderState, List<OrderState>> pathsFromPending() {
    Map<OrderState, List<OrderState>> paths = new EnumMap<>(OrderState.class);
    paths.put(OrderState.PENDING, List.of());
    ArrayDeque<OrderState> queue = new ArrayDeque<>(List.of(OrderState.PENDING));
    while (!queue.isEmpty()) {
      OrderState s = queue.poll();
      for (OrderState n : s.next()) {
        if (!paths.containsKey(n)) {
          List<OrderState> p = new ArrayList<>(paths.get(s));
          p.add(n);
          paths.put(n, p);
          queue.add(n);
        }
      }
    }
    return paths;
  }
}
