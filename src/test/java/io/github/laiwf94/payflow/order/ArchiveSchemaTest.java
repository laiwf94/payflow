package io.github.laiwf94.payflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.support.Db;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The archive tables are the live tables' twins: an archived row is moved back with {@code SELECT
 * *}, and must pass every rule the live table has, so each pair must have the same columns in the
 * same order and the same CHECK constraints. A migration that changes one table and not its twin
 * fails here.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class ArchiveSchemaTest {

  private static final Map<String, String> PAIRS =
      Map.of(
          "orders", "orders_archive",
          "payments", "payments_archive",
          "refunds", "refunds_archive",
          "refund_allocations", "refund_allocations_archive");

  @Autowired JdbcClient jdbc;
  @Autowired OrderRepository repo;

  @BeforeEach
  void clean() {
    Db.truncateAll(jdbc);
  }

  private List<String> columns(String table) {
    return jdbc.sql(
            """
            SELECT a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
                   || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END
                   || coalesce(' default ' || pg_get_expr(d.adbin, d.adrelid), '')
            FROM pg_attribute a
            LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
            WHERE a.attrelid = CAST(:table AS regclass) AND a.attnum > 0 AND NOT a.attisdropped
            ORDER BY a.attnum
            """)
        .param("table", table)
        .query(String.class)
        .list();
  }

  private Map<String, String> checks(String table) {
    Map<String, String> out = new java.util.TreeMap<>();
    jdbc.sql(
            """
            SELECT conname, pg_get_constraintdef(oid) AS def FROM pg_constraint
            WHERE conrelid = CAST(:table AS regclass) AND contype = 'c'
            """)
        .param("table", table)
        .query(
            (org.springframework.jdbc.core.RowCallbackHandler)
                rs -> out.put(rs.getString("conname"), rs.getString("def")));
    return out;
  }

  @Test
  void eachArchiveTableHasItsLiveTablesColumnsInOrder() {
    PAIRS.forEach(
        (live, archive) ->
            assertThat(columns(archive)).as(archive).isEqualTo(columns(live)).isNotEmpty());
  }

  @Test
  void eachArchiveTableHasEveryCheckOfItsLiveTable() {
    PAIRS.forEach(
        (live, archive) -> {
          Map<String, String> liveChecks = checks(live);
          assertThat(liveChecks).as(live).isNotEmpty();
          assertThat(checks(archive)).as(archive).containsAllEntriesOf(liveChecks);
        });
    assertThat(checks("orders_archive"))
        .containsEntry(
            "orders_archive_finished",
            "CHECK (((next_attempt_at IS NULL) AND (lease_token IS NULL)))");
    assertThat(checks("refunds_archive")).containsKey("refunds_archive_settled");
    assertThat(checks("refund_allocations_archive"))
        .containsKey("refund_allocations_archive_settled");
  }

  @ParameterizedTest
  @CsvSource({
    "orders_archive, orders_archive_pkey, p",
    "orders_archive, orders_archive_merchant_reference, u",
    "payments_archive, payments_archive_order_position, u",
    "payments_archive, payments_archive_order_id_fkey, f",
    "refunds_archive, refunds_archive_order_id_fkey, f",
    "refund_allocations_archive, refund_allocations_archive_pkey, p",
    "refund_allocations_archive, refund_allocations_archive_seq, u",
    "refund_allocations_archive, refund_allocations_archive_refund_id_fkey, f",
    "refund_allocations_archive, refund_allocations_archive_payment_id_fkey, f"
  })
  void archiveTablesKeepTheirKeysAmongThemselves(String table, String constraint, String type) {
    assertThat(
            jdbc.sql(
                    """
                    SELECT contype FROM pg_constraint
                    WHERE conrelid = CAST(:table AS regclass) AND conname = :name
                    """)
                .param("table", table)
                .param("name", constraint)
                .query(String.class)
                .optional())
        .contains(type);
  }

  @Test
  void anArchivedRowIsNeverChangedInPlaceAndALiveOneIsNeverArchived() {
    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
    Order live = Orders.pending("acme", now);
    repo.insert(live);
    assertThatThrownBy(
            () ->
                jdbc.sql("INSERT INTO orders_archive SELECT * FROM orders WHERE id = :id")
                    .param("id", live.id())
                    .update())
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("orders_archive_finished");

    UUID id = UUID.randomUUID();
    jdbc.sql(
            """
            INSERT INTO orders_archive (id, merchant_id, state, previous_state, amount_minor,
                currency, items, shipping_address, payment_method, step_started_at,
                correlation_id, created_at, updated_at, captured_minor)
            VALUES (:id, 'acme', 'COMPLETED', 'PAYMENT_CAPTURED', 100, 'EUR', '[]',
                '{"country": "NL"}', 'pm_card_ok', now(), 'c', now(), now(), 100)
            """)
        .param("id", id)
        .update();
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders_archive SET version = version + 1 WHERE id = :id")
                    .param("id", id)
                    .update())
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("archive_immutable");
  }
}
