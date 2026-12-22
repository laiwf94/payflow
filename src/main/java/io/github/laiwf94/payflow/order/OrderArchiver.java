package io.github.laiwf94.payflow.order;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Moves finished orders to the archive tables in batches: each order with its tenders, refunds and
 * refund shares, in one transaction per batch, so the live tables hold only recent business.
 * Lookups read through to the archive (see {@link OrderRepository}), and a write to an archived
 * order moves it back first ({@link OrderRepository#restore}).
 *
 * <p>An order is archived once it has been finished, without a refund running, and unchanged for
 * {@link ArchiveProperties#after()}. A batch:
 *
 * <ol>
 *   <li>Locks up to {@code batchSize} such orders, oldest change first, {@code FOR UPDATE SKIP
 *       LOCKED}: a refund or redaction holding an order's row lock is left to finish, and two
 *       instances archiving at once take different orders. The row lock also keeps a new refund
 *       out, since its foreign key needs a share lock on the order. An order with a {@code
 *       merchant_reference} is taken only if the reference's advisory lock is free (see {@link
 *       OrderRepository#insert}), so a new order can't take a reference while its holder is between
 *       tables.
 *   <li>Checks the locked orders again in a fresh snapshot, keeping those still finished, still
 *       unchanged and still without a running refund; the first statement's snapshot could predate
 *       a refund that committed before the lock was taken.
 *   <li>Copies the orders, tenders, refunds and shares to the archive in one statement and deletes
 *       them from the live tables in another.
 * </ol>
 *
 * The partial index {@code orders_finished_updated} makes the first step read only the batch.
 */
@Component
@EnableConfigurationProperties(ArchiveProperties.class)
public class OrderArchiver {

  private static final Logger log = LoggerFactory.getLogger(OrderArchiver.class);

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final ArchiveProperties props;
  private final Clock clock;
  private final Counter archived;

  public OrderArchiver(
      JdbcClient jdbc,
      TransactionTemplate tx,
      ArchiveProperties props,
      Clock clock,
      MeterRegistry meters) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.props = props;
    this.clock = clock;
    this.archived =
        Counter.builder("payflow.archive.orders")
            .description("Finished orders moved to the archive tables")
            .register(meters);
  }

  /** One round in the background, unless {@code payflow.archive.enabled} is false. */
  @Scheduled(
      initialDelayString = "${payflow.archive.interval:1m}",
      fixedDelayString = "${payflow.archive.interval:1m}")
  public void scheduled() {
    if (!props.enabled()) {
      return;
    }
    try {
      round();
    } catch (RuntimeException e) {
      log.warn("archiving finished orders failed, trying again next round", e);
    }
  }

  /**
   * Archives batches until one comes back short or {@link ArchiveProperties#batchesPerRound()} have
   * run. Returns how many orders moved.
   */
  public int round() {
    int total = 0;
    for (int i = 0; i < props.batchesPerRound(); i++) {
      int moved = archiveBatch();
      total += moved;
      if (moved < props.batchSize()) {
        break;
      }
    }
    if (total > 0) {
      log.info("archived {} finished orders", total);
    }
    return total;
  }

  /** Moves one batch of due orders to the archive in one transaction. Returns how many moved. */
  public int archiveBatch() {
    Instant cutoff = clock.instant().minus(props.after());
    Integer moved = tx.execute(status -> move(cutoff));
    int n = moved == null ? 0 : moved;
    archived.increment(n);
    return n;
  }

  private int move(Instant cutoff) {
    List<UUID> locked =
        jdbc.sql(
                """
                SELECT id FROM orders o
                WHERE next_attempt_at IS NULL AND updated_at < :cutoff
                  AND NOT EXISTS (
                      SELECT 1 FROM refunds r WHERE r.order_id = o.id AND r.state = 'PENDING')
                  AND (merchant_reference IS NULL OR pg_try_advisory_xact_lock(hashtextextended(
                      'order-reference:' || merchant_id || ':' || merchant_reference, 0)))
                ORDER BY updated_at
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
                """)
            .param("cutoff", OrderRepository.ts(cutoff))
            .param("limit", props.batchSize())
            .query(UUID.class)
            .list();
    if (locked.isEmpty()) {
      return 0;
    }
    UUID[] ids =
        jdbc.sql(
                """
                SELECT o.id FROM orders o
                WHERE o.id = ANY (CAST(:ids AS uuid[]))
                  AND o.next_attempt_at IS NULL AND o.updated_at < :cutoff
                  AND NOT EXISTS (
                      SELECT 1 FROM refunds r WHERE r.order_id = o.id AND r.state = 'PENDING')
                """)
            .param("ids", locked.toArray(UUID[]::new))
            .param("cutoff", OrderRepository.ts(cutoff))
            .query(UUID.class)
            .list()
            .toArray(UUID[]::new);
    if (ids.length == 0) {
      return 0;
    }
    jdbc.sql(
            """
            WITH o AS (INSERT INTO orders_archive
                       SELECT * FROM orders WHERE id = ANY (CAST(:ids AS uuid[]))),
                 p AS (INSERT INTO payments_archive
                       SELECT * FROM payments WHERE order_id = ANY (CAST(:ids AS uuid[]))),
                 r AS (INSERT INTO refunds_archive
                       SELECT * FROM refunds WHERE order_id = ANY (CAST(:ids AS uuid[])))
            INSERT INTO refund_allocations_archive
            SELECT a.* FROM refund_allocations a JOIN refunds r ON r.id = a.refund_id
            WHERE r.order_id = ANY (CAST(:ids AS uuid[]))
            """)
        .param("ids", ids)
        .update();
    int deleted =
        jdbc.sql(
                """
                WITH a AS (DELETE FROM refund_allocations a USING refunds r
                           WHERE r.id = a.refund_id AND r.order_id = ANY (CAST(:ids AS uuid[]))),
                     r AS (DELETE FROM refunds WHERE order_id = ANY (CAST(:ids AS uuid[]))),
                     p AS (DELETE FROM payments WHERE order_id = ANY (CAST(:ids AS uuid[])))
                DELETE FROM orders WHERE id = ANY (CAST(:ids AS uuid[]))
                """)
            .param("ids", ids)
            .update();
    if (deleted != ids.length) {
      throw new IllegalStateException(
          "archived " + ids.length + " orders but deleted " + deleted + " live rows");
    }
    return deleted;
  }
}
