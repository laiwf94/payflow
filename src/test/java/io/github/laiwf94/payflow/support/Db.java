package io.github.laiwf94.payflow.support;

import java.util.List;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Test helpers for resetting state between tests that share one database. */
public final class Db {

  private Db() {}

  /**
   * Empties every table in one statement, so the locks are taken in one go. The outbox comes first:
   * a relay running in the background locks it before the webhook tables it fans out to, and taking
   * the locks in that same order means the two wait for each other rather than deadlock. Partitions
   * are emptied through their parent and not listed, so one that partition maintenance drops
   * meanwhile can't fail the statement. API keys stay: like the schema, they are the setup every
   * test runs against (the configured keys are imported once, at start), and tests that make keys
   * of their own make them for merchants of their own.
   *
   * <p>A worker that has written one table and then writes another the statement locked first can
   * still close a cycle with it; Postgres then rolls the {@code TRUNCATE} back as the deadlock's
   * victim, and it is run again, up to five times, rather than leave the test a database that
   * wasn't emptied (#94).
   *
   * <p>Before it empties them, every event in the outbox and every webhook-only notice is checked
   * against its published schema ({@link EventContract}); a violation fails the caller once the
   * tables are empty, so the next test starts clean.
   */
  public static void truncateAll(JdbcClient jdbc) {
    List<String> violations = EventContract.scan(jdbc);
    truncate(jdbc);
    EventContract.failOn(violations);
  }

  private static void truncate(JdbcClient jdbc) {
    String tables =
        String.join(
            ", ",
            jdbc.sql(
                    """
                    SELECT quote_ident(c.relname) FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
                      AND NOT c.relispartition
                      AND c.relname NOT IN ('flyway_schema_history', 'api_keys')
                    ORDER BY c.relname <> 'outbox', c.relname
                    """)
                .query(String.class)
                .list());
    for (int attempt = 1; ; attempt++) {
      try {
        jdbc.sql("TRUNCATE " + tables + " CASCADE").update();
        return;
      } catch (PessimisticLockingFailureException e) {
        if (attempt == 5) {
          throw e;
        }
      }
    }
  }
}
