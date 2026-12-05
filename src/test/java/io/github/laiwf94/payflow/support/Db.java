package io.github.laiwf94.payflow.support;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Test helpers for resetting state between tests that share one database. */
public final class Db {

  private Db() {}

  /**
   * Empties every table in one statement, so the locks are taken in one go. The outbox comes first:
   * a relay running in the background locks it before the webhook tables it fans out to, and taking
   * the locks in that same order means the two wait for each other rather than deadlock. Partitions
   * are emptied through their parent and not listed, so one that partition maintenance drops
   * meanwhile can't fail the statement.
   */
  public static void truncateAll(JdbcClient jdbc) {
    String tables =
        String.join(
            ", ",
            jdbc.sql(
                    """
                    SELECT quote_ident(c.relname) FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
                      AND NOT c.relispartition AND c.relname <> 'flyway_schema_history'
                    ORDER BY c.relname <> 'outbox', c.relname
                    """)
                .query(String.class)
                .list());
    jdbc.sql("TRUNCATE " + tables + " CASCADE").update();
  }
}
