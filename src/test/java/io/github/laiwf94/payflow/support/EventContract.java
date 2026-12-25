package io.github.laiwf94.payflow.support;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Holds every event the test suite writes to the published schemas. {@link Db#truncateAll} scans
 * the outbox and the webhook-only notices before it empties them, and {@link EventContractListener}
 * scans once more when the suite ends, so every event any test produced is checked against its
 * type's schema, strictly ({@link EventSchemas}).
 *
 * <p>Only events that carry {@code event_version} are checked: every writer in payflow sets it, and
 * the rows some tests insert by hand to set up the outbox or the delivery log (an empty {@code {}},
 * or a few fields) don't. Types ending in {@value #FIXTURE_SUFFIX} ({@code order.test}) are
 * reserved for tests that drive the real writer with a type of their own, and are skipped too. A
 * writer that forgot it would still be caught, because its type would then never be seen, and the
 * report lists every type no test produced.
 *
 * <p>The report, {@code build/event-contract/<pid>.txt}, gives the counts, each type seen, the
 * types never seen and every violation. The Gradle test task fails on a violation, and, when the
 * whole suite ran, on a type no test produced.
 */
public final class EventContract {

  /** Where reports go; the test task reads them. */
  static final Path REPORTS = Path.of("build", "event-contract");

  /** The suffix of event types tests make up to drive the writer; never a published type. */
  static final String FIXTURE_SUFFIX = ".test";

  private static final ObjectMapper JSON = JsonMapper.builder().build();
  private static final EventSchemas SCHEMAS = EventSchemas.load();

  private static final Map<String, AtomicLong> SEEN = new ConcurrentHashMap<>();
  private static final AtomicLong CHECKED = new AtomicLong();
  private static final AtomicLong FIXTURES = new AtomicLong();
  private static final List<String> VIOLATIONS = new ArrayList<>();
  private static volatile boolean used;

  private static final String OUTBOX_SQL =
      "SELECT event_id::text AS event_id, event_type, payload::text AS payload FROM outbox";

  private static final String NOTICES_SQL =
      """
      SELECT event_id::text AS event_id, event_type, payload::text AS payload
      FROM webhook_deliveries WHERE event_type IN ('ping', 'webhook_endpoint.disabled')
      """;

  private EventContract() {}

  /**
   * Checks every event in the database {@code jdbc} reaches. Returns the violations this scan
   * found, which are also kept for the report; the caller decides when to fail.
   */
  public static List<String> scan(JdbcClient jdbc) {
    used = true;
    List<String> found = new ArrayList<>();
    // A migration test may hand over a database migrated only part of the way.
    for (String sql : List.of(OUTBOX_SQL, NOTICES_SQL)) {
      String table = sql.contains("FROM outbox") ? "outbox" : "webhook_deliveries";
      boolean exists =
          jdbc.sql("SELECT to_regclass(:t) IS NOT NULL")
              .param("t", "public." + table)
              .query(Boolean.class)
              .single();
      if (!exists) {
        continue;
      }
      jdbc.sql(sql)
          .query(
              rs -> {
                String id = rs.getString("event_id");
                String type = rs.getString("event_type");
                for (String p : check(type, rs.getString("payload"))) {
                  found.add(type + " " + id + " " + p);
                }
              });
    }
    if (!found.isEmpty()) {
      synchronized (VIOLATIONS) {
        VIOLATIONS.addAll(found);
      }
    }
    return found;
  }

  /** Throws when {@link #scan} found anything, after the caller has done its cleanup. */
  public static void failOn(List<String> violations) {
    if (!violations.isEmpty()) {
      throw new AssertionError(
          violations.size()
              + " events don't follow their schema (static/events), first: "
              + violations.subList(0, Math.min(10, violations.size())));
    }
  }

  /** Problems with one stored event; empty for a valid one and for a hand-made fixture. */
  static List<String> check(String rowType, String payload) {
    JsonNode event;
    try {
      event = JSON.readTree(payload);
    } catch (RuntimeException e) {
      return List.of("$: not JSON: " + e.getMessage());
    }
    if (!event.isObject() || !event.has("event_version") || rowType.endsWith(FIXTURE_SUFFIX)) {
      FIXTURES.incrementAndGet();
      return List.of();
    }
    CHECKED.incrementAndGet();
    List<String> problems = new ArrayList<>(SCHEMAS.validate(event));
    JsonNode type = event.get("event_type");
    if (type == null || !rowType.equals(type.asString())) {
      problems.add("$: event_type doesn't match the row's " + rowType);
    }
    if (problems.isEmpty()) {
      SEEN.computeIfAbsent(rowType, t -> new AtomicLong()).incrementAndGet();
    }
    return problems;
  }

  /** Whether any test scanned a database, so the containers are up and worth a last look. */
  static boolean used() {
    return used;
  }

  /** Writes this JVM's report. */
  static void report() {
    Set<String> unseen = new TreeSet<>(SCHEMAS.types());
    unseen.removeAll(SEEN.keySet());
    List<String> lines = new ArrayList<>();
    lines.add("checked: " + CHECKED.get());
    lines.add("fixtures skipped: " + FIXTURES.get());
    List<String> violations;
    synchronized (VIOLATIONS) {
      violations = List.copyOf(VIOLATIONS);
    }
    lines.add("violations: " + violations.size());
    lines.add("unseen: " + unseen.size() + " " + unseen);
    new TreeMap<>(SEEN).forEach((t, n) -> lines.add("seen " + t + " " + n.get()));
    violations.forEach(v -> lines.add("violation " + v));
    try {
      Files.createDirectories(REPORTS);
      Files.write(REPORTS.resolve(ProcessHandle.current().pid() + ".txt"), lines);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
