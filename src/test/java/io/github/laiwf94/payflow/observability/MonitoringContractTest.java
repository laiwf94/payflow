package io.github.laiwf94.payflow.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.TestKeys;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The alert rules and the dashboard in monitoring/ against what the application really exposes:
 * every metric a rule reads is on the scrape of a freshly started instance that has completed one
 * order, with every label the rule filters or groups on, and with every label value a rule names. A
 * renamed meter or tag fails here rather than as an alert that silently never fires.
 *
 * <p>The dashboard is held to the same names, except that a panel may also show a meter that only
 * appears once its first event happens (a retry, a rate-limited request), provided the source
 * registers a meter of that name.
 *
 * <p>The runbook, docs/runbook.md, is held to both: every alert links to its entry and every entry
 * belongs to an alert, in the same order and with all four parts; its PromQL obeys the dashboard's
 * rule; and its SQL is read-only and plans against the migrated schema.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"payflow.saga.enabled=true", "payflow.outbox.enabled=true"})
@DirtiesContext
@AutoConfigureMetrics
class MonitoringContractTest {

  static final Path RULES = Path.of("monitoring/prometheus/alerts.yml");
  static final Path DASHBOARD = Path.of("monitoring/grafana/dashboards/payflow.json");
  static final Path SCRAPE_CONFIG = Path.of("monitoring/prometheus/prometheus.yml");
  static final Path RUNBOOK = Path.of("docs/runbook.md");

  /** Where an alert's runbook_url points: the runbook on the default branch, at its entry. */
  static final String RUNBOOK_URL = "https://github.com/laiwf94/payflow/blob/main/docs/runbook.md#";

  /** What every runbook entry has, in this order. */
  static final List<String> RUNBOOK_PARTS =
      List.of("**Symptom.**", "**Query.**", "**Likely causes.**", "**Safe actions.**");

  static final Pattern HEADING = Pattern.compile("^## (.+)$", Pattern.MULTILINE);
  static final Pattern CODE_BLOCK =
      Pattern.compile("^```(\\w*)\\n(.*?)^```$", Pattern.MULTILINE | Pattern.DOTALL);
  static final Pattern ANCHOR_LINK = Pattern.compile("\\]\\(#([^)]+)\\)");

  /** Labels Prometheus adds to every scraped series, and the bucket bound of a histogram. */
  static final Set<String> ADDED_LABELS = Set.of("instance", "job", "le");

  /** Series Prometheus makes itself rather than scraping. */
  static final Set<String> SYNTHETIC = Set.of("up");

  static final Set<String> SEVERITIES = Set.of("critical", "warning", "info");

  static final Pattern SELECTOR = Pattern.compile("([a-zA-Z_:][a-zA-Z0-9_:]*)\\s*\\{([^}]*)}");
  static final Pattern MATCHER =
      Pattern.compile("([a-zA-Z_][a-zA-Z0-9_]*)\\s*(=~|!~|!=|=)\\s*\"((?:[^\"\\\\]|\\\\.)*)\"");
  static final Pattern GROUPING =
      Pattern.compile("\\b(?:by|without)\\s*\\(([^)]*)\\)", Pattern.CASE_INSENSITIVE);
  static final Pattern LITERALS = Pattern.compile("[A-Za-z0-9_]+(\\|[A-Za-z0-9_]+)*");
  static final Pattern METER_NAME = Pattern.compile("\"(payflow\\.[a-z0-9_.]+)\"");
  static final List<String> SUFFIXES = List.of("_bucket", "_count", "_sum", "_total", "_max");

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired JdbcTemplate jdbc;

  /** Metric name to the label names and values seen on it. */
  private final Map<String, Map<String, Set<String>>> scraped = new HashMap<>();

  @BeforeEach
  void completeAnOrderAndScrape() {
    Api api = new Api(port, TestKeys.ACME);
    String id = api.post("/v1/orders", Api.orderBody()).json().get("id").asString();
    await()
        .atMost(Duration.ofSeconds(30))
        .until(
            () ->
                "completed"
                    .equalsIgnoreCase(api.get("/v1/orders/" + id).json().path("state").asString()));
    // The GC pause meter is registered with this context's first collection, which a context
    // started moments ago may not have seen yet; a running instance has one within seconds (#95).
    System.gc();
    String[] scrape = new String[1];
    await()
        .atMost(Duration.ofSeconds(10))
        .until(
            () -> {
              scrape[0] = new Api(managementPort, null).get("/actuator/prometheus").body();
              return scrape[0].contains("\njvm_gc_pause_seconds_count{");
            });
    String body = scrape[0];
    for (String line : body.lines().toList()) {
      if (line.isBlank() || line.startsWith("#")) {
        continue;
      }
      int brace = line.indexOf('{');
      int space = line.indexOf(' ');
      String name = line.substring(0, brace >= 0 && brace < space ? brace : space);
      Map<String, Set<String>> labels = scraped.computeIfAbsent(name, k -> new HashMap<>());
      if (brace >= 0 && brace < space) {
        Matcher m = MATCHER.matcher(line.substring(brace, line.lastIndexOf('}') + 1));
        while (m.find()) {
          labels.computeIfAbsent(m.group(1), k -> new HashSet<>()).add(m.group(3));
        }
      }
    }
  }

  /** The runbook's second-level sections, heading to body, in the order they appear. */
  static Map<String, String> runbookSections() throws IOException {
    String doc = Files.readString(RUNBOOK);
    Map<String, String> out = new LinkedHashMap<>();
    Matcher h = HEADING.matcher(doc);
    String heading = null;
    int start = 0;
    while (h.find()) {
      if (heading != null) {
        out.put(heading, doc.substring(start, h.start()));
      }
      heading = h.group(1).strip();
      start = h.end();
    }
    if (heading != null) {
      out.put(heading, doc.substring(start));
    }
    return out;
  }

  /** GitHub's anchor for a heading: lower case, punctuation dropped, spaces as hyphens. */
  static String anchor(String heading) {
    return heading.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9 _-]", "").replace(' ', '-');
  }

  /** The bodies of the fenced blocks of one language in a piece of the runbook. */
  static List<String> codeBlocks(String text, String language) {
    return CODE_BLOCK
        .matcher(text)
        .results()
        .filter(r -> r.group(1).equals(language))
        .map(r -> r.group(2).strip())
        .toList();
  }

  @SuppressWarnings("unchecked")
  static List<Map<String, Object>> rules() throws IOException {
    Map<String, Object> doc = new Yaml().load(Files.readString(RULES));
    List<Map<String, Object>> out = new ArrayList<>();
    for (Map<String, Object> group : (List<Map<String, Object>>) doc.get("groups")) {
      out.addAll((List<Map<String, Object>>) group.get("rules"));
    }
    return out;
  }

  static Map<String, String> dashboardExpressions() throws IOException {
    JsonNode dash = new ObjectMapper().readTree(Files.readString(DASHBOARD));
    Map<String, String> out = new LinkedHashMap<>();
    for (JsonNode panel : dash.get("panels")) {
      for (JsonNode t : panel.path("targets")) {
        out.put(panel.get("title").asString() + " / " + t.get("refId").asString(), expr(t));
      }
    }
    return out;
  }

  private static String expr(JsonNode target) {
    // Grafana's own variables, filled in with what an "All" selection sends.
    return target
        .get("expr")
        .asString()
        .replace("$__rate_interval", "1m")
        .replace("$instance", ".*");
  }

  /** The scraped family a name in a query refers to, or null when there is none. */
  private String family(String name) {
    return scraped.containsKey(name) ? name : null;
  }

  /** Meter names the application's source registers, as Prometheus spells them less suffixes. */
  static Set<String> registeredInSource() throws IOException {
    Set<String> out = new HashSet<>();
    try (Stream<Path> files = Files.walk(Path.of("src/main/java"))) {
      for (Path f : files.filter(p -> p.toString().endsWith(".java")).toList()) {
        Matcher m = METER_NAME.matcher(Files.readString(f));
        while (m.find()) {
          out.add(m.group(1).replace('.', '_'));
        }
      }
    }
    return out;
  }

  private static boolean registered(String name, Set<String> source) {
    for (String s : source) {
      if (name.equals(s) || name.equals(s + "_seconds")) {
        return true;
      }
      for (String suffix : SUFFIXES) {
        if (name.equals(s + suffix) || name.equals(s + "_seconds" + suffix)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * What is wrong with one expression: unknown metrics, labels a selector or grouping names that
   * its metrics don't carry, and literal label values that never appear. Empty when nothing is.
   */
  private List<String> problems(String where, String expr, Set<String> lazyAllowed) {
    List<String> out = new ArrayList<>();
    Set<String> labelsInExpr = new HashSet<>(ADDED_LABELS);
    Matcher sel = SELECTOR.matcher(expr);
    boolean anySelector = false;
    boolean unknownLabels = false;
    while (sel.find()) {
      anySelector = true;
      String name = sel.group(1);
      if (SYNTHETIC.contains(name)) {
        continue;
      }
      String fam = family(name);
      if (fam == null) {
        // A meter that is not on the scrape yet has no labels to check against.
        unknownLabels = true;
        if (!lazyAllowed.contains(name)) {
          out.add(where + ": " + name + " is not on the scrape");
        }
        continue;
      }
      Map<String, Set<String>> labels = scraped.get(fam);
      labelsInExpr.addAll(labels.keySet());
      Matcher m = MATCHER.matcher(sel.group(2));
      while (m.find()) {
        String label = m.group(1);
        String op = m.group(2);
        String value = m.group(3);
        if (ADDED_LABELS.contains(label)) {
          continue;
        }
        if (!labels.containsKey(label)) {
          out.add(where + ": " + name + " has no label " + label);
          continue;
        }
        if ((op.equals("=") || op.equals("=~") || op.equals("!~"))
            && LITERALS.matcher(value).matches()) {
          for (String v : Pattern.compile("\\|").split(value, -1)) {
            if (!labels.get(label).contains(v)) {
              out.add(where + ": " + name + " never has " + label + "=\"" + v + "\"");
            }
          }
        }
      }
    }
    if (!anySelector) {
      out.add(where + ": no selector with labels; every metric should name its application");
    }
    Matcher g = GROUPING.matcher(expr);
    while (!unknownLabels && g.find()) {
      for (String label : Pattern.compile(",").split(g.group(1), -1)) {
        String l = label.strip();
        if (!l.isEmpty() && !labelsInExpr.contains(l)) {
          out.add(where + ": groups by " + l + ", which none of its metrics carries");
        }
      }
    }
    return out;
  }

  @Test
  void everyRuleReadsMetricsAndLabelsTheApplicationExposes() throws IOException {
    List<String> problems = new ArrayList<>();
    for (Map<String, Object> rule : rules()) {
      problems.addAll(problems((String) rule.get("alert"), (String) rule.get("expr"), Set.of()));
    }
    assertThat(problems).isEmpty();
  }

  @Test
  void everyDashboardPanelReadsMetricsTheApplicationRegisters() throws IOException {
    Set<String> source = registeredInSource();
    Map<String, String> exprs = dashboardExpressions();
    assertThat(exprs).hasSizeGreaterThan(20);
    List<String> problems = new ArrayList<>();
    Set<String> lazy = new HashSet<>();
    exprs.forEach(
        (where, expr) -> {
          Matcher sel = SELECTOR.matcher(expr);
          while (sel.find()) {
            if (family(sel.group(1)) == null && registered(sel.group(1), source)) {
              lazy.add(sel.group(1));
            }
          }
        });
    exprs.forEach((where, expr) -> problems.addAll(problems(where, expr, lazy)));
    assertThat(problems).isEmpty();
    // The fallback is for meters that appear with their first event, not a way around the scrape.
    assertThat(lazy).allMatch(n -> n.startsWith("payflow_")).hasSizeLessThan(6);
  }

  @Test
  void everyAlertHasASeverityASummaryAndADescription() throws IOException {
    Set<String> names = new HashSet<>();
    for (Map<String, Object> rule : rules()) {
      String name = (String) rule.get("alert");
      assertThat(name).as("recording rules belong elsewhere").isNotNull().startsWith("Payflow");
      assertThat(names.add(name)).as("duplicate " + name).isTrue();
      @SuppressWarnings("unchecked")
      Map<String, String> labels = (Map<String, String>) rule.get("labels");
      @SuppressWarnings("unchecked")
      Map<String, String> annotations = (Map<String, String>) rule.get("annotations");
      assertThat(labels.get("severity")).as(name).isIn(SEVERITIES);
      assertThat(annotations).as(name).containsKeys("summary", "description");
    }
  }

  @Test
  void theDashboardIsSelfContainedAndThePrometheusConfigLoadsTheRules() throws IOException {
    JsonNode dash = new ObjectMapper().readTree(Files.readString(DASHBOARD));
    assertThat(dash.get("uid").asString()).isEqualTo("payflow");
    Set<Integer> ids = new HashSet<>();
    for (JsonNode panel : dash.get("panels")) {
      assertThat(ids.add(panel.get("id").asInt())).as("panel id " + panel.get("id")).isTrue();
      if (!panel.get("type").asString().equals("row")) {
        assertThat(panel.path("datasource").path("uid").asString())
            .as(panel.get("title").asString())
            .isEqualTo("${datasource}");
      }
    }
    String config = Files.readString(SCRAPE_CONFIG);
    assertThat(config).contains("/etc/prometheus/alerts.yml").contains("/actuator/prometheus");
    String compose = Files.readString(Path.of("docker-compose.yml"));
    assertThat(compose)
        .contains("./monitoring/prometheus/alerts.yml:/etc/prometheus/alerts.yml:ro");
    // CI tests the rules with the Prometheus the compose profile runs, pinned the same way.
    Pattern image = Pattern.compile("prom/prometheus:v[0-9.]+@sha256:[0-9a-f]{64}");
    Set<String> composeImages =
        new HashSet<>(image.matcher(compose).results().map(r -> r.group()).toList());
    Set<String> ciImages =
        new HashSet<>(
            image
                .matcher(Files.readString(Path.of(".github/workflows/ci.yml")))
                .results()
                .map(r -> r.group())
                .toList());
    assertThat(composeImages).hasSize(1).isEqualTo(ciImages);
  }

  @Test
  void everyAlertLinksToItsRunbookEntryAndEveryEntryToAnAlert() throws IOException {
    Map<String, String> sections = runbookSections();
    List<String> alerts = new ArrayList<>();
    for (Map<String, Object> rule : rules()) {
      String name = (String) rule.get("alert");
      alerts.add(name);
      @SuppressWarnings("unchecked")
      Map<String, String> annotations = (Map<String, String>) rule.get("annotations");
      assertThat(annotations.get("runbook_url")).as(name).isEqualTo(RUNBOOK_URL + anchor(name));
      assertThat(sections).as("runbook entry for " + name).containsKey(name);
      String body = sections.get(name);
      int at = -1;
      for (String part : RUNBOOK_PARTS) {
        int next = body.indexOf(part);
        assertThat(next).as(name + " has " + part + " after the part before it").isGreaterThan(at);
        at = next;
      }
      assertThat(codeBlocks(body, "promql")).as(name + " has a PromQL query").isNotEmpty();
    }
    // Entries for alerts that no longer exist mislead; entries follow the rules' order.
    List<String> entries = sections.keySet().stream().filter(h -> h.startsWith("Payflow")).toList();
    assertThat(entries).isEqualTo(alerts);
    // Links between entries go somewhere.
    Set<String> anchors = new HashSet<>();
    sections.keySet().forEach(h -> anchors.add(anchor(h)));
    List<String> links =
        ANCHOR_LINK.matcher(Files.readString(RUNBOOK)).results().map(r -> r.group(1)).toList();
    assertThat(links).isNotEmpty();
    assertThat(anchors).containsAll(links);
  }

  @Test
  void everyRunbookQueryReadsMetricsTheApplicationExposes() throws IOException {
    Set<String> source = registeredInSource();
    List<String> problems = new ArrayList<>();
    int queries = 0;
    for (Map.Entry<String, String> section : runbookSections().entrySet()) {
      for (String expr : codeBlocks(section.getValue(), "promql")) {
        queries++;
        Set<String> lazy = new HashSet<>();
        Matcher sel = SELECTOR.matcher(expr);
        while (sel.find()) {
          if (family(sel.group(1)) == null && registered(sel.group(1), source)) {
            lazy.add(sel.group(1));
          }
        }
        problems.addAll(problems(section.getKey(), expr.replaceAll("\\s+", " "), lazy));
      }
    }
    assertThat(queries).isGreaterThanOrEqualTo(rules().size());
    assertThat(problems).isEmpty();
  }

  @Test
  void everyRunbookSqlQueryIsReadOnlyAndPlansAgainstTheSchema() throws IOException {
    List<String> queries = new ArrayList<>();
    runbookSections().values().forEach(body -> queries.addAll(codeBlocks(body, "sql")));
    assertThat(queries).isNotEmpty();
    for (String sql : queries) {
      String statement = sql.endsWith(";") ? sql.substring(0, sql.length() - 1) : sql;
      assertThat(statement).as("one statement").doesNotContain(";");
      assertThat(statement.toUpperCase(Locale.ROOT)).as(sql).startsWith("SELECT");
      // EXPLAIN plans the query without running it: every table and column must exist.
      assertThat(jdbc.queryForList("EXPLAIN " + statement)).as(sql).isNotEmpty();
    }
  }
}
