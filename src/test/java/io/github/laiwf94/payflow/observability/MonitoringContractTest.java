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
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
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
    String body = new Api(managementPort, null).get("/actuator/prometheus").body();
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
}
