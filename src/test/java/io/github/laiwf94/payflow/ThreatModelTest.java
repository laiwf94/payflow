package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

/**
 * docs/threat-model.md against the code: every threat names an asset, a boundary from the
 * boundaries table, a control and at least one test, and every test it names exists (a method in a
 * test class, or a job in ci.yml). Deleting or renaming a test that a control rests on fails here,
 * so the table can't go on promising it. Each finding points at a threat row that says it was
 * fixed.
 */
class ThreatModelTest {

  private static final Path DOC = Path.of("docs/threat-model.md");
  private static final Path TESTS = Path.of("src/test/java");
  private static final Pattern REF = Pattern.compile("`([^`]+)`");
  private static final Pattern TEST_REF =
      Pattern.compile("([A-Z][A-Za-z0-9]*)#([a-z][A-Za-z0-9]*)");
  private static final Pattern CI_REF = Pattern.compile("ci:([a-z0-9-]+)");

  private record Row(List<String> cells) {
    String cell(int i) {
      return cells.get(i);
    }
  }

  /** The rows of the table under {@code heading}, header and separator left out. */
  private static List<Row> table(List<String> lines, String heading) {
    int start = lines.indexOf(heading);
    assertThat(start).as("%s in %s", heading, DOC).isNotNegative();
    List<Row> rows = new ArrayList<>();
    boolean inTable = false;
    for (String line : lines.subList(start + 1, lines.size())) {
      if (line.startsWith("## ")) {
        break;
      }
      if (!line.startsWith("|")) {
        if (inTable) {
          break;
        }
        continue;
      }
      inTable = true;
      List<String> cells = new ArrayList<>();
      for (String c : line.substring(1, line.length() - 1).split("(?<!\\\\)\\|", -1)) {
        cells.add(c.strip());
      }
      rows.add(new Row(cells));
    }
    assertThat(rows).as("a table under %s", heading).hasSizeGreaterThan(2);
    return rows.subList(2, rows.size());
  }

  private static Map<String, Path> testClasses() throws IOException {
    Map<String, Path> classes = new LinkedHashMap<>();
    try (Stream<Path> files = Files.walk(TESTS)) {
      files
          .filter(p -> p.toString().endsWith(".java"))
          .forEach(p -> classes.put(p.getFileName().toString().replace(".java", ""), p));
    }
    return classes;
  }

  @SuppressWarnings("unchecked")
  private static Set<String> ciJobs() throws IOException {
    Map<String, Object> ci =
        new Yaml()
            .load(Files.readString(Path.of(".github/workflows/ci.yml"), StandardCharsets.UTF_8));
    return ((Map<String, Object>) ci.get("jobs")).keySet();
  }

  @Test
  void everyThreatHasAControlAndTestsThatExist() throws IOException {
    List<String> lines = Files.readAllLines(DOC, StandardCharsets.UTF_8);
    Set<String> boundaries = new TreeSet<>();
    for (Row r : table(lines, "## Boundaries")) {
      boundaries.add(r.cell(0));
    }
    assertThat(boundaries).isNotEmpty();

    Map<String, Path> classes = testClasses();
    Set<String> jobs = ciJobs();
    List<Row> threats = table(lines, "## Threats, controls and tests");
    assertThat(threats).hasSizeGreaterThanOrEqualTo(20);
    Set<String> ids = new TreeSet<>();
    int n = 0;
    for (Row r : threats) {
      n++;
      assertThat(r.cells()).as("row %s has six columns", r.cell(0)).hasSize(6);
      String id = r.cell(0);
      assertThat(id).as("threats are numbered in order").isEqualTo("T" + n);
      ids.add(id);
      for (int i = 1; i < 6; i++) {
        assertThat(r.cell(i)).as("%s column %d", id, i).isNotBlank();
      }
      for (String b : Pattern.compile(",\\s*").splitAsStream(r.cell(2)).toList()) {
        assertThat(boundaries).as("%s names a known boundary", id).contains(b);
      }
      Matcher refs = REF.matcher(r.cell(5));
      int tests = 0;
      while (refs.find()) {
        String ref = refs.group(1);
        Matcher t = TEST_REF.matcher(ref);
        Matcher c = CI_REF.matcher(ref);
        if (t.matches()) {
          Path file = classes.get(t.group(1));
          assertThat(file).as("%s: test class %s", id, t.group(1)).isNotNull();
          assertThat(Files.readString(file, StandardCharsets.UTF_8))
              .as("%s: %s", id, ref)
              .containsPattern("void " + Pattern.quote(t.group(2)) + "\\(");
        } else if (c.matches()) {
          assertThat(jobs).as("%s: CI job %s", id, c.group(1)).contains(c.group(1));
        } else {
          throw new AssertionError(id + ": not a test or a CI job: " + ref);
        }
        tests++;
      }
      assertThat(tests).as("%s names at least one test", id).isPositive();
    }

    for (Row f : table(lines, "## Findings from this review")) {
      String threat = f.cell(3);
      assertThat(ids).as("%s points at a threat", f.cell(0)).contains(threat);
      Row row = threats.get(Integer.parseInt(threat.substring(1)) - 1);
      assertThat(row.cell(4))
          .as("%s says it fixes %s", threat, f.cell(0))
          .contains("Finding " + f.cell(0) + ", fixed here.");
    }
  }
}
