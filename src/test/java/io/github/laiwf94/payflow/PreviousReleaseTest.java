package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

/**
 * deploy/upgrade, which CI's {@code previous-release} job uses to run the previous release on this
 * commit's migrations, against what it depends on: the image it pulls for a release tag is the one
 * release.yml publishes, its compose override only stops the service from migrating, through the
 * variable the service really reads, and the job checks out the history it resolves the previous
 * release from. Running it is the CI job; this keeps it honest when those change.
 */
class PreviousReleaseTest {

  private static final Path UPGRADE = Path.of("deploy/upgrade");

  private static String read(Path p) throws IOException {
    return Files.readString(p, StandardCharsets.UTF_8);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> map(Object o) {
    return (Map<String, Object>) o;
  }

  @Test
  void aReleaseTagPullsTheImageReleaseYmlPublishes() throws IOException {
    String script = read(UPGRADE.resolve("previous-image.sh"));
    Matcher image =
        Pattern.compile("(?m)^RELEASE_IMAGE=\\$\\{RELEASE_IMAGE:-([^}]+)}$").matcher(script);
    assertThat(image.find()).as("previous-image.sh names the release image").isTrue();

    // release.yml pushes ghcr.io/<owner>/<repo>, lower-cased, tagged with the version without its
    // v.
    String release = read(Path.of(".github/workflows/release.yml"));
    assertThat(release)
        .contains("IMAGE=ghcr.io/${GITHUB_REPOSITORY,,}")
        .contains("${{ env.IMAGE }}:${{ env.VERSION }}");
    Matcher source =
        Pattern.compile("org\\.opencontainers\\.image\\.source=https://github\\.com/(\\S+)")
            .matcher(read(Path.of("Dockerfile")));
    assertThat(source.find()).isTrue();
    assertThat(image.group(1)).isEqualTo("ghcr.io/" + source.group(1).toLowerCase(Locale.ROOT));
    assertThat(script).contains("previous=\"$RELEASE_IMAGE:${tag#v}\"");
  }

  @Test
  void bothUpgradeTestsStartFromTheSamePreviousRelease() throws IOException {
    assertThat(read(UPGRADE.resolve("previous-release.sh")))
        .contains("previous=$(\"$HERE/previous-image.sh\")");
    assertThat(read(Path.of("deploy/kind/rolling-upgrade.sh")))
        .contains("previous=$(\"$ROOT/deploy/upgrade/previous-image.sh\")");
  }

  @Test
  void theOverrideOnlyStopsTheServiceFromMigrating() throws IOException {
    Map<String, Object> compose = map(new Yaml().load(read(UPGRADE.resolve("compose.yaml"))));
    assertThat(compose).containsOnlyKeys("services");
    Map<String, Object> services = map(compose.get("services"));
    assertThat(services).containsOnlyKeys("app");
    assertThat(map(services.get("app"))).containsOnlyKeys("environment");
    assertThat(map(map(services.get("app")).get("environment")))
        .isEqualTo(Map.of("PAYFLOW_MIGRATE_ON_START", "false"));

    String application = read(Path.of("src/main/resources/application.yml"));
    assertThat(application).contains("migrate-on-start: ${PAYFLOW_MIGRATE_ON_START:true}");
  }

  @Test
  void ciRunsItWithTheHistoryItNeeds() throws IOException {
    Map<String, Object> ci = map(new Yaml().load(read(Path.of(".github/workflows/ci.yml"))));
    Map<String, Object> job = map(map(ci.get("jobs")).get("previous-release"));
    assertThat(job).as("ci.yml has a previous-release job").isNotNull();
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> steps = (List<Map<String, Object>>) job.get("steps");
    // The parent commit and the release tags: a shallow clone has neither.
    Map<String, Object> checkout = steps.get(0);
    assertThat(checkout.get("uses")).isEqualTo("actions/checkout@v4");
    assertThat(map(checkout.get("with")).get("fetch-depth")).isEqualTo(0);
    assertThat(steps)
        .extracting(s -> s.get("run"))
        .contains(
            "docker build -t payflow:current .",
            "shellcheck deploy/upgrade/*.sh",
            "deploy/upgrade/previous-release.sh");
  }

  @Test
  void theLintRunsInTheCheckJob() throws IOException {
    String ci = read(Path.of(".github/workflows/ci.yml"));
    assertThat(ci).contains("run: python3 scripts/migration_lint.py");
  }
}
