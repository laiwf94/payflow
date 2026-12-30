package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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
 * deploy/kind, which CI's {@code kind} job uses to deploy deploy/kubernetes to a kind cluster and
 * smoke-test it, against what it deploys: the overlays change the image and nothing else, the
 * throwaway Postgres and Kafka answer where the ConfigMap points, the Secret smoke.sh creates has
 * every key the manifests and the service read and no other, and the node image is pinned by digest
 * to the kind release the CI job installs. Running it is the CI job; this keeps it honest when the
 * manifests change.
 */
class KindSmokeTest {

  private static final Path KIND = Path.of("deploy/kind");
  private static final Path K8S = Path.of("deploy/kubernetes");

  @SuppressWarnings("unchecked")
  private static Map<String, Object> map(Object o) {
    return (Map<String, Object>) o;
  }

  @SuppressWarnings("unchecked")
  private static List<Object> list(Object o) {
    return o == null ? List.of() : (List<Object>) o;
  }

  private static String read(Path p) throws IOException {
    return Files.readString(p, StandardCharsets.UTF_8);
  }

  /** Every object in the YAML files under a directory, kustomizations left out, by kind/name. */
  private static Map<String, Map<String, Object>> objects(Path dir) throws IOException {
    Map<String, Map<String, Object>> objects = new LinkedHashMap<>();
    try (Stream<Path> files = Files.walk(dir)) {
      for (Path f : files.filter(p -> p.toString().endsWith(".yaml")).sorted().toList()) {
        String name = f.getFileName().toString();
        if (name.equals("kustomization.yaml") || name.equals("cluster.yaml")) {
          continue;
        }
        for (Object doc : new Yaml().loadAll(read(f))) {
          Map<String, Object> o = map(doc);
          objects.put(o.get("kind") + "/" + map(o.get("metadata")).get("name"), o);
        }
      }
    }
    return objects;
  }

  private static Map<String, Object> podSpec(Map<String, Object> workload) {
    return map(map(map(workload.get("spec")).get("template")).get("spec"));
  }

  private static Map<String, Object> configMap() throws IOException {
    return map(objects(K8S).get("ConfigMap/payflow").get("data"));
  }

  @Test
  void theOverlaysDeployTheBasesWithOnlyTheImageChanged() throws IOException {
    Map<String, Object> base =
        map(
            list(map(new Yaml().load(read(K8S.resolve("image/kustomization.yaml")))).get("images"))
                .getFirst());
    for (String part : List.of("migrate", "app", "simulator")) {
      Map<String, Object> overlay =
          map(new Yaml().load(read(KIND.resolve(part).resolve("kustomization.yaml"))));
      assertThat(overlay.keySet())
          .as("%s changes nothing but the image", part)
          .containsExactlyInAnyOrder("apiVersion", "kind", "resources", "images");
      assertThat(list(overlay.get("resources"))).containsExactly("../../kubernetes/" + part);
      assertThat(list(overlay.get("images")))
          .as("%s runs the image CI built, in place of the base's", part)
          .containsExactly(
              Map.of("name", base.get("newName"), "newName", "payflow", "newTag", "smoke"));
    }
    assertThat(read(KIND.resolve("smoke.sh"))).contains("kind load docker-image payflow:smoke");
  }

  @Test
  void postgresAndKafkaAnswerWhereTheConfigMapPoints() throws IOException {
    Map<String, Object> config = configMap();
    Map<String, Map<String, Object>> deps = objects(KIND);
    URI db = URI.create(((String) config.get("PAYFLOW_DB_URL")).substring("jdbc:".length()));
    URI kafka = URI.create("kafka://" + config.get("PAYFLOW_KAFKA_BOOTSTRAP"));

    Map<String, Integer> wanted = new LinkedHashMap<>();
    wanted.put(db.getHost(), db.getPort());
    wanted.put(kafka.getHost(), kafka.getPort());
    wanted.forEach(
        (host, port) -> {
          Map<String, Object> service = deps.get("Service/" + host);
          assertThat(service).as("a Service named %s", host).isNotNull();
          Map<String, Object> spec = map(service.get("spec"));
          Map<String, Object> servicePort = map(list(spec.get("ports")).getFirst());
          assertThat(servicePort.get("port")).as("%s's port", host).isEqualTo(port);
          Map<String, Object> workload = deps.get("Deployment/" + host);
          assertThat(workload).as("a Deployment named %s", host).isNotNull();
          Map<String, Object> labels =
              map(
                  map(map(map(workload.get("spec")).get("template")).get("metadata"))
                      .get("labels"));
          assertThat(labels)
              .as("%s's Service selects its pods", host)
              .containsAllEntriesOf(map(spec.get("selector")));
          Map<String, Object> container = map(list(podSpec(workload).get("containers")).getFirst());
          assertThat(list(container.get("ports")))
              .as("%s's container listens on the Service's target port", host)
              .anySatisfy(
                  p -> assertThat(map(p).get("name")).isEqualTo(servicePort.get("targetPort")));
        });

    // Redpanda tells clients to come back to the address the ConfigMap gives them.
    Map<String, Object> redpanda =
        map(list(podSpec(deps.get("Deployment/" + kafka.getHost())).get("containers")).getFirst());
    assertThat(list(redpanda.get("args")))
        .contains("--advertise-kafka-addr=internal://" + config.get("PAYFLOW_KAFKA_BOOTSTRAP"));

    // Postgres makes the database and user the service connects as, with the Secret's password.
    Map<String, Object> postgres =
        map(list(podSpec(deps.get("Deployment/" + db.getHost())).get("containers")).getFirst());
    Map<String, Object> env = new LinkedHashMap<>();
    for (Object e : list(postgres.get("env"))) {
      env.put((String) map(e).get("name"), map(e).getOrDefault("value", map(e).get("valueFrom")));
    }
    assertThat(env)
        .containsEntry("POSTGRES_DB", db.getPath().substring(1))
        .containsEntry("POSTGRES_USER", config.get("PAYFLOW_DB_USER"))
        .containsEntry(
            "POSTGRES_PASSWORD",
            Map.of("secretKeyRef", Map.of("name", "payflow", "key", "PAYFLOW_DB_PASSWORD")));
  }

  /** The keys every secretKeyRef under a directory reads from the Secret "payflow". */
  private static Set<String> secretKeyRefs(Path dir) throws IOException {
    Set<String> keys = new TreeSet<>();
    Matcher m = Pattern.compile("secretKeyRef:\\s+name: payflow\\s+key: ([A-Z0-9_]+)").matcher("");
    try (Stream<Path> files = Files.walk(dir)) {
      for (Path f : files.filter(p -> p.toString().endsWith(".yaml")).toList()) {
        m.reset(read(f));
        while (m.find()) {
          keys.add(m.group(1));
        }
      }
    }
    return keys;
  }

  @Test
  void theSecretHasEveryKeyThatIsReadAndNoOther() throws IOException {
    Set<String> literals = new TreeSet<>();
    Matcher m =
        Pattern.compile("--from-literal=([A-Z0-9_]+)=").matcher(read(KIND.resolve("smoke.sh")));
    while (m.find()) {
      literals.add(m.group(1));
    }

    Set<String> needed = new TreeSet<>(secretKeyRefs(K8S));
    needed.addAll(secretKeyRefs(KIND));
    // Each provider the ConfigMap points at is called with its API key.
    for (String k : configMap().keySet()) {
      if (k.startsWith("PAYFLOW_DEPENDENCIES_") && k.endsWith("_BASE_URL")) {
        needed.add(k.replace("_BASE_URL", "_API_KEY"));
      }
    }
    // The keys the service must share across instances, and the ones the checks sign in with.
    needed.addAll(
        List.of(
            "PAYFLOW_API_KEYS",
            "PAYFLOW_OPERATOR_KEYS",
            "PAYFLOW_CURSOR_SECRETS",
            "PAYFLOW_SECRET_KEYS"));
    assertThat(literals).isEqualTo(needed);
  }

  @Test
  void theNodeImageIsPinnedToTheKindReleaseCiInstalls() throws IOException {
    String smoke = read(KIND.resolve("smoke.sh"));
    Matcher pinned =
        Pattern.compile(
                "(?m)^# kind (v[0-9.]+)'s own node image for Kubernetes ([0-9.]+), by digest")
            .matcher(smoke);
    assertThat(pinned.find()).as("smoke.sh says which kind release its node image is").isTrue();
    assertThat(smoke)
        .as("smoke.sh pins the node image by digest")
        .containsPattern(
            "(?m)^NODE_IMAGE=kindest/node:v"
                + Pattern.quote(pinned.group(2))
                + "@sha256:[0-9a-f]{64}$");

    String ci = read(Path.of(".github/workflows/ci.yml"));
    assertThat(ci)
        .contains("https://kind.sigs.k8s.io/dl/" + pinned.group(1) + "/kind-linux-amd64")
        .contains("https://dl.k8s.io/release/v" + pinned.group(2) + "/bin/linux/amd64/kubectl")
        .contains("run: deploy/kind/smoke.sh");
  }
}
