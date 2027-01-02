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
        if (name.equals("kustomization.yaml") || name.endsWith("cluster.yaml")) {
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

  @SuppressWarnings("unchecked")
  private static Map<String, Object> ciJob(String name) throws IOException {
    Map<String, Object> ci = map(new Yaml().load(read(Path.of(".github/workflows/ci.yml"))));
    Map<String, Object> job = map(map(ci.get("jobs")).get(name));
    assertThat(job).as("ci.yml has a %s job", name).isNotNull();
    return job;
  }

  @Test
  void theRollingUpgradeJobUsesTheKindJobsPinsAndTheHistory() throws IOException {
    Map<String, Object> kind = ciJob("kind");
    Map<String, Object> upgrade = ciJob("rolling-upgrade");
    Map<String, Object> kindEnv = map(kind.get("env"));
    Map<String, Object> upgradeEnv = map(upgrade.get("env"));
    for (String key : List.of("KIND", "KIND_SHA256", "KUBECTL", "KUBECTL_SHA256")) {
      assertThat(upgradeEnv.get(key))
          .as("%s as the kind job pins it", key)
          .isEqualTo(kindEnv.get(key));
    }
    // k6 by release and checksum, and the tarball's own directory named after the same release.
    Matcher k6 =
        Pattern.compile(
                "https://github\\.com/grafana/k6/releases/download/(v[0-9.]+)/k6-(v[0-9.]+)-linux-amd64\\.tar\\.gz")
            .matcher((String) upgradeEnv.get("K6"));
    assertThat(k6.matches()).as("k6 comes from a grafana/k6 release").isTrue();
    assertThat(k6.group(2)).isEqualTo(k6.group(1));
    assertThat((String) upgradeEnv.get("K6_SHA256")).matches("[0-9a-f]{64}");

    List<Object> steps = list(upgrade.get("steps"));
    Map<String, Object> checkout = map(steps.getFirst());
    assertThat(checkout.get("uses")).isEqualTo("actions/checkout@v4");
    assertThat(map(checkout.get("with")).get("fetch-depth"))
        .as("previous-image.sh needs the parent commit and the tags")
        .isEqualTo(0);
    List<Object> runs = steps.stream().map(step -> map(step).get("run")).toList();
    assertThat(runs).contains("docker build -t payflow:smoke .", "deploy/kind/rolling-upgrade.sh");
    String install = (String) runs.get(1);
    assertThat(install)
        .contains("echo \"$KIND_SHA256  $RUNNER_TEMP/bin/kind\" | sha256sum -c -")
        .contains("echo \"$KUBECTL_SHA256  $RUNNER_TEMP/bin/kubectl\" | sha256sum -c -")
        .contains("echo \"$K6_SHA256  $RUNNER_TEMP/k6.tar.gz\" | sha256sum -c -")
        .contains("k6-" + k6.group(1) + "-linux-amd64/k6");
    // The kind job's shellcheck covers the script.
    assertThat(list(kind.get("steps")))
        .extracting(step -> map(step).get("run"))
        .contains("shellcheck deploy/kind/*.sh");
  }

  @Test
  void theRollingUpgradeSignsInWithTheKeysItHandsSmokeSh() throws IOException {
    String smoke = read(KIND.resolve("smoke.sh"));
    String upgrade = read(KIND.resolve("rolling-upgrade.sh"));
    assertThat(smoke)
        .contains("api_key=${SMOKE_API_KEY:-")
        .contains("sim_key=${SMOKE_SIM_KEY:-")
        .contains("PAYFLOW_API_KEYS=\"smoke:$(keyhash \"$api_key\")\"")
        .contains("PAYFLOW_SIMULATOR_KEY=\"$sim_key\"");
    assertThat(upgrade)
        .contains("SMOKE_API_KEY=$api_key SMOKE_SIM_KEY=$sim_key PAYFLOW_IMAGE=$previous")
        .contains("\"$HERE/smoke.sh\"")
        // Its NodePort selects the pods the Deployment rolls, and the rollout is to this commit.
        .contains("k set image deployment/payflow payflow=payflow:next")
        .contains("kind load docker-image payflow:next");
    Map<String, Object> deployment = objects(K8S).get("Deployment/payflow");
    Map<String, Object> selector =
        map(map(map(deployment.get("spec")).get("selector")).get("matchLabels"));
    Matcher service =
        Pattern.compile("(?s)name: payflow-upgrade.*?selector:\\n((?:    \\S[^\\n]*\\n)+)")
            .matcher(upgrade);
    assertThat(service.find()).as("rolling-upgrade.sh declares its NodePort Service").isTrue();
    assertThat(map(new Yaml().load(service.group(1).stripIndent()))).isEqualTo(selector);
    assertThat(map(list(podSpec(deployment).get("containers")).getFirst()).get("name"))
        .isEqualTo("payflow");
  }

  @Test
  void eachScriptCreatesTheClusterItsConfigNames() throws IOException {
    Map<String, Object> smokeCluster = map(new Yaml().load(read(KIND.resolve("cluster.yaml"))));
    assertThat(read(KIND.resolve("smoke.sh")))
        .contains("CLUSTER=${CLUSTER:-" + smokeCluster.get("name") + "}")
        .contains("CLUSTER_CONFIG=${CLUSTER_CONFIG:-$HERE/cluster.yaml}");
    Map<String, Object> upgradeCluster =
        map(new Yaml().load(read(KIND.resolve("upgrade-cluster.yaml"))));
    assertThat(upgradeCluster.get("kind")).isEqualTo("Cluster");
    assertThat(read(KIND.resolve("rolling-upgrade.sh")))
        .contains("\nCLUSTER=" + upgradeCluster.get("name") + "\n")
        .contains("CLUSTER=$CLUSTER CLUSTER_CONFIG=\"$HERE/upgrade-cluster.yaml\"")
        .contains("docker inspect \"$CLUSTER-worker\"");
    // A worker besides the two API pods' node, so the rollout's surge pod is never left Pending.
    assertThat(list(upgradeCluster.get("nodes")))
        .extracting(n -> map(n).get("role"))
        .containsExactly("control-plane", "worker", "worker");
  }

  @Test
  void theLoadRetriesUnderTheSameKeyAndFailsOnAnyFailedOrder() throws IOException {
    String load = read(KIND.resolve("rolling-upgrade.js"));
    assertThat(load)
        .contains("'Idempotency-Key': ref")
        .contains("merchant_reference: ref")
        .contains("failed_orders: ['count==0']")
        .contains("return res.json('code') === 'idempotency_key_in_use';");
    // The script reads back exactly the summary metrics the load defines.
    String upgrade = read(KIND.resolve("rolling-upgrade.sh"));
    for (String metric : List.of("orders_created", "failed_orders", "retried_attempts")) {
      assertThat(load).contains("new Counter('" + metric + "')");
      assertThat(upgrade).contains(".metrics." + metric + ".count");
    }
    assertThat(upgrade).contains("merchant_reference LIKE 'upgrade-$run-%'");
    assertThat(load).contains("const ref = `upgrade-${RUN}-${__VU}-${__ITER}`;");
  }
}
