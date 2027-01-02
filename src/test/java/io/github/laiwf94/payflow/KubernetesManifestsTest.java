package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.gateway.DependencyProperties;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.yaml.snakeyaml.Yaml;

/**
 * deploy/kubernetes against the service it deploys: the variables it sets are ones the service
 * reads, the probes and ports are the service's, the Service and the PodDisruptionBudget select the
 * API pods and nothing else, a rollout never drops below the replica count, every pod runs
 * hardened, and the image is the build's version. Schema validity is CI's {@code kubernetes} job
 * (kubeconform on what kustomize renders).
 */
class KubernetesManifestsTest {

  private static final Path ROOT = Path.of("deploy/kubernetes");

  /** Spring's default for spring.lifecycle.timeout-per-shutdown-phase, which payflow keeps. */
  private static final Duration SHUTDOWN_PHASE = Duration.ofSeconds(30);

  @SuppressWarnings("unchecked")
  private static Map<String, Object> map(Object o) {
    return (Map<String, Object>) o;
  }

  @SuppressWarnings("unchecked")
  private static List<Object> list(Object o) {
    return o == null ? List.of() : (List<Object>) o;
  }

  /** Every object in deploy/kubernetes, by kind/name, and every kustomization by directory. */
  private record Manifests(
      Map<String, Map<String, Object>> objects, Map<Path, Map<String, Object>> kustomizations) {

    Map<String, Object> get(String kind, String name) {
      Map<String, Object> o = objects.get(kind + "/" + name);
      assertThat(o).as("%s/%s in deploy/kubernetes", kind, name).isNotNull();
      return o;
    }

    List<Map<String, Object>> podSpecs() {
      List<Map<String, Object>> specs = new ArrayList<>();
      objects.forEach(
          (id, o) -> {
            if (id.startsWith("Deployment/") || id.startsWith("Job/")) {
              specs.add(podSpec(o));
            }
          });
      return specs;
    }
  }

  private static Manifests load() throws IOException {
    Map<String, Map<String, Object>> objects = new LinkedHashMap<>();
    Map<Path, Map<String, Object>> kustomizations = new LinkedHashMap<>();
    try (Stream<Path> files = Files.walk(ROOT)) {
      for (Path f : files.filter(p -> p.toString().endsWith(".yaml")).sorted().toList()) {
        for (Object doc : new Yaml().loadAll(Files.readString(f, StandardCharsets.UTF_8))) {
          Map<String, Object> o = map(doc);
          if (f.getFileName().toString().equals("kustomization.yaml")) {
            kustomizations.put(f.getParent(), o);
            continue;
          }
          String id = o.get("kind") + "/" + map(o.get("metadata")).get("name");
          assertThat(objects.put(id, o)).as("%s defined once", id).isNull();
        }
      }
    }
    return new Manifests(objects, kustomizations);
  }

  private static Map<String, Object> podSpec(Map<String, Object> workload) {
    return map(map(map(workload.get("spec")).get("template")).get("spec"));
  }

  private static Map<String, Object> podLabels(Map<String, Object> workload) {
    return map(map(map(map(workload.get("spec")).get("template")).get("metadata")).get("labels"));
  }

  private static Map<String, Object> container(Map<String, Object> workload) {
    List<Object> containers = list(podSpec(workload).get("containers"));
    assertThat(containers).hasSize(1);
    return map(containers.getFirst());
  }

  /** The PAYFLOW_* variables application.yml reads through ${...} placeholders. */
  private static Set<String> placeholders() throws IOException {
    String yml =
        Files.readString(Path.of("src/main/resources/application.yml"), StandardCharsets.UTF_8);
    Set<String> vars = new TreeSet<>();
    Matcher m = Pattern.compile("\\$\\{(PAYFLOW_[A-Z0-9_]+)[:}]").matcher(yml);
    while (m.find()) {
      vars.add(m.group(1));
    }
    return vars;
  }

  @Test
  void everyVariableTheManifestsSetIsOneTheServiceReads() throws IOException {
    Manifests k8s = load();
    Set<String> read = placeholders();
    Map<String, String> config = new LinkedHashMap<>();
    map(k8s.get("ConfigMap", "payflow").get("data"))
        .forEach((k, v) -> config.put(k, String.valueOf(v)));

    // Provider addresses bind to payflow.dependencies.* by Spring's relaxed binding rather than a
    // placeholder: bind them the way the service will and compare.
    Map<String, Object> dependencies = new LinkedHashMap<>();
    config.forEach(
        (k, v) -> {
          if (k.startsWith("PAYFLOW_DEPENDENCIES_")) {
            dependencies.put(k, v);
          } else {
            assertThat(read).as("application.yml reads %s", k).contains(k);
          }
        });
    DependencyProperties bound =
        new Binder(
                ConfigurationPropertySources.from(
                    new SystemEnvironmentPropertySource(
                        StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, dependencies)))
            .bind("payflow.dependencies", DependencyProperties.class)
            .get();
    Map<String, String> urls = new LinkedHashMap<>();
    urls.put("PAYFLOW_DEPENDENCIES_PAYMENT_BASE_URL", bound.payment().baseUrl());
    urls.put("PAYFLOW_DEPENDENCIES_SECONDARY_BASE_URL", bound.secondary().baseUrl());
    urls.put("PAYFLOW_DEPENDENCIES_INVENTORY_BASE_URL", bound.inventory().baseUrl());
    urls.put("PAYFLOW_DEPENDENCIES_SHIPPING_BASE_URL", bound.shipping().baseUrl());
    assertThat(urls).isEqualTo(dependencies);

    // The service doesn't migrate; the Job does.
    assertThat(config).containsEntry("PAYFLOW_MIGRATE_ON_START", "false");

    // Variables set on a container one by one, from the ConfigMap, the Secret or inline.
    for (String id : List.of("Job/payflow-migrate", "Deployment/payflow-simulator")) {
      for (Object e : list(container(k8s.objects().get(id)).get("env"))) {
        Map<String, Object> env = map(e);
        assertThat(read)
            .as("application.yml reads %s (%s)", env.get("name"), id)
            .contains((String) env.get("name"));
        Map<String, Object> from = map(env.getOrDefault("valueFrom", Map.of()));
        if (from.containsKey("configMapKeyRef")) {
          assertThat(config).containsKey((String) map(from.get("configMapKeyRef")).get("key"));
        }
      }
    }
  }

  @Test
  void theMigrateJobRunsOnlyTheMigrationWithOnlyTheDatabaseSettings() throws IOException {
    Map<String, Object> job = load().get("Job", "payflow-migrate");
    Map<String, Object> c = container(job);
    assertThat(list(c.get("args"))).containsExactly("migrate");
    assertThat(c).doesNotContainKey("envFrom");
    assertThat(list(c.get("env")))
        .extracting(e -> map(e).get("name"))
        .containsExactlyInAnyOrder("PAYFLOW_DB_URL", "PAYFLOW_DB_USER", "PAYFLOW_DB_PASSWORD");
    assertThat(podSpec(job)).containsEntry("restartPolicy", "Never");
    assertThat(map(job.get("spec")))
        .containsKey("backoffLimit")
        .containsKey("activeDeadlineSeconds");
  }

  @Test
  void theServiceAndTheDisruptionBudgetSelectTheApiPodsAndNothingElse() throws IOException {
    Manifests k8s = load();
    Map<String, Object> api = k8s.get("Deployment", "payflow");
    Map<String, Object> labels = podLabels(api);
    Map<String, Object> selector =
        map(map(map(api.get("spec")).get("selector")).get("matchLabels"));
    Map<String, Object> service =
        map(map(k8s.get("Service", "payflow").get("spec")).get("selector"));
    Map<String, Object> pdb =
        map(
            map(map(k8s.get("PodDisruptionBudget", "payflow").get("spec")).get("selector"))
                .get("matchLabels"));
    for (Map<String, Object> s : List.of(selector, service, pdb)) {
      assertThat(labels).containsAllEntriesOf(s);
    }
    for (String other : List.of("Deployment/payflow-simulator", "Job/payflow-migrate")) {
      Map<String, Object> theirs = podLabels(k8s.objects().get(other));
      for (Map<String, Object> s : List.of(selector, service, pdb)) {
        assertThat(theirs.entrySet().containsAll(s.entrySet()))
            .as("%s is not selected", other)
            .isFalse();
      }
    }
    // The Service sends traffic to the API port, not to management.
    Map<String, Object> port =
        map(list(map(k8s.get("Service", "payflow").get("spec")).get("ports")).getFirst());
    assertThat(port).containsEntry("targetPort", "http");
  }

  /**
   * Threat model T2 (docs/threat-model.md): the operator API and metrics on 8081 are reachable only
   * from pods given the access label, while the merchant API stays open to the cluster. Every rule
   * names its ports, and no pod these manifests run carries the label, so none of them, the fake
   * providers included, can reach the operator API.
   */
  @Test
  void onlyLabelledPodsReachTheManagementPort() throws IOException {
    Manifests k8s = load();
    Map<String, Object> api = k8s.get("Deployment", "payflow");
    Map<String, Object> policy = map(k8s.get("NetworkPolicy", "payflow").get("spec"));
    Map<String, Object> selected = map(map(policy.get("podSelector")).get("matchLabels"));
    assertThat(podLabels(api)).containsAllEntriesOf(selected);
    for (String other : List.of("Deployment/payflow-simulator", "Job/payflow-migrate")) {
      assertThat(podLabels(k8s.objects().get(other)).entrySet().containsAll(selected.entrySet()))
          .as("%s is not selected", other)
          .isFalse();
    }
    assertThat(list(policy.get("policyTypes"))).contains("Ingress");

    Map<String, Object> open = new LinkedHashMap<>();
    Map<String, Object> labelled = new LinkedHashMap<>();
    for (Object r : list(policy.get("ingress"))) {
      Map<String, Object> rule = map(r);
      List<Object> ports = list(rule.get("ports"));
      assertThat(ports).as("every rule names its ports").isNotEmpty();
      for (Object p : ports) {
        String port = (String) map(p).get("port");
        if (rule.get("from") == null) {
          open.put(port, map(p).get("protocol"));
        } else {
          for (Object peer : list(rule.get("from"))) {
            assertThat(map(peer))
                .as("a peer is a pod selector only")
                .containsOnlyKeys("podSelector");
            labelled.putAll(map(map(map(peer).get("podSelector")).get("matchLabels")));
          }
          assertThat(port).isEqualTo("management");
        }
      }
    }
    assertThat(open).as("open to the cluster").containsExactlyEntriesOf(Map.of("http", "TCP"));
    assertThat(labelled)
        .as("who may reach management")
        .containsExactlyEntriesOf(Map.of("payflow.io/management-access", "true"));
    for (String workload : k8s.objects().keySet()) {
      if (workload.startsWith("Deployment/") || workload.startsWith("Job/")) {
        assertThat(podLabels(k8s.objects().get(workload)))
            .as("%s has no management access", workload)
            .doesNotContainKey("payflow.io/management-access");
      }
    }
  }

  /**
   * Threat model T25: the fake providers answer like real ones, so the service the manifests deploy
   * never serves them, whatever the image's default.
   */
  @Test
  void theServiceDoesNotServeTheFakeProviders() throws IOException {
    Map<String, Object> data = map(load().get("ConfigMap", "payflow").get("data"));
    assertThat(data).containsEntry("PAYFLOW_SIMULATOR_ENABLED", "false");
  }

  @Test
  void probesAndPortsAreTheServicesOwn() throws IOException {
    Map<String, Object> api = load().get("Deployment", "payflow");
    Map<String, Object> c = container(api);
    Map<String, Object> ports = new LinkedHashMap<>();
    for (Object p : list(c.get("ports"))) {
      ports.put((String) map(p).get("name"), map(p).get("containerPort"));
    }
    // application.yml's defaults: server.port and management.server.port.
    assertThat(ports).containsExactlyInAnyOrderEntriesOf(Map.of("http", 8080, "management", 8081));
    assertThat(map(map(c.get("startupProbe")).get("httpGet"))).containsEntry("path", "/livez");
    assertThat(map(map(c.get("livenessProbe")).get("httpGet"))).containsEntry("path", "/livez");
    assertThat(map(map(c.get("readinessProbe")).get("httpGet"))).containsEntry("path", "/readyz");
    for (String probe : List.of("startupProbe", "livenessProbe", "readinessProbe")) {
      assertThat(map(map(c.get(probe)).get("httpGet"))).containsEntry("port", "http");
    }
  }

  @Test
  void aRolloutKeepsEveryReplicaServingAndAStoppingPodHasTimeToHandBackItsWork()
      throws IOException {
    Map<String, Object> api = load().get("Deployment", "payflow");
    Map<String, Object> spec = map(api.get("spec"));
    assertThat((Integer) spec.get("replicas")).isGreaterThanOrEqualTo(2);
    assertThat(map(map(spec.get("strategy")).get("rollingUpdate")))
        .containsEntry("maxUnavailable", 0);
    int preStop =
        (Integer)
            map(map(map(map(container(api).get("lifecycle")).get("preStop")).get("sleep")))
                .get("seconds");
    int grace = (Integer) podSpec(api).get("terminationGracePeriodSeconds");
    assertThat(Duration.ofSeconds(grace))
        .as("preStop plus Spring's graceful shutdown phase fit before SIGKILL")
        .isGreaterThan(Duration.ofSeconds(preStop).plus(SHUTDOWN_PHASE));
  }

  /**
   * Kubernetes gives each pod Docker-link variables for every Service in its namespace: for the
   * Service "payflow" on port 80, PAYFLOW_PORT=tcp://10.96.0.12:80 among others. Any of them that
   * the service reads would override its setting with an address, so every pod turns them off.
   */
  @Test
  void noPodGetsServiceLinkVariablesTheServiceWouldRead() throws IOException {
    Manifests k8s = load();
    Set<String> read = placeholders();
    Set<String> clashes = new TreeSet<>();
    k8s.objects()
        .forEach(
            (id, o) -> {
              if (!id.startsWith("Service/")) {
                return;
              }
              String prefix =
                  ((String) map(o.get("metadata")).get("name"))
                      .toUpperCase(Locale.ROOT)
                      .replace('-', '_');
              List<String> injected =
                  new ArrayList<>(List.of(prefix + "_SERVICE_HOST", prefix + "_PORT"));
              for (Object p : list(map(o.get("spec")).get("ports"))) {
                Map<String, Object> port = map(p);
                String tcp = prefix + "_PORT_" + port.get("port") + "_TCP";
                injected.addAll(List.of(tcp, tcp + "_PROTO", tcp + "_PORT", tcp + "_ADDR"));
                if (port.get("name") != null) {
                  injected.add(
                      prefix
                          + "_SERVICE_PORT_"
                          + ((String) port.get("name")).toUpperCase(Locale.ROOT).replace('-', '_'));
                }
              }
              injected.stream().filter(read::contains).forEach(clashes::add);
            });
    assertThat(clashes)
        .as("the Service payflow's link variables include PAYFLOW_PORT")
        .contains("PAYFLOW_PORT");
    for (Map<String, Object> pod : k8s.podSpecs()) {
      assertThat(pod)
          .as("a pod that would get %s turns service links off", clashes)
          .containsEntry("enableServiceLinks", false);
    }
  }

  @Test
  void everyPodRunsHardenedWithItsMemoryReserved() throws IOException {
    for (Map<String, Object> pod : load().podSpecs()) {
      assertThat(pod).containsEntry("automountServiceAccountToken", false);
      assertThat(map(pod.get("securityContext")))
          .containsEntry("runAsNonRoot", true)
          // The distroless image's nonroot user.
          .containsEntry("runAsUser", 65532);
      for (Object o : list(pod.get("containers"))) {
        Map<String, Object> c = map(o);
        assertThat(c).containsEntry("image", "payflow");
        Map<String, Object> sc = map(c.get("securityContext"));
        assertThat(sc)
            .containsEntry("allowPrivilegeEscalation", false)
            .containsEntry("readOnlyRootFilesystem", true);
        assertThat(list(map(sc.get("capabilities")).get("drop"))).containsExactly("ALL");
        // With a read-only root, Tomcat's work directory needs a volume.
        assertThat(list(c.get("volumeMounts")))
            .extracting(m -> map(m).get("mountPath"))
            .contains("/tmp");
        Map<String, Object> resources = map(c.get("resources"));
        Map<String, Object> requests = map(resources.get("requests"));
        assertThat(requests).containsKey("cpu");
        assertThat(requests.get("memory"))
            .as("%s: memory request equals its limit", c.get("name"))
            .isEqualTo(map(resources.get("limits")).get("memory"));
      }
    }
  }

  @Test
  void eachKustomizationListsEveryFileBesideItAndTheImageIsTheBuildsVersion() throws IOException {
    Manifests k8s = load();
    for (var e : k8s.kustomizations().entrySet()) {
      Set<Object> listed = new TreeSet<>();
      listed.addAll(list(e.getValue().get("resources")));
      try (Stream<Path> files = Files.list(e.getKey())) {
        for (Path f : files.toList()) {
          String name = f.getFileName().toString();
          if (name.endsWith(".yaml") && !name.equals("kustomization.yaml")) {
            assertThat(listed).as("%s lists %s", e.getKey(), name).contains(name);
          }
        }
      }
    }
    for (String part : List.of("migrate", "app", "simulator")) {
      assertThat(list(k8s.kustomizations().get(ROOT.resolve(part)).get("components")))
          .as("%s takes its image from image/", part)
          .contains("../image");
    }
    Map<String, Object> image =
        map(list(k8s.kustomizations().get(ROOT.resolve("image")).get("images")).getFirst());
    assertThat(image)
        .containsEntry("name", "payflow")
        .containsEntry("newName", "ghcr.io/laiwf94/payflow")
        .containsEntry("newTag", System.getProperty("payflow.version").replace("-SNAPSHOT", ""));
  }
}
