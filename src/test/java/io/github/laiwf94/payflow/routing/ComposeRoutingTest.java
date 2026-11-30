package io.github.laiwf94.payflow.routing;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.yaml.snakeyaml.Yaml;

/**
 * The routing rule the compose stack's {@code app} service sets through environment variables binds
 * to what examples/demo.sh expects: card tenders in pounds go to the second provider, and every
 * other tender, including every tender the other examples send, to the first.
 */
class ComposeRoutingTest {

  private static Router composeRouter() throws IOException {
    String compose = Files.readString(Path.of("docker-compose.yml"), StandardCharsets.UTF_8);
    Map<String, Object> root = new Yaml().load(compose);
    @SuppressWarnings("unchecked")
    Map<String, Object> services = (Map<String, Object>) root.get("services");
    @SuppressWarnings("unchecked")
    Map<String, Object> app = (Map<String, Object>) services.get("app");
    @SuppressWarnings("unchecked")
    Map<String, Object> env = (Map<String, Object>) app.get("environment");
    Map<String, Object> routing = new LinkedHashMap<>();
    env.forEach(
        (k, v) -> {
          if (k.startsWith("PAYFLOW_ROUTING_")) {
            routing.put(k, String.valueOf(v));
          }
        });
    assertThat(routing).as("the compose stack sets a routing rule").isNotEmpty();
    Binder binder =
        new Binder(
            ConfigurationPropertySources.from(
                new SystemEnvironmentPropertySource(
                    StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, routing)));
    RoutingProperties props =
        binder
            .bind("payflow.routing", RoutingProperties.class)
            .orElseGet(() -> new RoutingProperties("primary", List.of()));
    return new Router(props, Set.of("primary", "secondary"), new SimpleMeterRegistry());
  }

  @Test
  void poundCardsGoToTheSecondProviderAndEverythingElseToTheFirst() throws IOException {
    Router r = composeRouter();

    assertThat(r.size()).isEqualTo(1);
    assertThat(r.route("acme", "GBP", "pm_card_ok"))
        .isEqualTo(new RoutingDecision("secondary", "gbp-cards"));
    assertThat(r.route("globex", "GBP", "pm_card_declined"))
        .isEqualTo(new RoutingDecision("secondary", "gbp-cards"));
    assertThat(r.route("acme", "GBP", "pm_giftcard_ok"))
        .as("the demo's gift card stays at the first provider")
        .isEqualTo(new RoutingDecision("primary", Router.DEFAULT_RULE));
    for (String merchant : new String[] {"acme", "globex"}) {
      assertThat(r.route(merchant, "EUR", "pm_card_ok"))
          .as("the euro cards of demo.sh, holds.sh and rolling-restart.py are unchanged")
          .isEqualTo(new RoutingDecision("primary", Router.DEFAULT_RULE));
    }
  }
}
