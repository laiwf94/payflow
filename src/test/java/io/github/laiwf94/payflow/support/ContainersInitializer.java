package io.github.laiwf94.payflow.support;

import java.util.Map;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.CommandLinePropertySource;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;

/**
 * Points every Spring context started in tests at the shared containers. Registered in {@code
 * META-INF/spring.factories}, so it runs before any bean exists.
 *
 * <p>Not {@code @ServiceConnection} beans: a container bean belongs to its context, and closing one
 * context (after {@code @DirtiesContext}) would stop the containers every other cached context is
 * still using.
 *
 * <p>Arguments on the command line still win, so a test that starts the application itself can
 * point it at another database on the same server.
 */
public class ContainersInitializer
    implements ApplicationContextInitializer<ConfigurableApplicationContext> {

  @Override
  public void initialize(ConfigurableApplicationContext ctx) {
    MapPropertySource containers =
        new MapPropertySource(
            "testContainers",
            Map.of(
                "spring.datasource.url", Containers.POSTGRES.getJdbcUrl(),
                "spring.datasource.username", Containers.POSTGRES.getUsername(),
                "spring.datasource.password", Containers.POSTGRES.getPassword(),
                "spring.kafka.bootstrap-servers", Containers.REDPANDA.getBootstrapServers()));
    MutablePropertySources sources = ctx.getEnvironment().getPropertySources();
    String args = CommandLinePropertySource.COMMAND_LINE_PROPERTY_SOURCE_NAME;
    if (sources.contains(args)) {
      sources.addAfter(args, containers);
    } else {
      sources.addFirst(containers);
    }
  }
}
