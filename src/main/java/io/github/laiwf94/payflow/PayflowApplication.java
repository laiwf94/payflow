package io.github.laiwf94.payflow;

import io.github.laiwf94.payflow.schema.MigrateApplication;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.sim.SimulatorApplication;
import java.util.Arrays;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationExcludeFilter;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.context.TypeExcludeFilter;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;

/**
 * Payment orchestration service: turns an order into inventory, payment and shipping calls.
 *
 * <p>{@code payflow simulator [args]} runs only the fake providers, as their own process. {@code
 * payflow keygen <merchant>} prints a new API key and the {@code PAYFLOW_API_KEYS} entry for it,
 * which is imported into the database on the next start; on a running instance, an operator creates
 * keys with {@code POST /ops/api-keys} instead. {@code payflow migrate [args]} applies the database
 * migrations and exits, for a deploy step that runs before instances that don't migrate ({@code
 * PAYFLOW_MIGRATE_ON_START=false}).
 */
@SpringBootConfiguration
@EnableAutoConfiguration
// @SpringBootApplication's scan, less the operator API's web package: those beans belong to the
// management server's context (OpsContextConfiguration), and scanning them here would map the
// operator API on the public port.
@ComponentScan(
    excludeFilters = {
      @ComponentScan.Filter(type = FilterType.CUSTOM, classes = TypeExcludeFilter.class),
      @ComponentScan.Filter(
          type = FilterType.CUSTOM,
          classes = AutoConfigurationExcludeFilter.class),
      @ComponentScan.Filter(
          type = FilterType.REGEX,
          pattern = "io\\.github\\.laiwf94\\.payflow\\.ops\\.web\\..*")
    })
public class PayflowApplication {

  public static void main(String[] args) {
    if (args.length == 2 && args[0].equals("keygen")) {
      System.out.print(keygen(args[1]));
      return;
    }
    if (args.length > 0 && args[0].equals("migrate")) {
      // An exception ends main with status 1; Spring has already logged why.
      MigrateApplication.run(Arrays.copyOfRange(args, 1, args.length));
      return;
    }
    if (args.length > 0 && args[0].equals("simulator")) {
      SimulatorApplication.start(Arrays.copyOfRange(args, 1, args.length));
      return;
    }
    start(args);
  }

  /** The key goes to the merchant; only the hash goes into configuration. */
  static String keygen(String merchant) {
    String key = ApiKeys.generate();
    // Validates the merchant id the same way startup will.
    ApiKeys.parse(merchant + ":" + ApiKeys.hash(key));
    return "key:  "
        + key
        + "\nPAYFLOW_API_KEYS entry: "
        + merchant
        + ":"
        + ApiKeys.hash(key)
        + "\n";
  }

  static ConfigurableApplicationContext start(String... args) {
    return SpringApplication.run(PayflowApplication.class, args);
  }
}
