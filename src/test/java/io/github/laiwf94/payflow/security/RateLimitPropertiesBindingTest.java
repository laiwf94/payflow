package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * How {@code payflow.rate-limit.*} binds from environment variables, as an operator sets it. The
 * per-merchant limits are a map, and Spring Boot maps a map entry only from the environment name
 * with the dashes dropped ({@code PAYFLOW_RATELIMIT_MERCHANTS_<ID>_RATE}); the documentation names
 * that form (#87).
 */
class RateLimitPropertiesBindingTest {

  private static RateLimitProperties bind(Map<String, Object> variables) {
    StandardEnvironment env = new StandardEnvironment();
    env.getPropertySources()
        .replace(
            StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
            new SystemEnvironmentPropertySource(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, variables));
    return Binder.get(env).bindOrCreate("payflow.rate-limit", RateLimitProperties.class);
  }

  @Test
  void theDocumentedVariablesSetOneMerchantsLimit() {
    RateLimitProperties props =
        bind(
            Map.of(
                "PAYFLOW_RATELIMIT_MERCHANTS_ACME_RATE", "5",
                "PAYFLOW_RATELIMIT_MERCHANTS_ACME_BURST", "7",
                "PAYFLOW_RATELIMIT_MERCHANTS_GLOBEX_BURST", "3"));
    assertThat(props.merchants())
        .isEqualTo(
            Map.of(
                "acme", new RateLimitProperties.Merchant(5.0, 7),
                "globex", new RateLimitProperties.Merchant(null, 3)));
  }

  @Test
  void theFormWithTheDashAsAnUnderscoreIsNotAMerchantLimit() {
    // What the docs used to say. Boot reads it as merchants.limit.merchants..., or not at all;
    // either way acme keeps the default, so the docs must not name it.
    RateLimitProperties props =
        bind(
            Map.of(
                "PAYFLOW_RATE_LIMIT_MERCHANTS_ACME_RATE", "5",
                "PAYFLOW_RATE_LIMIT_MERCHANTS_ACME_BURST", "7"));
    assertThat(props.merchants()).doesNotContainKey("acme");
  }

  @Test
  void theDefaultsBindFromTheirPlainVariables() {
    RateLimitProperties props =
        bind(Map.of("PAYFLOW_RATE_LIMIT_RATE", "20", "PAYFLOW_RATE_LIMIT_BURST", "30"));
    assertThat(props.defaults()).isEqualTo(new RateLimiter.Limit(20, 30));
    assertThat(bind(Map.of()).merchants()).isEmpty();
  }
}
