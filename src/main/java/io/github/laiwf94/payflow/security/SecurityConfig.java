package io.github.laiwf94.payflow.security;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import tools.jackson.databind.ObjectMapper;

/**
 * API key authentication and per-merchant rate limits for the merchant API, and the box that seals
 * stored secrets.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({RateLimitProperties.class, ApiKeyCacheProperties.class})
public class SecurityConfig {

  private static final Logger log = LoggerFactory.getLogger(SecurityConfig.class);

  /** After the request id and trace filters, before anything can refuse a request. */
  public static final int HEADERS_ORDER = Ordered.HIGHEST_PRECEDENCE + 5;

  /** Runs right after the request id filter, before anything reads the body. */
  public static final int AUTH_ORDER = Ordered.HIGHEST_PRECEDENCE + 10;

  /** Right after authentication, before the body limit and idempotency keys. */
  public static final int RATE_LIMIT_ORDER = AUTH_ORDER + 5;

  /**
   * The merchant keys in the database, after importing any in {@code PAYFLOW_API_KEYS} that aren't
   * there yet. Starting with no live key at all fails, unless the operator API is configured to
   * create one: otherwise nothing could ever get past authentication.
   */
  @Bean
  MerchantKeys merchantKeys(
      ApiKeyStore store,
      Clock clock,
      ApiKeyCacheProperties cache,
      MeterRegistry meters,
      @Value("${payflow.api-keys:}") String spec,
      @Value("${payflow.operator-keys:}") String operatorKeys) {
    if (!spec.isBlank()) {
      ApiKeyStore.Imported imported = store.importKeys(ApiKeys.parse(spec), clock.instant());
      if (imported.added() > 0) {
        log.info(
            "imported {} merchant API keys from PAYFLOW_API_KEYS; keys now live in the database,"
                + " and the variable can be removed once every instance has started",
            imported.added());
      }
    }
    MerchantKeys keys = new MerchantKeys(store, clock, cache.lastUsedEvery(), meters);
    if (keys.size() == 0) {
      if (operatorKeys.isBlank()) {
        throw new IllegalArgumentException(
            "no merchant API keys: set PAYFLOW_API_KEYS (run 'payflow keygen <merchant>'), or set"
                + " PAYFLOW_OPERATOR_KEYS and create one with POST /ops/api-keys");
      }
      log.warn("no merchant API keys yet: create one with POST /ops/api-keys");
    }
    return keys;
  }

  @Bean(destroyMethod = "close")
  MerchantKeysRefresher merchantKeysRefresher(MerchantKeys keys, ApiKeyCacheProperties cache) {
    return new MerchantKeysRefresher(keys, cache.ttl());
  }

  /** Seals stored secrets; see {@link SecretBox} for the format of {@code payflow.secret-keys}. */
  @Bean
  SecretBox secretBox(@Value("${payflow.secret-keys:}") String keys) {
    return SecretBox.of(keys);
  }

  /** Encrypts single fields, such as an order's address, with the same keys. */
  @Bean
  FieldCipher fieldCipher(SecretBox box) {
    return new FieldCipher(box);
  }

  /**
   * The cache, sniffing and framing headers, on every response of the API port: the merchant API,
   * the probes, the spec and the 404 for a path that doesn't exist. Before authentication, so a 401
   * has them too.
   */
  @Bean
  FilterRegistrationBean<ResponseHeaders> responseHeaders() {
    FilterRegistrationBean<ResponseHeaders> reg =
        new FilterRegistrationBean<>(new ResponseHeaders());
    reg.addUrlPatterns("/*");
    reg.setOrder(HEADERS_ORDER);
    return reg;
  }

  @Bean
  FilterRegistrationBean<ApiKeyFilter> apiKeyFilter(MerchantKeys keys, ObjectMapper json) {
    FilterRegistrationBean<ApiKeyFilter> reg =
        new FilterRegistrationBean<>(new ApiKeyFilter(keys, json));
    reg.addUrlPatterns("/v1/*");
    reg.setOrder(AUTH_ORDER);
    return reg;
  }

  /**
   * Overrides may name any merchant that has or had a key. Taking {@code loaded} orders this after
   * the import, so merchants only {@code PAYFLOW_API_KEYS} named are already in the table.
   */
  @Bean
  RateLimiter rateLimiter(RateLimitProperties props, ApiKeyStore store, MerchantKeys loaded) {
    return new RateLimiter(props.defaults(), props.overrides(store.merchants()), System::nanoTime);
  }

  @Bean
  FilterRegistrationBean<RateLimitFilter> rateLimitFilter(
      RateLimitProperties props, RateLimiter limiter, ObjectMapper json, MeterRegistry meters) {
    FilterRegistrationBean<RateLimitFilter> reg =
        new FilterRegistrationBean<>(new RateLimitFilter(limiter, json, meters));
    reg.addUrlPatterns("/v1/*");
    reg.setOrder(RATE_LIMIT_ORDER);
    reg.setEnabled(props.enabled());
    return reg;
  }
}
