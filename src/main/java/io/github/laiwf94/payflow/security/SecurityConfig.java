package io.github.laiwf94.payflow.security;

import io.micrometer.core.instrument.MeterRegistry;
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
@EnableConfigurationProperties(RateLimitProperties.class)
public class SecurityConfig {

  /** Runs right after the request id filter, before anything reads the body. */
  public static final int AUTH_ORDER = Ordered.HIGHEST_PRECEDENCE + 10;

  /** Right after authentication, before the body limit and idempotency keys. */
  public static final int RATE_LIMIT_ORDER = AUTH_ORDER + 5;

  @Bean
  ApiKeys apiKeys(@Value("${payflow.api-keys:}") String spec) {
    return ApiKeys.parse(spec);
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

  @Bean
  FilterRegistrationBean<ApiKeyFilter> apiKeyFilter(ApiKeys keys, ObjectMapper json) {
    FilterRegistrationBean<ApiKeyFilter> reg =
        new FilterRegistrationBean<>(new ApiKeyFilter(keys, json));
    reg.addUrlPatterns("/v1/*");
    reg.setOrder(AUTH_ORDER);
    return reg;
  }

  @Bean
  RateLimiter rateLimiter(RateLimitProperties props, ApiKeys keys) {
    return new RateLimiter(props.defaults(), props.overrides(keys), System::nanoTime);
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
