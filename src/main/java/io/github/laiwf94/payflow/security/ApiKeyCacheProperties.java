package io.github.laiwf94.payflow.security;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * How {@link MerchantKeys} keeps its copy of the merchant API keys ({@code
 * payflow.api-key-cache.*}).
 *
 * @param ttl how often the live keys are reloaded: the longest a key created or revoked on another
 *     instance takes to count here
 * @param lastUsedEvery the least time between two writes of one key's {@code last_used_at}
 */
@ConfigurationProperties("payflow.api-key-cache")
public record ApiKeyCacheProperties(
    @DefaultValue("5s") Duration ttl, @DefaultValue("1m") Duration lastUsedEvery) {

  public ApiKeyCacheProperties {
    if (ttl.toMillis() < 1 || lastUsedEvery.isNegative()) {
      throw new IllegalArgumentException(
          "payflow.api-key-cache.ttl must be at least 1 ms and last-used-every can't be negative");
    }
  }
}
