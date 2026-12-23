package io.github.laiwf94.payflow.security;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The merchant API's rate limit ({@code payflow.rate-limit.*}); see {@link RateLimiter}.
 *
 * @param enabled whether requests are limited at all
 * @param rate requests a second each merchant may make, on average, to one instance; the default of
 *     50 is about a quarter of the orders a 4-vCPU instance completes a second, so one merchant at
 *     its limit leaves room for the others (docs/DESIGN.md, "A noisy neighbour")
 * @param burst requests a merchant may make at once after being idle; the default is one second's
 *     worth
 * @param merchants limits for particular merchants, by merchant id; a missing rate or burst is the
 *     default one
 */
@ConfigurationProperties("payflow.rate-limit")
public record RateLimitProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("50") double rate,
    @DefaultValue("50") int burst,
    Map<String, Merchant> merchants) {

  /** A merchant's own limit; either part may be left out. */
  public record Merchant(Double rate, Integer burst) {}

  public RateLimitProperties {
    merchants = merchants == null ? Map.of() : Map.copyOf(merchants);
  }

  /** The default limit. */
  public RateLimiter.Limit defaults() {
    return new RateLimiter.Limit(rate, burst);
  }

  /**
   * Each merchant's own limit, checked against the merchants that have (or had) an API key.
   *
   * @throws IllegalArgumentException for a merchant without a key, or a rate or burst out of range
   */
  public Map<String, RateLimiter.Limit> overrides(Set<String> keyed) {
    Map<String, RateLimiter.Limit> out = new TreeMap<>();
    merchants.forEach(
        (id, m) -> {
          if (!keyed.contains(id)) {
            throw new IllegalArgumentException(
                "payflow.rate-limit.merchants." + id + " names a merchant with no API key");
          }
          out.put(
              id,
              new RateLimiter.Limit(
                  m.rate() == null ? rate : m.rate(), m.burst() == null ? burst : m.burst()));
        });
    return out;
  }
}
