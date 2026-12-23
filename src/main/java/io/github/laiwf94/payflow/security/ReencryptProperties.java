package io.github.laiwf94.payflow.security;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The re-encryption job ({@code payflow.reencrypt.*}); see {@link FieldReencryptor}.
 *
 * @param enabled run the job in the background
 * @param batchSize values resealed per transaction
 * @param interval wait between passes
 * @param batchesPerPass most batches per store in one pass, so a large backlog is worked off in
 *     steps
 */
@ConfigurationProperties("payflow.reencrypt")
public record ReencryptProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("500") int batchSize,
    @DefaultValue("1m") Duration interval,
    @DefaultValue("100") int batchesPerPass) {

  public ReencryptProperties {
    if (batchSize < 1 || batchSize > 10_000) {
      throw new IllegalArgumentException("reencrypt batch size must be 1-10000");
    }
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("reencrypt interval must be at least 1 ms");
    }
    if (batchesPerPass < 1) {
      throw new IllegalArgumentException("reencrypt batches per pass must be at least 1");
    }
  }
}
