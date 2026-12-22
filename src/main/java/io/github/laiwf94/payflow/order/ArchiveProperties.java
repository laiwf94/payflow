package io.github.laiwf94.payflow.order;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Archiving finished orders ({@code payflow.archive.*}); see {@link OrderArchiver}.
 *
 * @param enabled run the archiver in the background
 * @param after how long an order must have been finished and unchanged before it is archived; a
 *     refund settling or a redaction counts as a change
 * @param batchSize orders moved per transaction
 * @param interval wait between rounds; a round moves batches until one comes back short or it has
 *     moved {@code batchesPerRound} of them
 * @param batchesPerRound most batches in one round, so a large backlog is worked off in steps
 */
@ConfigurationProperties("payflow.archive")
public record ArchiveProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("30d") Duration after,
    @DefaultValue("500") int batchSize,
    @DefaultValue("1m") Duration interval,
    @DefaultValue("100") int batchesPerRound) {

  public ArchiveProperties {
    if (after.isNegative()) {
      throw new IllegalArgumentException("archive after must not be negative");
    }
    if (batchSize < 1 || batchSize > 10_000) {
      throw new IllegalArgumentException("archive batch size must be 1-10000");
    }
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("archive interval must be at least 1 ms");
    }
    if (batchesPerRound < 1) {
      throw new IllegalArgumentException("archive batches per round must be at least 1");
    }
  }
}
