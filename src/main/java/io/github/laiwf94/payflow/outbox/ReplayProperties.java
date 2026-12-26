package io.github.laiwf94.payflow.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Event replay settings ({@code payflow.replay.*}). The replay window itself is {@code
 * payflow.outbox.retention}: published events are kept that long, and a replay may start no
 * earlier.
 *
 * @param enabled run the background replayer on this instance
 * @param pollInterval how often an idle replayer looks for a replay to work on
 * @param lease how long a replayer holds a replay without renewing it; another instance takes over
 *     from the replay's cursor once it runs out. Renewed with every batch, so it must exceed {@code
 *     payflow.outbox.send-timeout}
 * @param defaultRate events a second when a replay names no rate
 * @param maxRate the highest rate a replay may ask for
 * @param settle how long after a replay's end a replayer waits before reading it, so that every
 *     transaction that wrote an event dated inside the range has committed
 */
@ConfigurationProperties("payflow.replay")
public record ReplayProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("1s") Duration pollInterval,
    @DefaultValue("30s") Duration lease,
    @DefaultValue("500") int defaultRate,
    @DefaultValue("5000") int maxRate,
    @DefaultValue("1m") Duration settle) {

  /** The most events read and sent in one batch, whatever the rate. */
  public static final int MAX_BATCH = 500;

  public ReplayProperties {
    if (pollInterval.toMillis() < 1) {
      throw new IllegalArgumentException("replay poll interval must be at least 1 ms");
    }
    if (lease.compareTo(Duration.ofSeconds(1)) < 0) {
      throw new IllegalArgumentException("replay lease must be at least 1s");
    }
    if (maxRate < 1 || maxRate > 100_000) {
      throw new IllegalArgumentException("replay max rate must be 1-100000 events a second");
    }
    if (defaultRate < 1 || defaultRate > maxRate) {
      throw new IllegalArgumentException("replay default rate must be 1 to the max rate");
    }
    if (settle.isNegative()) {
      throw new IllegalArgumentException("replay settle can't be negative");
    }
  }

  /**
   * Events per batch at {@code rate}: about a tenth of a second's worth, so the pace is smooth, and
   * never more than {@link #MAX_BATCH}.
   */
  public static int batchSize(int rate) {
    return Math.clamp((rate + 9) / 10, 1, MAX_BATCH);
  }
}
