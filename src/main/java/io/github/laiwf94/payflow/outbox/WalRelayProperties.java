package io.github.laiwf94.payflow.outbox;

import java.time.Duration;
import java.util.regex.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * How outbox events get to Kafka ({@code payflow.outbox.relay.*}).
 *
 * @param mode {@code polling} (the default): {@link OutboxRelay} reads unpublished rows and marks
 *     them published; {@code wal}: {@link WalRelay} streams new rows from the write-ahead log and
 *     never updates the outbox. Both need {@code payflow.outbox.enabled}
 * @param slot the logical replication slot the WAL relay reads; created on first use
 * @param publication the publication the slot decodes, created by the migrations
 * @param batchSize the most events the WAL relay sends before it waits for Kafka and confirms
 * @param idleWait how long the WAL relay sleeps when the server has nothing new
 * @param statusInterval how often the WAL relay reports its position to the server unasked
 * @param retryInterval how long the WAL relay waits before trying again for the lock, or after a
 *     failure
 */
@ConfigurationProperties("payflow.outbox.relay")
public record WalRelayProperties(
    @DefaultValue("polling") Mode mode,
    @DefaultValue("payflow_outbox") String slot,
    @DefaultValue("payflow_outbox") String publication,
    @DefaultValue("500") int batchSize,
    @DefaultValue("10ms") Duration idleWait,
    @DefaultValue("10s") Duration statusInterval,
    @DefaultValue("1s") Duration retryInterval) {

  /** Which relay publishes. */
  public enum Mode {
    POLLING,
    WAL
  }

  /** Slot and publication names: unquoted identifiers, so they never need quoting. */
  private static final Pattern NAME = Pattern.compile("[a-z_][a-z0-9_]{0,62}");

  public WalRelayProperties {
    if (!NAME.matcher(slot).matches()) {
      throw new IllegalArgumentException("relay slot must be a lower-case identifier: " + slot);
    }
    if (!NAME.matcher(publication).matches()) {
      throw new IllegalArgumentException(
          "relay publication must be a lower-case identifier: " + publication);
    }
    if (batchSize < 1 || batchSize > 10_000) {
      throw new IllegalArgumentException("relay batch size must be 1-10000");
    }
    if (idleWait.toMillis() < 1 || idleWait.toSeconds() > 1) {
      throw new IllegalArgumentException("relay idle wait must be 1 ms to 1 s");
    }
    if (statusInterval.toMillis() < 100 || statusInterval.toSeconds() > 60) {
      throw new IllegalArgumentException("relay status interval must be 100 ms to 60 s");
    }
    if (retryInterval.toMillis() < 10 || retryInterval.toSeconds() > 60) {
      throw new IllegalArgumentException("relay retry interval must be 10 ms to 60 s");
    }
  }
}
