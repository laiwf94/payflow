package io.github.laiwf94.payflow.ops;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Operations settings ({@code payflow.ops.*}).
 *
 * @param stuckAfter how long a live order's current step may run before {@link StuckOrderGauges}
 *     counts it as stuck; the same default as the operator API's {@code older_than}, so the alert
 *     on {@code payflow_orders_stuck} and {@code GET /ops/orders/stuck} find the same orders
 * @param stuckSampleInterval how often each instance counts stuck orders; the scrape reads the last
 *     count and never queries the database itself
 */
@ConfigurationProperties("payflow.ops")
public record OpsProperties(
    @DefaultValue("15m") Duration stuckAfter, @DefaultValue("30s") Duration stuckSampleInterval) {

  public OpsProperties {
    if (stuckAfter.isNegative() || stuckAfter.isZero()) {
      throw new IllegalArgumentException("stuck-after must be positive");
    }
    if (stuckSampleInterval.compareTo(Duration.ofSeconds(1)) < 0) {
      throw new IllegalArgumentException("stuck-sample-interval must be at least 1s");
    }
  }
}
