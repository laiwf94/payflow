package io.github.laiwf94.payflow.reconcile;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Reconciliation against the providers' settlement reports ({@code payflow.reconciliation.*}); see
 * {@link Reconciler}.
 *
 * @param enabled reconcile due days in the background
 * @param interval wait between rounds; each round reconciles every due day not yet done
 * @param settleAfter how long after a UTC day ends before it is due, so the providers have booked
 *     its lines and payflow has finished its own work on it
 * @param margin how far past each end of the day the report is read, so a line booked a moment
 *     either side of midnight from payflow's own record still meets it
 * @param lookbackDays how many days before the latest due day a round still reconciles, if they
 *     were missed (the service was down, or a provider's report could not be read)
 * @param pageSize lines asked for per page of a report
 * @param lease how long a run holds its day; renewed after every page, so a run that dies frees its
 *     day for another instance within this
 * @param findingsSampleInterval how often each instance counts open findings for {@link
 *     OpenFindingGauges}; the scrape reads the last count and never queries the database itself
 */
@ConfigurationProperties("payflow.reconciliation")
public record ReconciliationProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("10m") Duration interval,
    @DefaultValue("2h") Duration settleAfter,
    @DefaultValue("15m") Duration margin,
    @DefaultValue("7") int lookbackDays,
    @DefaultValue("500") int pageSize,
    @DefaultValue("5m") Duration lease,
    @DefaultValue("1m") Duration findingsSampleInterval) {

  public ReconciliationProperties {
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("reconciliation interval must be at least 1 ms");
    }
    if (margin.isNegative() || margin.compareTo(Duration.ofHours(12)) > 0) {
      throw new IllegalArgumentException("reconciliation margin must be 0-12h");
    }
    if (settleAfter.compareTo(margin) < 0) {
      throw new IllegalArgumentException(
          "reconciliation settle-after must be at least the margin, or the report read for a day"
              + " would reach into the future");
    }
    if (lookbackDays < 0 || lookbackDays > 90) {
      throw new IllegalArgumentException("reconciliation lookback-days must be 0-90");
    }
    if (pageSize < 1 || pageSize > 1000) {
      throw new IllegalArgumentException("reconciliation page-size must be 1-1000");
    }
    if (lease.toSeconds() < 1) {
      throw new IllegalArgumentException("reconciliation lease must be at least 1 s");
    }
    if (findingsSampleInterval.toSeconds() < 1) {
      throw new IllegalArgumentException(
          "reconciliation findings-sample-interval must be at least 1 s");
    }
  }
}
