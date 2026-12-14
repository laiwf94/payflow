package io.github.laiwf94.payflow.saga;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Saga worker settings ({@code payflow.saga.*}).
 *
 * @param enabled run the background worker; tests turn it off and drive {@link
 *     SagaWorker#runOnce()} by hand
 * @param lease how long a claimed order stays with one worker; must exceed the slowest step
 * @param pollInterval idle wait between polls when nothing woke the worker
 * @param batchSize orders claimed per poll
 * @param maxInFlight orders processed at once, each on its own virtual thread
 * @param backoffBase first retry ceiling
 * @param backoffCap largest retry ceiling
 * @param maxAttempts attempts a forward step gets before the order is compensated
 * @param stepTimeout time a forward step gets, retries included, before the order is compensated
 * @param unknownOutcomeDelay minimum wait before asking a dependency what an unanswered call did
 * @param shutdownGrace how long a stopping worker waits for in-flight steps before handing their
 *     orders back unfinished; keep it inside the platform's stop timeout (10 s for {@code docker
 *     stop}, 30 s for Kubernetes)
 * @param merchantMaxInFlight most orders of one merchant this instance processes at once, so one
 *     merchant's flash sale or slow orders always leave room for the others; 0 (the default) means
 *     a sixteenth of {@code maxInFlight} (16 of 256), and setting it to {@code maxInFlight} turns
 *     the cap off while keeping the fair order of claims. A sixteenth is what keeps the quiet
 *     merchants' latency within the written bound next to a merchant at its rate limit on a 4-vCPU
 *     instance (docs/DESIGN.md, "A noisy neighbour"); an instance that serves one merchant, or a
 *     merchant whose provider is slow, wants it raised
 */
@ConfigurationProperties("payflow.saga")
public record SagaProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("30s") Duration lease,
    @DefaultValue("100ms") Duration pollInterval,
    @DefaultValue("64") int batchSize,
    @DefaultValue("256") int maxInFlight,
    @DefaultValue("200ms") Duration backoffBase,
    @DefaultValue("30s") Duration backoffCap,
    @DefaultValue("8") int maxAttempts,
    @DefaultValue("2m") Duration stepTimeout,
    @DefaultValue("2s") Duration unknownOutcomeDelay,
    @DefaultValue("5s") Duration shutdownGrace,
    @DefaultValue("0") int merchantMaxInFlight) {

  /** With no cap set, one merchant may hold this fraction of {@code maxInFlight}: 1 / 16. */
  public static final int DEFAULT_MERCHANT_SHARE = 16;

  public SagaProperties {
    if (batchSize < 1 || batchSize > 1000 || maxInFlight < 1 || maxInFlight > 10_000) {
      throw new IllegalArgumentException("batch size must be 1-1000 and max in flight 1-10000");
    }
    if (merchantMaxInFlight == 0) {
      merchantMaxInFlight = Math.max(1, maxInFlight / DEFAULT_MERCHANT_SHARE);
    }
    if (merchantMaxInFlight < 1 || merchantMaxInFlight > maxInFlight) {
      throw new IllegalArgumentException("merchant max in flight must be 1 to max in flight");
    }
    if (maxAttempts < 1) {
      throw new IllegalArgumentException("max attempts must be at least 1");
    }
    if (lease.compareTo(Duration.ofSeconds(1)) < 0) {
      throw new IllegalArgumentException("lease must be at least 1 s");
    }
    if (shutdownGrace.isNegative() || shutdownGrace.compareTo(Duration.ofMinutes(5)) > 0) {
      throw new IllegalArgumentException("shutdown grace must be 0-5 min");
    }
  }
}
