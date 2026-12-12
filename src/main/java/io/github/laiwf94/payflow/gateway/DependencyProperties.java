package io.github.laiwf94.payflow.gateway;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Where the payment providers, inventory and carrier live ({@code payflow.dependencies.*}). A blank
 * base URL means the in-process simulator on this server's own port.
 *
 * @param payment the first payment provider, which every tender goes to unless routing says
 *     otherwise
 * @param secondary the second payment provider; with the simulator off and no base URL it is not
 *     configured, and routing to it is refused at startup
 */
@ConfigurationProperties("payflow.dependencies")
public record DependencyProperties(
    @DefaultValue Endpoint payment,
    @DefaultValue Endpoint secondary,
    @DefaultValue Endpoint inventory,
    @DefaultValue Endpoint shipping) {

  /**
   * One dependency's address, credential, timeouts and bulkhead.
   *
   * @param baseUrl absolute http(s) URL including any path prefix; blank for the simulator
   * @param apiKey bearer key; blank uses the in-process simulator's key
   * @param connectTimeout failing to connect within this is a transient failure
   * @param readTimeout no answer within this is an unknown outcome
   * @param maxConcurrentCalls calls to this dependency in flight at once on one instance; a call
   *     over it is not sent, and its step tries again shortly without spending an attempt. The
   *     default, 128, is half the saga worker's 256 slots, so one slow dependency always leaves the
   *     other half for orders that don't need it.
   * @param busyRetryDelay the shortest wait before a call turned away by a full bulkhead is tried
   *     again; the wait grows to the dependency's recent average call length when that is longer.
   *     It is also the shortest pause a {@code Retry-After} can ask for.
   * @param maxRetryAfter the longest pause a 429 or 503 with {@code Retry-After} can put on calls
   *     to this dependency; a longer ask is cut to this
   */
  public record Endpoint(
      @DefaultValue("") String baseUrl,
      @DefaultValue("") String apiKey,
      @DefaultValue("500ms") Duration connectTimeout,
      @DefaultValue("2s") Duration readTimeout,
      @DefaultValue("128") int maxConcurrentCalls,
      @DefaultValue("50ms") Duration busyRetryDelay,
      @DefaultValue("60s") Duration maxRetryAfter) {

    public Endpoint {
      if (maxConcurrentCalls < 1 || maxConcurrentCalls > 10_000) {
        throw new IllegalArgumentException("max concurrent calls must be 1-10000");
      }
      if (busyRetryDelay.compareTo(Duration.ofMillis(1)) < 0
          || busyRetryDelay.compareTo(Duration.ofSeconds(10)) > 0) {
        throw new IllegalArgumentException("busy retry delay must be 1 ms to 10 s");
      }
      if (maxRetryAfter.compareTo(Duration.ofSeconds(1)) < 0
          || maxRetryAfter.compareTo(Duration.ofHours(1)) > 0) {
        throw new IllegalArgumentException("max retry after must be 1 s to 1 h");
      }
    }
  }
}
