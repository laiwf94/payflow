package io.github.laiwf94.payflow.security;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Runs {@link MerchantKeys#refresh()} every {@code payflow.api-key-cache.ttl} on a thread of its
 * own, so no request ever waits for the keys to load, and once more on shutdown to write the last
 * uses. Not a Spring {@code @Scheduled} job: those share one scheduler with the application's other
 * jobs, and a slow archive pass must not hold back a revocation.
 */
public final class MerchantKeysRefresher implements AutoCloseable {

  private final MerchantKeys keys;
  private final ScheduledExecutorService executor;

  public MerchantKeysRefresher(MerchantKeys keys, Duration every) {
    this.keys = keys;
    this.executor =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "api-key-refresh");
              t.setDaemon(true);
              return t;
            });
    long ms = every.toMillis();
    var _ = executor.scheduleWithFixedDelay(this::refresh, ms, ms, TimeUnit.MILLISECONDS);
  }

  private void refresh() {
    try {
      keys.refresh();
    } catch (RuntimeException e) {
      // A scheduled task that throws is never run again; MerchantKeys already logs database
      // failures, so this is only for the unexpected.
      org.slf4j.LoggerFactory.getLogger(MerchantKeysRefresher.class)
          .warn("merchant API key refresh failed", e);
    }
  }

  @Override
  public void close() {
    executor.shutdownNow();
    try {
      executor.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return;
    }
    refresh();
  }
}
