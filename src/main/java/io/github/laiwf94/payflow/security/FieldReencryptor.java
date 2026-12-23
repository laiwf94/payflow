package io.github.laiwf94.payflow.security;

import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.webhook.WebhookEndpointRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Reseals stored values under the current key, so a retired key can be dropped from {@code
 * PAYFLOW_SECRET_KEYS}. It covers every value payflow keeps encrypted for longer than a day: order
 * addresses, live and archived, and webhook signing secrets, current and previous. (Stored
 * idempotent answers are sealed too, but expire within a day; keep a retired key for a day after it
 * stops sealing and they are gone.) It also seals addresses stored before encryption, when new
 * orders are sealed too ({@link OrderRepository#sealsAddresses()}).
 *
 * <p>A pass works each store in batches of {@link ReencryptProperties#batchSize()}, one transaction
 * each: lock stale rows {@code FOR NO KEY UPDATE SKIP LOCKED}, open each value and seal it again
 * with a fresh nonce under the sealing key, and write them back without touching anything else on
 * the row. Rows held by another transaction are left for the next pass, and two instances running
 * the job take different rows. A value that doesn't open (tampered with, or bound to another row)
 * is logged and skipped for the rest of the pass rather than stopping it; reads of that row fail
 * the same way, so it needs a person.
 *
 * <p>Rotation without failed requests: deploy {@code old,new} everywhere so every instance opens
 * {@code new}, then {@code new,old} so new values are sealed with it; this job then reseals the
 * rest, and {@code payflow_reencrypt_pending} reaches 0 (logged once) when {@code old} can go.
 * While the second deploy rolls out, an instance still on {@code old,new} may reseal a few values
 * back to {@code old}; every instance opens both, and the last instance to switch reseals them
 * forward.
 */
@Component
@EnableConfigurationProperties(ReencryptProperties.class)
public class FieldReencryptor {

  private static final Logger log = LoggerFactory.getLogger(FieldReencryptor.class);

  /** Where encrypted values live. */
  public enum Store {
    ORDERS("orders"),
    ORDERS_ARCHIVE("orders_archive"),
    WEBHOOK_SECRETS("webhook_endpoints");

    private final String table;

    Store(String table) {
      this.table = table;
    }

    public String table() {
      return table;
    }
  }

  /**
   * What one pass did.
   *
   * @param resealed values sealed again (or sealed for the first time) per store
   * @param failed values that didn't open per store
   * @param pending stale values still left once the pass ended: ones that failed, ones another
   *     transaction held, and ones beyond the pass's last batch
   */
  public record Pass(Map<Store, Integer> resealed, Map<Store, Integer> failed, long pending) {

    public int total() {
      return resealed.values().stream().mapToInt(Integer::intValue).sum();
    }
  }

  private record Batch(int locked, int resealed, Set<UUID> failed) {}

  private final OrderRepository orders;
  private final WebhookEndpointRepository endpoints;
  private final FieldCipher cipher;
  private final SecretBox box;
  private final TransactionTemplate tx;
  private final ReencryptProperties props;
  private final boolean sealAddresses;
  private final Map<Store, Counter> resealedCounters = new EnumMap<>(Store.class);
  private final Map<Store, Counter> failedCounters = new EnumMap<>(Store.class);
  private final AtomicLong pending = new AtomicLong();
  private boolean reportedDone;

  public FieldReencryptor(
      OrderRepository orders,
      WebhookEndpointRepository endpoints,
      FieldCipher cipher,
      SecretBox box,
      TransactionTemplate tx,
      ReencryptProperties props,
      MeterRegistry meters) {
    this.orders = orders;
    this.endpoints = endpoints;
    this.cipher = cipher;
    this.box = box;
    this.tx = tx;
    this.props = props;
    this.sealAddresses = orders.sealsAddresses();
    for (Store s : Store.values()) {
      resealedCounters.put(
          s,
          Counter.builder("payflow.reencrypt.values")
              .description("Stored values sealed again under the current key")
              .tag("table", s.table())
              .register(meters));
      failedCounters.put(
          s,
          Counter.builder("payflow.reencrypt.failures")
              .description("Stored values the re-encryption job could not open")
              .tag("table", s.table())
              .register(meters));
    }
    Gauge.builder("payflow.reencrypt.pending", pending, AtomicLong::get)
        .description("Stored values sealed with a retired key, or not sealed, after the last pass")
        .register(meters);
  }

  /** One pass in the background, unless {@code payflow.reencrypt.enabled} is false. */
  @Scheduled(
      initialDelayString = "${payflow.reencrypt.interval:1m}",
      fixedDelayString = "${payflow.reencrypt.interval:1m}")
  public void scheduled() {
    if (!props.enabled()) {
      return;
    }
    try {
      pass();
    } catch (RuntimeException e) {
      log.warn("re-encrypting stored values failed, trying again next pass", e);
    }
  }

  /** Reseals what a retired key sealed, and seals unsealed addresses, in every store. */
  public synchronized Pass pass() {
    List<String> retired = cipher.retiredKeyIds();
    Map<Store, Integer> resealed = new EnumMap<>(Store.class);
    Map<Store, Integer> failed = new EnumMap<>(Store.class);
    for (Store store : Store.values()) {
      Set<UUID> skip = new HashSet<>();
      int done = 0;
      if (!retired.isEmpty() || (store != Store.WEBHOOK_SECRETS && sealAddresses)) {
        for (int i = 0; i < props.batchesPerPass(); i++) {
          Batch b = tx.execute(status -> batch(store, retired, skip));
          if (b == null) {
            break;
          }
          done += b.resealed();
          skip.addAll(b.failed());
          resealedCounters.get(store).increment(b.resealed());
          failedCounters.get(store).increment(b.failed().size());
          if (b.locked() < props.batchSize()) {
            break;
          }
        }
      }
      resealed.put(store, done);
      failed.put(store, skip.size());
    }
    long left = remaining(retired);
    pending.set(left);
    Pass pass = new Pass(resealed, failed, left);
    if (pass.total() > 0) {
      log.info(
          "sealed {} stored values again under key {}: {}; {} left",
          pass.total(),
          cipher.sealingKeyId(),
          resealed,
          left);
    }
    if (left == 0 && !reportedDone && (pass.total() > 0 || !retired.isEmpty())) {
      log.info(
          "nothing stored is sealed with a retired key; {} can be removed from"
              + " PAYFLOW_SECRET_KEYS a day after it stopped sealing",
          retired.isEmpty() ? "no key" : retired);
    }
    reportedDone = left == 0;
    return pass;
  }

  private Batch batch(Store store, List<String> retired, Set<UUID> skip) {
    return store == Store.WEBHOOK_SECRETS
        ? secretsBatch(retired, skip)
        : addressBatch(store == Store.ORDERS_ARCHIVE, retired, skip);
  }

  private Batch addressBatch(boolean archive, List<String> retired, Set<UUID> skip) {
    List<OrderRepository.StoredAddress> rows =
        orders.lockStaleAddresses(archive, retired, sealAddresses, skip, props.batchSize());
    Map<UUID, String> sealed = new LinkedHashMap<>();
    Set<UUID> failed = new HashSet<>();
    for (OrderRepository.StoredAddress a : rows) {
      try {
        sealed.put(
            a.id(),
            a.sealed() == null
                ? cipher.encrypt(a.clear(), a.context())
                : cipher.reencrypt(a.sealed(), a.context()));
      } catch (SecretBox.CannotOpen e) {
        log.warn("order {}'s address can't be sealed again: {}", a.id(), e.getMessage());
        failed.add(a.id());
      }
    }
    return new Batch(rows.size(), orders.storeSealedAddresses(archive, sealed), failed);
  }

  private Batch secretsBatch(List<String> retired, Set<UUID> skip) {
    List<WebhookEndpointRepository.StoredSecrets> rows =
        endpoints.lockStaleSecrets(retired, skip, props.batchSize());
    int resealed = 0;
    Set<UUID> failed = new HashSet<>();
    for (WebhookEndpointRepository.StoredSecrets s : rows) {
      try {
        SecretBox.Sealed current = reseal(s.current(), retired, s.context());
        SecretBox.Sealed previous =
            s.previous() == null ? null : reseal(s.previous(), retired, s.context());
        endpoints.storeSecrets(s.id(), current, previous);
        resealed += (current == s.current() ? 0 : 1) + (previous == s.previous() ? 0 : 1);
      } catch (SecretBox.CannotOpen e) {
        log.warn("webhook endpoint {}'s secret can't be sealed again: {}", s.id(), e.getMessage());
        failed.add(s.id());
      }
    }
    return new Batch(rows.size(), resealed, failed);
  }

  /** {@code sealed} again under the sealing key when a retired key sealed it, else itself. */
  private SecretBox.Sealed reseal(SecretBox.Sealed sealed, List<String> retired, String context) {
    return retired.contains(sealed.keyId()) ? box.seal(box.open(sealed, context), context) : sealed;
  }

  /** Stale values left in every store; index probes, so cheap when there are none. */
  private long remaining(List<String> retired) {
    long n = 0;
    n += orders.countStaleAddresses(false, retired, sealAddresses);
    n += orders.countStaleAddresses(true, retired, sealAddresses);
    if (!retired.isEmpty()) {
      n += endpoints.countStaleSecrets(retired);
    }
    return n;
  }
}
