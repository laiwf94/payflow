package io.github.laiwf94.payflow.security;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;

/**
 * Checks merchant API keys against the {@code api_keys} table without a query per request: every
 * live key's hash is held in memory and reloaded by {@link #refresh()}, which the application runs
 * every {@code payflow.api-key-cache.ttl} (5 s by default). A key created or revoked through this
 * instance's operator API counts here at once; on other instances, by their next refresh.
 *
 * <p>A presented key is hashed once and compared with every live hash in constant time, without
 * stopping at a match, as {@link ApiKeys} does with configured keys: timing reveals neither which
 * merchant matched nor how much of a hash did. An unknown key costs no query, so random keys can't
 * be used to load the database.
 *
 * <p>When a key is used, the time is noted in memory; {@link #refresh()} writes it to {@code
 * last_used_at} at most once per {@code payflow.api-key-cache.last-used-every} (a minute by
 * default) for each key, so a busy key costs one small update a minute rather than one a request.
 * If the database can't be reached, the last loaded keys stay in use and the uses wait for the next
 * refresh that works: authentication never waits on the database.
 */
public final class MerchantKeys {

  private static final Logger log = LoggerFactory.getLogger(MerchantKeys.class);

  /** Uses closer together than this are not noted again: one volatile write a second at most. */
  private static final long NOTE_EVERY_MILLIS = 1_000;

  /** A live key, and when it was last used and last written as used, in epoch milliseconds. */
  private static final class Entry {
    final UUID id;
    final String merchant;
    final byte[] hash;
    volatile long usedAt;
    long writtenAt;

    Entry(ApiKeyStore.Active a) {
      this.id = a.id();
      this.merchant = a.merchantId();
      this.hash = a.hash();
    }
  }

  private final ApiKeyStore store;
  private final Clock clock;
  private final long lastUsedEveryMillis;
  private final ReentrantLock refreshing = new ReentrantLock();
  private final Counter refreshFailures;
  private volatile List<Entry> entries;
  private boolean failing;

  /**
   * Loads the live keys now, so the first request already has them.
   *
   * @param lastUsedEvery the least time between two writes of one key's {@code last_used_at}
   */
  public MerchantKeys(
      ApiKeyStore store, Clock clock, Duration lastUsedEvery, MeterRegistry meters) {
    this.store = store;
    this.clock = clock;
    this.lastUsedEveryMillis = lastUsedEvery.toMillis();
    this.entries = store.active().stream().map(Entry::new).toList();
    this.refreshFailures =
        Counter.builder("payflow.apikeys.refresh.failures")
            .description("Reloads of the merchant API keys that failed; the last keys stay in use")
            .register(meters);
    Gauge.builder("payflow.apikeys.active", this, k -> k.entries.size())
        .description("Merchant API keys that are not revoked, as this instance last loaded them")
        .register(meters);
  }

  /** The merchant a presented key belongs to, if it is a live key. */
  public Optional<String> authenticate(String presented) {
    if (!ApiKeys.plausible(presented)) {
      return Optional.empty();
    }
    byte[] h = ApiKeys.sha256(presented);
    Entry match = null;
    for (Entry e : entries) {
      if (MessageDigest.isEqual(h, e.hash) && match == null) {
        match = e;
      }
    }
    if (match == null) {
      return Optional.empty();
    }
    long now = clock.millis();
    if (now - match.usedAt >= NOTE_EVERY_MILLIS) {
      match.usedAt = now;
    }
    return Optional.of(match.merchant);
  }

  /** Merchants with a live key, as last loaded. */
  public Set<String> merchants() {
    Set<String> out = new TreeSet<>();
    entries.forEach(e -> out.add(e.merchant));
    return out;
  }

  /** Live keys, as last loaded. */
  public int size() {
    return entries.size();
  }

  /**
   * Writes the uses noted since the last write, then reloads the live keys. If another thread is
   * already refreshing, returns at once. A failure is logged and counted, and the keys loaded last
   * stay in use.
   *
   * @return whether the keys were reloaded
   */
  public boolean refresh() {
    if (!refreshing.tryLock()) {
      return false;
    }
    return refreshLocked();
  }

  /**
   * Refreshes now, waiting for a refresh already running to finish first, so a key just created or
   * revoked on this instance is sure to count when this returns true.
   */
  public boolean reload() {
    refreshing.lock();
    return refreshLocked();
  }

  /** Runs with {@link #refreshing} held, and releases it. */
  private boolean refreshLocked() {
    try {
      writeUses();
      List<ApiKeyStore.Active> live = store.active();
      Map<UUID, Entry> old = new HashMap<>();
      entries.forEach(e -> old.put(e.id, e));
      List<Entry> next = new ArrayList<>(live.size());
      for (ApiKeyStore.Active a : live) {
        Entry e = new Entry(a);
        Entry before = old.get(a.id());
        if (before != null) {
          e.usedAt = before.usedAt;
          e.writtenAt = before.writtenAt;
        }
        next.add(e);
      }
      entries = List.copyOf(next);
      if (failing) {
        log.info("merchant API keys reloaded again: {} live", next.size());
        failing = false;
      }
      return true;
    } catch (DataAccessException e) {
      refreshFailures.increment();
      if (!failing) {
        log.warn(
            "can't reload merchant API keys, keeping the {} loaded before: {}",
            entries.size(),
            e.getMessage());
        failing = true;
      }
      return false;
    } finally {
      refreshing.unlock();
    }
  }

  /** Writes each use noted at least {@code lastUsedEvery} after the key's last written one. */
  private void writeUses() {
    Map<UUID, Instant> due = new LinkedHashMap<>();
    Map<Entry, Long> times = new HashMap<>();
    for (Entry e : entries) {
      long used = e.usedAt;
      if (used > e.writtenAt && (e.writtenAt == 0 || used - e.writtenAt >= lastUsedEveryMillis)) {
        due.put(e.id, Instant.ofEpochMilli(used));
        times.put(e, used);
      }
    }
    if (due.isEmpty()) {
      return;
    }
    store.recordUse(due);
    times.forEach((e, used) -> e.writtenAt = used);
  }

  @Override
  public String toString() {
    return "MerchantKeys[" + entries.size() + " live]";
  }
}
