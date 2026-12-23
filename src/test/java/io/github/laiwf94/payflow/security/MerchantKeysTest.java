package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Merchant keys in the {@code api_keys} table and the in-memory copy that checks them, on the real
 * database. Each test makes keys for merchants of its own, since the table outlives every test.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MerchantKeysTest {

  @Autowired ApiKeyStore store;
  @Autowired JdbcClient jdbc;
  @Autowired MerchantKeys appKeys;

  private final MutableClock clock = new MutableClock(Instant.parse("2026-12-23T10:00:00Z"));

  private static String merchant() {
    return "m" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
  }

  private MerchantKeys keys(ApiKeyStore s) {
    return new MerchantKeys(s, clock, Duration.ofMinutes(1), new SimpleMeterRegistry());
  }

  /** The store, with a switch that makes every read and write fail as if the database were gone. */
  private static final class Flaky extends ApiKeyStore {
    final AtomicBoolean down = new AtomicBoolean();
    final AtomicInteger loads = new AtomicInteger();

    Flaky(JdbcClient jdbc) {
      super(jdbc);
    }

    @Override
    List<Active> active() {
      loads.incrementAndGet();
      if (down.get()) {
        throw new DataAccessResourceFailureException("database is down");
      }
      return super.active();
    }

    @Override
    int recordUse(java.util.Map<UUID, Instant> uses) {
      if (down.get()) {
        throw new DataAccessResourceFailureException("database is down");
      }
      return super.recordUse(uses);
    }
  }

  private Instant lastUsed(UUID id) {
    return store.find(id).orElseThrow().lastUsedAt();
  }

  @Test
  void theConfiguredTestKeysWereImportedAtStart() {
    assertThat(appKeys.authenticate(io.github.laiwf94.payflow.support.TestKeys.ACME))
        .contains("acme");
    assertThat(store.list(Optional.of("acme"), 10))
        .anySatisfy(
            k -> {
              assertThat(k.createdBy()).isEqualTo(ApiKeyStore.IMPORTED_BY);
              assertThat(k.prefix()).isNull();
            });
    assertThat(store.merchants()).contains("acme", "globex", "tight");
  }

  @Test
  void importAddsEachKeyOnceAndNeverRevivesARevokedOne() {
    String a = merchant();
    String b = merchant();
    String keyA = ApiKeys.generate();
    String keyB = ApiKeys.generate();
    ApiKeys spec = ApiKeys.parse(a + ":" + ApiKeys.hash(keyA) + "," + b + ":" + ApiKeys.hash(keyB));

    assertThat(store.importKeys(spec, clock.instant())).isEqualTo(new ApiKeyStore.Imported(2, 0));
    assertThat(store.importKeys(spec, clock.instant())).isEqualTo(new ApiKeyStore.Imported(0, 2));
    MerchantKeys keys = keys(store);
    assertThat(keys.authenticate(keyA)).contains(a);
    assertThat(keys.authenticate(keyB)).contains(b);

    UUID idA = store.list(Optional.of(a), 10).getFirst().id();
    store.revoke(idA, "ops", clock.instant());
    // A restart with the variable unchanged: the revoked key stays revoked.
    assertThat(store.importKeys(spec, clock.instant())).isEqualTo(new ApiKeyStore.Imported(0, 2));
    assertThat(store.list(Optional.of(a), 10))
        .singleElement()
        .matches(ApiKeyStore.StoredKey::revoked);
    keys.reload();
    assertThat(keys.authenticate(keyA)).isEmpty();
    assertThat(keys.authenticate(keyB)).contains(b);
  }

  @Test
  void aHashCanBelongToOneMerchantOnly() {
    String a = merchant();
    String key = ApiKeys.generate();
    store.importKeys(ApiKeys.parse(a + ":" + ApiKeys.hash(key)), clock.instant());
    String other = merchant();
    assertThatThrownBy(
            () -> store.importKeys(ApiKeys.parse(other + ":" + ApiKeys.hash(key)), clock.instant()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(other)
        .hasMessageContaining(a)
        .hasMessageNotContaining(ApiKeys.hash(key));
    assertThat(store.list(Optional.of(other), 10)).isEmpty();
  }

  @Test
  void createdKeysAreStoredAsTheirHashAndShownOnce() {
    String m = merchant();
    ApiKeyStore.Created c = store.create(m, "checkout", "alice", clock.instant());
    assertThat(c.key()).startsWith("pf_").hasSize(46);
    assertThat(c.stored().prefix()).isEqualTo(c.key().substring(0, 7));
    assertThat(c).asString().doesNotContain(c.key());
    assertThat(store.find(c.stored().id())).contains(c.stored());

    byte[] stored =
        jdbc.sql("SELECT key_hash FROM api_keys WHERE id = :id")
            .param("id", c.stored().id())
            .query(byte[].class)
            .single();
    assertThat(HexFormat.of().formatHex(stored)).isEqualTo(ApiKeys.hash(c.key()));
    long holding =
        jdbc.sql("SELECT count(*) FROM api_keys t WHERE strpos(t::text, :k) > 0")
            .param("k", c.key().substring(7))
            .query(Long.class)
            .single();
    assertThat(holding).isZero();

    assertThatThrownBy(() -> store.create("Not Valid", null, "alice", clock.instant()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aKeyCountsOnlyAfterTheCopyIsRefreshedAndRevokingIsTheSame() {
    MerchantKeys here = keys(store);
    MerchantKeys elsewhere = keys(store);
    String m = merchant();
    ApiKeyStore.Created c = store.create(m, null, "alice", clock.instant());

    // Another instance's copy doesn't know the key until its next refresh: no query on a miss.
    assertThat(elsewhere.authenticate(c.key())).isEmpty();
    here.reload();
    assertThat(here.authenticate(c.key())).contains(m);
    assertThat(elsewhere.refresh()).isTrue();
    assertThat(elsewhere.authenticate(c.key())).contains(m);
    assertThat(elsewhere.merchants()).contains(m);

    ApiKeyStore.StoredKey revoked =
        store.revoke(c.stored().id(), "bob", clock.instant()).orElseThrow();
    assertThat(revoked.revokedBy()).isEqualTo("bob");
    assertThat(revoked.revokedAt()).isEqualTo(clock.instant());
    // Revoking again changes nothing, not even who did it.
    clock.advance(Duration.ofMinutes(5));
    assertThat(store.revoke(c.stored().id(), "carol", clock.instant())).contains(revoked);
    assertThat(store.revoke(UUID.randomUUID(), "carol", clock.instant())).isEmpty();

    assertThat(elsewhere.authenticate(c.key())).contains(m);
    elsewhere.refresh();
    assertThat(elsewhere.authenticate(c.key())).isEmpty();
    assertThat(elsewhere.merchants()).doesNotContain(m);
    // The merchant still counts as known for rate-limit overrides.
    assertThat(store.merchants()).contains(m);
  }

  @Test
  void anUnknownKeyCostsNoQuery() {
    Flaky flaky = new Flaky(jdbc);
    MerchantKeys keys = keys(flaky);
    int loads = flaky.loads.get();
    for (int i = 0; i < 100; i++) {
      assertThat(keys.authenticate(ApiKeys.generate())).isEmpty();
    }
    assertThat(keys.authenticate(null)).isEmpty();
    assertThat(keys.authenticate("")).isEmpty();
    assertThat(keys.authenticate("x".repeat(257))).isEmpty();
    assertThat(flaky.loads.get()).isEqualTo(loads);
  }

  @Test
  void lastUsedIsWrittenAtMostOnceAMinuteAndNeverMovesBack() {
    MerchantKeys keys = keys(store);
    String m = merchant();
    ApiKeyStore.Created c = store.create(m, null, "alice", clock.instant());
    UUID id = c.stored().id();
    keys.reload();
    assertThat(lastUsed(id)).isNull();

    Instant first = clock.instant();
    assertThat(keys.authenticate(c.key())).contains(m);
    keys.refresh();
    assertThat(lastUsed(id)).isEqualTo(first);

    // Used again 30 s later: noted, but not written until a minute after the last write.
    clock.advance(Duration.ofSeconds(30));
    keys.authenticate(c.key());
    keys.refresh();
    assertThat(lastUsed(id)).isEqualTo(first);
    clock.advance(Duration.ofSeconds(31));
    keys.authenticate(c.key());
    keys.refresh();
    assertThat(lastUsed(id)).isEqualTo(clock.instant());

    // An instance whose clock is behind can't move it back.
    Instant latest = clock.instant();
    assertThat(store.recordUse(java.util.Map.of(id, latest.minusSeconds(600)))).isZero();
    assertThat(lastUsed(id)).isEqualTo(latest);

    // Nothing new since: a refresh writes nothing.
    clock.advance(Duration.ofMinutes(5));
    keys.refresh();
    assertThat(lastUsed(id)).isEqualTo(latest);
  }

  @Test
  void whenTheDatabaseIsDownTheLastKeysStayInUse() {
    Flaky flaky = new Flaky(jdbc);
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    String m = merchant();
    ApiKeyStore.Created c = flaky.create(m, null, "alice", clock.instant());
    MerchantKeys keys = new MerchantKeys(flaky, clock, Duration.ofMinutes(1), meters);
    assertThat(meters.get("payflow.apikeys.active").gauge().value()).isEqualTo(keys.size());

    flaky.down.set(true);
    assertThat(keys.authenticate(c.key())).contains(m);
    assertThat(keys.refresh()).isFalse();
    assertThat(keys.refresh()).isFalse();
    assertThat(keys.authenticate(c.key())).contains(m);
    assertThat(meters.get("payflow.apikeys.refresh.failures").counter().count()).isEqualTo(2);
    assertThat(lastUsed(c.stored().id())).isNull();

    // Back up: the use noted while it was down is written, and keys load again.
    flaky.down.set(false);
    assertThat(keys.refresh()).isTrue();
    assertThat(lastUsed(c.stored().id())).isEqualTo(clock.instant());
  }

  @Test
  void theRefresherReloadsOnItsOwnAndWritesUsesWhenClosed() throws Exception {
    MerchantKeys keys = keys(store);
    String m = merchant();
    ApiKeyStore.Created c = store.create(m, null, "alice", clock.instant());
    MerchantKeysRefresher refresher = new MerchantKeysRefresher(keys, Duration.ofMillis(20));
    try {
      long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (keys.authenticate(c.key()).isEmpty() && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertThat(keys.authenticate(c.key())).contains(m);
    } finally {
      refresher.close();
    }
    assertThat(lastUsed(c.stored().id())).isEqualTo(clock.instant());
  }

  @Test
  void theTableRefusesDeletesAndEveryChangeButRevokingAndUse() {
    String m = merchant();
    UUID id = store.create(m, "a", "alice", clock.instant()).stored().id();
    String[] refused = {
      "DELETE FROM api_keys WHERE id = :id",
      "UPDATE api_keys SET merchant_id = 'someone_else' WHERE id = :id",
      "UPDATE api_keys SET key_hash = sha256('x'::bytea) WHERE id = :id",
      "UPDATE api_keys SET label = 'b' WHERE id = :id",
    };
    for (String sql : refused) {
      assertThatThrownBy(() -> jdbc.sql(sql).param("id", id).update())
          .hasMessageContaining("api_keys_guard");
    }
    jdbc.sql("UPDATE api_keys SET last_used_at = now() WHERE id = :id").param("id", id).update();
    store.revoke(id, "bob", clock.instant());
    for (String sql :
        List.of(
            "UPDATE api_keys SET revoked_at = NULL, revoked_by = NULL WHERE id = :id",
            "UPDATE api_keys SET revoked_by = 'carol' WHERE id = :id",
            "UPDATE api_keys SET revoked_at = now() WHERE id = :id")) {
      assertThatThrownBy(() -> jdbc.sql(sql).param("id", id).update())
          .hasMessageContaining("api_keys_guard");
    }
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        "INSERT INTO api_keys (id, merchant_id, key_hash, created_by, created_at)"
                            + " VALUES (gen_random_uuid(), :m, '\\x00'::bytea, 'x', now())")
                    .param("m", m)
                    .update())
        .hasMessageContaining("api_keys_hash_length");
  }
}
