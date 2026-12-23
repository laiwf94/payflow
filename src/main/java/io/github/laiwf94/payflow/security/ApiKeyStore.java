package io.github.laiwf94.payflow.security;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Merchant API keys in the {@code api_keys} table (V51): imported once from {@code
 * PAYFLOW_API_KEYS}, created and revoked through the operator API, and read in full by {@link
 * MerchantKeys}, which checks presented keys against them. A key is stored only as the SHA-256 of
 * what the merchant presents; the key itself is returned once, when it is made, and never again.
 * Rows are never deleted: revoking keeps the row as the record of who did it and when.
 */
@Repository
public class ApiKeyStore {

  /** {@code created_by} on a key imported from {@code PAYFLOW_API_KEYS}. */
  public static final String IMPORTED_BY = "PAYFLOW_API_KEYS";

  /** At most this many keys are listed at once. */
  public static final int MAX_LISTED = 500;

  /** The longest label a key can have. */
  public static final int MAX_LABEL = 100;

  private final JdbcClient jdbc;

  public ApiKeyStore(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** A stored key as an operator sees it: everything but the hash. */
  public record StoredKey(
      UUID id,
      String merchantId,
      String prefix,
      String label,
      String createdBy,
      Instant createdAt,
      String revokedBy,
      Instant revokedAt,
      Instant lastUsedAt) {

    public boolean revoked() {
      return revokedAt != null;
    }
  }

  /** A new key: the key itself, to hand to the merchant once, and its row. */
  public record Created(String key, StoredKey stored) {

    @Override
    public String toString() {
      return "Created[" + stored + "]";
    }
  }

  /** A live key as authentication needs it: its id, merchant and SHA-256 hash. */
  static final class Active {
    private final UUID id;
    private final String merchantId;
    private final byte[] hash;

    Active(UUID id, String merchantId, byte[] hash) {
      this.id = id;
      this.merchantId = merchantId;
      this.hash = hash.clone();
    }

    UUID id() {
      return id;
    }

    String merchantId() {
      return merchantId;
    }

    byte[] hash() {
      return hash.clone();
    }

    @Override
    public String toString() {
      return "Active[" + id + ", " + merchantId + "]";
    }
  }

  /**
   * What an import did.
   *
   * @param added keys stored for the first time
   * @param present keys already stored, revoked ones included: those stay as they are
   */
  public record Imported(int added, int present) {}

  /**
   * Stores each configured key that isn't stored yet, and leaves every stored one as it is: a key
   * revoked here stays revoked even while it is still in the variable. Safe to run on every start,
   * by every instance at once. A hash stored for another merchant fails the start rather than move
   * the key, since one of the two must be a mistake.
   *
   * @throws IllegalStateException if a configured hash is stored for another merchant
   */
  @Transactional
  public Imported importKeys(ApiKeys keys, Instant now) {
    int[] counts = new int[2];
    keys.forEach(
        (merchant, hash) -> {
          int added =
              jdbc.sql(
                      """
                      INSERT INTO api_keys (id, merchant_id, key_hash, created_by, created_at)
                      VALUES (:id, :merchant, :hash, :by, :at)
                      ON CONFLICT (key_hash) DO NOTHING
                      """)
                  .param("id", UUID.randomUUID())
                  .param("merchant", merchant)
                  .param("hash", hash)
                  .param("by", IMPORTED_BY)
                  .param("at", utc(now))
                  .update();
          if (added == 1) {
            counts[0]++;
            return;
          }
          counts[1]++;
          String owner =
              jdbc.sql("SELECT merchant_id FROM api_keys WHERE key_hash = :hash")
                  .param("hash", hash)
                  .query(String.class)
                  .single();
          if (!owner.equals(merchant)) {
            throw new IllegalStateException(
                "PAYFLOW_API_KEYS gives "
                    + merchant
                    + " a key that is stored for "
                    + owner
                    + "; the key hash "
                    + HexFormat.of().formatHex(hash, 0, 4)
                    + "... can belong to one merchant only");
          }
        });
    return new Imported(counts[0], counts[1]);
  }

  /** Makes a new key for {@code merchant}, stored as its hash. */
  public Created create(String merchant, String label, String operator, Instant now) {
    if (!ApiKeys.validOwner(merchant)) {
      throw new IllegalArgumentException("merchant ids are 1-64 chars of a-z, 0-9, _ and -");
    }
    String key = ApiKeys.generate();
    UUID id = UUID.randomUUID();
    String prefix = key.substring(0, 7);
    jdbc.sql(
            """
            INSERT INTO api_keys (id, merchant_id, key_hash, key_prefix, label, created_by,
                                  created_at)
            VALUES (:id, :merchant, :hash, :prefix, :label, :by, :at)
            """)
        .param("id", id)
        .param("merchant", merchant)
        .param("hash", ApiKeys.sha256(key))
        .param("prefix", prefix)
        .param("label", label)
        .param("by", operator)
        .param("at", utc(now))
        .update();
    return new Created(
        key, new StoredKey(id, merchant, prefix, label, operator, now, null, null, null));
  }

  /**
   * Revokes a key. Revoking a revoked key changes nothing and returns it as it was, so a retried
   * request answers the same.
   */
  @Transactional
  public Optional<StoredKey> revoke(UUID id, String operator, Instant now) {
    jdbc.sql(
            """
            UPDATE api_keys SET revoked_at = :at, revoked_by = :by
            WHERE id = :id AND revoked_at IS NULL
            """)
        .param("id", id)
        .param("at", utc(now))
        .param("by", operator)
        .update();
    return find(id);
  }

  public Optional<StoredKey> find(UUID id) {
    return jdbc.sql("SELECT * FROM api_keys WHERE id = :id")
        .param("id", id)
        .query(ApiKeyStore::stored)
        .optional();
  }

  /** Keys oldest first, all of them or one merchant's, revoked ones included. */
  public List<StoredKey> list(Optional<String> merchant, int limit) {
    return jdbc.sql(
            """
            SELECT * FROM api_keys
            WHERE CAST(:merchant AS text) IS NULL OR merchant_id = :merchant
            ORDER BY merchant_id, created_at, id
            LIMIT :limit
            """)
        .param("merchant", merchant.orElse(null))
        .param("limit", Math.clamp(limit, 1, MAX_LISTED))
        .query(ApiKeyStore::stored)
        .list();
  }

  /** Every key that isn't revoked. */
  List<Active> active() {
    return jdbc.sql("SELECT id, merchant_id, key_hash FROM api_keys WHERE revoked_at IS NULL")
        .query(
            (rs, n) ->
                new Active(
                    rs.getObject("id", UUID.class),
                    rs.getString("merchant_id"),
                    rs.getBytes("key_hash")))
        .list();
  }

  /** Merchants that have ever had a key, revoked or not. */
  public Set<String> merchants() {
    return new TreeSet<>(
        jdbc.sql("SELECT DISTINCT merchant_id FROM api_keys").query(String.class).list());
  }

  /**
   * Moves {@code last_used_at} forward to each given time; never back, so instances reporting out
   * of order can't undo each other. One statement for all of them.
   *
   * @return keys whose time moved
   */
  int recordUse(Map<UUID, Instant> uses) {
    if (uses.isEmpty()) {
      return 0;
    }
    List<UUID> ids = new ArrayList<>(uses.size());
    List<String> times = new ArrayList<>(uses.size());
    new LinkedHashMap<>(uses)
        .forEach(
            (id, at) -> {
              ids.add(id);
              times.add(at.toString());
            });
    return jdbc.sql(
            """
            UPDATE api_keys k SET last_used_at = u.at
            FROM unnest(CAST(:ids AS uuid[]), CAST(CAST(:times AS text[]) AS timestamptz[])) AS u(id, at)
            WHERE k.id = u.id AND (k.last_used_at IS NULL OR k.last_used_at < u.at)
            """)
        .param("ids", ids.toArray(UUID[]::new))
        .param("times", times.toArray(String[]::new))
        .update();
  }

  private static StoredKey stored(ResultSet rs, int n) throws SQLException {
    return new StoredKey(
        rs.getObject("id", UUID.class),
        rs.getString("merchant_id"),
        rs.getString("key_prefix"),
        rs.getString("label"),
        rs.getString("created_by"),
        instant(rs.getTimestamp("created_at")),
        rs.getString("revoked_by"),
        instant(rs.getTimestamp("revoked_at")),
        instant(rs.getTimestamp("last_used_at")));
  }

  private static Instant instant(Timestamp t) {
    return t == null ? null : t.toInstant();
  }

  private static OffsetDateTime utc(Instant i) {
    return i.atOffset(ZoneOffset.UTC);
  }
}
