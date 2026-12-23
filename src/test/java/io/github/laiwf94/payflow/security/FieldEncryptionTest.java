package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.order.ArchiveProperties;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderArchiver;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.webhook.WebhookEndpointRepository;
import io.github.laiwf94.payflow.webhook.WebhookEndpointService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/**
 * Order addresses are encrypted when written and opened when read, live and archived, and the
 * re-encryption job moves every stored value (addresses, webhook secrets) onto a new key, so the
 * old one can be dropped. The application context seals with {@code test1}; the rotated side of
 * each test builds its own repositories and job over {@code test2,test1}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class FieldEncryptionTest {

  private static final String TEST1 = "test1:yJmprKpoQ1GsL8d4WYey467o5e3NX9aIimve8VXr3UQ=";
  private static final String TEST2 = "test2:" + SecretBox.generateKey();

  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired ObjectMapper json;
  @Autowired OrderRepository repo;
  @Autowired WebhookEndpointRepository endpointRepo;
  @Autowired WebhookEndpointService endpoints;

  private final Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

  @BeforeEach
  void clean() {
    Db.truncateAll(jdbc);
  }

  /** Every column of every row of {@code table}, as text. */
  private String rows(String table) {
    return String.join(
        "\n", jdbc.sql("SELECT CAST(t AS text) FROM " + table + " t").query(String.class).list());
  }

  private String sealedAddress(UUID id) {
    return jdbc.sql(
            """
            SELECT shipping_address_sealed FROM orders WHERE id = :id
            UNION ALL SELECT shipping_address_sealed FROM orders_archive WHERE id = :id
            """)
        .param("id", id)
        .query((rs, n) -> Optional.ofNullable(rs.getString(1)))
        .single()
        .orElse(null);
  }

  private void finish(UUID id) {
    jdbc.sql("UPDATE orders SET state = 'RELEASING_INVENTORY' WHERE id = :id")
        .param("id", id)
        .update();
    jdbc.sql(
            """
            UPDATE orders SET state = 'FAILED', next_attempt_at = NULL, failure_code = 'declined',
                failure_message = 'declined', updated_at = :at
            WHERE id = :id
            """)
        .param("id", id)
        .param("at", now.minus(Duration.ofDays(40)).atOffset(java.time.ZoneOffset.UTC))
        .update();
  }

  private int archiveAll() {
    return new OrderArchiver(
            jdbc,
            tx,
            new ArchiveProperties(true, Duration.ofDays(30), 500, Duration.ofMinutes(1), 100),
            Clock.systemUTC(),
            new SimpleMeterRegistry())
        .round();
  }

  private record Rotated(OrderRepository orders, FieldReencryptor job, SimpleMeterRegistry m) {}

  private Rotated rotated(String keys) {
    SecretBox box = SecretBox.of(keys);
    FieldCipher cipher = new FieldCipher(box);
    OrderRepository orders = new OrderRepository(jdbc, json, cipher, true);
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    FieldReencryptor job =
        new FieldReencryptor(
            orders,
            endpointRepo,
            cipher,
            box,
            tx,
            new ReencryptProperties(true, 2, Duration.ofMinutes(1), 1_000),
            meters);
    return new Rotated(orders, job, meters);
  }

  @Test
  void anAddressIsStoredEncryptedAndReadBackWholeLiveAndArchived() {
    Order live = Orders.pending("acme", now);
    Order archived = Orders.pending("acme", now);
    repo.insert(live);
    repo.insert(archived);

    String everything = rows("orders");
    for (String clear : List.of("Alice Example", "1 Main Street", "Springfield", "12345")) {
      assertThat(everything).as(clear).doesNotContain(clear);
    }
    assertThat(sealedAddress(live.id())).startsWith("sealed:v1:test1:");
    assertThat(
            jdbc.sql("SELECT CAST(shipping_address AS text) FROM orders WHERE id = :id")
                .param("id", live.id())
                .query(String.class)
                .single())
        .isEqualTo("{\"country\": \"NL\"}");
    assertThat(repo.findById(live.id()).orElseThrow().shippingAddress()).isEqualTo(Orders.ADDRESS);

    finish(archived.id());
    assertThat(archiveAll()).isEqualTo(1);
    assertThat(rows("orders_archive")).doesNotContain("Alice Example").contains("sealed:v1:test1:");
    assertThat(repo.findForMerchant("acme", archived.id()).orElseThrow().shippingAddress())
        .isEqualTo(Orders.ADDRESS);

    Order redacted = tx.execute(status -> repo.redact("acme", archived.id(), now).orElseThrow());
    assertThat(redacted.shippingAddress().country()).isEqualTo("NL");
    assertThat(redacted.shippingAddress().name()).isNull();
    assertThat(sealedAddress(archived.id())).as("a redaction drops the sealed copy").isNull();
  }

  /** Without configured keys an address sealed now couldn't be read after a restart. */
  @Test
  void withoutConfiguredKeysAddressesStayInTheClear() {
    OrderRepository unkeyed =
        new OrderRepository(jdbc, json, new FieldCipher(SecretBox.of("")), true);
    assertThat(unkeyed.sealsAddresses()).isFalse();
    assertThat(repo.sealsAddresses()).isTrue();
    Order o = Orders.pending("acme", now);
    unkeyed.insert(o);
    assertThat(sealedAddress(o.id())).isNull();
    assertThat(repo.findById(o.id()).orElseThrow().shippingAddress()).isEqualTo(Orders.ADDRESS);
  }

  @Test
  void aSealedAddressCopiedToAnotherOrderDoesNotOpen() {
    Order a = Orders.pending("acme", now);
    Order b = Orders.pending("acme", now);
    repo.insert(a);
    repo.insert(b);
    jdbc.sql(
            """
            UPDATE orders SET shipping_address_sealed =
                (SELECT shipping_address_sealed FROM orders WHERE id = :a)
            WHERE id = :b
            """)
        .param("a", a.id())
        .param("b", b.id())
        .update();
    assertThatThrownBy(() -> repo.findById(b.id()))
        .isInstanceOf(SecretBox.CannotOpen.class)
        .hasMessageContaining("sealed for another row");
    assertThat(repo.findById(a.id()).orElseThrow().shippingAddress()).isEqualTo(Orders.ADDRESS);
  }

  @Test
  void theDatabaseRefusesASealedAddressBesideAClearOneOrOnARedactedOrder() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        UPDATE orders SET shipping_address =
                            '{"country": "NL", "name": "Alice Example"}'
                        WHERE id = :id
                        """)
                    .param("id", o.id())
                    .update())
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("orders_address_sealed");
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET shipping_address_sealed = 'clear' WHERE id = :id")
                    .param("id", o.id())
                    .update())
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("orders_address_sealed");
  }

  @Test
  void theJobMovesEveryStoredValueToTheNewKeySoTheOldOneCanGo() {
    // Under test1: two live orders, one archived, one stored before encryption (clear), one
    // redacted, and a webhook endpoint with a current and a previous secret.
    Order live1 = Orders.pending("acme", now);
    Order live2 = Orders.pending("globex", now);
    Order archived = Orders.pending("acme", now);
    Order redacted = Orders.pending("acme", now);
    for (Order o : List.of(live1, live2, archived, redacted)) {
      repo.insert(o);
    }
    finish(archived.id());
    finish(redacted.id());
    assertThat(archiveAll()).isEqualTo(2);
    Optional<Order> done = tx.execute(status -> repo.redact("acme", redacted.id(), now));
    assertThat(done).isPresent();
    Order legacy = Orders.pending("acme", now);
    new OrderRepository(jdbc, json, new FieldCipher(SecretBox.of(TEST1)), false).insert(legacy);
    assertThat(rows("orders")).contains("Alice Example");

    WebhookEndpointService.Created hook =
        endpoints.create("acme", "https://hooks.example.com/in", List.of("*"), null);
    WebhookEndpointService.Rotated rotation =
        endpoints.rotateSecret("acme", hook.endpoint().id(), Duration.ofHours(1));
    List<String> secrets = endpoints.signingSecrets("acme", hook.endpoint().id(), now);
    assertThat(secrets).containsExactly(rotation.secret(), hook.secret());

    // Rotate: test2 seals, test1 still opens. Batches of 2, so every store takes several.
    Rotated r = rotated(TEST2 + "," + TEST1);
    FieldReencryptor.Pass pass = r.job().pass();
    assertThat(pass.resealed())
        .containsEntry(FieldReencryptor.Store.ORDERS, 3)
        .containsEntry(FieldReencryptor.Store.ORDERS_ARCHIVE, 1)
        .containsEntry(FieldReencryptor.Store.WEBHOOK_SECRETS, 2);
    assertThat(pass.pending()).isZero();
    assertThat(r.m().get("payflow.reencrypt.pending").gauge().value()).isZero();
    assertThat(r.m().get("payflow.reencrypt.values").tag("table", "orders").counter().count())
        .isEqualTo(3);

    String stored = rows("orders") + rows("orders_archive") + rows("webhook_endpoints");
    assertThat(stored).doesNotContain("Alice Example").doesNotContain(":test1:");
    assertThat(
            jdbc.sql(
                    """
                    SELECT DISTINCT secret_key_id FROM webhook_endpoints
                    UNION SELECT previous_secret_key_id FROM webhook_endpoints
                    """)
                .query(String.class)
                .list())
        .containsExactly("test2");

    // A second pass finds nothing.
    assertThat(r.job().pass().total()).isZero();

    // test1 is gone: everything still reads the same.
    Rotated after = rotated(TEST2);
    for (Order o : List.of(live1, live2, archived, legacy)) {
      assertThat(after.orders().findById(o.id()).orElseThrow().shippingAddress())
          .as(o.id().toString())
          .isEqualTo(Orders.ADDRESS);
    }
    assertThat(after.orders().findById(redacted.id()).orElseThrow().shippingAddress().name())
        .isNull();
    SecretBox only2 = SecretBox.of(TEST2);
    String context = "webhook_endpoints.secret\nacme\n" + hook.endpoint().id();
    assertThat(
            endpointRepo.secrets("acme", hook.endpoint().id(), now).stream()
                .map(s -> only2.open(s, context))
                .toList())
        .isEqualTo(secrets);
  }

  @Test
  void aValueThatDoesNotOpenIsSkippedAndCountedWhileTheRestMove() {
    Order good = Orders.pending("acme", now);
    Order bad = Orders.pending("acme", now);
    repo.insert(good);
    repo.insert(bad);
    String other = sealedAddress(good.id());
    jdbc.sql("UPDATE orders SET shipping_address_sealed = :v WHERE id = :id")
        .param("v", other)
        .param("id", bad.id())
        .update();

    Rotated r = rotated(TEST2 + "," + TEST1);
    FieldReencryptor.Pass pass = r.job().pass();
    assertThat(pass.resealed()).containsEntry(FieldReencryptor.Store.ORDERS, 1);
    assertThat(pass.failed()).containsEntry(FieldReencryptor.Store.ORDERS, 1);
    assertThat(pass.pending()).isEqualTo(1);
    assertThat(FieldCipher.keyId(sealedAddress(good.id()))).isEqualTo("test2");
    assertThat(FieldCipher.keyId(sealedAddress(bad.id()))).isEqualTo("test1");
    assertThat(r.m().get("payflow.reencrypt.failures").tag("table", "orders").counter().count())
        .isEqualTo(1);
  }

  @Test
  void anArchivedRowAcceptsResealingAndNothingElse() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    finish(o.id());
    archiveAll();
    Rotated r = rotated(TEST2 + "," + TEST1);
    assertThat(r.job().pass().resealed()).containsEntry(FieldReencryptor.Store.ORDERS_ARCHIVE, 1);
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        UPDATE orders_archive SET shipping_address_sealed = :v, version = 9
                        WHERE id = :id
                        """)
                    .param("v", sealedAddress(o.id()))
                    .param("id", o.id())
                    .update())
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("archive_immutable");
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        UPDATE orders_archive
                        SET shipping_address = '{"country": "DE"}' WHERE id = :id
                        """)
                    .param("id", o.id())
                    .update())
        .isInstanceOf(DataIntegrityViolationException.class)
        .hasMessageContaining("archive_immutable");
  }

  /** The job's lookup reads the partial expression index, not the table. */
  @Test
  void findingStaleAddressesUsesTheKeyIndex() {
    for (int i = 0; i < 200; i++) {
      repo.insert(Orders.pending("acme", now));
    }
    jdbc.sql("ANALYZE orders").update();
    String plan =
        tx.execute(
            status -> {
              jdbc.sql("SET LOCAL enable_seqscan = off").update();
              return String.join(
                  "\n",
                  jdbc.sql(
                          """
                          EXPLAIN SELECT count(*) FROM orders
                          WHERE redacted_at IS NULL
                            AND (split_part(shipping_address_sealed, ':', 3)
                                     = ANY (CAST(:keys AS text[]))
                                 OR (:unsealed
                                     AND split_part(shipping_address_sealed, ':', 3) IS NULL))
                          """)
                      .param("keys", new String[] {"test0"})
                      .param("unsealed", true)
                      .query(String.class)
                      .list());
            });
    assertThat(plan).contains("orders_address_key");
    assertThat(repo.countStaleAddresses(false, List.of("test0"), true)).isZero();
    assertThat(repo.countStaleAddresses(false, List.of("test1"), false)).isEqualTo(200);
  }
}
