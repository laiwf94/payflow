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
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/**
 * Field keys through a whole rotation on the real database, with the failures a rotation can meet:
 * two instances on overlapping key rings reading each other's values, the re-encryption job of both
 * running while orders are written, read, touched, finished, archived and redacted, values whose
 * key is not configured, and values that were tampered with. Each simulated instance is a
 * repository and a job over its own {@link SecretBox}; the application context seals with {@code
 * test1}, like an instance that has not been redeployed yet.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class KeyRotationTest {

  private static final String TEST1 = "test1:yJmprKpoQ1GsL8d4WYey467o5e3NX9aIimve8VXr3UQ=";
  private static final String TEST2_KEY = SecretBox.generateKey();
  private static final String TEST2 = "test2:" + TEST2_KEY;
  private static final String TEST9_KEY = SecretBox.generateKey();
  private static final String TEST9 = "test9:" + TEST9_KEY;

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

  /** One payflow instance as far as field keys go: its key ring, its repository and its job. */
  private record Instance(
      SecretBox box, OrderRepository orders, FieldReencryptor job, SimpleMeterRegistry meters) {

    /** The endpoint's signing secrets as this instance opens them, newest first. */
    List<String> secrets(WebhookEndpointRepository repo, UUID endpoint, Instant at) {
      String context = "webhook_endpoints.secret\nacme\n" + endpoint;
      return repo.secrets("acme", endpoint, at).stream().map(s -> box.open(s, context)).toList();
    }
  }

  private Instance instance(String keys, int batchSize) {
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
            new ReencryptProperties(true, batchSize, Duration.ofMinutes(1), 1_000),
            meters);
    return new Instance(box, orders, job, meters);
  }

  private OrderArchiver archiver(int batchSize) {
    return new OrderArchiver(
        jdbc,
        tx,
        new ArchiveProperties(true, Duration.ofDays(30), batchSize, Duration.ofMinutes(1), 100),
        Clock.systemUTC(),
        new SimpleMeterRegistry());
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

  private void setSealedAddress(UUID id, String value) {
    jdbc.sql("UPDATE orders SET shipping_address_sealed = :v WHERE id = :id")
        .param("v", value)
        .param("id", id)
        .update();
  }

  /** Finishes a live order as declined 40 days ago, so the archiver takes it. */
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
        .param("at", now.minus(Duration.ofDays(40)).atOffset(ZoneOffset.UTC))
        .update();
  }

  private long version(UUID id) {
    return jdbc.sql("SELECT version FROM orders WHERE id = :id")
        .param("id", id)
        .query(Long.class)
        .single();
  }

  /** The key ids of every sealed value left in a table: addresses or webhook secrets. */
  private Set<String> keyIds() {
    return Set.copyOf(
        jdbc.sql(
                """
                SELECT split_part(shipping_address_sealed, ':', 3) FROM orders
                WHERE shipping_address_sealed IS NOT NULL
                UNION SELECT split_part(shipping_address_sealed, ':', 3) FROM orders_archive
                WHERE shipping_address_sealed IS NOT NULL
                UNION SELECT secret_key_id FROM webhook_endpoints
                UNION SELECT previous_secret_key_id FROM webhook_endpoints
                WHERE previous_secret_key_id IS NOT NULL
                """)
            .query(String.class)
            .list());
  }

  /**
   * Overlap: the first deploy of a rotation ({@code old,new}) has every instance open the new key
   * before any seals with it, so whichever instance wrote a value, every other one reads it. An
   * instance left on the old ring alone is the one that can't, which is why that deploy comes
   * first.
   */
  @Test
  void instancesOnOverlappingRingsReadEachOthersValues() {
    Instance before = instance(TEST1, 50);
    Instance first = instance(TEST1 + "," + TEST2, 50);
    Instance second = instance(TEST2 + "," + TEST1, 50);

    Order byFirst = Orders.pending("acme", now);
    Order bySecond = Orders.pending("acme", now);
    first.orders().insert(byFirst);
    second.orders().insert(bySecond);
    assertThat(FieldCipher.keyId(sealedAddress(byFirst.id()))).isEqualTo("test1");
    assertThat(FieldCipher.keyId(sealedAddress(bySecond.id()))).isEqualTo("test2");

    for (Instance reader : List.of(first, second)) {
      for (Order o : List.of(byFirst, bySecond)) {
        assertThat(reader.orders().findById(o.id()).orElseThrow().shippingAddress())
            .isEqualTo(Orders.ADDRESS);
      }
    }
    assertThat(before.orders().findById(byFirst.id()).orElseThrow().shippingAddress())
        .isEqualTo(Orders.ADDRESS);
    assertThatThrownBy(() -> before.orders().findById(bySecond.id()))
        .isInstanceOf(SecretBox.CannotOpen.class)
        .hasMessage("secret key test2 is not configured; add it to PAYFLOW_SECRET_KEYS");

    // A webhook secret sealed on one ring signs on the other, and both of an endpoint's secrets
    // open when the two were sealed under different keys.
    WebhookEndpointService.Created hook =
        endpoints.create("acme", "https://hooks.example.com/in", List.of("*"), null);
    UUID id = hook.endpoint().id();
    String context = "webhook_endpoints.secret\nacme\n" + id;
    String fresh = "whsec_" + UUID.randomUUID();
    tx.executeWithoutResult(
        s ->
            endpointRepo.rotate(
                "acme", id, second.box().seal(fresh, context), now.plus(Duration.ofHours(1)), now));
    assertThat(
            jdbc.sql("SELECT secret_key_id || ',' || previous_secret_key_id FROM webhook_endpoints")
                .query(String.class)
                .single())
        .isEqualTo("test2,test1");
    for (Instance reader : List.of(first, second)) {
      assertThat(reader.secrets(endpointRepo, id, now)).containsExactly(fresh, hook.secret());
    }
  }

  /**
   * Rotation mid-run. Two instances on overlapping rings write, read and touch orders while the
   * archiver moves finished ones and redactions empty them, and both instances' jobs run at once,
   * each resealing toward its own sealing key. No read fails, no write is lost, the job never moves
   * an order's version, and once the last instance is on the new ring its job leaves nothing under
   * the old key, so the old key can go.
   */
  @Test
  void rotatingMidRunFailsNoReadAndLosesNoWrite() throws Exception {
    // Before the rotation: orders and webhook endpoints, all under test1.
    List<UUID> seeded = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      Order o = Orders.pending("acme", now);
      repo.insert(o);
      seeded.add(o.id());
    }
    Map<UUID, List<String>> secrets = new ConcurrentHashMap<>();
    for (int i = 0; i < 12; i++) {
      WebhookEndpointService.Created c =
          endpoints.create("acme", "https://hooks.example.com/" + i, List.of("*"), null);
      String rotated =
          i % 2 == 0
              ? endpoints.rotateSecret("acme", c.endpoint().id(), Duration.ofHours(1)).secret()
              : null;
      secrets.put(
          c.endpoint().id(), rotated == null ? List.of(c.secret()) : List.of(rotated, c.secret()));
    }

    // The orders that will be finished (and archived, half of them redacted), and the ones that
    // stay live and get touched, whose versions must come out exact.
    List<UUID> toFinish = seeded.subList(0, 150);
    List<UUID> toTouch = seeded.subList(150, 300);
    Map<UUID, Long> startVersion = new ConcurrentHashMap<>();
    toTouch.forEach(id -> startVersion.put(id, version(id)));
    Map<UUID, AtomicInteger> touches = new ConcurrentHashMap<>();
    Set<UUID> redacted = ConcurrentHashMap.newKeySet();

    Instance first = instance(TEST1 + "," + TEST2, 7);
    Instance second = instance(TEST2 + "," + TEST1, 7);
    List<UUID> known = new CopyOnWriteArrayList<>(seeded);
    List<String> failures = Collections.synchronizedList(new ArrayList<>());
    AtomicInteger reads = new AtomicInteger();
    AtomicInteger signs = new AtomicInteger();
    AtomicBoolean stop = new AtomicBoolean();
    AtomicBoolean finisherDone = new AtomicBoolean();
    OrderArchiver archiver = archiver(20);

    ExecutorService pool = Executors.newFixedThreadPool(9);
    List<Future<?>> work = new ArrayList<>();
    try {
      for (Instance writer : List.of(first, second)) {
        work.add(
            pool.submit(
                () -> {
                  while (!stop.get()) {
                    Order o = Orders.pending("acme", now);
                    writer.orders().insert(o);
                    known.add(o.id());
                  }
                }));
      }
      for (int r = 0; r < 2; r++) {
        work.add(
            pool.submit(
                () -> {
                  ThreadLocalRandom rnd = ThreadLocalRandom.current();
                  while (!stop.get()) {
                    UUID id = known.get(rnd.nextInt(known.size()));
                    Instance reader = rnd.nextBoolean() ? first : second;
                    try {
                      Order o = reader.orders().findById(id).orElseThrow();
                      boolean ok =
                          o.redactedAt() == null
                              ? o.shippingAddress().equals(Orders.ADDRESS)
                              : o.shippingAddress().name() == null;
                      if (!ok) {
                        failures.add("read " + id + ": " + o.shippingAddress());
                      }
                      reads.incrementAndGet();
                    } catch (RuntimeException e) {
                      failures.add("read " + id + ": " + e);
                    }
                  }
                }));
      }
      work.add(
          pool.submit(
              () -> {
                ThreadLocalRandom rnd = ThreadLocalRandom.current();
                List<UUID> ids = List.copyOf(secrets.keySet());
                while (!stop.get()) {
                  UUID id = ids.get(rnd.nextInt(ids.size()));
                  Instance signer = rnd.nextBoolean() ? first : second;
                  try {
                    List<String> got = signer.secrets(endpointRepo, id, now);
                    if (!got.equals(secrets.get(id))) {
                      failures.add("sign " + id + ": other secrets");
                    }
                    signs.incrementAndGet();
                  } catch (RuntimeException e) {
                    failures.add("sign " + id + ": " + e);
                  }
                }
              }));
      work.add(
          pool.submit(
              () -> {
                ThreadLocalRandom rnd = ThreadLocalRandom.current();
                while (!stop.get()) {
                  UUID id = toTouch.get(rnd.nextInt(toTouch.size()));
                  if (first.orders().touch(id, now).isPresent()) {
                    touches.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
                  }
                }
              }));
      work.add(
          pool.submit(
              () -> {
                // Finish each order; redact every other one, some before and some after the
                // archiver has moved it; run archiver rounds in between.
                for (int i = 0; i < toFinish.size() && !stop.get(); i++) {
                  UUID id = toFinish.get(i);
                  finish(id);
                  if (i % 10 == 9) {
                    archiver.round();
                  }
                  if (i % 2 == 0 && i >= 10) {
                    UUID earlier = toFinish.get(i - 10);
                    Optional<Order> done =
                        tx.execute(s -> second.orders().redact("acme", earlier, now));
                    if (done == null || done.isEmpty()) {
                      failures.add("redact " + earlier + ": nothing redacted");
                    } else {
                      redacted.add(earlier);
                    }
                  }
                }
                archiver.round();
                finisherDone.set(true);
              }));
      for (Instance runner : List.of(first, second)) {
        work.add(
            pool.submit(
                () -> {
                  while (!stop.get()) {
                    runner.job().pass();
                  }
                }));
      }

      // Until every order is finished and its redaction done, and then many more passes.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      while (!finisherDone.get() && System.nanoTime() < deadline) {
        Thread.sleep(50);
      }
      Thread.sleep(500);
    } finally {
      stop.set(true);
      pool.shutdown();
    }
    assertThat(pool.awaitTermination(60, TimeUnit.SECONDS)).isTrue();
    for (Future<?> f : work) {
      f.get();
    }

    assertThat(failures).isEmpty();
    assertThat(finisherDone).isTrue();
    assertThat(redacted).hasSize(70);
    assertThat(reads.get()).isGreaterThan(500);
    assertThat(signs.get()).isGreaterThan(100);
    assertThat(known.size()).isGreaterThan(seeded.size() + 100);
    double resealedByFirst =
        first.meters().get("payflow.reencrypt.values").counters().stream()
            .mapToDouble(c -> c.count())
            .sum();
    double resealedBySecond =
        second.meters().get("payflow.reencrypt.values").counters().stream()
            .mapToDouble(c -> c.count())
            .sum();
    assertThat(resealedBySecond).isGreaterThanOrEqualTo(seeded.size() - redacted.size());
    assertThat(resealedByFirst)
        .as("the instance still sealing test1 resealed backwards")
        .isPositive();

    // The first instance is redeployed onto the new ring: only the second's job is left, and one
    // pass moves everything the first left behind.
    FieldReencryptor.Pass last = second.job().pass();
    assertThat(last.failed().values()).containsOnly(0);
    assertThat(last.pending()).isZero();
    assertThat(second.job().pass().total()).isZero();
    assertThat(keyIds()).containsExactly("test2");
    assertThat(rows("orders") + rows("orders_archive") + rows("webhook_endpoints"))
        .doesNotContain("Alice Example")
        .doesNotContain(":test1:");

    // Nothing was lost: every order reads the same on the new key alone, redactions held, and a
    // touched order's version moved by its touches only.
    Instance after = instance(TEST2, 7);
    for (UUID id : known) {
      Order o = after.orders().findById(id).orElseThrow();
      if (redacted.contains(id)) {
        assertThat(o.redactedAt()).as(id.toString()).isNotNull();
        assertThat(o.shippingAddress().name()).isNull();
        assertThat(sealedAddress(id)).isNull();
      } else {
        assertThat(o.shippingAddress()).as(id.toString()).isEqualTo(Orders.ADDRESS);
      }
    }
    // The archiver skips rows a job holds; with everything stopped, a last round takes them.
    archiver.round();
    assertThat(
            jdbc.sql("SELECT count(*) FROM orders_archive").query(Long.class).single()
                + redacted.size())
        .isEqualTo(toFinish.size());
    for (UUID id : toTouch) {
      int n = touches.containsKey(id) ? touches.get(id).get() : 0;
      assertThat(version(id)).as(id.toString()).isEqualTo(startVersion.get(id) + n);
    }
    for (Map.Entry<UUID, List<String>> e : secrets.entrySet()) {
      assertThat(after.secrets(endpointRepo, e.getKey(), now)).isEqualTo(e.getValue());
    }
  }

  /**
   * A value whose key is not configured, one that was tampered with, and one relabelled as sealed
   * by another configured key all fail to open, with messages that carry neither key nor
   * ciphertext. The job reseals around them, counts the tampered ones it tried, and leaves values
   * under a key it doesn't know alone; once that key is configured again they read and move.
   */
  @Test
  void unknownKeysAndTamperedValuesFailClosedAndTheRestStillMove() {
    Instance old = instance(TEST9 + "," + TEST1, 50);
    Order unknownKey = Orders.pending("acme", now);
    old.orders().insert(unknownKey);
    Order tampered = Orders.pending("acme", now);
    Order relabelled = Orders.pending("acme", now);
    Order good = Orders.pending("acme", now);
    for (Order o : List.of(tampered, relabelled, good)) {
      repo.insert(o);
    }
    String original = sealedAddress(tampered.id());
    String[] parts = original.split(":", -1);
    byte[] ct = Base64.getDecoder().decode(parts[4]);
    ct[ct.length / 2] ^= 0x20;
    setSealedAddress(
        tampered.id(),
        String.join(":", parts[0], parts[1], parts[2], parts[3])
            + ":"
            + Base64.getEncoder().encodeToString(ct));
    setSealedAddress(relabelled.id(), sealedAddress(relabelled.id()).replace(":test1:", ":test2:"));

    WebhookEndpointService.Created goodHook =
        endpoints.create("acme", "https://hooks.example.com/good", List.of("*"), null);
    WebhookEndpointService.Created badHook =
        endpoints.create("acme", "https://hooks.example.com/bad", List.of("*"), null);
    jdbc.sql(
            """
            UPDATE webhook_endpoints
            SET secret_ciphertext = set_byte(secret_ciphertext, 2,
                                             get_byte(secret_ciphertext, 2) # 1)
            WHERE id = :id
            """)
        .param("id", badHook.endpoint().id())
        .update();

    Instance rotated = instance(TEST2 + "," + TEST1, 50);
    List<String> messages = new ArrayList<>();
    for (Order o : List.of(unknownKey, tampered, relabelled)) {
      Throwable t =
          org.assertj.core.api.Assertions.catchThrowable(() -> rotated.orders().findById(o.id()));
      assertThat(t).as(o.id().toString()).isInstanceOf(SecretBox.CannotOpen.class);
      messages.add(t.getMessage());
    }
    Throwable sign =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> rotated.secrets(endpointRepo, badHook.endpoint().id(), now));
    assertThat(sign).isInstanceOf(SecretBox.CannotOpen.class);
    messages.add(sign.getMessage());
    assertThat(messages)
        .containsExactly(
            "secret key test9 is not configured; add it to PAYFLOW_SECRET_KEYS",
            "sealed value doesn't open: tampered with, or sealed for another row",
            "sealed value doesn't open: tampered with, or sealed for another row",
            "sealed value doesn't open: tampered with, or sealed for another row");
    for (String m : messages) {
      for (String secret :
          List.of(TEST1.substring(6), TEST2_KEY, TEST9_KEY, parts[3], parts[4], "Alice")) {
        assertThat(m).doesNotContain(secret);
      }
    }

    FieldReencryptor.Pass pass = rotated.job().pass();
    assertThat(pass.resealed())
        .containsEntry(FieldReencryptor.Store.ORDERS, 1)
        .containsEntry(FieldReencryptor.Store.WEBHOOK_SECRETS, 1);
    assertThat(pass.failed())
        .as("only the tampered values sealed by the retired key are tried")
        .containsEntry(FieldReencryptor.Store.ORDERS, 1)
        .containsEntry(FieldReencryptor.Store.WEBHOOK_SECRETS, 1);
    assertThat(pass.pending()).isEqualTo(2);
    assertThat(FieldCipher.keyId(sealedAddress(good.id()))).isEqualTo("test2");
    assertThat(rotated.secrets(endpointRepo, goodHook.endpoint().id(), now))
        .containsExactly(goodHook.secret());
    assertThat(FieldCipher.keyId(sealedAddress(unknownKey.id()))).isEqualTo("test9");
    assertThat(FieldCipher.keyId(sealedAddress(tampered.id()))).isEqualTo("test1");
    assertThat(FieldCipher.keyId(sealedAddress(relabelled.id()))).isEqualTo("test2");
    assertThat(
            rotated
                .meters()
                .get("payflow.reencrypt.failures")
                .tag("table", "webhook_endpoints")
                .counter()
                .count())
        .isEqualTo(1);

    // A second pass skips nothing it didn't before: the tampered values fail again, still counted.
    FieldReencryptor.Pass again = rotated.job().pass();
    assertThat(again.total()).isZero();
    assertThat(again.failed().values().stream().mapToInt(Integer::intValue).sum()).isEqualTo(2);

    // The key that sealed the unknown value comes back as a retired key: it reads and moves on.
    Instance restored = instance(TEST2 + "," + TEST1 + "," + TEST9, 50);
    assertThat(restored.orders().findById(unknownKey.id()).orElseThrow().shippingAddress())
        .isEqualTo(Orders.ADDRESS);
    assertThat(restored.job().pass().resealed()).containsEntry(FieldReencryptor.Store.ORDERS, 1);
    assertThat(FieldCipher.keyId(sealedAddress(unknownKey.id()))).isEqualTo("test2");
    assertThat(
            instance(TEST2, 50).orders().findById(unknownKey.id()).orElseThrow().shippingAddress())
        .isEqualTo(Orders.ADDRESS);

    // The tampered and relabelled ones stay unreadable on every ring: nothing guesses a value.
    for (Instance any : List.of(restored, instance(TEST1, 50), instance(TEST2, 50))) {
      assertThatThrownBy(() -> any.orders().findById(tampered.id()))
          .isInstanceOf(SecretBox.CannotOpen.class);
      assertThatThrownBy(() -> any.orders().findById(relabelled.id()))
          .isInstanceOf(SecretBox.CannotOpen.class);
    }
  }
}
