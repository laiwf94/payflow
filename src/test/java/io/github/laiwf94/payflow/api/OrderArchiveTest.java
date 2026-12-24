package io.github.laiwf94.payflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.ArchiveProperties;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderArchiver;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;

/**
 * Archiving finished orders, over HTTP, with the saga, the refund worker, the outbox relay and the
 * timeline consumer running: orders move to the archive tables in batches of 500 and answer every
 * read exactly as before, and a refund or redaction of an archived order moves it back and carries
 * on.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "payflow.saga.enabled=true",
      "payflow.outbox.enabled=true",
      "payflow.timeline.enabled=true",
      "payflow.archive.after=0s"
    })
@DirtiesContext
class OrderArchiveTest {

  private static final Duration SETTLE = Duration.ofSeconds(30);

  @LocalServerPort int port;
  @Autowired JdbcClient jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired OrderRepository orders;

  /** The application's archiver, which archives every finished order ({@code after} is 0). */
  @Autowired OrderArchiver archiver;

  private Api api;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    api = new Api(port, TestKeys.ACME);
  }

  private OrderArchiver archiver(Duration after, int batchSize) {
    return new OrderArchiver(
        jdbc,
        tx,
        new ArchiveProperties(false, after, batchSize, Duration.ofMinutes(1), 100),
        Clock.systemUTC(),
        new SimpleMeterRegistry());
  }

  private long count(String table) {
    return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
  }

  /**
   * {@code n} completed orders written straight to the database, each walked through the saga's
   * states so every constraint and trigger sees a real history, last changed at {@code changed}.
   * With a {@code referencePrefix}, order {@code i} has the reference prefix + i.
   */
  private List<UUID> completed(String merchant, int n, Instant changed, String referencePrefix) {
    // One transaction, so the running saga never sees them pending and takes them.
    return tx.execute(status -> walk(merchant, n, changed, referencePrefix));
  }

  private List<UUID> walk(String merchant, int n, Instant changed, String referencePrefix) {
    Instant created = changed.minus(Duration.ofHours(1)).truncatedTo(ChronoUnit.MICROS);
    List<UUID> ids = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      Order o = Orders.pending(merchant, created.plusMillis(i));
      ids.add(o.id());
      orders.insert(o);
      if (referencePrefix != null) {
        jdbc.sql("UPDATE orders SET merchant_reference = :ref WHERE id = :id")
            .param("ref", referencePrefix + i)
            .param("id", o.id())
            .update();
      }
    }
    UUID[] all = ids.toArray(UUID[]::new);
    for (String step :
        List.of(
            "state = 'INVENTORY_RESERVED', reservation_id = 'res-' || id",
            "state = 'PAYMENT_AUTHORIZED', payment_id = 'pay-' || id",
            "state = 'PAYMENT_CAPTURED', captured_minor = amount_minor",
            "state = 'COMPLETED', shipment_id = 'shp-' || id, tracking_number = 'trk-' || id,"
                + " next_attempt_at = NULL, version = version + 4, updated_at = :changed")) {
      jdbc.sql("UPDATE orders SET " + step + " WHERE id = ANY (CAST(:ids AS uuid[]))")
          .param("ids", all)
          .param("changed", changed.atOffset(ZoneOffset.UTC))
          .update();
    }
    return ids;
  }

  /** Every page of the merchant's listing, 100 at a time. */
  private List<JsonNode> listing(Api as) {
    List<JsonNode> out = new ArrayList<>();
    String cursor = null;
    do {
      Api.Response page =
          as.get("/v1/orders?limit=100" + (cursor == null ? "" : "&cursor=" + cursor));
      assertThat(page.status()).as(page.body()).isEqualTo(200);
      page.json().get("data").forEach(out::add);
      cursor =
          page.json().get("has_more").asBoolean()
              ? page.json().get("next_cursor").asString()
              : null;
    } while (cursor != null);
    return out;
  }

  private JsonNode awaitState(String id, String state) {
    await()
        .atMost(SETTLE)
        .until(() -> api.get("/v1/orders/" + id).json().get("state").asString().equals(state));
    return api.get("/v1/orders/" + id).json();
  }

  private String create(String body) {
    Api.Response r = api.post("/v1/orders", body);
    assertThat(r.status()).as(r.body()).isEqualTo(201);
    return r.json().get("id").asString();
  }

  private boolean archived(String id) {
    return jdbc.sql("SELECT count(*) FROM orders_archive WHERE id = :id")
            .param("id", UUID.fromString(id))
            .query(Long.class)
            .single()
        == 1;
  }

  @Test
  void finishedOrdersMoveInBatchesOf500AndEveryReadAnswersAsBefore() {
    Instant now = Instant.now();
    Instant longAgo = now.minus(Duration.ofDays(40));
    List<UUID> due = new ArrayList<>(completed("acme", 900, longAgo, null));
    due.addAll(completed("globex", 300, longAgo, null));
    List<UUID> recent = completed("acme", 40, now.minus(Duration.ofDays(10)), null);
    // A live order, due tomorrow so the running saga leaves it as it is while the test compares.
    Order live = Orders.pending("acme", now.truncatedTo(ChronoUnit.MICROS));
    tx.executeWithoutResult(
        status -> {
          orders.insert(live);
          jdbc.sql("UPDATE orders SET next_attempt_at = now() + interval '1 day' WHERE id = :id")
              .param("id", live.id())
              .update();
        });
    // A refund still running keeps its order live, however old the order's last change.
    UUID refunding = due.removeFirst();
    jdbc.sql(
            """
            INSERT INTO refunds (id, order_id, amount_minor, state, created_at, updated_at,
                next_attempt_at)
            VALUES (gen_random_uuid(), :order, 100, 'PENDING', now(), now(), now() + interval '1 h')
            """)
        .param("order", refunding)
        .update();

    Api globex = api.as(TestKeys.GLOBEX);
    List<JsonNode> acmeBefore = listing(api);
    List<JsonNode> globexBefore = listing(globex);
    assertThat(acmeBefore).hasSize(941);
    assertThat(globexBefore).hasSize(300);
    List<UUID> sample = new ArrayList<>();
    for (int i = 0; i < due.size(); i += 37) {
      sample.add(due.get(i));
    }
    Map<UUID, JsonNode> before = new java.util.HashMap<>();
    for (UUID id : sample) {
      before.put(id, readAs(id));
    }

    OrderArchiver thirtyDays = archiver(Duration.ofDays(30), 500);
    assertThat(thirtyDays.archiveBatch()).isEqualTo(500);
    assertThat(count("orders_archive")).isEqualTo(500);
    assertThat(count("payments_archive")).isEqualTo(500);
    // Mid-way, half archived and half live, the listing is still every order exactly once.
    assertThat(listing(api)).isEqualTo(acmeBefore);
    assertThat(thirtyDays.round()).isEqualTo(699);
    assertThat(thirtyDays.round()).isZero();

    assertThat(count("orders_archive")).isEqualTo(1199);
    assertThat(count("payments_archive")).isEqualTo(1199);
    assertThat(jdbc.sql("SELECT id FROM orders ORDER BY id").query(UUID.class).list())
        .containsExactlyInAnyOrderElementsOf(
            java.util.stream.Stream.concat(
                    recent.stream(), java.util.stream.Stream.of(live.id(), refunding))
                .toList());
    assertThat(count("payments")).isEqualTo(42);
    assertThat(count("refunds")).isEqualTo(1);

    assertThat(listing(api)).isEqualTo(acmeBefore);
    assertThat(listing(globex)).isEqualTo(globexBefore);
    for (UUID id : sample) {
      assertThat(readAs(id)).as(id.toString()).isEqualTo(before.get(id));
    }
    // A filtered listing reads both tables too: completed orders, created in a window.
    Api.Response completed = api.get("/v1/orders?state=COMPLETED&limit=100");
    assertThat(completed.json().get("data")).hasSize(100);
    assertThat(api.as(TestKeys.GLOBEX).get("/v1/orders/" + due.getFirst()).status())
        .as("another merchant's archived order is not found")
        .isEqualTo(404);
  }

  /** The order as its merchant reads it, whichever merchant that is. */
  private JsonNode readAs(UUID id) {
    Api.Response r = api.get("/v1/orders/" + id);
    if (r.status() == 404) {
      r = api.as(TestKeys.GLOBEX).get("/v1/orders/" + id);
    }
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    return r.json();
  }

  @Test
  void anArchivedSplitOrderWithRefundsReadsAsBeforeAndARefundMovesItBack() {
    String split =
        create(
            Api.splitOrderBody(
                """
                [{"payment_method":"pm_giftcard_ok","amount":1000},
                 {"payment_method":"pm_card_ok","amount":1500}]"""));
    String declined = create(Api.orderBody("pm_card_declined", "12345"));
    awaitState(split, "COMPLETED");
    awaitState(declined, "FAILED");
    Api.Response refund =
        api.post(
            "/v1/orders/" + split + "/refunds", "{\"lines\":[{\"sku\":\"sku-1\",\"quantity\":1}]}");
    assertThat(refund.status()).as(refund.body()).isEqualTo(202);
    awaitState(split, "PARTIALLY_REFUNDED");
    // The timeline is written by a consumer behind the outbox relay, so it can trail the state.
    await()
        .atMost(SETTLE)
        .until(
            () ->
                api.get("/v1/orders/" + split + "/events")
                    .body()
                    .contains("\"order.partially_refunded\""));

    JsonNode splitBefore = api.get("/v1/orders/" + split).json();
    JsonNode declinedBefore = api.get("/v1/orders/" + declined).json();
    JsonNode refundsBefore = api.get("/v1/orders/" + split + "/refunds").json();
    JsonNode eventsBefore = api.get("/v1/orders/" + split + "/events").json();
    List<JsonNode> listBefore = listing(api);

    assertThat(archiver.round()).isEqualTo(2);
    assertThat(archived(split)).isTrue();
    assertThat(archived(declined)).isTrue();
    assertThat(count("orders") + count("payments") + count("refunds")).isZero();
    assertThat(count("refund_allocations")).isZero();
    assertThat(count("refund_allocations_archive")).isEqualTo(1);

    assertThat(api.get("/v1/orders/" + split).json()).isEqualTo(splitBefore);
    assertThat(api.get("/v1/orders/" + declined).json()).isEqualTo(declinedBefore);
    assertThat(api.get("/v1/orders/" + split + "/refunds").json()).isEqualTo(refundsBefore);
    assertThat(api.get("/v1/orders/" + split + "/events").json()).isEqualTo(eventsBefore);
    assertThat(listing(api)).isEqualTo(listBefore);

    // Cancel and capture find the archived order and refuse it as before.
    Api.Response cancel = api.post("/v1/orders/" + declined + "/cancel", null);
    assertThat(cancel.status()).isEqualTo(409);
    assertThat(cancel.errorCode()).isEqualTo("order_not_cancellable");
    assertThat(archived(declined)).isTrue();

    // A refund of the archived order moves it back, with its tenders and earlier refund, and the
    // new refund is split across the tenders like any other.
    Api.Response more = api.post("/v1/orders/" + split + "/refunds", "{\"amount\":1500}");
    assertThat(more.status()).as(more.body()).isEqualTo(202);
    assertThat(archived(split)).isFalse();
    JsonNode after = awaitState(split, "REFUNDED");
    assertThat(after.at("/payment/refunded_amount").asLong()).isEqualTo(2500);
    assertThat(after.get("tenders")).hasSize(2);
    assertThat(
            after.get("tenders").get(0).get("refunded_amount").asLong()
                + after.get("tenders").get(1).get("refunded_amount").asLong())
        .isEqualTo(2500);
    assertThat(api.get("/v1/orders/" + split + "/refunds").json().get("data")).hasSize(2);
    await()
        .atMost(SETTLE)
        .until(
            () ->
                api.get("/v1/orders/" + split + "/events").json().get("data").size()
                    > eventsBefore.get("data").size());

    // Once finished again it archives again, refunds and all, and still reads the same.
    JsonNode refunded = api.get("/v1/orders/" + split).json();
    assertThat(archiver.round()).isEqualTo(1);
    assertThat(archived(split)).isTrue();
    assertThat(count("refunds_archive")).isEqualTo(2);
    assertThat(api.get("/v1/orders/" + split).json()).isEqualTo(refunded);

    // A refund of a fully refunded archived order is refused, and the order, wherever the refusal
    // left it, archives again unchanged.
    Api.Response none = api.post("/v1/orders/" + split + "/refunds", "{\"amount\":1}");
    assertThat(none.status()).isEqualTo(409);
    assertThat(none.errorCode()).isEqualTo("order_not_refundable");
    archiver.round();
    assertThat(archived(split)).isTrue();
    assertThat(api.get("/v1/orders/" + split).json()).isEqualTo(refunded);
  }

  @Test
  void refundsRacingOnAnArchivedOrderMoveItBackOnceAndAllSettle() throws Exception {
    String id = create(Api.orderBody());
    awaitState(id, "COMPLETED");
    assertThat(archiver.round()).isEqualTo(1);

    int racers = 6;
    CyclicBarrier start = new CyclicBarrier(racers);
    ExecutorService pool = Executors.newFixedThreadPool(racers);
    try {
      List<Future<Api.Response>> results = new ArrayList<>();
      for (int i = 0; i < racers; i++) {
        results.add(
            pool.submit(
                () -> {
                  start.await();
                  return api.post("/v1/orders/" + id + "/refunds", "{\"amount\":100}");
                }));
      }
      for (Future<Api.Response> f : results) {
        Api.Response r = f.get();
        assertThat(r.status()).as(r.body()).isEqualTo(202);
      }
    } finally {
      pool.shutdownNow();
    }
    await()
        .atMost(SETTLE)
        .until(
            () ->
                api.get("/v1/orders/" + id).json().at("/payment/refunded_amount").asLong() == 600);
    assertThat(archived(id)).isFalse();
    assertThat(count("orders")).isEqualTo(1);
    assertThat(count("payments")).isEqualTo(1);
    assertThat(api.get("/v1/orders/" + id).json().get("state").asString())
        .isEqualTo("PARTIALLY_REFUNDED");
  }

  @Test
  void redactingAnArchivedOrderErasesTheAddressEverywhere() {
    String id = create(Api.orderBody("pm_card_ok", "ZX9 4QQ"));
    awaitState(id, "COMPLETED");
    assertThat(archiver.round()).isEqualTo(1);
    String street = "1 Main Street";
    // Archived, the address is held only encrypted: no table has the street in the clear.
    assertThat(holding(street)).isEmpty();
    assertThat(sealedAddress(id)).startsWith("sealed:v1:");

    Api.Response redacted = api.post("/v1/orders/" + id + "/redact", null);
    assertThat(redacted.status()).as(redacted.body()).isEqualTo(200);
    assertThat(redacted.json().get("shipping_address").toString())
        .isEqualTo("{\"country\":\"NL\"}");
    assertThat(holding(street)).isEmpty();
    assertThat(holding("ZX9 4QQ")).isEmpty();
    assertThat(sealedAddress(id)).as("the encrypted copy is dropped too").isNull();

    // The timeline is written by a consumer behind the outbox relay, so the first redaction's
    // event can reach it after the snapshot below and look like a write by the second.
    await()
        .atMost(SETTLE)
        .until(() -> api.get("/v1/orders/" + id + "/events").body().contains("\"order.redacted\""));

    // Archived again, a second redaction answers the same, leaves it archived and writes nothing.
    assertThat(archiver.round()).isEqualTo(1);
    long events = count("order_timeline") + count("outbox");
    Api.Response again = api.post("/v1/orders/" + id + "/redact", null);
    assertThat(again.status()).isEqualTo(200);
    assertThat(again.json()).isEqualTo(redacted.json());
    assertThat(archived(id)).isTrue();
    assertThat(count("order_timeline") + count("outbox")).isEqualTo(events);
  }

  /** The order's encrypted address, live or archived; null when it has none. */
  private String sealedAddress(String id) {
    return jdbc.sql(
            """
            SELECT shipping_address_sealed FROM orders WHERE id = :id
            UNION ALL SELECT shipping_address_sealed FROM orders_archive WHERE id = :id
            """)
        .param("id", UUID.fromString(id))
        .query((rs, n) -> java.util.Optional.ofNullable(rs.getString(1)))
        .single()
        .orElse(null);
  }

  /**
   * Tables with a row whose text form contains {@code value}. Stored answers are left to {@link
   * OrderRedactionTest}: this order was created without an idempotency key, so it has none, and
   * other test classes sharing the database keep theirs.
   */
  private List<String> holding(String value) {
    List<String> out = new ArrayList<>();
    for (String table :
        jdbc.sql(
                """
                SELECT quote_ident(c.relname) FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
                  AND c.relname <> 'idempotency_keys'
                """)
            .query(String.class)
            .list()) {
      if (jdbc.sql("SELECT count(*) FROM " + table + " t WHERE strpos(t::text, :v) > 0")
              .param("v", value)
              .query(Long.class)
              .single()
          > 0) {
        out.add(table);
      }
    }
    return out;
  }

  @Test
  void aReferenceHeldByAnArchivedOrderStaysTaken() {
    String id = create(Api.orderBody("cart-archived-1"));
    awaitState(id, "COMPLETED");
    assertThat(archiver.round()).isEqualTo(1);

    Api.Response again = api.post("/v1/orders", Api.orderBody("cart-archived-1"));
    assertThat(again.status()).isEqualTo(409);
    assertThat(again.errorCode()).isEqualTo("order_reference_in_use");
    assertThat(again.json().at("/error/message").asString())
        .isEqualTo("merchant_reference is already used by order " + id);
    Api.Response found = api.get("/v1/orders?merchant_reference=cart-archived-1");
    assertThat(found.json().get("data")).hasSize(1);
    assertThat(found.json().at("/data/0/id").asString()).isEqualTo(id);
    // Another merchant's reference space is its own.
    assertThat(
            api.as(TestKeys.GLOBEX).post("/v1/orders", Api.orderBody("cart-archived-1")).status())
        .isEqualTo(201);
  }

  /**
   * New orders taking the references of orders the archiver is moving at that moment: each is
   * refused, and no reference ever belongs to two orders across the two tables.
   */
  @Test
  void aReferenceCantBeTakenWhileItsOrderIsBetweenTables() throws Exception {
    int n = 300;
    completed("acme", n, Instant.now().minus(Duration.ofDays(40)), "race-");
    OrderArchiver small = archiver(Duration.ofDays(30), 25);
    ExecutorService pool = Executors.newFixedThreadPool(5);
    try {
      CyclicBarrier start = new CyclicBarrier(5);
      // A batch can come back short while creators hold some references' locks, which ends a
      // round early; the mover keeps going until every order has moved.
      Future<Integer> moving =
          pool.submit(
              () -> {
                start.await();
                int total = 0;
                long deadline = System.nanoTime() + SETTLE.toNanos();
                while (total < n && System.nanoTime() < deadline) {
                  total += small.round();
                }
                return total;
              });
      List<Future<List<Integer>>> creators = new ArrayList<>();
      for (int t = 0; t < 4; t++) {
        int offset = t;
        creators.add(
            pool.submit(
                () -> {
                  start.await();
                  List<Integer> statuses = new ArrayList<>();
                  for (int i = offset; i < n; i += 4) {
                    statuses.add(api.post("/v1/orders", Api.orderBody("race-" + i)).status());
                  }
                  return statuses;
                }));
      }
      assertThat(moving.get()).isEqualTo(n);
      for (Future<List<Integer>> c : creators) {
        assertThat(c.get()).hasSize(n / 4).containsOnly(409);
      }
    } finally {
      pool.shutdownNow();
    }
    assertThat(
            jdbc.sql(
                    """
                    SELECT count(*) FROM (
                        SELECT merchant_reference FROM orders WHERE merchant_reference LIKE 'race-%'
                        UNION ALL
                        SELECT merchant_reference FROM orders_archive
                        WHERE merchant_reference LIKE 'race-%') r
                    GROUP BY merchant_reference HAVING count(*) > 1
                    """)
                .query(Long.class)
                .list())
        .isEmpty();
    assertThat(count("orders_archive")).isEqualTo(n);
  }
}
