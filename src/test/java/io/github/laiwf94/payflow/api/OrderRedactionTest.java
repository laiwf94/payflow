package io.github.laiwf94.payflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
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
import tools.jackson.databind.JsonNode;

/**
 * Erasing a customer's personal data, over HTTP, with the saga, the refund worker, the outbox
 * relay, the timeline consumer and the webhook dispatcher all running: after a redaction no table
 * in the database holds any of the original address values, replays show the redacted order, the
 * order's money and refunds carry on, and the redaction is one event, once.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "payflow.saga.enabled=true",
      "payflow.outbox.enabled=true",
      "payflow.timeline.enabled=true",
      "payflow.webhooks.enabled=true",
      "payflow.webhooks.poll-interval=100ms"
    })
@DirtiesContext
class OrderRedactionTest {

  private static final Duration SETTLE = Duration.ofSeconds(30);

  @LocalServerPort int port;
  @Autowired JdbcClient jdbc;

  private Api api;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    api = new Api(port, TestKeys.ACME);
  }

  /**
   * A key no other test uses. Keys are per merchant and outlive a test, and other classes share
   * this database without emptying it, so a fixed key here could turn their request into a reuse.
   */
  private static String key() {
    return "redaction-" + UUID.randomUUID();
  }

  /** An address whose every value is unique to this order, so a scan can find each one. */
  private static Map<String, String> address() {
    String tag = UUID.randomUUID().toString().substring(0, 8);
    Map<String, String> a = new LinkedHashMap<>();
    a.put("name", "Rhiannon Quillfeather " + tag);
    a.put("line1", "77 Larkspur Mews " + tag);
    a.put("line2", "Flat 9b Orchard Wing " + tag);
    a.put("city", "Wexhamstead " + tag);
    a.put("postal_code", "QZ7 " + tag.substring(0, 4).toUpperCase(java.util.Locale.ROOT));
    a.put("country", "GB");
    return a;
  }

  private static String orderBody(Map<String, String> address, String captureMode) {
    StringBuilder a = new StringBuilder("{");
    address.forEach(
        (k, v) ->
            a.append(a.length() > 1 ? "," : "")
                .append('"')
                .append(k)
                .append("\":\"")
                .append(v)
                .append('"'));
    a.append('}');
    return """
        {%s"items":[{"sku":"sku-1","quantity":2,"unit_amount":1000},
                  {"sku":"sku-2","quantity":1,"unit_amount":500}],
         "currency":"EUR",
         "shipping_address":%s,
         "payment_method":"pm_card_ok"}
        """
        .formatted(captureMode == null ? "" : "\"capture_mode\":\"" + captureMode + "\",", a);
  }

  /** The personal values of {@code address}: everything but the country. */
  private static List<String> personal(Map<String, String> address) {
    return address.entrySet().stream()
        .filter(e -> !e.getKey().equals("country"))
        .map(Map.Entry::getValue)
        .toList();
  }

  /**
   * Every table in the database, partitions through their parent, that has a row whose text form
   * contains any of {@code values}. A row's text form is every column, JSON and text alike.
   */
  private List<String> tablesHolding(List<String> values) {
    List<String> tables =
        jdbc.sql(
                """
                SELECT quote_ident(c.relname) FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
                ORDER BY c.relname
                """)
            .query(String.class)
            .list();
    assertThat(tables).contains("orders", "order_timeline", "webhook_deliveries", "outbox");
    List<String> holding = new ArrayList<>();
    for (String table : tables) {
      for (String value : values) {
        long rows =
            jdbc.sql("SELECT count(*) FROM " + table + " t WHERE strpos(t::text, :v) > 0")
                .param("v", value)
                .query(Long.class)
                .single();
        if (rows > 0) {
          holding.add(table + ":" + value);
        }
      }
    }
    return holding;
  }

  private JsonNode awaitState(String id, String state) {
    await()
        .atMost(SETTLE)
        .until(() -> api.get("/v1/orders/" + id).json().get("state").asString().equals(state));
    return api.get("/v1/orders/" + id).json();
  }

  private List<String> eventTypes(String id) {
    List<String> types = new ArrayList<>();
    api.get("/v1/orders/" + id + "/events")
        .json()
        .get("data")
        .forEach(e -> types.add(e.get("event_type").asString() + "@" + e.get("state").asString()));
    return types;
  }

  private long deliveries(String id, String type) {
    return jdbc.sql(
            "SELECT count(*) FROM webhook_deliveries WHERE order_id = :id AND event_type = :type")
        .param("id", UUID.fromString(id))
        .param("type", type)
        .query(Long.class)
        .single();
  }

  @Test
  void aRedactedOrderLeavesNoOriginalValueInAnyTable() {
    // An endpoint nobody can reach, so the order's deliveries stay undelivered and retrying.
    Api.Response hook =
        api.post(
            "/v1/webhook_endpoints",
            "{\"url\":\"https://hooks.example.invalid/payflow\",\"enabled_events\":[\"*\"]}");
    assertThat(hook.status()).as(hook.body()).isEqualTo(201);

    Map<String, String> address = address();
    String body = orderBody(address, null);
    String createKey = key();
    Api.Response created = api.post("/v1/orders", body, "Idempotency-Key", createKey);
    assertThat(created.status()).as(created.body()).isEqualTo(201);
    String id = created.json().get("id").asString();
    awaitState(id, "COMPLETED");
    Api.Response refund =
        api.post("/v1/orders/" + id + "/refunds", "{\"amount\":500}", "Idempotency-Key", key());
    assertThat(refund.status()).isEqualTo(202);
    awaitState(id, "PARTIALLY_REFUNDED");
    await()
        .atMost(SETTLE)
        .until(() -> eventTypes(id).contains("order.partially_refunded@PARTIALLY_REFUNDED"));
    await().atMost(SETTLE).until(() -> deliveries(id, "order.partially_refunded") == 1);

    // The scan finds the address where payflow keeps it in the clear, and only there: the stored
    // answer to its create. The order row holds it encrypted, and events, the timeline and
    // webhook deliveries never carried it.
    List<String> before = tablesHolding(personal(address));
    assertThat(before)
        .containsExactlyInAnyOrderElementsOf(
            personal(address).stream().map(v -> "idempotency_keys:" + v).toList());
    assertThat(
            jdbc.sql("SELECT shipping_address_sealed FROM orders WHERE id = :id")
                .param("id", UUID.fromString(id))
                .query(String.class)
                .single())
        .startsWith("sealed:v1:");

    Api.Response redacted =
        api.post("/v1/orders/" + id + "/redact", null, "Idempotency-Key", key());
    assertThat(redacted.status()).as(redacted.body()).isEqualTo(200);
    JsonNode o = redacted.json();
    assertThat(o.get("shipping_address").toString()).isEqualTo("{\"country\":\"GB\"}");
    assertThat(o.get("redacted_at").asString()).isNotBlank();
    assertThat(o.get("state").asString()).isEqualTo("PARTIALLY_REFUNDED");
    assertThat(o.get("amount").asLong()).isEqualTo(2500);
    assertThat(o.at("/payment/refunded_amount").asLong()).isEqualTo(500);
    assertThat(o.at("/refunds/data/0/amount").asLong()).isEqualTo(500);

    assertThat(tablesHolding(personal(address))).isEmpty();

    // A replay of the create answers with the order as it now is: the same order, redacted.
    Api.Response replay = api.post("/v1/orders", body, "Idempotency-Key", createKey);
    assertThat(replay.status()).isEqualTo(201);
    assertThat(replay.header("Idempotent-Replayed")).isEqualTo("true");
    assertThat(replay.json().get("id").asString()).isEqualTo(id);
    assertThat(replay.json().get("shipping_address").toString()).isEqualTo("{\"country\":\"GB\"}");
    assertThat(replay.json().get("items")).isEqualTo(created.json().get("items"));
    assertThat(replay.body()).doesNotContain(personal(address));

    // Asking again changes nothing and writes no second event.
    Api.Response again = api.post("/v1/orders/" + id + "/redact", null);
    assertThat(again.status()).isEqualTo(200);
    assertThat(again.json()).isEqualTo(api.get("/v1/orders/" + id).json());
    assertThat(again.json().get("redacted_at")).isEqualTo(o.get("redacted_at"));
    assertThat(again.json().get("updated_at")).isEqualTo(o.get("updated_at"));

    // The rest of the order's life goes on; the address stays redacted.
    Api.Response rest =
        api.post("/v1/orders/" + id + "/refunds", "{\"amount\":2000}", "Idempotency-Key", key());
    assertThat(rest.status()).isEqualTo(202);
    JsonNode refunded = awaitState(id, "REFUNDED");
    assertThat(refunded.get("shipping_address").toString()).isEqualTo("{\"country\":\"GB\"}");
    assertThat(refunded.at("/payment/refunded_amount").asLong()).isEqualTo(2500);

    await().atMost(SETTLE).until(() -> eventTypes(id).contains("order.refunded@REFUNDED"));
    await().atMost(SETTLE).until(() -> deliveries(id, "order.refunded") == 1);
    assertThat(eventTypes(id))
        .containsSubsequence(
            "order.partially_refunded@PARTIALLY_REFUNDED",
            "order.redacted@PARTIALLY_REFUNDED",
            "refund.created@PARTIALLY_REFUNDED")
        .filteredOn(t -> t.startsWith("order.redacted"))
        .hasSize(1);
    assertThat(deliveries(id, "order.redacted")).isEqualTo(1);
    String payload =
        jdbc.sql(
                "SELECT payload::text FROM webhook_deliveries"
                    + " WHERE order_id = :id AND event_type = 'order.redacted'")
            .param("id", UUID.fromString(id))
            .query(String.class)
            .single();
    assertThat(payload).contains("\"state\": \"PARTIALLY_REFUNDED\"").doesNotContain("address");
    assertThat(
            jdbc.sql("SELECT count(*) FROM webhook_deliveries WHERE state = 'PENDING'")
                .query(Long.class)
                .single())
        .as("the deliveries stay undelivered")
        .isPositive();

    assertThat(tablesHolding(personal(address))).isEmpty();
  }

  @Test
  void onlyAFinishedOrderOfTheMerchantsOwnCanBeRedacted() {
    Map<String, String> address = address();
    Api.Response created = api.post("/v1/orders", orderBody(address, "manual"));
    assertThat(created.status()).as(created.body()).isEqualTo(201);
    String id = created.json().get("id").asString();
    awaitState(id, "PAYMENT_AUTHORIZED");

    Api.Response waiting = api.post("/v1/orders/" + id + "/redact", null);
    assertThat(waiting.status()).isEqualTo(409);
    assertThat(waiting.errorCode()).isEqualTo("order_not_redactable");
    assertThat(waiting.json().at("/error/message").asString())
        .isEqualTo(
            "order is payment_authorized; only orders that have ended can be redacted, cancel it"
                + " or wait for it to finish");

    Api.Response other = api.as(TestKeys.GLOBEX).post("/v1/orders/" + id + "/redact", null);
    assertThat(other.status()).isEqualTo(404);

    JsonNode intact = api.get("/v1/orders/" + id).json();
    assertThat(intact.has("redacted_at")).isFalse();
    assertThat(intact.at("/shipping_address/name").asString()).isEqualTo(address.get("name"));

    // The database refuses a redaction of a live order, and a redacted order that kept its street,
    // in the clear or encrypted, whoever writes them.
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        "UPDATE orders SET redacted_at = now(), shipping_address = '{\"country\":"
                            + "\"GB\"}', shipping_address_sealed = NULL WHERE id = :id")
                    .param("id", UUID.fromString(id))
                    .update())
        .hasMessageContaining("orders_redacted_finished");

    Api.Response cancelled = api.post("/v1/orders/" + id + "/cancel", null);
    assertThat(cancelled.status()).isEqualTo(202);
    awaitState(id, "CANCELLED");
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE orders SET redacted_at = now() WHERE id = :id")
                    .param("id", UUID.fromString(id))
                    .update())
        .as("the street is still in the encrypted copy")
        .hasMessageContaining("orders_address_sealed");
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        "UPDATE orders SET redacted_at = now(), shipping_address_sealed = NULL,"
                            + " shipping_address = shipping_address || CAST(:street AS jsonb)"
                            + " WHERE id = :id")
                    .param("id", UUID.fromString(id))
                    .param("street", "{\"line1\": \"1 Main Street\"}")
                    .update())
        .as("the street is in the clear")
        .hasMessageContaining("orders_redacted_finished");

    Api.Response redacted = api.post("/v1/orders/" + id + "/redact", null);
    assertThat(redacted.status()).isEqualTo(200);
    assertThat(redacted.json().get("state").asString()).isEqualTo("CANCELLED");
    assertThat(redacted.json().get("shipping_address").toString())
        .isEqualTo("{\"country\":\"GB\"}");
    assertThat(tablesHolding(personal(address))).isEmpty();
  }

  /**
   * A redaction racing a full refund of the same order, each with its own key. The refund's stored
   * answer shows the order; whichever commits first, no stored answer keeps the address.
   */
  @Test
  void aRedactionRacingARefundLeavesNoStoredAnswerWithTheAddress() throws Exception {
    List<Map<String, String>> addresses = new ArrayList<>();
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      Map<String, String> address = address();
      Api.Response r = api.post("/v1/orders", orderBody(address, null));
      assertThat(r.status()).as(r.body()).isEqualTo(201);
      addresses.add(address);
      ids.add(r.json().get("id").asString());
    }
    for (String id : ids) {
      awaitState(id, "COMPLETED");
    }
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      for (String id : ids) {
        CyclicBarrier start = new CyclicBarrier(2);
        Future<Api.Response> refund =
            pool.submit(
                () -> {
                  start.await();
                  return api.post(
                      "/v1/orders/" + id + "/refund", null, "Idempotency-Key", "refund-" + id);
                });
        Future<Api.Response> redact =
            pool.submit(
                () -> {
                  start.await();
                  return api.post(
                      "/v1/orders/" + id + "/redact", null, "Idempotency-Key", "redact-" + id);
                });
        assertThat(refund.get().status()).as(refund.get().body()).isEqualTo(202);
        assertThat(redact.get().status()).as(redact.get().body()).isEqualTo(200);
        assertThat(redact.get().json().get("shipping_address").toString())
            .isEqualTo("{\"country\":\"GB\"}");
      }
    } finally {
      pool.shutdownNow();
    }
    List<String> values = addresses.stream().flatMap(a -> personal(a).stream()).toList();
    assertThat(tablesHolding(values)).isEmpty();
    for (String id : ids) {
      Api.Response replay =
          api.post("/v1/orders/" + id + "/refund", null, "Idempotency-Key", "refund-" + id);
      assertThat(replay.header("Idempotent-Replayed")).isEqualTo("true");
      assertThat(replay.json().get("shipping_address").toString())
          .isEqualTo("{\"country\":\"GB\"}");
      assertThat(awaitState(id, "REFUNDED").get("shipping_address").toString())
          .isEqualTo("{\"country\":\"GB\"}");
    }
  }
}
