package io.github.laiwf94.payflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.idempotency.IdempotencyFilter;
import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.order.LineItem;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.payment.Payment;
import io.github.laiwf94.payflow.payment.PaymentRepository;
import io.github.laiwf94.payflow.saga.SagaWorker;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;

/**
 * The served OpenAPI document against the running application: the same routes in both, every
 * documented response and error code produced by a real request, every body and header valid
 * against the spec, and the spec's error codes exactly the ones {@link ApiError} defines.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OpenApiContractTest {

  @LocalServerPort int port;

  @Autowired
  @Qualifier("requestMappingHandlerMapping")
  RequestMappingHandlerMapping mappings;

  @Autowired SagaWorker worker;
  @Autowired io.github.laiwf94.payflow.refund.RefundWorker refundWorker;
  @Autowired OrderTransitions orderTransitions;
  @Autowired PaymentRepository tenders;
  @Autowired io.github.laiwf94.payflow.sim.PaymentProviderSimulator simulator;
  @Autowired FilterRegistrationBean<IdempotencyFilter> idempotency;
  @Autowired JdbcClient jdbc;
  @Autowired io.github.laiwf94.payflow.sim.Faults faults;
  @Autowired io.github.laiwf94.payflow.webhook.WebhookDispatcher dispatcher;

  private Map<String, Object> spec;
  private SchemaValidator validator;
  private Api api;
  private final Set<String> exercised = new HashSet<>();

  @BeforeEach
  void setUp() throws Exception {
    Db.truncateAll(jdbc);
    // The context, and with it the simulators, is shared with other test classes.
    faults.reset(new java.util.SplittableRandom(1));
    try (InputStream in = getClass().getResourceAsStream("/static/openapi.yaml")) {
      spec = new Yaml().load(in);
    }
    validator = new SchemaValidator(spec);
    api = new Api(port, TestKeys.ACME);
  }

  @Test
  void theSpecIsServedWithoutAuthentication() {
    Api.Response r = new Api(port, null).get("/openapi.yaml");
    assertThat(r.status()).isEqualTo(200);
    assertThat(r.body()).startsWith("openapi: 3.1.0");
  }

  @Test
  @SuppressWarnings("unchecked")
  void theSpecPromisesExactlyTheResponseHeadersTheApplicationSets() {
    assertThat((Map<String, Object>) spec.get("x-response-headers"))
        .containsExactlyInAnyOrderEntriesOf(
            Map.copyOf(io.github.laiwf94.payflow.security.ResponseHeaders.HEADERS));
  }

  @Test
  void theEventSchemasAreServedWithoutAuthentication() throws Exception {
    Api anonymous = new Api(port, null);
    for (String file : List.of("envelope.json", "order-event.json", "order.completed.json")) {
      Api.Response r = anonymous.get("/events/v1/" + file);
      assertThat(r.status()).as(file).isEqualTo(200);
      try (InputStream in = getClass().getResourceAsStream("/static/events/v1/" + file)) {
        assertThat(r.body()).isEqualTo(new String(in.readAllBytes(), StandardCharsets.UTF_8));
      }
    }
  }

  @Test
  void specAndRoutesMatchBothWays() {
    Set<String> routes = new TreeSet<>();
    for (RequestMappingInfo info : mappings.getHandlerMethods().keySet()) {
      for (String pattern : info.getPathPatternsCondition().getPatternValues()) {
        if (pattern.startsWith("/v1/")) {
          info.getMethodsCondition()
              .getMethods()
              .forEach(m -> routes.add(m.name() + " " + pattern));
        }
      }
    }
    assertThat(routes).isEqualTo(documentedRoutes());
  }

  @Test
  void everyDocumentedResponseAndErrorCodeIsProducedAndMatchesItsSchema() {
    Api anonymous = new Api(port, null);
    String pending = createdOrderId();
    String missing = "00000000-0000-0000-0000-000000000000";
    String tooLarge = Api.orderBody().replace("Alice", "x".repeat(70_000));

    // POST /v1/orders
    record("POST /v1/orders", api.post("/v1/orders", Api.orderBody()));
    replayed("POST /v1/orders", 201, "/v1/orders", Api.orderBody());
    record(
        "POST /v1/orders", api.post("/v1/orders", Api.orderBody().replace("\"EUR\"", "\"eur\"")));
    replayed("POST /v1/orders", 400, "/v1/orders", Api.orderBody().replace("\"EUR\"", "\"eur\""));
    record(
        "POST /v1/orders", api.post("/v1/orders", Api.orderBody(), "Idempotency-Key", "has space"));
    record("POST /v1/orders", anonymous.post("/v1/orders", Api.orderBody()));
    busyKey("busy-create", "/v1/orders", Api.orderBody());
    record(
        "POST /v1/orders",
        api.post("/v1/orders", Api.orderBody(), "Idempotency-Key", "busy-create"));
    String reference = "contract-" + java.util.UUID.randomUUID();
    record("POST /v1/orders", api.post("/v1/orders", Api.orderBody(reference)));
    record("POST /v1/orders", api.post("/v1/orders", Api.orderBody(reference)));
    replayed("POST /v1/orders", 409, "/v1/orders", Api.orderBody(reference));
    record("POST /v1/orders", api.post("/v1/orders", tooLarge));
    record(
        "POST /v1/orders", api.post("/v1/orders", "<order/>", "Content-Type", "application/xml"));
    replayed("POST /v1/orders", 415, "/v1/orders", "<order/>", "Content-Type", "application/xml");
    api.post("/v1/orders", Api.orderBody(), "Idempotency-Key", "reused");
    record(
        "POST /v1/orders",
        api.post("/v1/orders", Api.orderBody("pm_card_expired", "1"), "Idempotency-Key", "reused"));

    // GET /v1/orders
    Api.Response firstPage = api.get("/v1/orders?limit=1");
    record("GET /v1/orders", firstPage);
    record(
        "GET /v1/orders",
        api.get("/v1/orders?limit=1&cursor=" + firstPage.json().get("next_cursor").asString()));
    record("GET /v1/orders", api.get("/v1/orders?merchant_reference=" + reference));
    record("GET /v1/orders", api.get("/v1/orders?limit=0"));
    record("GET /v1/orders", api.get("/v1/orders?cursor=forged"));
    record("GET /v1/orders", anonymous.get("/v1/orders"));

    // GET /v1/orders/{id} and its events
    record("GET /v1/orders/{id}", api.get("/v1/orders/" + pending));
    record("GET /v1/orders/{id}", api.get("/v1/orders/" + missing));
    record("GET /v1/orders/{id}", anonymous.get("/v1/orders/" + pending));
    record("GET /v1/orders/{id}/events", api.get("/v1/orders/" + pending + "/events"));
    record("GET /v1/orders/{id}/events", api.get("/v1/orders/" + missing + "/events"));
    record("GET /v1/orders/{id}/events", anonymous.get("/v1/orders/" + missing + "/events"));

    // POST /v1/orders/{id}/refund, /cancel, /capture and /redact, on an order that hasn't been
    // captured
    for (String action : List.of("refund", "cancel", "capture", "redact")) {
      String op = "POST /v1/orders/{id}/" + action;
      String path = "/v1/orders/" + pending + "/" + action;
      record(op, api.post(path, null, "Idempotency-Key", "has space"));
      record(op, anonymous.post(path, null));
      record(op, api.post("/v1/orders/" + missing + "/" + action, null));
      replayed(op, 404, "/v1/orders/" + missing + "/" + action, null);
      record(op, api.post(path, tooLarge));
      busyKey("busy-" + action, path, null);
      record(op, api.post(path, null, "Idempotency-Key", "busy-" + action));
      // One key on two different orders: the second is a different request.
      api.post(
          "/v1/orders/" + createdOrderId() + "/" + action,
          null,
          "Idempotency-Key",
          "reused-" + action);
      record(
          op,
          api.post(
              "/v1/orders/" + createdOrderId() + "/" + action,
              null,
              "Idempotency-Key",
              "reused-" + action));
    }
    record("POST /v1/orders/{id}/refund", api.post("/v1/orders/" + pending + "/refund", null));
    // An order that captures automatically can't be captured on request, and the refusal replays.
    record("POST /v1/orders/{id}/capture", api.post("/v1/orders/" + pending + "/capture", null));
    replayed("POST /v1/orders/{id}/capture", 409, "/v1/orders/" + pending + "/capture", null);
    // An order still in the saga needs its address, and the refusal replays.
    record("POST /v1/orders/{id}/redact", api.post("/v1/orders/" + pending + "/redact", null));
    replayed("POST /v1/orders/{id}/redact", 409, "/v1/orders/" + pending + "/redact", null);
    record("POST /v1/orders/{id}/cancel", api.post("/v1/orders/" + pending + "/cancel", null));
    replayed("POST /v1/orders/{id}/cancel", 202, "/v1/orders/" + pending + "/cancel", null);

    // A manual-capture order waits authorized until it is captured on request.
    Api.Response manual = api.post("/v1/orders", Api.manualOrderBody());
    record("POST /v1/orders", manual);
    String waiting = manual.json().get("id").asString();
    while (worker.runOnce() > 0) {
      Thread.onSpinWait();
    }
    record("GET /v1/orders/{id}", api.get("/v1/orders/" + waiting));
    assertThat(api.get("/v1/orders/" + waiting).json().get("state").asString())
        .isEqualTo("PAYMENT_AUTHORIZED");
    record("POST /v1/orders/{id}/capture", api.post("/v1/orders/" + waiting + "/capture", null));
    replayed("POST /v1/orders/{id}/capture", 202, "/v1/orders/" + waiting + "/capture", null);

    String done = createdOrderId();
    while (worker.runOnce() > 0) {
      Thread.onSpinWait();
    }
    assertThat(api.get("/v1/orders/" + done).json().get("state").asString()).isEqualTo("COMPLETED");
    record("POST /v1/orders/{id}/cancel", api.post("/v1/orders/" + done + "/cancel", null));
    record("POST /v1/orders/{id}/refund", api.post("/v1/orders/" + done + "/refund", null));
    replayed("POST /v1/orders/{id}/refund", 202, "/v1/orders/" + done + "/refund", null);
    Api.Response redacted = api.post("/v1/orders/" + done + "/redact", null);
    record("POST /v1/orders/{id}/redact", redacted);
    assertThat(redacted.json().get("shipping_address").toString())
        .isEqualTo("{\"country\":\"NL\"}");
    replayed("POST /v1/orders/{id}/redact", 200, "/v1/orders/" + done + "/redact", null);
    record("GET /v1/orders/{id}", api.get("/v1/orders/" + done));

    // POST and GET /v1/orders/{id}/refunds
    String refundable = createdOrderId();
    while (worker.runOnce() > 0) {
      Thread.onSpinWait();
    }
    String op = "POST /v1/orders/{id}/refunds";
    String refunds = "/v1/orders/" + refundable + "/refunds";
    String amount = "{\"amount\":100}";
    record(op, api.post(refunds, amount));
    replayed(op, 202, refunds, "{\"lines\":[{\"sku\":\"sku-2\",\"quantity\":1}]}");
    record(op, api.post(refunds, "{\"amount\":0}"));
    replayed(op, 400, refunds, "{\"amount\":100,\"lines\":[]}");
    record(op, api.post(refunds, amount, "Idempotency-Key", "has space"));
    record(op, anonymous.post(refunds, amount));
    record(op, api.post("/v1/orders/" + missing + "/refunds", amount));
    replayed(op, 404, "/v1/orders/" + missing + "/refunds", amount);
    record(op, api.post("/v1/orders/" + pending + "/refunds", amount));
    record(op, api.post(refunds, "{\"amount\":2500}"));
    replayed(op, 409, refunds, "{\"amount\":2500}");
    record(op, api.post(refunds, "{\"lines\":[{\"sku\":\"sku-2\",\"quantity\":1}]}"));
    busyKey("busy-refunds", refunds, amount);
    record(op, api.post(refunds, amount, "Idempotency-Key", "busy-refunds"));
    record(op, api.post(refunds, tooLarge));
    record(op, api.post(refunds, "<refund/>", "Content-Type", "application/xml"));
    api.post(refunds, amount, "Idempotency-Key", "reused-refunds");
    record(op, api.post(refunds, "{\"amount\":101}", "Idempotency-Key", "reused-refunds"));
    record("GET /v1/orders/{id}/refunds", api.get(refunds));
    record("GET /v1/orders/{id}/refunds", api.get("/v1/orders/" + missing + "/refunds"));
    record("GET /v1/orders/{id}/refunds", anonymous.get(refunds));
    assertThat(api.get(refunds).json().get("data"))
        .extracting(r -> r.get("amount").asLong())
        .containsExactly(100L, 500L, 100L);

    webhookEndpoints(anonymous, missing, tooLarge);
    webhookLog(anonymous, missing, tooLarge);

    assertThat(exercised).isEqualTo(documentedResponses());
  }

  /**
   * A refund split between two tenders, one of which refuses, as the API shows it on the order and
   * in its refund list: {@code PARTIALLY_FAILED}, what went back, and each tender's share.
   */
  @Test
  void aSplitRefundThatPartlyFailedMatchesTheSpec() {
    Order o =
        Order.create(
            UUID.randomUUID(),
            "acme",
            Money.of(2500, "EUR"),
            List.of(new LineItem("sku-1", 2, 1000), new LineItem("sku-2", 1, 500)),
            io.github.laiwf94.payflow.order.Orders.ADDRESS,
            "pm_giftcard_ok",
            "corr-contract",
            java.time.Instant.now());
    assertThat(
            orderTransitions.create(
                o,
                List.of(
                    new OrderTransitions.Tender("pm_giftcard_ok", Money.of(1000, "EUR")),
                    new OrderTransitions.Tender("pm_card_ok", Money.of(1500, "EUR")))))
        .isTrue();
    while (worker.runOnce() > 0) {
      Thread.onSpinWait();
    }
    Payment card = tenders.forOrder(o.id()).get(1);
    simulator.refund(null, card.providerPaymentId(), card.capturedMinor(), "out-of-band");
    String refunds = "/v1/orders/" + o.id() + "/refunds";
    record("POST /v1/orders/{id}/refunds", api.post(refunds, "{\"amount\":2000}"));
    while (refundWorker.runOnce() > 0) {
      Thread.onSpinWait();
    }

    Api.Response list = api.get(refunds);
    record("GET /v1/orders/{id}/refunds", list);
    JsonNode r = list.json().get("data").get(0);
    assertThat(r.get("state").asString()).isEqualTo("PARTIALLY_FAILED");
    assertThat(r.get("amount").asLong()).isEqualTo(2000);
    assertThat(r.get("refunded").asLong()).isEqualTo(500);
    assertThat(r.get("allocation_policy").asString()).isEqualTo("reverse_order");
    assertThat(r.get("failure").get("code").asString()).isEqualTo("provider_refused");
    assertThat(r.get("tenders"))
        .extracting(
            t ->
                t.get("tender").asInt()
                    + ":"
                    + t.get("payment_method").asString()
                    + ":"
                    + t.get("amount").asLong()
                    + ":"
                    + t.get("state").asString())
        .containsExactly("2:pm_card_ok:1500:FAILED", "1:pm_giftcard_ok:500:SUCCEEDED");
    assertThat(r.get("tenders").get(0).get("failure").get("code").asString())
        .isEqualTo("invalid_amount");

    Api.Response order = api.get("/v1/orders/" + o.id());
    record("GET /v1/orders/{id}", order);
    assertThat(order.json().get("state").asString()).isEqualTo("PARTIALLY_REFUNDED");
    assertThat(order.json().get("refunds").get("data").get(0).get("state").asString())
        .isEqualTo("PARTIALLY_FAILED");
  }

  /**
   * An order paid two ways, from a request the spec describes to the order with its tenders: the
   * spec accepts exactly the payment shapes the API does, and the 201, the completed order and the
   * 400 for tenders that don't add up all match it.
   */
  @Test
  void aSplitTenderOrderMatchesTheSpec() {
    var json = new tools.jackson.databind.ObjectMapper();
    Object create = Map.of("$ref", "#/components/schemas/CreateOrder");
    String split =
        Api.splitOrderBody(
            """
            [{"payment_method":"pm_giftcard_ok","amount":1000},
             {"payment_method":"pm_card_ok","amount":1500,"currency":"EUR"}]""");
    String both =
        Api.orderBody()
            .replace(
                "\"currency\":\"EUR\"",
                "\"currency\":\"EUR\",\"tenders\":[{\"payment_method\":\"pm_card_ok\",\"amount\":2500}]");
    String neither = Api.orderBody().replace(",\n \"payment_method\":\"pm_card_ok\"", "");
    assertThat(neither).doesNotContain("payment_method");
    assertThat(validator.validate(json.readTree(split), create)).isEmpty();
    assertThat(validator.validate(json.readTree(Api.orderBody()), create)).isEmpty();
    assertThat(validator.validate(json.readTree(both), create))
        .containsExactly("$: matches 2 of the oneOf schemas, not exactly one");
    assertThat(validator.validate(json.readTree(neither), create))
        .containsExactly("$: matches 0 of the oneOf schemas, not exactly one");
    assertThat(api.post("/v1/orders", both).status()).isEqualTo(400);
    assertThat(api.post("/v1/orders", neither).status()).isEqualTo(400);

    Api.Response created = api.post("/v1/orders", split);
    record("POST /v1/orders", created);
    assertThat(created.status()).isEqualTo(201);
    assertThat(created.json().get("tenders")).hasSize(2);
    while (worker.runOnce() > 0) {
      Thread.onSpinWait();
    }
    Api.Response order = api.get("/v1/orders/" + created.json().get("id").asString());
    record("GET /v1/orders/{id}", order);
    assertThat(order.json().get("state").asString()).isEqualTo("COMPLETED");
    assertThat(order.json().get("tenders"))
        .extracting(t -> t.get("state").asString() + ":" + t.get("captured_amount").asLong())
        .containsExactly("captured:1000", "captured:1500");
    record("GET /v1/orders", api.get("/v1/orders"));

    Api.Response refused =
        api.post(
            "/v1/orders",
            Api.splitOrderBody(
                """
                [{"payment_method":"pm_giftcard_ok","amount":1000},
                 {"payment_method":"pm_card_ok","amount":1501}]"""));
    record("POST /v1/orders", refused);
    assertThat(refused.errorCode()).isEqualTo("invalid_argument");
  }

  /** Every documented answer of the webhook endpoint routes. */
  private void webhookEndpoints(Api anonymous, String missing, String tooLarge) {
    String hooks = "/v1/webhook_endpoints";
    String create = "POST " + hooks;
    String body = "{\"url\":\"https://hooks.example.com/payflow\",\"enabled_events\":[\"*\"]}";
    Api.Response created = api.post(hooks, body);
    record(create, created);
    String hook = created.json().get("id").asString();
    replayed(create, 201, hooks, body);
    String ftp = "{\"url\":\"ftp://hooks.example.com\",\"enabled_events\":[\"*\"]}";
    record(create, api.post(hooks, ftp));
    replayed(create, 400, hooks, ftp);
    record(create, api.post(hooks, body, "Idempotency-Key", "has space"));
    record(create, anonymous.post(hooks, body));
    busyKey("busy-hook", hooks, body);
    record(create, api.post(hooks, body, "Idempotency-Key", "busy-hook"));
    record(create, api.post(hooks, tooLarge));
    record(create, api.post(hooks, "<hook/>", "Content-Type", "application/xml"));
    api.post(hooks, body, "Idempotency-Key", "reused-hook");
    record(create, api.post(hooks, ftp, "Idempotency-Key", "reused-hook"));
    // Fill up to the limit; then one more is refused, and the refusal replays.
    for (int i = api.get(hooks).json().get("data").size(); i < 16; i++) {
      assertThat(api.post(hooks, body).status()).isEqualTo(201);
    }
    record(create, api.post(hooks, body));
    replayed(create, 409, hooks, body);

    record("GET " + hooks, api.get(hooks));
    record("GET " + hooks, anonymous.get(hooks));

    String one = hooks + "/{id}";
    String path = hooks + "/" + hook;
    record("GET " + one, api.get(path));
    record("GET " + one, api.get(hooks + "/" + missing));
    record("GET " + one, anonymous.get(path));

    String update = "POST " + one;
    String disable = "{\"state\":\"DISABLED\"}";
    record(update, api.post(path, disable));
    replayed(update, 200, path, "{\"description\":\"replayed\"}");
    record(update, api.post(path, "{}"));
    replayed(update, 400, path, "{}");
    record(update, api.post(path, disable, "Idempotency-Key", "has space"));
    record(update, anonymous.post(path, disable));
    record(update, api.post(hooks + "/" + missing, disable));
    replayed(update, 404, hooks + "/" + missing, disable);
    busyKey("busy-hook-update", path, disable);
    record(update, api.post(path, disable, "Idempotency-Key", "busy-hook-update"));
    record(update, api.post(path, tooLarge));
    record(update, api.post(path, "<hook/>", "Content-Type", "application/xml"));
    api.post(path, disable, "Idempotency-Key", "reused-hook-update");
    record(
        update, api.post(path, "{\"state\":\"ENABLED\"}", "Idempotency-Key", "reused-hook-update"));

    String rotate = "POST " + one + "/rotate_secret";
    String rotatePath = path + "/rotate_secret";
    String gone = hooks + "/" + missing + "/rotate_secret";
    String tooLong = "{\"previous_secret_expires_in\":604801}";
    Api.Response rotated = api.post(rotatePath, null);
    record(rotate, rotated);
    assertThat(rotated.json().get("secret").asString()).startsWith("whsec_");
    assertThat(rotated.json().has("previous_secret_expires_at")).isTrue();
    record(rotate, api.post(rotatePath, "{\"previous_secret_expires_in\":0}"));
    replayed(rotate, 200, rotatePath, "{\"previous_secret_expires_in\":60}");
    record(rotate, api.post(rotatePath, tooLong));
    replayed(rotate, 400, rotatePath, tooLong);
    record(rotate, api.post(rotatePath, null, "Idempotency-Key", "has space"));
    record(rotate, anonymous.post(rotatePath, null));
    record(rotate, api.post(gone, null));
    replayed(rotate, 404, gone, null);
    busyKey("busy-rotate", rotatePath, null);
    record(rotate, api.post(rotatePath, null, "Idempotency-Key", "busy-rotate"));
    record(rotate, api.post(rotatePath, tooLarge));
    record(rotate, api.post(rotatePath, "<rotate/>", "Content-Type", "application/xml"));
    api.post(rotatePath, null, "Idempotency-Key", "reused-rotate");
    record(rotate, api.post(rotatePath, tooLong, "Idempotency-Key", "reused-rotate"));

    record("DELETE " + one, anonymous.send("DELETE", path, null));
    record("DELETE " + one, api.send("DELETE", path, null));
    record("DELETE " + one, api.send("DELETE", path, null));
  }

  /** Every documented answer of an endpoint's delivery log, replay and ping routes. */
  private void webhookLog(Api anonymous, String missing, String tooLarge) {
    String hooks = "/v1/webhook_endpoints";
    // A name that never resolves: registration accepts it, and the ping fails fast on DNS.
    Api.Response created =
        api.post(hooks, "{\"url\":\"https://hooks.invalid/payflow\",\"enabled_events\":[\"*\"]}");
    assertThat(created.status()).as(created.body()).isEqualTo(201);
    String hook = hooks + "/" + created.json().get("id").asString();
    String gone = hooks + "/" + missing;

    String ping = "POST " + hooks + "/{id}/ping";
    Api.Response pinged = api.post(hook + "/ping", null);
    record(ping, pinged);
    replayed(ping, 202, hook + "/ping", null);
    record(ping, api.post(hook + "/ping", null, "Idempotency-Key", "has space"));
    record(ping, anonymous.post(hook + "/ping", null));
    record(ping, api.post(gone + "/ping", null));
    replayed(ping, 404, gone + "/ping", null);
    busyKey("busy-ping", hook + "/ping", null);
    record(ping, api.post(hook + "/ping", null, "Idempotency-Key", "busy-ping"));
    record(ping, api.post(hook + "/ping", tooLarge));
    api.post(hook + "/ping", null, "Idempotency-Key", "reused-ping");
    record(ping, api.post(gone + "/ping", null, "Idempotency-Key", "reused-ping"));
    // Sends the pings: each fails on DNS, and the attempt is logged with its reason.
    while (dispatcher.runOnce() > 0) {
      Thread.onSpinWait();
    }

    String list = "GET " + hooks + "/{id}/deliveries";
    Api.Response page = api.get(hook + "/deliveries?limit=1");
    record(list, page);
    assertThat(page.json().get("data").get(0).get("last_attempt").get("error").asString())
        .startsWith("dns");
    record(
        list,
        api.get(hook + "/deliveries?limit=1&cursor=" + page.json().get("next_cursor").asString()));
    record(list, api.get(hook + "/deliveries?limit=0"));
    record(list, api.get(hook + "/deliveries?cursor=forged"));
    record(list, anonymous.get(hook + "/deliveries"));
    record(list, api.get(gone + "/deliveries"));

    String one = "GET " + hooks + "/{id}/deliveries/{delivery_id}";
    String delivery = hook + "/deliveries/" + pinged.json().get("id").asString();
    record(one, api.get(delivery));
    record(one, anonymous.get(delivery));
    record(one, api.get(hook + "/deliveries/" + missing));

    String replay = "POST " + hooks + "/{id}/replay";
    String byEvent = "{\"event_id\":\"" + pinged.json().get("event_id").asString() + "\"}";
    String byRange = "{\"created_gte\":\"2026-01-01T00:00:00Z\"}";
    record(replay, api.post(hook + "/replay", byEvent));
    replayed(replay, 200, hook + "/replay", byRange);
    record(replay, api.post(hook + "/replay", "{}"));
    replayed(replay, 400, hook + "/replay", "{}");
    record(replay, anonymous.post(hook + "/replay", byRange));
    record(replay, api.post(gone + "/replay", byRange));
    replayed(replay, 404, hook + "/replay", "{\"event_id\":\"" + missing + "\"}");
    busyKey("busy-replay", hook + "/replay", byRange);
    record(replay, api.post(hook + "/replay", byRange, "Idempotency-Key", "busy-replay"));
    record(replay, api.post(hook + "/replay", tooLarge));
    record(replay, api.post(hook + "/replay", "<replay/>", "Content-Type", "application/xml"));
    replayed(replay, 415, hook + "/replay", "<replay/>", "Content-Type", "application/xml");
    api.post(hook + "/replay", byRange, "Idempotency-Key", "reused-replay");
    record(replay, api.post(hook + "/replay", byEvent, "Idempotency-Key", "reused-replay"));
  }

  @Test
  void errorsOutsideAnyOperationUseTheDocumentedCrossCuttingCodes() {
    String order = createdOrderId();
    crossCutting(api.get("/v1/no-such-thing"), "not_found");
    crossCutting(api.send("DELETE", "/v1/orders/" + order, null), "method_not_allowed");
    crossCutting(api.send("PUT", "/v1/orders", Api.orderBody()), "method_not_allowed");
    crossCutting(api.get("/v1/orders/" + order, "Accept", "text/html"), "not_acceptable");
    crossCutting(
        api.get("/v1/orders/" + order, "X-Request-Id", "caller-chosen.id_1"),
        null,
        "caller-chosen.id_1");
  }

  /**
   * A merchant over its rate gets the documented 429 on any route, with Retry-After and its quota,
   * and the refused request leaves nothing behind: no order and no claimed idempotency key.
   */
  @Test
  void aMerchantOverItsRateIsRefusedWithRetryAfterAndNothingIsStored() {
    Api tight = new Api(port, TestKeys.TIGHT);
    // "tight" holds one token that comes back after 1,000 s, and the context may be shared with
    // tests that already took it: the first request may pass, every later one is refused.
    tight.get("/v1/orders");
    Api.Response listed = tight.get("/v1/orders");
    crossCutting(listed, "rate_limited");
    assertThat(listed.header("RateLimit-Limit")).isEqualTo("1");
    assertThat(listed.header("RateLimit-Remaining")).isEqualTo("0");
    assertThat(Long.parseLong(listed.header("Retry-After"))).isBetween(1L, 1000L);
    assertThat(Long.parseLong(listed.header("RateLimit-Reset"))).isBetween(1L, 1000L);

    Api.Response created =
        tight.post("/v1/orders", Api.orderBody(), "Idempotency-Key", "tight-create");
    crossCutting(created, "rate_limited");
    crossCutting(tight.get("/v1/no-such-thing"), "rate_limited");
    assertThat(
            jdbc.sql("SELECT count(*) FROM idempotency_keys WHERE merchant_id = 'tight'")
                .query(Long.class)
                .single())
        .isZero();
    assertThat(
            jdbc.sql("SELECT count(*) FROM orders WHERE merchant_id = 'tight'")
                .query(Long.class)
                .single())
        .isZero();

    // Another merchant's bucket is its own.
    Api.Response other = api.get("/v1/orders");
    record("GET /v1/orders", other);
    assertThat(other.header("RateLimit-Limit")).isEqualTo("1000000");
    assertThat(other.header("Retry-After")).isNull();
  }

  @Test
  @SuppressWarnings("unchecked")
  void theSpecListsExactlyTheEventTypesAnEndpointCanSubscribeTo() {
    List<String> documented =
        (List<String>)
            ((Map<String, Object>) validator.resolve("#/components/schemas/WebhookEventType"))
                .get("enum");
    List<String> expected = new java.util.ArrayList<>();
    expected.add(io.github.laiwf94.payflow.webhook.WebhookEvents.ALL);
    expected.addAll(io.github.laiwf94.payflow.webhook.WebhookEvents.TYPES);
    assertThat(documented).isEqualTo(expected);
  }

  @Test
  @SuppressWarnings("unchecked")
  void theSpecDocumentsExactlyTheErrorCodesTheApplicationCanAnswerWith() {
    Map<String, Integer> fromCode = new TreeMap<>();
    for (ApiError e : ApiError.values()) {
      fromCode.put(e.code(), e.status());
      assertThat(ApiError.ofCode(e.code())).isSameAs(e);
    }
    assertThatThrownBy(() -> ApiError.ofCode("nope")).isInstanceOf(IllegalArgumentException.class);

    // The Error schema's enum is the whole list.
    Map<String, Object> code =
        (Map<String, Object>)
            ((Map<String, Object>)
                    ((Map<String, Object>)
                            ((Map<String, Object>) validator.resolve("#/components/schemas/Error"))
                                .get("properties"))
                        .get("error"))
                .get("properties");
    assertThat(new TreeSet<>((List<String>) ((Map<String, Object>) code.get("code")).get("enum")))
        .isEqualTo(fromCode.keySet());

    // Each code an operation documents is documented under the status the application uses.
    Set<String> documented = new TreeSet<>();
    documentedResponses().stream()
        .map(r -> r.split(" "))
        .filter(r -> r.length == 4)
        .forEach(
            r -> {
              assertThat(fromCode)
                  .as(String.join(" ", r))
                  .containsEntry(r[3], Integer.valueOf(r[2]));
              documented.add(r[3]);
            });
    // The rest can happen on any request and are listed once, at the top.
    List<String> crossCutting = (List<String>) spec.get("x-error-codes");
    documented.addAll(crossCutting);
    assertThat(documented).isEqualTo(fromCode.keySet());
    String description = (String) ((Map<String, Object>) spec.get("info")).get("description");
    for (String c : crossCutting) {
      assertThat(description).contains("| " + fromCode.get(c) + " | `" + c + "` |");
    }
  }

  private String createdOrderId() {
    return api.post("/v1/orders", Api.orderBody()).json().get("id").asString();
  }

  /** Leaves {@code key} claimed by a request that is still running. */
  private void busyKey(String key, String path, String body) {
    jdbc.sql(
            """
            INSERT INTO idempotency_keys (merchant_id, idem_key, request_method, request_path,
                request_hash, lock_token, locked_until, created_at)
            VALUES ('acme', :key, 'POST', :path, :hash, gen_random_uuid(),
                now() + interval '1 minute', now())
            """)
        .param("key", key)
        .param("path", path)
        .param(
            "hash",
            idempotency
                .getFilter()
                .hash(
                    "POST",
                    path,
                    body == null
                        ? new byte[0]
                        : body.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
        .update();
  }

  /**
   * Sends the same POST twice with one key and records the second answer, which must be the first
   * one replayed.
   */
  private void replayed(String operation, int status, String path, String body, String... headers) {
    String key = java.util.UUID.randomUUID().toString();
    String[] withKey = java.util.Arrays.copyOf(headers, headers.length + 2);
    withKey[headers.length] = "Idempotency-Key";
    withKey[headers.length + 1] = key;
    Api.Response first = api.post(path, body, withKey);
    Api.Response again = api.post(path, body, withKey);
    assertThat(first.status()).as(operation).isEqualTo(status);
    assertThat(first.header("Idempotent-Replayed")).isNull();
    assertThat(again.header("Idempotent-Replayed")).as(operation + " replay").isEqualTo("true");
    assertThat(again.status()).isEqualTo(status);
    // The body is the first answer, an error's request_id included; the header is this request's.
    assertThat(again.json()).isEqualTo(first.json());
    assertThat(again.header("X-Request-Id")).isNotEqualTo(first.header("X-Request-Id"));
    record(operation, again);
  }

  private void crossCutting(Api.Response r, String expectedCode) {
    crossCutting(r, expectedCode, null);
  }

  /** An answer that belongs to no documented operation: the error body and the request id. */
  @SuppressWarnings("unchecked")
  private void crossCutting(Api.Response r, String expectedCode, String requestId) {
    responseHeaders(expectedCode == null ? "cross-cutting" : expectedCode, r);
    String id = r.header("X-Request-Id");
    assertThat(id).matches("[A-Za-z0-9._-]{1,64}");
    if (requestId != null) {
      assertThat(id).isEqualTo(requestId);
    }
    if (expectedCode == null) {
      return;
    }
    assertThat(r.errorCode()).isEqualTo(expectedCode);
    assertThat(r.status()).isEqualTo(ApiError.ofCode(expectedCode).status());
    assertThat((List<String>) spec.get("x-error-codes")).contains(expectedCode);
    assertThat(validator.validate(r.json(), Map.of("$ref", "#/components/schemas/Error")))
        .isEmpty();
    assertThat(r.json().path("error").path("request_id").asString()).isEqualTo(id);
    rateLimitHeaders(expectedCode, r);
  }

  /**
   * The rate limit headers the top-level {@code x-headers} promises: on every authenticated
   * response, valid against their schemas, with {@code Retry-After} on a 429 and nowhere else.
   * Authentication runs before the limit, so a 401 has none.
   */
  @SuppressWarnings("unchecked")
  private void rateLimitHeaders(String what, Api.Response r) {
    Map<String, Object> promised = (Map<String, Object>) spec.get("x-headers");
    var json = new tools.jackson.databind.ObjectMapper();
    promised.forEach(
        (name, h) -> {
          Map<String, Object> header = resolved(h);
          String value = r.header(name);
          if (r.status() == 401) {
            assertThat(value).as(what + " 401 has no " + name).isNull();
            return;
          }
          boolean retryAfter = name.equals("Retry-After");
          if (retryAfter ? r.status() == 429 : Boolean.TRUE.equals(header.get("required"))) {
            assertThat(value).as(what + " sends " + name).isNotNull();
          } else {
            assertThat(value).as(what + " has no " + name).isNull();
          }
          if (value != null) {
            assertThat(validator.validate(json.valueToTree(value), header.get("schema")))
                .as(what + " " + name)
                .isEmpty();
          }
        });
  }

  /**
   * The headers the top-level {@code x-response-headers} promises on every response, 401 and 5xx
   * included, with exactly the documented value.
   */
  @SuppressWarnings("unchecked")
  private void responseHeaders(String what, Api.Response r) {
    Map<String, Object> promised = (Map<String, Object>) spec.get("x-response-headers");
    promised.forEach(
        (name, value) -> assertThat(r.header(name)).as(what + " sends " + name).isEqualTo(value));
  }

  /** Headers the API sets on purpose; each one on a response must be documented there. */
  private static final List<String> API_HEADERS =
      List.of("X-Request-Id", "Idempotent-Replayed", "Location", "WWW-Authenticate");

  /**
   * Validates the response against the spec (status, body, headers and, for an error, its code) and
   * notes which documented response it was.
   */
  @SuppressWarnings("unchecked")
  private void record(String operation, Api.Response r) {
    String[] parts = operation.split(" ", 2);
    Map<String, Object> op =
        (Map<String, Object>)
            ((Map<String, Object>) ((Map<String, Object>) spec.get("paths")).get(parts[1]))
                .get(parts[0].toLowerCase(java.util.Locale.ROOT));
    Map<String, Object> responses = (Map<String, Object>) op.get("responses");
    String status = String.valueOf(r.status());
    String what = operation + " " + status;
    assertThat(responses).as(what + " is documented: " + r.body()).containsKey(status);
    Map<String, Object> response = resolved(responses.get(status));
    Object schema =
        ((Map<String, Object>)
                ((Map<String, Object>) response.get("content")).get("application/json"))
            .get("schema");
    assertThat(r.json()).as(what + " has a JSON body").isNotNull();
    assertThat(validator.validate(r.json(), schema)).as(what).isEmpty();

    Map<String, Object> headers = (Map<String, Object>) response.getOrDefault("headers", Map.of());
    var json = new tools.jackson.databind.ObjectMapper();
    for (String name : API_HEADERS) {
      String value = r.header(name);
      if (value != null) {
        assertThat(headers).as(what + " documents " + name).containsKey(name);
      }
    }
    headers.forEach(
        (name, h) -> {
          Map<String, Object> header = resolved(h);
          String value = r.header(name);
          if (Boolean.TRUE.equals(header.get("required"))) {
            assertThat(value).as(what + " sends " + name).isNotNull();
          }
          if (value != null) {
            assertThat(validator.validate(json.valueToTree(value), header.get("schema")))
                .as(what + " " + name)
                .isEmpty();
          }
        });

    rateLimitHeaders(what, r);
    responseHeaders(what, r);

    if (r.status() >= 400) {
      String code = r.errorCode();
      assertThat((List<String>) response.get("x-error-codes"))
          .as(what + " lists the code it answered with")
          .contains(code);
      if (r.header("Idempotent-Replayed") == null) {
        assertThat(r.json().path("error").path("request_id").asString())
            .isEqualTo(r.header("X-Request-Id"));
      }
      exercised.add(what + " " + code);
    } else {
      exercised.add(what);
    }
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> resolved(Object node) {
    Map<String, Object> m = (Map<String, Object>) node;
    return m.containsKey("$ref")
        ? (Map<String, Object>) validator.resolve((String) m.get("$ref"))
        : m;
  }

  @SuppressWarnings("unchecked")
  private Set<String> documentedRoutes() {
    Set<String> out = new TreeSet<>();
    ((Map<String, Object>) spec.get("paths"))
        .forEach(
            (path, ops) ->
                ((Map<String, Object>) ops)
                    .keySet()
                    .forEach(m -> out.add(m.toUpperCase(java.util.Locale.ROOT) + " " + path)));
    return out;
  }

  /**
   * Every documented response: {@code "GET /v1/orders 200"} for a success, and one {@code "POST
   * /v1/orders 409 order_reference_in_use"} per code an error response lists.
   */
  @SuppressWarnings("unchecked")
  private Set<String> documentedResponses() {
    Set<String> out = new TreeSet<>();
    ((Map<String, Object>) spec.get("paths"))
        .forEach(
            (path, ops) ->
                ((Map<String, Object>) ops)
                    .forEach(
                        (m, op) ->
                            ((Map<String, Object>) ((Map<String, Object>) op).get("responses"))
                                .forEach(
                                    (status, response) -> {
                                      String what =
                                          m.toUpperCase(java.util.Locale.ROOT)
                                              + " "
                                              + path
                                              + " "
                                              + status;
                                      List<String> codes =
                                          (List<String>) resolved(response).get("x-error-codes");
                                      if (Integer.parseInt(status) >= 400) {
                                        assertThat(codes)
                                            .as(what + " lists its codes")
                                            .isNotEmpty();
                                        codes.forEach(c -> out.add(what + " " + c));
                                      } else {
                                        assertThat(codes).as(what).isNull();
                                        out.add(what);
                                      }
                                    })));
    return out;
  }

  /**
   * Every code an order can fail with: those the steps fail it with ({@code StepOutcome.Fail}) and
   * the one the worker gives a step that ran out of attempts or time, and the one an operator's
   * resolve gives ({@code OperatorActions.RESOLVED_CODE}).
   */
  static final List<String> ORDER_FAILURE_CODES =
      List.of(
          "out_of_stock",
          "inventory_rejected",
          "payment_declined",
          "authorization_expired",
          "capture_failed",
          "shipping_failed",
          "step_timeout",
          "operator_resolved");

  @Test
  @SuppressWarnings("unchecked")
  void anOrderFailedWithAnyCodeMatchesTheSpec() {
    Map<String, Object> order =
        (Map<String, Object>) validator.resolve("#/components/schemas/Order");
    Map<String, Object> failure =
        (Map<String, Object>) ((Map<String, Object>) order.get("properties")).get("failure");
    Map<String, Object> code =
        (Map<String, Object>) ((Map<String, Object>) failure.get("properties")).get("code");
    assertThat((List<Object>) code.get("enum"))
        .containsExactlyInAnyOrderElementsOf(ORDER_FAILURE_CODES);
    for (String c : ORDER_FAILURE_CODES) {
      String id = createdOrderId();
      jdbc.sql("UPDATE orders SET state = 'RELEASING_INVENTORY' WHERE id = CAST(:id AS uuid)")
          .param("id", id)
          .update();
      jdbc.sql(
              "UPDATE orders SET state = 'FAILED', next_attempt_at = NULL, failure_code = :code,"
                  + " failure_message = 'it failed' WHERE id = CAST(:id AS uuid)")
          .param("code", c)
          .param("id", id)
          .update();
      Api.Response r = api.get("/v1/orders/" + id);
      record("GET /v1/orders/{id}", r);
      assertThat(r.json().get("failure").get("code").asString()).isEqualTo(c);
    }
  }

  @Test
  void theValidatorCatchesWhatItShould() {
    Object order = Map.of("$ref", "#/components/schemas/Error");
    var json = new tools.jackson.databind.ObjectMapper();
    assertThat(
            validator.validate(
                json.valueToTree(Map.of("error", Map.of("code", "internal", "message", "y"))),
                order))
        .containsExactly("$.error: missing required request_id");
    assertThat(
            validator.validate(
                json.valueToTree(
                    Map.of("error", Map.of("code", "teapot", "message", "y", "request_id", "r"))),
                order))
        .singleElement()
        .asString()
        .startsWith("$.error.code: teapot is not one of [invalid_argument,");
    assertThat(validator.validate(json.valueToTree(List.of()), order))
        .singleElement()
        .asString()
        .contains("expected object");
    assertThat(
            validator.validate(
                json.valueToTree(
                    Map.of(
                        "error",
                        Map.of("code", "internal", "message", "y", "request_id", "r", "z", 1))),
                order))
        .containsExactly("$.error: unexpected property z");
  }
}
