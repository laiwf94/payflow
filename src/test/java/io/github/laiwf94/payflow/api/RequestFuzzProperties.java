package io.github.laiwf94.payflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.PayflowApplication;
import io.github.laiwf94.payflow.idempotency.IdempotencyFilter;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.LogScan;
import io.github.laiwf94.payflow.support.TestKeys;
import java.io.IOException;
import java.math.BigInteger;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.regex.Pattern;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.statistics.Statistics;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Fuzzing the merchant API over real HTTP: request bodies, the headers every request carries and
 * the listings' query strings, each derived from a valid request by random mutations. Whatever a
 * caller sends, the answer must be one the API documents:
 *
 * <ul>
 *   <li>never a 5xx while the database is up, so no input reaches an unhandled exception;
 *   <li>every error is JSON with a code from {@link ApiError}, at that code's status, and the
 *       request id of the response header;
 *   <li>the response's {@code X-Request-Id} is always a safe one, the caller's when theirs was;
 *   <li>a 401 says {@code WWW-Authenticate: Bearer};
 *   <li>sending the same POST again with the same {@code Idempotency-Key} gets the same answer.
 * </ul>
 *
 * Mutations come from a seed, so a failure names the seed that reproduces it. Personal values in
 * fuzzed shipping addresses are registered with {@link LogScan}, so a body that made the service
 * log one fails the suite too.
 */
class RequestFuzzProperties {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;
  private static final Pattern SAFE_REQUEST_ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

  private static final String ORDER =
      """
      {"items":[{"sku":"sku-1","quantity":2,"unit_amount":1000},
                {"sku":"sku-2","quantity":1,"unit_amount":500}],
       "currency":"EUR","merchant_reference":"fuzz-ref","capture_mode":"automatic",
       "shipping_address":{"name":"Fuzzy Example","line1":"1 Main Street","line2":"Floor 2",
                           "city":"Springfield","postal_code":"12345","country":"NL"},
       "payment_method":"pm_card_ok"}
      """;
  private static final String SPLIT_ORDER =
      """
      {"items":[{"sku":"sku-1","quantity":1,"unit_amount":2500}],"currency":"EUR",
       "shipping_address":{"name":"Fuzzy Example","line1":"1 Main Street","city":"Springfield",
                           "postal_code":"12345","country":"NL"},
       "tenders":[{"payment_method":"pm_card_ok","amount":2000,"currency":"EUR"},
                  {"payment_method":"pm_giftcard_ok","amount":500}]}
      """;
  private static final String REFUND =
      "{\"amount\":100,\"lines\":[{\"sku\":\"sku-1\",\"quantity\":1}]}";
  private static final String ENDPOINT =
      "{\"url\":\"https://hooks.example.com/fuzz\",\"enabled_events\":[\"order.completed\",\"order.failed\"],"
          + "\"description\":\"fuzz\"}";
  private static final String ENDPOINT_UPDATE =
      "{\"url\":\"https://hooks.example.com/fuzz2\",\"enabled_events\":[\"*\"],"
          + "\"description\":\"\",\"state\":\"enabled\"}";
  private static final String ROTATE = "{\"previous_secret_expires_in\":3600}";
  private static final String REPLAY =
      "{\"created_gte\":\"2026-11-02T00:00:00Z\",\"created_lt\":\"2026-11-03T00:00:00Z\","
          + "\"state\":[\"FAILED\",\"SUCCEEDED\"]}";

  private static ConfigurableApplicationContext ctx;
  private static int port;
  private static String orderId;
  private static String endpointId;
  private static final HttpClient HTTP =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

  private static synchronized void start() {
    if (ctx != null) {
      return;
    }
    ctx = new SpringApplicationBuilder(PayflowApplication.class).run("--server.port=0");
    port = Integer.parseInt(ctx.getEnvironment().getProperty("local.server.port", "0"));
    // Another class may have left the merchant at its endpoint limit.
    Db.truncateAll(ctx.getBean(JdbcClient.class));
    Reply order = send(new Req("POST", "/v1/orders", ORDER, baseHeaders("POST")));
    assertThat(order.status()).as(order.body()).isEqualTo(201);
    orderId = order.json().get("id").asString();
    Reply endpoint = send(new Req("POST", "/v1/webhook_endpoints", ENDPOINT, baseHeaders("POST")));
    assertThat(endpoint.status()).as(endpoint.body()).isEqualTo(201);
    endpointId = endpoint.json().get("id").asString();
  }

  @AfterContainer
  static void close() {
    if (ctx != null) {
      ctx.close();
      ctx = null;
    }
  }

  @Property(tries = 600)
  void anyBodyGetsADocumentedAnswer(@ForAll long seed) {
    start();
    SplittableRandom r = new SplittableRandom(seed);
    String[][] routes = {
      {"/v1/orders", ORDER},
      {"/v1/orders", SPLIT_ORDER},
      {"/v1/orders/" + orderId + "/refunds", REFUND},
      {"/v1/webhook_endpoints", ENDPOINT},
      {"/v1/webhook_endpoints/" + endpointId, ENDPOINT_UPDATE},
      {"/v1/webhook_endpoints/" + endpointId + "/rotate_secret", ROTATE},
      {"/v1/webhook_endpoints/" + endpointId + "/replay", REPLAY},
    };
    String[] route = routes[r.nextInt(routes.length)];
    String template = route[1].replace("fuzz-ref", "fuzz-" + Long.toHexString(seed));
    String body = mutateBody(template, r);
    Req req = new Req("POST", route[0], body, baseHeaders("POST"));
    Reply first = checked(req);
    Reply again = checked(req);
    assertThat(again.status()).as("the same request with the same key").isEqualTo(first.status());
    if ("true".equals(again.header(IdempotencyFilter.REPLAYED_HEADER))) {
      assertThat(again.body()).as("a replay is the first answer").isEqualTo(first.body());
    } else {
      assertThat(withoutRequestId(again.json()))
          .as("an answer given before the key is claimed is the same answer")
          .isEqualTo(withoutRequestId(first.json()));
    }
    Statistics.label("route").collect(route[0].replaceAll("[0-9a-f-]{36}", "{id}"));
    Statistics.label("status").collect(first.status());
  }

  @Property(tries = 600)
  void anyHeadersGetADocumentedAnswer(@ForAll long seed) {
    start();
    SplittableRandom r = new SplittableRandom(seed);
    String[][] routes = {
      {"GET", "/v1/orders/" + orderId, null},
      {"GET", "/v1/orders?limit=2", null},
      {"POST", "/v1/orders", ORDER.replace("fuzz-ref", "fuzz-" + Long.toHexString(seed))},
      {"POST", "/v1/orders/" + orderId + "/cancel", null},
      {"GET", "/v1/webhook_endpoints/" + endpointId + "/deliveries", null},
    };
    String[] route = routes[r.nextInt(routes.length)];
    List<String[]> headers = baseHeaders(route[0]);
    int changes = 1 + r.nextInt(3);
    for (int i = 0; i < changes; i++) {
      mutateHeaders(headers, r);
    }
    checked(new Req(route[0], route[1], route[2], headers));
    Statistics.label("header").collect(headers.isEmpty() ? "none" : headers.getLast()[0]);
  }

  @Property(tries = 400)
  void anyQueryStringGetsADocumentedAnswer(@ForAll long seed) {
    start();
    SplittableRandom r = new SplittableRandom(seed);
    boolean orders = r.nextBoolean();
    List<String> known =
        orders
            ? List.of(
                "limit",
                "cursor",
                "state",
                "created_gte",
                "created_lt",
                "currency",
                "merchant_reference")
            : List.of("limit", "cursor", "state", "event_id", "created_gte", "created_lt");
    StringBuilder query = new StringBuilder();
    int params = r.nextInt(5);
    for (int i = 0; i < params; i++) {
      String name = r.nextInt(8) == 0 ? randomText(r, 8) : known.get(r.nextInt(known.size()));
      query.append(i == 0 ? "?" : "&").append(encode(name)).append('=');
      query.append(encode(queryValue(name, r)));
    }
    String path = orders ? "/v1/orders" : "/v1/webhook_endpoints/" + endpointId + "/deliveries";
    Reply reply = checked(new Req("GET", path + query, null, baseHeaders("GET")));
    Statistics.label("status").collect(reply.status());
  }

  @Property(tries = 300)
  void anyPathIdGetsADocumentedAnswer(@ForAll long seed) {
    start();
    SplittableRandom r = new SplittableRandom(seed);
    String id =
        switch (r.nextInt(4)) {
          case 0 -> UUID.randomUUID().toString();
          case 1 -> orderId.toUpperCase(java.util.Locale.ROOT);
          case 2 -> orderId.substring(0, r.nextInt(orderId.length()));
          // Tomcat refuses encoded control characters, slashes, backslashes and semicolons in a
          // path with its own 400 page, before the application sees the request.
          default -> randomText(r, 40).replaceAll("[\\p{Cntrl}/\\\\;%]", "");
        };
    String[] paths = {
      "/v1/orders/%s",
      "/v1/orders/%s/refunds",
      "/v1/orders/%s/events",
      "/v1/webhook_endpoints/%s",
      "/v1/webhook_endpoints/%s/deliveries",
      "/v1/webhook_endpoints/" + endpointId + "/deliveries/%s"
    };
    String path = paths[r.nextInt(paths.length)].formatted(encodePath(id));
    Reply reply = checked(new Req("GET", path, null, baseHeaders("GET")));
    assertThat(reply.status()).as("%s", path).isIn(200, 400, 404);
  }

  // --- the checks every answer must pass ---

  private static Reply checked(Req req) {
    Reply reply = send(req);
    String context = req + "\n-> " + reply.status() + " " + reply.body();
    assertThat(reply.status()).as("no 5xx: %s", context).isLessThan(500);
    String id = reply.header("X-Request-Id");
    assertThat(id).as("request id: %s", context).isNotNull().matches(SAFE_REQUEST_ID);
    String sent = req.header("X-Request-Id");
    if (sent != null && SAFE_REQUEST_ID.matcher(sent).matches() && req.count("X-Request-Id") == 1) {
      assertThat(id).as("the caller's request id: %s", context).isEqualTo(sent);
    }
    if (reply.status() >= 400) {
      assertThat(reply.header("Content-Type")).as(context).startsWith("application/json");
      assertThat(reply.json()).as("a JSON error: %s", context).isNotNull();
      String code = reply.json().at("/error/code").asString(null);
      assertThat(code).as("an error code: %s", context).isNotNull();
      ApiError error = ApiError.ofCode(code);
      assertThat(error.status()).as("the code's status: %s", context).isEqualTo(reply.status());
      assertThat(reply.json().at("/error/message").isString()).as(context).isTrue();
      boolean replayed = "true".equals(reply.header(IdempotencyFilter.REPLAYED_HEADER));
      if (!replayed) {
        assertThat(reply.json().at("/error/request_id").asString(null))
            .as("the error names the request: %s", context)
            .isEqualTo(id);
      }
    }
    if (reply.status() == 401) {
      assertThat(reply.header("WWW-Authenticate")).as(context).isEqualTo("Bearer");
    }
    return reply;
  }

  private static JsonNode withoutRequestId(JsonNode json) {
    if (json == null) {
      return null;
    }
    JsonNode copy = json.deepCopy();
    if (copy.get("error") instanceof ObjectNode e) {
      e.remove("request_id");
    }
    return copy;
  }

  // --- bodies ---

  /**
   * The valid body, or one to four mutations of its tree (drop, retype or rename a field, add one,
   * blow up an array), or now and then of its text (truncate it, splice in a character, duplicate a
   * key).
   */
  static String mutateBody(String template, SplittableRandom r) {
    if (r.nextInt(12) == 0) {
      // Now and then the valid request itself, so answers that succeed are replayed too.
      return template;
    }
    if (r.nextInt(10) == 0) {
      return mutateText(template, r);
    }
    JsonNode root = JSON.readTree(template);
    int n = 1 + r.nextInt(4);
    for (int i = 0; i < n; i++) {
      List<JsonNode> containers = new ArrayList<>();
      collectContainers(root, containers, 0);
      JsonNode target = containers.get(r.nextInt(containers.size()));
      if (target instanceof ObjectNode o) {
        mutateObject(o, r);
      } else if (target instanceof ArrayNode a) {
        mutateArray(a, r);
      }
    }
    if (root instanceof ObjectNode o && r.nextInt(8) == 0) {
      return r.nextBoolean() ? "[" + JSON.writeValueAsString(o) + "]" : "null";
    }
    return JSON.writeValueAsString(root);
  }

  /**
   * The objects and arrays a mutation may change: those in the first 20 levels, so a deep value
   * isn't nested in another and the tree stays within the writer's depth limit.
   */
  private static void collectContainers(JsonNode n, List<JsonNode> out, int depth) {
    if (n.isContainer() && depth < 20) {
      out.add(n);
      for (JsonNode child : n) {
        collectContainers(child, out, depth + 1);
      }
    }
  }

  private static void mutateObject(ObjectNode o, SplittableRandom r) {
    List<String> names = new ArrayList<>(o.propertyNames());
    String name = names.isEmpty() ? "x" : names.get(r.nextInt(names.size()));
    switch (r.nextInt(5)) {
      case 0 -> o.remove(name);
      case 1, 2 -> o.set(name, randomValue(r, 3));
      case 3 -> o.set(r.nextBoolean() ? randomText(r, 10) : camel(name), randomValue(r, 2));
      default -> {
        JsonNode v = o.remove(name);
        if (v != null) {
          o.set(camel(name), v);
        }
      }
    }
  }

  private static void mutateArray(ArrayNode a, SplittableRandom r) {
    switch (r.nextInt(4)) {
      case 0 -> a.removeAll();
      case 1 -> {
        if (!a.isEmpty()) {
          JsonNode first = a.get(0);
          int copies = r.nextBoolean() ? 1 + r.nextInt(3) : 48 + r.nextInt(10);
          for (int i = 0; i < copies; i++) {
            a.add(first.deepCopy());
          }
        }
      }
      case 2 -> a.add(randomValue(r, 2));
      default -> {
        if (!a.isEmpty()) {
          a.set(r.nextInt(a.size()), randomValue(r, 2));
        }
      }
    }
  }

  private static String camel(String snake) {
    StringBuilder out = new StringBuilder();
    boolean up = false;
    for (int i = 0; i < snake.length(); i++) {
      char c = snake.charAt(i);
      if (c == '_') {
        up = true;
      } else {
        out.append(up ? Character.toUpperCase(c) : c);
        up = false;
      }
    }
    String s = out.toString();
    return s.equals(snake) ? snake.toUpperCase(java.util.Locale.ROOT) : s;
  }

  /** Strings the fields accept, or nearly: codes, states, times, URLs and ids. */
  private static final List<String> VOCABULARY =
      List.of(
          "",
          " ",
          "EUR",
          "eur",
          "pm_card_ok",
          "manual",
          "FAILED",
          "PENDING",
          "disabled",
          "2026-11-02T00:00:00Z",
          "2026-11-02",
          "-999999999-01-01T00:00:00Z",
          "order.completed",
          "http://[::1]/x",
          "https://10.0.0.1/x",
          "https://0x7f.1/x",
          "00000000-0000-0000-0000-000000000000",
          "1000",
          "true");

  /** A value of any JSON type, at the edges of what the fields accept and well past them. */
  private static JsonNode randomValue(SplittableRandom r, int depth) {
    int kind = r.nextInt(depth > 0 ? 14 : 11);
    return switch (kind) {
      case 0 -> NODES.nullNode();
      case 1 -> NODES.booleanNode(r.nextBoolean());
      case 2 ->
          NODES.numberNode(
              new long[] {
                    0,
                    -1,
                    1,
                    99_999_999,
                    100_000_000,
                    1000,
                    1001,
                    Long.MAX_VALUE,
                    Long.MIN_VALUE,
                    Integer.MAX_VALUE + 1L,
                    604_800,
                    604_801
                  }
                  [r.nextInt(12)]);
      case 3 -> NODES.numberNode(new BigInteger("9".repeat(1 + r.nextInt(40))));
      case 4 -> NODES.numberNode(r.nextBoolean() ? 1.5 : -0.0);
      case 5 -> NODES.numberNode(new java.math.BigDecimal("1e" + (300 + r.nextInt(400))));
      case 6 -> NODES.stringNode(VOCABULARY.get(r.nextInt(VOCABULARY.size())));
      case 7, 8 -> NODES.stringNode(randomText(r, 30));
      case 9 -> NODES.stringNode(randomText(r, 1 + r.nextInt(3000)));
      case 10 -> NODES.stringNode(UUID.randomUUID().toString());
      case 11 -> {
        ArrayNode a = NODES.arrayNode();
        for (int i = r.nextInt(4); i > 0; i--) {
          a.add(randomValue(r, depth - 1));
        }
        yield a;
      }
      case 12 -> {
        ObjectNode o = NODES.objectNode();
        for (int i = r.nextInt(3); i > 0; i--) {
          o.set(randomText(r, 6), randomValue(r, depth - 1));
        }
        yield o;
      }
      default -> {
        JsonNode deep = NODES.stringNode("deep");
        // Below the writer's own limit of 500; deeper documents are spliced in as text.
        for (int i = 50 + r.nextInt(400); i > 0; i--) {
          deep = r.nextBoolean() ? NODES.arrayNode().add(deep) : NODES.objectNode().set("a", deep);
        }
        yield deep;
      }
    };
  }

  private static String mutateText(String template, SplittableRandom r) {
    String compact = JSON.writeValueAsString(JSON.readTree(template));
    return switch (r.nextInt(8)) {
      case 0 -> compact.substring(0, r.nextInt(compact.length()));
      case 1 -> {
        int at = r.nextInt(compact.length());
        yield compact.substring(0, at) + randomText(r, 2) + compact.substring(at);
      }
      case 2 -> compact.replaceFirst("\\{\"", "{\"currency\":\"USD\",\"");
      case 3 -> "\uFEFF" + compact;
      case 4 -> "";
      case 5 -> compact + compact;
      case 6 -> {
        int depth = 400 + r.nextInt(2000);
        yield "{\"a\":".repeat(depth) + compact + "}".repeat(depth);
      }
      default -> randomText(r, 200);
    };
  }

  // --- headers ---

  private static List<String[]> baseHeaders(String method) {
    List<String[]> h = new ArrayList<>();
    h.add(new String[] {"Authorization", "Bearer " + TestKeys.ACME});
    h.add(new String[] {"Content-Type", "application/json"});
    h.add(new String[] {"Accept", "application/json"});
    h.add(new String[] {"X-Request-Id", "fuzz-" + UUID.randomUUID()});
    h.add(new String[] {"traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"});
    if (method.equals("POST")) {
      h.add(new String[] {"Idempotency-Key", UUID.randomUUID().toString()});
    }
    return h;
  }

  private static final String[] FUZZED_HEADERS = {
    "Authorization", "Content-Type", "Accept", "X-Request-Id", "traceparent", "Idempotency-Key"
  };

  /** Replaces, removes or repeats one of the headers the API reads. */
  private static void mutateHeaders(List<String[]> headers, SplittableRandom r) {
    String name = FUZZED_HEADERS[r.nextInt(FUZZED_HEADERS.length)];
    int action = r.nextInt(6);
    if (action == 0) {
      headers.removeIf(h -> h[0].equals(name));
      return;
    }
    String value = headerValue(name, r);
    if (action != 1) {
      headers.removeIf(h -> h[0].equals(name));
    }
    headers.add(new String[] {name, value});
  }

  private static String headerValue(String name, SplittableRandom r) {
    if (r.nextInt(3) == 0) {
      return fieldText(r, r.nextInt(4) == 0 ? 300 : 40);
    }
    return switch (name) {
      case "Authorization" ->
          pick(
              r,
              "Bearer " + TestKeys.GLOBEX,
              "bearer " + TestKeys.ACME,
              "Bearer  " + TestKeys.ACME,
              "Bearer " + TestKeys.ACME + " ",
              "Bearer",
              "Bearer ",
              "Basic YWNtZTpzZWNyZXQ=",
              "Bearer pf_test_acme_key_012345678",
              "Bearer " + TestKeys.ACME + "\t",
              "Bearer " + fieldText(r, 60));
      case "Content-Type" ->
          pick(
              r,
              "application/json; charset=utf-8",
              "application/json; charset=latin1",
              "application/json;;",
              "application/JSON",
              "text/plain",
              "application/x-www-form-urlencoded",
              "application/*",
              "*/*",
              "application/json; boundary=\"x",
              "a/b/c",
              "/",
              "json",
              "application/merge-patch+json");
      case "Accept" ->
          pick(
              r,
              "*/*",
              "text/html",
              "application/xml",
              "application/json;q=0",
              "application/json;q=abc",
              "text/html, application/json;q=0.1",
              "a/b/c",
              "/",
              "application/*",
              ";;;",
              "application/json; charset=\"");
      case "X-Request-Id" ->
          pick(
              r,
              "a".repeat(64),
              "a".repeat(65),
              "has space",
              "tab\there",
              "ok.id_-9",
              "",
              "\u00e9t\u00e9",
              "<script>");
      case "traceparent" ->
          pick(
              r,
              "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
              "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
              "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
              "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
              "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
              "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
              "");
      default ->
          pick(r, "", " ", "k", "k".repeat(255), "k".repeat(256), "has space", "\u00e9", "k\t");
    };
  }

  // --- query strings ---

  private static String queryValue(String name, SplittableRandom r) {
    if (r.nextInt(3) == 0) {
      return randomText(r, r.nextInt(5) == 0 ? 500 : 20);
    }
    return switch (name) {
      case "limit" -> pick(r, "0", "1", "100", "101", "-1", "1e2", "007", "9999", "", " 5");
      case "cursor" ->
          pick(r, "", "A".repeat(55), "A".repeat(54), "A".repeat(56), "=".repeat(55), "a b");
      case "state" ->
          pick(r, "PENDING", "FAILED,COMPLETED", "pending", "", ",", "SUCCEEDED", "NOPE,", "A,,B");
      case "created_gte", "created_lt" ->
          pick(
              r,
              "2026-11-02T00:00:00Z",
              "2026-11-02T00:00:00.123456789Z",
              "2026-11-02T00:00:00+01:00",
              "2026-11-02",
              "-1000000000-01-01T00:00:00Z",
              "+1000000000-12-31T23:59:59Z",
              "9999-12-31T23:59:59.999999Z",
              "0000-01-01T00:00:00Z",
              "1700000000",
              "");
      case "currency" -> pick(r, "EUR", "eur", "EURO", "", "E1R");
      case "event_id" ->
          pick(
              r,
              UUID.randomUUID().toString(),
              UUID.randomUUID().toString().toUpperCase(java.util.Locale.ROOT),
              "x");
      default -> pick(r, "fuzz-ref", "", "has space", "r".repeat(128), "r".repeat(129));
    };
  }

  // --- text ---

  private static final String[] ALPHABETS = {
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
    " !\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~",
    "\u0000\u0001\u0007\b\t\n\r\u001b\u007f",
    "\u00e9\u00fc\u00df\u4e2d\u6587\u0645\u0631\u062d\u0628\u0627\u200b\u202e\ufeff\uffff",
    "\ud83d\ude00\ud800\udc00",
  };

  /** Text mixing letters, punctuation, control characters, non-Latin scripts and astral pairs. */
  private static String randomText(SplittableRandom r, int max) {
    int n = r.nextInt(max + 1);
    StringBuilder out = new StringBuilder(n);
    String alphabet = ALPHABETS[r.nextInt(ALPHABETS.length)];
    for (int i = 0; i < n; i++) {
      if (r.nextInt(8) == 0) {
        alphabet = ALPHABETS[r.nextInt(ALPHABETS.length)];
      }
      char c = alphabet.charAt(r.nextInt(alphabet.length()));
      if (Character.isHighSurrogate(c) && r.nextInt(4) != 0) {
        out.append("\ud83d\ude00");
      } else {
        out.append(c);
      }
    }
    return out.toString();
  }

  /**
   * Text a header may carry: visible ASCII, spaces, tabs and Latin-1. Control characters are
   * refused by the HTTP connector before the application sees them, so they aren't this test's.
   */
  private static String fieldText(SplittableRandom r, int max) {
    int n = r.nextInt(max + 1);
    StringBuilder out = new StringBuilder(n);
    for (int i = 0; i < n; i++) {
      int kind = r.nextInt(10);
      out.append(
          kind == 0
              ? '\t'
              : kind == 1 ? (char) (0xa0 + r.nextInt(0x60)) : (char) (0x20 + r.nextInt(0x5f)));
    }
    return out.toString();
  }

  @SafeVarargs
  private static <T> T pick(SplittableRandom r, T... options) {
    return options[r.nextInt(options.length)];
  }

  private static String encode(String s) {
    return URLEncoder.encode(s, StandardCharsets.UTF_8);
  }

  /** Percent-encodes everything but unreserved characters, as a path segment. */
  private static String encodePath(String s) {
    return encode(s).replace("+", "%20");
  }

  // --- HTTP ---

  private record Req(String method, String path, String body, List<String[]> headers) {
    String header(String name) {
      return headers.stream()
          .filter(h -> h[0].equals(name))
          .map(h -> h[1])
          .findFirst()
          .orElse(null);
    }

    long count(String name) {
      return headers.stream().filter(h -> h[0].equals(name)).count();
    }

    @Override
    public String toString() {
      StringBuilder s = new StringBuilder(method).append(' ').append(path);
      for (String[] h : headers) {
        s.append("\n  ").append(h[0]).append(": ").append(printable(h[1]));
      }
      if (body != null) {
        String b = body.length() > 400 ? body.substring(0, 400) + "..." : body;
        s.append("\n  ").append(printable(b));
      }
      return s.toString();
    }

    private static String printable(String s) {
      StringBuilder out = new StringBuilder();
      s.codePoints()
          .forEach(
              c -> {
                if (c < 0x20 || c == 0x7f || (c > 0x7e && c < 0xa0)) {
                  out.append(String.format("\\u%04x", c));
                } else {
                  out.appendCodePoint(c);
                }
              });
      return out.toString();
    }
  }

  private record Reply(int status, String body, JsonNode json, HttpResponse<String> raw) {
    String header(String name) {
      return raw.headers().firstValue(name).orElse(null);
    }
  }

  private static Reply send(Req req) {
    HttpRequest.Builder b =
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + req.path()))
            .timeout(Duration.ofSeconds(30))
            .method(
                req.method(),
                req.body() == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(req.body()));
    for (String[] h : req.headers()) {
      b.header(h[0], h[1]);
    }
    if (req.body() != null) {
      registerPersonalValues(req.body());
    }
    try {
      HttpResponse<String> r = HTTP.send(b.build(), HttpResponse.BodyHandlers.ofString());
      JsonNode json = null;
      try {
        json = r.body().isEmpty() ? null : JSON.readTree(r.body());
      } catch (JacksonException e) {
        json = null;
      }
      return new Reply(r.statusCode(), r.body(), json, r);
    } catch (IOException e) {
      throw new IllegalStateException(req.toString(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /**
   * Registers the personal fields of every {@code shipping_address} in the body with {@link
   * LogScan}, as {@code Api} does, except values that could appear in a log line by coincidence:
   * the fixed vocabulary above (an event type moved into a name, say) and short or mostly
   * punctuation strings.
   */
  private static void registerPersonalValues(String body) {
    JsonNode tree;
    try {
      tree = JSON.readTree(body);
    } catch (JacksonException e) {
      return;
    }
    registerPersonalValues(tree);
  }

  private static void registerPersonalValues(JsonNode node) {
    if (node == null) {
      return;
    }
    if (node.get("shipping_address") instanceof ObjectNode a) {
      for (String field : List.of("name", "line1", "line2", "city", "postal_code")) {
        JsonNode v = a.get(field);
        if (v != null && v.isString() && distinctive(v.asString())) {
          LogScan.personal(v.asString());
        }
      }
    }
    for (JsonNode child : node) {
      registerPersonalValues(child);
    }
  }

  private static boolean distinctive(String value) {
    long alphanumeric = value.chars().filter(Character::isLetterOrDigit).count();
    return value.strip().length() >= 8 && alphanumeric >= 4 && !VOCABULARY.contains(value);
  }
}
