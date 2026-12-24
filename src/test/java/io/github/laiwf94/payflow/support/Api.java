package io.github.laiwf94.payflow.support;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** A small HTTP client for API tests, over a real socket. */
public final class Api {

  /** A response with its body parsed when it is JSON. */
  public record Response(int status, String body, JsonNode json, HttpResponse<String> raw) {
    public String header(String name) {
      return raw.headers().firstValue(name).orElse(null);
    }

    public String errorCode() {
      return json == null ? null : json.path("error").path("code").asString(null);
    }
  }

  private static final ObjectMapper JSON = new ObjectMapper();

  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  private final int port;
  private final String key;

  public Api(int port, String key) {
    this.port = port;
    this.key = key;
  }

  public Api as(String otherKey) {
    return new Api(port, otherKey);
  }

  public Response get(String path, String... headers) {
    return send("GET", path, null, headers);
  }

  public Response post(String path, String body, String... headers) {
    return send("POST", path, body, headers);
  }

  public Response send(String method, String path, String body, String... headers) {
    HttpRequest.Builder b =
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
            .timeout(Duration.ofSeconds(30))
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body));
    if (key != null) {
      b.header("Authorization", "Bearer " + key);
    }
    if (body != null) {
      b.header("Content-Type", "application/json");
      registerPersonalValues(body);
    }
    if (method.equals("POST")) {
      // Every POST needs a key; tests that care about keys pass their own.
      b.setHeader("Idempotency-Key", UUID.randomUUID().toString());
    }
    for (int i = 0; i < headers.length; i += 2) {
      b.setHeader(headers[i], headers[i + 1]);
    }
    try {
      HttpResponse<String> r = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
      JsonNode json = null;
      if (r.body() != null && r.body().startsWith("{")) {
        json = JSON.readTree(r.body());
      }
      return new Response(r.statusCode(), r.body(), json, r);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /**
   * Every personal value a request sends is one no log line may hold (see {@link LogScan}). A body
   * that isn't JSON is a test of the API's answer to that, and carries nothing to register.
   */
  private static void registerPersonalValues(String body) {
    if (!body.contains("shipping_address")) {
      return;
    }
    try {
      LogScan.personal(JSON.readTree(body));
    } catch (JacksonException e) {
      // Not JSON: the test sends it to see it refused.
    }
  }

  /** A valid order body for 2 x 10.00 + 1 x 5.00 EUR. */
  public static String orderBody() {
    return orderBody("pm_card_ok", "12345");
  }

  /** {@link #orderBody()} with a {@code merchant_reference}, JSON-escaped. */
  public static String orderBody(String merchantReference) {
    String escaped = merchantReference.replace("\\", "\\\\").replace("\"", "\\\"");
    return "{\"merchant_reference\":\"" + escaped + "\"," + orderBody().strip().substring(1);
  }

  /**
   * {@link #orderBody()}, whose total is 2500 EUR, paid with {@code tenders} (a JSON array) instead
   * of a {@code payment_method}.
   */
  public static String splitOrderBody(String tenders) {
    return orderBody().replace("\"payment_method\":\"pm_card_ok\"", "\"tenders\":" + tenders);
  }

  /** {@link #orderBody()} for an order the merchant captures: {@code capture_mode} manual. */
  public static String manualOrderBody() {
    return "{\"capture_mode\":\"manual\"," + orderBody().strip().substring(1);
  }

  public static String orderBody(String paymentMethod, String postalCode) {
    return """
        {"items":[{"sku":"sku-1","quantity":2,"unit_amount":1000},
                  {"sku":"sku-2","quantity":1,"unit_amount":500}],
         "currency":"EUR",
         "shipping_address":{"name":"Alice Example","line1":"1 Main Street","city":"Springfield",
                             "postal_code":"%s","country":"NL"},
         "payment_method":"%s"}
        """
        .formatted(postalCode, paymentMethod);
  }
}
