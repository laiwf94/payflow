package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import jakarta.servlet.http.HttpServletResponse;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

/**
 * Threat model T1 (docs/threat-model.md): every response the application writes carries {@code
 * Cache-Control: no-store}, {@code X-Content-Type-Options: nosniff} and a {@code
 * Content-Security-Policy} that allows nothing, on the API port and on the operator API, whoever
 * answers: a controller, a filter that refuses, the error handler, or a filter that reset the
 * response first.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ResponseHeadersTest {

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired JdbcClient jdbc;

  /**
   * Before and after: the orders this test creates are still running their sagas when it ends, and
   * a test that starts the packaged jar with other secret keys must not find them due.
   */
  @BeforeEach
  @AfterEach
  void clean() {
    Db.truncateAll(jdbc);
  }

  private static void hardened(String what, Api.Response r) {
    ResponseHeaders.HEADERS.forEach(
        (name, value) -> assertThat(r.header(name)).as(what + " " + name).isEqualTo(value));
  }

  @Test
  void theHeadersAreTheDocumentedOnes() {
    assertThat(ResponseHeaders.HEADERS)
        .containsOnlyKeys("Cache-Control", "X-Content-Type-Options", "Content-Security-Policy")
        .containsEntry("Cache-Control", "no-store")
        .containsEntry("X-Content-Type-Options", "nosniff")
        .containsEntry("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'");
  }

  @Test
  void aResetInsideTheChainDoesNotDropThem() throws Exception {
    MockHttpServletResponse res = new MockHttpServletResponse();
    new ResponseHeaders()
        .doFilter(
            new MockHttpServletRequest("POST", "/v1/orders"),
            res,
            (rq, rs) -> {
              HttpServletResponse http = (HttpServletResponse) rs;
              http.setHeader("Location", "/v1/orders/o1");
              http.setStatus(201);
              // What the idempotency filter does when it can't store an answer.
              http.reset();
              http.setStatus(503);
            });
    assertThat(res.getStatus()).isEqualTo(503);
    assertThat(res.getHeader("Location")).isNull();
    ResponseHeaders.HEADERS.forEach(
        (name, value) -> assertThat(res.getHeader(name)).as(name).isEqualTo(value));
  }

  @Test
  void everyKindOfAnswerOnTheApiPortCarriesThem() {
    Api acme = new Api(port, TestKeys.ACME);
    String key = UUID.randomUUID().toString();
    Api.Response created = acme.post("/v1/orders", Api.orderBody(), "Idempotency-Key", key);
    assertThat(created.status()).isEqualTo(201);
    hardened("created order", created);
    String id = created.json().get("id").asString();
    Api.Response order = acme.get("/v1/orders/" + id);
    assertThat(order.status()).isEqualTo(200);
    hardened("order with an address", order);
    Api.Response replayed = acme.post("/v1/orders", Api.orderBody(), "Idempotency-Key", key);
    assertThat(replayed.header("Idempotent-Replayed")).isEqualTo("true");
    hardened("replayed order", replayed);
    hardened("listing", acme.get("/v1/orders"));
    hardened("invalid body", acme.post("/v1/orders", "{}"));
    hardened("no such order", acme.get("/v1/orders/missing"));
    hardened("no such path", acme.get("/v1/nothing-here"));
    Api anonymous = new Api(port, null);
    Api.Response refused = anonymous.get("/v1/orders");
    assertThat(refused.status()).isEqualTo(401);
    hardened("401", refused);
    for (String path : List.of("/livez", "/readyz", "/openapi.yaml", "/events/v1/envelope.json")) {
      hardened(path, anonymous.get(path));
    }
  }

  @Test
  void theOperatorApiCarriesThemOnAKeyAndOnARefusal() {
    Api ops = new Api(managementPort, TestKeys.OPERATOR);
    String merchant = "h" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    Api.Response key = ops.post("/ops/api-keys", "{\"merchant_id\":\"" + merchant + "\"}");
    assertThat(key.status()).isEqualTo(201);
    hardened("created key", key);
    Api.Response revoked =
        ops.post("/ops/api-keys/" + key.json().get("id").asString() + "/revoke", null);
    assertThat(revoked.status()).isEqualTo(200);
    hardened("revoked key", revoked);
    hardened("stuck orders", ops.get("/ops/orders/stuck?older_than=PT0S"));
    Api.Response refused = new Api(managementPort, TestKeys.ACME).get("/ops/api-keys");
    assertThat(refused.status()).isEqualTo(401);
    hardened("operator 401", refused);
  }

  /**
   * Threat model T23: a request the connector refuses before the application sees it (an encoded
   * slash in the path) gets Tomcat's own page, which must name neither the server nor its version.
   * That page is not the application's, so it has none of the headers above.
   */
  @Test
  void theConnectorsOwnErrorPageNamesNoServer() {
    Api.Response r = new Api(port, TestKeys.ACME).get("/v1/orders/a%2Fb");
    assertThat(r.status()).isEqualTo(400);
    assertThat(r.header("Server")).isNull();
    assertThat(r.body()).doesNotContainIgnoringCase("tomcat").doesNotContainIgnoringCase("apache");
    assertThat(r.body()).doesNotContainPattern("\\d+\\.\\d+\\.\\d+");
  }
}
