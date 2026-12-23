package io.github.laiwf94.payflow.ops.web;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.security.MerchantKeys;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.TestKeys;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import tools.jackson.databind.JsonNode;

/**
 * Creating, listing and revoking merchant API keys through the operator API, over real sockets: a
 * created key works on the merchant API at once and a revoked one stops at once, and neither a key
 * nor its hash is ever shown after the response that made it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OpsApiKeyTest {

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired MerchantKeys keys;

  private Api ops() {
    return new Api(managementPort, TestKeys.OPERATOR);
  }

  private static String merchant() {
    return "k" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
  }

  private Api.Response create(String merchant, String label) {
    String body =
        label == null
            ? "{\"merchant_id\":\"" + merchant + "\"}"
            : "{\"merchant_id\":\"" + merchant + "\",\"label\":\"" + label + "\"}";
    return ops().post("/ops/api-keys", body);
  }

  @Test
  void aCreatedKeyWorksAtOnceAndARevokedOneStopsAtOnce() {
    String m = merchant();
    Api.Response created = create(m, "checkout service");
    assertThat(created.status()).isEqualTo(201);
    assertThat(created.header("Cache-Control")).isEqualTo("no-store");
    JsonNode k = created.json();
    String key = k.get("key").asString();
    String id = k.get("id").asString();
    assertThat(key).startsWith("pf_");
    assertThat(k.get("merchant_id").asString()).isEqualTo(m);
    assertThat(k.get("prefix").asString()).isEqualTo(key.substring(0, 7));
    assertThat(k.get("label").asString()).isEqualTo("checkout service");
    assertThat(k.get("status").asString()).isEqualTo("active");
    assertThat(k.get("created_by").asString()).isEqualTo("ops");
    // Empty fields are left out, as everywhere in the API.
    assertThat(k.has("revoked_at")).isFalse();

    Api merchantApi = new Api(port, key);
    Api.Response order = merchantApi.post("/v1/orders", Api.orderBody());
    assertThat(order.status()).isEqualTo(201);
    String orderPath = "/v1/orders/" + order.json().get("id").asString();
    assertThat(merchantApi.get(orderPath).status()).isEqualTo(200);
    assertThat(new Api(port, TestKeys.ACME).get(orderPath).status()).isEqualTo(404);

    // The listing shows the key without the key, and the use once the copy is refreshed.
    keys.refresh();
    Api.Response listed = ops().get("/ops/api-keys?merchant_id=" + m);
    assertThat(listed.status()).isEqualTo(200);
    JsonNode only = listed.json().get("data").get(0);
    assertThat(listed.json().get("data").size()).isEqualTo(1);
    assertThat(only.get("id").asString()).isEqualTo(id);
    assertThat(only.has("key")).isFalse();
    assertThat(only.has("last_used_at")).isTrue();
    assertThat(listed.body()).doesNotContain(key.substring(7));

    Api.Response revoked = ops().post("/ops/api-keys/" + id + "/revoke", null);
    assertThat(revoked.status()).isEqualTo(200);
    assertThat(revoked.json().get("status").asString()).isEqualTo("revoked");
    assertThat(revoked.json().get("revoked_by").asString()).isEqualTo("ops");
    assertThat(merchantApi.get(orderPath).status()).isEqualTo(401);

    // Revoking again answers the same.
    Api.Response again = ops().post("/ops/api-keys/" + id + "/revoke", null);
    assertThat(again.status()).isEqualTo(200);
    assertThat(again.body()).isEqualTo(revoked.body());
  }

  @Test
  void aMerchantCanHaveTwoKeysAtOnceToRotate() {
    String m = merchant();
    String oldKey = create(m, "old").json().get("key").asString();
    JsonNode next = create(m, "new").json();
    String newKey = next.get("key").asString();
    assertThat(new Api(port, oldKey).post("/v1/orders", Api.orderBody()).status()).isEqualTo(201);
    assertThat(new Api(port, newKey).post("/v1/orders", Api.orderBody()).status()).isEqualTo(201);
    Api.Response list = ops().get("/ops/api-keys?merchant_id=" + m);
    assertThat(list.json().get("data").size()).isEqualTo(2);
    assertThat(list.json().get("data").get(0).get("label").asString()).isEqualTo("old");
    // Orders made with either key are the merchant's.
    assertThat(new Api(port, newKey).get("/v1/orders?limit=10").json().get("data").size())
        .isEqualTo(2);
  }

  @Test
  void badRequestsAreRefused() {
    assertThat(ops().post("/ops/api-keys", null).errorCode()).isEqualTo("invalid_request");
    assertThat(ops().post("/ops/api-keys", "not json").errorCode()).isEqualTo("invalid_request");
    assertThat(ops().post("/ops/api-keys", "{}").errorCode()).isEqualTo("invalid_request");
    assertThat(create("Not Valid", null).errorCode()).isEqualTo("invalid_request");
    assertThat(create(merchant(), " ").errorCode()).isEqualTo("invalid_request");
    assertThat(create(merchant(), "x".repeat(101)).errorCode()).isEqualTo("invalid_request");
    assertThat(ops().get("/ops/api-keys?limit=0").errorCode()).isEqualTo("invalid_request");
    assertThat(ops().get("/ops/api-keys?limit=501").errorCode()).isEqualTo("invalid_request");
    assertThat(ops().get("/ops/api-keys?limit=x").errorCode()).isEqualTo("invalid_request");
    assertThat(ops().get("/ops/api-keys?merchant_id=Nope!").errorCode())
        .isEqualTo("invalid_request");

    Api.Response missing = ops().post("/ops/api-keys/" + UUID.randomUUID() + "/revoke", null);
    assertThat(missing.status()).isEqualTo(404);
    assertThat(missing.errorCode()).isEqualTo("api_key_not_found");
    assertThat(ops().post("/ops/api-keys/1-2-3-4-5/revoke", null).errorCode())
        .isEqualTo("api_key_not_found");
  }

  @Test
  void onlyOperatorsManageKeysAndOnlyOnTheManagementPort() {
    assertThat(new Api(managementPort, TestKeys.ACME).get("/ops/api-keys").status()).isEqualTo(401);
    assertThat(new Api(managementPort, null).post("/ops/api-keys", "{}").status()).isEqualTo(401);
    assertThat(new Api(port, TestKeys.ACME).get("/ops/api-keys").status()).isEqualTo(404);
    // The listing has the imported test keys, which have no prefix, since only a hash was given.
    Api.Response all = ops().get("/ops/api-keys?merchant_id=acme");
    assertThat(all.json().get("data").get(0).get("created_by").asString())
        .isEqualTo("PAYFLOW_API_KEYS");
    assertThat(all.json().get("data").get(0).has("prefix")).isFalse();
  }
}
