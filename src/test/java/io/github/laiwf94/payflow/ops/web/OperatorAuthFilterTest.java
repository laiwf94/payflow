package io.github.laiwf94.payflow.ops.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.security.ApiKeys;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class OperatorAuthFilterTest {

  private static final ObjectMapper JSON = JsonMapper.builder().build();
  private static final String KEY = "pf_operator_key_for_this_test";

  private static MockHttpServletResponse run(
      OperatorAuthFilter f, String auth, AtomicReference<Object> seen) throws Exception {
    MockHttpServletRequest req = new MockHttpServletRequest("GET", "/ops/orders/stuck");
    if (auth != null) {
      req.addHeader("Authorization", auth);
    }
    MockHttpServletResponse res = new MockHttpServletResponse();
    f.doFilter(
        req,
        res,
        new MockFilterChain() {
          @Override
          public void doFilter(
              jakarta.servlet.ServletRequest request, jakarta.servlet.ServletResponse response) {
            seen.set(request.getAttribute(OperatorAuthFilter.OPERATOR_ATTRIBUTE));
          }
        });
    return res;
  }

  @Test
  void withNoOperatorKeysTheApiIsOffForEveryone() throws Exception {
    OperatorAuthFilter f = new OperatorAuthFilter(Optional.empty(), JSON);
    AtomicReference<Object> seen = new AtomicReference<>();
    MockHttpServletResponse res = run(f, "Bearer " + KEY, seen);
    assertThat(res.getStatus()).isEqualTo(403);
    assertThat(JSON.readTree(res.getContentAsString()).path("error").path("code").asString())
        .isEqualTo("ops_disabled");
    assertThat(seen.get()).isNull();
  }

  @Test
  void recordsWhichOperatorAKeyBelongsTo() throws Exception {
    ApiKeys keys =
        ApiKeys.parse("alice:" + ApiKeys.hash(KEY) + ",bob:" + ApiKeys.hash("other"), "operator");
    OperatorAuthFilter f = new OperatorAuthFilter(Optional.of(keys), JSON);
    AtomicReference<Object> seen = new AtomicReference<>();
    assertThat(run(f, "Bearer " + KEY, seen).getStatus()).isEqualTo(200);
    assertThat(seen.get()).isEqualTo("alice");

    for (String bad : new String[] {null, KEY, "Bearer ", "Bearer wrong", "Basic " + KEY}) {
      seen.set(null);
      MockHttpServletResponse res = run(f, bad, seen);
      assertThat(res.getStatus()).as(String.valueOf(bad)).isEqualTo(401);
      assertThat(res.getHeader("WWW-Authenticate")).isEqualTo("Bearer");
      assertThat(seen.get()).isNull();
    }
  }

  @Test
  void malformedOperatorKeysNameTheOperatorAndNeverEchoAKey() {
    assertThatThrownBy(() -> ApiKeys.parse("Alice:" + ApiKeys.hash(KEY), "operator"))
        .hasMessageContaining("operator ids");
    assertThatThrownBy(() -> ApiKeys.parse("pf_secret_key_value", "operator"))
        .hasMessageContaining("operator:sha256hex")
        .hasMessageNotContaining("secret_key_value");
  }
}
