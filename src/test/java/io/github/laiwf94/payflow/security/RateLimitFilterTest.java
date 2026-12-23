package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.api.RequestIds;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** The filter's answers and headers, on a clock the test moves by hand. */
class RateLimitFilterTest {

  private static final long MS = 1_000_000L;

  private final AtomicLong now = new AtomicLong();
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
  private final ObjectMapper json = new ObjectMapper();
  private final AtomicInteger passed = new AtomicInteger();
  private final RateLimitFilter filter =
      new RateLimitFilter(
          new RateLimiter(
              new RateLimiter.Limit(2, 3), Map.of("globex", new RateLimiter.Limit(1, 1)), now::get),
          json,
          meters);

  private MockHttpServletResponse call(String merchant) throws Exception {
    MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/orders");
    if (merchant != null) {
      req.setAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE, merchant);
    }
    MockHttpServletResponse res = new MockHttpServletResponse();
    filter.doFilter(req, res, (rq, rs) -> passed.incrementAndGet());
    return res;
  }

  private double rejected(String merchant) {
    var c = meters.find(RateLimitFilter.REJECTED_METRIC).tag("merchant", merchant).counter();
    return c == null ? 0 : c.count();
  }

  @Test
  void allowedRequestsPassWithTheirQuotaInTheHeaders() throws Exception {
    MockHttpServletResponse first = call("acme");
    assertThat(passed).hasValue(1);
    assertThat(first.getStatus()).isEqualTo(200);
    assertThat(first.getHeader("RateLimit-Limit")).isEqualTo("3");
    assertThat(first.getHeader("RateLimit-Remaining")).isEqualTo("2");
    // One token used, back in 500 ms: rounded up to a second.
    assertThat(first.getHeader("RateLimit-Reset")).isEqualTo("1");
    assertThat(first.getHeader("Retry-After")).isNull();
    call("acme");
    MockHttpServletResponse third = call("acme");
    assertThat(third.getHeader("RateLimit-Remaining")).isEqualTo("0");
    assertThat(third.getHeader("RateLimit-Reset")).isEqualTo("2");
    assertThat(passed).hasValue(3);
  }

  @Test
  void overTheLimitIs429WithRetryAfterAndTheErrorBody() throws Exception {
    for (int i = 0; i < 3; i++) {
      call("acme");
    }
    now.addAndGet(200 * MS);
    MockHttpServletResponse res = call("acme");
    assertThat(passed).as("the request never reaches the API").hasValue(3);
    assertThat(res.getStatus()).isEqualTo(429);
    assertThat(res.getContentType()).isEqualTo("application/json");
    assertThat(res.getHeader("Retry-After")).isEqualTo("1");
    assertThat(res.getHeader("RateLimit-Limit")).isEqualTo("3");
    assertThat(res.getHeader("RateLimit-Remaining")).isEqualTo("0");
    assertThat(res.getHeader("RateLimit-Reset")).isEqualTo("2");
    JsonNode body = json.readTree(res.getContentAsString());
    assertThat(body.path("error").path("code").asString()).isEqualTo("rate_limited");
    assertThat(body.path("error").path("message").asString())
        .isEqualTo("too many requests; retry after 1 s");
    assertThat(rejected("acme")).isEqualTo(1);

    // Once the token is back the merchant gets through, and other merchants never noticed.
    now.addAndGet(300 * MS);
    assertThat(call("acme").getStatus()).isEqualTo(200);
    assertThat(call("globex").getStatus()).isEqualTo(200);
    assertThat(passed).hasValue(5);
    assertThat(rejected("globex")).isZero();
  }

  @Test
  void aRefusalIsTheStandardErrorWithTheRequestIdAndAFixedLength() throws Exception {
    HttpServlet api =
        new HttpServlet() {
          @Override
          protected void service(HttpServletRequest rq, HttpServletResponse rs) {
            passed.incrementAndGet();
          }
        };
    MockHttpServletResponse refused = null;
    for (int i = 0; i < 4; i++) {
      MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/orders");
      req.addHeader(RequestIds.HEADER, "req-" + i + "_A.z");
      req.setAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE, "acme");
      refused = new MockHttpServletResponse();
      // As in the application: the request id filter runs first and the refusal echoes its id.
      new MockFilterChain(api, new RequestIds(), filter).doFilter(req, refused);
    }
    assertThat(passed).hasValue(3);
    assertThat(refused.getStatus()).isEqualTo(429);
    assertThat(refused.getContentType()).isEqualTo("application/json");
    byte[] bytes = refused.getContentAsByteArray();
    assertThat(refused.getContentLength()).isEqualTo(bytes.length);
    assertThat(new String(bytes, StandardCharsets.UTF_8))
        .isEqualTo(
            "{\"error\":{\"code\":\"rate_limited\",\"message\":\"too many requests; retry after"
                + " 1 s\",\"request_id\":\"req-3_A.z\"}}");
    // Byte for byte what ApiErrors would have written through Jackson.
    assertThat(json.readTree(bytes))
        .isEqualTo(
            json.valueToTree(
                io.github.laiwf94.payflow.api.ApiErrors.body(
                    io.github.laiwf94.payflow.api.ApiError.RATE_LIMITED,
                    "too many requests; retry after 1 s",
                    "req-3_A.z")));

    // A long wait is written in full: a bucket refilling once every 100 s.
    RateLimitFilter slowFilter =
        new RateLimitFilter(
            new RateLimiter(new RateLimiter.Limit(0.01, 1), Map.of(), now::get), json, meters);
    MockHttpServletResponse slow = null;
    for (int i = 0; i < 2; i++) {
      MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/orders");
      req.setAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE, "globex");
      slow = new MockHttpServletResponse();
      slowFilter.doFilter(req, slow, (rq, rs) -> passed.incrementAndGet());
    }
    assertThat(slow.getStatus()).isEqualTo(429);
    assertThat(slow.getHeader("Retry-After")).isEqualTo("100");
    assertThat(slow.getContentLength()).isEqualTo(slow.getContentAsByteArray().length);
    JsonNode error = json.readTree(slow.getContentAsString()).path("error");
    assertThat(error.path("message").asString()).isEqualTo("too many requests; retry after 100 s");
    // Without the request id filter there is no id, and the body says so as ApiErrors does.
    assertThat(error.path("request_id").asString()).isEqualTo("unknown");
    assertThat(rejected("acme")).isEqualTo(1);
    assertThat(rejected("globex")).isEqualTo(1);
  }

  @Test
  void onlyIdsThatNeedNoEscapingAreWrittenByHand() {
    assertThat(RateLimitFilter.plain("3f2a9c1e-7b4d-4f6a-9e21-0c5d8b7a6f10")).isTrue();
    assertThat(RateLimitFilter.plain("Req.1_a-Z")).isTrue();
    assertThat(RateLimitFilter.plain("x".repeat(128))).isTrue();
    assertThat(RateLimitFilter.plain("x".repeat(129))).isFalse();
    assertThat(RateLimitFilter.plain("")).isFalse();
    for (String bad : new String[] {"a\"b", "a\\b", "a b", "a/b", "é", "a\nb", "a\u0000b"}) {
      assertThat(RateLimitFilter.plain(bad)).as(bad).isFalse();
    }
  }

  @Test
  void eachMerchantIsCountedOnItsOwnLimit() throws Exception {
    assertThat(call("globex").getHeader("RateLimit-Limit")).isEqualTo("1");
    MockHttpServletResponse refused = call("globex");
    assertThat(refused.getStatus()).isEqualTo(429);
    assertThat(refused.getHeader("Retry-After")).isEqualTo("1");
    assertThat(call("globex").getStatus()).isEqualTo(429);
    assertThat(rejected("globex")).isEqualTo(2);
    assertThat(rejected("acme")).isZero();
    assertThat(call("acme").getStatus()).isEqualTo(200);
  }

  @Test
  void aRequestWithNoMerchantIsLeftToAuthentication() throws Exception {
    MockHttpServletResponse res = call(null);
    assertThat(passed).hasValue(1);
    assertThat(res.getHeader("RateLimit-Limit")).isNull();
  }

  @Test
  void propertiesBuildTheLimitsAndRefuseUnknownMerchants() {
    ApiKeys keys =
        ApiKeys.parse(
            "acme:"
                + ApiKeys.hash("a")
                + ",globex:"
                + ApiKeys.hash("b")
                + ",tight:"
                + ApiKeys.hash("c"));
    assertThat(keys.merchants()).containsExactly("acme", "globex", "tight");
    RateLimitProperties props =
        new RateLimitProperties(
            true,
            200,
            400,
            Map.of(
                "globex", new RateLimitProperties.Merchant(5.0, null),
                "tight", new RateLimitProperties.Merchant(null, 1)));
    assertThat(props.defaults()).isEqualTo(new RateLimiter.Limit(200, 400));
    assertThat(props.overrides(keys.merchants()))
        .isEqualTo(
            Map.of(
                "globex", new RateLimiter.Limit(5, 400),
                "tight", new RateLimiter.Limit(200, 1)));
    assertThat(new RateLimitProperties(true, 1, 1, null).overrides(keys.merchants())).isEmpty();

    RateLimitProperties stranger =
        new RateLimitProperties(
            true, 200, 400, Map.of("initech", new RateLimitProperties.Merchant(1.0, 1)));
    assertThatThrownBy(() -> stranger.overrides(keys.merchants()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("payflow.rate-limit.merchants.initech names a merchant with no API key");
    RateLimitProperties zero =
        new RateLimitProperties(
            true, 200, 400, Map.of("acme", new RateLimitProperties.Merchant(0.0, null)));
    assertThatThrownBy(() -> zero.overrides(keys.merchants())).hasMessageContaining("rate");
    assertThatThrownBy(() -> new RateLimitProperties(true, 200, 0, null).defaults())
        .hasMessageContaining("burst");
  }
}
