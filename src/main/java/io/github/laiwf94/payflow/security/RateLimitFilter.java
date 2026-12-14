package io.github.laiwf94.payflow.security;

import io.github.laiwf94.payflow.api.ApiError;
import io.github.laiwf94.payflow.api.ApiErrors;
import io.github.laiwf94.payflow.api.RequestIds;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

/**
 * Limits each merchant's requests to the merchant API, right after {@link ApiKeyFilter} has said
 * who is asking and before the body is read or an idempotency key is claimed.
 *
 * <p>Every request it lets through carries {@code RateLimit-Limit} (the bucket's size), {@code
 * RateLimit-Remaining} (tokens left) and {@code RateLimit-Reset} (seconds until the bucket is full
 * again). A refused request is {@code 429 rate_limited} with the same headers and {@code
 * Retry-After}, the seconds until a token is free. Nothing is stored for it, so a retry with the
 * same {@code Idempotency-Key} runs as if the first attempt never happened.
 *
 * <p>A merchant far over its limit can send many more refused requests than allowed ones, so the
 * refusal is kept cheap: no body is read, the error is written from bytes prepared once instead of
 * through Jackson, with its length set so it is not chunked, and the per-merchant counter is looked
 * up once rather than on every refusal. docs/DESIGN.md has the cost of a refusal next to an order.
 */
public final class RateLimitFilter extends OncePerRequestFilter {

  public static final String LIMIT = "RateLimit-Limit";
  public static final String REMAINING = "RateLimit-Remaining";
  public static final String RESET = "RateLimit-Reset";

  /** Counts refused requests, tagged by merchant. */
  public static final String REJECTED_METRIC = "payflow.api.rate_limited";

  // {"error":{"code":"rate_limited","message":"too many requests; retry after N
  // s","request_id":"…"}}
  // in that order, the same shape ApiErrors writes.
  private static final byte[] BODY_START =
      ascii(
          "{\"error\":{\"code\":\""
              + ApiError.RATE_LIMITED.code()
              + "\",\"message\":\"too many requests; retry after ");
  private static final byte[] BODY_MIDDLE = ascii(" s\",\"request_id\":\"");
  private static final byte[] BODY_END = ascii("\"}}");

  private final RateLimiter limiter;
  private final ObjectMapper json;
  private final MeterRegistry meters;
  // Bounded by the merchants with API keys, like the limiter's buckets.
  private final ConcurrentHashMap<String, Counter> rejected = new ConcurrentHashMap<>();

  public RateLimitFilter(RateLimiter limiter, ObjectMapper json, MeterRegistry meters) {
    this.limiter = limiter;
    this.json = json;
    this.meters = meters;
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest req, HttpServletResponse res, FilterChain chain)
      throws ServletException, IOException {
    Object merchant = req.getAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE);
    if (!(merchant instanceof String m)) {
      // Authentication runs first and answers anonymous requests itself; nothing to count here.
      chain.doFilter(req, res);
      return;
    }
    RateLimiter.Decision d = limiter.acquire(m);
    res.setHeader(LIMIT, Integer.toString(d.limit()));
    res.setHeader(REMAINING, Integer.toString(d.remaining()));
    res.setHeader(RESET, Long.toString(d.resetSeconds()));
    if (!d.allowed()) {
      rejected.computeIfAbsent(m, k -> meters.counter(REJECTED_METRIC, "merchant", k)).increment();
      String wait = Long.toString(d.retryAfterSeconds());
      res.setHeader(HttpHeaders.RETRY_AFTER, wait);
      refuse(req, res, wait);
      return;
    }
    chain.doFilter(req, res);
  }

  private void refuse(HttpServletRequest req, HttpServletResponse res, String wait)
      throws IOException {
    String id = RequestIds.of(req);
    if (!plain(id)) {
      // Request ids are generated or checked to be plain, so this is only a safety net: anything
      // that would need escaping goes through Jackson.
      ApiErrors.write(
          req, res, json, ApiError.RATE_LIMITED, "too many requests; retry after " + wait + " s");
      return;
    }
    int n = BODY_START.length + wait.length() + BODY_MIDDLE.length + id.length() + BODY_END.length;
    byte[] body = new byte[n];
    int at = put(body, 0, BODY_START);
    at = put(body, at, wait);
    at = put(body, at, BODY_MIDDLE);
    at = put(body, at, id);
    put(body, at, BODY_END);
    res.setStatus(ApiError.RATE_LIMITED.status());
    res.setContentType(MediaType.APPLICATION_JSON_VALUE);
    res.setContentLength(n);
    res.getOutputStream().write(body);
  }

  /** Whether {@code s} is short and needs no JSON escaping: letters, digits, '.', '_' and '-'. */
  static boolean plain(String s) {
    if (s.isEmpty() || s.length() > 128) {
      return false;
    }
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      boolean ok =
          (c >= 'a' && c <= 'z')
              || (c >= 'A' && c <= 'Z')
              || (c >= '0' && c <= '9')
              || c == '.'
              || c == '_'
              || c == '-';
      if (!ok) {
        return false;
      }
    }
    return true;
  }

  private static int put(byte[] to, int at, byte[] from) {
    System.arraycopy(from, 0, to, at, from.length);
    return at + from.length;
  }

  /** Copies a string already known to be ASCII. */
  private static int put(byte[] to, int at, String s) {
    for (int i = 0; i < s.length(); i++) {
      to[at + i] = (byte) s.charAt(i);
    }
    return at + s.length();
  }

  private static byte[] ascii(String s) {
    return s.getBytes(StandardCharsets.US_ASCII);
  }
}
