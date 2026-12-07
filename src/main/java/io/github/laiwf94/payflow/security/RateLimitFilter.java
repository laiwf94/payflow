package io.github.laiwf94.payflow.security;

import io.github.laiwf94.payflow.api.ApiError;
import io.github.laiwf94.payflow.api.ApiErrors;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.http.HttpHeaders;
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
 */
public final class RateLimitFilter extends OncePerRequestFilter {

  public static final String LIMIT = "RateLimit-Limit";
  public static final String REMAINING = "RateLimit-Remaining";
  public static final String RESET = "RateLimit-Reset";

  /** Counts refused requests, tagged by merchant. */
  public static final String REJECTED_METRIC = "payflow.api.rate_limited";

  private final RateLimiter limiter;
  private final ObjectMapper json;
  private final MeterRegistry meters;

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
      meters.counter(REJECTED_METRIC, "merchant", m).increment();
      res.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(d.retryAfterSeconds()));
      ApiErrors.write(
          req,
          res,
          json,
          ApiError.RATE_LIMITED,
          "too many requests; retry after " + d.retryAfterSeconds() + " s");
      return;
    }
    chain.doFilter(req, res);
  }
}
