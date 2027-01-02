package io.github.laiwf94.payflow.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import java.io.IOException;
import java.util.Map;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Puts the same three headers on every response the application writes, on the API port and on the
 * operator API:
 *
 * <ul>
 *   <li>{@code Cache-Control: no-store}: orders carry names and addresses, a key is returned once,
 *       and nothing the API answers is safe for a shared cache or a browser to keep.
 *   <li>{@code X-Content-Type-Options: nosniff}: a browser that is handed a response treats it as
 *       the type it says it is, so a merchant's text in JSON is never run as a page.
 *   <li>{@code Content-Security-Policy: default-src 'none'; frame-ancestors 'none'}: if a response
 *       is ever rendered anyway, it may load nothing and may not be framed.
 * </ul>
 *
 * <p>They are set before the rest of the chain runs, so a refusal from any later filter carries
 * them, and set again whenever something resets the response (the idempotency filter does, to
 * replace an answer it could not store), since a reset drops every header.
 */
public final class ResponseHeaders extends OncePerRequestFilter {

  /** The headers and their values. */
  public static final Map<String, String> HEADERS =
      Map.of(
          "Cache-Control",
          "no-store",
          "X-Content-Type-Options",
          "nosniff",
          "Content-Security-Policy",
          "default-src 'none'; frame-ancestors 'none'");

  @Override
  protected void doFilterInternal(
      HttpServletRequest req, HttpServletResponse res, FilterChain chain)
      throws ServletException, IOException {
    apply(res);
    chain.doFilter(req, new Reapplying(res));
  }

  private static void apply(HttpServletResponse res) {
    HEADERS.forEach(res::setHeader);
  }

  /** Sets the headers again after a reset, which clears every header the response had. */
  private static final class Reapplying extends HttpServletResponseWrapper {

    Reapplying(HttpServletResponse res) {
      super(res);
    }

    @Override
    public void reset() {
      super.reset();
      apply((HttpServletResponse) getResponse());
    }
  }
}
