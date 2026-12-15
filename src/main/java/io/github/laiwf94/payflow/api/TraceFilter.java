package io.github.laiwf94.payflow.api;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.observability.Traces;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Puts every request in a trace: a new span under the caller's {@code traceparent} when it sent a
 * valid one, otherwise the root of a new trace. The span is current for the whole request, so its
 * log lines carry its ids and an order it creates stores it (see {@link Traces}).
 *
 * <p>A caller that sends more than one {@code traceparent} has sent an invalid one; the
 * specification says to start a new trace then, as for any other invalid value.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class TraceFilter extends OncePerRequestFilter {

  @Override
  protected void doFilterInternal(
      HttpServletRequest req, HttpServletResponse res, FilterChain chain)
      throws ServletException, IOException {
    var values = req.getHeaders(TraceContext.HEADER);
    String given = values != null && values.hasMoreElements() ? values.nextElement() : null;
    if (values != null && values.hasMoreElements()) {
      given = null;
    }
    TraceContext span =
        TraceContext.parse(given).map(TraceContext::child).orElseGet(TraceContext::root);
    Traces.Scope scope = Traces.open(span);
    try {
      chain.doFilter(req, res);
    } finally {
      scope.close();
    }
  }
}
