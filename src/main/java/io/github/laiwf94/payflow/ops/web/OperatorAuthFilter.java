package io.github.laiwf94.payflow.ops.web;

import io.github.laiwf94.payflow.ops.OpsError;
import io.github.laiwf94.payflow.security.ApiKeys;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Optional;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

/**
 * Requires {@code Authorization: Bearer <operator key>} on {@code /ops/*} and records which
 * operator it is. Operator keys are their own list ({@code PAYFLOW_OPERATOR_KEYS}, {@code
 * name:sha256hex}), checked the way merchant keys are: a merchant key never opens the operator API,
 * and an operator key never opens the merchant API. With no operator keys configured the API
 * answers 403 {@code ops_disabled} to everyone.
 */
final class OperatorAuthFilter extends OncePerRequestFilter {

  static final String OPERATOR_ATTRIBUTE = OperatorAuthFilter.class.getName() + ".operator";

  private final Optional<ApiKeys> keys;
  private final ObjectMapper json;

  OperatorAuthFilter(Optional<ApiKeys> keys, ObjectMapper json) {
    this.keys = keys;
    this.json = json;
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest req, HttpServletResponse res, FilterChain chain)
      throws ServletException, IOException {
    if (keys.isEmpty()) {
      OpsResponses.write(
          req, res, json, OpsError.OPS_DISABLED, "no operator keys: set PAYFLOW_OPERATOR_KEYS");
      return;
    }
    String header = req.getHeader(HttpHeaders.AUTHORIZATION);
    Optional<String> operator =
        header != null && header.startsWith("Bearer ")
            ? keys.get().authenticate(header.substring("Bearer ".length()))
            : Optional.empty();
    if (operator.isEmpty()) {
      res.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
      OpsResponses.write(
          req, res, json, OpsError.UNAUTHENTICATED, "missing or invalid operator key");
      return;
    }
    req.setAttribute(OPERATOR_ATTRIBUTE, operator.get());
    MDC.put("operator", operator.get());
    try {
      chain.doFilter(req, res);
    } finally {
      MDC.remove("operator");
    }
  }
}
