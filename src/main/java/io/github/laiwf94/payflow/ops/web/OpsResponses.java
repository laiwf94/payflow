package io.github.laiwf94.payflow.ops.web;

import io.github.laiwf94.payflow.api.RequestIds;
import io.github.laiwf94.payflow.ops.OpsError;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import tools.jackson.databind.ObjectMapper;

/**
 * Writes operator API responses with the application's own JSON settings. The management context
 * has its own message converters, configured for actuator endpoints, so the operator API serializes
 * by hand and hands Spring MVC bytes.
 */
final class OpsResponses {

  private OpsResponses() {}

  static Map<String, Object> errorBody(OpsError error, String message, String requestId) {
    Map<String, Object> err = new LinkedHashMap<>();
    err.put("code", error.code());
    err.put("message", message);
    err.put("request_id", requestId);
    return Map.of("error", err);
  }

  static ResponseEntity<byte[]> ok(ObjectMapper json, Object body) {
    return ResponseEntity.ok()
        .contentType(MediaType.APPLICATION_JSON)
        .body(json.writeValueAsBytes(body));
  }

  static ResponseEntity<byte[]> error(
      HttpServletRequest req, ObjectMapper json, OpsError error, String message) {
    return ResponseEntity.status(error.status())
        .contentType(MediaType.APPLICATION_JSON)
        .body(json.writeValueAsBytes(errorBody(error, message, RequestIds.of(req))));
  }

  /** Writes an error directly, for the filter that answers before Spring MVC is involved. */
  static void write(
      HttpServletRequest req,
      HttpServletResponse res,
      ObjectMapper json,
      OpsError error,
      String message)
      throws IOException {
    res.setStatus(error.status());
    res.setContentType(MediaType.APPLICATION_JSON_VALUE);
    json.writeValue(res.getOutputStream(), errorBody(error, message, RequestIds.of(req)));
  }
}
