package io.github.laiwf94.payflow.ops.web;

import io.github.laiwf94.payflow.ops.OpsError;
import io.github.laiwf94.payflow.security.ApiKeyStore;
import io.github.laiwf94.payflow.security.ApiKeyStore.StoredKey;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.security.MerchantKeys;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Merchant API keys through the operator API: list them, create one (the key is in that response
 * and nowhere else, ever), and revoke one. Each change is recorded on the key's row with the
 * operator's name, and counts on this instance at once and on the others within {@code
 * payflow.api-key-cache.ttl}.
 */
@RestController
final class OpsApiKeyController {

  private static final Logger log = LoggerFactory.getLogger(OpsApiKeyController.class);

  private final ApiKeyStore store;
  private final MerchantKeys keys;
  private final ObjectMapper json;
  private final Clock clock;

  OpsApiKeyController(ApiKeyStore store, MerchantKeys keys, ObjectMapper json, Clock clock) {
    this.store = store;
    this.keys = keys;
    this.json = json;
    this.clock = clock;
  }

  /** The body of a create: whose key, and an optional note to tell it apart. */
  record CreateRequest(String merchantId, String label) {}

  @GetMapping("/ops/api-keys")
  ResponseEntity<byte[]> list(
      HttpServletRequest req,
      @RequestParam(name = "merchant_id", required = false) String merchant,
      @RequestParam(name = "limit", required = false) String limit) {
    int max;
    try {
      max = limit == null ? ApiKeyStore.MAX_LISTED : Integer.parseInt(limit);
    } catch (NumberFormatException e) {
      max = 0;
    }
    if (max < 1 || max > ApiKeyStore.MAX_LISTED) {
      return invalid(req, "limit is 1 to " + ApiKeyStore.MAX_LISTED);
    }
    if (merchant != null && !ApiKeys.validOwner(merchant)) {
      return invalid(req, "merchant_id is 1-64 chars of a-z, 0-9, _ and -");
    }
    List<Map<String, Object>> data = new ArrayList<>();
    for (StoredKey k : store.list(Optional.ofNullable(merchant), max)) {
      data.add(view(k));
    }
    return OpsResponses.ok(json, Map.of("data", data));
  }

  @PostMapping("/ops/api-keys")
  ResponseEntity<byte[]> create(
      HttpServletRequest req, @RequestBody(required = false) byte[] body) {
    CreateRequest create;
    try {
      create = body == null || body.length == 0 ? null : json.readValue(body, CreateRequest.class);
    } catch (JacksonException e) {
      return invalid(req, "the body is {\"merchant_id\": \"...\", \"label\": \"...\"}");
    }
    if (create == null || !ApiKeys.validOwner(create.merchantId())) {
      return invalid(req, "merchant_id is required: 1-64 chars of a-z, 0-9, _ and -");
    }
    String label = create.label() == null ? null : create.label().strip();
    if (label != null && (label.isEmpty() || label.length() > ApiKeyStore.MAX_LABEL)) {
      return invalid(req, "label is 1 to " + ApiKeyStore.MAX_LABEL + " characters when given");
    }
    String operator = operator(req);
    ApiKeyStore.Created created = store.create(create.merchantId(), label, operator, now());
    keys.reload();
    log.info(
        "operator {} created API key {} ({}) for merchant {}",
        operator,
        created.stored().id(),
        created.stored().prefix(),
        created.stored().merchantId());
    Map<String, Object> v = view(created.stored());
    v.put("key", created.key());
    return ResponseEntity.status(HttpStatus.CREATED)
        .contentType(MediaType.APPLICATION_JSON)
        .cacheControl(CacheControl.noStore())
        .body(json.writeValueAsBytes(v));
  }

  @PostMapping("/ops/api-keys/{id}/revoke")
  ResponseEntity<byte[]> revoke(HttpServletRequest req, @PathVariable("id") String id) {
    Optional<UUID> uuid = uuid(id);
    String operator = operator(req);
    Optional<StoredKey> revoked = uuid.flatMap(u -> store.revoke(u, operator, now()));
    if (revoked.isEmpty()) {
      return OpsResponses.error(req, json, OpsError.API_KEY_NOT_FOUND, "no API key " + id);
    }
    keys.reload();
    StoredKey k = revoked.get();
    log.info(
        "operator {} revoked API key {} of merchant {} (revoked by {} at {})",
        operator,
        k.id(),
        k.merchantId(),
        k.revokedBy(),
        k.revokedAt());
    return OpsResponses.ok(json, view(k));
  }

  /** To the microsecond, as the database keeps it, so a key reads the same before and after. */
  private Instant now() {
    return clock.instant().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
  }

  private static String operator(HttpServletRequest req) {
    return (String) req.getAttribute(OperatorAuthFilter.OPERATOR_ATTRIBUTE);
  }

  private ResponseEntity<byte[]> invalid(HttpServletRequest req, String message) {
    return OpsResponses.error(req, json, OpsError.INVALID_REQUEST, message);
  }

  private static Optional<UUID> uuid(String id) {
    try {
      UUID u = UUID.fromString(id);
      return u.toString().equalsIgnoreCase(id) ? Optional.of(u) : Optional.empty();
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /** A key as operators see it: never the key or its hash. */
  static Map<String, Object> view(StoredKey k) {
    Map<String, Object> v = new LinkedHashMap<>();
    v.put("id", k.id().toString());
    v.put("merchant_id", k.merchantId());
    v.put("prefix", k.prefix());
    v.put("label", k.label());
    v.put("status", k.revoked() ? "revoked" : "active");
    v.put("created_by", k.createdBy());
    v.put("created_at", text(k.createdAt()));
    v.put("revoked_by", k.revokedBy());
    v.put("revoked_at", text(k.revokedAt()));
    v.put("last_used_at", text(k.lastUsedAt()));
    return v;
  }

  private static String text(Instant i) {
    return i == null ? null : i.toString();
  }
}
