package io.github.laiwf94.payflow.ops.web;

import io.github.laiwf94.payflow.api.RequestIds;
import io.github.laiwf94.payflow.ops.OpsError;
import io.github.laiwf94.payflow.reconcile.Findings;
import io.github.laiwf94.payflow.reconcile.Findings.Finding;
import io.github.laiwf94.payflow.reconcile.Findings.Outcome;
import io.github.laiwf94.payflow.reconcile.Findings.Resolution;
import io.github.laiwf94.payflow.reconcile.Findings.Status;
import io.github.laiwf94.payflow.reconcile.OpenFindingGauges;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 * Reconciliation findings through the operator API: list them, oldest first, look at one with its
 * trail, and resolve or reopen it. Each resolve and reopen is recorded with the operator, the
 * reason and the request id in the same transaction (see {@link Findings}).
 */
@RestController
final class OpsFindingController {

  private static final Logger log = LoggerFactory.getLogger(OpsFindingController.class);

  static final int DEFAULT_LIMIT = 100;
  static final int MAX_REASON = 500;
  static final Set<String> KINDS = Set.of("missing", "extra", "mismatched");
  private static final Pattern PROVIDER = Pattern.compile("[a-z0-9_-]{1,64}");

  private final Findings findings;
  private final OpenFindingGauges gauges;
  private final ObjectMapper json;
  private final Clock clock;

  OpsFindingController(
      Findings findings, OpenFindingGauges gauges, ObjectMapper json, Clock clock) {
    this.findings = findings;
    this.gauges = gauges;
    this.json = json;
    this.clock = clock;
  }

  /** The body of a resolve ({@code resolution} and {@code reason}) or a reopen ({@code reason}). */
  record ActionRequest(String resolution, String reason) {}

  @GetMapping("/ops/reconciliation/findings")
  ResponseEntity<byte[]> list(
      HttpServletRequest req,
      @RequestParam(name = "status", required = false) String status,
      @RequestParam(name = "provider", required = false) String provider,
      @RequestParam(name = "kind", required = false) String kind,
      @RequestParam(name = "cursor", required = false) String cursor,
      @RequestParam(name = "limit", required = false) String limit) {
    Optional<Status> wanted = status == null ? Optional.of(Status.OPEN) : Status.of(status);
    if (wanted.isEmpty()) {
      return invalid(req, "status is open, resolved or all");
    }
    if (provider != null && !PROVIDER.matcher(provider).matches()) {
      return invalid(req, "provider is a provider's name, such as primary");
    }
    if (kind != null && !KINDS.contains(kind)) {
      return invalid(req, "kind is missing, extra or mismatched");
    }
    int max;
    try {
      max = limit == null ? DEFAULT_LIMIT : Integer.parseInt(limit);
    } catch (NumberFormatException e) {
      max = 0;
    }
    if (max < 1 || max > Findings.MAX_LISTED) {
      return invalid(req, "limit is 1 to " + Findings.MAX_LISTED);
    }
    Optional<UUID> after = cursor == null ? Optional.empty() : uuid(cursor);
    if (cursor != null && after.isEmpty()) {
      return invalid(req, "cursor is the next_cursor of an earlier page");
    }
    Optional<Findings.Page> page =
        findings.list(
            new Findings.Filter(
                wanted.get(), Optional.ofNullable(provider), Optional.ofNullable(kind), after),
            max);
    if (page.isEmpty()) {
      return invalid(req, "cursor is the next_cursor of an earlier page");
    }
    Instant now = clock.instant();
    List<Map<String, Object>> data = new ArrayList<>();
    for (Finding f : page.get().findings()) {
      data.add(view(f, now));
    }
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("data", data);
    body.put("has_more", page.get().hasMore());
    if (page.get().hasMore()) {
      body.put("next_cursor", page.get().findings().getLast().id().toString());
    }
    return OpsResponses.ok(json, body);
  }

  @GetMapping("/ops/reconciliation/findings/{id}")
  ResponseEntity<byte[]> get(HttpServletRequest req, @PathVariable("id") String id) {
    Optional<Finding> found = uuid(id).flatMap(findings::find);
    if (found.isEmpty()) {
      return notFound(req, id);
    }
    Map<String, Object> v = view(found.get(), clock.instant());
    List<Map<String, Object>> trail = new ArrayList<>();
    for (Findings.Action a : findings.actions(found.get().id())) {
      trail.add(view(a));
    }
    v.put("actions", trail);
    return OpsResponses.ok(json, v);
  }

  @PostMapping("/ops/reconciliation/findings/{id}/resolve")
  ResponseEntity<byte[]> resolve(
      HttpServletRequest req,
      @PathVariable("id") String id,
      @RequestBody(required = false) byte[] body) {
    return act(req, id, body, true);
  }

  @PostMapping("/ops/reconciliation/findings/{id}/reopen")
  ResponseEntity<byte[]> reopen(
      HttpServletRequest req,
      @PathVariable("id") String id,
      @RequestBody(required = false) byte[] body) {
    return act(req, id, body, false);
  }

  private ResponseEntity<byte[]> act(
      HttpServletRequest req, String id, byte[] body, boolean resolving) {
    Optional<UUID> uuid = uuid(id);
    if (uuid.isEmpty()) {
      return notFound(req, id);
    }
    String shape =
        resolving
            ? "the body is {\"resolution\": \"corrected|written_off|not_an_error\", \"reason\":"
                + " \"...\"}"
            : "the body is {\"reason\": \"...\"}";
    ActionRequest action;
    try {
      action = body == null || body.length == 0 ? null : json.readValue(body, ActionRequest.class);
    } catch (JacksonException e) {
      return invalid(req, shape);
    }
    if (action == null) {
      return invalid(req, shape);
    }
    Resolution resolution = null;
    if (resolving) {
      Optional<Resolution> r = Resolution.of(action.resolution());
      if (r.isEmpty()) {
        return invalid(req, "resolution is corrected, written_off or not_an_error");
      }
      resolution = r.get();
    } else if (action.resolution() != null) {
      return invalid(req, "a reopen takes only a reason");
    }
    String reason = action.reason() == null ? "" : action.reason().strip();
    if (reason.isEmpty() || reason.length() > MAX_REASON) {
      return invalid(req, "reason is required, 1 to " + MAX_REASON + " characters");
    }
    String operator = (String) req.getAttribute(OperatorAuthFilter.OPERATOR_ATTRIBUTE);
    Findings.Request who = new Findings.Request(operator, reason, RequestIds.of(req));
    Outcome outcome =
        resolving
            ? findings.resolve(uuid.get(), resolution, who)
            : findings.reopen(uuid.get(), who);
    return switch (outcome) {
      case Outcome.Done d -> {
        gauges.sample();
        log.info(
            "operator {} {} reconciliation finding {} ({} {} of {}){}",
            operator,
            resolving ? "resolved" : "reopened",
            d.finding().id(),
            d.finding().kind(),
            d.finding().movement(),
            d.finding().provider(),
            resolving ? " as " + d.action().resolution().code() : "");
        Map<String, Object> v = view(d.finding(), clock.instant());
        v.put("action", view(d.action()));
        yield OpsResponses.ok(json, v);
      }
      case Outcome.NotFound n -> notFound(req, id);
      case Outcome.WrongState w ->
          OpsResponses.error(
              req,
              json,
              OpsError.FINDING_STATE,
              resolving
                  ? "finding " + id + " is already resolved; reopen it first to decide again"
                  : "finding " + id + " is open");
    };
  }

  private ResponseEntity<byte[]> notFound(HttpServletRequest req, String id) {
    return OpsResponses.error(
        req, json, OpsError.FINDING_NOT_FOUND, "no reconciliation finding " + id);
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

  /**
   * A finding as operators see it: what was compared, both sides' amounts, how long it has been
   * open, and its resolution once it has one.
   */
  static Map<String, Object> view(Finding f, Instant now) {
    Map<String, Object> v = new LinkedHashMap<>();
    v.put("id", f.id().toString());
    v.put("provider", f.provider());
    v.put("settlement_date", f.settlementDate().toString());
    v.put("kind", f.kind());
    v.put("movement", f.movement());
    v.put("provider_id", f.providerId());
    v.put("payment_reference", f.paymentReference());
    v.put("order_id", text(f.orderId()));
    v.put("payment_id", text(f.paymentId()));
    v.put("refund_id", text(f.refundId()));
    v.put("expected_minor", f.expectedMinor());
    v.put("settled_minor", f.settledMinor());
    v.put("currency", f.currency());
    v.put("settled_currency", f.settledCurrency());
    v.put("detected_at", f.detectedAt().toString());
    v.put("status", f.resolved() ? "resolved" : "open");
    Instant until = f.resolved() ? f.resolvedAt() : now;
    v.put("open_seconds", Math.max(0, Duration.between(f.detectedAt(), until).toSeconds()));
    v.put("resolution", f.resolution() == null ? null : f.resolution().code());
    v.put("resolution_reason", f.resolutionReason());
    v.put("resolved_by", f.resolvedBy());
    v.put("resolved_at", f.resolvedAt() == null ? null : f.resolvedAt().toString());
    return v;
  }

  /** One resolve or reopen from the trail. */
  static Map<String, Object> view(Findings.Action a) {
    Map<String, Object> v = new LinkedHashMap<>();
    v.put("id", a.id().toString());
    v.put("action", a.action());
    v.put("resolution", a.resolution() == null ? null : a.resolution().code());
    v.put("operator", a.operator());
    v.put("reason", a.reason());
    v.put("request_id", a.requestId());
    v.put("created_at", a.createdAt().toString());
    return v;
  }

  private static String text(UUID id) {
    return id == null ? null : id.toString();
  }
}
