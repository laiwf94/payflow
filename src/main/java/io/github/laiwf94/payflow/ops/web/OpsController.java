package io.github.laiwf94.payflow.ops.web;

import io.github.laiwf94.payflow.api.RequestIds;
import io.github.laiwf94.payflow.ops.OperatorActionLog;
import io.github.laiwf94.payflow.ops.OperatorActions;
import io.github.laiwf94.payflow.ops.OperatorActions.Outcome;
import io.github.laiwf94.payflow.ops.OpsError;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.order.StuckOrder;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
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
 * The operator API, on the management port only: find stuck orders, look at one, and retry or
 * resolve it (see {@link OperatorActions}). Every route needs an operator key ({@link
 * OperatorAuthFilter}).
 *
 * <p>Created by {@link OpsContextConfiguration} in the management context and kept out of the
 * application's component scan, so it is never mapped on the public port.
 */
@RestController
final class OpsController {

  static final int DEFAULT_LIMIT = 100;
  static final int MAX_LIMIT = 500;
  static final int MAX_REASON = 500;

  private final OperatorActions actions;
  private final OperatorActionLog audit;
  private final OrderRepository orders;
  private final ObjectMapper json;
  private final Clock clock;
  private final Duration defaultOlderThan;

  /**
   * {@code defaultOlderThan} is {@code payflow.ops.stuck-after}, so the listing a {@code
   * PayflowOrdersStuck} alert points to shows the orders the alert counted, whatever it is set to.
   */
  OpsController(
      OperatorActions actions,
      OperatorActionLog audit,
      OrderRepository orders,
      ObjectMapper json,
      Clock clock,
      Duration defaultOlderThan) {
    this.actions = actions;
    this.audit = audit;
    this.orders = orders;
    this.json = json;
    this.clock = clock;
    this.defaultOlderThan = defaultOlderThan;
  }

  /** The body of a retry or resolve: the version the operator saw, and why they act. */
  record ActionRequest(Long expectedVersion, String reason) {}

  @GetMapping("/ops/orders/stuck")
  ResponseEntity<byte[]> stuck(
      HttpServletRequest req,
      @RequestParam(name = "older_than", required = false) String olderThan,
      @RequestParam(name = "min_attempts", required = false) String minAttempts,
      @RequestParam(name = "state", required = false) List<String> states,
      @RequestParam(name = "limit", required = false) String limit) {
    Duration age;
    int attempts;
    int max;
    Set<OrderState> wanted = EnumSet.noneOf(OrderState.class);
    try {
      age = olderThan == null ? defaultOlderThan : Duration.parse(olderThan);
      attempts = minAttempts == null ? 0 : Integer.parseInt(minAttempts);
      max = limit == null ? DEFAULT_LIMIT : Integer.parseInt(limit);
    } catch (DateTimeParseException | NumberFormatException e) {
      return invalid(
          req,
          "older_than is an ISO-8601 duration such as PT15M; min_attempts and limit are whole numbers");
    }
    if (age.isNegative() || attempts < 0 || max < 1 || max > MAX_LIMIT) {
      return invalid(
          req, "older_than and min_attempts can't be negative, and limit is 1 to " + MAX_LIMIT);
    }
    for (String s : states == null ? List.<String>of() : states) {
      Optional<OrderState> state = liveState(s);
      if (state.isEmpty()) {
        return invalid(req, "state " + s + " is not a state a live order can be in");
      }
      wanted.add(state.get());
    }
    OperatorActions.Stuck found = actions.stuck(age, attempts, wanted, max);
    List<Map<String, Object>> data = new ArrayList<>();
    for (StuckOrder s : found.orders()) {
      data.add(view(s, found.asOf()));
    }
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("as_of", found.asOf().toString());
    body.put("data", data);
    return OpsResponses.ok(json, body);
  }

  @GetMapping("/ops/orders/{id}")
  ResponseEntity<byte[]> get(HttpServletRequest req, @PathVariable("id") String id) {
    Optional<UUID> uuid = uuid(id);
    Optional<StuckOrder> found = uuid.flatMap(orders::findWithLease);
    if (found.isEmpty()) {
      return OpsResponses.error(req, json, OpsError.ORDER_NOT_FOUND, "no order " + id);
    }
    return OpsResponses.ok(json, view(found.get(), clock.instant()));
  }

  /** What operators have done to the order, newest first, from the audit table. */
  @GetMapping("/ops/orders/{id}/actions")
  ResponseEntity<byte[]> actions(HttpServletRequest req, @PathVariable("id") String id) {
    Optional<UUID> uuid = uuid(id);
    if (uuid.isEmpty() || orders.findById(uuid.get()).isEmpty()) {
      return OpsResponses.error(req, json, OpsError.ORDER_NOT_FOUND, "no order " + id);
    }
    List<Map<String, Object>> data = new ArrayList<>();
    for (OperatorActionLog.Entry e : audit.forOrder(uuid.get())) {
      data.add(view(e));
    }
    return OpsResponses.ok(json, Map.of("data", data));
  }

  @PostMapping("/ops/orders/{id}/retry")
  ResponseEntity<byte[]> retry(
      HttpServletRequest req,
      @PathVariable("id") String id,
      @RequestBody(required = false) byte[] body) {
    return act(req, id, body, false);
  }

  @PostMapping("/ops/orders/{id}/resolve")
  ResponseEntity<byte[]> resolve(
      HttpServletRequest req,
      @PathVariable("id") String id,
      @RequestBody(required = false) byte[] body) {
    return act(req, id, body, true);
  }

  private ResponseEntity<byte[]> act(
      HttpServletRequest req, String id, byte[] body, boolean resolving) {
    Optional<UUID> uuid = uuid(id);
    if (uuid.isEmpty()) {
      return OpsResponses.error(req, json, OpsError.ORDER_NOT_FOUND, "no order " + id);
    }
    ActionRequest action;
    try {
      action = body == null || body.length == 0 ? null : json.readValue(body, ActionRequest.class);
    } catch (JacksonException e) {
      return invalid(req, "the body is {\"expected_version\": n, \"reason\": \"...\"}");
    }
    if (action == null || action.expectedVersion() == null || action.expectedVersion() < 0) {
      return invalid(req, "expected_version is required: the order's version as you last read it");
    }
    String reason = action.reason() == null ? "" : action.reason().strip();
    if (reason.isEmpty() || reason.length() > MAX_REASON) {
      return invalid(req, "reason is required, 1 to " + MAX_REASON + " characters");
    }
    OperatorActions.Request who =
        new OperatorActions.Request(
            (String) req.getAttribute(OperatorAuthFilter.OPERATOR_ATTRIBUTE),
            reason,
            RequestIds.of(req));
    Outcome outcome =
        resolving
            ? actions.resolve(uuid.get(), action.expectedVersion(), who)
            : actions.retryNow(uuid.get(), action.expectedVersion(), who);
    return switch (outcome) {
      case Outcome.Done d -> {
        Map<String, Object> v = view(new StuckOrder(d.order(), null), d.order().updatedAt());
        v.put("action", view(d.entry()));
        yield OpsResponses.ok(json, v);
      }
      case Outcome.Refused r -> OpsResponses.error(req, json, r.error(), r.message());
    };
  }

  private ResponseEntity<byte[]> invalid(HttpServletRequest req, String message) {
    return OpsResponses.error(req, json, OpsError.INVALID_REQUEST, message);
  }

  private static Optional<UUID> uuid(String id) {
    try {
      UUID u = UUID.fromString(id);
      // UUID.fromString accepts short groups such as 1-2-3-4-5; only the canonical form is an id.
      return u.toString().equalsIgnoreCase(id) ? Optional.of(u) : Optional.empty();
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  private static Optional<OrderState> liveState(String s) {
    try {
      OrderState state = OrderState.valueOf(s.toUpperCase(Locale.ROOT));
      return state.isTerminal() ? Optional.empty() : Optional.of(state);
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /**
   * What an operator needs to judge an order, including the saga bookkeeping merchants never see.
   */
  static Map<String, Object> view(StuckOrder s, Instant now) {
    Order o = s.order();
    Map<String, Object> v = new LinkedHashMap<>();
    v.put("id", o.id().toString());
    v.put("merchant_id", o.merchantId());
    v.put("merchant_reference", o.merchantReference());
    v.put("state", o.state().name().toLowerCase(Locale.ROOT));
    v.put("version", o.version());
    v.put("attempt", o.attempt());
    v.put("step_started_at", text(o.stepStartedAt()));
    v.put("step_age_seconds", Math.max(0, Duration.between(o.stepStartedAt(), now).toSeconds()));
    v.put("next_attempt_at", text(o.nextAttemptAt()));
    v.put("leased", s.leasedAt(now));
    v.put("lease_until", text(s.leaseUntil()));
    v.put("cancel_requested", o.cancelRequested());
    v.put("capture_mode", o.captureMode().code());
    v.put("failure_code", o.failureCode());
    v.put("failure_message", o.failureMessage());
    v.put("correlation_id", o.correlationId());
    v.put("traceparent", o.traceparent());
    v.put("created_at", text(o.createdAt()));
    v.put("updated_at", text(o.updatedAt()));
    return v;
  }

  /** One recorded operator action. */
  static Map<String, Object> view(OperatorActionLog.Entry e) {
    Map<String, Object> v = new LinkedHashMap<>();
    v.put("id", e.id().toString());
    v.put("order_id", e.orderId().toString());
    v.put("action", e.action());
    v.put("operator", e.operator());
    v.put("reason", e.reason());
    v.put("expected_version", e.expectedVersion());
    v.put("version", e.versionAfter());
    v.put("previous_state", e.stateBefore().name().toLowerCase(Locale.ROOT));
    v.put("state", e.stateAfter().name().toLowerCase(Locale.ROOT));
    v.put("request_id", e.requestId());
    v.put("traceparent", e.traceparent());
    v.put("event_id", e.eventId().toString());
    v.put("created_at", text(e.createdAt()));
    return v;
  }

  private static String text(Instant i) {
    return i == null ? null : i.toString();
  }
}
