package io.github.laiwf94.payflow.ops.web;

import io.github.laiwf94.payflow.api.RequestIds;
import io.github.laiwf94.payflow.ops.OpsError;
import io.github.laiwf94.payflow.outbox.EventReplayStore.Replay;
import io.github.laiwf94.payflow.outbox.EventReplays;
import io.github.laiwf94.payflow.outbox.EventReplays.Outcome;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiFunction;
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
 * Event replays through the operator API: start one that sends the order events of a time range
 * again into a topic of its own at a limited rate, follow its cursor, and pause, resume or cancel
 * it. See {@link EventReplays} for the rules and {@code EventReplayer} for the sending.
 */
@RestController
final class OpsReplayController {

  static final int DEFAULT_LIMIT = 50;
  static final int MAX_LIMIT = 200;

  private final EventReplays replays;
  private final ObjectMapper json;
  private final Clock clock;

  OpsReplayController(EventReplays replays, ObjectMapper json, Clock clock) {
    this.replays = replays;
    this.json = json;
    this.clock = clock;
  }

  /**
   * The body of a create. {@code from} and {@code to} are RFC 3339 times; {@code after} is a cursor
   * read from an earlier replay, to start where it stopped.
   */
  record CreateRequest(
      String topic, String from, String to, Integer rate, String after, String reason) {}

  @PostMapping("/ops/event-replays")
  ResponseEntity<byte[]> create(
      HttpServletRequest req, @RequestBody(required = false) byte[] body) {
    CreateRequest create;
    try {
      create = body == null || body.length == 0 ? null : json.readValue(body, CreateRequest.class);
    } catch (JacksonException e) {
      return invalid(
          req,
          "the body is {\"topic\", \"from\", \"to\", \"reason\"} with optional \"rate\" and"
              + " \"after\"");
    }
    if (create == null || create.topic() == null || create.from() == null || create.to() == null) {
      return invalid(req, "topic, from and to are required");
    }
    Optional<Instant> from = instant(create.from());
    Optional<Instant> to = instant(create.to());
    if (from.isEmpty() || to.isEmpty()) {
      return invalid(req, "from and to are RFC 3339 times such as 2027-01-04T00:00:00Z");
    }
    Long after;
    try {
      after = create.after() == null ? null : Long.parseLong(create.after());
    } catch (NumberFormatException e) {
      return invalid(req, "after is a cursor read from an earlier replay");
    }
    Outcome outcome =
        replays.create(
            new EventReplays.Request(
                create.topic(),
                from.get(),
                to.get(),
                create.rate(),
                after,
                operator(req),
                create.reason(),
                RequestIds.of(req)));
    return switch (outcome) {
      case Outcome.Done d ->
          ResponseEntity.status(HttpStatus.CREATED)
              .contentType(MediaType.APPLICATION_JSON)
              .body(json.writeValueAsBytes(view(d.replay(), clock.instant())));
      case Outcome.Refused r -> refused(req, r);
    };
  }

  @GetMapping("/ops/event-replays")
  ResponseEntity<byte[]> list(
      HttpServletRequest req, @RequestParam(name = "limit", required = false) String limit) {
    int max;
    try {
      max = limit == null ? DEFAULT_LIMIT : Integer.parseInt(limit);
    } catch (NumberFormatException e) {
      max = 0;
    }
    if (max < 1 || max > MAX_LIMIT) {
      return invalid(req, "limit is 1 to " + MAX_LIMIT);
    }
    Instant now = clock.instant();
    List<Map<String, Object>> data = new ArrayList<>();
    for (Replay r : replays.list(max)) {
      data.add(view(r, now));
    }
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("window_start", replays.windowStart().toString());
    body.put("data", data);
    return OpsResponses.ok(json, body);
  }

  @GetMapping("/ops/event-replays/{id}")
  ResponseEntity<byte[]> get(HttpServletRequest req, @PathVariable("id") String id) {
    Optional<Replay> found = uuid(id).flatMap(replays::find);
    if (found.isEmpty()) {
      return notFound(req, id);
    }
    return OpsResponses.ok(json, view(found.get(), clock.instant()));
  }

  @PostMapping("/ops/event-replays/{id}/pause")
  ResponseEntity<byte[]> pause(HttpServletRequest req, @PathVariable("id") String id) {
    return move(req, id, replays::pause);
  }

  @PostMapping("/ops/event-replays/{id}/resume")
  ResponseEntity<byte[]> resume(HttpServletRequest req, @PathVariable("id") String id) {
    return move(req, id, replays::resume);
  }

  @PostMapping("/ops/event-replays/{id}/cancel")
  ResponseEntity<byte[]> cancel(HttpServletRequest req, @PathVariable("id") String id) {
    return move(req, id, replays::cancel);
  }

  private ResponseEntity<byte[]> move(
      HttpServletRequest req, String id, BiFunction<UUID, String, Outcome> action) {
    Optional<UUID> uuid = uuid(id);
    if (uuid.isEmpty()) {
      return notFound(req, id);
    }
    return switch (action.apply(uuid.get(), operator(req))) {
      case Outcome.Done d -> OpsResponses.ok(json, view(d.replay(), clock.instant()));
      case Outcome.Refused r -> refused(req, r);
    };
  }

  private ResponseEntity<byte[]> refused(HttpServletRequest req, Outcome.Refused r) {
    OpsError error =
        switch (r.problem()) {
          case INVALID -> OpsError.INVALID_REQUEST;
          case OUTSIDE_WINDOW -> OpsError.OUTSIDE_REPLAY_WINDOW;
          case NOT_FOUND -> OpsError.EVENT_REPLAY_NOT_FOUND;
          case WRONG_STATE -> OpsError.EVENT_REPLAY_STATE;
        };
    return OpsResponses.error(req, json, error, r.message());
  }

  private ResponseEntity<byte[]> notFound(HttpServletRequest req, String id) {
    return OpsResponses.error(req, json, OpsError.EVENT_REPLAY_NOT_FOUND, "no event replay " + id);
  }

  private ResponseEntity<byte[]> invalid(HttpServletRequest req, String message) {
    return OpsResponses.error(req, json, OpsError.INVALID_REQUEST, message);
  }

  private static String operator(HttpServletRequest req) {
    return (String) req.getAttribute(OperatorAuthFilter.OPERATOR_ATTRIBUTE);
  }

  private static Optional<Instant> instant(String s) {
    try {
      return Optional.of(OffsetDateTime.parse(s).toInstant());
    } catch (DateTimeParseException e) {
      return Optional.empty();
    }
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
   * A replay as operators see it. {@code cursor} is a string, like every cursor the APIs hand out:
   * give it as {@code after} to a new replay to go on from there.
   */
  static Map<String, Object> view(Replay r, Instant now) {
    Map<String, Object> v = new LinkedHashMap<>();
    v.put("id", r.id().toString());
    v.put("topic", r.topic());
    v.put("from", r.from().toString());
    v.put("to", r.to().toString());
    v.put("rate", r.rate());
    v.put("state", r.state().code());
    v.put("cursor", Long.toString(r.cursor()));
    v.put("replayed", r.replayed());
    v.put("leased", r.leasedAt(now));
    v.put("requested_by", r.requestedBy());
    v.put("reason", r.reason());
    v.put("request_id", r.requestId());
    v.put("updated_by", r.updatedBy());
    v.put("created_at", r.createdAt().toString());
    v.put("updated_at", r.updatedAt().toString());
    v.put("finished_at", r.finishedAt() == null ? null : r.finishedAt().toString());
    return v;
  }
}
