package io.github.laiwf94.payflow.sim;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;

/** Turns a {@link Simulated} result into what the network would deliver. */
class SimulatedResponses {

  /** IMF-fixdate, the HTTP date form senders must use (RFC 9110, section 5.6.7). */
  private static final DateTimeFormatter IMF_FIXDATE =
      DateTimeFormatter.ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.ROOT)
          .withZone(ZoneOffset.UTC);

  private final SimulatorSettings settings;

  SimulatedResponses(SimulatorSettings settings) {
    this.settings = settings;
  }

  /**
   * The {@code Retry-After} date of an {@link Simulated.UnavailableUntil} answered at {@code now}:
   * {@link Simulated#RETRY_AFTER_DATE_SECONDS} after the start of {@code now}'s second.
   */
  static String httpDate(Instant now) {
    return IMF_FIXDATE.format(
        now.truncatedTo(ChronoUnit.SECONDS).plusSeconds(Simulated.RETRY_AFTER_DATE_SECONDS));
  }

  /** An error body in a provider's own format, for {@code status} with {@code code}. */
  interface ErrorBody {
    Object of(int status, String code, String message);
  }

  /** The first provider's error format: {@code {"error": {"code": ..., "message": ...}}}. */
  static final ErrorBody NESTED =
      (status, code, message) -> Map.of("error", Map.of("code", code, "message", message));

  <T> ResponseEntity<?> respond(Simulated<T> result, Function<T, ResponseEntity<?>> onAnswer) {
    return respond(result, onAnswer, NESTED);
  }

  /** {@link #respond(Simulated, Function)}, with errors written in {@code errors}' format. */
  <T> ResponseEntity<?> respond(
      Simulated<T> result, Function<T, ResponseEntity<?>> onAnswer, ErrorBody errors) {
    sleep(result.latency());
    return switch (result) {
      case Simulated.Answered<T> a -> onAnswer.apply(a.value());
      case Simulated.Unavailable<T> u ->
          ResponseEntity.status(503).body(errors.of(503, "unavailable", "try again later"));
      case Simulated.Throttled<T> t ->
          ResponseEntity.status(429)
              .header(HttpHeaders.RETRY_AFTER, Long.toString(Simulated.RETRY_AFTER_SECONDS))
              .body(errors.of(429, "rate_limited", "too many requests"));
      case Simulated.UnavailableUntil<T> u ->
          ResponseEntity.status(503)
              .header(HttpHeaders.RETRY_AFTER, httpDate(Instant.now()))
              .body(errors.of(503, "unavailable", "down for maintenance"));
      case Simulated.Unanswered<T> u -> {
        // Hold the connection past the caller's read timeout; by the time this returns the
        // caller has given up and can't tell whether the call was applied.
        sleep(settings.answerDelay());
        yield ResponseEntity.status(504).body(errors.of(504, "timeout", "no answer"));
      }
    };
  }

  private static void sleep(Duration d) {
    if (d.isZero()) {
      return;
    }
    try {
      Thread.sleep(d);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
