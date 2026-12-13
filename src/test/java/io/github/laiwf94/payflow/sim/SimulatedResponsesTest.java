package io.github.laiwf94.payflow.sim;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;

class SimulatedResponsesTest {

  private final SimulatedResponses responses =
      new SimulatedResponses(new SimulatorSettings(Duration.ZERO));

  @Test
  void theMaintenanceDateIsAnImfFixdateTwoWholeSecondsAhead() {
    // Two-digit day, English names whatever the default locale, GMT, and the fraction dropped.
    assertThat(SimulatedResponses.httpDate(Instant.parse("2026-12-03T09:00:00Z")))
        .isEqualTo("Thu, 03 Dec 2026 09:00:02 GMT");
    assertThat(SimulatedResponses.httpDate(Instant.parse("2026-12-03T09:00:00.999Z")))
        .isEqualTo("Thu, 03 Dec 2026 09:00:02 GMT");
    assertThat(SimulatedResponses.httpDate(Instant.parse("2026-12-31T23:59:59.500Z")))
        .as("across a year")
        .isEqualTo("Fri, 01 Jan 2027 00:00:01 GMT");
  }

  @Test
  void eachRefusalCarriesItsOwnFormOfRetryAfter() {
    ResponseEntity<?> throttled =
        responses.respond(
            new Simulated.Throttled<String>(Duration.ZERO), v -> ResponseEntity.ok(v));
    assertThat(throttled.getStatusCode().value()).isEqualTo(429);
    assertThat(throttled.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");

    Instant before = Instant.now();
    ResponseEntity<?> down =
        responses.respond(
            new Simulated.UnavailableUntil<String>(Duration.ZERO), v -> ResponseEntity.ok(v));
    Instant after = Instant.now();
    assertThat(down.getStatusCode().value()).isEqualTo(503);
    assertThat(down.getHeaders().getFirst(HttpHeaders.RETRY_AFTER))
        .isIn(SimulatedResponses.httpDate(before), SimulatedResponses.httpDate(after));
    assertThat(down.getBody())
        .isEqualTo(
            Map.of("error", Map.of("code", "unavailable", "message", "down for maintenance")));
  }
}
