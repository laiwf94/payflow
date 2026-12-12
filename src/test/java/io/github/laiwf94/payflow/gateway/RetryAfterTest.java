package io.github.laiwf94.payflow.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Both forms of {@code Retry-After}, and the three date formats RFC 9110 asks recipients to read.
 */
class RetryAfterTest {

  private static final Instant NOW = Instant.parse("2026-12-14T09:00:00Z");

  @ParameterizedTest
  @CsvSource({
    "0, 0",
    "1, 1",
    "120, 120",
    "' 30 ', 30",
    "007, 7",
    "999999999, 999999999",
    "1000000000, 999999999",
    "000000000000000000000000000000005, 5",
    "99999999999999999999999999999999, 999999999"
  })
  void seconds(String value, long seconds) {
    assertThat(RetryAfter.parse(value, NOW)).contains(Duration.ofSeconds(seconds));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "Mon, 14 Dec 2026 09:00:45 GMT | PT45S",
        "Sunday, 14-Dec-26 09:02:00 GMT | PT2M",
        "Mon Dec 14 10:00:00 2026 | PT1H",
        "Wed Dec  1 00:00:00 2027 | PT8439H",
        // The day name is not checked: the date is what counts.
        "Fri, 14 Dec 2026 09:00:01 GMT | PT1S",
        // Past dates mean "now".
        "Mon, 14 Dec 2026 08:59:59 GMT | PT0S",
        "Sun, 06 Nov 1994 08:49:37 GMT | PT0S",
        "Sunday, 06-Nov-94 08:49:37 GMT | PT0S",
        "Sun Nov  6 08:49:37 1994 | PT0S"
      })
  void dates(String value, Duration wait) {
    assertThat(RetryAfter.parse(value, NOW)).contains(wait);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        " ",
        "soon",
        "-1",
        "+5",
        "1.5",
        "1e3",
        "5 s",
        "0x10",
        "Mon, 14 Dec 2026 09:00:45 UTC",
        "Mon, 14 Dec 2026 09:00:45",
        "mon, 14 dec 2026 09:00:45 GMT",
        "Monday, 14 Dec 2026 09:00:45 GMT",
        "Mon, 14-Dec-26 09:00:45 GMT",
        "Mon, 31 Feb 2026 09:00:45 GMT",
        "Mon, 14 Dec 2026 24:00:00 GMT",
        "Mon, 14 Dec 2026 23:59:60 GMT",
        "Mon, 14 Foo 2026 09:00:45 GMT",
        "Mon Dec 14 09:00:45 2026 GMT",
        "2026-12-14T09:00:45Z"
      })
  void anythingElseIsNotARetryAfter(String value) {
    assertThat(RetryAfter.parse(value, NOW)).as(value).isEmpty();
  }

  @Test
  void noHeader() {
    assertThat(RetryAfter.parse(null, NOW)).isEmpty();
  }

  @Test
  void twoDigitYearsMoreThanFiftyYearsAheadAreInThePast() {
    assertThat(RetryAfter.fullYear(26, NOW)).isEqualTo(2026);
    assertThat(RetryAfter.fullYear(76, NOW)).isEqualTo(2076);
    assertThat(RetryAfter.fullYear(77, NOW)).isEqualTo(1977);
    assertThat(RetryAfter.fullYear(0, NOW)).isEqualTo(2000);
    assertThat(RetryAfter.fullYear(99, NOW)).isEqualTo(1999);
    Instant late = Instant.parse("2090-01-01T00:00:00Z");
    assertThat(RetryAfter.fullYear(10, late)).as("next century").isEqualTo(2110);
    assertThat(RetryAfter.fullYear(50, late)).isEqualTo(2050);
    assertThat(RetryAfter.date("Thursday, 01-Jan-04 00:00:00 GMT", late))
        .isEqualTo(Optional.of(Instant.parse("2104-01-01T00:00:00Z")));
  }
}
