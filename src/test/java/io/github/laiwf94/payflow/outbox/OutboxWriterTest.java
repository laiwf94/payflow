package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.OffsetDateTime;
import org.junit.jupiter.api.Test;

class OutboxWriterTest {

  @Test
  void aWholeMinuteKeepsItsSeconds() {
    assertThat(OutboxWriter.timestamp(Instant.parse("2026-11-15T07:00:00Z")))
        .isEqualTo("2026-11-15T07:00:00Z");
  }

  @Test
  void fractionsKeepTheirDigitsInGroupsOfThree() {
    assertThat(OutboxWriter.timestamp(Instant.parse("2026-11-15T07:00:00.123456Z")))
        .isEqualTo("2026-11-15T07:00:00.123456Z");
    assertThat(OutboxWriter.timestamp(Instant.parse("2026-11-15T07:00:00.100Z")))
        .isEqualTo("2026-11-15T07:00:00.100Z");
  }

  @Test
  void readsBackAsTheSameInstant() {
    Instant i = Instant.parse("2030-01-01T00:00:00.000001Z");
    assertThat(OffsetDateTime.parse(OutboxWriter.timestamp(i)).toInstant()).isEqualTo(i);
  }
}
