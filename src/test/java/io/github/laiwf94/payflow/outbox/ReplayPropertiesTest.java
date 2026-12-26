package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class ReplayPropertiesTest {

  private static ReplayProperties props(
      Duration poll, Duration lease, int defaultRate, int maxRate, Duration settle) {
    return new ReplayProperties(true, poll, lease, defaultRate, maxRate, settle);
  }

  @Test
  void settingsOutOfRangeAreRefusedAtStart() {
    Duration s = Duration.ofSeconds(1);
    assertThat(props(s, s, 500, 5000, Duration.ZERO).maxRate()).isEqualTo(5000);
    assertThatThrownBy(() -> props(Duration.ZERO, s, 500, 5000, s))
        .hasMessageContaining("poll interval");
    assertThatThrownBy(() -> props(s, Duration.ofMillis(999), 500, 5000, s))
        .hasMessageContaining("lease");
    assertThatThrownBy(() -> props(s, s, 500, 0, s)).hasMessageContaining("max rate");
    assertThatThrownBy(() -> props(s, s, 500, 100_001, s)).hasMessageContaining("max rate");
    assertThatThrownBy(() -> props(s, s, 0, 5000, s)).hasMessageContaining("default rate");
    assertThatThrownBy(() -> props(s, s, 5001, 5000, s)).hasMessageContaining("default rate");
    assertThatThrownBy(() -> props(s, s, 500, 5000, Duration.ofSeconds(-1)))
        .hasMessageContaining("settle");
  }

  @Test
  void aBatchIsATenthOfASecondsWorthWithinBounds() {
    assertThat(ReplayProperties.batchSize(1)).isEqualTo(1);
    assertThat(ReplayProperties.batchSize(10)).isEqualTo(1);
    assertThat(ReplayProperties.batchSize(11)).isEqualTo(2);
    assertThat(ReplayProperties.batchSize(500)).isEqualTo(50);
    assertThat(ReplayProperties.batchSize(5000)).isEqualTo(500);
    assertThat(ReplayProperties.batchSize(100_000)).isEqualTo(ReplayProperties.MAX_BATCH);
  }
}
