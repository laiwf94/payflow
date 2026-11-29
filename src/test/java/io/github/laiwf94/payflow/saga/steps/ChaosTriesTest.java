package io.github.laiwf94.payflow.saga.steps;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class ChaosTriesTest {

  @Test
  void unsetOrBlankKeepsTheAnnotationsTries() {
    assertThat(ChaosTries.tries(null)).isNull();
    assertThat(ChaosTries.tries("")).isNull();
    assertThat(ChaosTries.tries("  ")).isNull();
  }

  @Test
  void aWholeNumberInRangeIsTheTries() {
    assertThat(ChaosTries.tries("10000")).isEqualTo(10_000);
    assertThat(ChaosTries.tries(" 1 ")).isOne();
    assertThat(ChaosTries.tries("1000000")).isEqualTo(ChaosTries.MAX);
  }

  @Test
  void anythingElseIsRefused() {
    for (String bad : new String[] {"0", "-5", "1000001", "10k", "1e4", "2.5"}) {
      assertThatThrownBy(() -> ChaosTries.tries(bad))
          .as(bad)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(ChaosTries.PROPERTY);
    }
  }
}
