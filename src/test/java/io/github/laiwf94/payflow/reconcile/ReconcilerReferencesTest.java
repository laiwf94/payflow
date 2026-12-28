package io.github.laiwf94.payflow.reconcile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.gateway.SettlementLine;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** How a settlement line's references are read back as payflow's tenders, refunds and reversals. */
class ReconcilerReferencesTest {

  private static final String ORDER = "0b9a5d2e-6a43-4f1e-9a54-3c1f0f8b2d11";

  @Test
  void aTenderReferenceIsItsOrderAndPosition() {
    assertThat(Reconciler.tender(ORDER))
        .isEqualTo(new Reconciler.TenderRef(UUID.fromString(ORDER), 1));
    assertThat(Reconciler.tender(ORDER + "-2"))
        .isEqualTo(new Reconciler.TenderRef(UUID.fromString(ORDER), 2));
    assertThat(Reconciler.tender(ORDER + "-16"))
        .isEqualTo(new Reconciler.TenderRef(UUID.fromString(ORDER), 16));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "pos-terminal-7",
        ORDER + "-1",
        ORDER + "-17",
        ORDER + "-02",
        ORDER + "-x",
        ORDER + "2",
        "0B9A5D2E-6A43-4F1E-9A54-3C1F0F8B2D11",
        "0b9a5d2e-6a43-4f1e-9a54-3c1f0f8b2d1"
      })
  void anythingElseIsNotOneOfPayflows(String reference) {
    assertThat(Reconciler.tender(reference)).isNull();
  }

  @Test
  void aRefundLineIsAShareOrAReversalByItsReference() {
    assertThat(Reconciler.movement(line(SettlementLine.Kind.CAPTURE, null))).isEqualTo("capture");
    assertThat(Reconciler.movement(line(SettlementLine.Kind.REFUND, ORDER))).isEqualTo("refund");
    assertThat(Reconciler.movement(line(SettlementLine.Kind.REFUND, "reverse-pay_00000001")))
        .isEqualTo("reversal");
    assertThat(Reconciler.movement(line(SettlementLine.Kind.REFUND, "manual-1")))
        .isEqualTo("refund");
    assertThat(Reconciler.movement(line(SettlementLine.Kind.REFUND, null))).isEqualTo("refund");
    assertThat(Reconciler.uuid(ORDER)).isEqualTo(UUID.fromString(ORDER));
    assertThat(Reconciler.uuid("manual-1")).isNull();
    assertThat(Reconciler.uuid(null)).isNull();
  }

  private static SettlementLine line(SettlementLine.Kind kind, String refundReference) {
    return new SettlementLine(
        "st_1",
        kind,
        "pay_1",
        kind == SettlementLine.Kind.REFUND ? "re_1" : null,
        ORDER,
        refundReference,
        100,
        "EUR",
        Instant.parse("2027-01-05T00:00:00Z"));
  }

  @Test
  void aLineSaysWhatItIs() {
    Instant t = Instant.parse("2027-01-05T00:00:00Z");
    assertThatThrownBy(
            () ->
                new SettlementLine(
                    "st_1", SettlementLine.Kind.REFUND, "pay_1", null, ORDER, null, 1, "EUR", t))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                new SettlementLine(
                    "st_1", SettlementLine.Kind.CAPTURE, "pay_1", null, ORDER, null, 0, "EUR", t))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                new SettlementLine(
                    "", SettlementLine.Kind.CAPTURE, "pay_1", null, ORDER, null, 1, "EUR", t))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void propertiesAreChecked() {
    assertThat(props(Duration.ofHours(2), Duration.ofMinutes(15), 7, 500).lookbackDays())
        .isEqualTo(7);
    assertThatThrownBy(() -> props(Duration.ofMinutes(10), Duration.ofMinutes(15), 7, 500))
        .hasMessageContaining("settle-after");
    assertThatThrownBy(() -> props(Duration.ofHours(2), Duration.ofHours(13), 7, 500))
        .hasMessageContaining("margin");
    assertThatThrownBy(() -> props(Duration.ofHours(2), Duration.ofMinutes(15), 91, 500))
        .hasMessageContaining("lookback");
    assertThatThrownBy(() -> props(Duration.ofHours(2), Duration.ofMinutes(15), 7, 1001))
        .hasMessageContaining("page-size");
  }

  private static ReconciliationProperties props(
      Duration settleAfter, Duration margin, int lookback, int pageSize) {
    return new ReconciliationProperties(
        true,
        Duration.ofMinutes(10),
        settleAfter,
        margin,
        lookback,
        pageSize,
        Duration.ofMinutes(5),
        Duration.ofMinutes(1));
  }
}
