package io.github.laiwf94.payflow.refund;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.order.LineItem;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** How a line refund is priced from the order's own lines and the units other refunds hold. */
class RefundShareTest {

  /** Mugs 0 and 1 at 1000, then mugs 2 to 4 at 800. */
  private static final List<LineItem> ITEMS =
      List.of(
          new LineItem("mug", 2, 1000), new LineItem("tee", 1, 2500), new LineItem("mug", 3, 800));

  private static Set<Integer> first(int n) {
    return IntStream.range(0, n).boxed().collect(Collectors.toSet());
  }

  private static long price(String sku, int quantity, Set<Integer> held) {
    return RefundService.share(ITEMS, new RefundLine(sku, quantity), held).amountMinor();
  }

  @Test
  void unitsComeBackFromTheFirstLineFirst() {
    assertThat(price("mug", 1, Set.of())).isEqualTo(1000);
    assertThat(price("mug", 2, Set.of())).isEqualTo(2000);
    assertThat(price("mug", 3, Set.of())).isEqualTo(2800);
    assertThat(price("mug", 5, Set.of())).isEqualTo(4400);
    assertThat(price("tee", 1, Set.of())).isEqualTo(2500);
    assertThat(RefundService.share(ITEMS, new RefundLine("mug", 3), Set.of()).units())
        .containsExactly(0, 1, 2);
  }

  @Test
  void unitsOtherRefundsHoldAreSkipped() {
    assertThat(price("mug", 1, first(1))).isEqualTo(1000);
    assertThat(price("mug", 1, first(2))).isEqualTo(800);
    assertThat(price("mug", 2, first(1))).isEqualTo(1800);
    assertThat(price("mug", 3, first(2))).isEqualTo(2400);
  }

  @Test
  void anySplitOfASkuAddsUpToTheSameTotal() {
    for (int first = 1; first < 5; first++) {
      long a = price("mug", first, Set.of());
      long b = price("mug", 5 - first, first(first));
      assertThat(a + b).as("split %d + %d", first, 5 - first).isEqualTo(4400);
    }
  }

  /**
   * #85: a refund of mug 0 failed while a later one still holds mug 1. The next refund takes mug 0
   * again, at its own price, not mug 2.
   */
  @Test
  void aUnitAFailedRefundFreedIsTakenFirstAtItsOwnPrice() {
    var t = RefundService.share(ITEMS, new RefundLine("mug", 1), Set.of(1));
    assertThat(t.units()).containsExactly(0);
    assertThat(t.amountMinor()).isEqualTo(1000);
    var two = RefundService.share(ITEMS, new RefundLine("mug", 2), Set.of(1, 3));
    assertThat(two.units()).containsExactly(0, 2);
    assertThat(two.amountMinor()).isEqualTo(1800);
    // Whatever the holes, the units held and taken together cost what all of them cost.
    assertThat(price("mug", 3, Set.of(0, 3)) + 1000 + 800).isEqualTo(4400);
  }

  @Test
  void moreThanIsLeftIsRefusedWithWhatIsLeft() {
    assertThatThrownBy(() -> price("mug", 6, Set.of()))
        .isInstanceOfSatisfying(
            RefundService.ExceedsPurchased.class,
            e -> {
              assertThat(e.sku()).isEqualTo("mug");
              assertThat(e.remaining()).isEqualTo(5);
            });
    assertThatThrownBy(() -> price("mug", 2, first(4)))
        .isInstanceOfSatisfying(
            RefundService.ExceedsPurchased.class, e -> assertThat(e.remaining()).isEqualTo(1));
    assertThatThrownBy(() -> price("mug", 3, Set.of(0, 2, 4)))
        .isInstanceOfSatisfying(
            RefundService.ExceedsPurchased.class, e -> assertThat(e.remaining()).isEqualTo(2));
    assertThatThrownBy(() -> price("tee", 1, first(1)))
        .isInstanceOfSatisfying(
            RefundService.ExceedsPurchased.class,
            e -> {
              assertThat(e.remaining()).isZero();
              assertThat(e.getMessage())
                  .isEqualTo("refund of 1 of tee exceeds the 0 left to refund");
            });
  }
}
