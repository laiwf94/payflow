package io.github.laiwf94.payflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.payment.Payment;
import io.github.laiwf94.payflow.payment.PaymentState;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** The order's payment block, method and tenders come from its tender rows. */
class OrderResponseTest {

  private static final Instant NOW = Instant.parse("2026-11-22T10:00:00Z");

  private static Payment tender(Order o, String providerId, long captured, long refunded) {
    return new Payment(
        UUID.randomUUID(),
        o.id(),
        1,
        "pm_tender",
        Payment.PRIMARY_PROVIDER,
        Payment.DEFAULT_RULE,
        o.amount(),
        providerId == null ? PaymentState.PENDING : PaymentState.CAPTURED,
        providerId,
        "authorize-" + o.id(),
        "capture-" + o.id(),
        "reauthorize-" + o.id(),
        captured,
        refunded,
        providerId == null ? null : NOW.plusSeconds(3600),
        providerId == null ? null : NOW.plusSeconds(60),
        NOW,
        NOW);
  }

  @Test
  void thePaymentBlockIsTheTenders() {
    Order o = Orders.pending("acme", NOW);
    long amount = o.amount().minorUnits();
    OrderResponse r = OrderResponse.of(o, List.of(tender(o, "pay_9", amount, 300)));
    assertThat(r.paymentMethod()).isEqualTo("pm_tender");
    assertThat(r.payment())
        .isEqualTo(
            new OrderResponse.PaymentSummary(
                "pay_9", amount, 300, NOW.plusSeconds(3600), NOW.plusSeconds(60)));
    assertThat(r.refunds().data()).isEmpty();
  }

  @Test
  void aTenderNotYetAuthorizedShowsNoPayment() {
    Order o = Orders.pending("acme", NOW);
    OrderResponse r = OrderResponse.of(o, List.of(tender(o, null, 0, 0)));
    assertThat(r.payment()).isNull();
    assertThat(r.paymentMethod()).isEqualTo("pm_tender");
  }

  @Test
  void anOrderWithoutItsTenderIsAnError() {
    Order o = Orders.pending("acme", NOW);
    Order other = Orders.pending("acme", NOW);
    assertThatThrownBy(() -> OrderResponse.of(o, List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("has no payment row");
    assertThatThrownBy(() -> OrderResponse.of(o, List.of(tender(other, null, 0, 0))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("belongs to order " + other.id());
  }

  @Test
  void aSplitOrderSumsItsTendersAndListsEachOne() {
    Order o = Orders.pending("acme", NOW);
    long amount = o.amount().minorUnits();
    Payment gift =
        Payment.create(UUID.randomUUID(), o.id(), 1, "pm_giftcard_ok", Money.of(500, "EUR"), NOW)
            .authorized("pay_gift", NOW.plusSeconds(7200));
    Payment card =
        Payment.create(
                UUID.randomUUID(),
                o.id(),
                2,
                "pm_card_ok",
                "secondary",
                "eur-cards",
                Money.of(amount - 500, "EUR"),
                NOW)
            .authorized("psp_card", NOW.plusSeconds(3600));
    OrderResponse r = OrderResponse.of(o, List.of(gift, card));
    assertThat(r.paymentMethod()).as("the first tender's").isEqualTo("pm_giftcard_ok");
    assertThat(r.payment())
        .as("the first tender's id, the sums and the earliest hold")
        .isEqualTo(new OrderResponse.PaymentSummary("pay_gift", 0, 0, NOW.plusSeconds(3600), null));
    assertThat(r.tenders())
        .containsExactly(
            new OrderResponse.TenderView(
                1,
                "pm_giftcard_ok",
                500,
                "primary",
                "default",
                "authorized",
                "pay_gift",
                0,
                0,
                NOW.plusSeconds(7200),
                null),
            new OrderResponse.TenderView(
                2,
                "pm_card_ok",
                amount - 500,
                "secondary",
                "eur-cards",
                "authorized",
                "psp_card",
                0,
                0,
                NOW.plusSeconds(3600),
                null));

    Payment giftDone = withMoney(gift, PaymentState.CAPTURED, 500, 0, null);
    Payment cardDone =
        withMoney(card, PaymentState.PARTIALLY_REFUNDED, amount - 500, 200, NOW.plusSeconds(90));
    OrderResponse done = OrderResponse.of(o, List.of(giftDone, cardDone));
    assertThat(done.payment())
        .isEqualTo(
            new OrderResponse.PaymentSummary(
                "pay_gift", amount, 200, NOW.plusSeconds(3600), NOW.plusSeconds(90)));
    assertThat(done.tenders())
        .extracting(OrderResponse.TenderView::state)
        .containsExactly("captured", "partially_refunded");
  }

  @Test
  void aSplitOrderWhoseFirstTenderIsNotAuthorizedShowsNoPaymentButEveryTender() {
    Order o = Orders.pending("acme", NOW);
    Payment gift =
        Payment.create(UUID.randomUUID(), o.id(), 1, "pm_giftcard_ok", Money.of(500, "EUR"), NOW);
    Payment card =
        Payment.create(
            UUID.randomUUID(),
            o.id(),
            2,
            "pm_card_ok",
            Money.of(o.amount().minorUnits() - 500, "EUR"),
            NOW);
    OrderResponse r = OrderResponse.of(o, List.of(gift, card));
    assertThat(r.payment()).isNull();
    assertThat(r.tenders())
        .extracting(OrderResponse.TenderView::state)
        .containsExactly("pending", "pending");
    assertThat(r.tenders())
        .extracting(OrderResponse.TenderView::paymentId)
        .containsExactly(null, null);
  }

  @Test
  void aTenderOfAnotherOrderAnywhereInTheListIsAnError() {
    Order o = Orders.pending("acme", NOW);
    Order other = Orders.pending("acme", NOW);
    assertThatThrownBy(
            () -> OrderResponse.of(o, List.of(tender(o, null, 0, 0), tender(other, null, 0, 0))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("belongs to order " + other.id());
  }

  private static Payment withMoney(
      Payment p, PaymentState state, long captured, long refunded, Instant reauthorizedAt) {
    return new Payment(
        p.id(),
        p.orderId(),
        p.position(),
        p.method(),
        p.provider(),
        p.routingRule(),
        p.amount(),
        state,
        p.providerPaymentId(),
        p.authorizeKey(),
        p.captureKey(),
        p.reauthorizeKey(),
        captured,
        refunded,
        p.authorizationExpiresAt(),
        reauthorizedAt,
        p.createdAt(),
        p.updatedAt());
  }
}
