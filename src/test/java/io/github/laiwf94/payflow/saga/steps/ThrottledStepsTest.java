package io.github.laiwf94.payflow.saga.steps;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.gateway.CallResult;
import io.github.laiwf94.payflow.gateway.InventoryService;
import io.github.laiwf94.payflow.gateway.PaymentGateway;
import io.github.laiwf94.payflow.gateway.PaymentProviders;
import io.github.laiwf94.payflow.gateway.ShippingService;
import io.github.laiwf94.payflow.hold.HoldProperties;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.payment.Payment;
import io.github.laiwf94.payflow.payment.PaymentState;
import io.github.laiwf94.payflow.saga.SagaProperties;
import io.github.laiwf94.payflow.saga.SagaStep;
import io.github.laiwf94.payflow.saga.StepOutcome;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Every step, forward and compensating, against dependencies whose bulkheads are always full: each
 * call it makes, the lookup before acting included, comes back as a deferral with the adapter's
 * delay, never as a retry that would spend an attempt.
 */
class ThrottledStepsTest {

  private static final Instant NOW = Instant.parse("2026-12-08T10:00:00Z");
  private static final Duration DELAY = Duration.ofMillis(70);

  private final List<String> calls = new ArrayList<>();

  /** A dependency of type {@code type} whose every call is turned away by its bulkhead. */
  private <T> T full(Class<T> type, String name) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              if (method.getDeclaringClass() == Object.class) {
                return method.invoke(this, args);
              }
              if (method.getReturnType() != CallResult.class) {
                throw new UnsupportedOperationException(method.getName());
              }
              calls.add(name + "." + method.getName());
              return new CallResult.Throttled<>(name + " has 128 calls in flight", DELAY);
            }));
  }

  private final PaymentProviders providers =
      new PaymentProviders(Map.of(PaymentProviders.PRIMARY, full(PaymentGateway.class, "payment")));
  private final InventoryService inventory = full(InventoryService.class, "inventory");
  private final ShippingService shipping = full(ShippingService.class, "shipping");
  private final SagaProperties props =
      new SagaProperties(
          false,
          Duration.ofSeconds(30),
          Duration.ofMillis(100),
          64,
          256,
          Duration.ofMillis(200),
          Duration.ofSeconds(30),
          8,
          Duration.ofMinutes(2),
          Duration.ofSeconds(2),
          Duration.ofSeconds(5),
          0);
  private final HoldProperties holds =
      new HoldProperties(
          Duration.ofMinutes(15), Duration.ofHours(1), Duration.ofDays(7), Duration.ofDays(1));
  private final UnknownOutcomes unknown = new UnknownOutcomes(new SimpleMeterRegistry());

  private final Order order = Orders.pending("acme", NOW);

  private Payment tender(PaymentState state) {
    String providerId = state == PaymentState.PENDING ? null : "pay_1";
    return new Payment(
        UUID.randomUUID(),
        order.id(),
        1,
        "pm_card_ok",
        Payment.PRIMARY_PROVIDER,
        Payment.DEFAULT_RULE,
        order.amount(),
        state,
        providerId,
        "authorize-" + order.id(),
        "capture-" + order.id(),
        "reauthorize-" + order.id(),
        0,
        0,
        providerId == null ? null : NOW.plus(Duration.ofDays(7)),
        null,
        NOW,
        NOW);
  }

  private void defers(SagaStep step, List<Payment> held, boolean resumed, String call) {
    calls.clear();
    StepOutcome outcome = step.execute(order, held, resumed);
    assertThat(outcome)
        .as("%s, resumed %s", step.handles(), resumed)
        .isInstanceOf(StepOutcome.Defer.class);
    StepOutcome.Defer d = (StepOutcome.Defer) outcome;
    assertThat(d.delay()).isEqualTo(DELAY);
    assertThat(d.reason()).endsWith("has 128 calls in flight");
    assertThat(d.tenders()).isEmpty();
    assertThat(calls).as("stops at the first call turned away").containsExactly(call);
  }

  @Test
  void inventoryAndShippingSteps() {
    defers(new ReserveInventoryStep(inventory), List.of(), false, "inventory.reserve");
    defers(new ReleaseInventoryStep(inventory), List.of(), false, "inventory.release");
    defers(new CreateShipmentStep(shipping), List.of(), false, "shipping.create");
    defers(new CancelShipmentStep(shipping), List.of(), false, "shipping.findByReference");
  }

  @Test
  void paymentSteps() {
    AuthorizePaymentStep authorize =
        new AuthorizePaymentStep(providers, null, props, unknown, holds);
    defers(authorize, List.of(tender(PaymentState.PENDING)), false, "payment.authorize");
    defers(authorize, List.of(tender(PaymentState.PENDING)), true, "payment.findByReference");

    CapturePaymentStep capture =
        new CapturePaymentStep(
            providers,
            null,
            props,
            unknown,
            holds,
            new ReauthorizeStep(providers, null, props, unknown, holds));
    defers(capture, List.of(tender(PaymentState.AUTHORIZED)), false, "payment.capture");
    defers(capture, List.of(tender(PaymentState.AUTHORIZED)), true, "payment.findByReference");

    ReversePaymentStep reverse = new ReversePaymentStep(providers, null, props, unknown);
    defers(reverse, List.of(tender(PaymentState.AUTHORIZED)), false, "payment.findByReference");
  }
}
