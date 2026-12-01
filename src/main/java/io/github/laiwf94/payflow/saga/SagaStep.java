package io.github.laiwf94.payflow.saga;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.payment.Payment;
import java.util.List;

/**
 * The work done while an order is in one state. Implementations call one or more dependencies and
 * must be safe to run again: after a crash or timeout the same step runs a second time for the same
 * order, possibly after the first run already took effect.
 */
public interface SagaStep {

  /** The state this step moves an order out of. */
  OrderState handles();

  /** Runs the step for {@code order}, reading whatever else it needs. */
  StepOutcome execute(Order order, boolean resumed);

  /**
   * Runs the step with the order's {@code tenders} as the worker holds them: read in the claim's
   * transaction and kept current from the worker's own fenced writes, which are the only writes to
   * an order's tenders while it is leased. A step that needs the tenders takes these instead of
   * reading them again, which saves a transaction per step. The default ignores them.
   */
  default StepOutcome execute(Order order, List<Payment> tenders, boolean resumed) {
    return execute(order, resumed);
  }
}
