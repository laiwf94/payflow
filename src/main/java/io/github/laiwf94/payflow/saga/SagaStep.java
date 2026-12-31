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

  /**
   * The version of the steps' meaning that this build implements, stored on each order this build's
   * worker writes ({@code orders.step_version}). A worker claims only orders at or below its own
   * version, so during a rolling upgrade an older release never resumes an order that a newer one
   * has already driven under different rules.
   *
   * <p>Raise it, and only then, when a change makes an older release unsafe on an order the new one
   * has touched: a state that now means something else, a field a step now relies on that the older
   * release would not keep, or a step that resumes differently. Additive changes an older release
   * can live with keep the version. Orders a newer release has stamped stay put while only older
   * releases run, so rolling back past a raise leaves them for the operator API to show as stuck
   * until the newer release is back. See "Mixed versions" in docs/DESIGN.md.
   */
  int VERSION = 1;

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
