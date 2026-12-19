package io.github.laiwf94.payflow.order;

import java.time.Instant;

/**
 * A live order as an operator sees it: the order and when the lease on it runs out, or null when no
 * worker holds it. A lease that ran out in the past belonged to a worker that died or stalled.
 */
public record StuckOrder(Order order, Instant leaseUntil) {

  /** True when a worker holds a lease on the order that has not run out at {@code now}. */
  public boolean leasedAt(Instant now) {
    return leaseUntil != null && leaseUntil.isAfter(now);
  }
}
