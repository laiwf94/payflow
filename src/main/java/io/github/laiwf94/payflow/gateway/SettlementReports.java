package io.github.laiwf94.payflow.gateway;

import java.time.Instant;

/**
 * A provider's settlement report: every capture and refund it booked in a time range, read page by
 * page. Reconciliation compares it with payflow's own record of the same money.
 */
public interface SettlementReports {

  /**
   * The lines booked at or after {@code from} and before {@code to}, at most {@code limit} of them.
   * {@code cursor} is the {@link SettlementPage#nextCursor()} of the page before, or null for the
   * first page.
   */
  CallResult<SettlementPage> settlements(Instant from, Instant to, String cursor, int limit);
}
