package io.github.laiwf94.payflow.gateway;

import java.util.List;

/**
 * One page of a provider's settlement report, in the provider's settlement order. {@code
 * nextCursor} asks for the page after; it is null on the last page.
 */
public record SettlementPage(List<SettlementLine> lines, String nextCursor) {

  public SettlementPage {
    lines = List.copyOf(lines);
  }
}
