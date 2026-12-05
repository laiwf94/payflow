package io.github.laiwf94.payflow.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.order.CaptureMode;
import io.github.laiwf94.payflow.order.LineItem;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.OrderTransitions.Tender;
import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.payment.Payment;
import io.github.laiwf94.payflow.payment.PaymentRepository;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.InventorySimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.LedgerEntry;
import io.github.laiwf94.payflow.sim.ShippingSimulator;
import io.github.laiwf94.payflow.sim.SimulatorSettings;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DynamicContainer;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Kills the worker at every crash point an order passes on its way through the saga, one point and
 * one occurrence at a time, and checks that the next worker finishes it exactly as an uncrashed run
 * would. The points include the ones inside the paths that were merged to save commits:
 *
 * <ul>
 *   <li>{@code claiming}: inside the claim's transaction, after the leases are taken and before the
 *       tenders are read. Nothing is leased, so the next worker claims the order at once.
 *   <li>{@code claimed}: after the claim (leases and tenders) committed, before the first step.
 *   <li>{@code writing:<state>}: inside a step's fenced transition, after the order's update with
 *       its lease extension, its tenders, its event and its timers, before the commit. None of them
 *       is left, and the order keeps the lease the dead worker held.
 *   <li>{@code committed:<state>}: after that transition committed, where the worker would have
 *       gone straight on to the next step inside the same claim with the tenders it kept.
 * </ul>
 *
 * <p>The steps' own {@code before:} and {@code after:} points are crashed too. For every crash the
 * order must end in the uncrashed run's state, with the same events in the same order, the same
 * tenders, the same money operations at the provider (each tender authorized, captured or voided at
 * most once), its stock held or released once, and at most one shipment.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MergedPathCrashTest {

  @Autowired OrderRepository repo;
  @Autowired OrderTransitions transitions;
  @Autowired PaymentRepository tenders;
  @Autowired List<SagaStep> steps;
  @Autowired SagaProperties props;
  @Autowired JdbcClient jdbc;
  @Autowired Faults faults;
  @Autowired SimulatorSettings settings;
  @Autowired PaymentProviderSimulator payments;
  @Autowired InventorySimulator inventory;
  @Autowired ShippingSimulator shipping;

  private MutableClock clock;

  /** Stands in for a killed process: an Error, so no step or worker code catches it. */
  static final class SimulatedCrash extends Error {
    private static final long serialVersionUID = 1L;
  }

  /** A crash at the {@code occurrence}-th time the worker passes {@code point}. */
  record Crash(String point, int occurrence) {
    @Override
    public String toString() {
      return point + " #" + occurrence;
    }
  }

  /** Everything about a settled order that a crash must not change. */
  record Outcome(
      String state,
      String failureCode,
      List<String> events,
      List<String> tenders,
      List<String> money,
      long held,
      long stock,
      int shipments,
      List<String> timers) {}

  @TestFactory
  Stream<DynamicNode> oneTender() {
    return everyCrash(List.of(new Tender("pm_card_ok", Money.of(2500, "EUR"))));
  }

  @TestFactory
  Stream<DynamicNode> twoTenders() {
    return everyCrash(
        List.of(
            new Tender("pm_giftcard_ok", Money.of(1000, "EUR")),
            new Tender("pm_card_ok", Money.of(1500, "EUR"))));
  }

  @TestFactory
  Stream<DynamicNode> twoTendersTheSecondDeclined() {
    return everyCrash(
        List.of(
            new Tender("pm_giftcard_ok", Money.of(1000, "EUR")),
            new Tender("pm_card_declined", Money.of(1500, "EUR"))));
  }

  /**
   * {@link #everyCrash(List, boolean)} with a provider that honours idempotency keys and with one
   * that ignores them, where only the steps' own checks of what already happened keep a resumed
   * step from charging twice.
   */
  private Stream<DynamicNode> everyCrash(List<Tender> split) {
    return Stream.of(true, false)
        .map(
            honor ->
                DynamicContainer.dynamicContainer(
                    honor ? "provider honours keys" : "provider ignores keys",
                    everyCrash(split, honor)));
  }

  @AfterEach
  void honourKeysAgain() {
    settings.honorIdempotencyKeys(true);
  }

  /**
   * Runs the order once without crashing to learn every point it passes and how it ends, then one
   * test per point and occurrence that crashes there and checks the order ends the same way.
   */
  private Stream<DynamicTest> everyCrash(List<Tender> split, boolean honorKeys) {
    List<Crash> passed = new ArrayList<>();
    Map<String, Integer> seen = new HashMap<>();
    reset(honorKeys);
    Order clean = create(split);
    worker(point -> passed.add(new Crash(point, seen.merge(point, 1, (a, b) -> a + b)))).runOnce();
    Outcome expected = outcome(clean);
    assertThat(expected.state()).isIn("COMPLETED", "FAILED");

    Set<String> kinds = new LinkedHashSet<>();
    passed.forEach(c -> kinds.add(c.point().replaceFirst(":.*", "")));
    assertThat(kinds)
        .as("the order passes every kind of crash point")
        .containsExactlyInAnyOrder(
            "claiming", "claimed", "before", "after", "writing", "committed");
    assertThat(passed)
        .as("one write per committed step: %s", passed)
        .filteredOn(c -> c.point().startsWith("writing:"))
        .hasSameSizeAs(passed.stream().filter(c -> c.point().startsWith("committed:")).toList());

    return passed.stream()
        .map(
            c ->
                DynamicTest.dynamicTest(
                    c.toString(), () -> crashAndRecover(split, honorKeys, c, expected)));
  }

  private void crashAndRecover(
      List<Tender> split, boolean honorKeys, Crash crash, Outcome expected) {
    reset(honorKeys);
    Order o = create(split);
    Map<String, Integer> seen = new HashMap<>();
    CrashPoints dies =
        point -> {
          if (point.equals(crash.point())
              && seen.merge(point, 1, (a, b) -> a + b) == crash.occurrence()) {
            throw new SimulatedCrash();
          }
        };
    Order beforeCrash = repo.findById(o.id()).orElseThrow();
    List<String> eventsBefore = events(o);

    assertThatThrownBy(() -> worker(dies).runOnce()).isInstanceOf(SimulatedCrash.class);

    Order atCrash = repo.findById(o.id()).orElseThrow();
    SagaWorker next = worker(CrashPoints.NONE);
    if (crash.point().equals("claiming")) {
      // The claim's transaction rolled back: nothing was leased, nothing to wait for.
      assertThat(atCrash).isEqualTo(beforeCrash);
      assertThat(events(o)).isEqualTo(eventsBefore);
    } else {
      if (crash.point().startsWith("writing:")) {
        // The transition rolled back whole: the order is still in the state it was leaving and the
        // last event written is that state's, not the next one's.
        String leaving = crash.point().substring("writing:".length());
        assertThat(atCrash.state().name()).isEqualTo(leaving);
        List<String> written = events(o);
        assertThat(written.getLast())
            .isEqualTo(
                leaving.equals("PENDING")
                    ? OrderTransitions.CREATED
                    : OrderTransitions.eventType(atCrash.state()));
      }
      assertThat(next.runOnce()).as("the dead worker's lease is still held").isZero();
      clock.advance(props.lease().plusSeconds(1));
    }
    settle(next, o);

    assertThat(outcome(o)).isEqualTo(expected);
  }

  /** Runs the worker until the order is terminal, letting retries come due. */
  private void settle(SagaWorker w, Order o) {
    for (int i = 0; i < 50 && !repo.findById(o.id()).orElseThrow().state().isTerminal(); i++) {
      w.runOnce();
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(repo.findById(o.id()).orElseThrow().state().isTerminal()).isTrue();
  }

  private Outcome outcome(Order o) {
    Order end = repo.findById(o.id()).orElseThrow();
    List<Payment> rows = tenders.forOrder(o.id());
    List<String> money = new ArrayList<>();
    for (Payment t : rows) {
      for (LedgerEntry e : payments.ledgerFor(t.providerReference())) {
        if (!e.operation().equals("decline")) {
          money.add(t.position() + " " + e.operation() + " " + e.amount());
        }
      }
    }
    return new Outcome(
        end.state().name(),
        end.failureCode(),
        events(o),
        rows.stream().map(t -> t.position() + " " + t.state() + " " + t.capturedMinor()).toList(),
        money,
        inventory.heldFor("sku-1") + inventory.heldFor("sku-2"),
        inventory.stock("sku-1") + inventory.stock("sku-2"),
        shipping.shipments().size(),
        jdbc.sql("SELECT kind FROM timers ORDER BY kind").query(String.class).list());
  }

  private List<String> events(Order o) {
    return jdbc.sql("SELECT event_type FROM outbox WHERE aggregate_id = :id ORDER BY aggregate_seq")
        .param("id", o.id())
        .query(String.class)
        .list();
  }

  private void reset(boolean honorKeys) {
    settings.honorIdempotencyKeys(honorKeys);
    Db.truncateAll(jdbc);
    faults.reset(new SplittableRandom(1));
    payments.reset();
    inventory.reset();
    shipping.reset();
    clock = new MutableClock(Instant.now());
  }

  private Order create(List<Tender> split) {
    Order o =
        Order.create(
            UUID.randomUUID(),
            "acme",
            null,
            CaptureMode.AUTOMATIC,
            Money.of(2500, "EUR"),
            List.of(new LineItem("sku-1", 2, 1000), new LineItem("sku-2", 1, 500)),
            Orders.ADDRESS,
            split.getFirst().method(),
            "corr-crash",
            clock.instant());
    assertThat(transitions.create(o, split)).isTrue();
    return o;
  }

  private SagaWorker worker(CrashPoints crash) {
    return new SagaWorker(
        repo,
        transitions,
        steps,
        props,
        clock,
        new Backoff(Duration.ofMillis(10), Duration.ofMillis(100), new SplittableRandom(1)),
        crash,
        new SimpleMeterRegistry());
  }
}
