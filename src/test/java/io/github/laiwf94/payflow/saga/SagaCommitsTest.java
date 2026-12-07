package io.github.laiwf94.payflow.saga;

import static io.github.laiwf94.payflow.order.OrderState.COMPLETED;
import static io.github.laiwf94.payflow.order.OrderState.FAILED;
import static org.assertj.core.api.Assertions.assertThat;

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
import io.github.laiwf94.payflow.payment.PaymentState;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.InventorySimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.ShippingSimulator;
import io.github.laiwf94.payflow.support.CommitCounter;
import io.github.laiwf94.payflow.support.CommitCounter.Transaction;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * How many transactions the saga commits per order, counted the way {@code
 * pg_stat_database.xact_commit} counts them: the claim, then exactly one per step, with the next
 * step run inside the same claim and nothing read in a transaction of its own along the way.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SagaCommitsTest {

  @TestConfiguration
  static class Counting {
    @Bean
    static CommitCounter commitCounter() {
      return new CommitCounter();
    }
  }

  @Autowired CommitCounter counter;
  @Autowired OrderRepository repo;
  @Autowired OrderTransitions transitions;
  @Autowired PaymentRepository tenders;
  @Autowired List<SagaStep> steps;
  @Autowired SagaProperties props;
  @Autowired JdbcClient jdbc;
  @Autowired Faults faults;
  @Autowired PaymentProviderSimulator payments;
  @Autowired InventorySimulator inventory;
  @Autowired ShippingSimulator shipping;

  private final MutableClock clock = new MutableClock(Instant.now());
  private SagaWorker worker;

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    faults.reset(new SplittableRandom(1));
    payments.reset();
    inventory.reset();
    shipping.reset();
    worker =
        new SagaWorker(
            repo,
            transitions,
            steps,
            props,
            clock,
            new Backoff(Duration.ofMillis(10), Duration.ofMillis(100), new SplittableRandom(1)),
            CrashPoints.NONE,
            new SimpleMeterRegistry());
  }

  private Order order(Tender... split) {
    Order o =
        Order.create(
            UUID.randomUUID(),
            "acme",
            null,
            CaptureMode.AUTOMATIC,
            Money.of(2500, "EUR"),
            List.of(new LineItem("sku-1", 2, 1000), new LineItem("sku-2", 1, 500)),
            Orders.ADDRESS,
            split[0].method(),
            "corr-commits",
            clock.instant());
    assertThat(transitions.create(o, Arrays.asList(split))).isTrue();
    return o;
  }

  private static Tender tender(String method, long amount) {
    return new Tender(method, Money.of(amount, "EUR"));
  }

  /** Runs one poll and returns what it committed. */
  private List<Transaction> poll() {
    return counter.during(() -> assertThat(worker.runOnce()).isEqualTo(1));
  }

  /**
   * What kind each transaction was: the claim, a step's fenced write to the order, or (spelled out,
   * so a failure shows it) anything else.
   */
  private static List<String> kinds(List<Transaction> done) {
    return done.stream().map(SagaCommitsTest::kind).toList();
  }

  private static String kind(Transaction t) {
    List<String> s = t.statements();
    if (s.getFirst().startsWith("WITH RECURSIVE merchants AS")) {
      return "claim";
    }
    return s.stream().anyMatch(q -> q.startsWith("UPDATE orders SET state"))
        ? "step"
        : t.toString();
  }

  @Test
  void aHappyPathOrderCostsTheClaimAndOneCommitPerStep() {
    Order o = order(tender("pm_card_ok", 2500));

    List<Transaction> done = poll();

    assertThat(repo.findById(o.id()).orElseThrow().state()).isEqualTo(COMPLETED);
    // Reserve, authorize, capture, ship: four steps, each one fenced write that also extends the
    // lease, after a claim that read the tenders the payment steps use.
    assertThat(kinds(done))
        .as(done.toString())
        .containsExactly("claim", "step", "step", "step", "step");
    assertThat(done.getFirst().statements())
        .as("the claim reads the tenders in its own transaction")
        .hasSize(2)
        .last()
        .asString()
        .startsWith("SELECT * FROM payments");
  }

  @Test
  void aSplitTenderAddsOneCommitPerExtraTenderAndReadsNothing() {
    Order o = order(tender("pm_giftcard_ok", 1000), tender("pm_card_ok", 1500));

    List<Transaction> done = poll();

    assertThat(repo.findById(o.id()).orElseThrow().state()).isEqualTo(COMPLETED);
    // The first tender's authorization and capture are each recorded before the second is tried.
    assertThat(kinds(done))
        .as(done.toString())
        .containsExactly("claim", "step", "step", "step", "step", "step", "step");
    // Each tender authorized and captured once: the step after a recorded tender saw it recorded
    // without reading it back.
    assertThat(payments.ledger())
        .extracting(PaymentProviderSimulator.LedgerEntry::operation)
        .containsExactly("authorize", "authorize", "capture", "capture");
    assertThat(tenders.forOrder(o.id()))
        .extracting(Payment::state, Payment::capturedMinor)
        .containsExactly(
            org.assertj.core.groups.Tuple.tuple(PaymentState.CAPTURED, 1000L),
            org.assertj.core.groups.Tuple.tuple(PaymentState.CAPTURED, 1500L));
  }

  @Test
  void aDeclineReversesTheHeldTenderWithoutReadingTheTendersAgain() {
    Order o = order(tender("pm_giftcard_ok", 1000), tender("pm_card_declined", 1500));

    List<Transaction> done = poll();

    Order failed = repo.findById(o.id()).orElseThrow();
    assertThat(failed.state()).isEqualTo(FAILED);
    assertThat(failed.failureCode()).isEqualTo("payment_declined");
    // Reserve; authorize the gift card (progress); the decline; the void; the release.
    assertThat(kinds(done))
        .as(done.toString())
        .containsExactly("claim", "step", "step", "step", "step", "step");
    assertThat(payments.ledger())
        .extracting(PaymentProviderSimulator.LedgerEntry::operation)
        .containsExactly("authorize", "decline", "void");
    assertThat(tenders.forOrder(o.id()))
        .extracting(Payment::state)
        .containsExactly(PaymentState.VOIDED, PaymentState.DECLINED);
  }
}
