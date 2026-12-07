package io.github.laiwf94.payflow.saga.steps;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.PayflowApplication;
import io.github.laiwf94.payflow.gateway.PaymentProviders;
import io.github.laiwf94.payflow.hold.ExpiryHandler;
import io.github.laiwf94.payflow.hold.HoldProperties;
import io.github.laiwf94.payflow.hold.OrderHolds;
import io.github.laiwf94.payflow.hold.ReauthorizationHandler;
import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.order.CancelReason;
import io.github.laiwf94.payflow.order.CaptureMode;
import io.github.laiwf94.payflow.order.LineItem;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderService;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.order.OrderTransitions;
import io.github.laiwf94.payflow.order.OrderTransitions.Tender;
import io.github.laiwf94.payflow.order.ShippingAddress;
import io.github.laiwf94.payflow.outbox.OutboxWriter;
import io.github.laiwf94.payflow.payment.Payment;
import io.github.laiwf94.payflow.payment.PaymentRepository;
import io.github.laiwf94.payflow.payment.PaymentState;
import io.github.laiwf94.payflow.refund.AllocationPolicy;
import io.github.laiwf94.payflow.refund.Refund;
import io.github.laiwf94.payflow.refund.RefundAllocation;
import io.github.laiwf94.payflow.refund.RefundLine;
import io.github.laiwf94.payflow.refund.RefundProperties;
import io.github.laiwf94.payflow.refund.RefundRepository;
import io.github.laiwf94.payflow.refund.RefundService;
import io.github.laiwf94.payflow.refund.RefundState;
import io.github.laiwf94.payflow.refund.RefundTransitions;
import io.github.laiwf94.payflow.refund.RefundWorker;
import io.github.laiwf94.payflow.saga.Backoff;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.github.laiwf94.payflow.saga.SagaProperties;
import io.github.laiwf94.payflow.saga.SagaStep;
import io.github.laiwf94.payflow.saga.SagaWorker;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.InventorySimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.ShippingSimulator;
import io.github.laiwf94.payflow.sim.SimulatorConfig;
import io.github.laiwf94.payflow.sim.SimulatorSettings;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.MutableClock;
import io.github.laiwf94.payflow.timer.TimerHandlers;
import io.github.laiwf94.payflow.timer.TimerProperties;
import io.github.laiwf94.payflow.timer.TimerRepository;
import io.github.laiwf94.payflow.timer.TimerSignal;
import io.github.laiwf94.payflow.timer.TimerWorker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.lifecycle.AddLifecycleHook;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.statistics.Statistics;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Random failure schedules across all four dependencies (two payment providers, inventory and
 * shipping) and random crash points in the worker, against real Postgres. Orders are paid with one
 * to three tenders, gift cards and cards that may decline, each routed by the real router to one of
 * the two providers by its merchant, currency and method. After every order settles, both
 * providers' own ledgers must agree with the invariants a payments team would check in a
 * reconciliation:
 *
 * <ul>
 *   <li>every order is in a terminal state;
 *   <li>a completed order was charged exactly its amount, once, each tender its own share at the
 *       provider it was routed to and nowhere else;
 *   <li>a failed or cancelled order kept nothing on any tender: no open hold, nothing captured net
 *       of refunds, so a decline on a later tender undid the earlier ones;
 *   <li>no tender was ever authorized or captured twice;
 *   <li>every refund settled, split by the scenario's allocation policy in that policy's order, no
 *       tender promised more than it captured, and the order's refunded total is exactly what its
 *       refunds' shares returned, each of which the tender's provider holds once under the refund's
 *       own id and once in its ledger;
 *   <li>a share was refused only by a tender someone had refunded directly at the provider, and a
 *       refund is {@code SUCCEEDED}, {@code PARTIALLY_FAILED} or {@code FAILED} exactly as its
 *       shares say;
 *   <li>each provider's ledger balances: what it captured less what it refunded is what the tenders
 *       routed to it hold, plus what was refunded there directly;
 *   <li>a refund of lines put exactly those units back on the shelf, once, under its own id, and
 *       the line refunds of an order add up to what the order paid for the units they returned;
 *   <li>no refund request was refused unless what had been refunded by the end proves it had to be;
 *   <li>for every product, stock left plus stock held equals the stock it started with, and what is
 *       held is exactly what completed orders bought less what their refunds returned;
 *   <li>each order's events describe a legal path through the state machine;
 *   <li>no capture ever exceeds its authorization: each payment is authorized for exactly the
 *       order's amount, captured at most that much, and a hold that lapsed was never captured;
 *   <li>a manual-capture order was captured only after the merchant asked, an automatic one never
 *       waited for a request, and every refused capture request was refused for a reason the order
 *       showed at that moment;
 *   <li>an authorization was extended at most once, only for a waiting manual-capture order, and
 *       always between its authorization and its capture;
 *   <li>an order cancelled without the merchant asking was cancelled by one of its hold timers, and
 *       once every order has settled no timer is left.
 * </ul>
 *
 * <p>Holds are short here so that they run out within a try: stock may be held 45 s, an order may
 * go 90 s unpaid, and the provider keeps an authorization for 2 minutes, extended 1 minute before
 * it lapses. Half the orders capture manually, at a random moment or never, and the provider may
 * drop any hold early. The timer worker runs beside the saga on the same clock, and can crash
 * before, inside or after a fire like any step.
 *
 * <p>Once every order has settled, refunds arrive in up to four bursts, one per round, so a burst
 * lands while the refunds of the last are still pending, failing or being retried across crashes.
 * Just before a burst, someone may refund all that is left of one tender directly at its provider,
 * as a support agent working in the provider's own dashboard would, so payflow's shares on that
 * tender are refused and split refunds partly fail. Each burst's requests start together on their
 * own threads and race for the same orders' captures and lines. Their winners vary from run to run,
 * so the checks are ones that hold for every interleaving: the money and stock invariants, and that
 * each refusal is justified by the refunds that succeeded.
 *
 * <p>The gate runs 200 tries. The nightly workflow runs 10,000 by setting the system property
 * {@value ChaosTries#PROPERTY} (Gradle: {@code -PchaosTries=10000}).
 */
class SagaChaosProperties {

  /** How long the simulated provider keeps an authorization; its holds can also lapse early. */
  private static final Duration AUTHORIZATION_LIFETIME = Duration.ofMinutes(2);

  private static ConfigurableApplicationContext ctx;

  /** One Spring context for all tries; each try gets fresh simulators and empty tables. */
  private static synchronized ConfigurableApplicationContext context() {
    if (ctx == null) {
      ctx =
          new SpringApplicationBuilder(PayflowApplication.class)
              .web(WebApplicationType.NONE)
              .properties(
                  "payflow.holds.reservation-window=45s",
                  "payflow.holds.payment-window=90s",
                  "payflow.holds.authorization-lifetime="
                      + AUTHORIZATION_LIFETIME.toSeconds()
                      + "s",
                  "payflow.holds.reauthorize-before=60s",
                  // The routes route() mirrors: euro cards, everything of globex and US-dollar gift
                  // cards go to the second provider, the rest to the first.
                  "payflow.routing.default-provider=primary",
                  "payflow.routing.rules[0].id=eur-cards",
                  "payflow.routing.rules[0].provider=secondary",
                  "payflow.routing.rules[0].currencies[0]=EUR",
                  "payflow.routing.rules[0].methods[0]=pm_card_*",
                  "payflow.routing.rules[1].id=globex",
                  "payflow.routing.rules[1].provider=secondary",
                  "payflow.routing.rules[1].merchants[0]=globex",
                  "payflow.routing.rules[2].id=usd-gift-cards",
                  "payflow.routing.rules[2].provider=secondary",
                  "payflow.routing.rules[2].currencies[0]=USD",
                  "payflow.routing.rules[2].methods[0]=pm_giftcard_*")
              .run();
    }
    return ctx;
  }

  @AfterContainer
  static void close() {
    if (ctx != null) {
      ctx.close();
      ctx = null;
    }
  }

  /** Where the configured rules send a tender, worked out here independently of the router. */
  static RouteTo route(String merchant, String currency, String method) {
    if (currency.equals("EUR") && method.startsWith("pm_card_")) {
      return new RouteTo(PaymentProviders.SECONDARY, "eur-cards");
    }
    if (merchant.equals("globex")) {
      return new RouteTo(PaymentProviders.SECONDARY, "globex");
    }
    if (currency.equals("USD") && method.startsWith("pm_giftcard_")) {
      return new RouteTo(PaymentProviders.SECONDARY, "usd-gift-cards");
    }
    return new RouteTo(PaymentProviders.PRIMARY, Payment.DEFAULT_RULE);
  }

  record RouteTo(String provider, String rule) {}

  /** The reference prefix of refunds made directly at the provider, outside payflow. */
  static final String OUT_OF_BAND = "out-of-band-";

  record Rates(double error, double lostBefore, double lostAfter) {}

  /** One tender: paid with {@code method}, for {@code weight} parts of the order's amount. */
  record TenderSpec(String method, int weight) {}

  /**
   * One order of {@code merchant} in {@code currency}, split between its tenders by their weights.
   * The merchant asks to cancel it in round {@code cancelAt} and to capture it in round {@code
   * captureAt}, or never when the round is -1. Automatic orders are asked too, to check they are
   * refused.
   */
  record OrderSpec(
      String merchant,
      String currency,
      List<TenderSpec> tenders,
      boolean undeliverable,
      List<LineItem> lines,
      int cancelAt,
      CaptureMode mode,
      int captureAt) {}

  /** What the merchant's capture request got, and the order as it was just after. */
  record CaptureAsked(UUID orderId, boolean accepted, Order after, Instant at) {}

  enum RefundKind {
    /** Part of the money, no goods. */
    AMOUNT,
    /** Some units of one or two of the order's lines, priced by the order. */
    LINES,
    /** Whatever is left: the full refund. */
    REMAINING
  }

  /** {@code quantity} units of the sku on the order's line {@code line} (modulo its lines). */
  record LinePick(int line, int quantity) {}

  /**
   * One refund request in burst {@code burst} against order {@code order}, modulo the orders that
   * completed (or modulo all of them when none did, so refusals of the rest are covered too). An
   * amount refund asks for {@code permille} thousandths of the order's amount, at least 1.
   */
  record RefundSpec(int burst, int order, RefundKind kind, int permille, List<LinePick> picks) {}

  /** What a request asked for and how the service answered it. */
  record Asked(UUID orderId, RefundKind kind, long amount, List<RefundLine> lines, String result) {}

  /**
   * Just before burst {@code burst}, everything left of tender {@code tender} (modulo its tenders)
   * of order {@code order} (modulo the refund targets) is refunded directly at its provider.
   */
  record Drain(int burst, int order, int tender) {}

  record Crash(String point, int occurrence) {}

  /**
   * Failure rates for each dependency, and the share of the providers' holds that lapse before
   * their advertised expiry.
   */
  record Dependencies(
      Rates payment, Rates secondary, Rates inventory, Rates shipping, double earlyExpiry) {}

  record Scenario(
      long seed,
      boolean honorKeys,
      Dependencies deps,
      AllocationPolicy policy,
      List<OrderSpec> orders,
      List<Crash> crashes,
      List<RefundSpec> refunds,
      List<Drain> drains) {}

  @Provide
  Arbitrary<Scenario> scenarios() {
    Arbitrary<Rates> rates =
        Combinators.combine(
                // Up to 60% failures, so forward steps regularly run out of attempts and the
                // compensations have to clean up after calls that half happened.
                Arbitraries.doubles().between(0, 0.3),
                Arbitraries.doubles().between(0, 0.15),
                Arbitraries.doubles().between(0, 0.15))
            .as(Rates::new);
    // A sku may come up on two lines of one order at two prices, which is what line pricing has to
    // get right.
    Arbitrary<LineItem> line =
        Combinators.combine(
                Arbitraries.of("sku-a", "sku-b", "sku-scarce"),
                Arbitraries.integers().between(1, 3),
                Arbitraries.of(250L, 1000L, 1999L))
            .as(LineItem::new);
    // About one tender in five declines, so a split order often has a decline after a tender that
    // was already authorized, which the saga has to void.
    Arbitrary<TenderSpec> tender =
        Combinators.combine(
                Arbitraries.frequencyOf(
                    Tuple.of(5, Arbitraries.just("pm_card_ok")),
                    Tuple.of(3, Arbitraries.just("pm_giftcard_ok")),
                    Tuple.of(1, Arbitraries.just("pm_card_declined")),
                    Tuple.of(1, Arbitraries.just("pm_card_expired"))),
                Arbitraries.integers().between(1, 9))
            .as(TenderSpec::new);
    Arbitrary<OrderSpec> order =
        Combinators.combine(
                Arbitraries.of("acme", "acme", "globex"),
                Arbitraries.of("EUR", "USD"),
                Arbitraries.frequencyOf(
                    Tuple.of(2, tender.list().ofSize(1)),
                    Tuple.of(2, tender.list().ofSize(2)),
                    Tuple.of(1, tender.list().ofSize(3))),
                Arbitraries.of(false, false, false, true),
                line.list().ofMinSize(1).ofMaxSize(3),
                Arbitraries.integers().between(-1, 30),
                Arbitraries.of(CaptureMode.AUTOMATIC, CaptureMode.MANUAL),
                // Rounds average 2.5 s, so a capture is mostly asked for while the order waits,
                // before or after its extension at about round 24, and sometimes after the hold
                // has lapsed at about round 72, before the authorization, or never.
                Arbitraries.frequencyOf(
                    Tuple.of(1, Arbitraries.just(-1)),
                    Tuple.of(1, Arbitraries.integers().between(0, 2)),
                    Tuple.of(6, Arbitraries.integers().between(3, 60)),
                    Tuple.of(1, Arbitraries.integers().between(61, 100))))
            .as(OrderSpec::new);
    Arbitrary<RefundSpec> refund =
        Combinators.combine(
                Arbitraries.integers().between(0, 3),
                Arbitraries.integers().between(0, 7),
                Arbitraries.of(
                    RefundKind.AMOUNT, RefundKind.LINES, RefundKind.LINES, RefundKind.REMAINING),
                Arbitraries.integers().between(1, 1000),
                Combinators.combine(
                        Arbitraries.integers().between(0, 2), Arbitraries.integers().between(1, 3))
                    .as(LinePick::new)
                    .list()
                    .ofMinSize(1)
                    .ofMaxSize(2))
            .as(RefundSpec::new);
    Arbitrary<Crash> crash =
        Combinators.combine(
                Arbitraries.of("before", "after", "committed")
                    .flatMap(
                        when ->
                            Arbitraries.of(
                                    "PENDING",
                                    "INVENTORY_RESERVED",
                                    "PAYMENT_AUTHORIZED",
                                    "PAYMENT_CAPTURED",
                                    "CANCELLING_SHIPMENT",
                                    "REVERSING_PAYMENT",
                                    "RELEASING_INVENTORY",
                                    "REFUND",
                                    "TIMER")
                                .map(s -> when + ":" + s)),
                Arbitraries.integers().between(1, 4))
            .as(Crash::new);
    Arbitrary<Dependencies> deps =
        Combinators.combine(rates, rates, rates, rates, Arbitraries.of(0.0, 0.0, 0.1, 0.3, 0.7))
            .as(Dependencies::new);
    Arbitrary<Drain> drain =
        Combinators.combine(
                Arbitraries.integers().between(0, 3),
                Arbitraries.integers().between(0, 7),
                Arbitraries.integers().between(0, 2))
            .as(Drain::new);
    return Combinators.combine(
            Arbitraries.longs(),
            Arbitraries.of(true, false),
            deps,
            Arbitraries.of(AllocationPolicy.class),
            order.list().ofMinSize(1).ofMaxSize(8),
            crash.list().ofMaxSize(6),
            refund.list().ofMaxSize(12),
            Arbitraries.frequencyOf(
                Tuple.of(1, Arbitraries.just(List.<Drain>of())),
                Tuple.of(1, drain.list().ofMinSize(1).ofMaxSize(2))))
        .as(Scenario::new);
  }

  /** Stands in for a killed process: an Error, so no step or worker code catches it. */
  static final class SimulatedCrash extends Error {
    private static final long serialVersionUID = 1L;
  }

  @Property(tries = 200)
  @AddLifecycleHook(ChaosTries.class)
  void ordersSettleWithoutLosingOrDuplicatingMoneyOrStock(@ForAll("scenarios") Scenario sc)
      throws InterruptedException {
    ConfigurableApplicationContext c = context();
    JdbcClient jdbc = c.getBean(JdbcClient.class);
    OrderRepository repo = c.getBean(OrderRepository.class);
    OrderTransitions transitions = c.getBean(OrderTransitions.class);
    RefundRepository refunds = c.getBean(RefundRepository.class);
    RefundTransitions refundTransitions = c.getBean(RefundTransitions.class);
    HoldProperties holds = c.getBean(HoldProperties.class);
    TransactionTemplate tx = new TransactionTemplate(c.getBean(PlatformTransactionManager.class));
    Db.truncateAll(jdbc);

    MutableClock clock = new MutableClock(Instant.parse("2030-01-01T00:00:00Z"));
    SplittableRandom random = new SplittableRandom(sc.seed());
    Faults faults = new Faults(random.split());
    SimulatorSettings settings = new SimulatorSettings(Duration.ZERO, AUTHORIZATION_LIFETIME);
    settings.honorIdempotencyKeys(sc.honorKeys());
    Providers sims =
        new Providers(
            new PaymentProviderSimulator(faults, settings, clock),
            new PaymentProviderSimulator(
                SimulatorConfig.SECONDARY_OPERATIONS, "psp_", "psp_rf_", faults, settings, clock));
    InventorySimulator inventory = new InventorySimulator(faults, 1000);
    inventory.setStock("sku-scarce", 2);
    ShippingSimulator shipping = new ShippingSimulator(faults);
    Dependencies deps = sc.deps();
    for (var p :
        List.of(
            Tuple.of(PaymentProviderSimulator.PRIMARY_OPERATIONS, deps.payment()),
            Tuple.of(SimulatorConfig.SECONDARY_OPERATIONS, deps.secondary()))) {
      plan(faults, p.get1(), p.get2(), 0, "capture", "void", "refund", "lookup");
      plan(faults, p.get1(), p.get2(), deps.earlyExpiry(), "authorize", "reauthorize");
    }
    plan(faults, "inventory", deps.inventory(), 0, "reserve", "release", "restock", "lookup");
    plan(faults, "shipping", deps.shipping(), 0, "create", "cancel", "lookup");

    SagaProperties props =
        new SagaProperties(
            false,
            Duration.ofSeconds(30),
            Duration.ofMillis(10),
            64,
            64,
            Duration.ofMillis(100),
            Duration.ofSeconds(5),
            6,
            Duration.ofSeconds(60),
            Duration.ofSeconds(1),
            Duration.ofSeconds(5),
            0);
    UnknownOutcomes unknown = new UnknownOutcomes(new SimpleMeterRegistry());
    var pay =
        new PaymentProviders(
            Map.of(
                PaymentProviders.PRIMARY,
                DirectGateways.payments(sims.primary()),
                PaymentProviders.SECONDARY,
                DirectGateways.payments(sims.secondary())));
    PaymentRepository tenderRows = new PaymentRepository(jdbc);
    var inv = DirectGateways.inventory(inventory);
    var ship = DirectGateways.shipping(shipping);
    List<SagaStep> steps =
        List.of(
            new ReserveInventoryStep(inv),
            new AuthorizePaymentStep(pay, tenderRows, props, unknown, holds),
            new CapturePaymentStep(
                pay,
                tenderRows,
                props,
                unknown,
                holds,
                new ReauthorizeStep(pay, tenderRows, props, unknown, holds)),
            new CreateShipmentStep(ship),
            new CancelShipmentStep(ship),
            new ReversePaymentStep(pay, tenderRows, props, unknown),
            new ReleaseInventoryStep(inv));
    RefundStep refundStep = new RefundStep(pay, inv, props, unknown);
    // The wired service, but splitting by the scenario's policy and on this clock. Each request
    // runs in a transaction of its own, as the wired one does.
    RefundService refundService =
        new RefundService(
            repo,
            refunds,
            refundTransitions,
            c.getBean(RefundWorker.class),
            new RefundProperties(sc.policy()),
            clock);
    // The wired handlers, but on this clock, so an expiry or an extension request is stamped with
    // the time the saga sees.
    OutboxWriter outbox = c.getBean(OutboxWriter.class);
    var wiredSaga = c.getBeanProvider(SagaWorker.class);
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    TimerHandlers handlers =
        new TimerHandlers(
            List.of(
                new ExpiryHandler(
                    OrderHolds.RESERVATION_EXPIRY,
                    CancelReason.RESERVATION_EXPIRED,
                    repo,
                    outbox,
                    wiredSaga,
                    clock,
                    meters),
                new ExpiryHandler(
                    OrderHolds.PAYMENT_EXPIRY,
                    CancelReason.PAYMENT_EXPIRED,
                    repo,
                    outbox,
                    wiredSaga,
                    clock,
                    meters),
                new ReauthorizationHandler(repo, wiredSaga, clock, meters)));
    TimerRepository timerRepo = c.getBean(TimerRepository.class);
    PlatformTransactionManager txManager = c.getBean(PlatformTransactionManager.class);

    Map<String, Integer> seen = new HashMap<>();
    List<Crash> pendingCrashes = new ArrayList<>(sc.crashes());
    CrashPoints crash =
        point -> {
          int n = seen.merge(point, 1, Integer::sum);
          if (pendingCrashes.removeIf(cr -> cr.point().equals(point) && cr.occurrence() == n)) {
            throw new SimulatedCrash();
          }
        };

    List<Order> orders = new ArrayList<>();
    for (OrderSpec spec : sc.orders()) {
      long amount = spec.lines().stream().mapToLong(l -> l.quantity() * l.unitAmount()).sum();
      Money total = Money.of(amount, spec.currency());
      List<Tender> split = split(total, spec.tenders());
      Order o =
          Order.create(
              UUID.randomUUID(),
              spec.merchant(),
              null,
              spec.mode(),
              total,
              spec.lines(),
              new ShippingAddress(
                  "Alice Example",
                  "1 Main Street",
                  null,
                  "Springfield",
                  spec.undeliverable() ? ShippingSimulator.UNDELIVERABLE_POSTAL_CODE : "12345",
                  "NL"),
              split.getFirst().method(),
              "chaos",
              clock.instant());
      assertThat(transitions.create(o, split)).isTrue();
      orders.add(o);
    }

    SagaWorker worker = worker(repo, transitions, steps, props, clock, crash, random);
    TimerWorker timerWorker =
        timerWorker(timerRepo, handlers, props, txManager, clock, crash, random);
    List<CaptureAsked> captures = new ArrayList<>();
    RefundWorker refundWorker =
        refundWorker(
            refunds, repo, refundTransitions, refundStep, props, sc.policy(), clock, crash, random);
    int lastBurst = sc.refunds().stream().mapToInt(RefundSpec::burst).max().orElse(-1);
    // The refund round: -1 until every order has settled, then one burst of refunds per round.
    int refundRound = -1;
    List<Asked> asked = new ArrayList<>();
    List<Order> targets = orders;
    for (int round = 0; round < 2000; round++) {
      for (int i = 0; i < orders.size(); i++) {
        Order o = orders.get(i);
        if (sc.orders().get(i).cancelAt() == round) {
          transitions.requestCancel(o.merchantId(), o.id(), clock.instant());
        }
        if (sc.orders().get(i).captureAt() == round) {
          captures.add(askCapture(repo, worker, transitions, tx, clock, o));
        }
      }
      if (refundRound >= 0) {
        int burst = refundRound;
        for (Drain d : sc.drains()) {
          if (d.burst() == burst) {
            drain(sims, tenderRows, targets.get(d.order() % targets.size()), d);
          }
        }
        asked.addAll(
            race(
                refundService,
                tx,
                targets,
                sc.refunds().stream().filter(r -> r.burst() == burst).toList()));
      }
      try {
        timerWorker.runOnce();
        worker.runOnce();
        refundWorker.runOnce();
      } catch (SimulatedCrash e) {
        // The process died. A new one starts; the dead one's leases run out first.
        clock.advance(props.lease().plusSeconds(1));
        worker = worker(repo, transitions, steps, props, clock, crash, random);
        timerWorker = timerWorker(timerRepo, handlers, props, txManager, clock, crash, random);
        refundWorker =
            refundWorker(
                refunds,
                repo,
                refundTransitions,
                refundStep,
                props,
                sc.policy(),
                clock,
                crash,
                random);
      }
      List<Order> now = orders.stream().map(o -> repo.findById(o.id()).orElseThrow()).toList();
      boolean refundsSettled =
          now.stream()
              .flatMap(o -> refunds.listForOrder(o.id()).stream())
              .allMatch(r -> r.state().isTerminal());
      boolean settled = refundsSettled && now.stream().allMatch(o -> o.state().isTerminal());
      int lastDrain = sc.drains().stream().mapToInt(Drain::burst).max().orElse(-1);
      if (refundRound >= 0) {
        refundRound++;
      } else if (settled) {
        refundRound = 0;
        List<UUID> completed =
            now.stream().filter(o -> o.state() == OrderState.COMPLETED).map(Order::id).toList();
        if (!completed.isEmpty()) {
          targets = orders.stream().filter(o -> completed.contains(o.id())).toList();
        }
      }
      if (settled && refundRound > Math.max(lastBurst, lastDrain)) {
        break;
      }
      clock.advance(Duration.ofMillis(random.nextLong(5_000)));
    }
    assertThat(refundRound).as("every refund burst was sent").isGreaterThan(lastBurst);

    checkInvariants(jdbc, repo, refunds, sc, orders, sims, inventory, shipping);
    checkRefusals(repo, refunds, asked);
    checkHolds(jdbc, repo, sc, orders, sims, captures);
    for (Order o : orders) {
      Order end = repo.findById(o.id()).orElseThrow();
      List<Payment> rows = tenderRows.forOrder(o.id());
      Statistics.label("final state").collect(end.captureMode() + " " + end.state());
      Statistics.label("hold outcomes")
          .collect(
              end.cancelReason() != null
                  ? "cancel " + end.cancelReason()
                  : end.reauthorizedAt() != null
                      ? "reauthorized " + end.state()
                      : "authorization_expired".equals(end.failureCode())
                          ? "authorization expired"
                          : "other");
      Statistics.label("tenders")
          .collect(
              rows.size()
                  + " "
                  + rows.stream()
                      .map(Payment::provider)
                      .distinct()
                      .sorted()
                      .collect(Collectors.joining("+")));
      if (rows.size() > 1 && end.state() == OrderState.FAILED) {
        Statistics.label("split failures")
            .collect(rows.stream().map(t -> t.state().name()).collect(Collectors.joining(",")));
      }
      for (Refund r : refunds.listForOrder(o.id())) {
        Statistics.label("refunds")
            .collect(sc.policy() + " " + r.allocations().size() + " shares " + r.state());
      }
    }
    for (CaptureAsked a : captures) {
      Statistics.label("capture requests")
          .collect(a.after().captureMode() + (a.accepted() ? " accepted" : " refused"));
    }
    for (Asked a : asked) {
      Statistics.label("refund requests").collect(a.kind() + " " + a.result());
    }
    Statistics.label("crashes").collect(sc.crashes().size() - pendingCrashes.size());
  }

  /** The two simulated providers, by the name a tender records. */
  record Providers(PaymentProviderSimulator primary, PaymentProviderSimulator secondary) {
    PaymentProviderSimulator of(String name) {
      return switch (name) {
        case PaymentProviders.PRIMARY -> primary;
        case PaymentProviders.SECONDARY -> secondary;
        default -> throw new AssertionError("no provider " + name);
      };
    }

    PaymentProviderSimulator other(String name) {
      return of(name) == primary ? secondary : primary;
    }
  }

  /** Splits {@code total} between the tenders by their weights; the last takes the remainder. */
  static List<Tender> split(Money total, List<TenderSpec> tenders) {
    long weights = tenders.stream().mapToLong(TenderSpec::weight).sum();
    List<Tender> out = new ArrayList<>();
    long left = total.minorUnits();
    for (int i = 0; i < tenders.size(); i++) {
      TenderSpec t = tenders.get(i);
      long share = i == tenders.size() - 1 ? left : total.minorUnits() * t.weight() / weights;
      left -= share;
      out.add(new Tender(t.method(), Money.of(share, total.currencyCode())));
    }
    return out;
  }

  /**
   * Refunds whatever the provider still holds of one tender directly at the provider, outside
   * payflow. The call meets the provider's faults like any other, so it may not happen, or happen
   * without an answer; the checks read what it did from the provider.
   */
  private static void drain(Providers sims, PaymentRepository tenders, Order order, Drain d) {
    List<Payment> rows = tenders.forOrder(order.id());
    Payment t = rows.get(d.tender() % rows.size());
    if (t.providerPaymentId() == null) {
      return;
    }
    PaymentProviderSimulator sim = sims.of(t.provider());
    for (PaymentProviderSimulator.Payment p : sim.paymentsFor(t.providerReference())) {
      long left = p.captured() - p.refunded();
      if (p.id().equals(t.providerPaymentId())
          && p.status() == PaymentProviderSimulator.Status.CAPTURED
          && left > 0) {
        sim.refund(null, p.id(), left, OUT_OF_BAND + UUID.randomUUID());
      }
    }
  }

  /**
   * Sends one burst of refund requests at once, each on its own thread, released together so they
   * contend for the same orders' row locks.
   */
  private static List<Asked> race(
      RefundService service, TransactionTemplate tx, List<Order> orders, List<RefundSpec> burst)
      throws InterruptedException {
    if (burst.isEmpty()) {
      return List.of();
    }
    CountDownLatch go = new CountDownLatch(1);
    List<Future<Asked>> answers = new ArrayList<>();
    try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
      for (RefundSpec spec : burst) {
        Order order = orders.get(spec.order() % orders.size());
        answers.add(
            threads.submit(
                () -> {
                  go.await();
                  return ask(service, tx, order, spec);
                }));
      }
      go.countDown();
      List<Asked> out = new ArrayList<>();
      for (Future<Asked> f : answers) {
        try {
          out.add(f.get());
        } catch (ExecutionException e) {
          throw new AssertionError("refund request failed unexpectedly", e.getCause());
        }
      }
      return out;
    }
  }

  private static Asked ask(
      RefundService service, TransactionTemplate tx, Order order, RefundSpec spec) {
    long amount = 0;
    List<RefundLine> lines = List.of();
    String merchant = order.merchantId();
    try {
      switch (spec.kind()) {
        case AMOUNT -> {
          amount = Math.max(1, order.amount().minorUnits() * spec.permille() / 1000);
          long asked = amount;
          tx.executeWithoutResult(s -> service.create(merchant, order.id(), asked, List.of()));
        }
        case LINES -> {
          Map<String, Integer> bySku = new LinkedHashMap<>();
          for (LinePick p : spec.picks()) {
            bySku.putIfAbsent(
                order.items().get(p.line() % order.items().size()).sku(), p.quantity());
          }
          lines =
              bySku.entrySet().stream().map(e -> new RefundLine(e.getKey(), e.getValue())).toList();
          List<RefundLine> picked = lines;
          amount = tx.execute(s -> service.refundLines(merchant, order.id(), picked)).amountMinor();
        }
        case REMAINING ->
            tx.executeWithoutResult(s -> service.refundRemaining(merchant, order.id()));
      }
      return new Asked(order.id(), spec.kind(), amount, lines, "accepted");
    } catch (RefundService.ExceedsCaptured e) {
      return new Asked(order.id(), spec.kind(), amount, lines, "exceeds_captured");
    } catch (RefundService.ExceedsPurchased e) {
      return new Asked(order.id(), spec.kind(), amount, lines, "exceeds_purchased");
    } catch (OrderService.WrongState e) {
      assertThat(e.code()).isEqualTo("order_not_refundable");
      return new Asked(order.id(), spec.kind(), amount, lines, "not_refundable");
    }
  }

  /**
   * Asks to capture an order as the merchant would, and checks a refusal on the spot against the
   * order as it then is: nothing else runs between the two, so the reason must show.
   */
  private static CaptureAsked askCapture(
      OrderRepository repo,
      SagaWorker worker,
      OrderTransitions transitions,
      TransactionTemplate tx,
      MutableClock clock,
      Order order) {
    OrderService service = new OrderService(repo, transitions, worker, clock);
    UUID id = order.id();
    Instant now = clock.instant();
    boolean accepted;
    try {
      tx.executeWithoutResult(s -> service.capture(order.merchantId(), id));
      accepted = true;
    } catch (OrderService.WrongState e) {
      assertThat(e.code()).isEqualTo("order_not_capturable");
      accepted = false;
    }
    Order after = repo.findById(id).orElseThrow();
    if (accepted) {
      assertThat(after.captureMode())
          .as("capture accepted for %s", after)
          .isEqualTo(CaptureMode.MANUAL);
      assertThat(after.captureRequested()).as("capture accepted for %s", after).isTrue();
    } else {
      boolean expired =
          after.authorizationExpiresAt() != null && !now.isBefore(after.authorizationExpiresAt());
      assertThat(
              after.captureMode() == CaptureMode.AUTOMATIC
                  || after.state() != OrderState.PAYMENT_AUTHORIZED
                  || after.cancelRequested()
                  || expired)
          .as("capture refused for %s at %s", after, now)
          .isTrue();
    }
    return new CaptureAsked(id, accepted, after, now);
  }

  /**
   * The time limits: what was captured never exceeds what was authorized on any tender, a
   * manual-capture order is captured only on request and each tender extended at most once, cancels
   * nobody asked for came from a hold timer, and no timer outlives the orders.
   */
  private static void checkHolds(
      JdbcClient jdbc,
      OrderRepository repo,
      Scenario sc,
      List<Order> orders,
      Providers sims,
      List<CaptureAsked> captures) {
    PaymentRepository tenders = new PaymentRepository(jdbc);
    Set<UUID> askedToCapture = new HashSet<>();
    captures.stream().filter(CaptureAsked::accepted).forEach(a -> askedToCapture.add(a.orderId()));
    for (int i = 0; i < orders.size(); i++) {
      OrderSpec spec = sc.orders().get(i);
      Order o = repo.findById(orders.get(i).id()).orElseThrow();
      List<Payment> rows = tenders.forOrder(o.id());
      boolean anyCapture = false;
      for (Payment t : rows) {
        String ref = t.providerReference();
        PaymentProviderSimulator sim = sims.of(t.provider());
        List<PaymentProviderSimulator.LedgerEntry> ledger = sim.ledgerFor(ref);
        List<String> ops =
            ledger.stream().map(PaymentProviderSimulator.LedgerEntry::operation).toList();
        Map<String, Long> authorized = new HashMap<>();
        for (PaymentProviderSimulator.LedgerEntry e : ledger) {
          if (e.operation().equals("authorize")) {
            assertThat(e.amount())
                .as("%s authorized for its tender's amount", ref)
                .isEqualTo(t.amount().minorUnits());
            authorized.put(e.paymentId(), e.amount());
          }
        }
        for (PaymentProviderSimulator.LedgerEntry e : ledger) {
          if (e.operation().equals("capture")) {
            assertThat(authorized)
                .as("capture of %s on a payment it authorized", ref)
                .containsKey(e.paymentId());
            assertThat(e.amount())
                .as("capture of %s within its authorization", ref)
                .isLessThanOrEqualTo(authorized.get(e.paymentId()));
          }
        }
        for (PaymentProviderSimulator.Payment p : sim.paymentsFor(ref)) {
          assertThat(p.captured())
              .as("%s captured within its authorization", ref)
              .isLessThanOrEqualTo(p.amount());
          if (p.status() == PaymentProviderSimulator.Status.EXPIRED) {
            assertThat(p.captured()).as("lapsed hold of %s captured", ref).isZero();
          }
        }
        long reauthorizations = ops.stream().filter("reauthorize"::equals).count();
        assertThat(reauthorizations).as("extensions of %s: %s", ref, ops).isLessThanOrEqualTo(1);
        if (reauthorizations == 1) {
          assertThat(o.captureMode()).as("extended %s", ref).isEqualTo(CaptureMode.MANUAL);
          assertThat(o.reauthorizationRequested()).as("extended %s was asked to", ref).isTrue();
          int at = ops.indexOf("reauthorize");
          assertThat(ops.indexOf("authorize"))
              .as("ledger of %s: %s", ref, ops)
              .isBetween(0, at - 1);
          if (ops.contains("capture")) {
            assertThat(ops.indexOf("capture")).as("ledger of %s: %s", ref, ops).isGreaterThan(at);
          }
        }
        if (t.reauthorizedAt() != null) {
          assertThat(reauthorizations).as("recorded extension of %s at the provider", ref).isOne();
        }
        anyCapture |= ops.contains("capture") || t.capturedMinor() > 0;
        if (rows.size() == 1 && "authorization_expired".equals(o.failureCode())) {
          assertThat(ops).as("%s failed as expired", ref).doesNotContain("capture");
        }
      }
      String ref = o.id().toString();
      if (o.reauthorizedAt() != null) {
        assertThat(rows)
            .as("tenders of extended %s", ref)
            .anyMatch(t -> t.reauthorizedAt() != null);
      }
      if (o.captureMode() == CaptureMode.MANUAL) {
        if (anyCapture || o.capturedMinor() > 0) {
          assertThat(askedToCapture).as("manual %s captured unasked", ref).contains(o.id());
        }
        if (o.state() == OrderState.COMPLETED) {
          assertThat(o.captureRequested()).as("completed manual %s", ref).isTrue();
        }
      } else {
        assertThat(o.captureRequested()).as("automatic %s", ref).isFalse();
        assertThat(o.reauthorizationRequested()).as("automatic %s", ref).isFalse();
      }
      if ("authorization_expired".equals(o.failureCode())) {
        assertThat(o.state()).isEqualTo(OrderState.FAILED);
        assertThat(rows)
            .as("tenders of %s, failed as expired", ref)
            .anyMatch(t -> t.state() == PaymentState.EXPIRED);
      }
      if (o.cancelReason() != null) {
        assertThat(o.cancelRequested()).as("%s has a cancel reason", ref).isTrue();
      }
      if (o.state() == OrderState.CANCELLED) {
        assertThat(o.cancelReason()).as("cancelled %s has a reason", ref).isNotNull();
      }
      if (o.cancelReason() == CancelReason.REQUESTED) {
        assertThat(spec.cancelAt()).as("%s cancelled as requested", ref).isNotNegative();
      }
    }
    assertThat(jdbc.sql("SELECT kind || ' ' || subject_id FROM timers").query(String.class).list())
        .as("timers left once every order settled")
        .isEmpty();
  }

  /**
   * Every refusal must be one the final state proves. No refund is ever removed, so what an order
   * had promised back when a request was refused is at most what it has returned by the end plus
   * what refunds that partly or wholly failed since gave up: a request that would fit even then was
   * refused wrongly. Lines are the same, except that a refund that partly failed keeps its lines,
   * because the goods came back.
   */
  private static void checkRefusals(
      OrderRepository repo, RefundRepository refunds, List<Asked> asked) {
    for (Asked a : asked) {
      Order o = repo.findById(a.orderId()).orElseThrow();
      List<Refund> rows = refunds.listForOrder(o.id());
      Map<String, Long> given = refundedUnits(rows);
      unitsOf(rows, RefundState.FAILED).forEach((sku, n) -> given.merge(sku, n, Long::sum));
      long gaveUp =
          rows.stream()
              .filter(r -> r.state() != RefundState.SUCCEEDED)
              .mapToLong(r -> r.amountMinor() - r.returnedMinor())
              .sum();
      switch (a.result()) {
        case "accepted" -> {}
        case "not_refundable" ->
            assertThat(o.state())
                .as("%s refused as not refundable", a)
                .isIn(OrderState.FAILED, OrderState.CANCELLED, OrderState.REFUNDED);
        case "exceeds_purchased" ->
            assertThat(a.lines())
                .as("%s refused for goods, with %s given back or once promised", a, given)
                .anyMatch(l -> given.getOrDefault(l.sku(), 0L) + l.quantity() > bought(o, l.sku()));
        case "exceeds_captured" -> {
          // A line refund takes the next units of each sku, after those earlier refunds took, and
          // those can only have been fewer than the final count. Which refunds were earlier
          // depends on the race, so its share was at most the dearest such run of units that
          // would still fit in what the order bought; a request that fits even at that price, on
          // top of everything refunded by the end, was refused wrongly (#82).
          // Once a line refund has failed, a request takes whichever units are free, which may
          // be any of them, so it cost at most the dearest of its size.
          boolean holes =
              rows.stream().anyMatch(r -> !r.lines().isEmpty() && r.state() == RefundState.FAILED);
          long most =
              a.kind() == RefundKind.LINES && holes
                  ? a.lines().stream()
                      .mapToLong(l -> dearestUnitsCost(o, l.sku(), l.quantity()))
                      .sum()
                  : a.kind() == RefundKind.LINES
                      ? a.lines().stream()
                          .mapToLong(
                              l -> {
                                long last =
                                    Math.min(
                                        given.getOrDefault(l.sku(), 0L),
                                        bought(o, l.sku()) - l.quantity());
                                assertThat(last)
                                    .as(
                                        "%s fits in what was bought, or it'd be exceeds_purchased",
                                        l)
                                    .isNotNegative();
                                long max = 0;
                                for (long from = 0; from <= last; from++) {
                                  max = Math.max(max, unitsCost(o, l.sku(), from, l.quantity()));
                                }
                                return max;
                              })
                          .sum()
                      : a.amount();
          assertThat(o.refundedMinor() + gaveUp + most)
              .as(
                  "%s refused for money, with %d refunded and %d given up",
                  a, o.refundedMinor(), gaveUp)
              .isGreaterThan(o.capturedMinor());
        }
        default -> throw new AssertionError("unexpected answer " + a);
      }
    }
  }

  private static long bought(Order o, String sku) {
    return o.items().stream().filter(i -> i.sku().equals(sku)).mapToLong(LineItem::quantity).sum();
  }

  /**
   * Units per sku that the refunds among {@code rows} gave back for good: those that succeeded and
   * those that partly failed, which keep their lines.
   */
  private static Map<String, Long> refundedUnits(List<Refund> rows) {
    Map<String, Long> units = unitsOf(rows, RefundState.SUCCEEDED);
    unitsOf(rows, RefundState.PARTIALLY_FAILED).forEach((sku, n) -> units.merge(sku, n, Long::sum));
    return units;
  }

  /** Units per sku on the refunds among {@code rows} that ended {@code state}. */
  private static Map<String, Long> unitsOf(List<Refund> rows, RefundState state) {
    Map<String, Long> units = new HashMap<>();
    rows.stream()
        .filter(r -> r.state() == state)
        .flatMap(r -> r.lines().stream())
        .forEach(l -> units.merge(l.sku(), (long) l.quantity(), Long::sum));
    return units;
  }

  /** What the order paid for unit {@code unit} of {@code sku}, its lines numbered in order. */
  private static long unitPrice(Order o, String sku, int unit) {
    int left = unit;
    for (LineItem i : o.items()) {
      if (i.sku().equals(sku)) {
        if (left < i.quantity()) {
          return i.unitAmount();
        }
        left -= i.quantity();
      }
    }
    throw new AssertionError("unit " + unit + " of " + sku + " is past what " + o.id() + " bought");
  }

  /** What the order paid for its {@code count} dearest units of {@code sku}. */
  private static long dearestUnitsCost(Order o, String sku, long count) {
    return o.items().stream()
        .filter(i -> i.sku().equals(sku))
        .flatMap(i -> Collections.nCopies(i.quantity(), i.unitAmount()).stream())
        .sorted(Comparator.reverseOrder())
        .limit(count)
        .mapToLong(Long::longValue)
        .sum();
  }

  /**
   * What the order paid for {@code count} units of {@code sku} after its first {@code from}, its
   * lines in order, as the service prices a line refund.
   */
  private static long unitsCost(Order o, String sku, long from, long count) {
    long skip = from;
    long left = count;
    long cost = 0;
    for (LineItem i : o.items()) {
      if (i.sku().equals(sku)) {
        long skipped = Math.min(skip, i.quantity());
        skip -= skipped;
        long take = Math.min(left, i.quantity() - skipped);
        cost += take * i.unitAmount();
        left -= take;
      }
    }
    return cost;
  }

  private static SagaWorker worker(
      OrderRepository repo,
      OrderTransitions transitions,
      List<SagaStep> steps,
      SagaProperties props,
      MutableClock clock,
      CrashPoints crash,
      SplittableRandom random) {
    return new SagaWorker(
        repo,
        transitions,
        steps,
        props,
        clock,
        new Backoff(props.backoffBase(), props.backoffCap(), random.split()),
        crash,
        new SimpleMeterRegistry());
  }

  private static RefundWorker refundWorker(
      RefundRepository refunds,
      OrderRepository repo,
      RefundTransitions transitions,
      RefundStep step,
      SagaProperties props,
      AllocationPolicy policy,
      MutableClock clock,
      CrashPoints crash,
      SplittableRandom random) {
    return new RefundWorker(
        refunds,
        repo,
        transitions,
        step,
        props,
        policy,
        clock,
        new Backoff(props.backoffBase(), props.backoffCap(), random.split()),
        crash,
        new SimpleMeterRegistry());
  }

  private static TimerWorker timerWorker(
      TimerRepository timers,
      TimerHandlers handlers,
      SagaProperties props,
      PlatformTransactionManager txManager,
      MutableClock clock,
      CrashPoints crash,
      SplittableRandom random) {
    return new TimerWorker(
        timers,
        handlers,
        new TimerProperties(
            false,
            Duration.ofMillis(100),
            256,
            8,
            props.lease(),
            Duration.ofMillis(10),
            Duration.ofMillis(100),
            Duration.ZERO),
        new TimerSignal(),
        txManager,
        clock,
        new Backoff(Duration.ofMillis(10), Duration.ofMillis(100), random.split()),
        crash,
        new SimpleMeterRegistry());
  }

  private static void plan(
      Faults faults, String dependency, Rates r, double earlyExpiry, String... ops) {
    for (String op : ops) {
      faults.set(
          dependency + "." + op,
          new FaultPlan(
              r.error(), r.lostBefore(), r.lostAfter(), Duration.ZERO, List.of(), earlyExpiry));
    }
  }

  /** What was refunded of a provider payment directly at the provider, outside payflow. */
  private static long outOfBand(PaymentProviderSimulator sim, String paymentId) {
    return sim.refundsFor(paymentId).stream()
        .filter(r -> r.reference().startsWith(OUT_OF_BAND))
        .mapToLong(PaymentProviderSimulator.Refund::amount)
        .sum();
  }

  /** {@link #outOfBand(PaymentProviderSimulator, String)} for every payment of a tender. */
  private static long outOfBand(Providers sims, Payment t) {
    PaymentProviderSimulator sim = sims.of(t.provider());
    return sim.paymentsFor(t.providerReference()).stream()
        .mapToLong(p -> outOfBand(sim, p.id()))
        .sum();
  }

  /**
   * Whatever crashed and whichever path the order took, its tenders are the ones it was created
   * with (method, amount, position, the provider and rule the configured routes give, and the keys
   * the steps send), the order's money is their sum, and each tender agrees with its own provider
   * and is unknown to the other: the payment it records is one its provider holds under its
   * reference, and its state says where that provider has the money. An order's own provider id,
   * when it recorded one, is its first tender's; a tender can also have learned one the order never
   * did, from a reversal that found a lost authorization.
   */
  private static void checkTenders(Order o, OrderSpec spec, List<Payment> rows, Providers sims) {
    String ref = o.id().toString();
    List<Tender> created = split(o.amount(), spec.tenders());
    assertThat(rows).as("tenders of %s", ref).hasSize(created.size());
    assertThat(o.paymentMethod()).isEqualTo(created.getFirst().method());
    if (o.paymentId() != null) {
      assertThat(rows.getFirst().providerPaymentId())
          .as("provider id of %s", ref)
          .isEqualTo(o.paymentId());
    }
    assertThat(o.capturedMinor())
        .as("capture of %s is its tenders'", ref)
        .isEqualTo(rows.stream().mapToLong(Payment::capturedMinor).sum());
    assertThat(o.refundedMinor())
        .as("refund of %s is its tenders'", ref)
        .isEqualTo(rows.stream().mapToLong(Payment::refundedMinor).sum());
    if (rows.size() == 1) {
      assertThat(rows.getFirst().authorizationExpiresAt()).isEqualTo(o.authorizationExpiresAt());
      assertThat(rows.getFirst().reauthorizedAt()).isEqualTo(o.reauthorizedAt());
    }
    for (int i = 0; i < rows.size(); i++) {
      Payment t = rows.get(i);
      String suffix = i == 0 ? "" : "-" + (i + 1);
      String tref = ref + suffix;
      RouteTo route = route(o.merchantId(), o.amount().currencyCode(), t.method());
      assertThat(t.position()).isEqualTo(i + 1);
      assertThat(t.orderId()).isEqualTo(o.id());
      assertThat(t.providerReference()).isEqualTo(tref);
      assertThat(t.method()).as("method of %s", tref).isEqualTo(created.get(i).method());
      assertThat(t.amount()).as("amount of %s", tref).isEqualTo(created.get(i).amount());
      assertThat(new RouteTo(t.provider(), t.routingRule()))
          .as(
              "route of %s, %s %s of %s",
              tref, o.amount().currencyCode(), t.method(), o.merchantId())
          .isEqualTo(route);
      assertThat(List.of(t.authorizeKey(), t.captureKey(), t.reauthorizeKey()))
          .containsExactly(
              Keys.authorize(o.id()) + suffix,
              Keys.capture(o.id()) + suffix,
              Keys.reauthorize(o.id()) + suffix);
      PaymentProviderSimulator sim = sims.of(t.provider());
      PaymentProviderSimulator other = sims.other(t.provider());
      assertThat(other.paymentsFor(tref))
          .as("%s at the provider it wasn't routed to", tref)
          .isEmpty();
      assertThat(other.ledgerFor(tref))
          .as("%s at the provider it wasn't routed to", tref)
          .isEmpty();
      List<PaymentProviderSimulator.Payment> atProvider = sim.paymentsFor(tref);
      PaymentState expected;
      if (t.refundedMinor() > 0) {
        expected =
            t.refundedMinor() == t.capturedMinor()
                ? PaymentState.REFUNDED
                : PaymentState.PARTIALLY_REFUNDED;
      } else if (t.capturedMinor() > 0) {
        expected = PaymentState.CAPTURED;
      } else if (t.providerPaymentId() != null) {
        PaymentProviderSimulator.Payment own =
            atProvider.stream()
                .filter(p -> p.id().equals(t.providerPaymentId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("provider has no " + t.providerPaymentId()));
        expected =
            switch (own.status()) {
              case DECLINED -> PaymentState.DECLINED;
              case EXPIRED -> PaymentState.EXPIRED;
              case VOIDED -> PaymentState.VOIDED;
              default -> throw new AssertionError(tref + " ended holding " + own);
            };
      } else {
        assertThat(atProvider)
            .as("payments the tender %s never recorded", tref)
            .noneMatch(
                p ->
                    p.status() == PaymentProviderSimulator.Status.AUTHORIZED
                        || p.captured() > p.refunded());
        if (atProvider.stream()
            .anyMatch(p -> p.status() == PaymentProviderSimulator.Status.DECLINED)) {
          expected = PaymentState.DECLINED;
        } else if (atProvider.stream()
            .anyMatch(p -> p.status() == PaymentProviderSimulator.Status.EXPIRED)) {
          expected = PaymentState.EXPIRED;
        } else {
          expected = PaymentState.CANCELED;
        }
      }
      assertThat(t.state()).as("tender state of %s in %s", tref, o.state()).isEqualTo(expected);
      assertThat(t.state().isSettled()).as("tender of terminal %s", tref).isTrue();
    }
  }

  /**
   * One refund's shares: they add up to it, each on another of the order's tenders, made at that
   * tender's provider in the order the policy gives, and the refund ended as they did.
   */
  private static void checkShares(
      Refund r, Scenario sc, Map<UUID, Payment> tenders, Set<UUID> drained, Providers sims) {
    List<RefundAllocation> shares = r.allocations();
    String what = "shares of refund " + r.id() + " of " + r.orderId();
    assertThat(r.allocationPolicy()).as("policy of %s", r.id()).isEqualTo(sc.policy());
    assertThat(shares).as(what).isNotEmpty();
    assertThat(shares)
        .extracting(RefundAllocation::seq)
        .as(what)
        .isSorted()
        .doesNotHaveDuplicates();
    assertThat(shares).extracting(RefundAllocation::position).as(what).doesNotHaveDuplicates();
    assertThat(shares.stream().mapToLong(RefundAllocation::amountMinor).sum())
        .as(what)
        .isEqualTo(r.amountMinor());
    for (RefundAllocation a : shares) {
      Payment t = tenders.get(a.paymentId());
      assertThat(t).as("%s: tender of a share", what).isNotNull();
      assertThat(a.amountMinor()).as(what).isPositive();
      assertThat(List.of(a.position(), a.method(), a.provider()))
          .as(what)
          .containsExactly(t.position(), t.method(), t.provider());
      assertThat(a.providerPaymentId()).as(what).isEqualTo(t.providerPaymentId());
      assertThat(a.state()).as(what).isIn(RefundState.SUCCEEDED, RefundState.FAILED);
      List<PaymentProviderSimulator.Refund> made =
          a.providerPaymentId() == null
              ? List.of()
              : sims.of(a.provider()).refundsFor(a.providerPaymentId()).stream()
                  .filter(p -> p.reference().equals(r.id().toString()))
                  .toList();
      if (a.state() == RefundState.SUCCEEDED) {
        assertThat(made)
            .as("%s: provider refunds of the share on tender %d", what, a.position())
            .singleElement()
            .satisfies(
                p -> {
                  assertThat(p.id()).isEqualTo(a.providerRefundId());
                  assertThat(p.amount()).isEqualTo(a.amountMinor());
                });
      } else {
        assertThat(made).as("%s: refused share on tender %d", what, a.position()).isEmpty();
        assertThat(drained)
            .as("%s: a share is refused only by a tender refunded outside payflow", what)
            .contains(a.paymentId());
      }
    }
    // The order the policy makes shares in: last tender first, cards before the rest for
    // card_first.
    Comparator<RefundAllocation> lastFirst =
        Comparator.comparingInt(RefundAllocation::position).reversed();
    Comparator<RefundAllocation> policyOrder =
        sc.policy() == AllocationPolicy.CARD_FIRST
            ? Comparator.<RefundAllocation>comparingInt(
                    a -> a.method().startsWith("pm_card") ? 0 : 1)
                .thenComparing(lastFirst)
            : lastFirst;
    assertThat(shares).as("%s, made by %s", what, sc.policy()).isSortedAccordingTo(policyOrder);
    long returned =
        shares.stream()
            .filter(a -> a.state() == RefundState.SUCCEEDED)
            .mapToLong(RefundAllocation::amountMinor)
            .sum();
    RefundState expected =
        returned == r.amountMinor()
            ? RefundState.SUCCEEDED
            : returned == 0 ? RefundState.FAILED : RefundState.PARTIALLY_FAILED;
    assertThat(r.state()).as("%s: %s", what, shares).isEqualTo(expected);
    assertThat(r.returnedMinor()).as(what).isEqualTo(returned);
    assertThat(r.providerRefundId())
        .as(what)
        .isEqualTo(
            shares.stream()
                .filter(a -> a.state() == RefundState.SUCCEEDED)
                .map(RefundAllocation::providerRefundId)
                .findFirst()
                .orElse(null));
  }

  private static void checkInvariants(
      JdbcClient jdbc,
      OrderRepository repo,
      RefundRepository refunds,
      Scenario sc,
      List<Order> orders,
      Providers sims,
      InventorySimulator inventory,
      ShippingSimulator shipping) {
    PaymentRepository tenders = new PaymentRepository(jdbc);
    // What each provider's ledger should net to, from the tenders routed to it.
    Map<String, Long> heldAt = new HashMap<>();
    Map<String, Set<String>> referencesAt = new HashMap<>();
    for (int i = 0; i < orders.size(); i++) {
      Order o = repo.findById(orders.get(i).id()).orElseThrow();
      String ref = o.id().toString();
      List<Payment> rows = tenders.forOrder(o.id());
      checkTenders(o, sc.orders().get(i), rows, sims);
      long captured = 0;
      long refunded = 0;
      List<PaymentProviderSimulator.Payment> ps = new ArrayList<>();
      Set<UUID> drained = new HashSet<>();
      for (Payment t : rows) {
        PaymentProviderSimulator sim = sims.of(t.provider());
        String tref = t.providerReference();
        List<PaymentProviderSimulator.Payment> own = sim.paymentsFor(tref);
        ps.addAll(own);
        List<PaymentProviderSimulator.LedgerEntry> ledger = sim.ledgerFor(tref);
        assertThat(ledger.stream().filter(e -> e.operation().equals("authorize")).count())
            .as("authorizations for %s", tref)
            .isLessThanOrEqualTo(1);
        assertThat(ledger.stream().filter(e -> e.operation().equals("capture")).count())
            .as("captures for %s", tref)
            .isLessThanOrEqualTo(1);
        long oob = outOfBand(sims, t);
        if (oob > 0) {
          drained.add(t.id());
        }
        long tCaptured = own.stream().mapToLong(PaymentProviderSimulator.Payment::captured).sum();
        long tRefunded =
            own.stream().mapToLong(PaymentProviderSimulator.Payment::refunded).sum() - oob;
        assertThat(t.capturedMinor())
            .as("recorded capture of %s matches provider", tref)
            .isEqualTo(tCaptured);
        assertThat(t.refundedMinor())
            .as("recorded refund of %s matches provider", tref)
            .isEqualTo(tRefunded);
        captured += tCaptured;
        refunded += tRefunded;
        heldAt.merge(t.provider(), t.capturedMinor() - t.refundedMinor() - oob, Long::sum);
        referencesAt.computeIfAbsent(t.provider(), k -> new HashSet<>()).add(tref);
      }
      long amount = o.amount().minorUnits();
      var shipment = shipping.shipment(ref);

      assertThat(o.state().isTerminal()).as("%s ended in %s", ref, o.state()).isTrue();
      assertThat(o.capturedMinor()).as("recorded capture matches provider").isEqualTo(captured);
      assertThat(o.refundedMinor()).as("recorded refund matches provider").isEqualTo(refunded);
      List<Refund> refundRows = refunds.listForOrder(o.id());
      assertThat(refundRows).as("refunds of %s settled", ref).allMatch(r -> r.state().isTerminal());
      if (!refundRows.isEmpty()) {
        // Only completed orders take refund rows, so their payments saw no reversal: every refund
        // a provider holds for them is a share of one of their refunds, or was made outside.
        Map<UUID, Payment> byId = rows.stream().collect(Collectors.toMap(Payment::id, t -> t));
        for (Refund r : refundRows) {
          checkShares(r, sc, byId, drained, sims);
        }
        for (Payment t : rows) {
          List<RefundAllocation> on =
              refundRows.stream()
                  .flatMap(r -> r.allocations().stream())
                  .filter(a -> a.paymentId().equals(t.id()))
                  .toList();
          List<RefundAllocation> succeeded =
              on.stream().filter(a -> a.state() == RefundState.SUCCEEDED).toList();
          assertThat(
                  on.stream().mapToLong(RefundAllocation::amountMinor).sum()
                      - on.stream()
                          .filter(a -> a.state() == RefundState.FAILED)
                          .mapToLong(RefundAllocation::amountMinor)
                          .sum())
              .as("shares promised to %s within its capture", t.providerReference())
              .isLessThanOrEqualTo(t.capturedMinor());
          assertThat(succeeded.stream().mapToLong(RefundAllocation::amountMinor).sum())
              .as("succeeded shares of %s are its refunded total", t.providerReference())
              .isEqualTo(t.refundedMinor());
          PaymentProviderSimulator sim = sims.of(t.provider());
          List<PaymentProviderSimulator.Refund> atProvider =
              t.providerPaymentId() == null
                  ? List.of()
                  : sim.refundsFor(t.providerPaymentId()).stream()
                      .filter(p -> !p.reference().startsWith(OUT_OF_BAND))
                      .toList();
          assertThat(atProvider)
              .extracting(PaymentProviderSimulator.Refund::id)
              .as(
                  "provider refunds of %s are exactly its succeeded shares, once each",
                  t.providerReference())
              .containsExactlyInAnyOrderElementsOf(
                  succeeded.stream().map(RefundAllocation::providerRefundId).toList());
          List<Long> expectedLedger =
              new ArrayList<>(succeeded.stream().map(RefundAllocation::amountMinor).toList());
          if (t.providerPaymentId() != null) {
            sim.refundsFor(t.providerPaymentId()).stream()
                .filter(p -> p.reference().startsWith(OUT_OF_BAND))
                .forEach(p -> expectedLedger.add(p.amount()));
          }
          assertThat(
                  sim.ledgerFor(t.providerReference()).stream()
                      .filter(e -> e.operation().equals("refund"))
                      .map(PaymentProviderSimulator.LedgerEntry::amount)
                      .toList())
              .as(
                  "ledger refunds of %s are its succeeded shares and those made outside",
                  t.providerReference())
              .containsExactlyInAnyOrderElementsOf(expectedLedger);
        }
        assertThat(refundRows.stream().mapToLong(Refund::returnedMinor).sum())
            .as("what the refunds of %s returned is its refunded total", ref)
            .isEqualTo(o.refundedMinor());

        String reservation = o.reservationId() != null ? o.reservationId() : ref;
        // A refund that partly failed still took its goods back.
        List<Refund> lineRefunds =
            refundRows.stream()
                .filter(r -> !r.lines().isEmpty() && r.state() != RefundState.FAILED)
                .toList();
        assertThat(inventory.restocksOf(reservation))
            .extracting(InventorySimulator.Restock::id)
            .as("restocks of %s are exactly its line refunds that returned money, once each", ref)
            .containsExactlyInAnyOrderElementsOf(
                lineRefunds.stream().map(r -> r.id().toString()).toList());
        for (InventorySimulator.Restock x : inventory.restocksOf(reservation)) {
          Refund r =
              lineRefunds.stream()
                  .filter(l -> l.id().toString().equals(x.id()))
                  .findFirst()
                  .orElseThrow();
          assertThat(x.lines())
              .as("restock %s returned its refund's lines", x.id())
              .containsExactlyElementsOf(
                  r.lines().stream()
                      .map(l -> new InventorySimulator.Line(l.sku(), l.quantity()))
                      .toList());
        }
        // Each line refund holds the units it recorded: as many of each sku as it names, none
        // held by another, each at what the order paid for it (#85). While no line refund has
        // failed they are the first units of each sku, whatever order the refunds won the lock in.
        Map<String, Set<Integer>> held = new HashMap<>();
        for (Refund r : lineRefunds) {
          Map<String, List<Integer>> units = refunds.lineUnits(r.id());
          assertThat(units.keySet())
              .as("skus refund %s of %s holds", r.id(), ref)
              .containsExactlyInAnyOrderElementsOf(
                  r.lines().stream().map(RefundLine::sku).toList());
          long cost = 0;
          for (RefundLine l : r.lines()) {
            List<Integer> mine = units.get(l.sku());
            assertThat(mine).as("units of %s on refund %s", l.sku(), r.id()).hasSize(l.quantity());
            for (int u : mine) {
              assertThat(held.computeIfAbsent(l.sku(), k -> new HashSet<>()).add(u))
                  .as("unit %d of %s of %s held by two refunds", u, l.sku(), ref)
                  .isTrue();
              cost += unitPrice(o, l.sku(), u);
            }
          }
          assertThat(r.amountMinor())
              .as("refund %s of %s costs its units", r.id(), ref)
              .isEqualTo(cost);
        }
        boolean anyLineRefundFailed =
            refundRows.stream()
                .anyMatch(r -> !r.lines().isEmpty() && r.state() == RefundState.FAILED);
        if (!anyLineRefundFailed) {
          held.forEach(
              (sku, units) ->
                  assertThat(units)
                      .as("units of %s held by the refunds of %s", sku, ref)
                      .containsExactlyInAnyOrderElementsOf(
                          IntStream.range(0, units.size()).boxed().toList()));
        }
      }
      // Whatever crashed, each refund has exactly one refund.created and then exactly one
      // refund.succeeded or refund.failed in the order's stream, with its amount, and every
      // refund that returned money is followed at once by the order change it made.
      List<String> stream =
          jdbc.sql(
                  """
                  SELECT event_type || ':' || coalesce(payload->'refund'->>'id', '')
                      || ':' || coalesce(payload->'refund'->>'amount', '')
                  FROM outbox WHERE aggregate_id = :id ORDER BY aggregate_seq
                  """)
              .param("id", o.id())
              .query(String.class)
              .list();
      for (Refund r : refundRows) {
        String tail = ":" + r.id() + ":" + r.amountMinor();
        String end = r.state() == RefundState.SUCCEEDED ? "refund.succeeded" : "refund.failed";
        assertThat(stream)
            .filteredOn(e -> e.startsWith("refund.") && e.contains(r.id().toString()))
            .as("events of refund %s of %s", r.id(), ref)
            .containsExactly("refund.created" + tail, end + tail);
        int at = stream.indexOf(end + tail);
        if (r.returnedMinor() > 0) {
          assertThat(at + 1)
              .as("an order change follows %s of %s: %s", stream.get(at), ref, stream)
              .isLessThan(stream.size());
          assertThat(stream.get(at + 1))
              .as("order change after %s of %s", stream.get(at), ref)
              .matches("order\\.(partially_refunded|refunded)::");
        } else if (at + 1 < stream.size()) {
          assertThat(stream.get(at + 1))
              .as("nothing returned by %s of %s", stream.get(at), ref)
              .doesNotMatch("order\\.(partially_refunded|refunded)::");
        }
      }
      assertThat(stream)
          .filteredOn(e -> e.startsWith("refund."))
          .as("refund events of %s name one of its refunds", ref)
          .hasSize(2 * refundRows.size());
      switch (o.state()) {
        case COMPLETED -> {
          assertThat(captured - refunded)
              .as("completed %s charged its amount", ref)
              .isEqualTo(amount);
          assertThat(rows)
              .as("tenders of completed %s", ref)
              .allMatch(t -> t.capturedMinor() == t.amount().minorUnits());
          assertThat(shipment)
              .get()
              .extracting(ShippingSimulator.Shipment::status)
              .isEqualTo(ShippingSimulator.Status.LABEL_CREATED);
          assertThat(inventory.reservation(ref)).as("shipped goods stay held").isPresent();
        }
        case PARTIALLY_REFUNDED -> {
          assertThat(captured).isEqualTo(amount);
          assertThat(refunded).as("part of %s refunded", ref).isBetween(1L, amount - 1);
          assertThat(shipment)
              .get()
              .extracting(ShippingSimulator.Shipment::status)
              .isEqualTo(ShippingSimulator.Status.LABEL_CREATED);
          assertThat(inventory.reservation(ref)).isPresent();
        }
        case REFUNDED -> {
          assertThat(captured).isEqualTo(amount);
          assertThat(refunded).isEqualTo(amount);
          assertThat(inventory.reservation(ref)).isPresent();
        }
        case FAILED, CANCELLED -> {
          assertThat(captured - refunded).as("%s %s kept money", o.state(), ref).isZero();
          assertThat(ps)
              .as("no hold left open for %s", ref)
              .noneMatch(p -> p.status() == PaymentProviderSimulator.Status.AUTHORIZED);
          assertThat(inventory.reservation(ref)).as("stock released for %s", ref).isEmpty();
          shipment.ifPresent(
              s ->
                  assertThat(s.status())
                      .as("shipment cancelled for %s", ref)
                      .isEqualTo(ShippingSimulator.Status.CANCELLED));
        }
        default -> throw new AssertionError("not terminal: " + o.state());
      }
      List<String> states =
          jdbc.sql(
                  """
                  SELECT payload->>'state' FROM outbox
                  WHERE aggregate_id = :id ORDER BY aggregate_seq
                  """)
              .param("id", o.id())
              .query(String.class)
              .list();
      OrderState prev = OrderState.valueOf(states.get(0));
      assertThat(prev).isEqualTo(OrderState.PENDING);
      for (String s : states.subList(1, states.size())) {
        OrderState next = OrderState.valueOf(s);
        assertThat(next == prev || prev.canTransitionTo(next))
            .as("event path %s for %s", states, ref)
            .isTrue();
        prev = next;
      }
      assertThat(prev).isEqualTo(o.state());
    }
    // Each provider's books balance on their own: everything in its ledger belongs to a tender
    // routed to it, and what it captured less what it refunded is what those tenders hold, less
    // what was refunded there outside payflow.
    for (String name : List.of(PaymentProviders.PRIMARY, PaymentProviders.SECONDARY)) {
      PaymentProviderSimulator sim = sims.of(name);
      Set<String> refs = referencesAt.getOrDefault(name, Set.of());
      assertThat(sim.ledger())
          .extracting(PaymentProviderSimulator.LedgerEntry::reference)
          .as("%s ledger belongs to tenders routed there", name)
          .allMatch(refs::contains);
      assertThat(sim.payments())
          .extracting(PaymentProviderSimulator.Payment::reference)
          .as("%s payments belong to tenders routed there", name)
          .allMatch(refs::contains);
      long net = 0;
      for (PaymentProviderSimulator.LedgerEntry e : sim.ledger()) {
        net +=
            switch (e.operation()) {
              case "capture" -> e.amount();
              case "refund" -> -e.amount();
              default -> 0;
            };
      }
      assertThat(net).as("%s ledger balances", name).isEqualTo(heldAt.getOrDefault(name, 0L));
    }
    for (String sku : List.of("sku-a", "sku-b", "sku-scarce")) {
      assertThat(inventory.stock(sku) + inventory.heldFor(sku))
          .as("stock of %s balances", sku)
          .isEqualTo(inventory.initialStock(sku));
      long kept = 0;
      for (Order created : orders) {
        Order o = repo.findById(created.id()).orElseThrow();
        if (o.state() != OrderState.FAILED && o.state() != OrderState.CANCELLED) {
          kept +=
              bought(o, sku) - refundedUnits(refunds.listForOrder(o.id())).getOrDefault(sku, 0L);
        }
      }
      assertThat(inventory.heldFor(sku))
          .as("held %s is what shipped orders bought less what refunds returned", sku)
          .isEqualTo(kept);
    }
  }
}
