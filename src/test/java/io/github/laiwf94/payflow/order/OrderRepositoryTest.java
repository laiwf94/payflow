package io.github.laiwf94.payflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.saga.SagaStep;
import io.github.laiwf94.payflow.support.Db;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class OrderRepositoryTest {

  private static final Duration LEASE = Duration.ofSeconds(30);

  @Autowired JdbcClient jdbc;
  @Autowired OrderRepository repo;
  @Autowired TransactionTemplate transactions;

  private final Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

  @BeforeEach
  void clean() {
    Db.truncateAll(jdbc);
  }

  @Test
  void roundTripsEveryField() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    assertThat(repo.findById(o.id())).contains(o);
    assertThat(repo.findForMerchant("acme", o.id())).contains(o);
    assertThat(repo.findForMerchant("globex", o.id())).isEmpty();
    assertThat(repo.findById(UUID.randomUUID())).isEmpty();
  }

  @Test
  void listsNewestFirstAfterAPositionWithFilters() {
    Order a = Orders.pending("acme", now);
    Order b = Orders.pending("acme", now.plusSeconds(1));
    Order c = Orders.pending("acme", now.plusSeconds(2));
    repo.insert(a);
    repo.insert(b);
    repo.insert(c);
    repo.insert(Orders.pending("globex", now.plusSeconds(3)));

    assertThat(repo.list("acme", OrderFilter.ALL, null, 10))
        .extracting(Order::id)
        .containsExactly(c.id(), b.id(), a.id());
    assertThat(repo.list("acme", OrderFilter.ALL, OrderPosition.of(c), 1))
        .extracting(Order::id)
        .containsExactly(b.id());
    assertThat(
            repo.list(
                "acme",
                new OrderFilter(Set.of(OrderState.PENDING), now, now.plusSeconds(2), "EUR", null),
                null,
                10))
        .extracting(Order::id)
        .containsExactly(b.id(), a.id());
    assertThat(
            repo.list(
                "acme",
                new OrderFilter(Set.of(OrderState.FAILED), null, null, null, null),
                null,
                10))
        .isEmpty();
    assertThatThrownBy(() -> repo.list("acme", OrderFilter.ALL, null, 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * The cursor condition must be an index condition, or a deep page reads every newer order first.
   * Sequential scans are switched off because the planner would rightly prefer one on a tiny table.
   */
  @Test
  void aPageAfterACursorIsAnIndexRangeScan() {
    for (int i = 0; i < 50; i++) {
      repo.insert(Orders.pending("acme", now.plusSeconds(i)));
    }
    jdbc.sql("ANALYZE orders").update();
    String plan =
        transactions.execute(
            tx -> {
              jdbc.sql("SET LOCAL enable_seqscan = off").update();
              jdbc.sql("SET LOCAL enable_bitmapscan = off").update();
              return String.join(
                  "\n",
                  jdbc.sql(
                          """
                          EXPLAIN SELECT * FROM orders WHERE merchant_id = :merchant
                            AND (created_at, id) < (:afterCreated, :afterId)
                          ORDER BY created_at DESC, id DESC LIMIT 21
                          """)
                      .param("merchant", "acme")
                      .param("afterCreated", OrderRepository.ts(now.plusSeconds(25)))
                      .param("afterId", UUID.randomUUID())
                      .query(String.class)
                      .list());
            });
    assertThat(plan)
        .contains("Index Scan Backward using orders_merchant_created_id")
        .containsPattern("Index Cond: .*ROW\\(created_at, id\\) <")
        .doesNotContain("Sort");
  }

  /**
   * With archived orders, a page reads each table with an index range scan, newest first, that
   * stops after the page: neither table is sorted, and neither is read past {@code limit} rows.
   */
  @Test
  void aPageReadsBothTablesAsOneMergedIndexScan() {
    for (int i = 0; i < 50; i++) {
      repo.insert(Orders.pending("acme", now.plusSeconds(i)));
    }
    jdbc.sql(
            """
            INSERT INTO orders_archive (id, merchant_id, state, previous_state, amount_minor,
                currency, items, shipping_address, payment_method, step_started_at,
                correlation_id, created_at, updated_at, captured_minor)
            SELECT gen_random_uuid(), 'acme', 'COMPLETED', 'PAYMENT_CAPTURED', 100, 'EUR', '[]',
                '{"country": "NL"}', 'pm_card_ok', now(), 'c',
                CAST(:start AS timestamptz) + g * interval '1 second', now(), 100
            FROM generate_series(0, 49) g
            """)
        .param("start", OrderRepository.ts(now.minusSeconds(25)))
        .update();
    jdbc.sql("ANALYZE orders").update();
    jdbc.sql("ANALYZE orders_archive").update();
    String plan =
        transactions.execute(
            tx -> {
              jdbc.sql("SET LOCAL enable_seqscan = off").update();
              jdbc.sql("SET LOCAL enable_bitmapscan = off").update();
              return String.join(
                  "\n",
                  jdbc.sql(
                          "EXPLAIN "
                              + OrderRepository.listQuery(
                                  " WHERE merchant_id = :merchant"
                                      + " AND (created_at, id) < (:afterCreated, :afterId)"))
                      .param("merchant", "acme")
                      .param("afterCreated", OrderRepository.ts(now.plusSeconds(25)))
                      .param("afterId", UUID.randomUUID())
                      .param("limit", 21)
                      .query(String.class)
                      .list());
            });
    assertThat(plan)
        .containsPattern(
            "Limit .*\\n +-> +Index Scan Backward using orders_merchant_created_id on orders ")
        .containsPattern(
            "Limit .*\\n +-> +Index Scan Backward using orders_archive_merchant_created_id");
    assertThat(plan.lines().filter(l -> l.matches(".*Index Cond: .*ROW\\(created_at, id\\) <.*")))
        .hasSize(2);

    List<Order> page = repo.list("acme", OrderFilter.ALL, null, 100);
    assertThat(page).hasSize(100);
    assertThat(page)
        .extracting(Order::createdAt)
        .isSortedAccordingTo(java.util.Comparator.reverseOrder());
  }

  @Test
  void claimsOnlyDueAndUnleasedOrders() {
    Order due = Orders.pending("acme", now);
    Order later = Orders.pending("acme", now.plusSeconds(10));
    repo.insert(due);
    repo.insert(later);

    List<Claim> first = repo.claimDue(now, LEASE, 10);
    assertThat(first).extracting(c -> c.order().id()).containsExactly(due.id());
    assertThat(first.get(0).recovered()).isFalse();
    assertThat(repo.claimDue(now, LEASE, 10)).as("lease still held").isEmpty();
    assertThat(repo.claimDue(now.plusSeconds(11), LEASE, 10))
        .as("later order is due, first lease still held")
        .extracting(c -> c.order().id())
        .containsExactly(later.id());
  }

  /**
   * The step version fence for a rolling upgrade: an order a newer release has driven is left to
   * that release, an order an older release inserted (column default) is taken and stamped with
   * this build's version, and a write never lowers a newer stamp.
   */
  @Test
  void claimsOnlyOrdersAtOrBelowThisBuildsStepVersionAndStampsItsOwn() {
    Order mine = Orders.pending("acme", now);
    Order newer = Orders.pending("acme", now.minusSeconds(5));
    Order older = Orders.pending("globex", now);
    repo.insert(mine);
    repo.insert(newer);
    repo.insert(older);
    assertThat(stepVersion(mine.id())).isEqualTo(SagaStep.VERSION);
    setStepVersion(newer.id(), SagaStep.VERSION + 1);
    // What a release from before the column leaves: the default.
    jdbc.sql("UPDATE orders SET step_version = DEFAULT WHERE id = :id")
        .param("id", older.id())
        .update();

    List<Claim> claimed = repo.claimDue(now.plusSeconds(1), LEASE, 10, 1_000, Map.of());
    assertThat(claimed)
        .extracting(c -> c.order().id())
        .containsExactlyInAnyOrder(mine.id(), older.id());
    for (Claim c : claimed) {
      StateChange change =
          StateChange.to(OrderState.INVENTORY_RESERVED)
              .stepStartedAt(now)
              .nextAttemptAt(now)
              .reservationId("r")
              .build();
      assertThat(repo.update(c.order().id(), c.leaseToken(), OrderState.PENDING, change, now))
          .isPresent();
      assertThat(stepVersion(c.order().id())).isEqualTo(SagaStep.VERSION);
    }

    assertThat(repo.claimDue(now.plus(LEASE).plusSeconds(2), LEASE, 10))
        .as("the others are due again, the newer one still never offered")
        .extracting(c -> c.order().id())
        .containsExactlyInAnyOrder(mine.id(), older.id());

    // A worker can't hold a newer order through a claim, but a write still keeps the higher stamp.
    UUID token = UUID.randomUUID();
    jdbc.sql("UPDATE orders SET lease_token = :t, lease_until = :until WHERE id = :id")
        .param("t", token)
        .param("until", OrderRepository.ts(now.plus(LEASE)))
        .param("id", newer.id())
        .update();
    StateChange change =
        StateChange.to(OrderState.INVENTORY_RESERVED)
            .stepStartedAt(now)
            .nextAttemptAt(now)
            .reservationId("r")
            .build();
    assertThat(repo.update(newer.id(), token, OrderState.PENDING, change, now)).isPresent();
    assertThat(stepVersion(newer.id())).isEqualTo(SagaStep.VERSION + 1);

    assertThatThrownBy(() -> setStepVersion(mine.id(), 0))
        .hasMessageContaining("orders_step_version");
  }

  private int stepVersion(UUID id) {
    return jdbc.sql("SELECT step_version FROM orders WHERE id = :id")
        .param("id", id)
        .query(Integer.class)
        .single();
  }

  private void setStepVersion(UUID id, int version) {
    jdbc.sql("UPDATE orders SET step_version = :v WHERE id = :id")
        .param("v", version)
        .param("id", id)
        .update();
  }

  @Test
  void anExpiredLeaseIsTakenOverAndMarkedRecovered() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    Claim first = repo.claimDue(now, LEASE, 1).get(0);
    Claim second = repo.claimDue(now.plus(LEASE).plusMillis(1), LEASE, 1).get(0);
    assertThat(second.recovered()).isTrue();
    assertThat(second.leaseToken()).isNotEqualTo(first.leaseToken());

    StateChange change =
        StateChange.to(OrderState.INVENTORY_RESERVED)
            .stepStartedAt(now)
            .nextAttemptAt(now)
            .reservationId("res-1")
            .build();
    assertThat(repo.update(o.id(), first.leaseToken(), OrderState.PENDING, change, now))
        .as("the old owner is fenced out")
        .isEmpty();
    assertThat(repo.update(o.id(), second.leaseToken(), OrderState.PENDING, change, now))
        .get()
        .satisfies(
            u -> {
              assertThat(u.state()).isEqualTo(OrderState.INVENTORY_RESERVED);
              assertThat(u.reservationId()).isEqualTo("res-1");
              assertThat(u.version()).isEqualTo(1);
            });
  }

  @Test
  void anAbandonedLeaseIsFencedAndRecoveredAtOnce() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    Claim c = repo.claimDue(now, LEASE, 1).get(0);
    assertThat(repo.abandon(o.id(), UUID.randomUUID())).as("not our lease").isFalse();
    assertThat(repo.abandon(o.id(), c.leaseToken())).isTrue();
    assertThat(repo.abandon(o.id(), c.leaseToken())).as("token was replaced").isFalse();
    StateChange change =
        StateChange.to(OrderState.INVENTORY_RESERVED)
            .stepStartedAt(now)
            .nextAttemptAt(now)
            .reservationId("r")
            .build();
    assertThat(repo.update(o.id(), c.leaseToken(), OrderState.PENDING, change, now))
        .as("a late write from the abandoned step")
        .isEmpty();
    // Claimable at once, not after the lease runs out, and marked as a recovery.
    Claim next = repo.claimDue(now, LEASE, 1).get(0);
    assertThat(next.recovered()).isTrue();
    assertThat(next.order().state()).isEqualTo(OrderState.PENDING);
  }

  @Test
  void releasedLeasesAreNotRecoveries() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    Claim c = repo.claimDue(now, LEASE, 1).get(0);
    assertThat(repo.release(o.id(), c.leaseToken())).isTrue();
    assertThat(repo.release(o.id(), c.leaseToken())).isFalse();
    assertThat(repo.claimDue(now, LEASE, 1).get(0).recovered()).isFalse();
  }

  @Test
  void updateIsFencedByExpectedState() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    Claim c = repo.claimDue(now, LEASE, 1).get(0);
    StateChange change =
        StateChange.to(OrderState.PAYMENT_AUTHORIZED).stepStartedAt(now).nextAttemptAt(now).build();
    assertThat(repo.update(o.id(), c.leaseToken(), OrderState.INVENTORY_RESERVED, change, now))
        .isEmpty();
  }

  @Test
  void keepingTheLeaseExtendsItAndReleasingClearsIt() {
    Order o = Orders.pending("acme", now);
    repo.insert(o);
    Claim c = repo.claimDue(now, LEASE, 1).get(0);
    Instant until = now.plusSeconds(90);
    repo.update(
        o.id(),
        c.leaseToken(),
        OrderState.PENDING,
        StateChange.to(OrderState.INVENTORY_RESERVED)
            .stepStartedAt(now)
            .nextAttemptAt(now)
            .keepLeaseUntil(until)
            .build(),
        now);
    assertThat(repo.claimDue(now.plusSeconds(60), LEASE, 1)).isEmpty();
    Order retried =
        repo.update(
                o.id(),
                c.leaseToken(),
                OrderState.INVENTORY_RESERVED,
                StateChange.to(OrderState.INVENTORY_RESERVED)
                    .attempt(1)
                    .nextAttemptAt(now.plusSeconds(5))
                    .build(),
                now)
            .orElseThrow();
    assertThat(retried.attempt()).isEqualTo(1);
    assertThat(retried.stepStartedAt()).as("kept when not given").isEqualTo(now);
    assertThat(repo.claimDue(now.plusSeconds(5), LEASE, 1)).hasSize(1);
  }

  @Test
  void terminalChangesMustNotScheduleAndOthersMust() {
    UUID id = UUID.randomUUID();
    UUID token = UUID.randomUUID();
    assertThatThrownBy(
            () ->
                repo.update(
                    id,
                    token,
                    OrderState.RELEASING_INVENTORY,
                    StateChange.to(OrderState.FAILED).nextAttemptAt(now).build(),
                    now))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                repo.update(
                    id,
                    token,
                    OrderState.PENDING,
                    StateChange.to(OrderState.INVENTORY_RESERVED).build(),
                    now))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /** Live orders no claimer has leased yet. */
  private long unleased() {
    return jdbc.sql(
            "SELECT count(*) FROM orders WHERE next_attempt_at IS NOT NULL AND lease_token IS NULL")
        .query(Long.class)
        .single();
  }

  private List<Order> insertDue(String merchant, int n, Instant from) {
    List<Order> orders = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      Order o = Orders.pending(merchant, from.minusMillis(n - i));
      repo.insert(o);
      orders.add(o);
    }
    return orders;
  }

  private static Map<String, Long> byMerchant(List<Claim> claims) {
    return claims.stream()
        .collect(Collectors.groupingBy(c -> c.order().merchantId(), Collectors.counting()));
  }

  @Test
  void aBacklogAtOneMerchantTakesTurnsWithTheOthers() {
    // acme's 100 orders are all older than anything globex or initech has waiting.
    List<Order> acme = insertDue("acme", 100, now.minusSeconds(60));
    List<Order> globex = insertDue("globex", 3, now.minusSeconds(1));
    List<Order> initech = insertDue("initech", 1, now);

    List<Claim> batch = repo.claimDue(now, LEASE, 10, 1_000, Map.of());

    assertThat(byMerchant(batch))
        .containsExactlyInAnyOrderEntriesOf(Map.of("acme", 6L, "globex", 3L, "initech", 1L));
    assertThat(batch)
        .extracting(c -> c.order().id())
        .as("each merchant's oldest first")
        .containsAll(acme.subList(0, 6).stream().map(Order::id).toList())
        .containsAll(globex.stream().map(Order::id).toList())
        .contains(initech.getFirst().id());
    assertThat(repo.claimDue(now, LEASE, 10, 1_000, Map.of()))
        .as("only acme has orders left")
        .extracting(c -> c.order().id())
        .containsExactlyInAnyOrderElementsOf(acme.subList(6, 16).stream().map(Order::id).toList());
  }

  @Test
  void theMerchantsWithFewestInFlightGoFirst() {
    insertDue("acme", 20, now.minusSeconds(60));
    insertDue("globex", 20, now);

    // acme already has 5 running, so globex's first 5 slots come before acme's first.
    assertThat(byMerchant(repo.claimDue(now, LEASE, 5, 1_000, Map.of("acme", 5))))
        .containsExactlyEntriesOf(Map.of("globex", 5L));
    // Now both have 5 running: they alternate.
    assertThat(byMerchant(repo.claimDue(now, LEASE, 6, 1_000, Map.of("acme", 5, "globex", 5))))
        .containsExactlyInAnyOrderEntriesOf(Map.of("acme", 3L, "globex", 3L));
  }

  @Test
  void noMerchantIsGivenMoreThanItsCap() {
    insertDue("acme", 50, now.minusSeconds(60));
    insertDue("globex", 2, now);

    assertThat(byMerchant(repo.claimDue(now, LEASE, 64, 4, Map.of("acme", 2, "initech", 9))))
        .as("acme has 2 of its 4 running")
        .containsExactlyInAnyOrderEntriesOf(Map.of("acme", 2L, "globex", 2L));
    assertThat(repo.claimDue(now, LEASE, 64, 4, Map.of("acme", 4)))
        .as("acme is at its cap and globex has nothing left")
        .isEmpty();
    assertThat(repo.claimDue(now, LEASE, 64, 4, Map.of("acme", 7)))
        .as("over the cap counts as at it")
        .isEmpty();
    assertThat(byMerchant(repo.claimDue(now, LEASE, 64, 4, Map.of())))
        .containsExactlyEntriesOf(Map.of("acme", 4L));
    assertThatThrownBy(() -> repo.claimDue(now, LEASE, 1, 0, Map.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> repo.claimDue(now, LEASE, 0, 1, Map.of()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void ordersThatAreLeasedNotDueOrFinishedAreNotOffered() {
    Order leased = Orders.pending("acme", now.minusSeconds(3));
    Order later = Orders.pending("acme", now.plusSeconds(10));
    repo.insert(leased);
    repo.insert(later);
    repo.claimDue(now, LEASE, 1, 1_000, Map.of());
    // A merchant with nothing due must not hide the merchants after it.
    repo.insert(Orders.pending("aaa", now.plusSeconds(3_600)));
    Order waiting = Orders.pending("zeta", now);
    repo.insert(waiting);

    assertThat(repo.claimDue(now, LEASE, 10, 1_000, Map.of()))
        .extracting(c -> c.order().id())
        .containsExactly(waiting.id());
    assertThat(repo.claimDue(now.plus(LEASE).plusSeconds(1), LEASE, 10, 1_000, Map.of()))
        .as("the leases ran out and the later order is due")
        .extracting(c -> c.order().id())
        .containsExactlyInAnyOrder(leased.id(), later.id(), waiting.id());
  }

  /**
   * Walking the merchants and reading each one's due orders must be index probes, and locking the
   * chosen ones a lookup by id, so a poll costs the same whether a merchant has a hundred orders
   * waiting or a hundred thousand.
   */
  @Test
  void theClaimWalksTheMerchantDueIndex() {
    // Copies of one order, so the planner sees a backlog worth avoiding.
    Order template = Orders.pending("acme", now.minusSeconds(60));
    repo.insert(template);
    jdbc.sql(
            """
            INSERT INTO orders
            SELECT (jsonb_populate_record(o, jsonb_build_object(
                'id', gen_random_uuid(), 'correlation_id', gen_random_uuid()::text,
                'merchant_reference', NULL,
                'merchant_id', CASE WHEN g % 100 = 0 THEN 'globex' ELSE 'acme' END))).*
            FROM orders o, generate_series(1, 20000) g
            """)
        .update();
    jdbc.sql("ANALYZE orders").update();
    String plan =
        transactions.execute(
            tx -> {
              jdbc.sql("SET LOCAL enable_seqscan = off").update();
              jdbc.sql("SET LOCAL enable_bitmapscan = off").update();
              return String.join(
                  "\n",
                  jdbc.sql("EXPLAIN " + OrderRepository.CLAIM_DUE)
                      .param("now", OrderRepository.ts(now))
                      .param("leaseUntil", OrderRepository.ts(now.plus(LEASE)))
                      .param("limit", 64)
                      .param("cap", 48)
                      .param("offer", 128)
                      .param("merchants", new String[] {"acme"})
                      .param("counts", new Integer[] {3})
                      .param("stepVersion", SagaStep.VERSION)
                      .query(String.class)
                      .list());
            });
    assertThat(plan)
        .contains("Recursive Union")
        .containsPattern("Index (Only )?Scan using orders_merchant_due on orders o")
        .containsPattern(
            "Index Cond: \\(\\(merchant_id = m(_\\d+)?\\.merchant_id\\) AND \\(next_attempt_at <=")
        .containsPattern("Index Scan using orders_pkey on orders o_\\d+")
        .doesNotContain("Seq Scan")
        .doesNotContainPattern("Index Cond: \\(next_attempt_at <=");
  }

  @Test
  void concurrentClaimersSharingByMerchantNeverShareAnOrderAndRespectTheCap() throws Exception {
    insertDue("acme", 150, now.minusSeconds(60));
    insertDue("globex", 50, now);
    ExecutorService pool = Executors.newFixedThreadPool(8);
    try {
      // A claim can come back empty while orders are left: SKIP LOCKED passes over candidates
      // the other claimers are locking. So a claimer stops only once it has been idle and no
      // order is left unleased; the deadline turns a claim that really misses orders into a
      // failure rather than a hang. Eight claimers can hold 240 of acme's 150 within the cap.
      long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      List<Callable<List<Claim>>> tasks = new ArrayList<>();
      for (int t = 0; t < 8; t++) {
        tasks.add(
            () -> {
              List<Claim> mine = new ArrayList<>();
              int idle = 0;
              while ((idle < 5 || unleased() > 0) && System.nanoTime() < deadline) {
                // Each claimer is a worker with no order finishing: the cap binds per claimer.
                Map<String, Integer> running =
                    byMerchant(mine).entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().intValue()));
                List<Claim> batch = repo.claimDue(now, LEASE, 7, 30, running);
                mine.addAll(batch);
                idle = batch.isEmpty() ? idle + 1 : 0;
              }
              return mine;
            });
      }
      Set<UUID> all = new HashSet<>();
      int total = 0;
      for (Future<List<Claim>> f : pool.invokeAll(tasks)) {
        List<Claim> mine = f.get();
        total += mine.size();
        mine.forEach(c -> all.add(c.order().id()));
        assertThat(byMerchant(mine).values()).allMatch(n -> n <= 30);
      }
      assertThat(all).as("no order claimed twice").hasSize(total);
      assertThat(all).as("every order is claimed").hasSize(200);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void concurrentClaimersNeverShareAnOrder() throws Exception {
    for (int i = 0; i < 200; i++) {
      repo.insert(Orders.pending("acme", now));
    }
    ExecutorService pool = Executors.newFixedThreadPool(8);
    try {
      List<Callable<List<UUID>>> tasks = new ArrayList<>();
      for (int t = 0; t < 8; t++) {
        tasks.add(
            () -> {
              List<UUID> mine = new ArrayList<>();
              List<Claim> batch = repo.claimDue(now, LEASE, 7);
              while (!batch.isEmpty()) {
                batch.forEach(c -> mine.add(c.order().id()));
                batch = repo.claimDue(now, LEASE, 7);
              }
              return mine;
            });
      }
      Set<UUID> all = new HashSet<>();
      int total = 0;
      for (Future<List<UUID>> f : pool.invokeAll(tasks)) {
        List<UUID> ids = f.get();
        total += ids.size();
        all.addAll(ids);
      }
      assertThat(total).isEqualTo(200);
      assertThat(all).hasSize(200);
    } finally {
      pool.shutdownNow();
    }
  }
}
