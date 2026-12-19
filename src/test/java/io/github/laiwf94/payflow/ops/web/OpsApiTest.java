package io.github.laiwf94.payflow.ops.web;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.ops.OperatorActions;
import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.order.StateChange;
import io.github.laiwf94.payflow.saga.SagaWorker;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.TestKeys;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;

/**
 * The operator API over real sockets: only on the management port, only with an operator key, and
 * every action fenced against stale reads and against a worker holding the order.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OpsApiTest {

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired JdbcClient jdbc;
  @Autowired OrderRepository orders;
  @Autowired SagaWorker worker;

  private Api ops() {
    return new Api(managementPort, TestKeys.OPERATOR);
  }

  /** A new order through the merchant API; the saga is off in tests, so it stays PENDING. */
  private UUID newOrder() {
    Api.Response r = new Api(port, TestKeys.ACME).post("/v1/orders", Api.orderBody());
    assertThat(r.status()).isEqualTo(201);
    return UUID.fromString(r.json().get("id").asString());
  }

  /**
   * Makes the order look stuck: its step started {@code age} ago and was tried {@code attempt}s.
   */
  private void age(UUID id, Duration age, int attempt) {
    jdbc.sql(
            "UPDATE orders SET step_started_at = now() - CAST(:age AS interval), attempt = :attempt"
                + " WHERE id = :id")
        .param("age", age.toSeconds() + " seconds")
        .param("attempt", attempt)
        .param("id", id)
        .update();
  }

  private void moveTo(UUID id, OrderState state) {
    jdbc.sql("UPDATE orders SET state = :state WHERE id = :id")
        .param("state", state.name())
        .param("id", id)
        .update();
  }

  /** Leases the order the way a worker's claim does, for {@code lease} from now; the token. */
  private UUID lease(UUID id, Duration lease) {
    UUID token = UUID.randomUUID();
    jdbc.sql(
            "UPDATE orders SET lease_token = :token,"
                + " lease_until = now() + CAST(:lease AS interval) WHERE id = :id")
        .param("token", token)
        .param("lease", lease.toSeconds() + " seconds")
        .param("id", id)
        .update();
    return token;
  }

  private long version(UUID id) {
    return orders.findById(id).orElseThrow().version();
  }

  private static String action(long version, String reason) {
    return "{\"expected_version\":" + version + ",\"reason\":\"" + reason + "\"}";
  }

  private List<String> stuckIds(String query) {
    Api.Response r = ops().get("/ops/orders/stuck" + query);
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    List<String> ids = new ArrayList<>();
    r.json().get("data").forEach(o -> ids.add(o.get("id").asString()));
    return ids;
  }

  @Test
  void onlyTheManagementPortServesItAndOnlyToOperators() {
    UUID id = newOrder();
    // Not mapped on the public port, with any key.
    assertThat(new Api(port, TestKeys.OPERATOR).get("/ops/orders/" + id).status()).isEqualTo(404);
    assertThat(new Api(port, TestKeys.ACME).get("/ops/orders/stuck").status()).isEqualTo(404);
    // A merchant key or no key doesn't open it.
    Api.Response merchant = new Api(managementPort, TestKeys.ACME).get("/ops/orders/" + id);
    assertThat(merchant.status()).isEqualTo(401);
    assertThat(merchant.errorCode()).isEqualTo("unauthenticated");
    assertThat(merchant.header("WWW-Authenticate")).isEqualTo("Bearer");
    assertThat(new Api(managementPort, null).get("/ops/orders/stuck").status()).isEqualTo(401);
    // And an operator key doesn't open the merchant API.
    assertThat(new Api(port, TestKeys.OPERATOR).get("/v1/orders/" + id).status()).isEqualTo(401);

    Api.Response r = ops().get("/ops/orders/" + id, "X-Request-Id", "ops-req-1");
    assertThat(r.status()).isEqualTo(200);
    assertThat(r.header("X-Request-Id")).isEqualTo("ops-req-1");
    assertThat(r.json().get("state").asString()).isEqualTo("pending");
    assertThat(r.json().get("merchant_id").asString()).isEqualTo("acme");
    assertThat(r.json().get("version").asLong()).isEqualTo(version(id));
    assertThat(r.json().get("leased").asBoolean()).isFalse();
    assertThat(r.json().get("traceparent").asString()).startsWith("00-");

    Api.Response missing = ops().get("/ops/orders/" + UUID.randomUUID(), "X-Request-Id", "r-2");
    assertThat(missing.status()).isEqualTo(404);
    assertThat(missing.errorCode()).isEqualTo("order_not_found");
    assertThat(missing.json().path("error").path("request_id").asString()).isEqualTo("r-2");
    assertThat(ops().get("/ops/orders/not-a-uuid").errorCode()).isEqualTo("order_not_found");
  }

  @Test
  void findsStuckOrdersByStepAgeAndAttemptsLongestRunningFirst() {
    UUID young = newOrder();
    UUID old = newOrder();
    UUID older = newOrder();
    UUID retried = newOrder();
    UUID compensating = newOrder();
    UUID done = newOrder();
    UUID waiting = newOrder();
    age(young, Duration.ofMinutes(1), 0);
    age(old, Duration.ofMinutes(30), 0);
    age(older, Duration.ofHours(2), 1);
    age(retried, Duration.ofMinutes(5), 12);
    moveTo(compensating, OrderState.RELEASING_INVENTORY);
    age(compensating, Duration.ofHours(1), 25);
    // A finished order is never stuck however old its last step.
    moveTo(done, OrderState.RELEASING_INVENTORY);
    jdbc.sql(
            "UPDATE orders SET state = 'FAILED', next_attempt_at = NULL,"
                + " step_started_at = now() - interval '1 day' WHERE id = :id")
        .param("id", done)
        .update();
    // A manual-capture order parked for the merchant's capture is waiting, not stuck.
    moveTo(waiting, OrderState.INVENTORY_RESERVED);
    moveTo(waiting, OrderState.PAYMENT_AUTHORIZED);
    jdbc.sql(
            "UPDATE orders SET capture_mode = 'manual', authorization_expires_at = now() +"
                + " interval '6 days', step_started_at = now() - interval '3 days' WHERE id = :id")
        .param("id", waiting)
        .update();
    List<String> mine =
        List.of(young, old, older, retried, compensating, done, waiting).stream()
            .map(UUID::toString)
            .toList();

    // Default: the step has run 15 minutes or more.
    assertThat(stuckIds("?limit=500"))
        .filteredOn(mine::contains)
        .containsExactly(older.toString(), compensating.toString(), old.toString());
    assertThat(stuckIds("?older_than=PT0S&min_attempts=10&limit=500"))
        .filteredOn(mine::contains)
        .containsExactly(compensating.toString(), retried.toString());
    assertThat(stuckIds("?older_than=PT10M&state=releasing_inventory&state=PENDING&limit=500"))
        .filteredOn(mine::contains)
        .containsExactly(older.toString(), compensating.toString(), old.toString());
    assertThat(stuckIds("?older_than=PT10M&state=releasing_inventory&limit=500"))
        .filteredOn(mine::contains)
        .containsExactly(compensating.toString());

    JsonNode row =
        ops().get("/ops/orders/stuck?older_than=PT0S&min_attempts=25&limit=500").json().get("data");
    JsonNode c = null;
    for (JsonNode n : row) {
      if (n.get("id").asString().equals(compensating.toString())) {
        c = n;
      }
    }
    assertThat(c).isNotNull();
    assertThat(c.get("attempt").asInt()).isEqualTo(25);
    assertThat(c.get("step_age_seconds").asLong()).isBetween(3_590L, 3_700L);
    assertThat(c.get("state").asString()).isEqualTo("releasing_inventory");

    for (String bad :
        List.of(
            "?older_than=15m",
            "?older_than=-PT1M",
            "?min_attempts=-1",
            "?min_attempts=x",
            "?limit=0",
            "?limit=501",
            "?state=completed",
            "?state=bogus")) {
      Api.Response r = ops().get("/ops/orders/stuck" + bad);
      assertThat(r.status()).as(bad).isEqualTo(400);
      assertThat(r.errorCode()).as(bad).isEqualTo("invalid_request");
    }
  }

  @Test
  void retryNowMakesTheOrderDueWithAFreshBudget() {
    UUID id = newOrder();
    moveTo(id, OrderState.RELEASING_INVENTORY);
    jdbc.sql("UPDATE orders SET next_attempt_at = now() + interval '1 hour' WHERE id = :id")
        .param("id", id)
        .update();
    age(id, Duration.ofHours(3), 40);
    long v = version(id);
    Instant before = Instant.now();

    Api.Response r = ops().post("/ops/orders/" + id + "/retry", action(v, "provider is back"));
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    assertThat(r.json().get("version").asLong()).isEqualTo(v + 1);
    assertThat(r.json().get("attempt").asInt()).isZero();
    assertThat(r.json().get("state").asString()).isEqualTo("releasing_inventory");
    Order after = orders.findById(id).orElseThrow();
    assertThat(after.nextAttemptAt()).isBetween(before.minusSeconds(1), Instant.now());
    assertThat(after.stepStartedAt()).isEqualTo(after.nextAttemptAt());
    assertThat(after.attempt()).isZero();

    // The same version again is stale now.
    Api.Response again = ops().post("/ops/orders/" + id + "/retry", action(v, "twice"));
    assertThat(again.status()).isEqualTo(409);
    assertThat(again.errorCode()).isEqualTo("version_conflict");
    assertThat(version(id)).isEqualTo(v + 1);

    // The retry is on record once, with who, why and what it changed; the refusal is not.
    JsonNode act = r.json().get("action");
    assertThat(act.get("action").asString()).isEqualTo("retry");
    assertThat(act.get("previous_state").asString()).isEqualTo("releasing_inventory");
    assertThat(act.get("state").asString()).isEqualTo("releasing_inventory");
    Api.Response listed = ops().get("/ops/orders/" + id + "/actions");
    assertThat(listed.status()).isEqualTo(200);
    JsonNode data = listed.json().get("data");
    assertThat(data).hasSize(1);
    assertThat(data.get(0).get("id").asString()).isEqualTo(act.get("id").asString());
    assertThat(data.get(0).get("operator").asString()).isEqualTo("ops");
    assertThat(data.get(0).get("reason").asString()).isEqualTo("provider is back");
    assertThat(data.get(0).get("expected_version").asLong()).isEqualTo(v);
    assertThat(data.get(0).get("version").asLong()).isEqualTo(v + 1);
    assertThat(data.get(0).get("traceparent").asString()).startsWith("00-");
    assertThat(ops().get("/ops/orders/" + UUID.randomUUID() + "/actions").errorCode())
        .isEqualTo("order_not_found");
    assertThat(ops().get("/ops/orders/nope/actions").status()).isEqualTo(404);
  }

  @Test
  void resolveCompensatesAForwardStepAndTheSagaFinishesIt() {
    UUID id = newOrder();
    moveTo(id, OrderState.INVENTORY_RESERVED);
    jdbc.sql("UPDATE orders SET reservation_id = 'res_ops_1' WHERE id = :id")
        .param("id", id)
        .update();
    age(id, Duration.ofHours(1), 3);
    long v = version(id);

    Api.Response r =
        ops().post("/ops/orders/" + id + "/resolve", action(v, "provider ticket 4711: stuck"));
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    assertThat(r.json().get("state").asString()).isEqualTo("reversing_payment");
    assertThat(r.json().get("failure_code").asString()).isEqualTo("operator_resolved");
    assertThat(r.json().get("leased").asBoolean()).isFalse();

    Order after = orders.findById(id).orElseThrow();
    assertThat(after.state()).isEqualTo(OrderState.REVERSING_PAYMENT);
    assertThat(after.attempt()).isZero();
    // The operator's reason stays internal; the merchant reads a fixed message.
    assertThat(after.failureMessage()).doesNotContain("4711");
    assertThat(lease(id)).isNull();
    // The move wrote its event like any saga transition.
    assertThat(
            jdbc.sql(
                    "SELECT count(*) FROM outbox WHERE aggregate_id = :id"
                        + " AND event_type = 'order.reversing_payment'")
                .param("id", id)
                .query(Long.class)
                .single())
        .isEqualTo(1);

    // The saga takes it from there to FAILED, keeping the failure.
    for (int i = 0; i < 20 && !orders.findById(id).orElseThrow().state().isTerminal(); i++) {
      worker.runOnce();
    }
    Order end = orders.findById(id).orElseThrow();
    assertThat(end.state()).isEqualTo(OrderState.FAILED);
    assertThat(end.failureCode()).isEqualTo(OperatorActions.RESOLVED_CODE);

    // Finished orders can be neither resolved nor retried.
    Api.Response finished =
        ops().post("/ops/orders/" + id + "/resolve", action(end.version(), "again"));
    assertThat(finished.status()).isEqualTo(409);
    assertThat(finished.errorCode()).isEqualTo("not_resolvable");
    Api.Response retry = ops().post("/ops/orders/" + id + "/retry", action(end.version(), "x"));
    assertThat(retry.errorCode()).isEqualTo("not_retryable");
  }

  @Test
  void aCompensatingOrderCanBeRetriedButNotResolved() {
    UUID id = newOrder();
    moveTo(id, OrderState.RELEASING_INVENTORY);
    Api.Response r = ops().post("/ops/orders/" + id + "/resolve", action(version(id), "skip it"));
    assertThat(r.status()).isEqualTo(409);
    assertThat(r.errorCode()).isEqualTo("not_resolvable");
    assertThat(orders.findById(id).orElseThrow().state()).isEqualTo(OrderState.RELEASING_INVENTORY);
  }

  @Test
  void aWorkerHoldingTheLeaseFencesBothActionsOut() {
    UUID id = newOrder();
    age(id, Duration.ofHours(1), 2);
    UUID token = lease(id, Duration.ofMinutes(5));
    long v = version(id);

    for (String act : List.of("retry", "resolve")) {
      Api.Response r = ops().post("/ops/orders/" + id + "/" + act, action(v, "now"));
      assertThat(r.status()).as(act).isEqualTo(409);
      assertThat(r.errorCode()).as(act).isEqualTo("order_leased");
    }
    assertThat(ops().get("/ops/orders/" + id).json().get("leased").asBoolean()).isTrue();
    // The worker carries on undisturbed: its fenced write goes through.
    Order before = orders.findById(id).orElseThrow();
    Instant now = Instant.now();
    Optional<Order> written =
        orders.update(
            id,
            token,
            OrderState.PENDING,
            StateChange.to(OrderState.PENDING)
                .attempt(3)
                .nextAttemptAt(now.plusSeconds(60))
                .keepLeaseUntil(now.plusSeconds(300))
                .build(),
            now);
    assertThat(written).isPresent();
    assertThat(written.get().version()).isEqualTo(before.version() + 1);
  }

  @Test
  void aLeaseThatRanOutIsFencedAndStillReadsAsRecovered() {
    UUID retried = newOrder();
    UUID resolved = newOrder();
    UUID retryToken = lease(retried, Duration.ofMinutes(5));
    UUID resolveToken = lease(resolved, Duration.ofMinutes(5));
    // The workers died: their leases ran out.
    jdbc.sql("UPDATE orders SET lease_until = now() - interval '1 second' WHERE id IN (:a, :b)")
        .param("a", retried)
        .param("b", resolved)
        .update();

    assertThat(
            ops()
                .post("/ops/orders/" + retried + "/retry", action(version(retried), "dead worker"))
                .status())
        .isEqualTo(200);
    assertThat(
            ops()
                .post(
                    "/ops/orders/" + resolved + "/resolve",
                    action(version(resolved), "dead worker"))
                .status())
        .isEqualTo(200);

    // Neither dead worker can write any more.
    Instant now = Instant.now();
    StateChange late =
        StateChange.to(OrderState.INVENTORY_RESERVED)
            .attempt(0)
            .nextAttemptAt(now)
            .reservationId("res_late")
            .build();
    assertThat(orders.update(retried, retryToken, OrderState.PENDING, late, now)).isEmpty();
    assertThat(orders.update(resolved, resolveToken, OrderState.RELEASING_INVENTORY, late, now))
        .isEmpty();
    assertThat(orders.update(resolved, resolveToken, OrderState.PENDING, late, now)).isEmpty();
    // The retried order's lease is still expired under a new token, so the next claim is told
    // the step before may have half happened.
    Object[] l = lease(retried);
    assertThat(l).isNotNull();
    assertThat(l[0]).isNotEqualTo(retryToken);
    assertThat((Instant) l[1]).isBefore(Instant.now());
    // The resolved one was handed straight back.
    assertThat(lease(resolved)).isNull();
    assertThat(orders.findById(resolved).orElseThrow().state())
        .isEqualTo(OrderState.RELEASING_INVENTORY);
  }

  @Test
  void operatorsRacingOnOneVersionWriteOnce() throws Exception {
    UUID id = newOrder();
    long v = version(id);
    int n = 8;
    CountDownLatch go = new CountDownLatch(1);
    List<Callable<Api.Response>> calls = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      String act = i % 2 == 0 ? "retry" : "resolve";
      calls.add(
          () -> {
            go.await();
            return ops().post("/ops/orders/" + id + "/" + act, action(v, "race"));
          });
    }
    List<Api.Response> results = new ArrayList<>();
    try (ExecutorService pool = Executors.newFixedThreadPool(n)) {
      List<Future<Api.Response>> futures = new ArrayList<>();
      for (Callable<Api.Response> c : calls) {
        futures.add(pool.submit(c));
      }
      go.countDown();
      for (Future<Api.Response> f : futures) {
        results.add(f.get());
      }
    }
    assertThat(results).filteredOn(r -> r.status() == 200).hasSize(1);
    assertThat(results)
        .filteredOn(r -> r.status() != 200)
        .allMatch(r -> "version_conflict".equals(r.errorCode()), "all version conflicts");
    assertThat(version(id)).isEqualTo(v + 1);
  }

  @Test
  void refusesActionsWithoutAVersionOrAReason() {
    UUID id = newOrder();
    long v = version(id);
    for (String body :
        new String[] {
          null,
          "",
          "not json",
          "{\"reason\":\"no version\"}",
          "{\"expected_version\":-1,\"reason\":\"x\"}",
          "{\"expected_version\":" + v + "}",
          "{\"expected_version\":" + v + ",\"reason\":\"   \"}",
          "{\"expected_version\":" + v + ",\"reason\":\"" + "x".repeat(501) + "\"}",
          "{\"expected_version\":" + v + ",\"reason\":\"x\",\"force\":true}",
          "{\"expected_version\":\"" + v + "\",\"reason\":\"x\"}"
        }) {
      Api.Response r = ops().send("POST", "/ops/orders/" + id + "/retry", body);
      assertThat(r.status()).as(String.valueOf(body)).isEqualTo(400);
      assertThat(r.errorCode()).as(String.valueOf(body)).isEqualTo("invalid_request");
    }
    assertThat(version(id)).isEqualTo(v);
    Api.Response missing =
        ops().post("/ops/orders/" + UUID.randomUUID() + "/resolve", action(0, "x"));
    assertThat(missing.status()).isEqualTo(404);
    assertThat(missing.errorCode()).isEqualTo("order_not_found");
  }

  /** The order's lease token and expiry, or null when it has none. */
  private Object[] lease(UUID id) {
    return jdbc.sql("SELECT lease_token, lease_until FROM orders WHERE id = :id")
        .param("id", id)
        .query(
            (rs, n) -> {
              UUID token = rs.getObject(1, UUID.class);
              return token == null
                  ? null
                  : new Object[] {
                    token, rs.getObject(2, java.time.OffsetDateTime.class).toInstant()
                  };
            })
        .optional()
        .orElse(null);
  }
}
