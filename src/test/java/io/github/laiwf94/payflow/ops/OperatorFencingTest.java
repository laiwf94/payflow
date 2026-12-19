package io.github.laiwf94.payflow.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.order.Order;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.order.OrderState;
import io.github.laiwf94.payflow.saga.SagaWorker;
import io.github.laiwf94.payflow.sim.FaultPlan;
import io.github.laiwf94.payflow.sim.Faults;
import io.github.laiwf94.payflow.sim.InventorySimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator;
import io.github.laiwf94.payflow.sim.PaymentProviderSimulator.LedgerEntry;
import io.github.laiwf94.payflow.sim.ShippingSimulator;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import io.github.laiwf94.payflow.webhook.WebhookDeliveryRepository;
import io.github.laiwf94.payflow.webhook.WebhookEndpointService;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Operator actions against a real saga worker whose step is talking to the payment provider right
 * now, over real HTTP to the in-process simulators, and the audit trail each action leaves: a row
 * and an event that commit with the action or not at all.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OperatorFencingTest {

  /** How long the provider sits on an authorization: well inside the 2 s read timeout. */
  private static final Duration SLOW = Duration.ofMillis(1200);

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired JdbcClient jdbc;
  @Autowired OrderRepository orders;
  @Autowired SagaWorker worker;
  @Autowired Faults faults;
  @Autowired PaymentProviderSimulator payments;
  @Autowired InventorySimulator inventory;
  @Autowired ShippingSimulator shipping;
  @Autowired MeterRegistry meters;
  @Autowired OperatorActions actions;
  @Autowired OperatorActionLog audit;
  @Autowired ObjectMapper json;
  @Autowired WebhookEndpointService endpoints;
  @Autowired WebhookDeliveryRepository deliveries;

  private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

  /** The worker claims every due order, so each test starts from an empty database. */
  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
    faults.reset(new SplittableRandom(1));
    payments.reset();
    inventory.reset();
    shipping.reset();
  }

  @AfterEach
  void tearDown() {
    pool.shutdownNow();
    faults.reset(new SplittableRandom(1));
  }

  private Api ops() {
    return new Api(managementPort, TestKeys.OPERATOR);
  }

  private UUID newOrder() {
    Api.Response r = new Api(port, TestKeys.ACME).post("/v1/orders", Api.orderBody());
    assertThat(r.status()).isEqualTo(201);
    return UUID.fromString(r.json().get("id").asString());
  }

  private static String action(long version, String reason) {
    return "{\"expected_version\":" + version + ",\"reason\":\"" + reason + "\"}";
  }

  private double paymentCallsInFlight() {
    return meters.get("payflow.dependency.in_flight").tag("dependency", "payment").gauge().value();
  }

  /**
   * Starts the worker on {@code id} with the provider slow to authorize, and returns once the
   * worker's authorization call is in flight: the order is INVENTORY_RESERVED under a live lease.
   */
  private Future<Integer> workerMidAuthorization(UUID id) {
    faults.set("payment.authorize", new FaultPlan(0, 0, 0, SLOW, List.of()));
    Future<Integer> run = pool.submit(worker::runOnce);
    await()
        .ignoreExceptions()
        .atMost(Duration.ofSeconds(5))
        .until(() -> paymentCallsInFlight() == 1);
    Order o = orders.findById(id).orElseThrow();
    assertThat(o.state()).isEqualTo(OrderState.INVENTORY_RESERVED);
    assertThat(ops().get("/ops/orders/" + id).json().get("leased").asBoolean()).isTrue();
    return run;
  }

  private long auditRows(UUID orderId) {
    return jdbc.sql("SELECT count(*) FROM operator_actions WHERE order_id = :id")
        .param("id", orderId)
        .query(Long.class)
        .single();
  }

  private long opsEvents(UUID orderId) {
    return jdbc.sql(
            "SELECT count(*) FROM outbox WHERE event_type = 'ops.action_taken'"
                + " AND payload->>'order_id' = :id")
        .param("id", orderId.toString())
        .query(Long.class)
        .single();
  }

  private List<String> ledger(UUID orderId) {
    return payments.ledgerFor(orderId.toString()).stream().map(LedgerEntry::operation).toList();
  }

  @Test
  void aWorkerMidStepFencesBothActionsOutAndFinishesUndisturbed() throws Exception {
    UUID id = newOrder();
    Future<Integer> run = workerMidAuthorization(id);
    long v = orders.findById(id).orElseThrow().version();

    for (String act : List.of("retry", "resolve")) {
      Api.Response r = ops().post("/ops/orders/" + id + "/" + act, action(v, "looks stuck"));
      assertThat(r.status()).as(act).isEqualTo(409);
      assertThat(r.errorCode()).as(act).isEqualTo("order_leased");
      assertThat(r.json().path("error").path("message").asString()).contains("until");
    }
    // A refusal writes nothing at all: not the order, not the audit table, not the outbox.
    assertThat(orders.findById(id).orElseThrow().version()).isEqualTo(v);
    assertThat(auditRows(id)).isZero();
    assertThat(opsEvents(id)).isZero();

    assertThat(run.get(10, TimeUnit.SECONDS)).isEqualTo(1);
    Order done = orders.findById(id).orElseThrow();
    assertThat(done.state()).isEqualTo(OrderState.COMPLETED);
    assertThat(done.failureCode()).isNull();
    assertThat(ledger(id)).containsExactly("authorize", "capture");
    assertThat(ops().get("/ops/orders/" + id + "/actions").json().get("data")).isEmpty();
  }

  @Test
  void anActionAfterTheLeaseRanOutFencesTheStalledWorkerAndIsAudited() throws Exception {
    UUID id = newOrder();
    Future<Integer> run = workerMidAuthorization(id);
    // The worker stalls past its lease while the provider holds its call.
    jdbc.sql("UPDATE orders SET lease_until = now() - interval '1 second' WHERE id = :id")
        .param("id", id)
        .update();
    long v = orders.findById(id).orElseThrow().version();

    Api.Response r =
        ops()
            .post(
                "/ops/orders/" + id + "/resolve",
                action(v, "provider ticket 99: authorizations hanging"),
                "X-Request-Id",
                "ops-resolve-1");
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    assertThat(r.json().get("state").asString()).isEqualTo("reversing_payment");
    JsonNode act = r.json().get("action");
    assertThat(act.get("action").asString()).isEqualTo("resolve");
    assertThat(act.get("operator").asString()).isEqualTo("ops");
    assertThat(act.get("expected_version").asLong()).isEqualTo(v);
    assertThat(act.get("version").asLong()).isEqualTo(v + 1);
    assertThat(act.get("previous_state").asString()).isEqualTo("inventory_reserved");
    assertThat(act.get("request_id").asString()).isEqualTo("ops-resolve-1");

    // The stalled worker's authorization comes back, and its write is refused.
    assertThat(run.get(10, TimeUnit.SECONDS)).isEqualTo(1);
    Order after = orders.findById(id).orElseThrow();
    assertThat(after.state()).isEqualTo(OrderState.REVERSING_PAYMENT);
    assertThat(after.version()).isEqualTo(v + 1);
    assertThat(after.failureCode()).isEqualTo(OperatorActions.RESOLVED_CODE);
    // The provider did authorize, so the compensation finds the hold and voids it.
    assertThat(ledger(id)).containsExactly("authorize");
    faults.reset(new SplittableRandom(1));
    for (int i = 0; i < 20 && !orders.findById(id).orElseThrow().state().isTerminal(); i++) {
      worker.runOnce();
    }
    assertThat(orders.findById(id).orElseThrow().state()).isEqualTo(OrderState.FAILED);
    assertThat(ledger(id)).containsExactly("authorize", "void");

    // One row and one event, naming each other, in the order's trace.
    List<OperatorActionLog.Entry> log = audit.forOrder(id);
    assertThat(log).hasSize(1);
    OperatorActionLog.Entry e = log.get(0);
    assertThat(e.id().toString()).isEqualTo(act.get("id").asString());
    assertThat(e.reason()).isEqualTo("provider ticket 99: authorizations hanging");
    assertThat(e.stateBefore()).isEqualTo(OrderState.INVENTORY_RESERVED);
    assertThat(e.stateAfter()).isEqualTo(OrderState.REVERSING_PAYMENT);
    String orderTrace = after.traceparent().substring(3, 35);
    assertThat(e.traceparent()).startsWith("00-" + orderTrace + "-");
    JsonNode event =
        jdbc.sql(
                "SELECT payload::text AS p, aggregate_id, aggregate_seq, traceparent,"
                    + " correlation_id FROM outbox WHERE event_id = :id")
            .param("id", e.eventId())
            .query(
                (rs, n) -> {
                  assertThat(rs.getObject("aggregate_id", UUID.class)).isEqualTo(e.id());
                  assertThat(rs.getLong("aggregate_seq")).isEqualTo(1);
                  assertThat(rs.getString("traceparent"))
                      .startsWith("00-" + orderTrace + "-")
                      .isNotEqualTo(e.traceparent());
                  assertThat(rs.getString("correlation_id")).isEqualTo(after.correlationId());
                  return json.readTree(rs.getString("p"));
                })
            .single();
    assertThat(event.get("event_type").asString()).isEqualTo(OperatorActionLog.ACTION_TAKEN);
    assertThat(event.get("action_id").asString()).isEqualTo(e.id().toString());
    assertThat(event.get("order_id").asString()).isEqualTo(id.toString());
    assertThat(event.get("merchant_id").asString()).isEqualTo("acme");
    assertThat(event.get("operator").asString()).isEqualTo("ops");
    assertThat(event.get("reason").asString()).isEqualTo(e.reason());
    assertThat(event.get("previous_state").asString()).isEqualTo("INVENTORY_RESERVED");
    assertThat(event.get("state").asString()).isEqualTo("REVERSING_PAYMENT");
    assertThat(event.get("failure_code").asString()).isEqualTo("operator_resolved");
    assertThat(event.get("version").asLong()).isEqualTo(v + 1);
    assertThat(event.get("request_id").asString()).isEqualTo("ops-resolve-1");

    Api.Response listed = ops().get("/ops/orders/" + id + "/actions");
    assertThat(listed.status()).isEqualTo(200);
    assertThat(listed.json().get("data")).hasSize(1);
    assertThat(listed.json().get("data").get(0).get("event_id").asString())
        .isEqualTo(e.eventId().toString());
  }

  @Test
  void theAuditRowCommitsWithTheActionOrNeither() {
    UUID id = newOrder();
    long v = orders.findById(id).orElseThrow().version();
    // The API refuses such a reason before it gets here; the table's CHECK refuses it too, after
    // the order's row was already written in the same transaction.
    OperatorActions.Request tooLong = new OperatorActions.Request("ops", "x".repeat(501), "r-1");
    assertThatThrownBy(() -> actions.retryNow(id, v, tooLong))
        .hasMessageContaining("operator_actions_reason_length");
    assertThatThrownBy(() -> actions.resolve(id, v, tooLong))
        .hasMessageContaining("operator_actions_reason_length");
    Order o = orders.findById(id).orElseThrow();
    assertThat(o.version()).isEqualTo(v);
    assertThat(o.state()).isEqualTo(OrderState.PENDING);
    assertThat(o.failureCode()).isNull();
    assertThat(auditRows(id)).isZero();
    assertThat(opsEvents(id)).isZero();
    assertThat(
            jdbc.sql("SELECT count(*) FROM outbox WHERE aggregate_id = :id")
                .param("id", id)
                .query(Long.class)
                .single())
        .as("only the order's creation event")
        .isEqualTo(1);

    // The same action with a reason that fits goes through, with exactly one row.
    OperatorActions.Outcome done =
        actions.retryNow(id, v, new OperatorActions.Request("ops", "fits", "r-2"));
    assertThat(done).isInstanceOf(OperatorActions.Outcome.Done.class);
    assertThat(auditRows(id)).isEqualTo(1);
    assertThat(opsEvents(id)).isEqualTo(1);
  }

  @Test
  void theAuditTableIsAppendOnly() {
    UUID id = newOrder();
    long v = orders.findById(id).orElseThrow().version();
    assertThat(ops().post("/ops/orders/" + id + "/retry", action(v, "provider recovered")).status())
        .isEqualTo(200);
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE operator_actions SET reason = 'nothing' WHERE order_id = :id")
                    .param("id", id)
                    .update())
        .rootCause()
        .hasMessageContaining("operator_actions is append-only");
    assertThatThrownBy(
            () ->
                jdbc.sql("DELETE FROM operator_actions WHERE order_id = :id")
                    .param("id", id)
                    .update())
        .rootCause()
        .hasMessageContaining("operator_actions is append-only");
    assertThat(auditRows(id)).isEqualTo(1);
    assertThat(
            jdbc.sql("SELECT reason FROM operator_actions WHERE order_id = :id")
                .param("id", id)
                .query(String.class)
                .single())
        .isEqualTo("provider recovered");
  }

  @Test
  void merchantWebhooksNeverCarryOperatorEvents() {
    UUID endpoint =
        endpoints
            .create("acme", "https://hooks.example.com/everything", List.of("*"), "all of it")
            .endpoint()
            .id();
    try {
      everyOrderEventButTheOperatorsIsDelivered();
    } finally {
      endpoints.delete("acme", endpoint);
    }
  }

  private void everyOrderEventButTheOperatorsIsDelivered() {
    UUID id = newOrder();
    long v = orders.findById(id).orElseThrow().version();
    assertThat(ops().post("/ops/orders/" + id + "/retry", action(v, "nudge")).status())
        .isEqualTo(200);
    List<Long> ids =
        jdbc.sql(
                "SELECT id FROM outbox WHERE event_type = 'ops.action_taken'"
                    + " AND payload->>'order_id' = :id")
            .param("id", id.toString())
            .query(Long.class)
            .list();
    assertThat(ids).hasSize(1);
    Instant now = Instant.now();
    assertThat(deliveries.enqueue(ids, now.minus(Duration.ofDays(1)), now)).isZero();
    // The order's own event still goes to the same endpoint.
    List<Long> created =
        jdbc.sql("SELECT id FROM outbox WHERE aggregate_id = :id")
            .param("id", id)
            .query(Long.class)
            .list();
    assertThat(deliveries.enqueue(created, now.minus(Duration.ofDays(1)), now)).isEqualTo(1);
  }
}
