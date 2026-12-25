package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.ops.OperatorActionLog;
import io.github.laiwf94.payflow.support.EventSchemas;
import io.github.laiwf94.payflow.webhook.WebhookEvents;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The published event schemas: one per type payflow writes, the docs' example valid against its
 * own, and the validator the whole suite relies on ({@code EventContract}) refusing what it should.
 */
class EventSchemasTest {

  private static final ObjectMapper JSON = JsonMapper.builder().build();
  private static final EventSchemas SCHEMAS = EventSchemas.load();

  @Test
  void thereIsASchemaForEveryTypePayflowWritesAndNoOther() {
    Set<String> written = new TreeSet<>(WebhookEvents.TYPES);
    written.add(WebhookEvents.PING);
    written.add(OperatorActionLog.ACTION_TAKEN);
    assertThat(SCHEMAS.types()).isEqualTo(written);
    assertThat(SCHEMAS.keys())
        .allSatisfy(k -> assertThat(k.version()).isEqualTo(OutboxWriter.EVENT_VERSION));
  }

  @Test
  void theWebhookGuidesExampleFollowsItsSchema() throws Exception {
    Matcher m =
        Pattern.compile("<!-- example: body -->\\n```json\\n(.*?)\\n```", Pattern.DOTALL)
            .matcher(Files.readString(Path.of("docs/webhooks.md")));
    assertThat(m.find()).isTrue();
    JsonNode example = JSON.readTree(m.group(1));
    assertThat(example.get("event_version").asInt()).isEqualTo(OutboxWriter.EVENT_VERSION);
    assertThat(SCHEMAS.validate(example)).isEmpty();
  }

  @Test
  void validEventsOfEachKindPass() {
    assertThat(SCHEMAS.validate(completed())).isEmpty();
    assertThat(SCHEMAS.validate(refundFailed())).isEmpty();
    assertThat(SCHEMAS.validate(created())).isEmpty();
    assertThat(SCHEMAS.validate(actionTaken())).isEmpty();
    assertThat(SCHEMAS.validate(ping())).isEmpty();
  }

  @Test
  void theEnvelopeIsRequired() {
    assertThat(errors(completed(), e -> e.remove("event_id")))
        .containsExactly("$: missing required event_id");
    assertThat(errors(completed(), e -> e.remove("event_version")))
        .containsExactly("$: no event_type and integer event_version to choose a schema by");
    assertThat(errors(completed(), e -> e.put("event_version", 2)))
        .containsExactly("$: no schema for order.completed v2");
    assertThat(errors(completed(), e -> e.put("event_type", "order.shipped")))
        .containsExactly("$: no schema for order.shipped v1");
    assertThat(errors(completed(), e -> e.put("event_id", "not-a-uuid")))
        .singleElement()
        .asString()
        .startsWith("$.event_id: not-a-uuid doesn't match");
  }

  @Test
  void timestampsNeedTheirSeconds() {
    assertThat(errors(completed(), e -> e.put("occurred_at", "2026-11-15T07:00Z")))
        .singleElement()
        .asString()
        .startsWith("$.occurred_at: 2026-11-15T07:00Z doesn't match");
    assertThat(errors(completed(), e -> e.put("occurred_at", "2026-11-15T07:00:00+01:00")))
        .hasSize(1);
  }

  @Test
  void eachTypeHoldsItsOwnStates() {
    assertThat(errors(completed(), e -> e.put("state", "FAILED")))
        .containsExactly("$.state: FAILED is not COMPLETED");
    assertThat(errors(completed(), e -> e.put("previous_state", "PENDING")))
        .containsExactly("$.previous_state: PENDING is not one of [PAYMENT_CAPTURED]");
    assertThat(errors(completed(), e -> e.remove("previous_state")))
        .containsExactly("$: missing required previous_state");
    assertThat(errors(created(), e -> e.put("seq", 1))).containsExactly("$.seq: 1 is not 0");
  }

  @Test
  void anUndeclaredFieldFails() {
    assertThat(errors(completed(), e -> e.put("shipping_address", "1 Main Street")))
        .containsExactly("$: shipping_address is not in the schema");
    assertThat(errors(refundFailed(), e -> ((ObjectNode) e.get("refund")).put("reason", "x")))
        .containsExactly("$.refund: reason is not in the schema");
  }

  @Test
  void typesAndBoundsHold() {
    assertThat(errors(completed(), e -> e.put("amount", "2500")))
        .containsExactly("$.amount: expected integer but was STRING");
    assertThat(errors(completed(), e -> e.put("amount", 0)))
        .containsExactly("$.amount: 0 is below minimum 1");
    assertThat(errors(completed(), e -> e.put("merchant_id", "Acme")))
        .singleElement()
        .asString()
        .startsWith("$.merchant_id: Acme doesn't match");
  }

  @Test
  void refundEventsCarryTheirRefund() {
    assertThat(errors(refundFailed(), e -> e.remove("refund")))
        .containsExactly("$: missing required refund");
    assertThat(errors(refundFailed(), e -> ((ObjectNode) e.get("refund")).remove("failure_code")))
        .containsExactly("$.refund: missing required failure_code");
    assertThat(errors(refundFailed(), e -> ((ObjectNode) e.get("refund")).put("state", "PENDING")))
        .containsExactly("$.refund.state: PENDING is not one of [FAILED, PARTIALLY_FAILED]");
    assertThat(
            errors(
                refundFailed(),
                e -> ((ObjectNode) e.get("refund").get("lines").get(0)).put("quantity", 0)))
        .containsExactly("$.refund.lines[0].quantity: 0 is below minimum 1");
  }

  @Test
  void schemasThatCantBeReadFailToLoad() {
    Map<String, Object> envelope = Map.of("type", "object");
    assertThatThrownBy(
            () ->
                EventSchemas.of(
                    Map.of(
                        "v1/envelope.json",
                        Map.of(
                            "type", "object", "properties", Map.of("at", Map.of("format", "x"))))))
        .hasMessageContaining("unsupported keywords [format]");
    assertThatThrownBy(() -> EventSchemas.of(Map.of("v1/a.json", Map.of("$ref", "b.json"))))
        .hasMessageContaining("names no schema");
    assertThatThrownBy(() -> EventSchemas.of(Map.of("v1/a.json", Map.of("$ref", "a.json"))))
        .hasMessageContaining("circular");
    assertThatThrownBy(
            () ->
                EventSchemas.of(
                    Map.of(
                        "v1/a.json", Map.of("allOf", List.of(Map.of("type", "string"), envelope)))))
        .hasMessageContaining("disagree on type");
    Map<String, Object> thing = new LinkedHashMap<>();
    thing.put(
        "properties",
        Map.of(
            "event_type", Map.of("const", "thing.happened"),
            "event_version", Map.of("const", 1)));
    assertThatThrownBy(() -> EventSchemas.of(Map.of("v1/other.json", thing)))
        .hasMessageContaining("belongs in v1/thing.happened.json");
    assertThatThrownBy(() -> EventSchemas.of(Map.of("v2/thing.happened.json", thing)))
        .hasMessageContaining("belongs in v1/thing.happened.json");
    assertThat(EventSchemas.of(Map.of("v1/thing.happened.json", thing)).types())
        .containsExactly("thing.happened");
  }

  private static List<String> errors(ObjectNode event, Consumer<ObjectNode> change) {
    change.accept(event);
    return SCHEMAS.validate(event);
  }

  private static ObjectNode completed() {
    return object(
        """
        {"event_id": "0b6f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12", "event_type": "order.completed",
         "event_version": 1, "order_id": "5f2d7c1a-8e3b-4c90-b6a4-1d2e3f4a5b6c",
         "merchant_id": "acme", "seq": 4, "state": "COMPLETED",
         "previous_state": "PAYMENT_CAPTURED", "amount": 2500, "currency": "EUR",
         "occurred_at": "2026-11-15T07:00:00Z"}
        """);
  }

  private static ObjectNode created() {
    return object(
        """
        {"event_id": "0b6f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12", "event_type": "order.created",
         "event_version": 1, "order_id": "5f2d7c1a-8e3b-4c90-b6a4-1d2e3f4a5b6c",
         "merchant_id": "acme", "merchant_reference": "ord-1042", "seq": 0, "state": "PENDING",
         "capture_mode": "manual", "amount": 2500, "currency": "EUR",
         "occurred_at": "2026-11-15T07:00:00.123456Z"}
        """);
  }

  private static ObjectNode refundFailed() {
    return object(
        """
        {"event_id": "0b6f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12", "event_type": "refund.failed",
         "event_version": 1, "order_id": "5f2d7c1a-8e3b-4c90-b6a4-1d2e3f4a5b6c",
         "merchant_id": "acme", "seq": 7, "state": "PARTIALLY_REFUNDED", "amount": 3300,
         "currency": "GBP", "occurred_at": "2026-11-15T07:00:01.5Z",
         "refund": {"id": "6a1f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12", "amount": 1250,
                    "lines": [{"sku": "mug", "quantity": 1}], "state": "PARTIALLY_FAILED",
                    "refunded": 500, "failure_code": "card_declined"}}
        """);
  }

  private static ObjectNode actionTaken() {
    return object(
        """
        {"event_id": "0b6f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12", "event_type": "ops.action_taken",
         "event_version": 1, "action_id": "7c1f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12",
         "action": "resolve", "operator": "alice", "reason": "provider confirmed the void",
         "order_id": "5f2d7c1a-8e3b-4c90-b6a4-1d2e3f4a5b6c", "merchant_id": "acme",
         "expected_version": 3, "version": 4, "previous_state": "PAYMENT_AUTHORIZED",
         "state": "REVERSING_PAYMENT", "failure_code": "operator_resolved",
         "request_id": "req-1", "occurred_at": "2026-11-15T07:00:00Z"}
        """);
  }

  private static ObjectNode ping() {
    return object(
        """
        {"event_id": "0b6f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12", "event_type": "ping",
         "event_version": 1, "merchant_id": "acme",
         "endpoint_id": "8d1f3f8e-2a4c-4d71-9a51-6f0e5b7c9d12",
         "created_at": "2026-11-15T07:00:00Z", "occurred_at": "2026-11-15T07:00:00Z"}
        """);
  }

  private static ObjectNode object(String json) {
    return (ObjectNode) JSON.readTree(json);
  }
}
