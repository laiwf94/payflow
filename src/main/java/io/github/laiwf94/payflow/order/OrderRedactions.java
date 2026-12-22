package io.github.laiwf94.payflow.order;

import io.github.laiwf94.payflow.idempotency.IdempotencyStore;
import io.github.laiwf94.payflow.order.OrderService.NotFound;
import io.github.laiwf94.payflow.order.OrderService.WrongState;
import java.time.Clock;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Erasing a customer's personal data from a finished order. The only personal data payflow keeps is
 * the shipping address. It is stored on the order row and repeated in the responses kept for
 * idempotent replays; events, the timeline and webhook deliveries never carry it, and the request
 * body of a create is kept only as a hash. So a redaction rewrites exactly two places, in one
 * transaction with the order's {@code order.redacted} event.
 */
@Service
public class OrderRedactions {

  private static final Logger log = LoggerFactory.getLogger(OrderRedactions.class);

  private final OrderRepository repo;
  private final OrderTransitions transitions;
  private final IdempotencyStore idempotency;
  private final ObjectMapper json;
  private final Clock clock;

  public OrderRedactions(
      OrderRepository repo,
      OrderTransitions transitions,
      IdempotencyStore idempotency,
      ObjectMapper json,
      Clock clock) {
    this.repo = repo;
    this.transitions = transitions;
    this.idempotency = idempotency;
    this.json = json;
    this.clock = clock;
  }

  /**
   * Redacts the merchant's order: its shipping address keeps only its country, every stored
   * response that shows the order is rewritten to show it that way, and the order writes {@code
   * order.redacted}. Redacting again answers with the order as it is and writes nothing. An order
   * the saga is still working on needs its address for the shipment, so it is {@link WrongState}
   * until it ends.
   *
   * @throws NotFound when the merchant has no such order
   * @throws WrongState ({@code order_not_redactable}) when the order hasn't ended
   */
  // Refusals write nothing, and the idempotency filter must still commit the stored error response
  // in the same transaction, so they must not mark it rollback-only.
  @Transactional(noRollbackFor = {NotFound.class, WrongState.class})
  public Order redact(String merchantId, UUID id) {
    Optional<Order> o = transitions.redact(merchantId, id, clock.instant());
    if (o.isPresent()) {
      Order redacted = o.get();
      JsonNode address = json.valueToTree(redacted.shippingAddress());
      String needle = id.toString();
      int rewritten =
          idempotency.rewriteResponses(merchantId, needle, b -> redactBody(b, needle, address));
      log.info("redacted order {}, {} stored responses rewritten", id, rewritten);
      return redacted;
    }
    Order current = repo.findForMerchant(merchantId, id).orElseThrow(NotFound::new);
    if (current.redactedAt() != null) {
      return current;
    }
    throw new WrongState(
        "order_not_redactable",
        "order is "
            + current.state().name().toLowerCase(Locale.ROOT)
            + "; only orders that have ended can be redacted, cancel it or wait for it to finish");
  }

  /**
   * {@code body} with the shipping address of every object in it that is order {@code id} replaced
   * by {@code address}, every other field kept in its place. Unchanged when it shows no such order
   * or isn't JSON.
   */
  String redactBody(String body, String id, JsonNode address) {
    JsonNode tree;
    try {
      tree = json.readTree(body);
    } catch (JacksonException e) {
      return body;
    }
    return replaceAddress(tree, id, address) ? json.writeValueAsString(tree) : body;
  }

  private static boolean replaceAddress(JsonNode node, String id, JsonNode address) {
    boolean changed = false;
    if (node instanceof ObjectNode obj
        && obj.path("id").isString()
        && obj.path("id").asString().equals(id)
        && obj.has("shipping_address")) {
      obj.set("shipping_address", address.deepCopy());
      changed = true;
    }
    for (JsonNode child : node) {
      changed |= replaceAddress(child, id, address);
    }
    return changed;
  }
}
