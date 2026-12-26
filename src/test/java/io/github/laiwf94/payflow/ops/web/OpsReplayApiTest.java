package io.github.laiwf94.payflow.ops.web;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.outbox.EventReplays;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;

/**
 * Event replays through the operator API over real sockets: only on the management port and only
 * for operators, every rule a replay must meet, and pause, resume and cancel with their refusals.
 * The replayer is off in tests, so a replay stays where the API puts it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OpsReplayApiTest {

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired JdbcClient jdbc;

  private final Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
  }

  private Api ops() {
    return new Api(managementPort, TestKeys.OPERATOR);
  }

  private static String body(String topic, Instant from, Instant to, String extra) {
    return "{\"topic\":\""
        + topic
        + "\",\"from\":\""
        + from
        + "\",\"to\":\""
        + to
        + "\",\"reason\":\"rebuild the search index\""
        + extra
        + "}";
  }

  private Api.Response create(String extra) {
    return ops()
        .post(
            "/ops/event-replays",
            body("rebuild.orders", now.minus(Duration.ofDays(1)), now.minusSeconds(60), extra),
            "X-Request-Id",
            "replay-req-1");
  }

  private void refused(Api.Response r, int status, String code, String message) {
    assertThat(r.status()).as(r.body()).isEqualTo(status);
    assertThat(r.errorCode()).isEqualTo(code);
    assertThat(r.json().get("error").get("message").asString()).contains(message);
  }

  @Test
  void onlyOperatorsOnTheManagementPortCanReplay() {
    assertThat(new Api(port, TestKeys.OPERATOR).get("/ops/event-replays").status()).isEqualTo(404);
    assertThat(new Api(port, TestKeys.ACME).post("/ops/event-replays", "{}").status())
        .isEqualTo(404);
    assertThat(new Api(managementPort, TestKeys.ACME).get("/ops/event-replays").status())
        .isEqualTo(401);
    assertThat(new Api(managementPort, null).post("/ops/event-replays", "{}").status())
        .isEqualTo(401);
  }

  @Test
  void anOperatorStartsAReplayAndFollowsItsCursor() {
    Api.Response r = create(",\"rate\":250");
    assertThat(r.status()).as(r.body()).isEqualTo(201);
    JsonNode v = r.json();
    String id = v.get("id").asString();
    assertThat(v.get("topic").asString()).isEqualTo("rebuild.orders");
    assertThat(Instant.parse(v.get("from").asString())).isEqualTo(now.minus(Duration.ofDays(1)));
    assertThat(Instant.parse(v.get("to").asString())).isEqualTo(now.minusSeconds(60));
    assertThat(v.get("rate").asInt()).isEqualTo(250);
    assertThat(v.get("state").asString()).isEqualTo("running");
    assertThat(v.get("cursor").asString()).isEqualTo("0");
    assertThat(v.get("replayed").asLong()).isZero();
    assertThat(v.get("leased").asBoolean()).isFalse();
    assertThat(v.get("requested_by").asString()).isEqualTo("ops");
    assertThat(v.get("updated_by").asString()).isEqualTo("ops");
    assertThat(v.get("reason").asString()).isEqualTo("rebuild the search index");
    assertThat(v.get("request_id").asString()).isEqualTo("replay-req-1");
    assertThat(v.has("finished_at")).as("left out until it finishes").isFalse();

    Api.Response got = ops().get("/ops/event-replays/" + id);
    assertThat(got.status()).isEqualTo(200);
    assertThat(got.json()).isEqualTo(v);

    // The default rate, and a cursor from an earlier replay to start after.
    Api.Response second = create(",\"after\":\"1234\"");
    assertThat(second.status()).as(second.body()).isEqualTo(201);
    assertThat(second.json().get("rate").asInt()).isEqualTo(500);
    assertThat(second.json().get("cursor").asString()).isEqualTo("1234");

    Api.Response list = ops().get("/ops/event-replays");
    assertThat(list.status()).isEqualTo(200);
    List<String> ids = new ArrayList<>();
    list.json().get("data").forEach(x -> ids.add(x.get("id").asString()));
    assertThat(ids).containsExactly(second.json().get("id").asString(), id);
    Instant windowStart = Instant.parse(list.json().get("window_start").asString());
    assertThat(windowStart)
        .isBetween(
            now.minus(Duration.ofDays(7)).plus(EventReplays.WINDOW_MARGIN).minusSeconds(5),
            Instant.now().minus(Duration.ofDays(7)).plus(EventReplays.WINDOW_MARGIN));
    assertThat(ops().get("/ops/event-replays?limit=1").json().get("data").size()).isEqualTo(1);
    refused(ops().get("/ops/event-replays?limit=0"), 400, "invalid_request", "limit is 1 to 200");
    refused(ops().get("/ops/event-replays?limit=x"), 400, "invalid_request", "limit");
  }

  @Test
  void pauseResumeAndCancelMoveAReplayAndRefuseWhatDoesNotApply() {
    String id = create("").json().get("id").asString();
    refused(
        ops().post("/ops/event-replays/" + id + "/resume", null),
        409,
        "event_replay_state",
        "the replay is running; it can't be made running");
    Api.Response paused = ops().post("/ops/event-replays/" + id + "/pause", null);
    assertThat(paused.status()).as(paused.body()).isEqualTo(200);
    assertThat(paused.json().get("state").asString()).isEqualTo("paused");
    Api.Response resumed = ops().post("/ops/event-replays/" + id + "/resume", null);
    assertThat(resumed.json().get("state").asString()).isEqualTo("running");
    Api.Response cancelled = ops().post("/ops/event-replays/" + id + "/cancel", null);
    assertThat(cancelled.status()).isEqualTo(200);
    assertThat(cancelled.json().get("state").asString()).isEqualTo("cancelled");
    assertThat(Instant.parse(cancelled.json().get("finished_at").asString()))
        .isAfter(now.minusSeconds(1));
    refused(
        ops().post("/ops/event-replays/" + id + "/pause", null),
        409,
        "event_replay_state",
        "the replay is cancelled");

    UUID missing = UUID.randomUUID();
    refused(
        ops().post("/ops/event-replays/" + missing + "/cancel", null),
        404,
        "event_replay_not_found",
        "no event replay " + missing);
    refused(
        ops().post("/ops/event-replays/1-2-3-4-5/pause", null),
        404,
        "event_replay_not_found",
        "no event replay 1-2-3-4-5");
    refused(ops().get("/ops/event-replays/" + missing), 404, "event_replay_not_found", "no event");
    refused(ops().get("/ops/event-replays/nope"), 404, "event_replay_not_found", "no event");
  }

  @Test
  void aReplayMustMeetEveryRule() {
    Instant from = now.minus(Duration.ofDays(1));
    Instant to = now.minusSeconds(60);
    refused(ops().post("/ops/event-replays", null), 400, "invalid_request", "required");
    refused(ops().post("/ops/event-replays", "{nope"), 400, "invalid_request", "the body is");
    refused(
        ops().post("/ops/event-replays", "{\"topic\":\"x\"}"),
        400,
        "invalid_request",
        "topic, from and to are required");
    refused(
        ops().post("/ops/event-replays", body("x", from, to, "").replace("Z\"", "\"")),
        400,
        "invalid_request",
        "RFC 3339");
    refused(
        ops().post("/ops/event-replays", body("bad topic", from, to, "")),
        400,
        "invalid_request",
        "topic is 1-249 characters");
    refused(
        ops().post("/ops/event-replays", body("..", from, to, "")),
        400,
        "invalid_request",
        "topic is 1-249 characters");
    refused(
        ops().post("/ops/event-replays", body("x".repeat(250), from, to, "")),
        400,
        "invalid_request",
        "topic is 1-249 characters");
    refused(
        ops().post("/ops/event-replays", body("payflow.order-events", from, to, "")),
        400,
        "invalid_request",
        "a topic of its own");
    refused(
        ops().post("/ops/event-replays", body("payflow.ops-events", from, to, "")),
        400,
        "invalid_request",
        "a topic of its own");
    refused(
        ops().post("/ops/event-replays", body("x", to, from, "")),
        400,
        "invalid_request",
        "from must be before to");
    refused(
        ops().post("/ops/event-replays", body("x", from, from, "")),
        400,
        "invalid_request",
        "from must be before to");
    refused(
        ops().post("/ops/event-replays", body("x", from, now.plusSeconds(3600), "")),
        400,
        "invalid_request",
        "to can't be in the future");
    refused(
        ops().post("/ops/event-replays", body("x", now.minus(Duration.ofDays(7)), to, "")),
        422,
        "outside_replay_window",
        "sent events are kept for PT168H");
    refused(create(",\"rate\":0"), 400, "invalid_request", "rate is 1 to 5000");
    refused(create(",\"rate\":5001"), 400, "invalid_request", "rate is 1 to 5000");
    refused(create(",\"after\":\"-1\""), 400, "invalid_request", "after is a cursor");
    refused(create(",\"after\":\"abc\""), 400, "invalid_request", "after is a cursor");
    refused(
        ops()
            .post(
                "/ops/event-replays",
                body("x", from, to, "").replace("rebuild the search index", "  ")),
        400,
        "invalid_request",
        "reason is required");
    refused(
        ops()
            .post(
                "/ops/event-replays",
                body("x", from, to, "").replace("rebuild the search index", "r".repeat(501))),
        400,
        "invalid_request",
        "reason is required");
    // An offset other than Z is the same instant.
    Api.Response offset =
        ops()
            .post(
                "/ops/event-replays",
                body("x", from, to, "").replace(from.toString(), "2000-01-01T08:00:00+08:00"));
    refused(offset, 422, "outside_replay_window", "the earliest a replay can start");
    assertThat(jdbc.sql("SELECT count(*) FROM event_replays").query(Integer.class).single())
        .isZero();
  }
}
