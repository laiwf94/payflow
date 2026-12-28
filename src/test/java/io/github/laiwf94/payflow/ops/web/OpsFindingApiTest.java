package io.github.laiwf94.payflow.ops.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.Db;
import io.github.laiwf94.payflow.support.TestKeys;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;

/**
 * Reconciliation findings through the operator API over real sockets: only on the management port
 * and only for operators; listing oldest first with filters and a cursor that neither skips nor
 * repeats while findings arrive; resolve and reopen with every refusal, racing operators, and the
 * trail each one leaves; the open-finding gauges following each action; and the database refusing
 * any change to what a finding says.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OpsFindingApiTest {

  static final String FINDINGS = "/ops/reconciliation/findings";

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired JdbcClient jdbc;
  @Autowired MeterRegistry meters;

  private final Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

  @BeforeEach
  void setUp() {
    Db.truncateAll(jdbc);
  }

  private Api ops() {
    return new Api(managementPort, TestKeys.OPERATOR);
  }

  /**
   * Records a finding as the reconciler would: a short capture ({@code mismatched}), a capture the
   * report lacks ({@code missing}) or a line payflow can't explain ({@code extra}).
   */
  private UUID finding(String provider, String kind, Instant detectedAt) {
    UUID id = UUID.randomUUID();
    UUID order = UUID.randomUUID();
    boolean extra = kind.equals("extra");
    jdbc.sql(
            """
            INSERT INTO reconciliation_findings (id, provider, settlement_date, kind, movement,
                subject, provider_id, payment_reference, order_id, payment_id, expected_minor,
                settled_minor, currency, settled_currency, detected_at)
            VALUES (:id, :provider, :day, :kind, 'capture', :subject, :providerId, :reference,
                :order, :payment, :expected, :settled, 'EUR', :settledCurrency, :at)
            """)
        .param("id", id)
        .param("provider", provider)
        .param("day", LocalDate.ofInstant(detectedAt, ZoneOffset.UTC).minusDays(1))
        .param("kind", kind)
        .param("subject", id.toString())
        .param("providerId", kind.equals("missing") ? null : "pay_" + id)
        .param("reference", order.toString())
        .param("order", extra ? null : order)
        .param("payment", extra ? null : UUID.randomUUID())
        .param("expected", extra ? null : 4999L)
        .param(
            "settled",
            switch (kind) {
              case "missing" -> null;
              case "extra" -> 1200L;
              default -> 4899L;
            })
        .param("settledCurrency", kind.equals("mismatched") ? "EUR" : null)
        .param("at", OffsetDateTime.ofInstant(detectedAt, ZoneOffset.UTC))
        .update();
    return id;
  }

  private UUID finding(String kind, long hoursAgo) {
    return finding("primary", kind, now.minus(hoursAgo, ChronoUnit.HOURS));
  }

  private Api.Response resolve(UUID id, String body, String... headers) {
    return ops().post(FINDINGS + "/" + id + "/resolve", body, headers);
  }

  private Api.Response reopen(UUID id, String body) {
    return ops().post(FINDINGS + "/" + id + "/reopen", body);
  }

  private static List<String> ids(Api.Response r) {
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    List<String> out = new ArrayList<>();
    r.json().get("data").forEach(f -> out.add(f.get("id").asString()));
    return out;
  }

  private void refused(Api.Response r, int status, String code, String message) {
    assertThat(r.status()).as(r.body()).isEqualTo(status);
    assertThat(r.errorCode()).isEqualTo(code);
    assertThat(r.json().get("error").get("message").asString()).contains(message);
  }

  private double gauge(String name, String provider) {
    return meters.get(name).tag("provider", provider).gauge().value();
  }

  @Test
  void onlyOperatorsOnTheManagementPortSeeFindings() {
    UUID id = finding("missing", 5);
    assertThat(new Api(port, TestKeys.OPERATOR).get(FINDINGS).status()).isEqualTo(404);
    assertThat(new Api(port, TestKeys.ACME).post(FINDINGS + "/" + id + "/resolve", "{}").status())
        .isEqualTo(404);
    assertThat(new Api(managementPort, TestKeys.ACME).get(FINDINGS).status()).isEqualTo(401);
    assertThat(
            new Api(managementPort, null)
                .post(
                    FINDINGS + "/" + id + "/resolve",
                    "{\"resolution\":\"corrected\",\"reason\":\"x\"}")
                .status())
        .isEqualTo(401);
    assertThat(
            jdbc.sql("SELECT count(*) FROM reconciliation_finding_actions")
                .query(Long.class)
                .single())
        .isZero();
  }

  @Test
  void findingsAreListedOldestFirstWithEverythingAnOperatorNeeds() {
    UUID newest = finding("extra", 1);
    UUID oldest = finding("mismatched", 50);
    UUID middle = finding("missing", 26);
    UUID other = finding("secondary", "missing", now.minus(30, ChronoUnit.HOURS));

    Api.Response all = ops().get(FINDINGS);
    assertThat(ids(all))
        .containsExactly(oldest.toString(), other.toString(), middle.toString(), newest.toString());
    assertThat(all.json().get("has_more").asBoolean()).isFalse();
    assertThat(all.json().has("next_cursor")).isFalse();

    JsonNode short_ = all.json().get("data").get(0);
    assertThat(short_.get("provider").asString()).isEqualTo("primary");
    assertThat(short_.get("kind").asString()).isEqualTo("mismatched");
    assertThat(short_.get("movement").asString()).isEqualTo("capture");
    assertThat(short_.get("expected_minor").asLong()).isEqualTo(4999);
    assertThat(short_.get("settled_minor").asLong()).isEqualTo(4899);
    assertThat(short_.get("currency").asString()).isEqualTo("EUR");
    assertThat(short_.get("settled_currency").asString()).isEqualTo("EUR");
    assertThat(short_.get("provider_id").asString()).isEqualTo("pay_" + oldest);
    assertThat(short_.get("order_id").asString()).isNotBlank();
    assertThat(short_.get("payment_id").asString()).isNotBlank();
    assertThat(short_.get("settlement_date").asString())
        .isEqualTo(
            LocalDate.ofInstant(now.minus(50, ChronoUnit.HOURS), ZoneOffset.UTC)
                .minusDays(1)
                .toString());
    assertThat(Instant.parse(short_.get("detected_at").asString()))
        .isEqualTo(now.minus(50, ChronoUnit.HOURS));
    assertThat(short_.get("status").asString()).isEqualTo("open");
    assertThat(short_.get("open_seconds").asLong()).isBetween(50 * 3600L, 50 * 3600L + 120);
    assertThat(short_.has("resolution")).as("left out while open").isFalse();
    assertThat(short_.has("resolved_by")).isFalse();
    JsonNode extra = all.json().get("data").get(3);
    assertThat(extra.has("expected_minor")).isFalse();
    assertThat(extra.has("order_id")).isFalse();
    assertThat(extra.get("settled_minor").asLong()).isEqualTo(1200);

    assertThat(ids(ops().get(FINDINGS + "?provider=secondary"))).containsExactly(other.toString());
    assertThat(ids(ops().get(FINDINGS + "?kind=missing")))
        .containsExactly(other.toString(), middle.toString());
    assertThat(ids(ops().get(FINDINGS + "?provider=primary&kind=missing")))
        .containsExactly(middle.toString());
    assertThat(ids(ops().get(FINDINGS + "?provider=nobody"))).isEmpty();

    // The one finding's own view is the listing's, with its (empty) trail.
    Api.Response one = ops().get(FINDINGS + "/" + oldest);
    assertThat(one.status()).isEqualTo(200);
    assertThat(one.json().get("actions").size()).isZero();
    assertThat(one.json().get("kind").asString()).isEqualTo("mismatched");
  }

  @Test
  void pagingNeitherSkipsNorRepeatsWhileFindingsArrive() {
    Set<UUID> seeded = new HashSet<>();
    for (int i = 0; i < 23; i++) {
      // Two findings share each detection time, so the id has to break the tie.
      Instant at = now.minus(100 - i / 2, ChronoUnit.MINUTES);
      seeded.add(finding("primary", i % 3 == 0 ? "extra" : "missing", at));
    }
    List<String> seen = new ArrayList<>();
    String cursor = null;
    int pages = 0;
    do {
      Api.Response r =
          ops().get(FINDINGS + "?limit=5" + (cursor == null ? "" : "&cursor=" + cursor));
      seen.addAll(ids(r));
      pages++;
      // A new finding is detected, later than every one before it.
      finding("primary", "missing", now.plusSeconds(pages));
      boolean more = r.json().get("has_more").asBoolean();
      cursor = more ? r.json().get("next_cursor").asString() : null;
      if (more) {
        assertThat(cursor).isEqualTo(seen.getLast());
      }
    } while (cursor != null && pages < 50);
    assertThat(new HashSet<>(seen)).as("no repeats").hasSameSizeAs(seen);
    assertThat(seen).containsAll(seeded.stream().map(UUID::toString).toList());
    // The order is (detected_at, id), as the cursor assumes.
    List<String> expected =
        jdbc.sql("SELECT id::text FROM reconciliation_findings ORDER BY detected_at, id")
            .query(String.class)
            .list();
    assertThat(seen).isEqualTo(expected.subList(0, seen.size()));
  }

  @Test
  void aBadListingIsRefused() {
    refused(ops().get(FINDINGS + "?status=closed"), 400, "invalid_request", "status is open");
    refused(ops().get(FINDINGS + "?kind=short"), 400, "invalid_request", "kind is missing");
    refused(ops().get(FINDINGS + "?provider=Prime%20Pay"), 400, "invalid_request", "provider");
    refused(ops().get(FINDINGS + "?limit=0"), 400, "invalid_request", "limit is 1 to 500");
    refused(ops().get(FINDINGS + "?limit=501"), 400, "invalid_request", "limit is 1 to 500");
    refused(ops().get(FINDINGS + "?limit=many"), 400, "invalid_request", "limit is 1 to 500");
    refused(ops().get(FINDINGS + "?cursor=abc"), 400, "invalid_request", "next_cursor");
    refused(
        ops().get(FINDINGS + "?cursor=" + UUID.randomUUID()),
        400,
        "invalid_request",
        "next_cursor");
    refused(ops().get(FINDINGS + "/" + UUID.randomUUID()), 404, "finding_not_found", "no recon");
    refused(ops().get(FINDINGS + "/not-a-uuid"), 404, "finding_not_found", "no reconciliation");
  }

  @Test
  void anOperatorResolvesAFindingAndCanReopenIt() {
    UUID id = finding("mismatched", 40);
    UUID untouched = finding("missing", 30);

    Api.Response r =
        resolve(
            id,
            "{\"resolution\":\"written_off\",\"reason\":\"  the provider's fee, agreed in the"
                + " contract  \"}",
            "X-Request-Id",
            "finding-req-1");
    assertThat(r.status()).as(r.body()).isEqualTo(200);
    JsonNode v = r.json();
    assertThat(v.get("status").asString()).isEqualTo("resolved");
    assertThat(v.get("resolution").asString()).isEqualTo("written_off");
    assertThat(v.get("resolution_reason").asString())
        .isEqualTo("the provider's fee, agreed in the contract");
    assertThat(v.get("resolved_by").asString()).isEqualTo("ops");
    Instant resolvedAt = Instant.parse(v.get("resolved_at").asString());
    assertThat(resolvedAt).isAfterOrEqualTo(now);
    assertThat(v.get("open_seconds").asLong()).isBetween(40 * 3600L, 40 * 3600L + 120);
    JsonNode action = v.get("action");
    assertThat(action.get("action").asString()).isEqualTo("resolve");
    assertThat(action.get("resolution").asString()).isEqualTo("written_off");
    assertThat(action.get("operator").asString()).isEqualTo("ops");
    assertThat(action.get("request_id").asString()).isEqualTo("finding-req-1");
    assertThat(Instant.parse(action.get("created_at").asString())).isEqualTo(resolvedAt);

    // Resolved findings leave the default listing and show under status=resolved.
    assertThat(ids(ops().get(FINDINGS))).containsExactly(untouched.toString());
    assertThat(ids(ops().get(FINDINGS + "?status=resolved"))).containsExactly(id.toString());
    assertThat(ids(ops().get(FINDINGS + "?status=all")))
        .containsExactly(id.toString(), untouched.toString());

    // Deciding again needs a reopen first.
    refused(
        resolve(id, "{\"resolution\":\"corrected\",\"reason\":\"provider rebooked it\"}"),
        409,
        "finding_state",
        "already resolved");
    refused(reopen(untouched, "{\"reason\":\"why not\"}"), 409, "finding_state", "is open");

    Api.Response reopened = reopen(id, "{\"reason\":\"the fee was not in the contract\"}");
    assertThat(reopened.status()).as(reopened.body()).isEqualTo(200);
    assertThat(reopened.json().get("status").asString()).isEqualTo("open");
    assertThat(reopened.json().has("resolution")).isFalse();
    assertThat(reopened.json().get("action").get("action").asString()).isEqualTo("reopen");
    assertThat(reopened.json().get("action").has("resolution")).isFalse();

    Api.Response corrected =
        resolve(id, "{\"resolution\":\"corrected\",\"reason\":\"provider rebooked the line\"}");
    assertThat(corrected.status()).as(corrected.body()).isEqualTo(200);
    assertThat(corrected.json().get("resolution").asString()).isEqualTo("corrected");

    // The finding's trail: every decision in order, the first one's request id kept.
    JsonNode trail = ops().get(FINDINGS + "/" + id).json().get("actions");
    assertThat(trail.size()).isEqualTo(3);
    assertThat(trail.get(0).get("action").asString()).isEqualTo("resolve");
    assertThat(trail.get(0).get("resolution").asString()).isEqualTo("written_off");
    assertThat(trail.get(0).get("request_id").asString()).isEqualTo("finding-req-1");
    assertThat(trail.get(1).get("action").asString()).isEqualTo("reopen");
    assertThat(trail.get(1).get("reason").asString()).isEqualTo("the fee was not in the contract");
    assertThat(trail.get(2).get("resolution").asString()).isEqualTo("corrected");
    assertThat(ops().get(FINDINGS + "/" + untouched).json().get("actions").size()).isZero();
  }

  @Test
  void aBadActionIsRefusedAndRecordsNothing() {
    UUID id = finding("missing", 3);
    refused(resolve(id, null), 400, "invalid_request", "the body is");
    refused(resolve(id, "not json"), 400, "invalid_request", "the body is");
    refused(resolve(id, "{\"reason\":\"no decision\"}"), 400, "invalid_request", "resolution is");
    refused(
        resolve(id, "{\"resolution\":\"ignored\",\"reason\":\"x\"}"),
        400,
        "invalid_request",
        "resolution is corrected, written_off or not_an_error");
    refused(
        resolve(id, "{\"resolution\":\"corrected\",\"reason\":\"   \"}"),
        400,
        "invalid_request",
        "reason is required");
    refused(
        resolve(id, "{\"resolution\":\"corrected\",\"reason\":\"" + "x".repeat(501) + "\"}"),
        400,
        "invalid_request",
        "1 to 500");
    refused(
        resolve(id, "{\"resolution\":\"corrected\"}"),
        400,
        "invalid_request",
        "reason is required");
    refused(reopen(id, "{}"), 400, "invalid_request", "reason is required");
    refused(
        reopen(id, "{\"resolution\":\"corrected\",\"reason\":\"x\"}"),
        400,
        "invalid_request",
        "only a reason");
    refused(
        resolve(UUID.randomUUID(), "{\"resolution\":\"corrected\",\"reason\":\"x\"}"),
        404,
        "finding_not_found",
        "no reconciliation finding");
    refused(
        ops()
            .post(
                FINDINGS + "/1-2-3-4-5/resolve", "{\"resolution\":\"corrected\",\"reason\":\"x\"}"),
        404,
        "finding_not_found",
        "no reconciliation finding");
    refused(
        reopen(UUID.randomUUID(), "{\"reason\":\"x\"}"),
        404,
        "finding_not_found",
        "no reconciliation finding");
    assertThat(
            jdbc.sql("SELECT count(*) FROM reconciliation_finding_actions")
                .query(Long.class)
                .single())
        .isZero();
    assertThat(ops().get(FINDINGS + "/" + id).json().get("status").asString()).isEqualTo("open");
  }

  @Test
  void operatorsRacingToResolveOneFindingResolveItOnce() throws Exception {
    UUID id = finding("extra", 12);
    int racers = 8;
    CountDownLatch go = new CountDownLatch(1);
    List<Future<Api.Response>> answers = new ArrayList<>();
    try (ExecutorService pool = Executors.newFixedThreadPool(racers)) {
      for (int i = 0; i < racers; i++) {
        String resolution = i % 2 == 0 ? "not_an_error" : "corrected";
        answers.add(
            pool.submit(
                () -> {
                  go.await();
                  return resolve(
                      id, "{\"resolution\":\"" + resolution + "\",\"reason\":\"racer\"}");
                }));
      }
      go.countDown();
      int done = 0;
      String winner = null;
      for (Future<Api.Response> a : answers) {
        Api.Response r = a.get();
        if (r.status() == 200) {
          done++;
          winner = r.json().get("resolution").asString();
        } else {
          refused(r, 409, "finding_state", "already resolved");
        }
      }
      assertThat(done).isEqualTo(1);
      assertThat(
              jdbc.sql(
                      "SELECT resolution FROM reconciliation_finding_actions WHERE finding_id = :id")
                  .param("id", id)
                  .query(String.class)
                  .list())
          .containsExactly(winner);
      assertThat(
              jdbc.sql("SELECT resolution FROM reconciliation_findings WHERE id = :id")
                  .param("id", id)
                  .query(String.class)
                  .single())
          .isEqualTo(winner);
    }
  }

  @Test
  void theGaugesFollowEveryResolveAndReopen() {
    // Every provider with a report has both series from the start.
    assertThat(gauge("payflow.reconciliation.open_findings", "secondary")).isZero();
    UUID old = finding("missing", 80);
    finding("extra", 2);
    finding("secondary", "mismatched", now.minus(1, ChronoUnit.HOURS));
    // The first resolve counts again at once: no waiting for the next sample.
    UUID young = finding("mismatched", 1);
    assertThat(resolve(young, "{\"resolution\":\"corrected\",\"reason\":\"rebooked\"}").status())
        .isEqualTo(200);
    assertThat(gauge("payflow.reconciliation.open_findings", "primary")).isEqualTo(2);
    assertThat(gauge("payflow.reconciliation.open_findings", "secondary")).isEqualTo(1);
    assertThat(gauge("payflow.reconciliation.oldest_open_finding_age", "primary"))
        .isCloseTo(80 * 3600, within(120.0));
    assertThat(gauge("payflow.reconciliation.oldest_open_finding_age", "secondary"))
        .isCloseTo(3600, within(120.0));

    // Resolving the oldest moves the age to the next one; reopening it moves it back.
    assertThat(resolve(old, "{\"resolution\":\"written_off\",\"reason\":\"too small\"}").status())
        .isEqualTo(200);
    assertThat(gauge("payflow.reconciliation.open_findings", "primary")).isEqualTo(1);
    assertThat(gauge("payflow.reconciliation.oldest_open_finding_age", "primary"))
        .isCloseTo(2 * 3600, within(120.0));
    assertThat(reopen(old, "{\"reason\":\"not too small after all\"}").status()).isEqualTo(200);
    assertThat(gauge("payflow.reconciliation.oldest_open_finding_age", "primary"))
        .isCloseTo(80 * 3600, within(120.0));
  }

  @Test
  void theDatabaseKeepsWhatAFindingSaysAndEveryDecision() {
    UUID id = finding("mismatched", 6);
    assertThat(resolve(id, "{\"resolution\":\"corrected\",\"reason\":\"rebooked\"}").status())
        .isEqualTo(200);
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE reconciliation_findings SET settled_minor = 4999 WHERE id = :id")
                    .param("id", id)
                    .update())
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .hasMessageContaining("only the resolution");
    assertThatThrownBy(
            () ->
                jdbc.sql("DELETE FROM reconciliation_findings WHERE id = :id")
                    .param("id", id)
                    .update())
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .hasMessageContaining("never deleted");
    assertThatThrownBy(
            () -> jdbc.sql("UPDATE reconciliation_finding_actions SET reason = 'other'").update())
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .hasMessageContaining("append-only");
    assertThatThrownBy(() -> jdbc.sql("DELETE FROM reconciliation_finding_actions").update())
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .hasMessageContaining("append-only");
    // A resolution is all four columns or none, and one of the three decisions.
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE reconciliation_findings SET resolved_by = NULL WHERE id = :id")
                    .param("id", id)
                    .update())
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .hasMessageContaining("reconciliation_findings_resolved");
    assertThatThrownBy(
            () ->
                jdbc.sql("UPDATE reconciliation_findings SET resolution = 'ignored' WHERE id = :id")
                    .param("id", id)
                    .update())
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .hasMessageContaining("reconciliation_findings_resolution");
    assertThatThrownBy(
            () ->
                jdbc.sql(
                        """
                        INSERT INTO reconciliation_finding_actions (id, finding_id, action,
                            resolution, operator, reason, created_at)
                        VALUES (gen_random_uuid(), :id, 'reopen', 'corrected', 'ops', 'x', now())
                        """)
                    .param("id", id)
                    .update())
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .hasMessageContaining("reconciliation_finding_actions_resolution");
  }
}
