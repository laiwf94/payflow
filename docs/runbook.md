# Runbook

One entry per alert in [monitoring/prometheus/alerts.yml](../monitoring/prometheus/alerts.yml),
in the same order. Each alert's `runbook_url` annotation links to its entry here, so Prometheus,
Alertmanager and Grafana show the link next to the alert. Every entry has four parts:

- **Symptom**: what fired and what a customer or merchant notices.
- **Query**: PromQL to paste into Prometheus or Grafana Explore, and where it helps, read-only
  SQL to run against payflow's database.
- **Likely causes**: most common first.
- **Safe actions**: what to do, and what not to do. Nothing here asks you to edit a row by hand.

`MonitoringContractTest` holds this file to the alerts and to the application: every alert has
an entry and links to it, every entry belongs to an alert and has all four parts, every PromQL
query reads metrics and labels the application really exposes, and every SQL query is a `SELECT`
that the database plans against the current schema.

## Before you start

The operator API is on the management port (`127.0.0.1:8081` unless
`PAYFLOW_MANAGEMENT_ADDRESS` says otherwise) and needs an operator key from
`PAYFLOW_OPERATOR_KEYS` (`payflow keygen <name>` makes one). The examples assume:

```sh
OPS=http://127.0.0.1:8081/ops
AUTH="Authorization: Bearer $PAYFLOW_OPERATOR_KEY"
```

To act on one order:

```sh
curl -s -H "$AUTH" "$OPS/orders/$ID"              # version, attempt, step age, lease, traceparent
curl -s -H "$AUTH" -H 'Content-Type: application/json' -X POST "$OPS/orders/$ID/retry" \
  -d '{"expected_version": 7, "reason": "provider healthy again, INC-123"}'
curl -s -H "$AUTH" "$OPS/orders/$ID/actions"      # what operators have done to it
```

Both actions are fenced: a stale `expected_version` is `409 version_conflict` and an order a
worker is working on right now is `409 order_leased`. Read the order again and decide again; never
work around a refusal. Every action that goes through is recorded with your key's name and your
reason, so write a reason someone can follow later (what you saw, the incident or ticket).

To follow an order, search the logs for the `trace_id` in its `traceparent` (the 32 hex digits
after `00-`). That finds the request that created it, every saga pass, every provider call and
the consumer's lines, and the provider's own logs carry the same id in the `traceparent` header
payflow sent.

On the compose stack, `docker compose exec postgres psql -U payflow payflow` opens the database
for the SQL queries below. Run them on a replica where you have one.

## PayflowInstanceDown

**Symptom.** Prometheus has not scraped one instance for 2 minutes. That instance serves no
requests; the load balancer should have taken it out of rotation already (its `/readyz` fails
along with everything else). Orders it was working on stop until their leases run out.

**Query.**

```promql
up{job="payflow"}
```

```promql
sum by (instance) (payflow_saga_in_flight{application="payflow"})
```

**Likely causes.**
- The process exited. The image runs with `-XX:+ExitOnOutOfMemoryError`, so an out-of-memory
  error ends the process rather than leaving it half-alive: look for `OutOfMemoryError` at the
  end of its log, and see [PayflowHeapPressure](#payflowheappressure).
- The container was stopped, rescheduled or killed by its memory limit (exit code 137).
- The process runs but the scrape can't reach it: the management port binds to `127.0.0.1` by
  default, so a Prometheus on another host needs `PAYFLOW_MANAGEMENT_ADDRESS` set, and a network
  policy or a changed target in `prometheus.yml` can cut it off.
- It failed at startup: a Flyway migration that could not take its lock, a bad setting (every
  properties record checks its limits and refuses to start on a bad value), or no database.

**Safe actions.**
- Check `GET /livez` on the public port. If it answers, the process is alive and only the scrape
  is broken: fix the network or the scrape target, nothing else.
- Otherwise restart it. Nothing needs cleaning up first: its claimed orders come back to the
  other instances once their 30 s lease (`payflow.saga.lease`) runs out, and a step that may have
  half happened is retried as a recovery, which asks the dependency before acting again.
- If it keeps dying, read the last lines of its log before restarting it again; a crash loop
  that starts right after a deploy is a reason to roll back.
- Don't shorten the lease to win back time: a lease shorter than the slowest step lets two
  workers run the same step.

## PayflowOrdersStuck

**Symptom.** Live orders in a forward state (`PENDING`, `INVENTORY_RESERVED`,
`PAYMENT_AUTHORIZED`, `PAYMENT_CAPTURED`) whose current step started more than 15 minutes ago
(`payflow.ops.stuck-after`). Customers wait for a confirmation or a shipment that doesn't come.
Manual-capture orders parked until the merchant captures are waiting, not stuck, and are not
counted.

**Query.**

```promql
max by (state) (payflow_orders_stuck{application="payflow"})
```

```promql
max by (state) (payflow_orders_oldest_step_age_seconds{application="payflow"})
```

```promql
sum by (dependency) (rate(payflow_dependency_pause_rejected_total{application="payflow"}[5m]))
  + sum by (dependency) (rate(payflow_dependency_bulkhead_rejected_total{application="payflow"}[5m]))
```

Then list them, longest first; `min_attempts` separates orders that keep failing from orders
nothing has picked up:

```sh
curl -s -H "$AUTH" "$OPS/orders/stuck?state=PAYMENT_CAPTURED&limit=20"
curl -s -H "$AUTH" "$OPS/orders/stuck?min_attempts=5"
```

**Likely causes.**
- A dependency is down, slow or asking payflow to back off, and the step keeps retrying with
  backoff (high `attempt`). The state names the dependency: `PENDING` waits on inventory,
  `INVENTORY_RESERVED` on the payment provider's authorization, `PAYMENT_AUTHORIZED` on its
  capture, `PAYMENT_CAPTURED` on the carrier.
- No worker is picking orders up (low `attempt`, `next_attempt_at` in the past): every instance
  has the saga off (`payflow.saga.enabled`), or the instances are down or can't reach the
  database.
- A step fails the same way every time on one order, for example a dependency that refuses its
  data. Its `failure_message` and its trace say why.

**Safe actions.**
- Fix what the orders wait on first; the saga resumes them by itself, with the backoff they have
  reached (at most 30 s, `payflow.saga.backoff-cap`).
- Once the dependency is healthy, `retry` an order to run its step now with a fresh budget.
  Retry is always safe: it changes when the step runs, not what it does.
- `resolve` an order only when its step can't succeed and the customer should not wait any
  longer. It sends the order down its compensation path (stock released, authorization voided,
  charge refunded) and the merchant sees `failure.code: operator_resolved`. It is final.
- A `409 order_leased` means a worker is in the middle of the step: leave it and look again after
  `lease_until`.
- Don't move orders with SQL. The fenced actions write the outbox event, the timers and the audit
  row together; an `UPDATE` does none of that.

## PayflowCompensationStuck

**Symptom.** Live orders in a compensating state (`RELEASING_INVENTORY`, `REVERSING_PAYMENT`,
`CANCELLING_SHIPMENT`) for more than 15 minutes. A compensation retries until it succeeds, so
until it does the customer may have money captured or stock held for an order they won't get.
This is critical because the customer is out of pocket.

**Query.**

```promql
max by (state) (payflow_orders_stuck{application="payflow",state=~"CANCELLING_SHIPMENT|REVERSING_PAYMENT|RELEASING_INVENTORY"})
```

```promql
sum by (operation) (increase(payflow_payment_unknown_outcomes_total{application="payflow",operation=~"reverse|refund"}[1h]))
```

```sh
curl -s -H "$AUTH" "$OPS/orders/stuck?state=REVERSING_PAYMENT&state=CANCELLING_SHIPMENT&state=RELEASING_INVENTORY"
```

**Likely causes.**
- The dependency that has to undo the work is down or refusing: the payment provider for
  `REVERSING_PAYMENT`, the carrier for `CANCELLING_SHIPMENT`, inventory for
  `RELEASING_INVENTORY`.
- The provider refuses the reversal itself (an authorization it has already expired, a capture
  it won't refund); the order's trace shows the answer each attempt got.
- The same worker outage as for [PayflowOrdersStuck](#payflowordersstuck).

**Safe actions.**
- Repair what the compensation waits on, then `retry` the orders. A compensation that had backed
  off to minutes between tries starts again from the shortest wait.
- Don't `resolve` them: the API refuses (`409 not_resolvable`), because skipping a compensation
  could leave the customer's money captured or the stock held.
- If the provider will never accept the reversal, take it to whoever owns the provider account:
  the money has to be returned there, by hand, and recorded. Leave the order where it is so the
  record shows what happened.

## PayflowOutboxBacklog

**Symptom.** The oldest unpublished event in the outbox is over 2 minutes old: events are not
reaching Kafka. Orders still complete and the API still answers, but order timelines
(`GET /v1/orders/{id}/events`) and merchants' webhooks fall behind.

**Query.**

```promql
max(payflow_outbox_oldest_age_seconds{application="payflow"})
```

```promql
max(payflow_outbox_pending{application="payflow"})
```

```promql
sum by (instance) (rate(payflow_outbox_published_total{application="payflow"}[5m]))
```

```sql
SELECT count(*) AS unpublished, min(created_at) AS oldest
FROM outbox
WHERE published_at IS NULL;
```

With `payflow.outbox.relay.mode=wal` the stream relay leaves `published_at` empty, and an event
counts as sent once its transaction is in the snapshot the relay last recorded:

```sql
SELECT count(*) AS unsent, min(o.created_at) AS oldest, max(s.sent_at) AS snapshot_recorded
FROM outbox o, outbox_wal_slots s
WHERE o.published_at IS NULL
  AND (o.xid IS NULL OR NOT coalesce(pg_visible_in_snapshot(o.xid, s.sent_snapshot), false));
```

A `snapshot_recorded` that stops moving while events are written means the relay isn't confirming:
check `payflow_outbox_wal_lag_seconds` and the `WAL relay failed` log lines.

**Likely causes.**
- The Kafka broker is down, unreachable or refusing writes (a full disk, lost leadership for the
  topic's partitions). Each instance logs `outbox relay failed, will retry` with the reason.
- Every instance has the relay off (`payflow.outbox.enabled=false`).
- The relay is running but slower than orders are written: published per second is well above
  zero but the backlog still grows.

**Safe actions.**
- Fix the broker. The relay retries on its own and sends the backlog in order, per order, once
  Kafka answers; nothing has to be replayed.
- Don't delete or mark outbox rows by hand. An event that is never published never reaches the
  timeline or any webhook, and nothing will tell you it was skipped.
- Readiness doesn't depend on Kafka, so instances stay in rotation and keep taking orders during
  a broker outage. That is intended: don't restart them to "unstick" the relay.

## PayflowApiErrors

**Symptom.** More than 2% of `/v1` requests answered 5xx for 5 minutes. Merchants see failed
requests; a retried POST with its `Idempotency-Key` is safe, because a 5xx rolls everything back.

**Query.**

```promql
sum by (status, uri) (rate(http_server_requests_seconds_count{application="payflow",uri=~"/v1/.*",status=~"5.."}[5m]))
```

```promql
max by (instance) (hikaricp_connections_pending{application="payflow"})
```

**Likely causes.**
- `503 unavailable`: the database can't be reached, is paused or failing over. `/readyz` fails
  at the same time, so a load balancer takes the instance out of rotation. See
  [PayflowDatabaseConnectionTimeouts](#payflowdatabaseconnectiontimeouts).
- `500 internal`: a bug. Each one is logged with its request id and stack trace; search the logs
  for the `request_id` the merchant got in the error body.
- `500 internal` on reads of orders, right after a deploy that changed `PAYFLOW_SECRET_KEYS`:
  the instance lacks a key that sealed some addresses (`secret key <id> is not configured` in the
  log). Put the missing key back in its list as a retired key; nothing was lost. Remove a key
  only once `payflow_reencrypt_pending` reads 0 everywhere (DESIGN.md, "Rotation").
- One route only: a recent change to that route. Compare the start of the errors with the last
  deploy.

**Safe actions.**
- For 503s, fix the database; instances recover by themselves once it answers.
- For 500s on a fresh deploy, roll back first and investigate afterwards. A 500 commits nothing,
  so no order is left half-made.
- Don't raise the pool size to make 503s go away when the database itself is down; that only
  makes more connections fail at once.

## PayflowApiLatencyHigh

**Symptom.** The `/v1` p99 has been over 250 ms for 10 minutes (the target is 50 ms). Merchants'
checkouts are slow.

**Query.**

```promql
histogram_quantile(0.99, sum by (le, uri) (rate(http_server_requests_seconds_bucket{application="payflow",uri=~"/v1/.*"}[5m])))
```

```promql
max by (instance) (hikaricp_connections_active{application="payflow"})
  / max by (instance) (hikaricp_connections_max{application="payflow"})
```

```promql
sum by (instance) (payflow_saga_in_flight{application="payflow"})
```

```promql
sum by (instance) (rate(payflow_api_rate_limited_total{application="payflow"}[5m]))
```

**Likely causes.**
- The database is slow (I/O, vacuum, a long-running query holding locks), so requests wait on
  queries or on a free connection.
- The pool is too small for the load: active connections sit at the maximum
  (`PAYFLOW_DB_POOL`, 20 by default) and threads queue.
- The instance's CPU is saturated: more load than it was sized for, or a long garbage
  collection (see [PayflowHeapPressure](#payflowheappressure)).
- One route only: look at the route in the first query before anything else.

**Safe actions.**
- Find the slow part before changing anything: the database (`pg_stat_activity`), the pool, or
  the CPU.
- Add instances if CPU is the limit; each instance's rate limit and saga bound are per instance,
  so adding one adds capacity without changing any merchant's limit.
- Raise `PAYFLOW_DB_POOL` only if the database has room for the extra connections on every
  instance at once.

## PayflowDatabaseConnectionTimeouts

**Symptom.** Requests or workers on an instance gave up waiting 5 s for a pooled connection in
the last 5 minutes. Those requests answered `503 unavailable` and those workers retry later.

**Query.**

```promql
sum by (instance) (increase(hikaricp_connections_timeout_total{application="payflow"}[5m]))
```

```promql
max by (instance) (hikaricp_connections_active{application="payflow"})
```

```promql
max by (instance) (hikaricp_connections_pending{application="payflow"})
```

**Likely causes.**
- The database is unreachable, paused, restarting or failing over. Every instance times out at
  once.
- One instance only: its network path to the database, or its pool exhausted by its own load.
- Connections are all busy because queries got slow, and new requests wait out the 5 s
  `connection-timeout`.

**Safe actions.**
- If every instance is affected, look at the database first: is it up, is it accepting
  connections, is it at `max_connections`?
- If one instance is affected and the others are fine, restarting it is safe; its leases go back
  to the others.
- Don't raise the 5 s connection timeout: it is what lets `/readyz` answer 503 instead of
  hanging, so a load balancer can take the instance out.

## PayflowDatabasePoolSaturated

**Symptom.** Threads on an instance have queued for a pooled connection for 5 minutes. Nothing
has failed yet, but requests and saga steps are waiting on the pool and latency rises.

**Query.**

```promql
max by (instance) (hikaricp_connections_pending{application="payflow"})
```

```promql
max by (instance) (hikaricp_connections_active{application="payflow"})
  / max by (instance) (hikaricp_connections_max{application="payflow"})
```

```promql
sum by (instance) (rate(http_server_requests_seconds_count{application="payflow",uri=~"/v1/.*"}[5m]))
```

**Likely causes.**
- More load than the pool was sized for: requests per second have grown and the pool (20 by
  default) hasn't.
- Slow queries hold connections longer: check `pg_stat_activity` for long-running statements and
  lock waits.
- A burst of saga work after an outage, as every waiting order becomes due at once. This drains
  by itself.

**Safe actions.**
- If it follows an outage and is falling, wait.
- Raise `PAYFLOW_DB_POOL` or add instances, but only within what the database can take across
  all instances.
- Don't kill payflow's database sessions to free connections: the transactions roll back, and
  the requests behind them fail.

## PayflowProviderBackoff

**Symptom.** A dependency has been answering 429 or 503 with `Retry-After` for 10 minutes, and
payflow is holding calls to it back for the time it asked (capped at 60 s per answer). Orders
that need it wait without using up their attempts, so they slow down rather than fail.

**Query.**

```promql
sum by (dependency) (rate(payflow_dependency_pause_rejected_total{application="payflow"}[5m]))
```

```promql
sum by (dependency) (rate(payflow_dependency_retry_after_total{application="payflow"}[5m]))
```

```promql
max by (dependency) (payflow_dependency_pause_remaining_seconds{application="payflow"})
```

**Likely causes.**
- The provider is rate-limiting payflow: more calls than the account's limit allows, often after
  a traffic spike or a backlog draining after an outage.
- The provider is in maintenance or degraded and says so with 503 and `Retry-After`.

**Safe actions.**
- Check the provider's status page and the account's rate limit.
- If a second payment provider is configured and the first is the one pausing, routing rules can
  send new tenders to it (`payflow.routing`, see docs/DESIGN.md); orders already authorized stay
  with the provider that authorized them.
- Don't lower `max-retry-after` to push harder against a provider that asked for a pause; it
  turns a slowdown into refused calls.

## PayflowBulkheadSaturated

**Symptom.** Every slot for one dependency (128 calls in flight per instance by default) has
been taken for 15 minutes, and further calls are deferred. Orders that need it slow down; orders
that don't keep the other half of the saga's slots.

**Query.**

```promql
sum by (dependency) (rate(payflow_dependency_bulkhead_rejected_total{application="payflow"}[5m]))
```

```promql
max by (dependency, instance) (payflow_dependency_in_flight{application="payflow"})
```

**Likely causes.**
- The dependency is slow: each call holds its slot longer, so the same load needs more slots.
  Its own latency (on its side, or in payflow's logs for its calls) will show it.
- More load than the bulkhead allows: `in_flight` at the limit while the dependency answers at
  its normal speed.

**Safe actions.**
- If the dependency is slow, take it to its owner; the bulkhead is doing its job by keeping the
  slow dependency from taking every worker.
- Raise `PAYFLOW_DEPENDENCIES_<NAME>_MAX_CONCURRENT_CALLS` only if the dependency is healthy and
  can take more parallel calls, and keep it under the saga's 256 slots (`payflow.saga.max-in-flight`)
  so other orders still have room.

## PayflowUnknownPaymentOutcomes

**Symptom.** More than 5 calls of one payment operation got no answer in 15 minutes (a read
timeout, 2 s by default, or a dropped connection). Each such call is asked about again before
anything is retried, so nobody is charged twice, but the provider is struggling and those orders
slow down.

**Query.**

```promql
sum by (operation) (increase(payflow_payment_unknown_outcomes_total{application="payflow"}[15m]))
```

```promql
sum by (operation, resolution) (increase(payflow_payment_unknown_resolved_total{application="payflow"}[1h]))
```

**Likely causes.**
- The provider is slow: answers arrive after the read timeout. Most unknown calls then resolve
  as `applied`: the provider did the work.
- Requests are lost on the way in (network, load balancer in front of the provider): they
  resolve as `not_applied`, and the step simply tries again.

**Safe actions.**
- Check the provider's status and latency. Nothing has to be done to the orders: each unknown
  call is resolved by asking the provider, after at least `payflow.saga.unknown-outcome-delay`.
- If the provider is slow but healthy, raising `PAYFLOW_DEPENDENCIES_PAYMENT_READ_TIMEOUT` turns
  unknown outcomes back into answers; keep it well under the 30 s saga lease.
- Don't capture, void or refund by hand at the provider for these orders while they are live;
  the saga will find what was done and act on it.

## PayflowRefundsFailed

**Symptom.** The provider refused a refund, or one tender's part of a split refund, in the last
15 minutes. The customer did not get that money back. The merchant sees the refund as `FAILED`
or `PARTIALLY_FAILED` with the provider's reason, and a `refund.failed` event.

**Query.**

```promql
sum by (state) (increase(payflow_refunds_settled_total{application="payflow"}[1h]))
```

```sql
SELECT r.id, r.order_id, o.merchant_id, r.state, r.amount_minor, r.returned_minor,
       r.failure_code, r.failure_message, r.updated_at
FROM refunds r
JOIN orders o ON o.id = r.order_id
WHERE r.state IN ('FAILED', 'PARTIALLY_FAILED')
  AND r.updated_at > now() - interval '1 hour'
ORDER BY r.updated_at DESC;
```

**Likely causes.**
- The provider refuses refunds on the charge: too old, disputed, already refunded on its side,
  or the payment method can't take refunds.
- The merchant's provider account can't fund the refund.
- Many at once from one provider: a provider-side problem rather than individual refusals.

**Safe actions.**
- One or two: nothing for operators to fix. The merchant decides what happens next and can see
  why on `GET /v1/orders/{id}/refunds`; a new refund for what is left is their call.
- Many at once from one provider: take it to the provider, with the refund ids and failure codes.
- Don't refund at the provider by hand for these orders: payflow would not know, and a later
  refund from the merchant could return the money twice.

## PayflowWebhookEndpointDisabled

**Symptom.** A merchant's webhook endpoint failed every delivery for 3 days
(`payflow.webhooks.disable-after`) and payflow disabled it, after sending it a final
`webhook_endpoint.disabled` notice. That merchant gets no more webhooks until they enable it
again. This is informational: payflow is working as designed.

**Query.**

```promql
sum(increase(payflow_webhooks_endpoints_disabled_total{application="payflow"}[1d]))
```

```sql
SELECT id, merchant_id, url, failing_since, updated_at
FROM webhook_endpoints
WHERE state = 'DISABLED'
  AND disabled_reason = 'failing'
  AND deleted_at IS NULL
ORDER BY updated_at DESC;
```

**Likely causes.**
- The merchant's server is down, moved, or answers with something other than 2xx (an expired
  certificate, a changed route, a rejected signature after a secret change on their side).
- The URL now resolves to a private address, which payflow refuses to send to.

**Safe actions.**
- Tell the merchant. They can see each attempt's answer in
  `GET /v1/webhook_endpoints/{id}/deliveries`, fix their server, set `state` back to `ENABLED`
  with `POST /v1/webhook_endpoints/{id}`, and send the missed events again with
  `POST /v1/webhook_endpoints/{id}/replay` over the time it was failing.
- Don't re-enable it for them: an endpoint that is still broken fails for another 3 days, and
  the merchant is the one who knows when their server is fixed.

## PayflowHeapPressure

**Symptom.** After garbage collection, over 85% of the old generation on an instance has stayed
in use for 10 minutes. Collections get more frequent and longer, latency rises, and if it fills
the process exits (`-XX:+ExitOnOutOfMemoryError`) and restarts.

**Query.**

```promql
max by (instance) (jvm_gc_live_data_size_bytes{application="payflow"} / jvm_gc_max_data_size_bytes{application="payflow"})
```

```promql
sum by (instance) (rate(jvm_gc_memory_promoted_bytes_total{application="payflow"}[5m]))
```

```promql
sum by (instance) (jvm_memory_used_bytes{application="payflow",area="heap"})
```

**Likely causes.**
- The heap is too small for the load: the image sizes it at 75% of the container's memory limit
  (`-XX:MaxRAMPercentage=75`), so a small limit means a small heap.
- Something is leaking: live data grows steadily with no matching rise in traffic, and bytes keep
  being promoted to the old generation. A new release is the first suspect.
- A burst of work held in memory at once, such as a large webhook replay; this falls back by
  itself.

**Safe actions.**
- If it falls back after a burst, nothing to do.
- If it grows steadily, raise the container's memory limit to buy time, and compare with the
  previous release; rolling back is safe.
- Restarting an instance is safe (its leases go back to the others), but it only resets the
  clock on a leak.

## PayflowReconciliationFindingsOpen

**Symptom.** A provider's settlement report and payflow's books have disagreed for over 3 days
and no operator has decided what to do about it. Each disagreement is a reconciliation finding:
money payflow moved that the report doesn't show (`missing`), money the report shows that payflow
has no record of (`extra`), or the same movement with another amount or currency (`mismatched`).
Customers and merchants notice nothing yet; the merchant's payout from that provider may not
match what payflow says it captured.

**Query.**

```promql
max by (provider) (payflow_reconciliation_open_findings{application="payflow"})
```

```promql
sum by (provider, kind) (increase(payflow_reconciliation_findings_total{application="payflow"}[7d]))
```

```sql
SELECT provider, kind, movement, count(*) AS open, min(detected_at) AS oldest,
       sum(coalesce(settled_minor, 0) - coalesce(expected_minor, 0)) AS net_minor
FROM reconciliation_findings
WHERE resolved_at IS NULL
GROUP BY provider, kind, movement
ORDER BY oldest;
```

**Likely causes.**
- Nobody is working the findings: the reconciler finds them every day, but deciding is a person's
  job.
- `mismatched` captures a little short: the provider took a fee out of the settled amount.
- `missing`: the provider booked the line late, beyond the 15-minute margin, or lost it; a capture
  whose answer was lost can also be missing until the saga's reversal settles.
- `extra`: a payment or refund made at the provider by hand, outside payflow, or test traffic on
  the live account.

**Safe actions.**
- List them oldest first with `curl -s -H "$AUTH" "$OPS/reconciliation/findings?provider=..."`
  (add `kind=` to narrow it, and `cursor=` with the `next_cursor` for the next page), and look at
  one with `GET $OPS/reconciliation/findings/{id}`, which shows both amounts and what was decided
  before.
- Check each against the provider's dashboard and the order (`GET $OPS/orders/{order_id}`), then
  record the decision:
  `curl -s -H "$AUTH" -H 'Content-Type: application/json' -X POST "$OPS/reconciliation/findings/$ID/resolve" -d '{"resolution": "written_off", "reason": "provider fee, ticket FIN-12"}'`.
  The resolution is `corrected` (the money was put right), `written_off` (the difference is
  accepted) or `not_an_error` (the finding is wrong). The reason and your key's name are kept.
- A wrong decision is undone with `POST $OPS/reconciliation/findings/{id}/reopen` and a reason;
  the trail keeps both.
- Don't move money at the provider by hand to make a finding go away: payflow would not know, and
  the next reconciliation reports the new line as `extra`.
