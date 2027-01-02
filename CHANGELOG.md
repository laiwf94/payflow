# Changelog

Notable changes to payflow, newest first. Versions follow [semantic versioning](https://semver.org);
before 1.0 a minor version may break the API, and this file says so when it does. A release's
notes on GitHub link here.

## Unreleased (0.2.0)

### Breaking

- Java 25 and Spring Boot 4 (Spring Framework 7, Jackson 3, Tomcat 11, Flyway 12). The image runs
  on distroless Java 25. Code that embedded payflow's classes needs the same.
- A JSON number or boolean where the API expects a string (`"sku": 123`,
  `"merchant_reference": 7`) is now `400 invalid_argument`; it used to be coerced to a string
  (#76).
- The order state `REFUNDING` is gone (#24). `POST /v1/orders/{id}/refund` now answers `202`
  with the order still `COMPLETED` (or `PARTIALLY_REFUNDED`); it becomes `REFUNDED` when the
  provider has returned the money, with no state in between, and there is no `order.refunding`
  event. Asking again while that refund is pending is a `202` that starts nothing new.
- Upgrading from 0.1.x: migration V14 refuses to run while any order is still `REFUNDING`. Let
  the 0.1.x instances finish those refunds (seconds), then start this release again.
- The payment provider adapter expects refunds as objects with an id and the caller's
  reference, listed per payment (`GET /payments/{id}/refunds`), as the common providers have
  them; the simulator implements this.

### Added

- A CI job `rolling-upgrade` (#33) upgrades the kind cluster under load:
  `deploy/kind/rolling-upgrade.sh` deploys the previous release with `smoke.sh`, starts k6
  (`deploy/kind/rolling-upgrade.js`, 20 orders a second for 240 s through a NodePort), runs this
  commit's migrate Job and rolls the Deployment to this commit's image. No order may fail, the
  load must outlast the rollout, and every order must complete exactly once on the fake
  providers' books, with its stock, shipment and five timeline events. `smoke.sh` takes the keys
  it creates from `SMOKE_API_KEY`, `SMOKE_SIM_KEY` and `SMOKE_OPERATOR_KEY` when they are set, and
  `deploy/upgrade/previous-image.sh` picks the previous release for both upgrade jobs. Its first
  green run: 4,801 orders, 539 of them during a 27 s rollout, none failed and none retried.
- A threat model (#33): docs/threat-model.md lists assets, boundaries, threats, controls and the
  tests behind each, and `ThreatModelTest` keeps it to tests that exist. It found two gaps, both
  fixed: responses now carry `Cache-Control: no-store`, `X-Content-Type-Options: nosniff` and a
  `Content-Security-Policy` that allows nothing, on both ports (documented as
  `x-response-headers` in openapi.yaml); and `deploy/kubernetes/app` ships a NetworkPolicy that
  opens the management port (metrics, operator API) only to pods labelled
  `payflow.io/management-access: "true"`.
- Fuzz properties for everything a caller sends (#33). Over real HTTP: request bodies on every
  POST route that takes one, the six headers the API reads, listing query strings and path ids,
  each mutated from a valid request. Every answer must be below 500 and a documented error, and a
  repeated POST with its key must get the same answer. On their own: the `traceparent` parser,
  the listing cursor codec, and the `Idempotency-Key` check with the body hash. They found #100,
  #101 and #102.
- A rolling-upgrade test and a saga step version (#33). Each order records the version of the saga
  steps that last drove it (`orders.step_version`, V59 and V60). A worker claims only orders at or
  below its own version, so a future release that changes what a step means can keep the release
  still running beside it off the orders it has touched. `MixedVersionUpgradeTest` runs the
  previous release's jar and this build's side by side on one database under load: the new
  migrations are applied under the old one, then the old one gets SIGTERM mid-load. Every order
  must complete with one authorization, one capture, one shipment and its five events once each.
  `./gradlew check` now builds the previous release from git (Gradle task `previousBootJar`), so
  it needs the full history.
- Two CI checks for upgrades (#33). `scripts/migration_lint.py` fails on a migration that would
  break the release still running beside it during a deploy (a dropped or renamed table or
  column, a type change, a new `NOT NULL` without a default, `TRUNCATE`, `DELETE FROM`) unless a
  `-- contract: <why>` comment right above the statement explains it. The `previous-release` job
  (`deploy/upgrade/previous-release.sh`) migrates with the commit's image, starts the newest
  release's image on that schema (the parent commit until a release is tagged) and runs the smoke
  checks against it.
- A CI job `kind` (#33) deploys `deploy/kubernetes` to a kind cluster (kind v0.33.0, node image
  for Kubernetes 1.37.0 pinned by digest) with the commit's image, in README's order: the
  migrate Job to completion, then the fake providers and two replicas behind the
  PodDisruptionBudget. `deploy/kind/smoke.sh` then sends an order through the Service, checks it
  against the fake providers' ledger and the timeline read back from Kafka, refunds it, reads the
  metrics and the operator API, and runs the migrate Job again, which must apply nothing. The
  checks (`deploy/kind/checks.sh`) also run against the compose stack.
- Kubernetes manifests in `deploy/kubernetes` (#33): kustomize bases for a migration Job, the
  service (Deployment with startup, liveness and readiness probes, requests and limits, a
  hardened pod, a Service and a PodDisruptionBudget, sharing one ConfigMap) and the fake
  providers, with the image set in one place. CI renders and validates them with kubeconform.
- `payflow migrate` (#33) applies the database migrations and exits, with only a connection pool
  and Flyway started. `PAYFLOW_MIGRATE_ON_START=false` makes the service check the schema instead
  of migrating it, refusing to start until `payflow migrate` has run; the default is unchanged.
- `EventsEndToEndTest` (#32): on the packaged jar with the WAL relay, a week of events replayed
  into a fresh consumer (paused and resumed on its cursor), the process killed with `SIGKILL`
  while the relay holds a batch Kafka hasn't acknowledged and resuming from the last confirmed
  position, and a short-booked capture found by the reconciler and resolved through the operator
  API. DESIGN.md, "Events and reconciliation end to end", has what it checks and the numbers.
- Working reconciliation findings through the operator API (#32): `GET /ops/reconciliation/findings`
  lists them oldest first (open by default, by provider and kind, paged with a cursor), and
  `POST .../{id}/resolve` (`corrected`, `written_off` or `not_an_error`, with a reason) and
  `.../reopen` record each decision in the append-only `reconciliation_finding_actions` (migration
  V58). New gauges `payflow_reconciliation_open_findings` and
  `payflow_reconciliation_oldest_open_finding_age_seconds` per provider, and the alert
  `PayflowReconciliationFindingsOpen` (warning) when a finding has been open for 3 days, with its
  runbook entry and promtool tests.
- `bench/run.sh` takes `RELAY_MODE` (`polling` or `wal`) and `PG_WAL_LEVEL`, and reports outbox
  updates and WAL kB per completed order (#32). Against polling, the WAL relay updates no outbox
  row (5 per order before) and writes 17% less WAL per order at 50, 100 and 200 orders/s
  ([bench/results/week10-relay.md](bench/results/week10-relay.md)).
- A relay that streams the outbox from the write-ahead log (#32), with
  `payflow.outbox.relay.mode=wal`: a logical replication slot read with PostgreSQL's built-in
  `pgoutput`, no outbox row updated, each order's events in sequence, the position confirmed only
  after Kafka acknowledges, one instance at a time under an advisory lock. Needs
  `wal_level=logical` and a role with `REPLICATION`; the compose stack's Postgres now runs with
  `wal_level=logical`. Migration V53 adds the publication `payflow_outbox` and the table
  `outbox_wal_slots`; new metrics `payflow_outbox_wal_lag_seconds` and
  `payflow_outbox_wal_lag_bytes`. Polling stays the default.
- What the WAL relay has sent, without updating the outbox (#32). Migration V54 adds `outbox.xid`
  (the writing transaction, `pg_current_xact_id()`), the partial index `outbox_unpublished_xid`
  and `outbox_wal_slots.sent_snapshot`. The relay writes a logical message holding the current
  snapshot about once a second while events flow and records it once everything before it is
  confirmed. The backlog gauges and `PayflowOutboxBacklog`, partition drops, default-partition
  cleanup and replays count an event as sent when it is marked or its transaction is in that
  snapshot. Switching `payflow.outbox.relay.mode` back to `polling` hands the slot back: the
  polling relay waits while a WAL relay still holds the lock, marks what the snapshot covers as
  published, drops the slot and then sends the rest.
- Event replays (#32). `POST :8081/ops/event-replays` sends the order events of a time range again
  into a topic of the operator's choosing (never the live ones), in order per order, at a rate
  limit, from the outbox's sent events. The replay window is `payflow.outbox.retention`. A
  replay's cursor survives a crash, a takeover by another instance, a pause and a restart, and
  can seed a new replay with `after`. Running and paused replays keep the outbox days they
  cover. New settings are under `payflow.replay.*`, and there is a new metric,
  `payflow_outbox_replayed_total`.
- A versioned event contract (#32). Every event type has a JSON Schema in
  `static/events/v1/`, served at `/events/v1/<type>.json`, and every event carries
  `event_version` (1). Pings and `webhook_endpoint.disabled` notices also carry `occurred_at`.
  `scripts/event_contract.py` fails CI and the release workflow on any change to a published
  type and version that a consumer couldn't ignore, compared with the last release and with the
  parent commit. Every event the test suite writes is checked against its schema.
- `examples/key-rotation.py` (#31), outside the gate. On the compose stack's two instances it
  rotates a merchant's API key and the sealing key, and redacts a customer's archived orders, all
  under load. It then checks that:
  - no request failed;
  - the books and provider ledgers didn't change;
  - none of the customer's values is left in any table, container log, broker message or
    webhook delivery;
  - no key was logged;
  - every webhook verified with the endpoint's first secret.

  `examples/key-rotation.compose.yml` holds the settings it runs with: an operator key, a 30 s
  archive delay and a 5 s re-encryption pass. DESIGN.md has the numbers from a run.
- Log scan (#31): the whole test suite fails if any log line, from the test JVM or a payflow
  process a test starts, holds a personal value from an order's address or key material (a
  configured or generated API key, webhook secret, sealing key or sealed value). Findings are
  reported masked, with the test that was running, in `build/log-scan/`.
- Key rotation tests (#31): `KeyRotationTest` runs a field-key rotation with two instances on
  overlapping rings writing, reading, touching, archiving and redacting orders while both
  instances' re-encryption jobs run at once, and checks that no read or signature fails, nothing
  is lost and the old key is left with nothing to open; values under an unconfigured key,
  tampered ciphertext, a relabelled key id and a tampered webhook secret fail closed without
  leaking key or data, and a restored key brings its values back. `WebhookDispatcherTest` covers a
  secret that doesn't open at send time, and `MerchantKeysTest` revokes an API key mid-load across
  two instances.
- Merchant API keys in the database (#31): the `api_keys` table (V51) holds each key as its
  SHA-256, with merchant, label, prefix, who created and revoked it and `last_used_at`; rows are
  never deleted. `PAYFLOW_API_KEYS` is imported on each start for keys not stored yet, so a
  revoked key stays revoked and the variable can be dropped once imported. Operators create keys
  (`POST :8081/ops/api-keys`, the key shown once), list them and revoke them
  (`POST :8081/ops/api-keys/{id}/revoke`, `404 api_key_not_found` for an unknown id). Each
  instance checks keys in constant time against an in-memory copy reloaded every
  `PAYFLOW_API_KEY_CACHE_TTL` (5 s) off the request path, keeps the last copy if the database is
  unreachable (`payflow_apikeys_refresh_failures_total`), and writes `last_used_at` at most once
  a minute per key (`PAYFLOW_API_KEY_LAST_USED_EVERY`). Starting with no merchant key at all now
  needs `PAYFLOW_OPERATOR_KEYS`; a rate-limit override may name a merchant whose keys were all
  revoked.
- Shipping addresses encrypted at rest (#31): `security.FieldCipher` stores a field as
  `sealed:v1:<key id>:<nonce>:<ciphertext>`, AES-256-GCM under `PAYFLOW_SECRET_KEYS` with a random
  nonce per value and the field, merchant and order bound in. A new order keeps its whole address
  in `orders.shipping_address_sealed` (V48, its check validated by V49) and only the country in
  `shipping_address`; reads open it, live and archived, and a redaction drops it. A
  re-encryption job reseals, every minute and in batches of 500, whatever a retired key sealed in
  orders, archived orders and webhook endpoint secrets, and seals addresses stored before this
  change; `payflow_reencrypt_values_total`, `payflow_reencrypt_failures_total` and
  `payflow_reencrypt_pending` report it, and V50's partial indexes keep its lookup to the rows it
  changes. The archive's update trigger now lets resealing through and nothing else.
  `PAYFLOW_SEAL_ADDRESSES=false` keeps addresses in the clear during a rolling upgrade from an
  older version; without `PAYFLOW_SECRET_KEYS` they stay in the clear too.
- Archiving finished orders (#31): an order finished and unchanged for `payflow.archive.after`
  (30 days) moves, with its tenders, refunds and refund shares, to the archive tables of V46
  (same columns and CHECK constraints as the live tables) in batches of 500. Every read goes
  through to the archive, so the API answers as before; a refund or redaction of an archived
  order moves it back first. A `merchant_reference` stays taken while its order is archived.
  V47 builds the partial index `orders_finished_updated` the archiver reads.
- `POST /v1/orders/{id}/redact` (#31) erases the customer's personal data from an order that has
  ended: its shipping address keeps only its `country`, on the order and in every stored
  idempotent answer, in one transaction with a new `order.redacted` event, which webhooks can
  subscribe to. Orders show `redacted_at`; a live order is `409 order_not_redactable`. Migration
  V44 adds `orders.redacted_at` with its check `NOT VALID`, and V45 validates it.
- W3C trace context (#30): every API request is a span, a child of the caller's `traceparent`
  when it sends a valid one. An order keeps the `traceparent` it was created with (V41), and each
  saga or refund pass, each provider call (with a `traceparent` header), each outbox event (sent
  as a Kafka header) and the consumer's handling of it joins that trace with a span of its own.
  Log lines carry `trace_id` and `span_id`.
- An operator API on the management port (#30), behind operator keys of its own
  (`PAYFLOW_OPERATOR_KEYS`): `GET /ops/orders/stuck` by step age, attempts and state,
  `GET /ops/orders/{id}`, and `retry` and `resolve` actions that take the version the operator saw
  and a reason, refused with `409 version_conflict` or `409 order_leased` rather than racing a
  worker. A resolved order compensates with `failure.code` `operator_resolved`.
- An append-only audit trail (#30): each action writes an `operator_actions` row (V43) and an
  `ops.action_taken` event on `payflow.ops-events`, in the transaction that makes it, and
  `GET /ops/orders/{id}/actions` lists them. Webhooks never carry operator events.
- Prometheus alert rules with promtool tests run in CI, a Grafana dashboard and a `monitoring`
  compose profile (#30), with stuck orders as metrics (`payflow_orders_stuck`,
  `payflow_orders_oldest_step_age_seconds`, set by `payflow.ops.stuck-after` and
  `stuck-sample-interval`). A contract test holds every rule and panel to the real scrape.
- `docs/runbook.md` (#30): symptom, queries, likely causes and safe actions for every alert,
  linked from each rule's `runbook_url`.
- Outage and end-to-end tests (#30): Postgres and then Redpanda frozen for 30 s each under load
  with every order's money, stock, shipment and events checked afterwards; and a stuck order found
  from the real alert in a real Prometheus, resolved through the operator API and followed through
  its trace.

- Per-merchant API rate limits (#29): a token bucket per merchant on each instance, by default
  bursts of 50 refilling at 50 requests a second, about a quarter of what a 4-vCPU instance
  completes (`PAYFLOW_RATE_LIMIT_RATE`, `_BURST`, and
  `PAYFLOW_RATELIMIT_MERCHANTS_<ID>_*` for one merchant). Over it a request is the new
  cross-cutting `429 rate_limited` with `Retry-After`; it does nothing and stores no idempotency
  key. Every authenticated response carries `RateLimit-Limit`, `RateLimit-Remaining` and
  `RateLimit-Reset`. Refusals are counted in `payflow.api.rate_limited` by merchant.
  Replaying a stored answer takes a token like any other request.
- Fair saga share between merchants (#29): each claim goes first to the merchants with the fewest
  orders in flight on that instance, oldest due first within a merchant, and no merchant has more
  than `payflow.saga.merchant-max-in-flight` in flight (`PAYFLOW_SAGA_MERCHANT_MAX_IN_FLIGHT`, by
  default a sixteenth of `max-in-flight`, 16; raise it for a single-merchant instance or a slow
  provider). The gauge `payflow.saga.in_flight` counts them by
  merchant. Migration V40 replaces the `orders_due` index with `orders_merchant_due`
  `(merchant_id, next_attempt_at)`, built concurrently.
- Provider bulkheads (#29): each dependency allows `payflow.dependencies.<name>.max-concurrent-calls`
  calls in flight per instance (default 128, half the saga worker). A call over it is not sent;
  the order is deferred, unleased, for about one average call to that dependency (at least
  `busy-retry-delay`, 50 ms, with jitter) without spending an attempt or growing its backoff, and
  a forward step still blocked at its 2-minute timeout is compensated. Refunds defer the same way.
  New metrics: `payflow.dependency.in_flight`, `payflow.dependency.bulkhead.rejected`,
  `payflow.saga.deferrals` and `payflow.refunds.deferrals`.
- Provider `Retry-After` (#29): a 429 or 503 from a dependency with `Retry-After`, in seconds or as
  an HTTP date in any of the three formats, pauses every call to that dependency on the instance
  for that long, kept between `busy-retry-delay` and the new
  `payflow.dependencies.<name>.max-retry-after` (default 60 s, 1 s to 1 h). Its orders defer like
  they do for a full bulkhead, spending no attempt; other dependencies are not paused. New
  metrics: `payflow.dependency.retry_after`, `payflow.dependency.pause.rejected` and
  `payflow.dependency.pause.remaining`. The simulators take a scripted `throttled` fault that
  answers 429 with `Retry-After: 1`. A scripted `unavailable_until` answers 503 with
  `Retry-After` as an HTTP date about two seconds ahead.
- `bench/noisy.sh` and `bench/noisy_summary.py` (#29): quiet merchants' saga latency alone, next
  to a merchant offering five times its rate limit, and with that merchant's provider slow, five
  runs each, checked against a written bound (quiet p99 within 2 x solo + 100 ms, every quiet order
  completed). With the first defaults (200/s, bursts of 400, 192 in flight per merchant) quiet p99
  went from 35 ms to 2.1 s ([bench/results/week7-noisy.md](bench/results/week7-noisy.md)); with
  admission sized to the instance it is 122-125 ms next to the noisy merchant and 57-63 ms with
  its provider slow, against a bound of about 178 ms
  ([bench/results/week7-noisy-sized.md](bench/results/week7-noisy-sized.md)).
- A refused request's `429` body is written from prepared bytes with a fixed length instead of
  through Jackson, and its counter is looked up once per merchant (#29). A refusal costs payflow
  160-190 µs of CPU against 2.6-4.4 ms for a created order.
- Split tender on `POST /v1/orders` (#27): `tenders`, 1-16 of `payment_method` and `amount`,
  instead of `payment_method`. The amounts must add up to the total in the order's currency, or
  the order is `400 invalid_argument` and nothing is written. Tenders are authorized in the order
  given, and a decline voids the ones already held, last first. Every order now shows `tenders`,
  each with its provider, routing rule, state, payment id and money; `payment` sums them.
- Refunds split across tenders by an allocation policy (#27), set by
  `PAYFLOW_REFUND_ALLOCATION_POLICY`: `reverse_order` (the default, last tender first),
  `proportional` or `card_first`. Each tender's share is a row of its own (V33
  `refund_allocations`), made and recorded in turn at that tender's provider, and no share asks a
  tender for more than it captured less what live refunds hold. A refund some tenders refuse is
  the new state `PARTIALLY_FAILED`, with `refunded` saying how much went back; the rest can be
  refunded again. The API's `Refund` gains `refunded`, `allocation_policy` and `tenders` (each
  share's tender, method, amount, state and failure), and `refund.failed` carries `refunded`.
- A second payment provider and routing (#27). The simulator serves a second provider at
  `/sim/secondary/payments` with an API and error format of its own, which
  `HttpSecondaryPaymentGateway` translates; `PAYFLOW_DEPENDENCIES_SECONDARY_BASE_URL` points at
  it. `payflow.routing` picks each tender's provider by rules on currency, method (exact or a
  `prefix*`) and merchant, first match wins, falling back to `PAYFLOW_ROUTING_DEFAULT_PROVIDER`.
  The decision is stored on the tender (`provider`, `routing_rule`, V35/V36) and every later step
  and refund calls that provider. A configuration it can't route by stops the process at
  startup. New counter `payflow.routing.decisions{provider, rule}`.
- A `payments` table with one row per tender (#27, V30, backfilled in batches by V31): method,
  provider, amount, state, provider payment id, the keys each step sends, and the tender's
  money and hold, checked by the database like the order's. The payment steps work through the
  tenders one at a time with a resume point after each, and undo them last tender first. The
  order row keeps the sums; during a rolling upgrade a trigger keeps the first tender in step
  with writes from older binaries.
- `GET /v1/orders`: the merchant's orders, newest first, with keyset pagination and an
  HMAC-signed opaque cursor (`next_cursor`, `has_more`, `limit` 1-100). Filters: `state`,
  `created_gte`, `created_lt`, `currency` and `merchant_reference`. A forged, foreign or reused
  cursor is the new `400 invalid_cursor`. `PAYFLOW_CURSOR_SECRETS` takes a comma-separated list
  so the secret can rotate; every instance must share it.
- `merchant_reference` on `POST /v1/orders`: optional, 1-128 printable ASCII characters, unique
  per merchant, returned on the order and in `order.created`. A taken reference is the new
  `409 order_reference_in_use`, which replays under its idempotency key like any other answer.
- Tagged releases: a `vX.Y.Z` or `vX.Y.Z-rc.N` tag on main reruns the gate and publishes the jar,
  a CycloneDX 1.6 SBOM and `SHA256SUMS` on a GitHub release, and a linux/amd64 and linux/arm64
  image at `ghcr.io/laiwf94/payflow:X.Y.Z`.
- Durable timers (#26): a `timers` table, `TimerService` to schedule, reschedule and cancel a
  timer in the caller's transaction, and `TimerWorker`, which claims due timers with `FOR UPDATE
  SKIP LOCKED`, fences each fire on its lease token and fires it in the same transaction as its
  handler's writes, so it fires once across crashes, restarts and instances. Handlers that fail
  are retried with full-jitter backoff. Settings under `payflow.timers.*`.
- Holds that run out (#26): an order whose payment isn't captured within
  `payflow.holds.reservation-window` (15 min) of reserving its stock, or
  `payflow.holds.payment-window` (1 h) of being created, is cancelled on its own. It goes through
  the same compensation as a merchant's cancel (any authorization voided, stock released) and
  ends `CANCELLED`. The order has a new `cancel_reason` (`requested`, `reservation_expired` or
  `payment_expired`), also in the `order.cancel_requested` event's payload; orders cancelled
  before this change have none. New counter `payflow.holds.expired{reason,outcome}`.
- Manual capture (#26): `capture_mode` on `POST /v1/orders` (`automatic`, the default, or
  `manual`). A manual order waits in `PAYMENT_AUTHORIZED`, holding its stock, until the new
  `POST /v1/orders/{id}/capture`, which answers `202` with `capture_requested: true` and writes
  the new `order.capture_requested` event; it can't be captured otherwise (`409
  order_not_capturable`). Every authorized order now shows `payment.authorization_expires_at`,
  `payflow.holds.authorization-lifetime` (7 days) after authorizing began; a manual order not
  captured by then fails as `authorization_expired`, voided and with its stock released. Events
  of a manual order carry `capture_mode: manual`. New counter `payflow.saga.waits`. Clients that
  switch over webhook event types or error codes should add the new ones.
- Re-authorization (#26): a manual order still waiting for its capture is extended once,
  `payflow.holds.reauthorize-before` (1 day; `0` turns it off) before its authorization lapses,
  by the new durable timer `order.reauthorization` and the provider's extension call. The order
  stays `PAYMENT_AUTHORIZED`, shows `payment.reauthorized_at` and the moved
  `payment.authorization_expires_at`, and the new `order.payment_reauthorized` event carries the
  new expiry. A hold the issuer dropped early fails the order as `authorization_expired` with its
  stock released, whether the capture or the extension finds it; any other refusal of the
  extension is `reauthorization_failed`. Migrations V28 and V29 add
  `reauthorization_requested` and `reauthorized_at`. New counter
  `payflow.holds.reauthorization{outcome}`.
- `examples/demo.sh` pays with a gift card at the first provider and a card at the second,
  declines the card, and refunds half of a split order (#27). The compose stack has one routing
  rule, `gbp-cards`, which sends card tenders in GBP to the second provider; orders in other
  currencies are routed as before.
- The chaos property covers split tender and routing (#27): orders of one to three tenders,
  cards that decline and gift cards, routed by the real router to two providers that fail on
  their own, refunds split by a random allocation policy, and tenders refunded directly at the
  provider so shares are refused and refunds partly fail. It checks each tender against its
  route and its own provider, that a decline voids the tenders before it, that shares follow
  their policy and never exceed a tender's capture, and that each provider's ledger balances. A
  new nightly workflow runs it for 10,000 tries; `-PchaosTries=N` sets the tries anywhere.
- The chaos property covers the time limits on holds (#26). Half its orders capture manually,
  asked at a random moment or never; stock may be held 45 s and an order may go 90 s unpaid; the
  provider keeps a hold 2 minutes, extended 1 minute before it lapses, and may drop it early; and
  a timer worker on the saga's clock fires the expiries and extensions and crashes like any step.
  It checks that no capture exceeds its authorization or takes a lapsed hold, that a manual order
  is captured only on request and extended at most once, between its authorization and its
  capture, that every refused capture request was refusable at that moment, that a cancel nobody
  asked for came from a hold timer, and that no timer is left once every order settles.
- `bench/run.sh` repeats itself (#28): a thrown-away warm-up, five runs per rate interleaved
  across rates, the machine, versions and settings captured with each result, and commits per
  completed order from `pg_stat_database`, net of idle polling. `bench/summarize.py` reports the
  median and spread per rate; `bench/compare.py` diffs two results and calls a change real only
  when the ranges do not overlap. Both use the Python standard library and are tested in CI. The
  baseline is `bench/results/baseline.json`: on a 4-vCPU VM the service keeps up to about
  200 orders/s and an order costs 13-16 commits.
- `bench/timers.sh` (#26): 10,000 payment-expiry timers due within one second, fired by several
  payflow processes against one Postgres, failing unless each fires exactly once and none early.
  Three instances drain them in 10-14 s (725-962 timers/s) on a 4-vCPU VM, where one commit per
  timer on the shared database is the limit; results are in docs/DESIGN.md.
- `examples/holds.sh` (#26): the holds end to end on the compose stack, with the short windows in
  `examples/holds.compose.yml`. Unpaid orders with a 5 s hold survive a `SIGKILL` inside the
  window and are cancelled once as `reservation_expired`, with their stock released; a
  manual-capture order is re-authorized once before its 20 s hold lapses and captured at shipment
  after the first expiry.
- The simulated provider's authorizations expire: each carries `expires_at`
  (`payflow.simulator.authorization-lifetime`, 7 days, or `authorization_lifetime_ms` through
  `PUT /sim/control/settings`) and then reads `EXPIRED`, refusing a capture or extension with
  `409 authorization_expired`. `POST /sim/payments/{id}/reauthorize` extends a live one. The fault
  plan's `early_expiry_rate` (for `payment.authorize` and `payment.reauthorize`) drops holds at a
  random moment before their advertised expiry, and `POST /sim/control/payments/{id}/expire`
  drops one now.
- The running version on `/livez` (`components.build.details.version`) and in the
  `payflow X.Y.Z ready` log line.
- Clean shutdown: on `SIGTERM` the saga worker stops claiming, lets running steps finish for up
  to `payflow.saga.shutdown-grace` (5 s), and hands every lease back, so the next instance
  resumes on its first poll instead of waiting out the lease. New counter
  `payflow.saga.handed_back`.
- Groundwork for partial refunds (#24): a `refunds` table with one row per refund, and a new order
  state, `PARTIALLY_REFUNDED`, between `COMPLETED` and `REFUNDED`. The database refuses, at
  commit and under concurrency, any refunds of an order that add up to more than it captured or
  return more of a line than it bought. Clients that switch over every order state should add the
  new one.
- Refunds run one row at a time (#24). A full refund is a refund of whatever is left of the
  capture, and refunds of one order can settle side by side. A new refund worker, on the saga
  worker's settings, leases due refunds, asks the provider whether the refund exists before
  making it (so a lost answer or a crash never refunds twice, with or without provider-side
  idempotency keys), and records success, refusal or a retry in one fenced write. A refused
  refund is `FAILED` with the provider's reason and frees its share of the capture. New metrics
  `payflow.refund.attempt`, `payflow.refunds.settled`, `payflow.refunds.retries` and
  `payflow.refunds.handed_back`.
- Partial and line-item refunds over the API (#24). `POST /v1/orders/{id}/refunds` takes an
  `amount` or `lines` (sku and quantity, priced from the order) and answers `202` with the
  refund, `PENDING`; `GET /v1/orders/{id}/refunds` lists an order's refunds. New codes
  `409 refund_exceeds_captured` and `409 refund_exceeds_purchased` say how much is left.
- Line-item refunds return their stock (#24). Once the money is back, the refund worker restocks
  the refund's lines from the order's reservation, idempotent on the refund's id, so a lost
  answer or a crash never returns stock twice. The inventory adapter has a new `restock` call
  (`POST /reservations/{id}/restocks` with `{restock_id, lines}`, refusing more than the
  reservation still holds), and the simulator implements it.
- Refund events and refund details (#24). Each refund writes `refund.created` and then
  `refund.succeeded` or `refund.failed` into its order's event stream, with a `refund` object
  (`id`, `amount`, `lines`, `state`, `failure_code`); a success is followed by the order's
  `order.partially_refunded` or `order.refunded`. The timeline shows each refund event's id,
  amount and failure code. Every order the API returns has `refunds`: its ten newest refunds,
  `has_more` and `pending_amount`, read in the same snapshot as the order. A refund event takes
  a `seq` of its own and moves the order's `updated_at`, so consumers that expect only `order.*`
  events should skip types they don't know.
- `examples/demo.sh` scenario 7 refunds one mug of two by line while the refund's and the
  restock's answers are lost and the provider ignores idempotency keys, then prints the order,
  its refunds, the provider's refunds and ledger, the restock and the shelf (#24). The
  simulator's `GET /sim/control/ledger` now includes the payments' `refunds` and the
  reservation's `restocks`, and `GET /sim/control/stock/{sku}` reads a SKU's stock.
- Webhook endpoints (#25). `POST /v1/webhook_endpoints` registers a URL with an event filter
  (`enabled_events`: `["*"]` or any of the order and refund event types) and answers `201` with
  the endpoint's signing secret, `whsec_...`, shown only that once. `GET` lists them or reads
  one, `POST /v1/webhook_endpoints/{id}` changes `url`, `enabled_events`, `description` or
  `state` (`ENABLED`, `DISABLED`), and `DELETE` removes one. A merchant has at most 16; one more
  is the new `409 webhook_endpoint_limit_reached`. Migration V18 adds `webhook_endpoints`,
  `webhook_deliveries` and `webhook_attempts`.
- Webhooks go to public addresses only (#25). A URL whose host is, or resolves to, a loopback,
  private, link-local, cloud metadata, CGNAT, multicast, documentation or reserved address,
  including one wrapped in IPv6 (`::ffff:169.254.169.254`, NAT64, 6to4), is a `400` at
  registration and on update. A host written as a number in any other form than `a.b.c.d`
  (`2130706433`, `0177.0.0.1`) is a `400` too. The new sender (`SafeHttpSender`) resolves once
  per attempt, checks every address, connects to a checked one with the URL's host in `Host` and
  SNI, follows no redirects, and caps an attempt at 10 s, 16 KiB of head and 1 KiB of body
  (`payflow.webhooks.*`). `PAYFLOW_WEBHOOK_ALLOWED_NETWORKS` lets listed networks through for a
  development stack. A head that passes 16 KiB through a run of interim answers is a `protocol`
  failure like any other oversized head, and a chunk size or `Content-Length` that isn't plain
  unsigned digits ends the logged body there instead of being obeyed.
- [docs/webhooks.md](docs/webhooks.md), the guide for whoever writes the receiving end (#25): the
  headers and the event fields, the signature scheme with a test vector, verification in Python,
  Node.js, Java and with openssl, a complete standard-library receiver, how to answer, duplicates
  and ordering, retries and replays, and rotating the secret without dropping an event. The test
  suite runs every example in it against payflow's own signer.
- An end-to-end webhook test (#25): a stand-in merchant in a container, verifying with the
  guide's Python example, gets a completed, refunded order's and a declined order's every event
  exactly once and in `seq` order, through three failed answers and a secret rotation it deploys
  mid-stream.
- Webhook delivery (#25). The outbox relay creates a delivery of each event it publishes to every
  enabled endpoint whose filter takes it, in the same transaction, once per event and endpoint.
  `WebhookDispatcher` POSTs the event's JSON signed in `Payflow-Signature: t=...,v1=...`
  (HMAC-SHA256 over the timestamp, `.` and the raw body), with `Payflow-Event-Id`,
  `Payflow-Event-Type`, `Payflow-Delivery-Id` and `Payflow-Delivery-Attempt`. A 2xx settles it;
  anything else retries with full-jitter backoff (5 s doubling to 1 h) for 3 days, every attempt
  recorded in `webhook_attempts`. One order's events reach each endpoint in order; other orders
  and endpoints don't wait, and one instance sends at most 8 deliveries to an endpoint at once.
  Deleting an endpoint gives up its pending deliveries. New settings under `payflow.webhooks.*`.
- Webhook delivery log, replay and ping (#25). `GET /v1/webhook_endpoints/{id}/deliveries`
  pages an endpoint's deliveries newest first with each one's latest attempt (status, latency,
  the first 1,024 characters of the body, or the reason there was no answer), filtered by
  `state`, `event_id` and creation time; `GET .../deliveries/{delivery_id}` adds the event as
  sent and every attempt. `POST .../replay` sends settled deliveries again by `event_id` or time
  range, at most 1,000 at a time, each with a new 3-day retry window. `POST .../ping` queues a
  signed `ping` event, tried once and shown in the log. Migrations V19 and V20 add
  `replayed_at` and let a ping's delivery have no order.
- Webhook secret rotation and automatic disabling (#25). `POST
  /v1/webhook_endpoints/{id}/rotate_secret` returns a new signing secret, shown once; the old one
  keeps signing beside it for `previous_secret_expires_in` seconds (a day by default, 0 to 7
  days), so `Payflow-Signature` carries two `v1` values during the overlap, and at most two ever
  sign. An endpoint whose every attempt fails for 3 days (`payflow.webhooks.disable-after`) is
  disabled with `disabled_reason: failing` and sent one final `webhook_endpoint.disabled`
  notice, which also goes to the merchant's other endpoints that subscribe to that new event
  type. Endpoints now show `disabled_reason`, `failing_since` and `previous_secret_expires_at`.
  Enabling a disabled endpoint again gives it a fresh three days. Migrations V21 and V22 add the
  columns and let the notice's delivery have no order.
- Secrets at rest: `PAYFLOW_SECRET_KEYS` (`id:base64key`, 32-byte keys, comma-separated to
  rotate) seals webhook signing secrets with AES-256-GCM, bound to their row. A stored
  idempotent answer that carries such a secret is sealed too, and replays unchanged. Unset, each
  process uses a random key and logs a warning; set it, the same on every instance, before
  registering endpoints.
- openapi.yaml lists the error codes each response can carry, and the headers of every response;
  the contract test produces every documented (operation, status, code).
- The compose stack has a second merchant (`globex`), an optional second instance (`app2`,
  profile `pair`) and `PAYFLOW_IMAGE` to run a published image. `examples/rolling-restart.py`
  pages 10,000 orders of the two merchants while both instances restart.
- The chaos property covers refunds racing each other: bursts of amount, line and full refunds
  sent concurrently against orders with repeated skus, under lost answers, crashes and a provider
  that may ignore keys. It checks the provider's refunds and ledger, the restocks, line pricing
  and stock against the stored refunds, and that every refusal was justified.

### Changed

- Fewer commits per order in the saga (#28). The claim now reads the claimed orders' tenders in
  its own transaction, and the worker keeps them current from its own fenced writes, so authorize,
  capture, re-authorize and reverse no longer read them in a transaction of their own. A
  happy-path order costs the claim plus one commit per step: 5 instead of 7 with one tender, 7
  instead of 11 with two. `SagaCommitsTest` holds these counts. The merged paths have crash
  points of their own: inside the claim between leasing and reading the tenders, after the claim
  commits, and inside each step's transition before it commits. `MergedPathCrashTest` crashes
  the worker at every point an order passes, with the provider's key handling on and off, and
  each order ends exactly as an uncrashed one does. Measured end to end with `bench/run.sh`
  against the baseline's commit on the same VM, commits per order fell by 34% at 50 orders/s,
  47% at 100/s and 54% at 200 and 400/s (15.7 to 10.4, 14.6 to 7.7, 13.1 to 6.0, 13.0 to 5.9),
  with throughput and latency unchanged within the noise (`bench/results/week6-final.md`).
- The timeline consumer is a batch listener (#28). Each poll's events are applied in one
  statement, and so one commit, instead of one transaction per event: the inbox insert uses
  `ON CONFLICT DO NOTHING ... RETURNING` and only the new events reach the timeline. A record
  that can't be parsed or that the database refuses is still retried or dead-lettered on its own,
  after the records before it are applied. The listener commits offsets per batch
  (`spring.kafka.listener.ack-mode: batch`).
- The outbox is partitioned by day of `created_at` (#28). Days past the seven-day retention are
  detached and dropped once every event in them is published, instead of being deleted row by
  row, and the relay's queries carry a lower bound on `created_at` so Postgres reads only the
  days that can hold unpublished events. The relay keeps the partitions from yesterday to three
  days ahead (`payflow.outbox.partitions-ahead`). Each change waits at most
  `payflow.outbox.partition-lock-timeout` (200 ms) for its lock and otherwise tries again next
  round, so writers never queue behind it for longer. An event dated on a day with no partition
  goes to `outbox_default`, the only partition still cleaned by deleting rows. The outbox no
  longer enforces `(order, seq)` and `event_id` as unique: a partitioned table can only enforce
  keys that include `created_at`, and the order's version already gives each event its own `seq`.
- Upgrading: V38 builds an index `CONCURRENTLY`, and V39 renames the existing outbox to
  `outbox_legacy` and attaches it as the first partition, covering everything before tomorrow, so
  no row is copied. The attach reads the table once under its exclusive lock, so writers wait
  about a second per few million rows in the outbox. `outbox_legacy` is dropped like any other
  day once it is past retention and published.
- Migrations V5-V8 add `merchant_reference` and replace the `(merchant_id, created_at DESC)`
  index with `(merchant_id, created_at, id)`. They build indexes `CONCURRENTLY` and validate the
  new CHECK separately, so they run while orders are being taken. Flyway's lock is now
  session-level (`transactional-lock: false`).
- The application clock ticks in microseconds, as Postgres stores, so the `created_at` in a 201
  matches every later read (#77).
- Error responses always carry a JSON body: `Accept: text/html` gets a `406` with the error
  instead of an empty body.
- A cancel or capture request that lands while a saga step runs now makes the order due at once,
  instead of waiting out the retry backoff (or a manual order's wait) the step then writes. Every
  saga write carries the version the worker read (#26).
- `payment.authorization_expires_at` is now the expiry the provider reports, falling back to
  `payflow.holds.authorization-lifetime` after authorizing began only when it reports none. A
  payment the provider reports `EXPIRED` is left alone by the reversal, like a voided one, and a
  capture refused because the hold lapsed fails the order as `authorization_expired` rather than
  `capture_failed` (#26). The payment provider adapter must report `expires_at` and offer the
  extension call for re-authorization to work.

### Fixed

- A webhook replay whose `state` list held a null was a `500` (#102). It is now
  `400 invalid_argument`, as the other list fields already were.
- A listing query with a parameter that has no name, such as `?=EUR`, was a `500` (#101): the
  container refuses to split it into parameters, and nothing mapped its exception. It is now
  `400 invalid_argument` on both listings.
- A listing cursor was accepted in four spellings (#100): the decoder ignored the two unused bits
  of its last character. Only the spelling the server wrote is accepted now; the others are
  `400 invalid_cursor`. The signature and position were never affected.
- The Kubernetes pods turn service links off (#33). Kubernetes set `PAYFLOW_PORT=tcp://...:80`
  from the Service `payflow` in every pod of the namespace, and the service refused to start on
  that value; the kind smoke test found it.
- Event timestamps (`occurred_at`, `authorization_expires_at`) lost their seconds on a whole
  minute, `2026-11-15T07:00Z`, which RFC 3339 parsers refuse (#99). They now always have them.
- One busy webhook endpoint fell behind under load (#98): a finished attempt didn't wake the
  dispatcher, so an endpoint at its per-endpoint limit, or an order whose next event waited on
  the one in flight, got at most 8 deliveries per 500 ms poll per instance. Two instances sent one
  endpoint 20-30 deliveries a second against 100 events a second, and drained the backlog at 8-14
  a second once the load stopped. Every attempt that ends now claims the next at once.
- kafka-clients 4.2.1 to 4.2.2 for GHSA-7xcv-9qfj-9q57, GHSA-j27v-m9ww-p89m and
  GHSA-ppj6-m59w-vr92, critical protocol-parsing and OAUTHBEARER advisories (#96). payflow runs no
  broker and doesn't use OAUTHBEARER, but the generated protocol readers are client code too.
- Tomcat 11.0.27 to 11.0.30 for GHSA-hjgg-fgrg-v37h, a critical RewriteValve advisory (#91).
  payflow configures no RewriteValve, but osv-scanner rightly refuses the version.

- During a database outage, a request whose transaction couldn't get a connection in time
  answered `500 internal`, unlogged, instead of `503 unavailable` (#92). The idempotency filter
  now answers 503 ("retry with the same key") when the database goes away after it claimed the
  key, including a commit that lost its connection, and a read that can't open its transaction
  is a 503 too.

- `GET /ops/orders/stuck` defaults `older_than` to `payflow.ops.stuck-after` instead of a fixed
  15 minutes, so a `PayflowOrdersStuck` alert's listing shows the orders it counted when the
  setting is changed (#30).

- `/readyz` hung, instead of answering 503, while Postgres had stopped answering without closing
  its sockets (a hung primary, a stalled disk, a partition): Spring Boot's database check asks a
  connection `isValid(0)`, with no time limit. Readiness's `db` check now waits at most the pool's
  5 s to borrow a connection and gives it 2 s to answer (#90).
- The README and `application.yml` named `PAYFLOW_RATE_LIMIT_MERCHANTS_<ID>_RATE` for one
  merchant's rate limit, which Spring Boot ignores without a warning because the merchants are a
  map. The name that binds is `PAYFLOW_RATELIMIT_MERCHANTS_<ID>_RATE` (and `_BURST`); a binding
  test pins it (#87).
- `bench/run.sh` emptied its tables with a `TRUNCATE` that Postgres refuses once `payments` and
  `refunds` reference `orders` (#27), so it stopped after the warm-up; it now truncates every
  table an order writes to (#28).
- A line refund made after a failed one is priced at the units the failure freed. Before, the
  service counted the units refunds still held and took the ones after that count, so with one
  mug at 10.00 and one at 19.99, a failed refund of the first and a refund of the second that
  went through left the next refund of a mug priced at 19.99 again. Each line refund now records
  which units it holds (V37, `refunds.line_units`) and the next one takes the lowest units that
  no live refund holds (#85).
- An authorization whose answer was lost and whose hold the issuer dropped early is no longer
  made a second time on the retry: the lookup now counts the `EXPIRED` payment as the earlier
  attempt, and the order fails as `authorization_expired` with its stock released (#84).
- docs/webhooks.md said an order's `seq` starts at 1 for `order.created`; it starts at 0. Its
  example event (`order.completed`, `seq` 4) and test vector are corrected to match (#25).
- The chaos property no longer flags a correct `refund_exceeds_captured`: it priced a refused line
  refund at the cheapest units it could have been given rather than the dearest (#82).
- The simulator's control API accepts faults on `inventory.restock`, so the compose stack can
  lose or fail a restock as the in-process tests do (#81).
- `GET` requests answer `503 unavailable` when the database is down, as POSTs did, instead of
  `500 internal` (#78).
- Guava and snappy-java moved to versions without the new advisories (#75). The osv-scanner
  ignore list is empty: the two Spring Framework 6.2 advisories it held are fixed in 7.0.

## 0.1.0 (31 Oct 2026, not tagged)

The first complete version, built before releases were automated.

- Orders as an orchestrated saga: reserve stock, authorize, capture, ship, with compensations
  (cancel the shipment, void or refund, release the stock), cancel before capture and full
  refunds. The state machine is a CHECK constraint, and terminal states are tied to money.
- Crash safety: leases with `FOR UPDATE SKIP LOCKED`, fenced writes, no transaction across a
  network call, and resumed steps that ask the provider before acting again.
- A transactional outbox relayed to Kafka in order per order, and an idempotent consumer with an
  inbox table and a timeline at `GET /v1/orders/{id}/events`.
- Stripe-style idempotency keys on every POST, hashed API keys per merchant, strict JSON with
  size limits, JSON logs with a correlation id, Prometheus metrics and health probes.
- Fake payment, inventory and shipping providers with faults, latency and lost answers,
  in-process or as their own container; a chaos property test, a `SIGKILL` test of the packaged
  jar, the docker compose demo and the k6 benchmark.
