# payflow

The part of a checkout that turns "the customer pays for this order" into calls to a payment
provider, an inventory system and a carrier, and keeps all of them consistent when any one of
them fails, times out or the service itself is killed halfway through.

Java 25, Spring Boot 4, PostgreSQL and Kafka. Each order runs as an orchestrated saga
([Garcia-Molina and Salem, *Sagas*](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf)),
its events leave through a transactional outbox, and every POST takes a Stripe-style
idempotency key.

```console
$ curl -s localhost:8080/v1/orders -H "Authorization: Bearer $KEY" -H "Idempotency-Key: $(uuidgen)" \
    -H 'Content-Type: application/json' -d '{
      "items": [{"sku": "mug", "quantity": 2, "unit_amount": 1250}],
      "currency": "EUR", "payment_method": "pm_card_ok",
      "shipping_address": {"name": "Alice Example", "line1": "1 Main Street",
                           "city": "Springfield", "postal_code": "12345", "country": "NL"}}'
{"id":"6f1c...","state":"PENDING","amount":2500,"currency":"EUR",...}

$ curl -s localhost:8080/v1/orders/6f1c.../events -H "Authorization: Bearer $KEY" | jq -r '.data[].event_type'
order.created
order.inventory_reserved
order.payment_authorized
order.payment_captured
order.completed
```

## Running locally

```console
$ docker compose up -d --build
$ ./examples/demo.sh
```

The demo runs ten scenarios against the stack and prints each order's final state next to the fake
provider's ledger: a happy path, a declined card, a carrier refusing the address after capture
(refunded), a capture whose answer is lost, an idempotent retry, a `SIGKILL` of the service while an
authorization is in flight, and a refund of one mug of two whose refund and restock answers are both
lost, with the provider ignoring idempotency keys. That one prints the provider's refunds, the
restock and the mugs on the shelf before and after: one refund of 12.50, one mug back.

The last three pay in pounds with two tenders, a gift card for 20.00 and a card for 13.00. The
compose stack has one routing rule, `gbp-cards`, which sends card tenders in GBP to the second
payment provider, so the gift card stays at the first. Scenario 8 completes such an order, with
one authorization and one capture per tender, each at its own provider. Scenario 9 has the card
decline at the second provider, so the gift card's hold is voided at the first. Scenario 10
refunds half of scenario 8's order. The default `reverse_order` policy takes the card's 13.00 at
the second provider and 3.50 of the gift card at the first. The script fails if any tender's
state or either provider's ledger isn't what was owed. If ports
8080, 8081 or 8090 are taken, set `PAYFLOW_HOST_PORT`, `PAYFLOW_HOST_MANAGEMENT_PORT` and
`PAYFLOW_HOST_SIMULATOR_PORT` for both commands.

A second instance and a rolling restart:

```console
$ docker compose --profile pair up -d --build
$ ./examples/rolling-restart.py
```

This creates 10,000 orders for two merchants (`acme` and `globex`) across both instances, then
pages each merchant's listing 25 at a time, sending every cursor to the other instance, while
more orders keep arriving and each instance in turn is stopped with `SIGTERM` and started again.
It fails unless every merchant's listing has each of its orders exactly once, none of the other
merchant's, newest first, and unless every order completes with one authorization, one capture,
one reservation and one shipment on the fake providers' ledgers. A request that finds its
instance stopping goes to the other one with the same idempotency key. Python 3.10+, standard
library only; `ORDERS`, `PAGE_LIMIT` and `PAGE_DELAY` change the size and pace.

Redacting a customer and rotating both key sets under load, on the same two instances with the
settings in `examples/key-rotation.compose.yml` (an operator key, a 30 s archive delay and a 5 s
re-encryption pass):

```console
$ docker compose -f docker-compose.yml -f examples/key-rotation.compose.yml --profile pair up -d --build
$ ./examples/key-rotation.py
```

This seeds 2,000 orders, each with its own address, and six orders of one customer (completed,
partly refunded, fully refunded and declined), waits until all are archived and records their
books. Then, while orders keep arriving on both instances and seeded orders are read back, it
replaces `acme`'s API key through the operator API and revokes the old one, redeploys both
instances one at a time with `PAYFLOW_SECRET_KEYS` `demo1,demo2`, redacts the customer, redeploys
with `demo2,demo1`, waits for nothing to be sealed with `demo1`, and redeploys with `demo2` alone.
It fails if any request failed, if the revoked key still opens either instance, if any seeded
order's amounts, tenders, refunds, shipment or provider operations changed, if any order made
under load didn't complete with one authorization and one capture, if any of the customer's
values is left in any table (a `pg_dump` of the whole database), container log, broker message
or webhook delivery, if any key the run used is logged, or if any webhook delivery fails its
signature check. The next run rotates back from `demo2` to `demo1`. `SEED` and `LIVE_RATE`
change the size and pace.

Holds that run out, with the stack from `docker compose up -d --build`:

```console
$ ./examples/holds.sh
```

This restarts `app` with a 5 s reservation window and puts the default back when it exits. Three
unpaid orders hold stock while every authorization fails, the process is killed with `SIGKILL`
inside their window, and the next instance cancels each one once, as `reservation_expired`, with
the stock back on the shelf. Then a manual-capture order on a 20 s authorization is re-authorized
once before the hold lapses and captured at shipment after the first expiry has passed: the
provider's ledger shows exactly `authorize`, `reauthorize` and `capture`.

To run it from source, start Postgres and a Kafka-compatible broker, then:

```console
$ ./gradlew bootJar
$ java -jar build/libs/payflow.jar keygen acme      # prints a key and its config entry
$ PAYFLOW_API_KEYS='acme:<hash>' PAYFLOW_DB_PASSWORD=... java -jar build/libs/payflow.jar
```

Merchant keys live in the `api_keys` table. `PAYFLOW_API_KEYS` seeds it: each start imports the
keys it lists that the table doesn't hold yet and leaves the rest alone, so a key revoked in the
table stays revoked while it is still in the variable, and the variable can go once every
instance has started. On a running service an operator creates a key with `POST
:8081/ops/api-keys` (the key is in that answer only) and revokes one with `POST
:8081/ops/api-keys/{id}/revoke`. Both count on that instance at once and on the others within
`PAYFLOW_API_KEY_CACHE_TTL` (5 s), the interval at which each instance reloads the live keys; a
request never waits for the database to check its key. To rotate a merchant's key, create the
new one, let the merchant switch, then revoke the old one: both work meanwhile. Each key's
`last_used_at` is written at most once a minute (`PAYFLOW_API_KEY_LAST_USED_EVERY`).

Released versions come from a `vX.Y.Z` tag, which runs the whole gate again and then publishes
the jar, a CycloneDX SBOM and checksums on the GitHub release, plus an image for amd64 and arm64:

```console
$ docker pull ghcr.io/laiwf94/payflow:X.Y.Z
$ curl -s localhost:8080/livez | jq -r .components.build.details.version
X.Y.Z
```

A build from source reports the version in `build.gradle.kts` (a `-SNAPSHOT`). To run the demo
or the rolling restart against a published image instead of a local build, set
`PAYFLOW_IMAGE=ghcr.io/laiwf94/payflow:X.Y.Z` and start the stack with `--no-build`. What changed
in each version is in [CHANGELOG.md](CHANGELOG.md).

On Kubernetes, `deploy/kubernetes` has kustomize bases for a migration Job (`migrate/`), the
service (`app/`: a Deployment of two, its Service on port 80, a PodDisruptionBudget and the shared
ConfigMap in `config/`) and the fake providers for a trial (`simulator/`). Edit the addresses in
`config/configmap.yaml`, pick the image in `image/` (`kustomize edit set image
payflow=ghcr.io/laiwf94/payflow:X.Y.Z`), create the Secret, then migrate before each rollout:

```console
$ kubectl create secret generic payflow \
    --from-literal=PAYFLOW_DB_PASSWORD=... --from-literal=PAYFLOW_API_KEYS='acme:<hash>' \
    --from-literal=PAYFLOW_CURSOR_SECRETS="$(openssl rand -base64 32)" \
    --from-literal=PAYFLOW_SECRET_KEYS="k1:$(openssl rand -base64 32)" \
    --from-literal=PAYFLOW_DEPENDENCIES_PAYMENT_API_KEY=... # and each other dependency's key
$ kubectl delete job payflow-migrate --ignore-not-found
$ kubectl apply -k deploy/kubernetes/migrate
$ kubectl wait --for=condition=complete job/payflow-migrate --timeout=10m
$ kubectl apply -k deploy/kubernetes/app
$ kubectl rollout status deployment/payflow
```

The Job runs `payflow migrate`, which applies the migrations and exits 0, or non-zero if one
failed, starting nothing but a connection pool and Flyway; it gets only the database settings.
The service runs with `PAYFLOW_MIGRATE_ON_START=false`, so an instance only checks that the
schema has every migration it knows and refuses to start if not; a schema a newer version has
already migrated is fine. Outside Kubernetes the default, `true`, keeps migrating on start. Pods
run as the image's non-root user on a read-only root filesystem with every capability dropped,
roll one at a time without going below two ready, and get 45 s to drain on `SIGTERM`. Port 8081
(metrics and the operator API) is not in the Service, and the NetworkPolicy in `deploy/kubernetes/app`
lets only pods labelled `payflow.io/management-access: "true"` reach it: give Prometheus that
label, or add a `namespaceSelector` for one in another namespace.

`deploy/kind/smoke.sh` does all of that on a local [kind](https://kind.sigs.k8s.io) cluster, with
a throwaway Postgres and Redpanda, then sends an order through the Service and refunds it; CI runs
it on every push (`docker build -t payflow:smoke . && deploy/kind/smoke.sh`). Its checks run
against the compose stack too: `deploy/kind/checks.sh`.

`deploy/kind/rolling-upgrade.sh` upgrades such a cluster under load (its own, with two workers,
so the rollout's extra pod has room), the way a deploy should go: the previous release serves
orders from k6 (`deploy/kind/rolling-upgrade.js`, 20 a second for 240 s) while this commit's
migrate Job runs and the Deployment rolls to this commit's image.
No order may fail, and each one must complete exactly once on the fake providers' books; CI runs
it on every push (`docker build -t payflow:smoke . && deploy/kind/rolling-upgrade.sh`, with kind,
kubectl and k6 installed).

Upgrades rely on the previous version working on the new schema while its pods are replaced, so a
migration may only add things; removing one is a later contract migration marked
`-- contract: <why>`. CI enforces both: `scripts/migration_lint.py` rejects an unmarked drop,
rename, type change or new `NOT NULL`, and `deploy/upgrade/previous-release.sh` starts the
previous release (the newest release tag's image, or the parent commit until there is one) on this
commit's migrations and runs the same checks against it
(`docker build -t payflow:current . && deploy/upgrade/previous-release.sh`).
`MixedVersionUpgradeTest` in `./gradlew check` runs the previous release's jar and this one side by
side under load and stops the old one mid-load; each order records the saga step version that last
drove it, so a release that changes what a step means can keep older pods off its orders (see
"Mixed versions" in docs/DESIGN.md). The check builds the previous release from git, so it needs
the full history (`git fetch --unshallow` in a shallow clone).

Behind more than one instance, set `PAYFLOW_CURSOR_SECRETS` (at least 32 characters, the same
everywhere) so a listing cursor issued by one instance is accepted by the next. Set
`PAYFLOW_SECRET_KEYS` too, also the same everywhere: it encrypts webhook signing secrets and
order shipping addresses at rest (`id:base64key` with a 32-byte key, e.g.
`k1:$(openssl rand -base64 32)`). To rotate it, deploy `old,new`, then `new,old` (the first key
seals, all open); a job reseals everything the old key sealed, and `payflow_reencrypt_pending`
reaching 0 says the old key can go a day later. Without it each process uses a random key, webhook
secrets don't survive a restart, and addresses are stored in the clear. When upgrading from a
version that can't read encrypted addresses, roll out with `PAYFLOW_SEAL_ADDRESSES=false` first,
then turn it on.

Finished orders that haven't changed for `PAYFLOW_ARCHIVE_AFTER` (30 days; a refund settling or
a redaction is a change) move to archive tables with their tenders, refunds and refund shares,
500 to a transaction, once a minute. The API reads both, so an archived order, its listing
position, its refunds and its `merchant_reference` answer exactly as before. Refunding or
redacting one moves it back first, in the same transaction. `payflow_archive_orders_total`
counts the moves; `PAYFLOW_ARCHIVE_ENABLED=false` turns the archiver off.

Each provider's settlement report is compared with payflow's own books once a UTC day has ended
and `PAYFLOW_RECONCILIATION_SETTLE_AFTER` (2 h) has passed. Captures, refund shares and the saga's
reversals are matched by the provider's id and the reference payflow sent, and every
disagreement is a row in `reconciliation_findings`: `missing` (payflow moved money the report
doesn't show), `extra` (the report shows money payflow never moved) or `mismatched` (the amounts
or currencies differ). A missed day is caught up for a week. `payflow_reconciliation_findings_total`
counts new findings by provider and kind; `PAYFLOW_RECONCILIATION_ENABLED=false` turns it off.
Operators list the open findings and resolve each one (`corrected`, `written_off` or
`not_an_error`, with a reason) through the operator API; every decision is kept, and
`PayflowReconciliationFindingsOpen` warns when one has waited 3 days.

An order whose payment isn't captured in time is cancelled on its own, and any stock it holds
released: `payflow.holds.reservation-window` (15 min) after its stock was reserved, or
`payflow.holds.payment-window` (1 h) after it was created, whichever comes first. It ends
`CANCELLED` with `cancel_reason` `reservation_expired` or `payment_expired`. The clocks are rows in
Postgres, so they keep running across restarts and crashes.

To charge on shipment, create the order with `"capture_mode": "manual"`. It stops in
`PAYMENT_AUTHORIZED`, holding its stock, until `POST /v1/orders/{id}/capture`; the windows above
stop applying once it is authorized. The authorization lasts `payflow.holds.authorization-lifetime`
(7 days) or as long as the provider says, shown as `payment.authorization_expires_at`. A day
before it lapses (`payflow.holds.reauthorize-before`; `0` turns it off) payflow extends it once,
shows `payment.reauthorized_at` and writes `order.payment_reauthorized`. An order not captured by
the end fails as `authorization_expired`, as does one whose hold the issuer dropped early, with
nothing taken and the stock released.

Each merchant's requests are rate limited on each instance: a token bucket of
`PAYFLOW_RATE_LIMIT_BURST` (50) requests that refills at `PAYFLOW_RATE_LIMIT_RATE` (50) a
second, about a quarter of what a 4-vCPU instance completes, so one merchant at its limit cannot
take the instance over. An instance that serves a single merchant should raise both. Over it, a request is `429 rate_limited` with `Retry-After`, and has done nothing, so it
can be sent again with the same `Idempotency-Key`. Every authenticated response shows the quota in
`RateLimit-Limit`, `RateLimit-Remaining` and `RateLimit-Reset`. One merchant's own limit is
`PAYFLOW_RATELIMIT_MERCHANTS_<ID>_RATE` and `_BURST` (no underscore inside `RATELIMIT`: the
merchants are a map, and Spring Boot binds a map entry only from that form; an id with `-` or `_`
goes in a config file or `SPRING_APPLICATION_JSON` instead); refusals are counted in
`payflow_api_rate_limited_total` by merchant.

Merchants also share the saga worker. Each claim hands free slots first to the merchants with the
fewest orders in flight, and no merchant gets more than `PAYFLOW_SAGA_MERCHANT_MAX_IN_FLIGHT` of an
instance's 256 (by default a sixteenth, 16), so a flash sale or a backlog stuck on a slow
provider at one merchant leaves room for the others. A single-merchant instance, or a merchant
whose provider is slow, wants it raised. `payflow_saga_in_flight` shows each merchant's
count.

A slow provider can't take the worker over either: each dependency allows 128 calls in flight per
instance (`PAYFLOW_DEPENDENCIES_PAYMENT_MAX_CONCURRENT_CALLS`, and likewise for `SECONDARY`,
`INVENTORY` and `SHIPPING`). A call over that is not sent; its order steps aside for about as long
as a call to that provider takes, without using up a retry, and orders that need the other
dependencies carry on. `payflow_dependency_in_flight` and `payflow_dependency_bulkhead_rejected_total`
show it happening.

A provider that answers 429 or 503 with `Retry-After` (seconds or an HTTP date) gets the pause it
asked for: no call is sent to it from that instance until the time is up, capped at 60 s
(`PAYFLOW_DEPENDENCIES_PAYMENT_MAX_RETRY_AFTER`, and likewise for the others). The orders waiting
on it step aside without using up a retry, and calls to the other dependencies carry on.
`payflow_dependency_retry_after_total`, `payflow_dependency_pause_rejected_total` and
`payflow_dependency_pause_remaining_seconds` show it.

Webhooks are only sent to public addresses: a URL whose host is, or resolves to, a loopback,
private, link-local, metadata or CGNAT address is refused at registration and on every send. For
a development stack whose merchant server is on a private network, list that network in
`PAYFLOW_WEBHOOK_ALLOWED_NETWORKS` (CIDR, comma-separated).

Each event goes to every enabled endpoint whose filter takes it, as a `POST` of the event's JSON
signed in `Payflow-Signature: t=<unix seconds>,v1=<hex>`: HMAC-SHA256, keyed with the endpoint's
secret, over the timestamp, a `.` and the raw body. Answer with a 2xx; anything else is retried
with backoff for 3 days. One order's events reach an endpoint in order, and delivery is at least
once, so deduplicate by `Payflow-Event-Id`. [docs/webhooks.md](docs/webhooks.md) is the
receiver's guide: every header and field, a test vector, verification in Python, Node.js, Java and
openssl, and a complete receiver, all run by the test suite.

Prometheus and Grafana come with the stack as an optional profile:

```console
$ docker compose --profile monitoring up -d --build
```

Prometheus on `127.0.0.1:9090` loads payflow's alert rules (`/alerts` lists them), and Grafana on
`127.0.0.1:3000` opens on payflow's dashboard. The rules, their promtool tests and the dashboard
are in [monitoring/](monitoring/); [docs/DESIGN.md](docs/DESIGN.md#dashboards-and-alerts) lists
every alert, and [docs/runbook.md](docs/runbook.md) says what to do about each one (every alert's
`runbook_url` links to its entry). `payflow_orders_stuck{state}` counts what `GET /ops/orders/stuck` lists, so the
stuck-order alerts lead to the orders the operator API then shows. Add `--profile pair` to watch
both instances.

From alert to fixed order, with `OPS=http://127.0.0.1:8081/ops` and `AUTH="Authorization: Bearer
<operator key>"`: the `PayflowOrdersStuck` alert names the state, its description gives the
listing, `GET /ops/orders/{id}` shows the version to act on, and a resolve (or a retry once the
dependency is back) goes through the fences and the audit trail. The order's `traceparent` holds
the trace id that finds every log line written for it, the operator's action included:

```console
$ curl -s -H "$AUTH" "$OPS/orders/stuck?state=INVENTORY_RESERVED"
$ curl -s -H "$AUTH" -H 'Content-Type: application/json' -X POST "$OPS/orders/$ID/resolve" \
    -d '{"expected_version": 7, "reason": "provider outage, customer asked to stop waiting"}'
$ curl -s -H "$AUTH" "$OPS/orders/$ID/actions"
```

Configuration is environment variables; the main ones are listed in
[application.yml](src/main/resources/application.yml) and the limits in
[docs/DESIGN.md](docs/DESIGN.md#limits).

## The order flow

An order moves through reserve stock, authorize the card, capture, and book the shipment. If a
step fails for good (a decline, no stock, an address the carrier refuses) or runs out of time,
the saga undoes what came before it: cancel the shipment, void or refund the payment, release the
stock. The order ends `COMPLETED`, `FAILED`, `CANCELLED` or, after refunds, `PARTIALLY_REFUNDED`
or `REFUNDED`. Each refund is a row of its own, made at the provider by a refund worker and
recorded on the order only once the money has gone back. A refund of lines also puts those
units back into stock, once, after the money.

The interesting failure is the one where nobody knows what happened. A capture that times out
may have moved the money. payflow never retries a payment call blind: when a step runs again,
after a timeout or after a crash, it first asks the provider what exists for the order and acts
on that. Every attempt of a step also carries the same idempotency key. The tests switch the fake
provider's key handling off, and money still moves exactly once.

The saga is crash-safe because its state lives in Postgres, not memory. Workers lease orders
with `FOR UPDATE SKIP LOCKED`, hold no transaction across a network call, and fence every write
with the lease token. A killed process leaves its lease to expire, and the next worker resumes
the step knowing it is a resume. A process stopped with `SIGTERM` doesn't make anyone wait: it
stops claiming, lets running steps finish for up to 5 s, and hands every lease back, so the next
instance picks the orders up on its first poll.

The state machine is enforced by the database too. A CHECK constraint refuses illegal
transitions, and further constraints tie terminal states to money: a completed order is fully
captured, and a failed one kept nothing. Refunds are rows of their own, and a trigger checked at
commit refuses any set of them that would return more than was captured, even when they race.

Events leave through a transactional outbox
([Richardson](https://microservices.io/patterns/data/transactional-outbox.html)): each state
change writes its event in the same transaction, and a relay publishes to Kafka in order per
order, at least once. The consumer applies each polled batch of events in one statement and
deduplicates through an inbox table.

Idempotency keys follow Stripe's rules
([Leach, *Implementing Stripe-like Idempotency Keys in Postgres*](https://brandur.org/idempotency-keys)).
The same key and body replays the stored response, errors included; a different body is a 422;
a concurrent duplicate is a 409. The response is stored in the same transaction as the order.

Retries use exponential backoff with full jitter, each forward step has a deadline, and
compensations never give up. Money is `long` minor units with an ISO 4217 currency, and every
sum is overflow-checked. The fake providers fail like real ones, with errors, latency and calls
that are applied but never answered, and they run in-process or as their own container.

Around the saga sit hashed API keys compared in constant time and scoped per merchant, strict
JSON with size limits, JSON logs with a correlation id that follows an order into Kafka headers,
Prometheus metrics, liveness and readiness probes, and actuator on a loopback port.

## HTTP API

All `/v1` endpoints take `Authorization: Bearer <key>`. Every POST needs an `Idempotency-Key`.
The full contract is [openapi.yaml](src/main/resources/static/openapi.yaml), also served at
`/openapi.yaml`. Every event, on Kafka or in a webhook, has a JSON Schema under
[static/events](src/main/resources/static/events/v1), served at `/events/v1/<type>.json`; events
say which version of it they follow in `event_version`, and CI refuses a change to a published
version that a consumer couldn't ignore.

| Endpoint | Purpose |
|---|---|
| `POST /v1/orders` | Create an order; the saga starts once it commits. Returns `201` in `PENDING`. An optional `merchant_reference` is unique per merchant; `capture_mode` is `automatic` (default) or `manual`. Pay with one `payment_method`, or split the total with `tenders` (1-16 of `payment_method` and `amount`, adding up to the total in the order's currency); the order lists its `tenders` with each one's provider, routing rule, state and money. |
| `GET /v1/orders` | The merchant's orders, newest first, up to 100 a page with a signed `next_cursor`. Filters: `state`, `created_gte`, `created_lt`, `currency`, `merchant_reference`. |
| `GET /v1/orders/{id}` | The order, with payment, shipment and failure details, and `refunds`: its ten newest refunds, `has_more`, and the `pending_amount` still on its way back. |
| `POST /v1/orders/{id}/cancel` | Cancel before capture. `202`; the saga unwinds and ends `CANCELLED`, with `cancel_reason: requested`. |
| `POST /v1/orders/{id}/capture` | Capture a `manual` order waiting in `PAYMENT_AUTHORIZED`. `202` with `capture_requested: true`; the saga captures, ships and ends `COMPLETED`. |
| `POST /v1/orders/{id}/refund` | Refund whatever is left of a completed order's capture. `202` with the order as it is; it becomes `REFUNDED` once the provider has returned the money. |
| `POST /v1/orders/{id}/refunds` | Refund part of a completed order: `{"amount": 500}`, or `{"lines": [{"sku": "mug", "quantity": 1}]}` priced from the order. `202` with the refund, `PENDING`; the order becomes `PARTIALLY_REFUNDED` or `REFUNDED` once the provider has returned the money. |
| `GET /v1/orders/{id}/refunds` | The order's refunds, oldest first, each `PENDING`, `SUCCEEDED`, `FAILED` (with the provider's reason) or, for an order paid several ways, `PARTIALLY_FAILED` with the `refunded` amount; `tenders` shows each tender's share and how it ended, split by `allocation_policy` (`PAYFLOW_REFUND_ALLOCATION_POLICY`: `reverse_order`, `proportional` or `card_first`). |
| `POST /v1/orders/{id}/redact` | Erase the customer's personal data from an order that has ended: the shipping address keeps only its `country`, on the order and in every stored idempotent answer, in one transaction with an `order.redacted` event. `200` with the order and its `redacted_at`; asking again changes nothing. `409 order_not_redactable` while the saga still needs the address. |
| `GET /v1/orders/{id}/events` | The order's history as consumed from Kafka, including `refund.created`, `refund.succeeded` and `refund.failed` with the refund's id and amount. |
| `POST /v1/webhook_endpoints` | Register a webhook URL with `enabled_events` (`["*"]` or event types). `201` with the endpoint's signing `secret`, shown only this once and stored encrypted. At most 16 per merchant. |
| `GET /v1/webhook_endpoints`, `GET /v1/webhook_endpoints/{id}` | The merchant's endpoints, oldest first, or one of them; never the secret. |
| `POST /v1/webhook_endpoints/{id}` | Change `url`, `enabled_events`, `description` or `state` (`ENABLED`, `DISABLED`). An endpoint failing every attempt for 3 days is disabled by payflow (`disabled_reason: failing`) with a final `webhook_endpoint.disabled` notice; enabling it again gives it a fresh start. |
| `POST /v1/webhook_endpoints/{id}/rotate_secret` | A new signing `secret`, shown once. The old one keeps signing beside it for `previous_secret_expires_in` seconds (default a day, 0 to 7 days), so each `Payflow-Signature` carries both `v1` values meanwhile. |
| `DELETE /v1/webhook_endpoints/{id}` | Delete the endpoint; its secret is erased. |
| `GET /v1/webhook_endpoints/{id}/deliveries` | The delivery log, newest first, with each delivery's latest attempt (status, latency, the first 1,024 characters of the body, or why there was no answer). Paged like `/v1/orders`; filters `state`, `event_id`, `created_gte`, `created_lt`. |
| `GET /v1/webhook_endpoints/{id}/deliveries/{delivery_id}` | One delivery with the event as sent and every attempt. |
| `POST /v1/webhook_endpoints/{id}/replay` | Send settled deliveries again, by `event_id` or by `created_gte`/`created_lt` (optionally only `SUCCEEDED` or `FAILED`), each with a fresh 3-day retry window. At most 1,000 per replay. |
| `POST /v1/webhook_endpoints/{id}/ping` | Queue a signed `ping` to the endpoint, tried once; `202` with a `Location` to its delivery. |
| `GET /livez`, `GET /readyz` | Liveness, and readiness (database only; Kafka being down doesn't stop orders). |
| `GET :8081/actuator/prometheus` | Metrics, on the loopback management port. |
| `GET :8081/ops/orders/stuck`, `GET :8081/ops/orders/{id}` | Operator API, management port only, with an operator key (`PAYFLOW_OPERATOR_KEYS`): live orders whose step has run `older_than` (default `payflow.ops.stuck-after`, 15 min) with `min_attempts`, longest first; one order with its version, attempts and lease. |
| `POST :8081/ops/orders/{id}/retry`, `.../resolve` | `{"expected_version", "reason"}`. Retry makes the order due now with a fresh budget; resolve compensates a forward step (`failure.code: operator_resolved`). Refused with `409 version_conflict` on a stale version and `409 order_leased` while a worker holds it. Each action that goes through writes an `operator_actions` row and an `ops.action_taken` event (topic `payflow.ops-events`, never sent to webhooks) in its own transaction. See [DESIGN.md](docs/DESIGN.md#operator-actions). |
| `GET :8081/ops/orders/{id}/actions` | The order's audit trail: who did what, why, from which version and state to which, with request id and trace span. |
| `POST :8081/ops/api-keys` | `{"merchant_id", "label"}`: a new merchant API key, `201` with the `key` shown only this once (`Cache-Control: no-store`) and stored as its SHA-256, and its `id`, `prefix` (the key's first seven characters) and `created_by` (the operator). |
| `GET :8081/ops/api-keys`, `POST :8081/ops/api-keys/{id}/revoke` | Every key, or one merchant's (`merchant_id`), with status, who created and revoked it and `last_used_at`; never a key or a hash. Revoking stops the key at once on this instance and within the cache TTL on the others; revoking again answers the same, and an unknown id is `404 api_key_not_found`. Keys imported from `PAYFLOW_API_KEYS` show `created_by: PAYFLOW_API_KEYS` and no prefix. |
| `POST :8081/ops/event-replays` | `{"topic", "from", "to", "reason"}`, optional `"rate"` (events a second, default 500, at most `payflow.replay.max-rate`, 5,000) and `"after"` (a cursor from an earlier replay): send the order events created in `[from, to)` again, in order per order, into a topic of their own (never `payflow.order-events` or `payflow.ops-events`), each with a `replay-id` header. `from` must be inside the replay window (`payflow.outbox.retention`, 7 days, less an hour), else `422 outside_replay_window`. `201` with the replay. See [DESIGN.md](docs/DESIGN.md#replaying-sent-events). |
| `GET :8081/ops/event-replays`, `GET :8081/ops/event-replays/{id}` | Replays newest first (with the current `window_start`), or one: its `state` (`running`, `paused`, `completed`, `cancelled`), `cursor`, `replayed` count and who asked and why. |
| `POST :8081/ops/event-replays/{id}/pause`, `.../resume`, `.../cancel` | Pause a running replay where it is, resume it from its cursor, or end it for good; `409 event_replay_state` when it isn't in a state the action applies to. |
| `GET :8081/ops/reconciliation/findings`, `GET :8081/ops/reconciliation/findings/{id}` | Reconciliation findings oldest first, `open` by default (`status=resolved` or `all`), by `provider` and `kind`, paged with `cursor`; one finding with both amounts, how long it has been open and its trail of decisions. |
| `POST :8081/ops/reconciliation/findings/{id}/resolve`, `.../reopen` | `{"resolution", "reason"}` with `corrected`, `written_off` or `not_an_error`; a reopen takes only a `reason`. `409 finding_state` when it is already resolved, or open. Each one writes a `reconciliation_finding_actions` row with the operator, reason and request id in its own transaction. See [DESIGN.md](docs/DESIGN.md#reconciling-with-the-providers). |

Errors look like `{"error":{"code":"...","message":"...","request_id":"..."}}` with stable codes:
`invalid_argument` / `invalid_cursor` 400, `unauthenticated` 401, `not_found` 404, `method_not_allowed` 405,
`not_acceptable` 406, `order_not_cancellable` / `order_not_capturable` / `order_not_refundable` / `order_not_redactable` /
`order_reference_in_use` / `refund_exceeds_captured` / `refund_exceeds_purchased` /
`webhook_endpoint_limit_reached` / `idempotency_key_in_use` 409, `payload_too_large` 413, `unsupported_media_type` 415,
`idempotency_key_reused` 422, `rate_limited` 429, `internal` 500, `unavailable` 503. Another merchant's order is a
404, the same as a missing one, and so is another merchant's webhook endpoint. openapi.yaml lists the codes each response can carry.

## Test suite

| What | How |
|---|---|
| Money and stock under chaos | jqwik generates failure rates for every call to the four dependencies (two payment providers, each failing on its own, inventory and shipping), whether the payment providers honour idempotency keys, orders of `acme` and `globex` in EUR and USD with one to three lines (a sku may sit on two lines at two prices) paid by one to three tenders (cards that may decline, and gift cards) routed by the real router to either provider, bad addresses, scarce stock and cancels, crash points inside the saga, refund and timer workers, manual-capture orders asked to capture at random moments, short hold windows and authorization lifetimes with holds that lapse early, up to four bursts of amount, line and full refunds whose requests start together on their own threads and race for the same orders, split by a random allocation policy, and tenders refunded directly at the provider so that shares are refused. After everything settles, both providers' own ledgers must show: every order terminal, completed orders charged exactly their amount once, each tender its share, failed and cancelled orders holding nothing on any tender, no tender authorized or captured twice, each tender routed where the rules say and unknown to the other provider, each refund's shares in its policy's order, within each tender's capture, each made once at its tender's provider or refused only by a tender refunded outside payflow, and the refund `SUCCEEDED`, `PARTIALLY_FAILED` or `FAILED` as they say, each provider's ledger balancing, each line refund that returned money restocked once with exactly its lines, line refunds adding up to what their units cost, every refusal justified by what was refunded or given up in the end, stock held equal to what shipped orders bought less what refunds returned, each order's events a legal path, no capture above its authorization or on a lapsed hold, manual orders captured only on request and each tender extended at most once, every refused capture refusable at that moment, every cancel nobody asked for made by a hold timer, no timer left behind, each tender agreeing with the provider's status for its payment, and each refund's `refund.created` and then `refund.succeeded` or `refund.failed` event exactly once, with the order's change right after any refund that returned money. 200 tries on every push and 10,000 nightly (`-PchaosTries=N`). Deliberately broken versions of the saga and the refunds fail it. |
| Killing the process | The packaged jar runs as a child process and is killed with `SIGKILL` once while an authorization is in flight and once after the provider captured but before the service heard back. It completes with one authorization, one capture and one shipment. |
| Crashing inside merged paths | The worker is killed at every crash point an order passes, one at a time: inside the claim before the tenders are read, after the claim, before and after each step, inside each step's transition before it commits, and after it commits. Orders with one tender, two tenders and a declined second tender, with the provider's key handling on and off (132 cases). Each order ends exactly as an uncrashed one: same state, events, tenders, money at the provider, stock and shipment. |
| Migrating apart from the service | `payflow migrate` on an empty database applies every shipped migration and a second run applies none, without importing a key or starting a web server; the packaged jar does it from `PAYFLOW_DB_*` alone with exit status 0, and exits non-zero against a database it can't reach. With `PAYFLOW_MIGRATE_ON_START=false` the service refuses an empty schema and one stopped part way, applying nothing, starts on a current one, and starts on one a newer release has migrated further. `KubernetesManifestsTest` holds `deploy/kubernetes` to the service: every variable is one it reads (provider URLs bound as the service binds them), probes and ports are its own, the Service and PodDisruptionBudget select only the API pods, rollouts keep every replica, the grace period covers the drain, every pod is hardened, and the image tag is the build's version; CI renders each base and validates it with kubeconform. CI's `kind` job deploys them to a kind cluster with the commit's image and sends an order through the Service to completion and a refund, checked against the fake provider's ledger and the timeline from Kafka; the migrate Job's second run applies nothing. `KindSmokeTest` holds `deploy/kind` to the manifests. |
| Stopping the process | The packaged jar is stopped with `SIGTERM` while an authorization is in flight (it finishes and the lease is released) and while a capture outlasts the shutdown grace (the lease is fenced and expired). With a 90 s lease, the next instance resumes on its first poll and completes with one authorization and one capture. In-process tests cover draining, the deadline, and claims made while stopping. |
| Database and broker outages | The packaged jar on a Postgres and a Redpanda of its own, under 25 orders a second (a tenth declined, a tenth undeliverable, a tenth cancelled at once, a tenth refunded once complete, the provider taking 100 ms a call), with Postgres and then Redpanda frozen with `docker pause` for 30 s each. The client sends each order again under its key after a 503 or a time-out. Readiness answers 503 while the database is frozen and 200 again within seconds of its return; while the broker is frozen it stays ready, every order is accepted and orders keep completing with their events queued in the outbox. Afterwards every order exists once and ends where its kind says, and against the simulators' books: completed orders authorized and captured once for their amount, failed and cancelled ones keeping no money and no open hold, refunded ones refunded once in full, stock conserved and held only for orders that kept their goods, live shipments only for those, no lease or timer left, and every order's events in the timeline once each, in order, under the outbox's sequence numbers, as a legal path ending in the order's state. |
| Lost answers | Every money-moving call is applied by the provider and its answer lost, over real HTTP with real read timeouts, with the provider's key handling on and off. A line refund's restock is lost before and after the inventory applies it: the money goes back once and the stock comes back once. |
| State machine | Every one of the 144 state pairs is tried with raw SQL; the database accepts exactly the 16 the code allows. The migration that drops `REFUNDING` refuses to run while an older release still has an order in it. |
| Payments | Raw SQL moves orders through every path, and each order's one tender follows in the same statement, with the keys the steps send and a state for where its money went: pending, authorized, captured, partially refunded, refunded, voided, expired, declined or canceled. Claims, retries and cancel requests leave the tender row untouched. The database refuses a tender captured past its amount, refunded past its capture, or in a state its money contradicts. The backfill migration runs over 4,513 orders an older release left in every state, with one order moved on between the two migrations, and a second run adds nothing. The chaos property checks each order's tenders against their rows after every try. |
| Split tender | Orders paid with two or three tenders, on the real steps and the provider simulator. Each tender is authorized and captured in position order under its own keys and reference, and recorded before the next. A decline on the second tender voids the first. A decline on the first never tries the others. A hold lost before the last capture refunds the earlier captures last first. A failed shipment refunds every tender last first. A cancel between tenders voids both, last first. A crash between tenders, or after an authorization whose answer was never recorded, resumes at the next tender without authorizing twice. A lost capture answer is found, not repeated. A manual order extends and captures every tender. An order failed before payment cancels its tenders. Tenders that don't add up to the order are refused. The mirror for older binaries leaves orders written by this binary alone, and still mirrors an older binary's writes. |
| Refund bounds | Raw SQL refunds race each other in `READ COMMITTED` and `SERIALIZABLE`; the database never lets them add up to more than the capture, or return more of a line than was bought. Ten requests for 6.00 of a 25.00 order race through the service, and exactly four are made. Over HTTP, ten amount refunds and six one-mug refunds of a two-mug order race: exactly four and two are made, the rest are `409`, and the provider holds exactly those refunds. A line refund is priced from the order's lines, however its units are split. |
| Refund worker | Partial refunds settle on their own and add up to a full one, each with its `refund.created` and `refund.succeeded` events under versions of their own; a refused refund fails and frees its share; an unavailable provider is retried with backoff; a worker killed after the provider refunded, with key handling off, is resumed without a second refund; a stale lease can't settle; `SIGTERM` hands back a refund still waiting for the provider. |
| Split refunds | Each allocation policy on orders paid with two or three tenders: shares made in the policy's order at each tender's own payment and recorded one by one, each tender refunded no more than it captured, and the rest always balancing to a full refund. A tender that refuses leaves the refund `PARTIALLY_FAILED` with the rest free to refund again; every tender refusing fails it whole and frees its lines; a partly failed line refund restocks once. A crash after a share was recorded, and another after the provider refunded but before the share was, resume without a second refund, with the provider's key handling off. The database refuses shares over a tender's capture, shares that don't add up, another order's tender and a refund settled ahead of its shares. A refund the previous release created is split when first claimed, and one it settles has its share settled with it. A property checks every policy over 2,000 random sets of 1 to 16 tenders. |
| Rate limits | A token bucket on a hand-moved nanosecond clock, near the end of the long range so times must be compared by difference: the burst, then one token per interval to the nanosecond and never past the burst, a steady client at the rate never refused, ten times the rate getting the burst plus the rate, and no more taken than the bucket holds under concurrent requests. Through the whole HTTP stack on that clock: three creates and then a 429 with `Retry-After` and `RateLimit-*` that creates nothing, the token back exactly when promised, reads counted too, a client that waits the `Retry-After` it is given never refused twice in a row over a simulated minute, a refused request's idempotency key free to use once the wait is over (a replay waits for a token like any other request), and another merchant unaffected. |
| Merchant share | A thousand orders waiting at one merchant on a hand-moved clock, while three others send one at a time and in a burst of 20: every claim is as full as the cap allows, no merchant passes its cap, every merchant with work gets at least an equal share of the batch, each merchant's oldest go first and every order runs once, one-at-a-time orders run in the poll they arrive and the burst within five, and the merchant alone runs at its cap. The claim's ranking, cap and index use against Postgres, and a background worker with one merchant hung at its cap still running another's orders at once. |
| Provider bulkheads | A semaphore per dependency under contention from 200 threads never lets more than its limit through; a full one answers at once without sending, and gives every permit back however the call ends; over real HTTP to the simulators, with the payment provider holding both its permits on slow calls, an order still reserves its stock at once and its payment step is deferred unleased, unsent and without spending an attempt, then completes with one authorization; deferrals spend no attempts or backoff, keep an attempt in doubt resumed, compensate a forward step at its timeout and never stop a compensation or a refund. |
| Provider Retry-After | `Retry-After` in seconds and in all three HTTP date formats, two-digit years, past dates, oversized and malformed values; a 429 or 503 with it pauses every call to that provider until it ends (kept between the busy delay and `max-retry-after`, lengthened but never shortened by a later answer), without one it stays a plain retry, and other providers are not paused; over real HTTP to the simulator, the refused order waits the second asked for without spending an attempt, a second order's call during that second is not sent, inventory carries on, and both complete with one authorization each; a 503 whose `Retry-After` is an HTTP date defers its order until that time, as a pause and not a retry. |
| Routing | Router rules on currency, method and merchant: first match wins, every set condition must hold, prefixes and exact methods, the default route, and a decision counted per provider and rule; a configuration with an unknown provider, a duplicate, malformed or reserved id, no condition, a bad currency, method or merchant, or over 100 rules is refused at startup. The second provider's adapter against its simulator over real sockets: a whole payment life there and none at the first, refusals as the first provider's decline codes, its numeric error codes as the codes the steps act on, outages and lost answers classified the same way, fault plans of its own, its own wire format, and bodies it would never send refused. End to end on both simulators: a euro card order runs wholly at the second provider, a tender no rule matches takes the default, a split order pays each tender at its own provider, a decline at the second voids the tender held at the first, lost answers there are found and not repeated, and a split refund goes back through each tender's provider. The database refuses a malformed rule, and an older binary's insert still gets the default route. |
| Timers | Real Postgres: a timer fires at its due time and not a microsecond before, once; a failing handler's writes roll back and it is retried with full-jitter backoff without giving up; a reschedule or cancel after the claim fences the fire out, and a cancel waits for a fire that is committing; a crash mid-fire rolls back and the timer fires once when the lease runs out; a stop gives back unstarted claims at once and leaves a fire in flight to finish. Four instances fire 3,000 timers due within one second exactly once each and none early, while one crashes mid-fire and another is replaced. Schedules commit or roll back with the caller's transaction, and need one. Raw SQL can't store a malformed timer. |
| Holds that run out | Real steps over HTTP, the wired expiry handlers and one clock for the saga and timer workers: stock held past the reservation window is released and the order cancelled once, not a microsecond early; an authorized order is voided; an order stuck before reserving is cancelled at the end of its payment window; a paid order leaves no timer behind; the first reason to cancel is kept; a timer that fires after the order moved on changes nothing; a fenced move keeps its timers; a fire holding its timer while the saga captures neither deadlocks nor keeps the money. The packaged jar is killed with `SIGKILL` inside a 5 s window and the next instance cancels the order once, no earlier than it was due. Raw SQL can't store a cancel reason without a cancel. |
| Manual capture | Real steps over HTTP and one clock: a manual order waits authorized, unleased and off the due list, with no hold timers, until the capture request, then captures and ships once; asking twice gives the same answer; automatic, unauthorized, cancelling and expired orders are refused and nothing is written; an authorization nobody captures fails the order at its expiry, not a microsecond early, voided with its stock released; a cancel while waiting voids it; a capture or cancel landing between the step's read and its wait still leaves the order due now; a capture asked for 50 minutes after authorizing gets the whole 2-minute step timeout. Raw SQL can't ask a non-manual order to capture. |
| Re-authorization | Real steps over HTTP, the extension timer and one clock for the saga, timers, requests and the provider: a waiting order is extended once at the timer's due time, not a microsecond early, records the provider's new expiry and `reauthorized_at`, writes `order.payment_reauthorized`, and is captured after its first expiry; one still waiting fails at the new expiry without a second extension; a hold the issuer dropped early fails the order as `authorization_expired` from the extension or the capture, with nothing taken and stock released; a lost extension answer is found by lookup and never repeated, even with provider keys off; an outage retries on a fresh step clock; a capture or cancel leaves nothing to extend. The simulator's expiry, extension, early-expiry rate and control API are tested on their own and over HTTP. |
| Outbox and consumer | Three relays at once keep each order's events in sequence; a crash after sending produces duplicates, never gaps; every event delivered twice lands once; poison records go to the dead-letter topic. The outbox's daily partitions: a day is dropped only past retention and once all its events are published; a transaction holding the outbox makes maintenance give up after its 200 ms lock timeout, and a writer queued behind it waits no longer; a day is created alongside an open writer; `EXPLAIN` of the relay's own queries, with custom and generic plans, reads only the days from its horizon on. The upgrade turns an outbox that has events into the first partition without copying a row. |
| Idempotency | Replays, replayed errors, reuse with another body or path, 20 concurrent duplicates creating one order, takeover of an abandoned key, rollback and release on a 5xx. A taken `merchant_reference` is a 409 that replays with its own key, and 20 concurrent creates with one reference make one order. |
| API | Every endpoint and error code over real HTTP, and a validation matrix: zero, negative, bounds and bounds+1, wrong types, decimals, strings for numbers, 5,000-character fields, emoji, RTL and CJK text, script tags, control characters, unknown currencies and countries, oversized and chunked bodies, and tenders that don't add up, are in another currency, number 0 or 17, or come with a `payment_method`. A split order over HTTP captures each tender, and a decline on the second voids the first. |
| Listing | jqwik pages through two merchants' orders with random filters and page sizes while orders keep arriving, many tied on `created_at`, and every page boundary goes through a signed cursor: no order is repeated, none that existed when paging began is skipped, and the order is strictly newest first. Over HTTP, two threads insert while 300 orders are paged; a flipped bit, another merchant's cursor or changed filters is a 400. |
| Redaction and rotation under load | Outside the gate, against the compose stack: `examples/key-rotation.py` replaces and revokes a merchant's API key, redeploys two instances three times to rotate the sealing key (`old,new`, `new,old`, `new`) and redacts a customer's archived orders, all under load, then checks that no request failed, the books and provider ledgers are unchanged, the customer's values are in no table, log, broker message or webhook, no key was logged, and every webhook verified with the endpoint's first secret. |
| Rolling upgrade in kind | CI's `rolling-upgrade` job: the previous release deployed to kind and smoke-tested, then this commit's migrate Job and a rollout to its image while k6 sends 20 orders a second through a NodePort, with 100 ms on every authorization and capture. A lost answer, a 503 or a key still in use is retried under the same key; no order may fail, the load must outlast the rollout, and every order must be `COMPLETED` once, with no lease or timer left, one authorization and one capture of its amount, its reservation and shipment on the fake providers' books, stock down by exactly what was ordered, and its five events once each in the timeline. |
| Rolling restart | Outside the gate, against the compose stack: `examples/rolling-restart.py` pages 10,000 orders of two merchants across two instances while each is stopped with `SIGTERM` and started again under load, and checks every listing and every provider ledger. |
| Holds end to end | Outside the gate, against the compose stack: `examples/holds.sh` kills the service with `SIGKILL` inside three unpaid orders' 5 s reservation window and checks that the next instance cancels each once, no earlier than due, with its stock released; then a manual-capture order is re-authorized once before its 20 s hold lapses and captured after the first expiry, with exactly `authorize`, `reauthorize` and `capture` on the provider's ledger. |
| Webhook endpoints | Over HTTP: the secret is in the `201` and nowhere else, neither in any read nor in the database (the endpoint's row and the stored idempotent answer are scanned for it), yet it opens again to sign; a retry replays the same endpoint and secret; changes, deletion, merchant isolation, and ten racing creates against twelve endpoints make exactly four. Raw SQL can't store a bad state, URL, event filter, secret, delivery schedule or attempt. Every bit of a sealed secret is covered by its tag, and a secret moved to another row doesn't open. Loopback, private, metadata, CGNAT, IPv4-mapped and other non-public hosts are refused at registration and on update. |
| Webhook sender | Real sockets on loopback: a resolver that rebinds after the first answer is looked up once per send and the connection goes to the checked address; one bad address among several refuses the send; mapped, NAT64 and 6to4 literals are judged by the IPv4 address inside; a redirect is an answer, not followed; a head or body sent a byte at a time is cut off at the deadline; a 4 MiB body by length, until close and chunked is read only to 1 KiB; TLS carries the host in SNI and refuses a certificate for another name. No 3xx (301, 302, 303, 307, 308) is followed, wherever it points; checked addresses are tried in order without a second lookup; a name that passed registration and then points at the metadata address is refused at send time; a head that never ends, sent as endless interim answers, one endless header or an endless status line, is a protocol failure at 16 KiB; a body that stalls or trickles in chunks keeps its status at the deadline; chunk sizes that are signed, too large or not hex, and Content-Lengths that are negative, repeated or not a number, end the body there. Every address range is tested on its own. |
| Receiver's guide | docs/webhooks.md is run: its test vector is recomputed, its example body is Postgres's own rendering, the Python, Node.js and Java examples give payflow's answer on 26 edge cases and 300 generated requests (random bodies, one or two signing secrets, clocks either side of five minutes, bits flipped in transit), the openssl command recomputes the signature, and the complete receiver is started and sent real signed requests: it accepts a rotation in progress, acknowledges a repeat as a duplicate, and refuses a changed body, a secret it doesn't hold and a stale timestamp. |
| Webhook delivery | Real Postgres and a stand-in merchant server on loopback: the relay fans each event out to every enabled endpoint whose filter takes it, once even when handed over twice; the signature checks out over the exact bytes sent; 500, 302 and 429 retry with full-jitter backoff and every attempt is logged; a delivery that never succeeds is retried to the edge of its window and given up; one order's events arrive in order while other orders and endpoints carry on; a slow endpoint holds only its own slots; a finished attempt claims the next without waiting for the poll, so one endpoint drains 300 deliveries (200 of them one order's events in sequence) through 4 slots with a 2 s poll in seconds; a claim that outlived its lease is fenced; addresses are checked again on every send; a stop hands back an attempt still waiting for its answer; during a secret rotation a delivery verifies with either secret and after it only with the new; an endpoint failing for three days, or failing a delivery's whole window, is disabled with one final notice to it and to the endpoints that subscribe, and enabling it again sends what waited; payflow's own faults don't count against an endpoint. |
| Webhook secret rotation | Over HTTP: the new secret is shown once and stored only sealed, the old one signs until it expires, a second rotation drops the oldest, 0 stops the old secret at once and 7 days is the longest, a refused rotation changes nothing, a retry replays the same rotation, and expired previous secrets are hidden and then wiped. |
| Webhooks end to end | The saga, relay and dispatcher in the background and a stand-in merchant in a container that verifies with docs/webhooks.md's Python example: a completed, twice-refunded order and a declined one; the merchant's first three answers are 500s and it rotates its secret mid-stream, deploying the new one only after payflow signs with both. Every event arrives exactly once with the stored bytes, each order's in `seq` order from 0, no signature is refused, the failures are retried as later attempts of the same deliveries, and the delivery log and the endpoint's health agree. |
| Webhook delivery log | Over HTTP with the dispatcher sending to a loopback server: the log shows each delivery's latest attempt and the detail every attempt, with bodies cut to 1,024 characters; 25 deliveries in ties page with no repeats or gaps while more arrive, and a cursor is refused on another endpoint, with other filters or in the order listing; a given-up delivery four days old is replayed with a window of its own and retried; a range replay touches only settled deliveries of that endpoint, and 1,001 matches are refused without a change; a ping is signed, logged, tried once and refused on a disabled endpoint. |
| Fuzzing | jqwik fuzzes every parser a caller reaches. Over real HTTP, request bodies on all six POST routes that take one, derived from valid ones by dropping, retyping, renaming and adding fields, oversized arrays, numbers past every limit, control characters and astral pairs, documents nested up to 2,400 levels deep, and broken text; the six headers the API reads, replaced, removed or repeated; the listings' query strings; and path ids. Every answer must be below 500, an error must carry a documented code at its status and the request id, the caller's safe `X-Request-Id` must come back, and the same POST sent again with its key must get the same answer. On their own: any string given to the `traceparent` parser is read exactly as the specification lays it out or refused, and a one-character change never reads as another context; any string given as a cursor is `invalid_cursor` and nothing else, and one changed character or bit is refused; an `Idempotency-Key` is claimed exactly as sent or refused before anything runs; and the body hash ignores key order and whitespace and nothing else. It found three bugs, #100 to #102, each fixed with a test of its own. |
| Threat model | [docs/threat-model.md](docs/threat-model.md) lists each asset, boundary, threat, control and the tests that hold the control. `ThreatModelTest` fails if a test it names no longer exists, or a CI job it names is gone. Its two findings each have a test: every response on both ports carries `Cache-Control: no-store`, `nosniff` and a CSP that allows nothing, the 401s, the 503s written after a response reset and the operator API included; and the manifests' NetworkPolicy opens 8081 only to labelled pods, none of payflow's own. |
| Contract | The OpenAPI document and Spring's routes must match both ways. Every documented response and every error code it lists is produced by a real request and checked against its schema and headers, nothing undocumented comes back, and the spec's codes are exactly the ones the code can send. |
| WAL relay | Against Postgres at `wal_level=logical` and Redpanda: 40 orders written by four threads at once reach Kafka each in sequence, byte for byte as stored, with no outbox row updated; a new session after a stop sends each event exactly once; a relay killed after Kafka acknowledged a batch but before confirming sends it again and skips nothing; only the advisory-lock holder streams and a standby takes over when it stops; killing the fence connection ends the stream and a new session carries on; events from before the slot are published the polling way first; the listener hears every event and operator events go to their own topic; with Kafka down nothing is confirmed and both lag gauges show it. The relay's recorded snapshot empties the backlog gauges with no row marked and replays find every streamed event sent; switching back to polling waits while a WAL relay leads, then marks what the stream sent, drops the slot and sends only the rest; a slot created again doesn't send its predecessor's events twice. What counts as sent against a transaction still running when the snapshot was taken, for partition drops, default-partition cleanup and the hand-back, with the backlog read through the transaction index on every partition. The `pgoutput` decoder on hand-built messages, logical messages included. |
| Event replay | Against Postgres and Redpanda: a replay sends exactly the order events of its range, each order's in sequence, keyed and headed like the live stream plus `replay-id`, and no operator events; it stops in front of an event the relay hasn't sent and waits for its range to settle; a replayer killed after Kafka acknowledged a batch is taken over from the cursor with that batch sent twice and nothing missed, and can't send again; pause, resume and cancel; a stopping instance hands its replay back; 300 events at 100/s take at least 3 s; days and default-partition rows an unfinished replay covers outlive retention. Over the operator API, every rule a replay must meet and every refusal. |
| Upgrades | `scripts/migration_lint.py` fails CI on a migration that drops a table, view, sequence, type or schema, drops or renames a table or column, changes a column's type, sets `NOT NULL`, adds a `NOT NULL` column without a default, or truncates or deletes, inside a `DO` block too, unless a `-- contract:` comment right above it says why; comments, strings, identifiers and function bodies don't count, and the one shipped exception is pinned by hash. CI's `previous-release` job applies this commit's migrations, starts the previous release on them without migrating, and sends an order through it to completion and a refund. `PreviousReleaseTest` holds the job to the image release.yml publishes and the setting the service reads. `MixedVersionUpgradeTest` runs a rolling upgrade from the previous release's jar (built from git by `previousBootJar`) to this one as child processes under load, SIGTERMs the old one mid-load, and checks every order completed and was charged, captured and shipped exactly once, with its five events once each; `OrderRepositoryTest` holds the claim to the step version fence. |
| Event contract | Every event any test writes, in the outbox or as a webhook-only notice, is checked against its type's JSON Schema before each test empties the database and once more at the end, and may carry no field its schema doesn't declare; the test task fails on a violation, or when the whole suite ran without producing one of the 22 types. The schemas must name exactly the types payflow writes, and the webhook guide's example must follow its own. `scripts/event_contract.py` fails CI when a published type and version would accept something it didn't before, compared with the last release and with the parent commit. |
| Reconciliation | Over HTTP with the saga and refund worker running on both providers, each report read through its own adapter: agreeing books (paid, partly and fully refunded orders on each provider) find nothing; a capture and a refund settled short, a stray capture whose reference looks like payflow's, a terminal sale with its refund and a provider that lost its report find exactly one finding each, and reconciling again or the next day adds none. A reversal is matched to its line and a short one found. A line booked at 00:05 meets a capture recorded at 23:58 within the 15-minute margin and is missing without it. A held day is left alone; a report failing on its second page frees the day and the next run reads the rest, keeping the first page once; a round reconciles each due day once. Both adapters page through their provider's report in its own format and classify its failures like any call. |
| Reconciliation findings | Over the operator API on real sockets: only on the management port and only for operators; open findings oldest first with every field an operator needs, filtered by provider, kind and status; 5 at a time across 23 findings, with a new one detected after every page, no finding is skipped or repeated. Resolve and reopen with each refusal (a bad body, decision or reason, an unknown id, deciding twice, reopening an open one) recording nothing; eight operators racing on one finding decide it once. The trail lists every decision with its request id; the database refuses changing what a finding says, deleting one, a half-written resolution, and any change to the trail. |
| Events and reconciliation, end to end | The packaged jar with the WAL relay, on a Postgres and a Redpanda of its own: a week of order events (1,150) is replayed through the operator API at 400/s into a new topic, paused and resumed on its cursor, and a fresh consumer group reads exactly that week, each event once and each order's in sequence, byte for byte as the live stream carried it. The process is then killed with `SIGKILL` while the relay holds a batch the frozen broker hasn't acknowledged; the next one resumes from the last confirmed position, so nothing confirmed is sent twice and nothing is lost. A capture the provider booked short is found by the next process's reconciler as the one `mismatched` finding, resolved by an operator with its trail, and the open-findings gauge goes back to 0. |
| Archive | Over HTTP with the saga, refund worker, relay and timeline consumer running: 1,200 orders finished 40 days ago move in batches of exactly 500, 500 and 199, leaving orders finished 10 days ago, a live order and one with a refund still running; mid-way and afterwards both merchants' listings, page by page, and each sampled order read the same JSON as before. A split-tender order with a line refund and a declined order archive and read the same, with their refunds and events; a refund moves the order back and splits across both tenders, and the refunded order archives again. Six refunds racing on an archived order all succeed; redacting an archived order leaves its address in no table, and redacting again leaves it archived and writes nothing; a reference held by an archived order stays taken, also while 300 orders are archived 25 at a time under creates racing for their references. Each archive table has its live twin's columns in order and every CHECK, and refuses updates and live orders; a page reads each table with a backward index scan that stops at the page. |
| Field encryption | Real Postgres: no name, street, city or postal code in any column of `orders` or `orders_archive`, and addresses read back whole, live and archived; a sealed address copied to another order doesn't open, and the database refuses a sealed address beside a full one; without configured keys addresses stay in the clear. A rotation from `test1` to `test2,test1` reseals live orders, an order stored in the clear, an archived order and an endpoint's current and previous secrets in batches of two, after which `test2` alone reads every order and signs with the same secrets; a value that doesn't open is skipped and counted while the rest move; an archived row accepts resealing and nothing else; the job's lookup reads the key index. Values are text naming their key, every one with its own nonce, refused when malformed or tampered with. |
| Key rotation | Real Postgres: instances on overlapping rings (`test1,test2` and `test2,test1`) read each other's addresses and webhook secrets, which an instance on `test1` alone can't. Mid-run, both write, read and touch orders while the archiver and redactions run and both instances' jobs reseal toward opposite keys: no read or signature fails, no redaction or version is lost, and once the last instance is on the new ring one pass leaves nothing under the old key. Values under a key that isn't configured, tampered ciphertext, a relabelled key id and a tampered webhook secret fail to open with messages carrying no key or data; the job reseals around them, and a restored key lets its values read and move. A webhook whose secret doesn't open sends nothing until an instance with its key sends it correctly signed. |
| Erasure | Over HTTP with the saga, refund worker, relay, timeline consumer and webhook dispatcher running, and an endpoint whose deliveries never get through: before a redaction a scan of every table finds each address value exactly in `orders` and `idempotency_keys`, and after it in none, the redaction's own timeline entry and webhook delivery included. A replay of the create shows the redacted order, a second redaction writes nothing, refunds carry on, and six redactions racing a full refund of the same order leave no stored answer with an address. A live order and another merchant's are refused, and the database refuses a redacted row that kept its street or is still in the saga. |
| Log scan | Every line the suite logs, in the test JVM and in each payflow process a test starts, is checked for personal values (every address field the tests send or build) and key material (configured API, operator, sealing and simulator keys, and anything shaped like a generated API key, webhook secret, sealing key or sealed value); one finding, or a missing report, fails the test task. A value logged on purpose through the real logger is found, with the test that logged it. |
| Operator API | Over real sockets: absent from the public port, closed to merchant keys and missing keys, and an operator key opens nothing on `/v1`. Stuck orders by step age, attempts and state, longest first, without finished or parked manual-capture orders. Retry and resolve refused on a stale version, while a worker holds a live lease (whose own write then goes through), and on finished orders; a resolved order compensates to `FAILED` with its event; a worker whose lease ran out is fenced after either action, and a retried order still reads as recovered. Eight operators racing on one version write once. With the real worker mid-authorization, both actions are refused and leave no trace while the worker completes the order; once its lease runs out a resolve goes through, the worker's late write is refused and the compensation voids the hold the provider made. Each action's audit row and `ops.action_taken` event commit with it or not at all, the table refuses updates and deletes, and a `*` webhook endpoint never gets an operator event. |
| API keys | Real Postgres and real sockets: the configured keys are imported once and a revoked key is never revived by the next import; a hash named for two merchants fails the start; with no key anywhere the service starts only if operators can create one, and an imported key outlives the variable. A key made through the operator API is stored as its hash, is in no column in the clear, opens `/v1` at once and stops at once when revoked, while another instance's copy follows only on its refresh; an unknown key costs no query; a merchant's two keys both work while it rotates. `last_used_at` is written at most once a minute and never moves back; with the database down the loaded keys keep working and the use waits for the next refresh. The table refuses deletes, un-revoking and every change but revoking and use. Rotated under load across two instances, the new key never fails once loaded and the revoked one stops at once where it was revoked, within one refresh elsewhere, and never comes back. |
| Stuck order, end to end | The packaged jar on a database and broker of its own, with the provider refusing every authorization: Prometheus, loading the shipped rules unchanged, raises `PayflowOrdersStuck` for the order's state; the alert's runbook link and listing lead to exactly that order; a resolve through the operator API, retried past `409 order_leased`, compensates it to `FAILED` with the stock back and nothing charged, and the alert clears. The order's one trace holds the merchant's request, the refused authorizations, the operator's action (whose span is the audit row's), the compensation, every outbox event including `ops.action_taken`, and the consumer's line for each event. |
| Observability | One correlation id followed from the request through the saga worker to the Kafka consumer in the JSON logs; no API key, provider key or `Bearer` token appears in any log line. |
| Dashboards and alerts | Every metric, label and label value an alert rule reads is on the scrape of an instance that has completed one order, and every dashboard panel reads a meter the application registers. The stuck-order gauges count, state by state, exactly what the operator API lists, and keep their last count while the database can't be read; the open-finding gauges do the same per provider and follow each resolve and reopen at once. promtool tests fire every alert after its `for` and not before, and keep each quiet on a near miss (CI job `monitoring`, with the pinned Prometheus image the compose profile runs). Every alert links to its runbook entry and every entry to an alert; the runbook's PromQL reads real metrics and its SQL plans against the schema. |

All of it runs against real Postgres and Redpanda through Testcontainers.

```console
$ ./gradlew check          # format, Error Prone, 1238 tests, 90% line coverage floor (currently 95%), log scan, event contract
$ ./bench/run.sh           # end-to-end benchmark: 5 runs per rate, median and spread
$ ./bench/compare.py A B   # diff two benchmark results, flagging what is beyond the noise
$ ./bench/timers.sh        # 10,000 timers due in one second, three instances
$ k6 run bench/noisy.js    # one scenario per merchant, optionally with a slow provider
$ ./bench/noisy.sh         # quiet merchants alone, next to a noisy one, and with its provider slow
```

## Load results

`bench/run.sh` on an Apple M4 Max: payflow runs natively with the in-process providers (no added
latency), Postgres and Redpanda run in Docker Desktop, k6 creates orders at a fixed rate for 30 s
per step. Saga latency is measured in Postgres, from an order's creation to its completion. Each
order makes four provider calls and, on that build (before week 6), around a dozen commits,
counting the idempotency key, the saga transitions and the consumer's inbox writes.

| Offered load | Completed | API p50 / p99 | Saga p50 / p99 |
|---|---|---|---|
| 250 orders/s | 250/s | 19.0 / 100.5 ms | 59.8 / 288.8 ms |
| 500 orders/s | 500/s | 4.1 / 43.4 ms | 12.9 / 152.5 ms |
| 750 orders/s | 750/s | 16.0 / 239.6 ms | 65.4 / 788.0 ms |
| 1,000 orders/s | 959/s | 29.2 / 272.4 ms | 142.6 / 1,571 ms |

That is one run. The machine was shared with other work, which moves the numbers: another run
held only 668 orders/s at the same offered load, with saga latency turning into seconds of
queueing. Sampling `pg_stat_activity` at saturation shows the backends waiting on `WALWrite` and
`WalSync`, the Postgres write-ahead log on Docker Desktop's virtual disk, and the service's
connection pool full of requests waiting on those commits.

Since week 6 `bench/run.sh` warms up, plays five runs of every rate (interleaved, so drift on a
shared machine spreads over all of them), records the machine and versions it ran on, and counts
commits per completed order from `pg_stat_database`. It reports the median and the spread of each
metric; `bench/compare.py` diffs two such results and calls a change real only when the two
builds' ranges do not overlap. The baseline in
[bench/results/baseline.json](bench/results/baseline.json), on a 4-vCPU cloud VM with everything on
one host:

| Offered load | Completed | API p50 / p99 | Saga p50 / p99 | Commits per order |
|---|---|---|---|---|
| 50 orders/s | 50/s | 4.9 / 12.6 ms | 18.8 / 38.8 ms | 15.8 |
| 100 orders/s | 100/s | 6.6 / 26.9 ms | 27.0 / 77.1 ms | 14.7 |
| 200 orders/s | 197/s | 105 / 378 ms | 486 / 945 ms | 13.2 |
| 400 orders/s | 201/s | 253 / 1,247 ms | 20.9 / 29.5 s | 13.0 |

Medians of five runs; the spread at 200/s, right at the ceiling, is up to 132%, against 0-38%
below or well above it. The commit count is net of what the pollers commit with nothing to do
(53/s).

Week 6 cut that cost: the saga runs a claimed order's steps on one lease with one commit each, the
timeline consumer writes each polled batch in one statement, and the outbox is partitioned by
day. The full benchmark on that build, with the same settings, and the baseline's commit run
again straight after it on the same VM
([bench/results/week6-final.md](bench/results/week6-final.md)):

| Offered load | Commits per order, before | After | Change |
|---|---|---|---|
| 50 orders/s | 15.7 | 10.4 | -34% |
| 100 orders/s | 14.6 | 7.7 | -47% |
| 200 orders/s | 13.1 | 6.0 | -54% |
| 400 orders/s | 13.0 | 5.9 | -54% |

Throughput and latency did not change beyond the noise: on a 4-vCPU host running payflow,
Postgres, Redpanda and k6 together, the shared CPU sets the ceiling, not the database's commits.
That VM held about 175 orders/s with either build, below the baseline's 201/s on another VM of
the same type, which is why the comparison reruns the old build on the same machine.

`RELAY_MODE=wal ./bench/run.sh` runs the same benchmark with the outbox streamed from the WAL
instead of polled. Back to back on one 4-vCPU VM, both at `wal_level=logical`, medians of five
runs ([bench/results/week10-relay.md](bench/results/week10-relay.md)):

| Offered load | Outbox updates per order, polling / WAL | WAL per order | Saga p99 |
|---|---|---|---|
| 50 orders/s | 5 / 0 | 23.3 / 19.2 kB | 32.9 / 26.0 ms (noise) |
| 100 orders/s | 5 / 0 | 22.9 / 19.1 kB | 70.8 / 40.4 ms |
| 200 orders/s | 5 / 0 | 23.0 / 19.1 kB | 625 / 632 ms (noise) |

Commits per order stay within 4%: the polling relay marks a whole batch in one commit.

`bench/noisy.sh` measures fairness on the same kind of VM, with the shipped limits: globex and
initech send 20 orders/s each, alone, then next to acme offering 1,000/s, then with acme's
provider answering 2 s late. Five 30 s runs of each, medians, with the limits sized to the
instance (50/s, bursts of 50, 16 in flight per merchant;
[bench/results/week7-noisy-sized.md](bench/results/week7-noisy-sized.md)) and, for comparison,
with the earlier ones (200/s, bursts of 400, 192 in flight;
[bench/results/week7-noisy.md](bench/results/week7-noisy.md)):

| Variant | acme created / refused per run | Quiet merchants' saga p50 | Saga p99 | Before: saga p99 |
|---|---|---|---|---|
| Quiet merchants alone | - | 19 ms | 39 ms | 34-35 ms |
| Next to acme | 1,549 / 28,450 | 31 ms | 122-125 ms | 2.1-2.2 s |
| Next to acme, its provider slow | 1,549 / 28,450 | 25 ms | 57-63 ms | 0.87-0.89 s |

The written bound (a quiet merchant's median p99 within twice its solo p99 plus 100 ms, here
about 178 ms) holds, nothing fails and every order completes. Two of the five `noisy` runs were
over it taken alone (180-185 and 285 ms). acme pays for the cap when its own provider is slow:
16 in flight at about 4 s an order finish 4 a second, so its p99 grows to 34 s.

`bench/timers.sh` on a 4-vCPU cloud VM, everything on one host: 10,000 order payment-expiry
timers due within one second, fired by three payflow processes. Each run drained in 10.4-13.8 s
(725-962 timers/s), with every timer fired exactly once and none early. One instance drains as
fast as three, because each fire is a commit on the one Postgres. The runs and the analysis are in
[docs/DESIGN.md](docs/DESIGN.md#draining-a-burst).

## Code and design notes

The reasoning behind all of this is in [docs/DESIGN.md](docs/DESIGN.md): the state machine, how
the saga runs and recovers, unknown outcomes, the outbox and inbox, idempotency keys, failure
modes, limits, security, the dependencies and why each is there, and what would change at a
larger scale. [docs/threat-model.md](docs/threat-model.md) is the threat model, each threat with
its control and tests. The code is laid out like this:

```text
src/main/java/io/github/laiwf94/payflow/
  money       Money: minor units, ISO 4217, checked arithmetic
  order       Order, the state machine, the repository and the service the API calls
  payment     Payment, one row per tender of an order, and its repository
  saga        worker, leases, backoff, step contract; saga/steps holds each step
  gateway     payment, inventory and shipping interfaces, HTTP adapters for both payment
              providers, the providers by name, outcome rules
  routing     the router that picks each tender's payment provider
  outbox      outbox writer and Kafka relay
  timeline    idempotent consumer and the order timeline
  idempotency Idempotency-Key filter and store
  security    API keys, and the box that seals secrets at rest
  webhook     merchant webhook endpoints, event types, URL rules, the SSRF-safe sender, signing
              and the delivery dispatcher
  api         controllers, request ids, errors, body limit
  sim         the fake providers (two payment providers with different APIs) and their control
              API
src/main/resources/db/migration   Flyway migrations
deploy/kind/rolling-upgrade.sh    a rolling upgrade in kind under k6 load, with every order checked
examples/demo.sh                  failure and split-tender scenarios against docker compose
examples/rolling-restart.py       10,000 orders paged across two instances while both restart
examples/key-rotation.py          a customer redacted and both key sets rotated under load, books unchanged
examples/key-rotation.compose.yml the settings key-rotation.py runs with
examples/holds.sh                 hold expiry across a kill, and re-authorization, against docker compose
examples/holds.compose.yml        the short hold windows holds.sh runs with
bench/                            k6 scripts (steady load, and per-merchant noisy load),
                                  benchmark runners (steady and fairness), summary and compare tools, the committed
                                  baseline and the timer drain benchmark
```

## License

MIT
