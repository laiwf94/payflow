# payflow design

payflow exists to charge a customer exactly what they owe, once, or not at all. That has to hold
when the payment provider, the inventory system or the carrier fails, answers slowly, or does the
work and then loses the answer, and when the payflow process itself is killed at any instruction.
Three further requirements follow. Every order reaches a final state without a human, unless a
compensation keeps failing, in which case it keeps retrying and says so loudly. A merchant can
retry any request safely: the same request with the same key gives the same answer, and never
creates a second order or a second refund. Other systems learn about every state change, in order
per order, even if Kafka is down when the change happens.

This version leaves out partial captures, multiple payments per order (split
tender), and running the saga across regions. Some of these come up
under [Growing past one database](#growing-past-one-database).

## The order row

An order row is both the business record and the saga's durable state:

| Columns | Meaning |
|---|---|
| `id`, `merchant_id`, `items`, `shipping_address`, `payment_method` | What was ordered. Items and address are `jsonb`; nothing queries inside them. |
| `merchant_reference` | The merchant's own id for the order (a cart or order number), optional and unique per merchant. |
| `amount_minor`, `currency` | Total in minor units and an ISO 4217 code, computed by the server from the lines. |
| `state`, `previous_state` | Position in the state machine; the previous state exists for the CHECK constraint below. |
| `reservation_id`, `payment_id`, `shipment_id`, `tracking_number` | What the dependencies returned. |
| `captured_minor`, `refunded_minor` | What the payment provider reports, after each money step. |
| `attempt`, `step_started_at`, `next_attempt_at` | Retry bookkeeping for the current step; `next_attempt_at` is null exactly when the order is terminal. |
| `lease_token`, `lease_until` | Which worker holds the order, and until when. |
| `step_version` | The version of the saga's steps that last drove the order; a worker claims only orders at or below its own (see [Mixed versions](#mixed-versions)). |
| `capture_mode`, `capture_requested`, `authorization_expires_at` | Who captures (`automatic`, or `manual` on the merchant's request), whether a manual order's capture was asked for, and when the authorization's hold on the card lapses (see [Capturing later](#capturing-later)). |
| `cancel_requested`, `cancel_reason` | A cancel was asked for, and why: `requested` by the merchant, `reservation_expired` or `payment_expired` by a hold running out (see [Holds that run out](#holds-that-run-out)). |
| `failure_code`, `failure_message`, `correlation_id`, `traceparent`, `version` | Outcomes, tracing (see [Following an order's trace](#following-an-orders-trace)) and an update counter. |

Money is a `long` count of minor units plus a `java.util.Currency`, never `double` or
`BigDecimal`: 1999 EUR is 19.99 euro, 500 JPY is 500 yen. Amounts are between 1 and 99,999,999,
the eight-digit ceiling card processors commonly accept for one charge, and every sum and product
uses `Math.addExact` / `multiplyExact`, so an overflow is a 400 and not a negative total. Codes
with no minor unit (XAU, XTS, XXX) are refused.

The other tables are `payments` (one row per tender, below), `refunds` (one row per refund,
below), `outbox` (events waiting for Kafka),
`inbox` and `order_timeline` (the consumer's deduplication and its projection), and
`idempotency_keys`. Finished orders move in time to `orders_archive` and its three twins (see
[Archiving finished orders](#archiving-finished-orders)).

### Merchant references

A merchant can tag an order with `merchant_reference`, 1-128 printable ASCII characters without
spaces, enforced by Bean Validation and again by the `orders_merchant_reference_format` CHECK. A
unique index on `(merchant_id, merchant_reference)` makes it a lookup key and a second guard
against duplicate orders, one that works across idempotency keys and outlives their 24 hours. NULLs
are distinct, so orders without a reference never collide.

A second order with a taken reference is `409 order_reference_in_use`, and the message names the
order that holds it. The insert is `INSERT ... ON CONFLICT (merchant_id, merchant_reference) DO
NOTHING` rather than a caught unique violation: a violation would abort the transaction the
idempotency filter shares with the request, and the filter has to commit the 409 in it so that a
retry with the same key replays the 409 instead of running again. Two concurrent creates with one
reference serialize on the index: the second waits for the first to commit and then conflicts, or
inserts if the first rolled back. The `order.created` event carries the reference when there is
one.

Orders also have an index on `(merchant_id, created_at, id)`, the order a merchant's listing walks
with a keyset cursor; `id` breaks ties between orders created in the same microsecond. It
replaces V1's `(merchant_id, created_at DESC)`, since a B-tree scans either way.

### Listing orders

`GET /v1/orders` returns the merchant's orders newest first, ordered by `(created_at, id)`.
Pages are keyset, not OFFSET: the next page is `WHERE (created_at, id) < (:last_created,
:last_id) ORDER BY created_at DESC, id DESC LIMIT n+1`, and Postgres turns the row comparison into
an index condition on `(merchant_id, created_at, id)` scanned backwards, so page 500 costs the
same as page 1 and no sort runs (`OrderRepositoryTest` checks the plan). The extra row says
whether `has_more`. Because a position is a key and not a count, an order created while a client
pages can't shift the ones after it: every order that matched when paging began, and still
matches, comes back exactly once. Orders created later appear if they sort after the cursor and
not otherwise. `id` breaks ties, so a page that ends inside a run of orders created in the same
microsecond resumes after its last order, not after the whole run.

Filters are `state` (repeatable or comma-separated), `created_gte`, `created_lt`, `currency` and
`merchant_reference`, which names at most one order and is how a merchant finds an order by its
own id. The query string is read as strictly as a body: an unknown or repeated parameter is a 400
rather than ignored, because `status=FAILED` would otherwise list every order. Bounds are rounded
up to the microsecond the database stores, which keeps both of them exact.

The cursor is opaque: a version byte, the last order's `created_at` in microseconds and its id,
then the first 128 bits of an HMAC-SHA256 over the merchant, the canonical form of the filters and
those bytes, 55 base64url characters in all. Signing it means a client can't fabricate a position,
reuse another merchant's cursor or change the filters halfway and quietly get pages of a
different listing; each is `400 invalid_cursor`. So is any other spelling of a cursor: the last of
the 55 characters has two bits the 41 bytes don't use, and a cursor is accepted only with them
zero, as the server wrote it (#100). Merchant scoping doesn't depend on the
signature, since the query always includes the merchant, but the signature keeps the format ours
to change. `limit` (1-100, default 20) isn't signed and may change between pages.
`PAYFLOW_CURSOR_SECRETS` holds the secrets, comma-separated: the first signs and all verify, so a
secret rotates by deploying `new,old` and later `new` without breaking listings in progress. Every
instance needs the same list; unset, each process signs with a random secret and logs a warning,
which is fine for one instance and breaks cursors across a restart.

`OrderListingProperties` checks this with jqwik against Postgres: two merchants, timestamps drawn
from a dozen seconds so ties are common, random filters and page sizes, and new orders inserted
after every page, some before the cursor and some after. Across the pages no order repeats, none
that existed at the start is missing, every order matches, and the sequence is strictly newest
first comparing ids as unsigned bytes, as Postgres does.

### Migrations on a live table

The migrations that added these are written to run while orders are being taken. The column is
added with its CHECK marked `NOT VALID`, so `ADD COLUMN` holds its exclusive lock only for a
catalog change, and the next migration validates it under `SHARE UPDATE EXCLUSIVE`, which
doesn't block reads or writes. Both indexes are built `CONCURRENTLY`, each in a migration of its
own that Flyway runs outside a transaction. That needs `spring.flyway.postgresql.transactional-lock:
false`: Flyway's default lock is an advisory lock held in an open transaction, and a concurrent
index build waits for every open transaction, Flyway's included, so it would wait forever. The
session-level lock still keeps two starting instances from migrating at once. A concurrent build
that fails leaves an `INVALID` index; drop it with `DROP INDEX CONCURRENTLY` and start the service
again, and Flyway retries the migration. Changing a CHECK follows the same two steps: V10 drops
each old state constraint and adds its replacement `NOT VALID` in one short exclusive lock, and
V11 validates them all. The replacements only widen the old rules for existing states, so
validation can't fail on a row the old ones accepted.

Removing something takes the other half, a contract migration, and only once no code writes it.
V14 drops `REFUNDING` from the state constraints. An order still in `REFUNDING` was being refunded
by a 0.1.x instance's step, which this release no longer has, and moving it in SQL could refund it
twice. So V14 replaces the constraints first, under the exclusive lock that the `ALTER` takes, then
refuses to commit if any order is still `REFUNDING`. Flyway rolls the migration back and the new
instance doesn't start. The old instances finish those refunds in seconds, and the next start
goes through. `RefundingMigrationTest` runs exactly that on a database of its own. Orders the old
step finished keep `previous_state = REFUNDING`, so the pair `(REFUNDING, REFUNDED)` stays legal
for them, and V15 validates.

Two CI checks hold later migrations to this. `scripts/migration_lint.py` reads every migration
and fails on a statement that takes away something the previous release may still use: dropping a
table, view, sequence, type or schema, dropping or renaming a column or table, changing a column's
type, `SET NOT NULL`, adding a `NOT NULL` column with no default, `TRUNCATE` and `DELETE FROM`.
Statements in a `DO` block run at migration time and count; the body of `CREATE FUNCTION` and SQL
built at run time with `EXECUTE` don't. It splits statements itself, minding comments, quoted
strings and identifiers and dollar quotes, because a regular expression over the file would trip
on a `DROP` inside a comment or a function. Dropping a constraint, index, trigger or function is
allowed: it only relaxes a rule or rebuilds one. Tightening a CHECK, as V14 does, is beyond a
lint; that one is the next check's job. A contract migration passes with a comment right above the
statement, `-- contract: <why no running release needs it>`; a marker above a statement that
removes nothing fails too. The shipped migrations can't take a marker, because a comment changes
Flyway's checksum and every existing database would refuse to start, so the one that trips the
lint, V39 (it renames the outbox and creates the partitioned one under the same name), is listed
with its SHA-256 and the reason, and the list takes no version past V58.

The lint can't know what the previous release's queries need, so CI's `previous-release` job runs
it: `deploy/upgrade/previous-release.sh` applies every migration with this commit's
`payflow migrate`, starts the previous release on that schema with
`PAYFLOW_MIGRATE_ON_START=false`, requires that it applied nothing, and runs
`deploy/kind/checks.sh` against it: an order through the saga and a refund, against the fake
providers' ledger and the timeline from Kafka. The previous release is the newest `vX.Y.Z` tag
before the commit, as the image release.yml published. There is no tag yet (0.1.0 was never
tagged), so until there is it is the parent commit built from source, which is what main ran
before; either way it is what instances are still running while a deploy migrates. A release
from before `PAYFLOW_MIGRATE_ON_START` migrates on start instead and finds only migrations it
doesn't know, which Flyway ignores. Run on a schema from a migration renaming
`orders.merchant_reference`, the previous release still answers `/readyz` and fails the first
order.

### Mixed versions

During a rolling deploy the previous release and the new one run side by side on one schema, both
claiming orders, and an order can take one step on each. That is safe as long as every state
means the same thing to both. A change that breaks this, such as a state that now means
something else, a field a step now depends on that the older release would not keep, or a step
that resumes differently, raises `SagaStep.VERSION`. Each order carries the version that last
drove it in `orders.step_version` (V59): the claim takes only orders at or below the worker's own
version, and every fenced write stamps the worker's version, never lowering it. Once a newer
release has touched an order, an older one still running beside it leaves that order alone, and
the newer release's workers finish it. Additive changes that an older release can live with keep
the version. The cost is on rollback: rolling back past a raise leaves the orders the newer
release stamped unclaimed, and the operator API shows them as stuck, until the newer release
runs again. Version 1 is the steps as they were when the column arrived. Every existing order is
version 1, and so is every order that a release from before the column inserts, through the
column default. Releases from before the column don't filter on it, which is safe because
version 1 is all they know.

`MixedVersionUpgradeTest` runs a rolling upgrade on a database of its own, with the previous
release's jar and this build's as child processes and orders arriving at about 40 a second the
whole time. The Gradle task `previousBootJar` builds the previous release from source in a git
worktree, once per commit. Like the `previous-release` job, it uses the newest `vX.Y.Z` tag, or
the parent commit while there is none. The steps are a deploy's:

1. The previous release migrates the empty database and serves alone.
2. This build's `payflow migrate` applies the new migrations under it.
3. This build starts beside it with `PAYFLOW_MIGRATE_ON_START=false`, and the test waits until
   both have taken orders and run steps.
4. The previous release gets SIGTERM while requests and steps are in flight. A request that fails
   on it is retried on the other instance with the same idempotency key.

At the end every order must be `COMPLETED` and unleased, at this build's step version, and
authorized and captured exactly once for its amount on the fake provider's ledger. Each must also
have shipped once and have its five events once each in the timeline, and no retry may have made
a second order. `OrderRepositoryTest` holds the claim to the fence: an order stamped with a newer
version is never offered, even with every lease expired.

### Payments, one row per tender

An order is paid by one or more tenders: a gift card and a card, say. Each has a row in
`payments`, numbered from 1 by `position` in the order they are authorized:

| Columns | Meaning |
|---|---|
| `order_id`, `position` | The order and the tender's place in it; unique together. |
| `method`, `provider`, `routing_rule` | What pays, which provider processes it, and the routing rule that chose that provider (`default` when none matched; see [Routing between providers](#routing-between-providers)). |
| `amount_minor`, `currency` | The tender's share of the order total. |
| `state` | `pending`, `authorized`, `captured`, `partially_refunded`, `refunded`, `voided`, `expired`, `declined` or `canceled`. |
| `provider_payment_id` | The provider's id for the authorization, once known. |
| `authorize_key`, `capture_key`, `reauthorize_key` | The idempotency keys every attempt of that step sends for this tender, stored so a step resumed after an upgrade sends the key its earlier attempt sent. |
| `captured_minor`, `refunded_minor`, `authorization_expires_at`, `reauthorized_at` | The tender's money and hold, as the order row has them for the whole order. |

The database checks each tender's money as it checks the order's: nothing captured beyond the
tender's amount, nothing refunded beyond its capture, and a state that agrees with both (a
`captured` tender holds money and has none refunded, a `voided` one holds none).

`payment/Payment` is how the API reads a tender: an order's `payment_method` and `payment` block
come from its row. The JSON is the same as before the table existed.

#### How the payment steps use the tenders

The payment steps own the rows. Each works through the tenders one at a time, under the keys
stored on the row and the tender's own provider reference: the order id for position 1, as before
split tender, and `<order id>-<position>` for the others, so a lookup by reference finds only that
tender's payments.

| Step | Order | What one tender's turn does |
|---|---|---|
| Authorize (`INVENTORY_RESERVED`) | position 1 first | Authorizes the first `pending` tender, after a lookup if the step is resumed, and records it `authorized` with its provider id and expiry. A decline or a lapsed hold fails the order: to `REVERSING_PAYMENT` if earlier tenders hold money, or else straight to releasing the stock. |
| Capture (`PAYMENT_AUTHORIZED`) | position 1 first | Captures the first `authorized` tender for its amount. A refusal or a lapsed hold fails the order into the reversal. |
| Re-authorize (manual capture, before the hold lapses) | position 1 first | Extends the first tender not yet extended. Once all are, the order waits until the earliest new expiry. |
| Reverse (`REVERSING_PAYMENT`) | last position first | Looks up the last tender that may still hold money, voids or refunds everything the provider has under its reference, and records how it ended. |

Every tender but the last is recorded with a `Progress` outcome: one fenced write of the tender
and the order's summary, keeping the lease. The worker then runs the same step again at once. A
crash or retry therefore resumes at the next tender, and only that tender is looked up. Progress
is not an attempt and doesn't restart the step's clock, so `max-attempts` and `step-timeout`
cover the whole step. The last tender's write is the step's ordinary `Advance` or `Fail`. A
single-tender order makes exactly the calls and commits it made before.

The order row keeps a summary of its tenders, written in the same statement:

- `payment_id`: the first tender's provider id. Refunds are made against it until refund
  allocation spreads them over tenders.
- `captured_minor` and `refunded_minor`: the sums.
- `authorization_expires_at`: the earliest hold to lapse, which is when a manual order must be
  captured by.

`OrderTransitions.apply` writes the order first, then the tenders. If the order's write is
fenced, nothing is written. A move to `FAILED` or `CANCELLED` also settles any tender still
`pending` as `canceled`: the saga never reached it.

A new order gets one `pending` tender for its whole amount from the insert trigger.
`OrderTransitions.create(order, tenders)` splits that row into several in the same transaction,
up to 16 tenders, which must add up to the order in its currency.

`POST /v1/orders` takes either `payment_method`, one tender for the whole total, or `tenders`, an
array of `payment_method` and `amount` (and an optional `currency`, which must be the order's).
Exactly one of the two is given. Bean Validation checks each tender's shape; `OrderService`
checks the currency and the sum, because only it computes the total from the items, and refuses
with `400 invalid_argument` before anything is written. The order's own `payment_method` column
holds the first tender's method. The response lists `tenders` by position with each one's
provider and routing rule, state, provider payment id, money and hold. Its `payment` block stays
the summary it always was, so an order paid one way reads exactly as before: the first tender's
provider id, captured and refunded summed across tenders, and the earliest hold.

#### Routing between providers

payflow can call two payment providers. `primary` is `payflow.dependencies.payment`, as before.
`secondary` is `payflow.dependencies.secondary`, and it exists only when it has a base URL or the
in-process simulator runs. `gateway/PaymentProviders` holds them by the name a tender records.
Every payment and refund step calls the provider its tender names, so one order can hold money at
both: a gift card at the first and a card at the second, say.

`routing/Router` picks each tender's provider once, in the order's insert transaction
(`OrderTransitions.create`), from `payflow.routing`:

```yaml
payflow:
  routing:
    default-provider: primary
    rules:
      - id: eur-cards          # recorded on each tender it routes
        provider: secondary
        currencies: [EUR]
        methods: [pm_card_*]   # exact, or a prefix ending in *
      - id: globex-all
        provider: secondary
        merchants: [globex]
```

The first rule whose conditions all hold decides. An empty list sets no condition, but a rule must
set at least one; to send everything elsewhere, change `default-provider`. A tender no rule matches
goes to the default with `routing_rule = 'default'`. The configuration is checked at startup and
the process refuses to start on any of these: a provider that isn't configured, a duplicate or
malformed id, the id `default`, a rule with no condition, a malformed currency, method or
merchant, or more than 100 rules. Each decision counts on
`payflow.routing.decisions{provider, rule}`.

The decision is stored and never made again. The saga, the refund worker, a resumed step on
another instance, and a step after a restart with different rules all call the provider the row
names. Changing the rules changes where new tenders go and nothing else. Removing a provider that
tenders still use doesn't misroute them: their steps fail with "payment provider ... is not
configured" and retry until it is put back.

Cost: a single tender on the default route to `primary` is the row the insert trigger already
wrote, so it costs no extra statement. Any other single tender costs one `UPDATE` of that row in
the same transaction, as split tender already does.

Rolling upgrade: V35 adds `routing_rule` with a constant default, which is a catalog change with
no table rewrite. Rows from before it, and rows an older binary's insert trigger writes, read
`default`, which is what happened to them. An older binary knows only `primary`. It would send a
tender routed to `secondary` to the wrong provider if it resumed that tender's step. So rules that
name `secondary` should be turned on only once every instance runs this release. With no rules,
which is the default, routing changes nothing.

The second simulator (`/sim/secondary/payments`) has the same state machine as the first, its own
payments, keys, refunds and ledger, and `secondary.*` fault plans, so faults can hit one provider
without the other. It speaks a different dialect, and the adapter (`HttpSecondaryPaymentGateway`)
translates it so the steps can't tell the two apart:

| | First provider | Second provider |
|---|---|---|
| Bodies | snake_case, amounts in minor units | camelCase, amounts as `{"value", "currency"}` |
| Payment id | `pay_...` | `pspReference`, `psp_...` |
| Declined authorization | `402` with `error.decline_code` | `200` with `resultCode: Refused` and a numeric `refusalReasonCode` (`2`, `12`, `6`) |
| Errors | `{"error": {"code", "message"}}`, 400/404/409 | `{"status", "errorCode", "errorType", "message"}`, 422 or 404, numeric codes (`169` is an expired authorization, `168` already captured, `167` the wrong state) |
| Capture, extend, void | `POST /{id}/capture`, `/reauthorize`, `/void` | `POST /{psp}/captures`, `/extensions`, `/cancels` |
| Statuses | `AUTHORIZED`, `DECLINED`, `CAPTURED`, `VOIDED`, `EXPIRED` | `authorised`, `refused`, `captured`, `cancelled`, `expired` |

An error code the adapter doesn't know comes through as `secondary_<code>`, so it still says where
it came from. A status or body it doesn't recognize is an error, and the step retries rather than
guess. Timeouts, 5xx, 503 and 429 go through the same `HttpDependency` rules as the first
provider's, so unknown outcomes work the same at both. `SecondaryGatewayHttpTest` covers the
adapter over real sockets. `RoutingSagaTest` runs routed orders end to end on both simulators:

- a euro card order completes at the second provider alone
- a split order pays each tender at its own provider
- a decline at the second provider voids the tender held at the first
- lost answers at the second provider are found there and not repeated
- a split refund returns each share through its tender's provider

The control API's ledger shows both providers (`secondary_payments`,
`secondary_payment_operations`, `secondary_refunds`). `reset` clears both.

The compose stack routes by one rule, set through environment variables
(`PAYFLOW_ROUTING_RULES_0_ID=gbp-cards`, `..._PROVIDER=secondary`, `..._CURRENCIES=GBP`,
`..._METHODS=pm_card_*`). Only card tenders in pounds go to the second provider. Every other example
pays in euros and still runs wholly at the first provider, so its ledger checks are unchanged.
`ComposeRoutingTest` binds the compose file's variables the way Spring binds the environment and
checks those routes. `examples/demo.sh` runs split tender end to end against the stack:

| Scenario | Tenders | What both ledgers show |
|---|---|---|
| 8 | gift card 2000 (first provider, `default`) and card 1300 (second, `gbp-cards`) | `authorize 2000, capture 2000` at the first; `authorize 1300, capture 1300` at the second; nothing of either tender at the other provider |
| 9 | the same, with `pm_card_declined` | `authorize 2000, void 2000` at the first; `decline 1300` at the second; the order `FAILED payment_declined`, tenders `voided` and `declined`, no shipment |
| 10 | a refund of 1650 of scenario 8's order, `reverse_order` | shares `tender 2: 1300`, then `tender 1: 350`, both `SUCCEEDED`; one refund of 1300 at the second provider and one of 350 at the first; tenders `refunded` and `partially_refunded` |

The script asserts every row and exits non-zero on any difference.

#### The mirror for older binaries

The table arrived expand before contract. Before the steps owned the rows, an `AFTER INSERT OR
UPDATE` trigger on `orders` wrote position 1 from the order row. It ran in the same statement as
every write of the copy (`payment_id`, `captured_minor`, `refunded_minor`, the hold times, the
state and the failure code). The tender's state came from the money moved first (`refunded`,
`partially_refunded`, `captured`). With no money captured, it came from the failure code
(`declined`, `expired`), or else from whether an authorization was recorded (`voided`, or
`canceled` when none was).

During a rolling upgrade, a binary from before V32 still writes only the order row. So the update
trigger stays, but this binary turns it off for its own writes (V32):

- Every `OrderRepository` statement that changes those columns also evaluates
  `set_config('payflow.payment_writer', 'tenders', true)`, as an always-true condition.
- The trigger's `WHEN` skips any transaction where that setting is on.
- The setting lasts only until the transaction ends, so it costs no round trip and never carries
  over to the next borrower of a pooled connection.
- The trigger also leaves alone any order with more than one tender.

`SplitTenderSagaTest` checks both sides: a write that sets the flag leaves the tender as the steps
wrote it, and a write from an older binary is still mirrored.

While the mirror can still write the rows, a write the orders table accepts must not fail on
`payments`. If it did, a legal step from an older binary would be refused and its order would be
stuck. Two rules therefore wait for the contract migration that drops the mirror:

- A tender that holds money has a provider id. An older binary's reversal can refund a capture
  whose answer was lost and record no id.
- A provider id belongs to one tender. The in-memory simulator restarts its ids.

V31 gives each order that existed before V30 its tender. It walks orders by id in batches of
2,000 and commits each batch, so it never holds a lock over the whole table. It runs outside a
transaction (`V31__backfill_payments.sql.conf`), because a `DO` block may only `COMMIT` there.
Orders the saga writes during the backfill are safe either way. The trigger upserts the order's
current values, and the backfill inserts only where no row exists, so whichever comes second finds
the other's row. A backfill cut short carries on at the next start. `PaymentsBackfillMigrationTest`
runs V30 and V31 over 4,513 orders in every state, with one order moved on between the two, and
runs the backfill a second time to show it adds nothing. After every try, `SagaChaosProperties` checks each
of an order's tenders against what the order was created with (method, amount, position, route,
keys) and against its provider (see [Split tender under chaos](#split-tender-under-chaos)). The tender's provider id is a payment the provider holds under its reference. Its state
matches the money, or, with nothing captured, the provider's status for that payment. A tender
with no provider id must have nothing held at the provider.

#### Split tender under chaos

`SagaChaosProperties` runs orders paid with one, two or three tenders. Each tender is a card that
may decline (`pm_card_ok`, `pm_card_declined`, `pm_card_expired`) or a gift card, for a random
share of the total. Orders belong to `acme` or `globex` and are in EUR or USD, and the real router
sends each tender by three rules: euro cards and everything of `globex` to the second provider,
US-dollar gift cards to the second provider as well, the rest to the first. Both providers have
fault plans of their own (errors, lost requests, lost answers, holds that lapse early), and each
scenario refunds by one of the three allocation policies.

Just before a refund burst, someone may refund everything left of one tender directly at its
provider, as an agent working in the provider's own dashboard would. payflow doesn't know, so its
next shares on that tender are refused and split refunds end `PARTIALLY_FAILED` or `FAILED`.

After every try it checks, on top of the single-tender invariants:

- each tender is the one the order was created with, routed where the rules say, with the keys the
  steps send, and the order's money is the sum of its tenders';
- each tender's payments, ledger entries and refunds are at its own provider and the other has
  none under its reference;
- no tender was authorized or captured twice, and a failed or cancelled order holds nothing on any
  tender, so a decline on a later tender voided the earlier ones;
- each refund's shares add up to it, go to different tenders of the order, are made in the order
  the scenario's policy gives, and never promise a tender more than it captured;
- a succeeded share is one refund at its tender's provider under the refund's id, a refused share
  is none, and a share is refused only on a tender that was refunded outside payflow;
- a refund is `SUCCEEDED`, `PARTIALLY_FAILED` or `FAILED` exactly as its shares are, it returned
  what its succeeded shares did, and a refund that partly failed restocked its lines;
- each provider's ledger balances on its own: every entry belongs to a tender routed there, and
  what it captured less what it refunded is what those tenders hold, less what was refunded there
  outside payflow.

The gate runs 200 tries. `.github/workflows/nightly.yml` runs 10,000 every night against main
(and any number on demand): `ChaosTries` sets the tries from the system property
`payflow.chaos.tries`, which Gradle passes on as `-PchaosTries=N`. The nightly job fails unless
jqwik's report shows exactly that many tries, and it keeps the reports and jqwik's database of
failing samples as an artifact. On a 4-core Linux machine the 200 tries take about 45 seconds and
10,000 take 26 minutes (33,107 orders, 5,606 refunds, 412 of them partly failed). The first
10,000-try run found #85, a line refund priced at units another refund held, at try 5,208.

## States, and the database that enforces them

```text
PENDING -> INVENTORY_RESERVED -> PAYMENT_AUTHORIZED -> PAYMENT_CAPTURED -> COMPLETED
   |              |    \                 |                     |
   |              |     +----> REVERSING_PAYMENT <---- CANCELLING_SHIPMENT
   v              v                 |
RELEASING_INVENTORY <---------------+
   |
   +--> FAILED | CANCELLED

COMPLETED -> PARTIALLY_REFUNDED -> REFUNDED, and COMPLETED -> REFUNDED
```

Forward states record what has been done; compensating states record what is being undone. The
table lives in `OrderState` and, independently, in a CHECK constraint. A CHECK constraint can't
see the old row, so a trigger copies the old state into `previous_state` on every update and the
constraint judges the pair. (The trigger also overwrites any `previous_state` a client tries to
set, so it can't be forged.) There is a trap here: `(NULL, 'COMPLETED') IN (...)` is NULL, and a
NULL CHECK passes, so the constraint is a `CASE` that requires `PENDING` when there is no
previous state.

More constraints tie states to money. A `COMPLETED` or `PARTIALLY_REFUNDED` order
has `captured_minor = amount_minor`; `PARTIALLY_REFUNDED` has refunded more than nothing and less
than everything; `REFUNDED` has refunded everything; `FAILED` and `CANCELLED` have
`refunded_minor = captured_minor`. If the code ever tries to fail an order that still holds the
customer's money, the database refuses the write; one of the mutants used to check the chaos
test was caught by exactly this constraint. `OrderSchemaTest` drives every one of the 144 state
pairs through raw SQL and checks the database accepts exactly the 16 legal ones.

`PARTIALLY_REFUNDED` and `REFUNDED` are the order's summary of its refunds, which are rows of
their own. The order changes only when a refund succeeds. A refund still in progress is a
`PENDING` row, not an order state, so refunds of one order run side by side and never hold up,
or wait for, anything else the order does.

### Refunds

Each refund is a row in `refunds`: the order, `amount_minor`, optionally the `lines` it returns
(`[{"sku": ..., "quantity": ...}]`, checked for shape by `refunds_lines_format`), a `state` of
`PENDING`, `SUCCEEDED` or `FAILED`, and the provider's refund id, which a `SUCCEEDED` refund must
have. A refund's order, amount and lines never change, and its state only leaves `PENDING`; a
trigger refuses anything else (`refunds_immutable`, `refunds_legal_transition`).

The rule that matters is that refunds never return more than was taken. A `PENDING` refund
already counts, since it is money promised back. A deferred constraint trigger checks, when the
transaction commits, that the order's refunds that haven't failed add up to at most
`captured_minor` (`refunds_within_captured`), return no more of any sku than the order bought
(`refunds_within_lines`), and belong to an order that is `COMPLETED`, `PARTIALLY_REFUNDED` or
`REFUNDED` (`refunds_order_completed`). The same check runs when the order side changes: a
capture that shrinks, or an order with refunds leaving those states. Deferring it lets one
transaction write the refund and the order in either order.

A sum checked in a trigger is only safe under concurrency if two transactions can't both sum
before either commits. The trigger therefore locks the order row first, `FOR NO KEY UPDATE`: two
refunds of one order queue there, and in `READ COMMITTED` each statement after the lock takes a
fresh snapshot, so the second sees the first's committed refund. (`FOR UPDATE` would deadlock:
each refund's foreign key already holds `FOR KEY SHARE` on the order, which `FOR UPDATE` waits
on.) `SERIALIZABLE` is safe by itself. `REPEATABLE READ` is refused (`refunds_isolation`), because
its snapshot is taken before the lock and would miss the other refund. `RefundSchemaTest` races
six refunds of 6.00 against a 25.00 capture, all inserted before any commits, and exactly four
commit, in every one of ten rounds.

Every write the saga makes is a compare-and-set on `(id, lease_token, state)`, so a worker that
lost its lease, or that is looking at an old copy of the row, changes nothing.

### Running refunds

A refund row carries its own schedule and lease (`next_attempt_at`, `attempt`, `lease_token`,
`lease_until`), and the database holds that bookkeeping to the state. A `PENDING` refund is
always scheduled, so none can be forgotten (`refunds_pending_scheduled`). A settled one is never
scheduled or leased (`refunds_settled_unleased`), and a `FAILED` one records why
(`refunds_failed_explained`). The money check above runs on inserts and state changes only, not
on every lease the worker takes.

`RefundService` creates refunds. It locks the order row with the same `FOR NO KEY UPDATE` the
trigger takes, sums the refunds that haven't failed, and refuses an amount larger than what is
left, so two requests can't both be given the last of the capture. The trigger checks the result
again at commit. A full refund (`POST /v1/orders/{id}/refund`) is one refund of whatever is left.
If pending refunds already cover all of it, nothing new is created and the order comes back as it
is.

`POST /v1/orders/{id}/refunds` takes exactly one of `amount` or `lines`. A line refund is priced
from the order itself, never by the client: each unit comes back at what the order paid for it.
When a sku is on more than one line, possibly at different prices, its units are numbered across
those lines in order, and a refund takes the lowest-numbered units that no refund that hasn't
failed holds. It records which ones in `refunds.line_units` (`{sku: [[first, count], ...]}`). So
however a merchant splits a sku's units across refunds, they add up to what those units cost
(`RefundShareTest`), and the units of a refund that failed are taken again first, at their own
price. Counting the units held and taking the ones after that count, as the service did before
#85, priced the next refund at units a later refund still held once an earlier one had failed. A
line refund an older binary made has no units recorded; it is given the lowest units still free,
in the order the refunds were made, which is what the count assumed. The service refuses, under the order's lock, a sku that isn't on the order
or is named twice (`400 invalid_argument`), more of a sku than is left of what was bought (`409
refund_exceeds_purchased`), and a share larger than what is left of the capture (`409
refund_exceeds_captured`, so a line refund can be refused once amount refunds have used the
money up). Each message says how much is left. The trigger's two rules are the same two checks,
so the database would refuse anything the service let through. `RefundApiTest` races ten
requests for 6.00 of a 25.00 order and six requests for one of two mugs over HTTP: exactly four
and exactly two are made, the rest are 409s, and the provider holds exactly those refunds.
`GET /v1/orders/{id}/refunds` lists an order's refunds, oldest first, in every state.

`RefundWorker` runs them. It works the way the saga worker does, with the same settings: a
dispatcher leases due refunds with `SKIP LOCKED` (a partial index on `next_attempt_at` keeps the
poll cheap when there are none), each runs on a virtual thread, and no transaction is open while
the provider is asked. A refund is a single step, so each claim ends in exactly one fenced write:

- **succeeded:** the refund row, its `refund.succeeded` event, the order's `refunded_minor`, its
  state and the order's event commit together, the order moving to `PARTIALLY_REFUNDED` or
  `REFUNDED`;
- **refused by the provider:** the row is `FAILED` with the provider's reason, with its
  `refund.failed` event, and its share of the capture is free again;
- **otherwise:** the row is scheduled for another try with the saga's backoff, at least 2 s after
  an unknown outcome.

Refunds are retried until the provider answers, as compensations are, with an error log from the
tenth attempt. The order's increment is atomic (`refunded_minor = refunded_minor + amount`), so
refunds of one order that settle at the same moment add up rather than overwrite each other.

`RefundStep` looks before it acts. The provider keeps each refund as an object with the caller's
reference, here the refund row's id, and lists a payment's refunds. Every attempt first asks for
that list. A refund whose answer was lost, or whose worker died mid-call, is found there and
recorded instead of being made again. This holds even at a provider that ignores idempotency
keys, which a payment's refunded total alone couldn't do once it has two partial refunds. The
idempotency key, one per refund row (`Keys.refund`), covers the gap between the lookup and the
call at a provider that does honour keys. `RefundWorkerTest` kills a worker after the provider
refunded with keys ignored, and the next claim records the refund without a second one.

A line refund also returns its units to stock. After the money is back, the step restocks the
refund's lines from the order's reservation through `InventoryService.restock`, under the refund
row's id, which the inventory system treats as idempotent: a retry after a lost answer is a
replay, not a second restock. It never returns more of a SKU than the reservation still holds
(`exceeds_reserved`), and releasing a reservation later releases only what is left of it. Money
goes first on purpose. A refund the provider refuses ends `FAILED` and frees its lines to be
refunded again, so stock returned before the money would come back twice. The refund only
succeeds once both are done. Until then it stays `PENDING`, and each attempt finds the provider's
refund by its reference instead of making another, then repeats the restock. An inventory system
that refuses the restock outright (it has lost the reservation) is retried with an error log, as
a refused release is: the money has gone back, and dropping the stock silently would leave the
shelf short. `UnknownOutcomeTest` loses the restock's answer, its request, and both the refund's
and the restock's answers, with the provider's key handling on and off: each time one refund is
made and one mug goes back to the shelf. Scenario 7 of `examples/demo.sh` does the same against
the compose stack, through the simulator's control API: it loses both answers with keys ignored
and prints the provider's refunds and ledger, the restock and the shelf.

`SagaChaosProperties` puts all of this under random faults. Orders have one to three lines, and a
sku can sit on two lines at two prices. Once the saga has settled them, up to twelve amount, line
and full refunds arrive in up to four bursts, one per worker round, so a burst lands while the
last one's refunds are still pending, retrying or recovering from a crash. Each burst's requests
start together on their own threads and race for the same orders. Every call to the payment
provider and the inventory system can fail, be lost before it arrives or lose its answer, the
provider may ignore idempotency keys, and the refund worker crashes before, after and once it
has committed an attempt. Which request wins a race differs from run to run, so the property
checks what must hold for every interleaving:

- the provider's refunds, and the refund entries in its ledger, are exactly the order's succeeded
  refund rows, by reference and amount;
- each succeeded line refund restocked once, under its own id, with exactly its lines;
- an order's line refunds add up to what the order paid for the first units of each sku, which is
  what pricing units "after the ones already given back" means whatever order the refunds won
  the lock in;
- stock held is exactly what completed orders bought less what their refunds returned;
- every refusal is justified by the final state. No refund fails here and none is removed, so what
  an order has refunded by the end is at least what was promised when a request was refused: an
  amount or line refund refused as `refund_exceeds_captured` must not fit even then (for lines,
  at the cheapest units it could have been given), and `refund_exceeds_purchased` must name more
  of a sku than was bought less what ended up returned.

Two deliberately broken versions fail it within a run: a refund step that skips the restock, and
a line price that ignores units earlier refunds took.

### Refunds across tenders

An order paid with a gift card and a card is refunded from both, so each refund is split between
the order's tenders when it is created, under the same order lock that sizes it. The split is a
row per tender in `refund_allocations` (V33): the tender, its share `amount_minor`, `seq` (the
order the shares are made in), and the share's own `state` (`PENDING`, `SUCCEEDED` or `FAILED`),
provider refund id and failure. `refund/AllocationPolicy` decides the split, and
`payflow.refunds.allocation-policy` (`PAYFLOW_REFUND_ALLOCATION_POLICY`) chooses the policy for new
refunds. Each refund records the policy it used, and the API returns it as `allocation_policy`:

| Policy | Split |
|---|---|
| `reverse_order` (default) | The last tender first, the way the saga undoes a payment: the card that topped up a gift card gives back first. |
| `proportional` | In proportion to what each tender can still return, rounded down, with the leftover units going one each to the largest remainders (ties to the later tender). Refunding everything left returns each tender's rest exactly. |
| `card_first` | Card tenders (`pm_card_...`) first, then the others, each group last first, so money reaches the customer's card before any stored value is restored. |

What a tender "can still return" is what it captured less the shares of refunds that haven't
failed. Every policy gives the whole amount out, never more than a tender can return, and leaves
out tenders that get nothing (`AllocationPolicyTest`, with a 2,000-try property over 1 to 16
tenders and every policy). The database holds the same rules at commit, under the order's lock,
in `refund_allocations_check`: a refund's shares add up to it (`refund_allocations_add_up`), sit
on its own order's tenders (`refund_allocations_own_tenders`), and never promise a tender more
than it captured (`refund_allocations_within_tender`). A share's tender and amount never change
and its state only leaves `PENDING` (`refund_allocations_immutable`,
`refund_allocations_legal_transition`).

The worker makes the shares in `seq` order, each at its own tender's provider payment. A share
is asked about first, by the refund's id as its reference. The id is unique at that payment,
since a refund has at most one share per tender, so a share whose answer was lost is found
rather than made twice. Its idempotency key is `refund-<refund>` on the first tender, as before,
and `refund-<refund>-<position>` on the others. Each settled share is one fenced write that keeps
the lease, and the attempt then runs again for the next share. So a crash between shares resumes
at the next one, and a refund of three tenders takes four writes: one per share and the
settlement. A share the provider refuses is recorded as refused, and the next share is still
made: money promised back goes back wherever it can.

When every share has settled, the refund settles once, with the tenders' and the order's money in
the same transaction:

| Shares | Refund | Counts against the capture | Lines |
|---|---|---|---|
| all succeeded | `SUCCEEDED` | its amount | restocked, stay refunded |
| none succeeded | `FAILED`, naming each tender that refused | nothing | not restocked, free again |
| some succeeded | `PARTIALLY_FAILED`, `returned_minor` (`refunded` in the API) what came back, the failure naming each tender that refused | only `returned_minor` | restocked, stay refunded: the goods came back |

A partial failure is a refusal, so its event is `refund.failed`, with the refund's `state` and a
`refunded` amount. The order then moves by what came back, in the same transaction, and the
unreturned rest can be refunded again. Each tender's `refunded_minor` grows by its own succeeded
share, so the order's refunded total stays the sum of its tenders'. The database checks a settled
refund against its shares: none pending, all succeeded for `SUCCEEDED`, none for `FAILED`, and
for `PARTIALLY_FAILED` a mix whose succeeded shares add up to `returned_minor`
(`refund_allocations_settled`, `refunds_returned`).

Expand before contract, as with the payment rows. V33 gives every existing refund one share, on
its order's first tender. During a rolling upgrade the previous release still creates refunds
without shares, and this binary's worker splits such a refund under the order's lock when it
first claims it. That release also settles refunds by their state alone, so a trigger
(`refund_allocations_mirror_settle`) settles the single pending share of a refund it settles. This
binary's settling write sets `payflow.refund_writer` for its transaction and is left alone, so the
commit-time check would catch it settling with a share still pending. The previous release only
ever sees single-tender orders, so its refunds have one share and its own bookkeeping (the
order's first tender) is right. `SplitTenderRefundTest` covers each policy on real orders, a
tender refusing, every tender refusing, a line refund partly failing, two crashes between and
inside shares with the provider's key handling off, the database's rules with raw SQL, and both
upgrade paths.

### Refund events and what an order shows

Each refund puts its own events into its order's stream: `refund.created` when it is started,
then exactly one of `refund.succeeded` and `refund.failed`. Each is written in the transaction
that makes the change, by `RefundTransitions`, so it exists exactly when the change committed. A
refund event carries the order's usual fields (its state at that moment, with no
`previous_state`, since the order didn't change state) and a `refund` object: `id`, `amount`,
`lines` for a refund of goods, its `state`, `failure_code` when the provider refused it, and
`refunded` when it partly failed. A success or partial failure is followed in the same
transaction by the order's `order.partially_refunded` or `order.refunded`, so a consumer always
sees the refund before the change it caused.

An event's sequence number is the order's `version`, and each version is written once, so
`(order, seq)` is unique, and a refund event needs a version of its own: `OrderRepository.touch` adds one (and moves
`updated_at`) without changing anything else. That costs nothing in locking. Starting a refund
already holds the order's row lock, and settling one takes it for the commit-time money check
anyway, and a version-only update doesn't fire `orders_within_refunds`, whose `WHEN` looks only at
the capture and the state.
Completed orders are never leased, so the saga's fenced writes are unaffected. The order of locks
doesn't change either: starting a refund locks the order and then writes a new refund row;
settling one locks its own refund row and then the order. No two transactions lock the same pair
in opposite orders, so no deadlock.

The timeline keeps each refund event's refund id, amount and failure code (V16 adds the columns,
`NOT VALID`; V17 validates them), and `GET /v1/orders/{id}/events` returns them as `refund`. A
consumer reading a refund event without its refund id or amount sends it to the dead-letter topic
as malformed.

Every order the API returns carries `refunds`: up to the ten newest refunds, newest first, in
every state, `has_more` when it has older ones, and `pending_amount`, what its `PENDING` refunds
are returning on top of `payment.refunded_amount`. `OrderViews` reads the orders and their
refunds in one `REPEATABLE READ` snapshot, so the refunds shown always agree with the order's
state and refunded amount, even when a refund settles between the two statements. (The refunds
trigger refuses `REPEATABLE READ` for writes only; these transactions are read-only.) A page of the
listing reads all its orders' refunds in two statements, not one per order: a `LATERAL` join on
the `refunds_order` index takes each order's eleven newest, the eleventh only telling whether more
exist, and an aggregate sums the pending ones. `POST /v1/orders/{id}/refund` reads them inside
its own transaction, under the order's lock, so its `202` shows the refund it just started. A
created or cancelled order can't have refunds yet, so neither is read for those answers.

`RefundWorkerTest` checks the sequence numbers and payloads, `RefundApiTest` checks what the order
shows while a refund is pending, after it succeeds and once there are twelve, the timeline of
three refunds and one refused one, and that the listing shows the same refunds, and
`SagaChaosProperties` checks that under every crash each refund has exactly one `refund.created`
and one `refund.succeeded`, with the order's change right after the success.

On `SIGTERM` the refund worker stops claiming and gives in-flight refunds the same grace as the
saga. It stops alongside the saga worker, not after it, so together they still fit inside
`docker stop`'s 10 s. A refund still waiting for the provider at the deadline is abandoned: fenced
and expired, so the next instance claims it at once as a recovery.

## Running the saga

The saga is orchestrated, as in Garcia-Molina and Salem's
[*Sagas*](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf): one component decides
the next step from the stored state, rather than services reacting to each other's events. With
three dependencies and a strict order between them, the whole flow is easier to read, test and
change in one place.

### Claiming orders

A dispatcher thread leases due orders in batches with one statement, which in outline is

```sql
WITH RECURSIVE merchants AS (     -- every merchant with live orders, one index probe each
  ...),
candidates AS (                    -- each merchant's oldest due, unleased orders
  SELECT c.id, running(m) + row_number() OVER (PARTITION BY m ORDER BY next_attempt_at) AS slot
  FROM merchants m CROSS JOIN LATERAL (
    SELECT id, next_attempt_at FROM orders
    WHERE merchant_id = m AND next_attempt_at <= :now
      AND (lease_until IS NULL OR lease_until < :now)
    ORDER BY next_attempt_at LIMIT least(:cap - running(m), 2 * :limit)) c),
picked AS (                        -- the first 2 * :limit in turn order
  SELECT ARRAY(SELECT id FROM candidates ORDER BY slot, next_attempt_at LIMIT 2 * :limit) AS ids),
due AS (
  SELECT id, lease_token AS expired_token FROM orders
  WHERE id = ANY (picked.ids) AND <still due and unleased>
  ORDER BY array_position(picked.ids, id) LIMIT :limit
  FOR UPDATE SKIP LOCKED)
UPDATE orders o SET lease_token = gen_random_uuid(), lease_until = :now + :lease
FROM due WHERE o.id = due.id
RETURNING o.*, due.expired_token IS NOT NULL AS recovered
```

where `running(m)` is how many of merchant `m`'s orders the polling worker already has in flight.
A slot is the place an order would take in that merchant's in-flight count, and the batch is
filled in slot order, so free capacity goes first to the merchants running the fewest orders and
a merchant with ten thousand orders waiting takes turns with one that has a single order. Within
a merchant the oldest due order goes first, so with one merchant this is the plain oldest-first
claim. No merchant is offered more than `payflow.saga.merchant-max-in-flight` (by default a sixteenth
of the 256, so 16) less what it is running: even when one merchant's orders are stuck on a slow
provider or arrive in a burst, they hold at most 16 slots and add at most 16 orders' work to the
instance at once. The default was three quarters until the noisy-neighbour benchmark showed that
slots were never the scarce thing; CPU was (see "A noisy neighbour" below). Setting the cap to `max-in-flight`
turns it off and keeps the fair order. Like the API rate limit, the counts and the cap are per
instance.

`MerchantFairnessTest` holds the claim to numbers. One merchant has 1,000 orders waiting, all
older than anything else, while three others send one order a poll, one every seventh poll and a
burst of 20. Each poll is one claim of 16 with a cap of 12, run to the end before a hand-moved
clock moves on 100 ms. In every poll the claim is as full as the cap allows, every merchant with
work gets at least `16 / merchants with work` of it, and each merchant's oldest waiting orders are
the ones that run. The bound that follows: an order sent on its own runs in the poll it arrives in,
however long the backlog, and the burst of 20 among four busy merchants runs within five polls.

The worker counts a merchant's orders in when it claims them and out when their thread finishes,
and shows them as the gauge `payflow.saga.in_flight` by merchant. Only the dispatcher claims, so
the counts it sends never undercount and a merchant can't pass its cap. A merchant at its cap
may have orders the claim passed over, so while the last claim left any merchant at its cap,
every order that finishes wakes the dispatcher instead of leaving it to the next poll. The
dispatcher raises that flag and then reads the counts again, so an order that finished just
before the flag went up is not missed either. `SagaWorkerTest` found that race with a minute-long
poll: without the second look, a merchant whose orders all finished between the claim's snapshot
and its count waited out the poll.

The cost of a poll follows the number of merchants with live orders, not the size of anyone's
backlog. `merchants` is a loose index scan: a recursive query that finds the next merchant id
after the last with one probe of `orders_merchant_due (merchant_id, next_attempt_at)`, and each
merchant's candidates are a range scan of the same index stopping after its share. The chosen
ids are then locked by primary key from an array rather than by joining the candidates back to
`orders`: the planner can't know how few rows the per-merchant limits let through, and with a
join it would hash every due order. `OrderRepositoryTest` checks the plan on 20,000 due orders:
the merchant walk and each merchant's slice are scans of `orders_merchant_due` bounded by the
merchant, the lock is a primary key lookup, and nothing scans the whole due range. Twice the
batch is offered, so two instances polling at once both fill their batches: `SKIP LOCKED` passes
over the rows the other is taking, and a row the other has just leased fails the recheck of
`lease_until` once it is locked.

`SKIP LOCKED` lets any number of workers poll the same table without waiting on each other's
rows. The row lock lasts only for this statement; what protects an order while its step runs is
the lease, because no transaction stays open across a call to another system. A transaction held
open across a two-second provider timeout would pin a pooled connection and row locks for that
long, under load, for every order in flight.

### Running steps

Each claimed order runs on its own virtual thread, up to 256 at a time. The thread
runs steps until the order is terminal, has to wait for a retry, or loses its lease. Each step
returns one of three outcomes: advance to a state (with what it learned, such as the payment id),
retry later, or fail into a compensation. The worker turns that into one fenced update plus its
outbox event, in one transaction. A new order wakes the dispatcher after commit instead of
waiting for the 100 ms poll.

Moving on costs nothing extra. The fenced update that records a step also extends the lease and
makes the order due now, and the worker runs the next step straight from the row it returned,
still inside the same claim, without another poll. The claim reads the claimed orders' tenders in
its own transaction (two statements, one commit for the whole batch), and the worker keeps them
current from its own writes, since a leased order's tenders change only through writes fenced by
that lease. A payment step therefore reads nothing before it calls the provider. A happy-path
order costs the claim and one commit per step: five for one tender, where it used to be seven,
because authorize and capture each read the tenders in a transaction of their own. A two-tender
order costs seven instead of eleven, and a decline that reverses an earlier tender six instead of
nine. `SagaCommitsTest` counts them on every build, the way `pg_stat_database` does.

### Retries

Delays use exponential backoff with full jitter: attempt *n* waits a uniform random
time in `[0, min(30 s, 200 ms * 2^n)]`, rather than the ceiling itself or the ceiling plus a
little noise. When a dependency recovers from an outage, every order that failed during it is
due again; with a fixed or lightly jittered delay they come back together and knock it over
again. Drawing from the whole window spreads them out evenly, at the cost of some retries coming
sooner than a plain exponential schedule would allow. A step can ask for a
minimum delay; after an unknown outcome it asks for two seconds, so the provider has time to
finish before we ask what happened.

### Bulkheads

A step calls its dependency on the worker's own thread, so a provider that answers slowly holds
each order that reaches it for up to the read timeout. Before bulkheads, one provider taking
two seconds to answer soon had all 256 of the worker's slots waiting on it, and orders that only
needed inventory or the other provider queued behind them.

Each dependency now has a semaphore of `max-concurrent-calls` permits per instance
(`payflow.dependencies.<name>.max-concurrent-calls`, default 128, half the worker). `HttpDependency`
takes one before sending and gives it back when the call ends, however it ends. A call that finds
none free is not sent and nothing waits for a permit: waiting would still hold the worker slot the
bulkhead exists to protect. The adapter answers `CallResult.Throttled` with a delay, and the step
turns that into `StepOutcome.Defer` (a refund attempt into `RefundOutcome.Defer`).

A deferral is not a retry. The order goes back unleased, due again after the delay, with its
attempt count unchanged, so a busy provider never spends an order's 8 attempts, the retry backoff
does not grow, and an order that had an attempt in doubt is still resumed as one and looks before
acting. The step timeout still applies: a forward step that stays blocked for its 2 minutes is
compensated with `step_timeout`, as one that kept failing would be. Compensations and refunds
defer for as long as it takes.

The delay is the recent average length of a call to that dependency (a running average, 1/8
weight on the newest call), but at least `busy-retry-delay` (50 ms), times a random factor from 1
to 2. A permit frees up when a call ends, so asking again sooner than a call takes is wasted work:
each deferral is a claim and a write. Against a provider answering in 2 s, an order waiting for a
permit comes back every 2-4 s instead of every 50-100 ms, and the jitter spreads out the orders
that were turned away together.

`payflow_dependency_in_flight` shows each dependency's calls in flight,
`payflow_dependency_bulkhead_rejected_total` the calls turned away, and
`payflow_saga_deferrals_total` and `payflow_refunds_deferrals_total` what the workers did about
them. The bulkhead, like the merchant cap and the rate limit, is per instance.

### When a provider asks us to slow down

A provider that is rate limiting us answers 429, or 503 when it is overloaded, and often says how
long to stay away in `Retry-After`. Before this, both were `Transient`: the step spent an attempt,
backed off for 200 ms or so, and tried again, as did every other order reaching that provider in
the meantime. Against a provider asking for 5 s that is hundreds of refused calls per instance,
each one spending an attempt, until orders time out for no fault of the provider's.

Now `HttpDependency` reads the header. `RetryAfter` accepts both forms RFC 9110 allows: a whole
number of seconds, and an HTTP date in IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`) or either of
the obsolete formats recipients must still read (RFC 850 with its two-digit year, which is put no
more than 50 years ahead, and asctime). The day name is ignored; a date in the past means now. A
date counts from our clock: a provider's clock that runs ahead makes the pause longer, which the
cap bounds.

A 429 or 503 with a readable `Retry-After` is `CallResult.Throttled`, the result a full bulkhead
gives, so the step defers instead of retrying: no attempt spent, no backoff grown, an attempt in
doubt still resumed. It also starts the dependency's `ProviderPause`. While that lasts, every call
to the dependency from this instance is answered `Throttled` at once without being sent or taking
a bulkhead permit. The pause is what was asked, kept between `busy-retry-delay` (50 ms, so
`Retry-After: 0` can't spin) and `max-retry-after` (60 s, 1 s to 1 h, so a provider can't park
orders for a day). A later answer can lengthen it but never shorten it. Orders turned away are told
to come back when it ends plus up to a quarter of it again, so they don't all return in the same
millisecond. Without the header, or with one that is neither form, a 429 or 503 is `Transient` as
before: we only wait when told how long.

The pause is per dependency, so a provider that is rate limiting us doesn't slow orders at the
others, and per instance, like the bulkhead: each instance learns of it from one refused call. A
forward step that stays paused for its 2-minute timeout is compensated as one blocked on a full
bulkhead would be. The simulators answer 429 with `Retry-After: 1` for a scripted `throttled`
fault, and 503 with `Retry-After` as an HTTP date for `unavailable_until`. That date is the start of
the second after next, so the wait it asks for is between one and two seconds. `payflow_dependency_retry_after_total` counts the answers that asked for a pause,
`payflow_dependency_pause_rejected_total` the calls not sent because of one, and
`payflow_dependency_pause_remaining_seconds` shows how long each dependency's pause still has to
run.

### Deadlines

A forward step that has not succeeded after 8 attempts or 2 minutes gives up and
the order goes to the step's compensation. Compensations have no deadline: giving up on a refund
would leave the customer charged. They retry with backoff capped at 30 s, count retries in a
metric, and log at error level after ten attempts, which is the signal for a human.

### Crashes

If the process dies mid-step, nothing is written; the lease simply runs out (30 s by
default). The next worker to claim the order sees that the previous lease expired instead of
being released and passes `resumed = true` to the step. A step that resumes, or retries, checks
what already happened before doing anything (see
[When nobody knows what happened](#when-nobody-knows-what-happened)). The lease must be longer
than the slowest single step, which is bounded by the dependency timeouts.

Merging commits (the claim reads the tenders, a step's write extends the lease, and the next step
runs inside the same claim with the tenders the worker kept) adds places to die that a
transaction-per-read design didn't have. Each has a named crash point, and `MergedPathCrashTest`
kills the worker at every one an order passes, one point and one occurrence at a time, for an
order with one tender, two tenders, and two where the second declines, with the provider honouring
idempotency keys and ignoring them (132 cases):

- `claiming`, inside the claim, between taking the leases and reading the tenders. The claim
  rolls back, so the order is unleased and the next worker takes it at once.
- `claimed`, after the claim committed and before the first step. The lease is held; the next
  worker waits for it to run out and resumes.
- `writing:<state>`, inside a step's transition, after the order's fenced update with its lease
  extension, its tenders, its event and its timers, before the commit. None of them is left: the
  order is still in the state it was leaving, its last event is that state's, and the lease it
  holds is the dead worker's old one.
- `committed:<state>`, after the transition committed, where the worker would have gone straight
  on to the next step with the tenders it kept. The next worker reads them back from the database.

The steps' own `before:` and `after:` points are crashed too. Every case must end exactly as the
uncrashed run did: the same final state and failure, the same events in the same order, the same
tenders, the same money at the provider, the same stock held and at most one shipment, with no
timer left. Telling the step it resumed is what keeps the second worker from charging twice when
the provider ignores keys: with that flag dropped, 14 of the cases authorize or capture a second
time.

### Stopping cleanly

A deploy shouldn't cost every in-flight order a lease's wait, so `SIGTERM` stops the worker
before anything else in the process (it is the last `SmartLifecycle` to start and the first to
stop, so the web server and the in-process simulators are still up while it drains). The
dispatcher stops claiming. Each in-flight order finishes the step it is in, commits it, and gives
its lease back at the next step boundary instead of starting another step. Its row is then
unleased and due now, so the next instance claims it on its first poll and carries on as if the
same worker had continued.

Some steps outlast `payflow.saga.shutdown-grace` (5 s by default, inside `docker stop`'s 10 s).
When it runs out, each order still mid-step is handed back as a crash would leave it, with one
difference: the lease is already expired. The worker replaces the lease token, so any late
write from the abandoned step is fenced out, and sets `lease_until` to `-infinity`, which every
instance's clock has passed. The next claim sees a lease that was not released, so the step runs
with `resumed = true` and looks before acting. The worker then interrupts the abandoned threads.
A recovered claim that is handed back before its resumed step ran is abandoned the same way
rather than released, so the next worker is still told it is resuming.

`ProcessCrashRecoveryTest` stops the packaged jar with `SIGTERM` twice, with a 90 s lease so
that any quick resume must be a lease handed back. The first time, an authorization is in
flight: it finishes and the order is released before capture. The second time, the provider has
applied a capture and holds the answer past a 1 s grace: the order is abandoned. The next
instance resumes it on its first poll, finds the capture and completes it, with one
authorization and one capture on the provider's ledger.

`examples/rolling-restart.py` does the same to a pair of instances under load, outside the gate
because it takes about three minutes. On the compose stack it creates 10,000 orders for two
merchants, then restarts each instance in turn with `docker compose stop` while about 80 orders
a second keep arriving, the fake provider adds 250 ms to every authorization and capture so
steps are always running, and both merchants' listings are paged 25 at a time with each cursor
redeemed on the other instance. A request that finds its instance stopping is retried on the
other with the same idempotency key. On the 0.2.0-rc.1 image (5 Nov 2026, a cloud Linux VM,
everything in Docker) each worker drained in about 240 ms and the process exited 2.3-2.5 s
after `SIGTERM`. All 11,572 orders completed with exactly one authorization, one capture, one
reservation and one shipment each, and both listings had every one of their orders once, newest
first. The same run with a different cursor secret on the second instance fails on page 2 with
`invalid_cursor`, which is the reason `PAYFLOW_CURSOR_SECRETS` must be shared.

### Cancel and refund

A cancel sets a flag, accepted only before capture, and pulls the order's
next attempt forward. The worker checks the flag before each forward step and diverts to that
step's compensation; the order ends `CANCELLED` unless something else had already failed. A
cancel that lands while a capture is in flight takes effect after it: the capture completes, the
next decision sees the flag, and the money is refunded. A refund of a completed order is a
refund row (see [Running refunds](#running-refunds)); the order stays `COMPLETED` until the
provider has returned the money.

### Compensations look before they act

`CANCELLING_SHIPMENT` asks the carrier for a shipment by
reference and cancels it if one exists. `REVERSING_PAYMENT` asks the provider for every payment
with the order's reference and voids each hold and refunds each capture. Neither trusts the order
row, because the forward step they undo may have happened without the row knowing. Running
either twice changes nothing the second time.

## Timers

Some things have to happen later, whatever restarts in between: stock an unpaid order holds goes
back after a while, an authorization about to lapse needs renewing. A thread that sleeps until
then dies with its process, so a timer is a row in Postgres, `timers`, and any instance fires it.

A timer is keyed by its `kind`, the name of the handler that fires it (`order.reservation_expiry`),
and its `subject_id`, usually an order, so a subject has at most one timer of each kind.
`TimerService` changes them, always in the caller's transaction and never outside one (it throws
`IllegalTransactionStateException` without one), so a timer exists exactly when the state that
needs it was committed:

- `schedule(kind, subject, at)` adds a timer unless the subject already has one of that kind, and
  says whether it did; scheduling twice is harmless.
- `reschedule(kind, subject, at)` moves the timer, or adds it if it is gone, and starts its
  attempts over.
- `cancel(kind, subject)` removes it and says whether there was one to remove.

Only kinds with a handler on this instance can be used, and the worker only claims those kinds.
During a rolling deploy a timer of a kind that only the new version knows waits for a new
instance instead of failing on an old one. Startup fails if two handlers claim one kind.

`TimerWorker` claims timers the way the webhook dispatcher claims deliveries: due ones, earliest
first, with `FOR UPDATE SKIP LOCKED`, leasing each with a fresh `lease_token` and pushing its
`next_attempt_at` out by the lease (30 s). A held timer therefore drops out of the due range of the
`timers_due` index instead of being skipped by every poll until it fires. A poll claims up to 256
timers; each waits on its own virtual thread for one of 8 fire permits, which keeps fires well
inside the connection pool.

Firing is one transaction: delete the timer where its token is still the claim's, then run the
handler. The handler's writes and the timer's removal commit together, so a timer fires once or
not at all:

- **Crash mid-fire.** The transaction rolls back with the connection and the timer is still there,
  leased to a dead worker. When the lease runs out, the next claim is told it is `recovered` and
  fires it. Nothing happened the first time, so nothing happens twice.
- **Rescheduled or cancelled under a claim.** Both clear or remove the token, so the delete
  matches nothing and the handler never runs. A fire that has already deleted the row holds its
  lock, so a cancel or reschedule waits for that fire to commit. A cancel then finds nothing and
  says so. A reschedule adds a new timer, because the old one did fire.
- **Several instances.** The claim and the fenced delete are both row-level, so any number of
  workers share one table. `TimerWorkerTest` runs four on the real clock against 3,000 timers due
  within one second. One crashes in the middle of fifteen of its fires, and another is stopped and
  replaced halfway. Every timer fires exactly once, and none before it was due.
- **The handler throws.** Everything it wrote rolls back. The timer gets the saga's full jitter
  `Backoff` (200 ms doubling to 30 s), and the error is recorded on the row. It is retried without
  end, and logged as an error from the tenth attempt. A handler must only write to the database
  (make an order due, release a hold), never call another system, and it must not throw for
  something that won't change. It may schedule another timer, including its own kind for the same
  subject: the old row is already deleted in its transaction.

A committed schedule due within one poll wakes the worker instead of waiting up to 100 ms. On
`SIGTERM` the worker stops claiming. Timers claimed but not started are given back at once, due
now, and fires in flight get `payflow.timers.shutdown-grace` (5 s). A timer still unfired after
that is handed back already expired (`next_attempt_at = '-infinity'`, new token), unless its fire
holds the row. In that case it is skipped rather than waited for: either the fire commits or its
lease runs out. Metrics: `payflow.timers.fire{kind,outcome}`, `payflow.timers.lateness{kind}`
(fired minus due), `payflow.timers.retries`, `payflow.timers.lost` and
`payflow.timers.handed_back{how}`.

#### Draining a burst

`bench/timers.sh` measures what happens when many timers come due together, as when a flash
sale's reservations all run out. It starts payflow as separate processes against one Postgres and
Redpanda in Docker, with the saga worker off. It then writes 10,000 `PENDING` orders, each with
its `order.payment_expiry` timer, due evenly over one second starting 5 s later. Each fire is the
real `ExpiryHandler` in one transaction: it deletes the timer, flags the order `payment_expired`,
writes `order.cancel_requested` to the outbox and commits. With the saga off, each order's
`updated_at` keeps the handler's clock at the fire, which gives the lateness of every timer. A
run fails unless:

- the table drains;
- every order was cancelled once with exactly one event;
- the instances' `fired` counters add up to 10,000, with nothing retried or lost;
- no order was flagged before its timer was due.

Default settings (batch 256, 8 fires at once per instance), three instances, on a 4-vCPU cloud VM
(Xeon at 2.1 GHz) that also runs Postgres 17 and Redpanda, three runs after a warm-up:

| Run | Drained after the first was due | Timers/s | Lateness p50 / p99 / max | Fired per instance |
|---|---|---|---|---|
| 1 | 13.8 s | 725 | 7.2 / 12.9 / 13.5 s | 3,315 / 3,312 / 3,373 |
| 2 | 10.9 s | 915 | 5.1 / 9.9 / 10.3 s | 3,380 / 3,342 / 3,278 |
| 3 | 10.4 s | 962 | 4.7 / 9.5 / 10.0 s | 3,323 / 3,321 / 3,356 |

Every timer fired exactly once and none early. The instances shared the work evenly. The limit
is the one database, not the workers:

- One instance alone drained 10,000 at 907/s, the same as three.
- 32 fires at once per instance instead of 8 made no difference.
- During the drain, Postgres backends wait on `WALWrite` and `WalSync`.
- `synchronous_commit=off` gained only about 10% (908 and 1,048/s), because the host's four cores
  are busy too.

Each timer costs one commit, so a burst of 10,000 is fully fired about 10 s after it falls due,
and the median timer about 5 s late. For hold windows of minutes to days that delay doesn't
matter. If it ever does, the lever is to fire several timers per transaction, which belongs with
the other commit reductions planned for week 6 of ROADMAP.md.

### Holds that run out

An unpaid order can't hold stock forever. Two timers end it, and both are kept in step with the
order in the transaction that changes it (`OrderHolds`, called from `OrderTransitions`):

| Timer | Scheduled when | Due | Cancels an order in |
|---|---|---|---|
| `order.payment_expiry` | the order is created | `created_at` + `payflow.holds.payment-window` (1 h) | `PENDING`, `INVENTORY_RESERVED`, `PAYMENT_AUTHORIZED` |
| `order.reservation_expiry` | the order moves to `INVENTORY_RESERVED` | that moment + `payflow.holds.reservation-window` (15 min) | `INVENTORY_RESERVED`, `PAYMENT_AUTHORIZED` |

The move out of those states, by capturing or by starting to compensate, cancels both, so an order
that completes in milliseconds leaves no timer behind: an insert and a delete per timer, inside
transactions the saga commits anyway. The cancels run before the order row is written. A fire
deletes its timer and then updates the order, so taking the two locks in the same order keeps a
fire and a capture from deadlocking. A move that turns out to be fenced out rolls the cancels back
with it.

When one fires, `ExpiryHandler` does in the timer's transaction what a merchant's cancel does: it
sets `cancel_requested` with the reason in `cancel_reason`, pulls the next attempt forward, writes
`order.cancel_requested` (whose payload carries `cancel_reason`) and wakes the saga after commit.
The saga then compensates at its next decision point exactly as for a requested cancel, through
`REVERSING_PAYMENT` when an authorization may exist, then `RELEASING_INVENTORY`, to `CANCELLED`
with no failure. It needs no lease: a worker mid-step sees the flag in the row its next write
returns. The update only matches an order still in the states the reason applies to and not
already being cancelled, so the first reason recorded is the one kept, and a timer that fires
after the order moved on, or for an order that doesn't exist, is spent without changing anything.

A capture can still win the race: if the expiry commits while the capture is at the provider, the
capture commits too, the next decision sees the flag, and the money is refunded, as with a merchant
cancel that lands mid-capture. `HoldExpiryTest` holds a timer's row while the saga captures to
show this ends `CANCELLED` with the capture refunded and no deadlock.
`ProcessCrashRecoveryTest` runs the packaged jar with a 5 s reservation window and a provider that
answers every authorization with a 503, kills it with `SIGKILL` inside the window and starts it
again. The new instance fires the timer, releases the stock once and cancels the order once, with
the cancel request no earlier than the timer was due and no payment at the provider.

### Capturing later

A merchant who charges on shipment creates the order with `capture_mode: manual`. The saga runs
as usual up to `PAYMENT_AUTHORIZED` and then has nothing to do until the merchant calls `POST
/v1/orders/{id}/capture`, so `CapturePaymentStep` has two paths:

- **automatic**: capture at once, as before;
- **manual, not yet asked**: return `StepOutcome.Await` with the authorization's expiry as its
  deadline. The worker writes the order back unleased with `next_attempt_at` at that deadline
  and `attempt = 0`, so it leaves the due list without a timer of its own and costs nothing while
  it waits. Waiting has no attempt count and no step timeout; the deadline is the step's.
- **manual, asked**: capture exactly as the automatic path does, lookup on resume included.

The capture request is one guarded `UPDATE`, like a cancel, and needs no lease: it matches only a
manual order in `PAYMENT_AUTHORIZED` that is not being cancelled, not already asked, and whose
`authorization_expires_at` is still ahead. It sets `capture_requested`, makes the order due now,
restarts `step_started_at` (a capture asked for days after the authorization gets the whole
2-minute step timeout, not none) and writes `order.capture_requested`. Anything else is 409
`order_not_capturable`, except a repeat while the capture is still on its way, which answers
with the order as it is.

There is a race the plain write would lose: the step reads the order, the request commits, and
then the step writes its wait, putting `next_attempt_at` back a week. So every saga write carries
the version the worker read, and if the row has moved on since, someone changed it without the
lease, and the write keeps the order due now (`LEAST(next, now)`) instead of at the time it asked
for. The same rule stops a cancel from waiting out a retry's backoff. `ManualCaptureTest` lands a
capture request and a cancel between the step and its write; without the version check, both
tests fail with the order parked for the whole authorization.

`authorization_expires_at` is recorded for every order when it is authorized: the `expires_at`
the provider reports on the authorization, or, from a provider that reports none,
`payflow.holds.authorization-lifetime` (7 days, what the card networks give an online payment)
after the authorization step started. Every attempt, and so the authorization itself, happened at
or after that, so the estimate is never later than the provider's. A manual order nobody
captures fails at that moment with `authorization_expired` into `REVERSING_PAYMENT`, which voids
whatever is still held, then releases the stock and ends `FAILED`.

### Extending an authorization

A merchant who ships late shouldn't lose the sale to a lapsed hold, so a waiting manual order is
re-authorized once, `payflow.holds.reauthorize-before` (1 day; zero turns it off; it must be
shorter than the lifetime) before its authorization lapses:

1. Moving a manual order to `PAYMENT_AUTHORIZED` schedules the durable timer
   `order.reauthorization` for `authorization_expires_at - reauthorize-before`. Leaving the state,
   by capturing or by compensating, cancels it in the same transaction.
2. The timer's handler sets `reauthorization_requested` with one guarded `UPDATE`, like a capture
   request: only on a manual order still in `PAYMENT_AUTHORIZED`, not asked to capture or cancel,
   and not asked to re-authorize before. It makes the order due now and restarts the step clock,
   so a provider outage gets the whole step timeout. An order that moved on is left alone.
3. The capture step sees the flag and hands the order to `ReauthorizeStep`, which calls the
   provider's extension (`POST /payments/{id}/reauthorize` at the simulator, with a key derived
   from the order). On success the order waits again, as a `StepOutcome.Await` that also records
   the provider's new `authorization_expires_at` and `reauthorized_at`, and
   `order.payment_reauthorized` is written in the same transaction. No second timer is
   scheduled: an order still waiting at the new expiry fails as before.
4. A capture request wins: if the merchant asks between the timer and the step, the order is
   captured and nothing is extended.

Issuers don't always keep a hold as long as the provider says. The simulator's fault plan has an
`early_expiry_rate` for `payment.authorize` and `payment.reauthorize`: the hold then lapses at a
random moment before the `expires_at` it advertised, and `POST /sim/control/payments/{id}/expire`
does the same on demand. The provider then refuses a capture or an extension with
`authorization_expired`, and the order fails with that code into the reversal: nothing was taken,
a lapsed hold can't be extended, and the stock is released. The reversal treats an expired
payment like a voided one, since nothing is left to drop. A hold can also lapse before the saga
even learns it was placed: if the authorization's answer was lost, the retry's lookup finds the
payment `EXPIRED`, and the order fails as `authorization_expired` into `RELEASING_INVENTORY`
rather than authorizing again (#84). Any other refusal of the extension fails
the order as `reauthorization_failed`. An extension whose answer was lost is found on the retry by
looking the payment up: an `expires_at` later than the recorded one means it went through, and
the order takes that expiry rather than extending again, which `ReauthorizationTest` proves with
the provider's idempotency keys switched off.

The reservation and payment windows are for orders that never get paid. A manual order that is
authorized has been paid for as far as the customer can, so its move to `PAYMENT_AUTHORIZED`
cancels both timers, and from then on the authorization's own expiry bounds how long it holds
stock. Until then the windows apply as to any other order. A cancel while it waits voids the
authorization and ends `CANCELLED` as usual.

`SagaChaosProperties` runs all of this under its random faults and crashes, with holds short
enough to run out within a try: stock may be held 45 s, an order may go 90 s unpaid, and the
provider keeps an authorization for 2 minutes, extended 1 minute before it lapses. Half the
orders capture manually, and the merchant asks for a capture at a random round, mostly while the
order waits and before or after its extension, sometimes before it is authorized, after its hold
lapsed, or never; automatic orders are asked too. Every hold the provider places may lapse early,
at a per-try rate of up to 70%. A timer worker on the saga's clock fires the expiries and
extensions, and crashes before, inside and after a fire like any step. On top of the money and
stock invariants it checks:

- every payment is authorized for exactly the order's amount and captured at most that much, and
  no hold that lapsed was captured;
- a manual order is captured only after an accepted capture request, and an automatic one never
  takes one;
- every refused capture request was refusable at that moment: the order captured automatically,
  wasn't waiting in `PAYMENT_AUTHORIZED`, was being cancelled, or its authorization had expired;
- an authorization is extended at most once, only for a manual order asked to by its timer, and
  on the ledger after its authorization and before its capture;
- an order that failed as `authorization_expired` captured nothing;
- a cancelled order has a reason, `requested` only if the merchant asked, so any other cancel came
  from a hold timer;
- once every order has settled, the timers table is empty.

Over ten runs of 200 tries each, 14 to 24 orders per run were re-authorized (some then captured,
the rest failing at the new expiry), 5 to 8 failed as `authorization_expired`, 16 to 36 capture
requests were accepted, and both hold windows cancelled orders. A run takes about 30 s. The
property found #84, a lost authorization whose hold lapsed early being made a second time, on its
first full-suite run.

### Holds end to end

`examples/holds.sh` runs the holds against the docker compose stack, outside the gate. It
restarts `app` with the short windows in `examples/holds.compose.yml` (stock held 5 s, a waiting
authorization extended 10 s before it lapses) and puts the defaults back when it exits.

1. Every authorization answers 503, so three orders sit in `INVENTORY_RESERVED` holding stock.
   About 1.3 s into their window the process is killed with `SIGKILL`; their timers fall due
   while nothing is running. The script fails unless each order ends `CANCELLED` with
   `cancel_reason: reservation_expired` and no failure or payment, its timeline has exactly one
   `order.cancel_requested` and one `order.cancelled`, the cancel was asked for no earlier than
   the end of the window, the providers hold no payment, reservation or shipment for it, and the
   shelf is back where it started.
2. The simulator keeps authorizations for 20 s. A manual-capture order is authorized, its timer
   extends the hold once in the last 10 s, the first expiry passes with the order still waiting
   on a live hold, and the merchant then captures at shipment. The script fails unless the
   provider's ledger is exactly `authorize`, `reauthorize` and `capture` of the order's amount,
   with a shipment, and the timeline has one `order.payment_reauthorized` and one
   `order.capture_requested`.

On a 4-vCPU cloud VM, with the image built from this tree, the timers fell due 3.7 s after the
kill, with the process still down. The next instance fired them and asked for each cancel
0.6-0.8 s after the end of its window, 5.6-5.8 s after the reservation and 4.3-4.5 s after the kill;
the script, polling every half second, saw it ready 4.8-4.9 s after the kill. The extension came 9.9-10.0 s before the
first hold lapsed, and the new hold was a full 20 s. A run takes about 40 s. As a negative control,
with `reauthorize-before` set to 0 the second scenario fails with `order ... was never
re-authorized`. `examples/demo.sh` still passes on the default windows afterwards.

## When nobody knows what happened

The HTTP adapters sort every call into five results, and the split between transient and unknown
is what the design rests on:

| Result | When | What the saga does |
|---|---|---|
| Success | 2xx | Advance. |
| Rejected | 4xx, including a 402 decline | Fail into the compensation, or for compensations retry and alert. |
| Transient | connection refused, connect timeout, 503 or 429 without `Retry-After`, 401/403 | Retry; nothing happened. |
| Throttled | bulkhead full, 503 or 429 with `Retry-After`, or that provider's pause still running | Defer without spending an attempt; nothing happened. |
| Unknown | read timeout, connection lost after sending, 500, 502, 504, 408 | Retry, and look first. |

A 500 counts as unknown: the provider may have committed before failing. A 401 or 403 is our
misconfiguration; failing the customer's order for it would be wrong, so it retries and logs an
error.

After an unknown outcome on authorize or capture, the next attempt is marked as resumed and
starts with a lookup by order reference:

- authorize: an authorized or captured payment exists, use it; a declined one exists, fail as
  declined; nothing exists, authorize again;
- capture: our payment is captured, advance; still authorized, capture again; voided or missing,
  fail into the reversal.

Every attempt of a step also sends the same idempotency key (`authorize-<order>`,
`capture-<order>`, `void-<payment>` and so on), following
[Stripe's design](https://stripe.com/blog/idempotency) (Brandur Leach, *Designing robust and
predictable APIs with idempotency*). Either mechanism alone covers the common case: a provider
that honours keys replays the first result, and the lookup finds the first result. Together they
also cover a provider (or a proxy) that drops keys, a key that expired, and a capture that
succeeded but would be refused on retry, which would otherwise fail an order that was paid for.
`UnknownOutcomeTest` loses the answer to every money-moving call over real HTTP with the fake
provider's key handling on and off; removing the lookup makes the key-less runs authorize twice.

There is one limit to the lookup: it is only authoritative once the provider has finished
processing. A request that is still queued inside the provider when we look could land after it.
The two-second minimum delay before the lookup, the idempotency key, and the reversal (which
re-reads the provider's list before acting) narrow this; closing it entirely needs the provider to
offer either a status query by idempotency key or a guarantee about in-flight requests, which
real providers document in different ways.

## Getting events to Kafka

Publishing to Kafka from the request (or the step) and committing to Postgres are two systems; a
crash between them loses the event or publishes one for a change that rolled back. The
[transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html)
(Chris Richardson) writes the event to an `outbox` table in the same transaction as the change.
`OutboxWriter` uses `Propagation.MANDATORY`, so it can't be called outside one. The event's
sequence number is the order's `version`, which every update increments; a refund event takes a
version of its own (see "Refund events and what an order shows").

A relay publishes the table to Kafka, keyed by order id, so all of one order's events go to one
partition in order. Each poll:

```sql
SELECT o.aggregate_id FROM outbox o
WHERE o.published_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM outbox p
                  WHERE p.aggregate_id = o.aggregate_id AND p.published_at IS NULL
                    AND p.aggregate_seq < o.aggregate_seq)
ORDER BY o.id LIMIT 100
FOR UPDATE SKIP LOCKED
```

locks the head of each order's queue, then publishes that order's whole backlog in sequence,
waits for Kafka to acknowledge (`acks=all`, idempotent producer), and marks the rows published in
the same transaction. Only heads are eligible, and a head stays locked and unpublished until the
batch commits, so a second relay can't pick a later event of the same order meanwhile: several
relays run side by side without reordering anything. `OutboxRelayTest` runs three at once.

The trade-off is that the head rows stay locked while Kafka acknowledges, bounded by a 10 s send
timeout and a 100-order batch. Only outbox rows are locked; order rows and requests are not
affected. If the send or the commit fails, the rows stay unpublished and go out again, so
delivery is at least once: duplicates are possible, gaps are not.

When Kafka is down, orders keep flowing: readiness depends on Postgres only, events wait in the
table, and a gauge shows the backlog and the age of its oldest event. A day
that still holds unpublished events is not dropped, however old it is.

### The event contract

Every event has a JSON Schema, published in the jar under `static/events/v1/` and served at
`/events/v1/<type>.json` beside `/openapi.yaml`: one file per type (`order.completed.json`),
built on `envelope.json` and the order fields in `order-event.json`. There are 22 types: the 16
order events, the three refund events, `ops.action_taken` on the operator topic, and the two
webhook-only notices, `ping` and `webhook_endpoint.disabled`. Each type's file says exactly
what it allows: `order.completed` is `COMPLETED` after `PAYMENT_CAPTURED`; `order.created` has
`seq` 0; `refund.failed` names a failure code; `order.partially_refunded` may also follow
itself, when a second partial refund settles.

The envelope (id, type, version, occurred_at, data) is flat. Its fields are the top-level
`event_id`, `event_type`, `event_version` and `occurred_at`, and the type's data are the other
top-level fields. Nesting the data under a `data` key would have broken every consumer and
webhook receiver written so far, which is the kind of change the contract exists to stop.
`event_version` is the only new field, so a reader can tell which schema an event follows from
the body alone, whether it came from Kafka, a webhook or a replay.

A published type and version only ever gain fields, and consumers must ignore fields they don't
know. A change a consumer couldn't ignore (a field removed or retyped, a value an enum didn't
have, a looser pattern or bound, a required field made optional) goes into a new version's file,
`v2/<type>.json`, beside the old one. `scripts/event_contract.py` enforces this in CI and in the
release workflow. It compares the schemas with those of the newest `vX.Y.Z` tag reachable from
the parent commit, and with the parent commit itself, so main can't take an incompatible change
between releases either. It folds every `$ref` and `allOf` into one schema per type and refuses
any keyword it doesn't understand, so it never passes a change it didn't check. Like the OpenAPI
contract test, it handles only the subset of JSON Schema the documents use (about 350 lines,
standard library only) instead of adding a schema library to the build.

The tests hold payflow to the schemas, and are stricter than the schemas themselves: an event
may carry no field its schema doesn't declare. `Db.truncateAll`, which nearly every database
test calls, first checks every outbox event and webhook-only notice in the database against its
schema, and a last scan runs when the suite ends, so every event that any test writes is
checked. The few rows tests insert by hand to set up the outbox carry no `event_version` and are
skipped. A writer that forgot `event_version` would still be caught, because the report in
`build/event-contract/` lists every type no test produced, and the test task fails when the whole
suite ran and one is missing. `EventSchemasTest` checks that the schemas name exactly the types
payflow writes, that the example in docs/webhooks.md is valid, and that the validator rejects
what it should.

### Replaying sent events

A consumer that is new, or that lost its state, needs the events it missed. Kafka's own retention
can't be relied on for that, and nobody should replay a range by resetting the live topic's
consumer offsets, which every consumer of the topic would then see. payflow already keeps every
sent event in the outbox for `payflow.outbox.retention` (7 days), so that is the replay window,
and an operator replays from there: `POST :8081/ops/event-replays` with a topic, a range of event
times `[from, to)`, a rate and a reason. The replay goes to a topic of its own, never the live
order topic or the operator topic, and only order events are replayed. The topic is created on
first use with the order topic's partitions; an existing topic is left as it is, because adding
partitions would move keys under its consumers.

`EventReplayer` works a replay in outbox id order, which is the order each order's events were
written in, keyed by order id like the live stream, with the live stream's headers plus
`replay-id`. A batch is about a tenth of a second's worth at the replay's rate (at most 500
events), and a batch of `n` events takes at least `n / rate` seconds, so a replay can't run ahead
of its rate over any stretch longer than one batch. Once Kafka has acknowledged a whole batch the
replay's `cursor_id` moves past it, fenced on the lease the replayer claimed the replay with.

- **Resumable.** A replayer that dies leaves the replay leased until the lease (30 s, renewed
  every batch) runs out; another instance then claims it and goes on from the cursor. The batch
  that was in flight is sent again, so a replay is at least once, like the live stream, and
  consumers deduplicate by `event-id`. A stopping instance hands its replay back at once. A
  replayer checks its lease before it sends, so one that was taken over sends nothing more. An
  operator can pause a replay, resume it from its cursor, cancel it, or start a new one with
  `after` set to an old one's cursor.
- **Never ahead of the live stream.** A replay stops in front of the first event in its range
  that the relay hasn't published yet, and waits for it. It doesn't read its range until
  `payflow.replay.settle` (a minute) after the range's end, so every transaction that wrote an
  event dated inside the range has committed and nothing with a lower id can turn up behind the
  cursor.
- **The window holds while a replay needs it.** Partition maintenance keeps any day that a running
  or paused replay covers, even past retention, and the default partition's cleanup keeps such
  rows too; a cancelled or completed replay lets them go. A new replay must start at least an
  hour inside the window (`422 outside_replay_window` otherwise). Maintenance drops a day by the
  database's clock, and the hour keeps a replay that an instance with a slow clock just accepted
  clear of a day being dropped.

Each replay row records who asked, why, the request id, and who last paused, resumed or cancelled
it. `payflow_outbox_replayed_total` counts the events sent. `EventReplayTest` covers each of these
cases against Postgres and Redpanda: the range, the per-order order, the headers, the stop in
front of an unpublished event, the wait for the range to settle, a replayer killed after Kafka
acknowledged a batch and taken over with nothing missed, pause and resume, cancel, a stopping
instance handing its replay back, and the pace. At 100 events a second, 300 events take 3.0 s or
more, and the same range at 3,000 a second takes under 2 s.

### Daily partitions

The outbox is partitioned by day of `created_at` (UTC), and published events leave when their day
is dropped rather than row by row: a day goes once its end is seven days old and none of its
events is still unpublished. `OutboxPartitions` does this from the relay every ten minutes. It
keeps partitions from yesterday to three days ahead, and an advisory lock stops two instances
doing it at once.

A day is created as a plain table and then attached. `ATTACH PARTITION` takes `SHARE UPDATE
EXCLUSIVE` on the outbox, which doesn't conflict with writers or the relay. `CREATE TABLE ...
PARTITION OF` would take `ACCESS EXCLUSIVE`. A day is dropped by detaching it, then dropping
the detached table. The detach takes `ACCESS EXCLUSIVE` on the outbox, but only for a catalog
change. `DETACH CONCURRENTLY` would avoid that lock, but Postgres refuses it while a default
partition exists. The risk with an exclusive lock is the wait for it, not the holding: a request
queued behind a long transaction queues every writer behind itself. So each change sets
`lock_timeout` (200 ms), gives up when it runs out, and tries again next round. The detach
checks for unpublished events again under its lock, so an event written to that day in the
meantime can't be dropped.

Days follow the database's clock, not each instance's, so an instance with a wrong clock (or a
test with a fake one) can't create or drop the wrong days. An event whose `created_at` falls on a
day with no partition goes to `outbox_default`, so a write never fails for want of a partition.
That partition is the only one cleaned by deleting rows. A day the default partition already
holds events for isn't created, and its events stay in the default partition until cleanup.

Every relay query has a lower bound, `created_at >= :horizon`. The horizon is the start of the
day before the oldest unpublished event, or before today when nothing is waiting, recomputed
every five seconds with the backlog gauges. Postgres then plans the head query and the backlog
read over yesterday, today, the days ahead and the default partition, not the week of published
days kept for retention. Marking a batch published is bounded by the batch's own oldest and
newest `created_at`, which usually means one day. The day of margin covers a transaction that
took its time before the horizon was computed but committed after, and instances whose clocks
differ. `OutboxPartitionsTest` runs `EXPLAIN` on the relay's own SQL, with a custom plan and with
a generic one, and checks which partitions it reads. The query that computes the horizon is the
one that reads every partition, through the partial index of unpublished rows, which is empty
for a published day.

A partitioned table can only enforce a unique key that includes `created_at`, so the outbox
enforces `(id, created_at)` and nothing else. `(order, seq)` is unique because each order
version is written once, under the order's row lock. `event_id` is a random UUID.

V39 moved an existing outbox over without copying it. The old table is renamed `outbox_legacy`
and attached as the first partition, from `MINVALUE` to tomorrow. Its new primary key is the
`(id, created_at)` index that V38 built `CONCURRENTLY`, and its partial indexes match the new
table's, so they are attached rather than built. The attach still reads the table once, under
the exclusive lock the rename takes, to check that every row is in range. `outbox_legacy` takes
today's events until midnight and is then dropped like any other day.
`OutboxPartitionMigrationTest` runs V38 and V39 on an outbox that an older release left with
events in it.

### Streaming from the write-ahead log

The polling relay pays for every event twice: the insert, and an `UPDATE` that marks it published
and leaves a dead row version behind. With `payflow.outbox.relay.mode=wal`, `WalRelay` publishes
instead and the outbox is only ever inserted into. It reads a logical replication slot through
pgjdbc's replication API with PostgreSQL's built-in `pgoutput` plugin, so it needs no new
dependency and no extension. Migration V53 creates the publication `payflow_outbox`: inserts into
`outbox` only, published under the parent table's name (`publish_via_partition_root`), so the
daily partitions need no change to it and its updates, deletes, drops and truncates never reach
the stream. The slot is created by the relay on first use, which needs `wal_level=logical`
(the compose stack sets it) and a database role with `REPLICATION`. The polling relay's loop
keeps running in this mode, for the backlog gauges, cleanup and partition maintenance only.

The server sends each transaction whole, after it commits, in commit order. Each event of an
order takes the order's next version, under the order's row lock, so the transaction that writes
an order's next event starts after the one before it committed: commit order is each order's
sequence order, and one producer sending in that order, keyed by order id, keeps it in Kafka.
`PgOutput` decodes the handful of message types this needs (begin, commit, relation, insert) and
passes over the rest. The relation message names the columns, so the relay finds them by name
and a later added column changes nothing.

Events go out in batches of whole transactions: everything the server has sent so far, or 500
events, whichever comes first. Once Kafka acknowledges every event of a batch and the
`RelayListener` has written the webhook deliveries in a transaction of its own (they are
`ON CONFLICT DO NOTHING`, so a repeat adds nothing), the relay confirms the end of the batch's
last commit to the server and the slot keeps that position across restarts. A relay that dies
before confirming starts again from the last confirmed position and sends the batch again: at
least once, as with polling. When nothing of the outbox is in flight, it also confirms what the
server last sent, so the slot doesn't hold back the log of unrelated writes.

Only one instance streams. It holds a session advisory lock (`walrelay` in ASCII) on a connection
of its own, the fence, and the others wait for it, trying every second. Before each batch is sent
and again before it is confirmed, and every second while idle, the leader checks the fence; if
that session is gone its lock is free for another instance, so the leader ends its stream at once
by closing the replication connection. A slot can only be streamed by one session anyway; the
lock keeps the instances from racing for it.

Events committed before the slot existed are not in its stream. So when the relay creates the
slot it first publishes everything still unpublished the polling way, then records that in
`outbox_wal_slots`; a relay that dies first drains again on its next start. During a rolling
switch from polling, instances still polling may publish an event the stream publishes too, until
they notice the slot's row (within 5 s) and stand by while the WAL relay holds its lock: each path
sends an order's events in sequence, so the first copy of each event a consumer sees is still in
order, and it drops the second by event id.

`payflow_outbox_wal_lag_seconds` is how long ago the oldest transaction received but not yet
confirmed committed; `payflow_outbox_wal_lag_bytes` is the log the slot holds back, read from
`pg_replication_slots` by the leader and by every standby. `WalRelayTest` covers 40 orders
written by four threads at once arriving in sequence with no outbox row updated, a restart that
sends each event exactly once, a crash between Kafka's acknowledgement and the confirmation
(duplicates, no gaps), a standby taking over, a killed fence connection, the drain, the listener
and operator topic, and Kafka down (nothing confirmed, both lags showing).

#### What the WAL relay has sent

The stream relay never sets `published_at`, yet the backlog gauges and their alert, partition
drops, default-partition cleanup and replays all have to know which events have reached Kafka.
Migration V54 gives every outbox row the transaction that wrote it, `xid` (an `xid8` defaulting to
`pg_current_xact_id()`: the top-level id that snapshots list). The relay then records, in
`outbox_wal_slots.sent_snapshot`, a snapshot whose every committed transaction it has sent and
confirmed. An event has been sent when `published_at` is set (the polling relay, or the drain of
what came before the slot) or its `xid` is visible in that snapshot. `OutboxSent` holds that rule,
and every reader goes through it.

Getting from a confirmed log position to such a snapshot takes a marker. While events flow, the
leader writes, at most once a second, a non-transactional logical message (prefix
`payflow.outbox.sent`) holding `pg_current_snapshot()`; the session asks `pgoutput` for messages.
A transaction visible in the snapshot had written its commit record before the snapshot was taken,
so before the marker, and the stream sends transactions in commit-record order: by the time the
marker arrives, every transaction the snapshot shows committed is in the relay's current batch or
already confirmed. Once that batch is confirmed the snapshot is recorded, unless a later one
(larger `xmax`) already is. The marker also makes the server send something, so an idle stream is
covered a second or two after its last event, and nothing is written while nothing happens.
A transaction that commits after the snapshot is taken counts as unsent until the next marker:
the gauges read a little high for a moment and a partition is dropped a round later, never early.

What reads it:

- **Backlog gauges.** `payflow_outbox_pending` and `payflow_outbox_oldest_age_seconds` count rows
  not sent, so `PayflowOutboxBacklog` means the same in both modes. In WAL mode every row stays in
  the partial indexes on `published_at IS NULL`, so the count goes through the new partial index
  `outbox_unpublished_xid`, in two branches with no `OR` between them: rows from before V54
  (`xid IS NULL`, marked only by `published_at`) and rows at or above the snapshot's `xmin` that it
  doesn't show committed. The snapshot is put into the statement as a checked literal, so the
  planner sees the `xmin`; `OutboxSentTest` holds the plan to an index condition on every partition
  and no sequential scan.
- **Partition drops.** A day past retention is dropped once nothing in it is unsent by that rule,
  checked again after the detach as before.
- **Default-partition cleanup.** A row the stream sent has no publication time, so it goes once it
  was created longer ago than the retention and the snapshot covers it.
- **Replays** stop in front of an event only while it is unsent by that rule.

**Switching back to polling.** A polling relay that finds a row in `outbox_wal_slots` publishes
nothing until it has handed the slot back (`OutboxSent.handBack`): under the WAL relay's lock,
taken for one transaction at a time, it marks every row the slot's snapshot covers as published,
10,000 per statement, then drops the slot (which would otherwise hold back the server's log for
ever) and deletes the row. While a WAL relay holds its lock, during a rolling switch, that relay
keeps publishing and the polling instances wait, trying every second. Events the stream sent after
its last recorded snapshot go out again from the polling relay: duplicates, as after a crash,
never a gap. The same marking runs when the relay has to create its slot again (it was dropped
while its row stayed), before the drain of what the new slot can't see, so the drain sends only
what was never sent.

`OutboxRelayTest` runs what both relays promise against each mode: each order's events in
sequence with three relays, a crash after Kafka acknowledged sending again rather than skipping, a
Kafka outage leaving everything unsent, cleanup, the horizon and the backlog gauges.
`WalRelayTest` covers the backlog emptying with no row updated, a replay that finds every streamed
event sent, the switch back to polling (the polling relay waits while the WAL relay leads, then
sends only what the stream never did, and the slot is gone) and a slot created again sending each
event once. `OutboxSentTest` covers the rule itself against a transaction still running when the
snapshot was taken, partition drops, cleanup, the hand-back, and the plan.

## The consumer side

The order timeline (`GET /v1/orders/{id}/events`) is built by a Kafka consumer, as any downstream
system would build its view. It is a batch listener: each poll's records are applied together in
one statement, and so one commit, however many events the poll returned. The statement inserts
`(consumer, event_id)` into `inbox` for every event with `ON CONFLICT DO NOTHING ... RETURNING`,
and a second data-modifying CTE inserts into `order_timeline` only the events whose inbox row
came back. Both run in the statement's one snapshot, so an event already in the inbox, from an
earlier batch or a concurrent redelivery, is skipped and counted on `payflow.inbox.duplicates`;
an event repeated within the batch is applied once. Inbox rows are kept for 14 days, longer than
the outbox keeps events, so no redelivery can outlive its inbox entry.

Failures still land on single records. A record that can't be parsed stops the batch there: the
records before it are applied, and the listener throws `BatchListenerFailedException` with its
index. If the batch statement fails, the listener applies the events one at a time, keeping
those that succeed, and names the first that fails the same way. The error handler then commits
the offsets before the named record, sends an unparseable one to the `payflow.order-events-dlt`
topic straight away, retries any other failure (the database being down) five times, half a
second apart, before parking the record there, and delivers the rest of the batch again rather
than blocking the partition. `TimelineConsumerTest` covers each case, including a record
Postgres refuses (a NUL character in text) in the middle of a batch. The consumer's session
timeout is 10 s, so partitions held by a dead instance come back quickly after a crash.

## Merchant webhooks

Merchants learn about their orders without polling by registering webhook endpoints. What a
receiver sees and how it verifies a delivery is in [webhooks.md](webhooks.md); this section is
how payflow sends: the endpoints themselves, the sender that makes every attempt, the
dispatcher that turns each relayed event into signed, retried, ordered deliveries, the delivery
log with replays and test pings, secret rotation and the disabling of failing endpoints. "End to
end" at the end of this section is the run that puts them together.

### Endpoints

`POST /v1/webhook_endpoints` registers a URL with an event filter, `enabled_events`: `["*"]` for
every type, including types added later, or a list of the types the outbox writes
(`order.created`, `order.cancel_requested`, `order.<state>` for each state an order can move to,
and `refund.created`, `refund.succeeded`, `refund.failed`). `WebhookEvents` builds that list from
the same constants and `OrderState` that the outbox uses, so a new state can't be written without
also becoming subscribable, and `OpenApiContractTest` holds the spec's enum to it. Unknown types,
`*` mixed with others and empty filters are 400s; repeats are dropped. The URL must be an
absolute `http` or `https` URL with a host and no user info or fragment, at most 2,048
characters; scheme and host are lowercased, and an IPv4 host must be four decimal numbers
(`2130706433`, `0177.0.0.1` and `0x7f.1` are refused, since clients disagree on what they mean).
Which addresses that host may resolve to is [the sender's check](#sending-without-reaching-inside),
made at registration and again on every send: an address the sender would refuse, or a name
that resolves to one now, is a 400 that says which address and why. A name that doesn't resolve
yet is accepted, since every send checks again. Changes are a `POST`
to the endpoint (as on Stripe, so they go through idempotency keys like every other write): any of
`url`, `enabled_events`, `description` and `state` (`ENABLED` or `DISABLED`). `DELETE` removes
it, and a second `DELETE` is a 404.

A merchant has at most 16 endpoints, Stripe's limit, which also keeps the listing a single page.
Creating one takes a transaction-scoped advisory lock on the merchant before it counts, so ten
racing creates against twelve existing endpoints make exactly four (`WebhookEndpointApiTest`);
the rest are `409 webhook_endpoint_limit_reached`. A deleted endpoint keeps its row, so its
delivery history stays readable, but leaves the merchant's count, and its secret is wiped.

### The signing secret

Each endpoint gets its own secret, `whsec_` and 32 random bytes, generated by payflow and shown
exactly once, in the `201` that created it. It must be read back to sign every delivery, so
unlike an API key it can't be stored as a hash; it is sealed with AES-256-GCM by `SecretBox`
under `PAYFLOW_SECRET_KEYS`, with a fresh 96-bit nonce per value and the endpoint's id and
merchant bound in as associated data. A ciphertext copied into another endpoint's row therefore
fails to open instead of signing that endpoint's events with someone else's secret. The row keeps
the id of the key that sealed it, so keys rotate: deploy `new,old` (the first seals, all open),
and drop `old` once nothing sealed with it is left.

The idempotency store keeps every POST's answer for 24 hours so a retry can replay it, and the
`201` carries the secret, so that copy would otherwise hold it in the clear. The controller marks
the answer, and the idempotency filter seals its stored copy with the same box, bound to the
merchant and the key, and opens it on replay. A retry after a lost `201` still gets the same
endpoint and the same secret, byte for byte; the database holds neither in the clear, which
`WebhookEndpointApiTest` checks by scanning both tables' rows for the secret.

### Rotating the signing secret

`POST /v1/webhook_endpoints/{id}/rotate_secret` gives the endpoint a new secret, shown in that
answer only and stored sealed like the first (and sealed in the idempotency store, so a retry
replays the same rotation instead of making a third secret). The secret it replaces doesn't stop
at once: it moves into the `previous_secret_*` columns with `previous_secret_expires_at`, a day
later by default, `previous_secret_expires_in` seconds when given (0 to 7 days; 0 stops it at
once). Until then every delivery's `Payflow-Signature` carries two `v1` values, the new secret's
first, so a receiver that checks either secret accepts it, and a merchant can deploy the new
secret to each of its servers in turn without dropping an event. Both are sealed bound to the same
endpoint and merchant, so the rotation moves the old ciphertext between columns in SQL without
opening it. Rotating again while a previous secret still signs drops that one: at most two ever
sign, which keeps the header and the receiver's work bounded. Reads show
`previous_secret_expires_at` while the old secret still signs, never a secret. Once a minute the
dispatcher wipes previous secrets that have expired (and any an older instance's delete left on a
deleted endpoint, since that delete doesn't know the columns); `WebhookSecretRotationTest` covers
the overlap, the expiry, the limit of two, the validation and the wipe, and
`WebhookDispatcherTest` checks a delivery during a rotation verifies with either secret and one
after it only with the new.

### Deliveries and attempts

The outbox relay is what feeds webhooks. In the transaction that marks a batch of events
published, after Kafka has acknowledged it, a `RelayListener` inserts one `webhook_deliveries` row
per event and per live, `ENABLED` endpoint of the event's merchant whose filter takes its type,
due at once. So a delivery exists exactly when its event was published: a batch whose commit fails
is published and fanned out again, and the unique (endpoint, event) pair drops the second copy, so
an event the relay hands over twice is delivered once. An endpoint registered after an event was
relayed doesn't get it, and neither does one that was disabled at the time. The row carries the
event's payload, because the outbox row it came from is deleted after its retention and a
delivery must stay replayable; and its order and place in the order's stream (`order_seq`, the
order's version), for ordering. `webhook_attempts` records every try: when it started, how long it
took, the status and the first 1 KiB of the body, or why there was no HTTP answer. The CHECK
constraints refuse a pending delivery with no schedule, a settled one with one, and an attempt
with both or neither of a status and an error; `WebhookSchemaTest` tries each with raw SQL.

### Delivering

`WebhookDispatcher` is a claim loop like the saga's. A dispatcher thread claims due deliveries,
oldest due first, with `FOR UPDATE SKIP LOCKED`, and leases each by bumping its `attempts` and
pushing `next_attempt_at` out by `payflow.webhooks.lease` (60 s, at least the attempt timeout plus
5 s). The attempt number is the fence: an outcome is written only while the delivery is still
pending at the number its claim took, so an instance whose lease ran out can't overwrite the
attempt of the instance that claimed it next. Each claim goes to a virtual thread, at most
`concurrency` (64) at once.

- **Signed.** Each attempt opens the endpoint's sealed secret and sends the stored payload with
  `Payflow-Signature: t=<unix seconds>,v1=<hex>`, where the hex is HMAC-SHA256, keyed with the
  whole `whsec_...` secret, over the timestamp, a full stop and the raw body. Signing the
  timestamp lets a receiver refuse an old request replayed at it (`WebhookSignature.verify`
  accepts five minutes either way); signing the bytes means the receiver checks what arrived
  before parsing it. A header carries one `v1` per secret that signs: two during a rotation,
  one otherwise. Alongside
  it go `Payflow-Event-Id` (what a receiver deduplicates by), `Payflow-Event-Type`,
  `Payflow-Delivery-Id` and `Payflow-Delivery-Attempt`.
- **Settled by a 2xx.** Anything else (a 3xx, which is never followed, a 4xx, a 5xx) and no answer
  at all (refused address, DNS, connect, TLS, timeout) is a failed attempt, recorded with its
  status or reason, and the delivery is retried.
- **Retried for three days.** The wait before attempt *n* is uniform in [0, min(1 h, 5 s × 2^n)]
  (full jitter, the saga's `Backoff`), so a fleet of instances doesn't retry an endpoint that
  was down in lockstep when it comes back. Retries go on until `retry-window` (3 days) after the
  event; a retry that would land past the window lands on its edge instead, and an attempt that
  fails at or after it gives the delivery up as `FAILED`. At the 1 h cap that is about 150
  attempts for an endpoint that never answers; `WebhookDispatcherTest` drives one through the
  whole window (at a 10-minute cap, several hundred attempts) and checks that every attempt is
  logged and the last is exactly on the edge.
- **In order per order and endpoint.** A delivery is due only when no earlier event of the same
  order is still pending for the same endpoint, whether being sent or waiting to retry, so each
  endpoint sees one order's events in the order they happened. The check is a `NOT EXISTS` on
  the (endpoint, order, seq) index inside the claim; since a delivery in flight stays `PENDING`,
  two instances can't send one order's events to an endpoint out of order either. Other orders
  aren't held up, and neither are other endpoints: a failing endpoint holds back only its own
  copies. A delivery that was given up no longer holds back the ones after it.
- **Fair between endpoints.** One instance sends at most `per-endpoint` (8) deliveries to an
  endpoint at once. The claim skips endpoints already at that number, and what a batch brings
  past it is handed straight back with its attempt returned. An endpoint that hangs until every
  attempt times out therefore holds 8 of the 64 slots; `WebhookDispatcherTest` has a slow
  endpoint at its limit of 2 while a second endpoint's six deliveries all land.
- **A finished attempt claims the next.** Every attempt that ends wakes the dispatcher, which
  claims again at once instead of at the next poll (500 ms). Without that, an endpoint at its
  limit, or an order whose next event waits on the one in flight, got 8 deliveries per poll per
  instance at most: one busy endpoint drained about 10 a second while a merchant's orders made 100
  events a second (#98). With the fix, the same run sent that endpoint 60-70 deliveries a second
  while instances restarted, and the last one arrived 79 s after the load stopped instead of
  over ten minutes later. `WebhookDispatcherTest` drains 300 deliveries, 200 of them one order's
  events in sequence, through a limit of 4 with a 2 s poll in a few seconds.
- **Disabled and deleted endpoints.** A disabled endpoint's pending deliveries wait, and go out
  once it is enabled again; while disabled it gets no new ones. Deleting an endpoint gives up
  its pending deliveries in the same transaction.
- **Disabled after three days of failures.** Every answer feeds the endpoint's health. The first
  failed attempt sets `failing_since` (written once, so an endpoint that keeps failing doesn't
  become a row every attempt updates) and a 2xx clears it. A failed attempt with `failing_since`
  at least `disable-after` (3 days) ago disables the endpoint, `disabled_reason: failing`; so
  does a delivery given up at the end of its retry window when the run is within an hour of
  three days (`WebhookEndpointService.WINDOW_SLACK`): a delivery's first attempt can come a
  little after its event, and without the slack an endpoint with a single event would never be
  disabled. A delivery first tried days late, because payflow was down, spends its window on one
  attempt and doesn't count. Only the endpoint's own failures count: an attempt
  payflow cut short at shutdown, or one that never got as far as sending (a secret sealed with a
  key this instance lacks), leaves its health alone. Disabling queues a final
  `webhook_endpoint.disabled` notice, `{event_id, event_type, merchant_id, endpoint_id, url,
  reason, failing_since, created_at}`: once to the endpoint itself, sent although it is now
  disabled and whatever its filter says, and to each of the merchant's other enabled endpoints
  that subscribe to it, since the failing endpoint will most likely not hear it. Like a ping it
  belongs to no order (V21 widens V19's CHECK, validated by V22). Disabling is a conditional
  `UPDATE ... WHERE state = 'ENABLED'`, so only one instance can do it and queue the notice. It
  runs in its own transaction after the attempt is recorded: it locks the endpoint row, and
  taking that lock while holding the delivery row would deadlock with a delete, which locks them
  the other way round. The rest of the endpoint's deliveries wait, as for any disabled endpoint;
  enabling it again clears the reason and the run, so it gets the full three days once more, and
  what waited goes out.
- **Stopping.** `stop()` stops claiming and gives attempts in flight `shutdown-grace` (3 s) to
  finish. One still waiting for its answer then is recorded as an attempt cut short
  (`shutdown: payflow stopped before the answer arrived`) and made due at once, so the next
  instance sends it on its first poll. The merchant may get that event twice, which the
  at-least-once contract allows; a crash instead leaves the lease to run out (60 s).

### The delivery log, replays and pings

A merchant sees what happened to every event at `GET /v1/webhook_endpoints/{id}/deliveries`:
each delivery, newest first, with its state, attempt count, next attempt and its latest
attempt's status, latency and the first 1,024 characters of the body, or the reason there was
none. `GET .../deliveries/{delivery_id}` adds the event exactly as sent and every attempt, oldest
first. The listing pages like the order listing: keyset on `(created_at, id)` over the
(endpoint, created_at, id) index V18 already built, with the latest attempt joined `LATERAL` on
(delivery, id), so a deep page costs what the first does. Filters are `state`, `event_id` and a
creation range. The cursor is the order listing's, generalised as `ListCursors`: the same 55
characters, signed with a context string per listing, so a delivery-log cursor is refused by the
order listing and the other way round, and over the endpoint id as well as the merchant and
filters, so it can't continue another endpoint's log. The order listing's context, and so every
order cursor already handed out, is unchanged; `ListCursorsTest` recomputes one independently.

`POST .../replay` sends deliveries again, named by `event_id` or by a creation range
(`created_gte`, optionally `created_lt`), optionally only `SUCCEEDED` or `FAILED` ones. A replay
doesn't create a new delivery: it makes the settled one `PENDING` and due now, and stamps
`replayed_at`. The attempt count and the attempt log carry on, so the merchant sees one history
per event and endpoint, and the receiver gets the same body with a new signature and the next
`Payflow-Delivery-Attempt`. The retry window counts from `replayed_at` when there is one, so a
replay of a week-old event still gets its three days. Pending deliveries are left alone and
counted as `already_pending`: they will be sent anyway, and one may be in flight under a lease a
reset would break. The replay locks the matching settled rows before it changes any, and one
replay covers at most 1,000 (`WebhookDeliveryLog.MAX_REPLAY`): more is a 400 that changes
nothing, rather than a replay of an arbitrary first thousand. A replayed delivery waits behind an
earlier pending event of the same order, like any other, and holds back the later ones until it
settles; that is the ordering rule, applied to what is pending now.

`POST .../ping` queues a `ping` event to the endpoint, whatever its filter says. It is a delivery
like any other, signed, logged and answered `202` with a `Location` to poll, rather than a
request that waits for the merchant's answer: every POST runs inside the idempotency filter's
transaction, and holding a pooled connection for a 10-second outbound call is how a few slow
endpoints would starve the API. A ping belongs to no order, so V19 makes `order_id` and
`order_seq` optional, with a CHECK (validated by V20 under a weaker lock) that only a `ping` may
leave them empty; it waits for nothing and nothing waits for it. It is tried once: its one
answer is the answer, and a ping retried for three days would only fill the log. A disabled
endpoint receives nothing, pings included, so pinging one is a 400.

### End to end

`WebhookEndToEndTest` runs the whole path with nothing stubbed on payflow's side: the saga, the
outbox relay through Redpanda and the dispatcher, all in the background, and a stand-in merchant
in its own container (Python, standard library) that checks every signature with the Python
example from [webhooks.md](webhooks.md) and drops repeats by `Payflow-Event-Id`. The merchant is
reached through the container's published port, the one address let through with
`allowed-networks`, as on a development stack. One order is completed and then refunded in two
steps and a second is declined, 15 events in all. The merchant's first three answers are 500s;
between the capture and the refunds it rotates its secret through the API and keeps only the old
one deployed for the partial refund, then deploys only the new one for the rest. It checks that:

- every event is accepted exactly once, with the bytes the outbox holds, and no request is
  refused for its signature or answered as a duplicate;
- each order's requests, failures and retries included, follow its `seq` from 0 with no gaps:
  nothing of an order is sent until everything before it was accepted;
- deliveries before the rotation carry one `v1`; those between the rotation and the merchant's
  deploy carry two, verify under either secret and are accepted on the old one alone; those after
  verify under the new one;
- the three failures come back as later attempts of the same deliveries, the delivery log shows
  every delivery `SUCCEEDED` with one attempt per request the merchant saw (18 for 15 events), and
  the endpoint ends enabled with no `failing_since`.

With retries tuned to a 200 ms base and a 1 s cap the run takes about 15 s. It also caught the
guide saying `seq` starts at 1; it starts at 0, the order's first version.

### Sending without reaching inside

A webhook URL is chosen by the merchant, and payflow runs next to its database, its providers and
often a cloud metadata service, so the sender must never become a way to reach them (server-side
request forgery). `SafeHttpSender` is a small HTTP/1.1 client over a plain socket, because
off-the-shelf clients look the host up themselves, after any check, and may follow redirects or
go through a proxy that looks it up again:

- **One lookup, every address checked.** Each send resolves the host once and checks every address
  it gets against `AddressPolicy`. One refused address refuses the send, so a name that mixes a
  public and a private answer gets nothing. The connection then goes to one of those checked
  addresses (in order, the next if one refuses the connection), so a name that answers
  differently on a second lookup (DNS rebinding) never gets one. The next send looks up afresh
  and is checked afresh. No proxy is ever used.
- **What is refused.** Public unicast only. In IPv4: `0/8`, `10/8`, `100.64/10` (CGNAT), `127/8`,
  `169.254/16` (link-local, which holds the metadata address `169.254.169.254`), `172.16/12`,
  `192.0.0/24`, the documentation and benchmarking ranges, `192.88.99/24`, `192.168/16`,
  multicast, `240/4` and broadcast. In IPv6, an address that carries an IPv4 address (IPv4-mapped
  `::ffff:0:0/96`, IPv4-translated, NAT64 `64:ff9b::/96`, IPv4-compatible `::/96` and 6to4
  `2002::/16`) is judged by the IPv4 address inside, so `::ffff:169.254.169.254` is the metadata
  address; anything else must be global unicast (`2000::/3`) outside its special-purpose blocks
  (`2001::/23`, documentation, local NAT64), and `::1`, `fc00::/7`, `fe80::/10`, `fec0::/10` and
  multicast are refused. `PAYFLOW_WEBHOOK_ALLOWED_NETWORKS` (empty by default) lets listed CIDR
  networks through for a development stack; it is logged as a warning at startup.
- **The URL's own host.** The request carries the URL's host in `Host`, and over TLS in SNI; the
  certificate is verified against that host (TLS 1.2 or 1.3), never against the address
  connected to. An `https` URL with an IP literal needs a certificate for that address.
- **No redirects.** A 3xx is an answer like any other, and since it isn't a 2xx the delivery has
  failed; following one would send the event, and its signature, to a URL nobody checked.
- **One deadline.** From the lookup to the last byte read, an attempt has
  `payflow.webhooks.timeout` (10 s), and connecting to one address `connect-timeout` (3 s). A
  lookup that hangs is abandoned at the deadline, and a watchdog closes the socket when it
  passes, so a server that sends one byte a second can't hold a thread. A status and headers
  that arrive in time count, even if the body is still coming: the body is only for the log.
- **A capped answer.** At most 16 KiB of status line and headers, and the first 1 KiB of the body
  (de-chunked), which is what `webhook_attempts` keeps; the rest is never read. Callers can't set
  `Host`, `Content-Length`, `Transfer-Encoding` or `Connection`, and a header containing a line
  break is refused, so a header value can't smuggle a second request.

An attempt ends as an HTTP status, or as one of `address_refused`, `dns`, `connect`, `tls`,
`timeout`, `protocol` or `io` with a detail, which is the `error` an attempt row records.
Framing is read strictly. A chunk size must be plain hex and a `Content-Length` plain decimal
digits; a sign, a size past 2^60, a repeated length with two values or anything else ends the
kept body there, marked truncated, because a lenient parse of a bad size is how a response
smuggles bytes past the cap or makes the reader skip what it should read. The 16 KiB head cap
counts every interim answer too, so a server that sends `100 Continue` forever is a `protocol`
failure as soon as the cap is passed, not a wait for the deadline.

`SafeHttpSenderTest` runs it against real sockets: a rebinding resolver, a name that passes
registration and then resolves to the metadata address, a mixed answer, checked addresses tried
in order without a second lookup, mapped and NAT64 literals, every 3xx pointing at a live server,
the metadata address and a relative path, a head and a body sent a byte at a time, a body that
stalls and one that trickles in chunks, a 4 MiB body (by length, until close and chunked), a
chunk that claims 2^60 bytes, bad chunk sizes and lengths, a head that never ends (endless
interim answers, header or status line), a non-HTTP answer, and TLS with SNI checked on the server
and a certificate for the wrong name. `AddressPolicyTest` covers every range.

## Reconciling with the providers

payflow's books say what each tender captured and what each refund gave back; the provider's
settlement report says what it really booked. `reconcile/Reconciler` compares the two one UTC day
at a time and writes every disagreement to `reconciliation_findings` (V55).

**The provider's side.** Both simulated providers keep a settlement report: a line for every
capture and every refund, timestamped when the money moved, listed by time range in pages with a
cursor that names the last line read, so lines booked while the report is read are neither
repeated nor skipped. The first provider answers `GET /sim/payments/settlements?from&to&limit&
starting_after` with `{"data", "has_more", "next_cursor"}`; the second speaks its own dialect,
`settlementLines` of type `Settled` (`grossCredit`) or `Refunded` (`grossDebit`) paged with a
`nextPageToken`. Each adapter implements `SettlementReports` and hands back the same
`SettlementLine`s. A line the adapter can't read makes the page unknown rather than skipped: a
report with a hole in it would hide money. `settleAs` makes a simulator's report disagree with
what its API confirmed, which is how the tests and the demo make a provider-side discrepancy.

**A run.** Every 10 minutes each provider's due days are reconciled, oldest first: every day that
ended at least `settle-after` (2 h) ago, back `lookback-days` (7), not already done.

1. The day is claimed in `reconciliation_runs` with a lease (5 min), renewed after every page, so
   two instances never read the same report and a run that dies frees its day. A failed run
   releases its day at once; the next round tries again.
2. The report is read for the day widened by `margin` (15 min) at each end, and stored in
   `settlement_lines`, unique by provider, line id and reference, so a line read for a day's margin
   is there, once, when the day next to it is reconciled. The references payflow sent are parsed
   back into the tender (order id, and `-<position>` after the first tender) and, for a refund,
   the refund id; a line whose reference is not payflow's keeps them null.
3. One transaction compares three kinds of movement, each matched by the provider's id and the
   reference payflow sent, never by amount or time:

   | Movement | payflow's side | The report's side |
   |---|---|---|
   | capture | a tender's `captured_minor` | capture lines of its reference and provider payment id |
   | refund | a succeeded refund share's amount | refund lines of its refund id and provider refund id |
   | reversal | what the saga gave back undoing a failed order: the tender's `refunded_minor` less its succeeded shares | refund lines whose reference is `reverse-<provider payment id>` |

   A movement payflow made that day with no line is `missing`. A line of that day that no movement
   of payflow's explains is `extra`. A movement whose lines add up to another amount, or carry
   another currency, is `mismatched`, whether it was the movement or the line that fell on the
   day. A tender whose provider payment id payflow never learned (a lost capture answer that a
   reversal later refunded) is matched by its reference alone.
4. The run is recorded done, with the lines read, the movements compared and the findings, in the
   same transaction as the findings.

"That day" is a time on payflow's side too. `payments.captured_at` (V55) is stamped by a trigger
from the row's own `updated_at` on the one write that moves `captured_minor` off zero, whichever
code path makes it; a succeeded share is never updated again, so its `updated_at` is when it
settled. Partial indexes hold both by time (V56, V57), live and archived, and each comparison reads
the live and archive tables as one, so an order archived after its day still reconciles. Rows
captured before V55 have no `captured_at`: they are never in a day's own list, but a line still
finds them by reference. A reversal is compared on its tender's capture day, since the saga undoes
a capture within its own run.

**Each disagreement once.** A finding is keyed by provider, movement, kind and the movement's
identity: the tender for a capture or reversal, the refund and tender for a share, the provider's
id with the reference for an extra line. Reconciling a day again, or reaching a movement from the
day of its capture and the day of its line, adds nothing. A line settled beyond the margin is
`missing` on payflow's day and matched on its own; the finding stays for an operator to resolve.
A stored line is never rewritten: providers correct a booked line with a new one, which the next
read stores.

`payflow_reconciliation_runs_total{provider,outcome}`, `payflow_reconciliation_lines_total` and
`payflow_reconciliation_findings_total{provider,kind}` count what runs did.

**Working the findings.** Deciding what a finding means is a person's job, so operators work
them through the operator API, on the management port with an operator key:

| Route | What it does |
|---|---|
| `GET /ops/reconciliation/findings` | Findings oldest detected first, `open` by default (`status=resolved` or `all` for the rest), optionally of one `provider` and `kind`, up to `limit` (default 100, at most 500). Pages by `(detected_at, id)`: `has_more`, and `next_cursor` to pass as `cursor`, so findings detected while paging are neither skipped nor repeated. |
| `GET /ops/reconciliation/findings/{id}` | One finding with both sides' amounts, `open_seconds`, its resolution, and `actions`: every resolve and reopen, oldest first. |
| `POST /ops/reconciliation/findings/{id}/resolve` | `{"resolution", "reason"}`: `corrected` (the money was put right), `written_off` (the difference is accepted) or `not_an_error` (the finding is wrong). `409 finding_state` if it is already resolved. |
| `POST /ops/reconciliation/findings/{id}/reopen` | `{"reason"}`: undo a decision; `409 finding_state` if it is open. |

A resolve or reopen is one conditional `UPDATE` (on `resolved_at` being null or not) and an
insert into `reconciliation_finding_actions` (V58) in one transaction, so operators racing on a
finding decide it once and every decision has its operator, reason and request id. The trail is
append-only, and a trigger lets a finding's resolution change but nothing the reconciler wrote,
and refuses deletes. A finding stays resolved when its day is reconciled again: the reconciler
only ever inserts, keyed by the movement.

`OpenFindingGauges` counts, per provider with a report, the open findings and when the oldest was
detected, once every `payflow.reconciliation.findings-sample-interval` (1 min) with one query over
the partial index of open findings, and again at once after a resolve or reopen. Like the
stuck-order gauges, every instance reports the same numbers, a failed count keeps the last one and
the age keeps growing. `payflow_reconciliation_oldest_open_finding_age_seconds` drives
`PayflowReconciliationFindingsOpen`, which warns when a finding has had no decision for 3 days:
long enough for the provider to book a late line or a correction, short enough that a weekly
payout isn't paid out on books nobody checked.

### Events and reconciliation end to end

`EventsEndToEndTest` runs week 10's pieces together on the packaged jar, in a child process with
`relay.mode=wal`, against a Postgres and a Redpanda of its own, in about a minute:

1. **A week replayed into a fresh consumer.** Six real orders run through the saga, and their
   events become the templates for a week: 224 copies under new order and event ids, four every
   three hours from 166 hours ago, plus three older than the replay window. They are written one
   transaction per event, as the service writes them, and the WAL relay publishes them like any
   others (the service can only write events at the present time, and a replay selects by when an
   event was written). An operator asks for the window's start, a minute in, to now, at 400
   events/s; the replay is paused once it has sent 200, holds its cursor while paused, and carries
   on from it when resumed. A consumer group that never read the live stream then reads exactly
   the 1,150 events of the range, each once, each order's in sequence, with the live stream's key,
   value and type plus `replay-id`, and none from outside the window. It takes 4.7-4.9 s, never
   less than the rate allows.
2. **The relay killed mid-batch.** 750 events of 150 orders (each order's spread over five
   rounds) go through and are confirmed. Redpanda is then frozen with `docker pause` and 750 more
   are written; once the server has streamed at least a batch's worth (100) of them to the relay,
   which is waiting for Kafka, and while none of them is confirmed or in Kafka, the process gets
   `SIGKILL`. Redpanda is let go, and the next process takes the lock, finds its slot (no new
   slot, no second drain) and streams from the last confirmed position. Every event arrives;
   nothing confirmed before the kill arrives twice; each order's events, duplicates dropped, are
   in sequence. Only events of the unconfirmed batch can come twice: between 0 and 2 did in six runs,
   the ones the frozen broker had taken off the socket before the kill and appended once thawed.
3. **A mismatch found and resolved.** The provider books the six orders yesterday (the
   simulator's clock is a day behind) and payflow's `captured_at` is moved back a day to match,
   since only a day that has ended is reconciled. Before the second process starts, `settleAs`
   books the first order's capture at 24.00 instead of 25.00. That process reconciles yesterday
   (`settle-after` and `margin` 0 so the test needn't wait) and finds exactly one finding: a
   `mismatched` capture of that order, 2500 against 2400, with the provider's payment id.
   `payflow_reconciliation_open_findings{provider="primary"}` reads 1. An operator resolves it as
   `corrected` with a reason and a request id; the finding shows its one action, the open listing
   is empty, the gauge reads 0, and later rounds leave the day and its finding alone.

At the end every event in the outbox, seeded or not, is checked against its published schema.

## Operator actions

Operators used to fix a stuck order with SQL. The operator API does the same few things through
the fences the saga itself writes under, on the management port only (`127.0.0.1:8081` by
default) and with an operator key of its own:

| Route | What it does |
|---|---|
| `GET /ops/orders/stuck` | Live orders whose current step started at least `older_than` ago (ISO-8601, default `payflow.ops.stuck-after`, `PT15M`) and was tried at least `min_attempts` times (default 0), optionally only in the given `state`s, longest-running first, up to `limit` (default 100, at most 500). |
| `GET /ops/orders/{id}` | One order with the bookkeeping merchants never see: `version`, `attempt`, `step_started_at` and its age, `next_attempt_at`, whether a worker holds it and until when, `correlation_id` and `traceparent`. |
| `POST /ops/orders/{id}/retry` | Makes the order due now with a fresh attempt count and step clock. |
| `POST /ops/orders/{id}/resolve` | Gives up on a forward step and sends the order down its compensation path, with failure code `operator_resolved`. |
| `GET /ops/orders/{id}/actions` | What operators have done to the order, newest first, from the audit table (below). |

Both actions take `{"expected_version": n, "reason": "..."}`. Each one is a single fenced write
that holds only if three things are still true:

- **The order is at `expected_version`.** An operator acts on what they read, and if a worker, a
  merchant's request or another operator changed the order since, the answer is `409
  version_conflict` and nothing is written. Eight operators racing on one version write once.
- **No worker holds a live lease on it.** A step may be talking to a provider right now, and
  an operator has no business second-guessing it: `409 order_leased`, with the time the lease
  runs out. The worker's own writes carry on undisturbed.
- **The action fits the state.** Nothing can be done to a finished order (`409
  not_retryable` or `not_resolvable`).

A lease that ran out belonged to a worker that died or stalled, and the action goes through. A
retry keeps such a lease expired but gives it a new token, as a worker stopping mid-step does
(see "Stopping cleanly"): the stalled worker can no longer write, and the next claim is still told
it is recovering, because the step before may have half happened. A resolve leases the order to
the operator in the same transaction (`OrderRepository.claimForOperator`, the claim's fence for
one row) and applies the move through `OrderTransitions.apply` with that token, releasing it, so
the move writes its outbox event and cancels or schedules hold timers exactly as a step that ran
out of attempts would.

**Retry is always safe.** It changes when the step runs, not what it does: the saga runs the step
it would have run anyway, only now, and a compensation that had backed off to minutes between
tries starts again from the shortest wait. It is the tool for an order waiting on a dependency
that is healthy again.

**Resolve only applies to forward steps.** It moves `PENDING`, `INVENTORY_RESERVED`,
`PAYMENT_AUTHORIZED` or `PAYMENT_CAPTURED` to `state.compensation()`, the same target a step that
ran out of time gets, and compensations look before they act, so a step that half happened is
undone correctly. An order that is already compensating can't be resolved: skipping a
compensation could leave the customer's money captured or the stock held, so the fix is to repair
what it waits on and retry it. The merchant sees `failure.code: operator_resolved` with a fixed
message; the operator's reason never reaches the merchant.

**Every action is on record.** An action that goes through writes, in the transaction that makes
its change, one `operator_actions` row (V43) and one `ops.action_taken` outbox event
(`OperatorActionLog`). The row says who acted (the operator key's name), why (their reason), on
which order and merchant, the version they acted on and the one their write produced, the state
before and after, the request id, and the action's span. Nothing about it can commit on its own:
the transaction that moves the order inserts the row, so if the insert fails the order's change
rolls back with it (a test makes the table's own `CHECK` refuse a reason and finds the order, the
outbox and the table exactly as they were). A refused action writes nothing; it is in the request
log. The table is append-only: a trigger refuses `UPDATE` and `DELETE`, and it has no foreign key
to `orders`, so what was done to an order can outlive the order's row. Each action is a span in the
order's trace, so its log line, its row and its event carry the order's `trace_id`.

The event carries the same facts (`action_id`, `action`, `operator`, `reason`, `order_id`,
`merchant_id`, `expected_version`, `version`, `previous_state`, `state`, `failure_code`,
`request_id`, `occurred_at`). It is a stream of its own, keyed by the action's id at sequence 1, so
it never takes a place in the order's sequence, and the relay sends `ops.*` events to their own
topic, `payflow.ops-events` (`payflow.outbox.ops-topic`, one partition, so actions read in the
order they were relayed), where an audit or SIEM consumer can read them. Nothing that reads the
order stream sees them: the timeline consumer reads only `payflow.order-events`, and webhook fan-out
skips `ops.*` whatever an endpoint's filter says, `*` included, because an operator's reason is
internal.

**Fenced against a live worker, tested with one.** `OperatorFencingTest` runs the real saga worker
over HTTP to the simulators with the provider sitting 1.2 s on each authorization. While the
worker's call is in flight, retry and resolve both get `409 order_leased` and write nothing, not
even an audit row, and the worker completes the order with one authorization and one capture. When
the worker instead stalls past its lease mid-call, a resolve goes through and is audited; the
worker's answer comes back to a refused write, the order stays where the operator put it, and the
compensation finds the authorization the provider did make and voids it.

The stuck query reads only live orders (those with a `next_attempt_at`, the `orders_due` partial
index), so it costs the same however many orders have finished. A manual-capture order parked
until the merchant captures it is waiting, not stuck, and is left out.

Operator keys are `PAYFLOW_OPERATOR_KEYS`, `name:sha256hex` pairs like merchant keys (`payflow
keygen <name>` makes one). They are a list apart: a merchant key never opens the operator API and
an operator key never opens the merchant API. With none configured the operator API answers `403
ops_disabled`. The authenticated operator's name goes into every log line of the request
(`operator`), into the line each action writes with its reason, and into the action's audit row
and event.

The routes live in the management server's own Spring context (`OpsContextConfiguration`, loaded
from `ManagementContextConfiguration.imports`), and the application's component scan leaves their
package out, so they are never mapped on the public port, whatever key is sent; a test asks the
public port for them and gets 404. If the management port were set to the API port there would be
no separate context and no operator API at all.

## Following an order's trace

Every API request is a span in a [W3C Trace Context](https://www.w3.org/TR/trace-context/) trace:
a child of the caller's `traceparent` when it sent a valid one, otherwise the root of a new trace.
An order stores the `traceparent` of the request that created it (`orders.traceparent`, V41), and
everything done for it later joins that trace with a span of its own:

- each pass of the saga worker over the order, and each pass of the refund worker over one of its
  refunds;
- each call those passes make to a provider, which carries the call's `traceparent` header;
- each event in the outbox (`outbox.traceparent`), which the relay sends as a Kafka header of the
  same name, and the consumer's handling of that record.

The ids go into the logging context as `trace_id` and `span_id`, so structured log lines carry them
as fields and plain ones (with `PAYFLOW_LOG_FORMAT` empty) print them after the thread name.
Searching logs for one trace id finds the request, every saga pass, every provider call's
outcome and the consumer's lines for that order, and the provider's own logs can be joined on
the same id.

`TraceContext` is about 150 lines with no library behind it. It reads version `00` exactly and
later versions by their first four fields, refuses upper-case hex, all-zero ids and version `ff`
(any of which starts a new trace rather than failing the request), keeps only the `sampled` and
`random` flags, and always writes version `00`. New traces are marked sampled, since every
operation is logged, and random, since both ids are uniformly random. payflow records no spans of
its own and exports nothing; a span id names a unit of work so that log lines and the systems
payflow calls can be joined and ordered, without an agent or a collector in the process.
`tracestate` is neither read nor sent. Orders and events written before V41 have no stored context
and start a new trace each time they are worked on.

## Dashboards and alerts

`monitoring/` holds what an operator needs to watch payflow: Prometheus alert rules
(`prometheus/alerts.yml`) with promtool unit tests (`prometheus/alerts.test.yml`), a Grafana
dashboard (`grafana/dashboards/payflow.json`) with provisioning for it, and the scrape
configuration of the compose stack's optional `monitoring` profile. The dashboard's rows follow an
order's path: the saga (transitions, stuck orders, step times, orders in flight, retries), the API
(rate by status, p50 and p99, 5xx share), providers (calls in flight, calls held back by bulkheads
and `Retry-After`, unanswered payment calls, routing), events and webhooks, and the database pool
and the JVM. It takes its data source and instances as variables, so it imports into any Grafana.

| Alert | Severity | Fires when |
|---|---|---|
| `PayflowInstanceDown` | critical | an instance has not been scraped for 2 minutes |
| `PayflowOrdersStuck` | warning | any forward state has a stuck order for 5 minutes |
| `PayflowCompensationStuck` | critical | the same for a compensating state: stock or money may be held for nothing |
| `PayflowOutboxBacklog` | warning | the oldest unpublished event is over 2 minutes old for 5 minutes |
| `PayflowApiErrors` | critical | over 2% of `/v1` requests answer 5xx for 5 minutes |
| `PayflowApiLatencyHigh` | warning | the `/v1` p99 is over 250 ms for 10 minutes |
| `PayflowDatabaseConnectionTimeouts` | warning | an instance gave up waiting for a pooled connection in the last 5 minutes |
| `PayflowDatabasePoolSaturated` | warning | threads have queued for a connection for 5 minutes |
| `PayflowProviderBackoff` | warning | a provider's `Retry-After` has held calls back for 10 minutes |
| `PayflowBulkheadSaturated` | warning | a dependency's bulkhead has been full for 15 minutes |
| `PayflowUnknownPaymentOutcomes` | warning | more than 5 calls of one payment operation got no answer in 15 minutes |
| `PayflowRefundsFailed` | warning | a refund, or part of a split refund, failed in the last 15 minutes |
| `PayflowWebhookEndpointDisabled` | info | a merchant's endpoint was disabled in the last 15 minutes |
| `PayflowHeapPressure` | warning | over 85% of the old generation is live after GC for 10 minutes |
| `PayflowReconciliationFindingsOpen` | warning | a provider's oldest open reconciliation finding has been open for over 3 days, for 15 minutes |

**Stuck orders as a metric.** The operator API finds stuck orders, but an alert can't call it,
so every instance counts them: once every `payflow.ops.stuck-sample-interval` (30 s), one
aggregate query over the live-orders index counts, per live state, the orders that
`GET /ops/orders/stuck` lists with its defaults (a step started at least
`payflow.ops.stuck-after` ago, 15 minutes, parked manual-capture orders left out), and the start
of that state's oldest live step. They are `payflow_orders_stuck{state}` and
`payflow_orders_oldest_step_age_seconds{state}`. The scrape reads the last count and never
queries the database. A count that fails keeps the last numbers, and the age keeps growing from
the oldest start last seen, so a database outage doesn't make stuck orders look recovered.
Every instance reports the same database-wide numbers, so the rules take their `max`, not their
sum. A test holds the gauges to the operator API's own listing, state by state, so the alert
leads an operator to exactly the orders the API then shows. The listing's default `older_than`
is `payflow.ops.stuck-after` itself, not a second 15 minutes, so the two still agree when an
operator changes it.

**A first event must be an increase.** `increase()` over a counter that first appears at 1 sees
no increase, so the first failed refund, the first disabled endpoint or the first lost payment
answer would never fire anything. The counters the rules read are registered at zero at startup,
with every tag value they can take.

**Latency buckets.** `http.server.requests` publishes seven fixed buckets (25, 50, 100, 250 and
500 ms, 1 s and 2.5 s) instead of a full histogram: eight series per route and status rather than
about seventy, and enough for the p99 the rule and the dashboard compute.

**Held to the real metrics.** `MonitoringContractTest` starts the application, completes an order
and scrapes it. Every metric a rule reads must be on that scrape, with every label the rule
filters or groups on and every label value it names; a renamed meter or tag fails the build
rather than leaving an alert that can never fire. The dashboard is held to the same names, except
that a panel may show a meter that only appears with its first event (a retry, a rate-limited
request) as long as the source registers a meter of that name. CI's `monitoring` job runs
`promtool check rules`, the rule tests and `promtool check config` with the Prometheus image the
compose profile pins, by digest; the test checks that the two pins agree.

**A runbook entry for every alert.** [docs/runbook.md](runbook.md) has one entry per alert, in
the rules' order: the symptom, PromQL and read-only SQL to look with, the likely causes and the
safe actions, including what not to do (move orders with SQL, resolve a compensation, delete
outbox rows). Each rule's `runbook_url` annotation links to its entry, so the link travels with
the alert into Alertmanager and Grafana, and the promtool tests expect it. The same contract test
holds the runbook to the alerts and to the application: every alert links to an entry by its
anchor and every entry belongs to an alert, in the same order, with all four parts; every PromQL
query passes the dashboard's check against the scrape; and every SQL query is a single `SELECT`
that Postgres plans (`EXPLAIN`) against the migrated schema, so a renamed column breaks the build
rather than the operator's query mid-incident.

The promtool tests give every alert a case that fires, after its `for` and not before, and a near
miss that doesn't: errors from the in-process simulators are not the API's, two instances
reporting the same stuck order count once, a burst of bulkhead rejections or of queued
connections is not saturation, and a failed refund stops firing once the window has passed it.

## Erasing personal data

The only personal data payflow holds is an order's shipping address: a name, two street lines, a
city and a postal code, beside a country. It is stored in two places. One is the order row, which
the saga reads when it books the shipment, encrypted (see
[encrypting personal data at rest](#encrypting-personal-data-at-rest)). The other is the stored answer of each request whose
response showed the order, kept for 24 hours for idempotent replays: the create's `201`, and the
`202` of a cancel, capture or full refund. Events never carry it, so neither do the outbox, the
Kafka topic, the timeline or webhook deliveries. A create's request body is kept only as its
SHA-256, to tell a retry from a different request.

`POST /v1/orders/{id}/redact` erases it from both, in one transaction:

1. The order row is updated with `shipping_address = {"country": ...}`, the sealed copy dropped,
   `redacted_at` set and a new version. The update is conditional (`redacted_at IS NULL` and a finished state), so two
   redactions can't both happen and a refused one writes nothing.
2. Every stored answer of the merchant's that mentions the order's id is locked and parsed, the
   `shipping_address` of the object whose `id` is the order is replaced with the redacted one,
   and the answer is stored again with every other field in its place. A replay of the create
   then answers with the order as it now is; that is the one exception to a replay being the first
   answer byte for byte.
3. `order.redacted` is written to the outbox under the new version, so the merchant's timeline and
   webhooks say it happened, in order with the order's other events.

Only a finished order can be redacted (`COMPLETED`, `PARTIALLY_REFUNDED`, `REFUNDED`, `FAILED`,
`CANCELLED`); anything else is `409 order_not_redactable`, because a live order still needs its
address for the shipment. A finished order is never leased, and no step reads its address again,
so the redaction needs no lease and can't race the saga. Refunds can still run: they lock the
order row (`FOR NO KEY UPDATE`), as the redaction's update does, so the two take turns. If a full
refund commits first, its stored answer, which shows the order, is already there when the
redaction scans for answers and is rewritten; if the redaction commits first, the refund reads the
redacted row. Redacting again answers with the order as it is and writes nothing, with or without
an idempotency key. The database holds the rule as well: `orders_redacted_finished` (V44,
validated by V45) refuses a redacted row in a live state or one whose address has anything but its
country.

`OrderRedactionTest` proves it by scanning the text form of every row of every table, partitions
through their parent, for each original value. Before the redaction the values are found in
`orders` and `idempotency_keys` and nowhere else; afterwards in no table at all, with an endpoint
whose deliveries never get through so they stay pending, and with six redactions racing a full
refund of the same order. Switching off the rewrite of stored answers fails all three tests.

**Logs.** A redaction can't reach a line already written to a log, so the rule for logs is
stronger: no personal value and no key material is ever logged. The whole test suite checks it.
`LogScanListener`, a JUnit Platform listener that every engine's tests run under, tees the test
JVM's standard output and error from the first test to the last (Logback's console appender
writes there, structured or plain) and, at the end, reads every `build/*.log` written meanwhile,
where the tests that start payflow as a child process send its output. Each line goes through
`LogScan`, which looks for two kinds of needle:

- Values: every personal field (name, street lines, city, postal code) of each shipping address
  the tests' HTTP client posts, and of the addresses tests build directly, and the key material
  the suite configures: merchant and operator API keys, the sealing key and the simulator keys.
  Each is matched as written and JSON-escaped, all at once in one pass over the line
  (Aho-Corasick). Values under six characters, such as a five-digit postal code, are left out
  because they turn up by chance.
- Shapes: payflow's own key formats, which catch keys made while the suite runs that no test
  registered: a generated API key (`pf_` and 43 base64url characters), a webhook signing secret
  (`whsec_`), a 32-byte sealing key (43 base64 characters and `=`) and a sealed value
  (`sealed:v1:<key>:<nonce>:<ciphertext>`).

Each finding is recorded with the test that was running and the line, with the value masked. The
listener writes `build/log-scan/<pid>.txt`. The Gradle test task fails if a report lists a
finding, and also if no report was written, so the check can't be switched off by accident.
`LogScanTest` is the negative control: a value logged for real through SLF4J, and one printed to
standard error, are found in the running suite's own output, with the test that logged them.
What the scan doesn't see: lines logged after the last test, when cached Spring contexts close
at JVM exit, and the logs of the database and Kafka containers.

## Archiving finished orders

The saga, the claim and every write work on `orders`, `payments`, `refunds` and
`refund_allocations`, and a finished order never needs them again unless it is refunded or
redacted. So `OrderArchiver` moves an order out once it has been finished, without a refund
running, and unchanged for `payflow.archive.after` (30 days; a refund settling or a redaction
bumps `updated_at`). It moves the order with its tenders, refunds and refund shares to
`orders_archive`, `payments_archive`, `refunds_archive` and `refund_allocations_archive`, and
the live tables stay the size of recent business however long payflow runs.

The archive tables (V46) are made `LIKE` their live twins, with the same columns in the same
order, defaults and CHECK constraints, so a row one table accepted the other accepts too.
`ArchiveSchemaTest` holds every later migration to that. Each has its own keys, unique
constraints and foreign keys among the four, and only the indexes reads need. Two extra checks
refuse a live order or a running refund, and a trigger refuses any update: archived rows are moved
in and out, never changed in place.

A batch is one transaction of four steps:

1. Lock up to 500 due orders, oldest change first, `FOR UPDATE SKIP LOCKED`. The partial index
   `orders_finished_updated` (V47) holds finished orders by `updated_at`, so the pick reads only
   the batch. A refund or redaction holding an order's lock is left alone, and two instances take
   different orders. The lock keeps new refunds out too, because a refund's foreign key needs a
   share lock on its order.
2. Check the locked orders again in a fresh snapshot, keeping only those still finished,
   unchanged and without a running refund. The first statement's snapshot can predate a refund
   that committed just before the lock was taken.
3. Copy the orders, tenders, refunds and shares in one statement (data-modifying CTEs; the
   foreign keys are checked at its end).
4. Delete them from the live tables in another.

`archiveBatch` moves one batch and `round` repeats until a batch comes back short, at most
`batches-per-round` (100) times a minute. `payflow_archive_orders_total` counts what moved.

**Reading through.** Every lookup an API answer is built from reads both tables in one
statement: an order by id, for a merchant or by reference, its tenders, its refunds and their
shares, and each order's newest refunds for the summary. One statement has one snapshot, and a
move is one transaction, so a statement finds an order in exactly one table even while it is
being moved. The listing runs its conditions on each table, each a backward range scan of its
own `(merchant_id, created_at, id)` index that stops after `limit` rows, then keeps the first
`limit` of the two. A page never reads more than twice its size, and cursors work unchanged
because an order's key doesn't change when it moves. The saga's own reads (tenders of claimed
orders) stay on the live tables and pay nothing for the archive.

**Writing an archived order.** A refund or a redaction needs the order in the live tables, where
the refund triggers, the tender writes and the saga's code all work. `OrderRepository.restore`
moves it back in the same transaction as the write: it locks the archive row, copies the four
kinds of row back and deletes them from the archive. Two refunds racing on an archived order queue
on that lock. The second finds the archive row gone, reads the live order and runs like a refund
of a live order. Two insert triggers would otherwise rewrite a returning order: one starts its
`previous_state` over and the other adds a pending tender. The restoring transaction sets
`payflow.archive` to `restore:<order id>` (transaction-local), and both triggers leave exactly
that order alone. A refusal still commits the move back, as the idempotency filter commits the
refusal, and the archiver moves the order out again once it is due. A redaction of an order
already redacted doesn't move it at all.

**References.** The unique index on `(merchant_id, merchant_reference)` can't see across two
tables. A create with a reference therefore takes a transaction-scoped advisory lock on a hash of
the merchant and reference, then inserts only if the archive doesn't hold that reference. The
check runs in a statement whose snapshot starts after the lock is held. The archiver takes the
same lock for each order with a reference it moves, with `pg_try_advisory_xact_lock`, and skips
the order if the lock is busy. So a create either waits for a move in progress and then sees the
moved order, or keeps the archiver off that order until it commits. Moving an order back needs no
lock: in every snapshot the order is in one table or the other, and the create's check or the
unique index sees it there.

## Encrypting personal data at rest

An order's shipping address is the one piece of personal data payflow keeps for weeks, so it is
encrypted on the row. `security.FieldCipher` turns one field into text a column stores,
`sealed:v1:<key id>:<nonce>:<ciphertext>`, with `SecretBox`'s AES-256-GCM under
`PAYFLOW_SECRET_KEYS`: a fresh random 96-bit nonce per value, a 128-bit tag, and the field, the
merchant and the order id bound in as associated data. A sealed address copied into another
order's row, or into another field, fails to open instead of being read as that order's. Stored
idempotent answers that carry a webhook secret use the same text form.

`OrderRepository.insert` writes the whole address, sealed, to `shipping_address_sealed` (V48)
and only `{"country": ...}` to `shipping_address`; every read goes through `map`, which opens
it, so the API, the saga's shipment step and archived orders see the address as before. The
database holds the rule: `orders_address_sealed` (V48, validated by V49) refuses a sealed
address beside anything but the country, or on a redacted order, and a redaction drops the sealed
copy in the same statement that keeps the country. Webhook signing secrets were already sealed
in their own columns (key id, nonce, ciphertext) the same way.

Opening costs about 3.7 µs and sealing 3.3 µs per address on the development container (a
million of each, after warm-up), so a 100-order page adds under half a millisecond. The stored
value is 193 bytes for a 106-byte address.

**Rotation.** Each value names the key that sealed it. To rotate: deploy `old,new` everywhere so
every instance can open `new`; then `new,old`, so new values are sealed with `new`;
`FieldReencryptor` then reseals the rest, and `payflow_reencrypt_pending` reaching 0 (logged
once) says `old` can go, a day after it stopped sealing, once the stored idempotent answers it
sealed have expired. No request fails at any step, because every instance opens every value
throughout. While the second deploy rolls out, an instance still on `old,new` may reseal a few
values back to `old`; the last instance to switch reseals them forward.

**The re-encryption job.** Once a minute (`PAYFLOW_REENCRYPT_ENABLED`) each instance works three
stores in batches of 500, one transaction each: live orders, archived orders, and webhook
endpoints' current and previous secrets. A batch locks rows whose value a retired key sealed
(any key in the list but the first), `FOR NO KEY UPDATE SKIP LOCKED`, opens each value, seals it
again under the first key with a fresh nonce, and writes it back without touching the version,
`updated_at` or anything else: the order itself hasn't changed, so it neither moves in the
archiver's queue nor gets an event. A leased order, a refund, a redaction or the archiver holding
a row leaves it for the next pass, and two instances take different rows. Addresses stored before
encryption (and while `PAYFLOW_SEAL_ADDRESSES` was false) are found the same way and sealed for
the first time. Archived rows still refuse every update but this one: V48 replaces the
`orders_archive` trigger with one that lets through a change to these two columns alone. A value
that doesn't open is logged with its row id, counted in `payflow_reencrypt_failures_total` and
skipped for the rest of the pass, so one damaged row can't stall the others.

The lookup is cheap when there is nothing to do: V50's partial indexes `orders_address_key` and
`orders_archive_address_key` hold the key id (`split_part(shipping_address_sealed, ':', 3)`, NULL
for an unsealed address) of every order not redacted, so a pass after a finished rotation is a
few empty index probes however many orders there are. `FieldEncryptionTest` checks the plan.

**Rolling upgrades.** A version without this change reads only `shipping_address`, and would
ship an order sealed by a newer instance to an address with nothing but its country. Upgrading
from such a version therefore takes two steps: roll out with `PAYFLOW_SEAL_ADDRESSES=false`
(the new instances read both forms and write the old one), then turn it on; the job then seals
what was written in the clear.

`FieldEncryptionTest` covers it: no name, street, city or postal code in any column of `orders`
or `orders_archive`; addresses read back whole, live and archived; a sealed value copied to
another order doesn't open; the database refuses a sealed address beside a full one; and a
rotation from `test1` to `test2,test1` reseals two live orders, an order stored in the clear, an
archived order and an endpoint's two secrets in batches of two, after which a ring of `test2`
alone reads every order and signs with the same secrets. A value that doesn't open is skipped and
counted while the rest move, and an archived row accepts resealing and nothing else.

`KeyRotationTest` runs a rotation the way it fails. Two instances on overlapping rings
(`test1,test2` and `test2,test1`) read every value the other wrote, while a ring of `test1`
alone can't read what `test2` sealed: the reason the first deploy comes first. Then, mid-run,
both instances write, read and touch orders while the archiver moves finished ones and
redactions empty them, and both instances' jobs run at once, each resealing toward its own key,
so values ping-pong between the keys until the first instance is redeployed. No read or
signature fails, every redaction holds, a touched order's version moves by its touches alone,
and one pass after that leaves nothing under `test1`. A value sealed by a key that isn't
configured, one with a flipped ciphertext bit, one relabelled with the other configured key's id
and a tampered webhook secret each fail to open, with messages that name a key id but carry no
key, ciphertext or address. The job reseals around them, counts the tampered ones it tries
(values under a key it doesn't know are not its to touch, and the pending count leaves them
out), and once the missing key is configured again as a retired key, that value reads and moves
on. Nothing ever opens the tampered ones. A negative control that lets the job bump an order's
version fails the test. `WebhookDispatcherTest` covers the same two failures at send time: a
secret that doesn't open sends nothing, records why on the attempt without counting against
the endpoint, and waits; an instance whose ring has the key sends it, signed with the original
secret, and the tampered one never goes out.

**End to end.** `examples/key-rotation.py` does all of it at once on the compose stack's two
instances, with a 30 s archive delay and a 5 s re-encryption pass
(`examples/key-rotation.compose.yml`). It seeds 2,000 orders with an address each and six orders
of one customer (completed, partly refunded, fully refunded, declined), waits until all 2,006
are archived, and records their books: each order as the API shows it without its address, and
its operations at the fake providers. Then, under load (orders created on both instances at 40 a
second, and seeded orders read back with their addresses checked), it replaces `acme`'s API key
through the operator API, waits one reload, moves the load to the new key and revokes the old
one; redeploys both instances in turn with `old,new`; redacts the customer's six archived orders;
redeploys with `new,old`, waits until nothing in either orders table or the webhook secrets is
under `old`, and redeploys with `new` alone. A request that finds its instance restarting goes to
the other one with the same idempotency key. The run on 25 Dec 2026:

- 100 s of load, with six redeploys. Each instance was ready 7-10 s after its new container started. 13,897 requests were
  answered and none failed: no 401 for either key, no 5xx, and no read that didn't return its
  address (or, once redacted, only its country). 3,063 orders were created; 1,453 retries went
  to the other instance while one restarted; 576 were rate limited and sent again.
- Both instances refused the revoked key 6 s after the revocation (one reload).
- 13 s after the second redeploy nothing was sealed with the old key. 952 live and 31,935
  archived addresses (the stack had kept every earlier run's orders) and the endpoint's secret
  were under the new key, and `payflow_reencrypt_pending` read 0 on both instances.
  Only stored answers of endpoint creates still hold the old key. They expire in 24 hours, which
  is why the old key goes a day after it stopped sealing.
- The books didn't move. All 2,006 seeded orders read the same on both instances except the
  customer's addresses: 20,126,732 captured and 2,900 refunded (minor units), the same tenders,
  refunds, shipments and states, and the same operations at the providers. Every order created
  under load completed with one authorization and one capture for its amount.
- The six redactions took 659 ms. Afterwards none of the customer's five values was in a
  data-only `pg_dump` of the whole database (366 MB), in the 3,493 log lines of the five
  containers, in any message on the broker or in any webhook delivery. Before the redaction the
  dump held them in `idempotency_keys` (the orders hold them sealed), so the scan can see them.
  No key the run used or made appears in any log.
- The endpoint got 12,696 deliveries, six of them `order.redacted`. Every one verified with
  the secret the endpoint was created with, and the last arrived 79 s after the load stopped.

Two negative controls, each run once:
- **No overlap.** Redeploying straight to `new,old` without the `old,new` step fails the run on
  the first read the new instance can't open (500). Meanwhile, the instance that couldn't open
  the endpoint's secret sent no webhooks.
- **One order left unredacted.** Its address is still there on both instances, and the run
  fails on it.

An instance missing a key some value was sealed with shows the same way in production: its
reads fail as `500 internal`, which `PayflowApiErrors` alerts on once they pass 2% of requests, and its webhook attempts record
`secret: ...`. That is why no separate alert counts such values.

## Idempotency keys

Every POST under `/v1` needs an `Idempotency-Key`. The rules are Stripe's: the same key and the
same request replays the stored status and body, errors included, with `Idempotent-Replayed:
true`; the same key with a different method, path or body is `422 idempotency_key_reused`; the
same key while the first request is still running is `409 idempotency_key_in_use`. Keys are per
merchant and kept for 24 hours. Bodies are compared as canonical JSON (sorted keys, no
whitespace), so a client that reorders fields on retry still matches.

The implementation follows Brandur Leach's
[*Implementing Stripe-like Idempotency Keys in Postgres*](https://brandur.org/idempotency-keys).
A filter claims the key with an `INSERT ... ON CONFLICT DO NOTHING`, committed on its own so
concurrent requests see it, then runs the whole request in one transaction and stores the
response in that same transaction. The order and its stored response therefore commit together or
not at all. A refused request (400, 404, 409) writes nothing but its stored response, which is
committed; the service methods are marked so that a refusal doesn't mark the shared transaction
rollback-only. A 5xx rolls everything back and deletes the claim, so the retry runs fresh; this
differs from Stripe, which replays 500s, and is safe here because the rollback guarantees nothing
happened. A claim whose request died holds a lock for 60 s, after which another request with the
same key takes it over; its work had rolled back with it, so starting over is safe.

The database can also go away after the key is claimed: the request's transaction gets no
connection in time, or its commit loses the connection. The answer is then `503 unavailable`,
"retry with the same key", never the request's own answer. Either nothing committed, and the retry
runs the request, or the work and its stored answer committed together, and the retry replays it.
Releasing the claim needs the database too; if that fails, the claim's lock runs out after 60 s
and until then a retry is told `409 idempotency_key_in_use`, which a client retries as well. A
read whose transaction can't get a connection is a 503 in the same way (#92).

A replay is the first answer byte for byte (except once the order it shows was redacted, see
[erasing personal data](#erasing-personal-data)), so a replayed error carries the first request's
`request_id` in its body; the `X-Request-Id` header is always the current request's. An answer
that carries a secret shown once (a new webhook endpoint's) is stored sealed, see
[the signing secret](#the-signing-secret); `PAYFLOW_SECRET_KEYS` must therefore keep a retired
key for at least the 24 hours a key is kept, or a replay of an answer sealed with it is a `500`.

## Errors

Every error, from a filter or from a controller, is
`{"error":{"code","message","request_id"}}`, and the code comes from one enum, `ApiError`, which
pairs each code with its status. A filter or handler can't invent a code: it has to name one of
twenty. The exception handler sets the content type rather than negotiating it, so even a 406
for an `Accept` that rules out JSON gets the JSON body.

openapi.yaml lists, on every error response, the codes it can carry (`x-error-codes`), and the
six that can happen on any request (unknown path, wrong method, unacceptable `Accept`, rate
limited, internal error, database unreachable) once at the top, with the rate limit headers every
authenticated response carries (`x-headers`). `OpenApiContractTest` holds the two to each other
in both directions: the codes in the spec are exactly `ApiError`'s, each under the status
`ApiError` gives it; every (operation, status, code) the spec documents is produced by a real
request; and every response a request produces is documented, with a body that validates and the
headers the spec promises (`X-Request-Id` everywhere, `Location` on a 201, `WWW-Authenticate` on
a 401, `Idempotent-Replayed` only where a stored answer can be replayed). Adding a code or a
response without the other fails the build.

## What fails, and what happens next

| Failure | Effect | Recovery |
|---|---|---|
| Provider returns 503 or refuses connections | Step retries with backoff | Automatic; after 8 attempts or 2 min the order is compensated |
| Provider answers 429 or 503 with `Retry-After` | No call is sent to it from that instance for the time asked (50 ms to 60 s); its steps are deferred, spending no attempt | Automatic when the pause ends; other dependencies are unaffected; a forward step still paused after 2 min is compensated |
| Provider slow, its bulkhead full | Calls over `max-concurrent-calls` are not sent; the step is deferred for about one average call, spending no attempt | Automatic as calls finish; other dependencies are unaffected; a forward step still blocked after 2 min is compensated |
| Provider applies a call and the answer is lost | Step retries after at least 2 s | Lookup by reference finds the result; no second charge |
| Card declined, out of stock, address refused | Step fails | Compensation from that step; order ends `FAILED` with the reason |
| Compensation keeps failing | Order stays in the compensating state | Retries forever, capped at 30 s apart; error log after 10 attempts |
| Provider refuses a refund | Refund ends `FAILED` with the reason; the order is unchanged | Its share of the capture is free for another refund; error log |
| Refund answer lost, or payflow killed mid-refund | Refund stays `PENDING` | The next attempt finds the provider's refund by the row's id; no second refund |
| Restock answer lost after a line refund | Refund stays `PENDING`; the money is back | The next attempt finds the provider's refund, and the restock replays by the refund's id; stock comes back once |
| Inventory refuses a restock | Refund stays `PENDING`; error log | Retries until the inventory system accepts it; the money is never refunded twice |
| payflow killed mid-step | Lease left behind | Lease expires (30 s); the next worker resumes and looks before acting |
| payflow stopped with `SIGTERM` | Running steps finish for up to 5 s; leases are handed back | Next instance claims on its first poll; a step cut off at the deadline resumes and looks before acting |
| payflow killed mid-fire of a timer | The fire's transaction rolls back; the timer stays, leased | Lease expires (30 s); the next instance fires it once |
| A manual-capture order is not captured before its authorization expires | The waiting step reaches its deadline | Fails as `authorization_expired`; the authorization is voided and the stock released |
| An unpaid order outlives its reservation or payment window | Its timer fires and flags a cancel (`cancel_reason`) | Compensation as for a merchant's cancel; the order ends `CANCELLED` with its stock released and any authorization voided |
| The issuer drops an authorization before its advertised expiry | The capture or extension is refused with `authorization_expired` | The order fails with that code into the reversal; nothing was taken and the stock is released |
| A timer's handler throws | Its writes roll back; error recorded on the timer | Retried with backoff forever, capped at 30 s apart; error log after 10 attempts |
| Two workers think they own an order | The stale one's writes are fenced out | Compare-and-set on lease token and state |
| Kafka down | Events wait in the outbox | Relay retries; backlog gauge rises; API and saga unaffected |
| Relay dies after sending, before commit | Events sent again | Consumers deduplicate by event id |
| Malformed event on the topic | Moved to the dead-letter topic | Consumer continues |
| Merchant's webhook endpoint down, slow or answering non-2xx | Attempt logged; that order's later events wait for that endpoint | Retried with backoff for 3 days, then given up; other orders and endpoints carry on |
| Merchant's webhook endpoint failing for 3 days | Endpoint disabled (`disabled_reason: failing`) | One final `webhook_endpoint.disabled` notice to it and to the merchant's endpoints that subscribe; its deliveries wait until the merchant enables it again |
| payflow killed mid-webhook | Delivery lease left behind | Lease expires (60 s); the next instance sends it again, and the receiver deduplicates by event id |
| Postgres down or not answering | API requests get 503 `unavailable` (a POST before doing anything, or rolled back if the connection drops mid-request); readiness answers 503 within a few seconds (`DatabaseHealth` waits at most 5 s to borrow a connection and gives it 2 s to answer); workers and relay log and keep polling | Resumes when Postgres returns; nothing is held in memory |
| Client retries a POST | Replay of the first response | Idempotency key |
| Wrong credentials for a provider | Retried as transient, error logged | Fix configuration; orders resume |

### Outages under load

`DependencyOutageTest` checks the two infrastructure rows of the table above under load. The
packaged jar runs on a Postgres and a Redpanda of its own while a client places 25 orders a second.
A tenth of them are declined, a tenth can't be shipped, a tenth are cancelled straight away and a
tenth are refunded once complete. The provider takes 100 ms over every authorization and capture.
Postgres and then Redpanda are frozen with `docker pause` for 30 s each. A frozen server keeps its
sockets open and silent, so a call waits rather than failing fast, which is harder on the client
than a server that refuses connections.

- **Database frozen.** Readiness answers 503. Order requests that can't borrow a connection within
  the pool's 5 s answer 503 `unavailable`, and the client sends them again under the same key.
  Requests that already held a connection wait for the database and finish once it returns.
  Readiness was back 0.2 s and 1.8 s after the unpause in two runs.
- **Broker frozen.** Readiness stays 200 and every order is accepted. In two runs the saga completed
  956 and 947 orders during the 30 s while 7,716 and 7,646 events queued in the outbox, and the
  relay drained them once the broker returned.

Afterwards, every one of about 1,800 orders exists once and has settled where its kind says. The
provider's, inventory's and shipping's own books agree with each order's state. The timeline holds
exactly each order's outbox events, once each, in order and under the same sequence numbers. The run
takes about 3.5 minutes and is part of `./gradlew check`.

### A stuck order, end to end

`StuckOrderEndToEndTest` walks an operator's whole loop against the packaged jar, on a Postgres and
a Redpanda of its own so the stuck-order count is only its order. A Prometheus container, the image
CI runs promtool from, loads `monitoring/prometheus/alerts.yml` unchanged and the compose
profile's `payflow` job, with its intervals cut to a second and the test's host as the target.

1. **Stuck.** The provider answers every authorization with a 503, so the order holds its stock
   in `INVENTORY_RESERVED` and keeps retrying. `payflow.ops.stuck-after` is 5 s, and the saga's
   attempt and time budgets are raised so it does not compensate by itself first.
2. **Alert.** `PayflowOrdersStuck` comes up for `state="INVENTORY_RESERVED"`. Its 5-minute hold is
   the promtool tests' business; this test takes the alert while it is pending, with the same
   labels and annotations it fires with.
3. **Find.** The alert's `runbook_url` names the runbook entry, and its description's
   `GET /ops/orders/stuck?state=INVENTORY_RESERVED` lists exactly this order, with its attempts,
   step age and `traceparent`.
4. **Resolve.** The operator reads the version and resolves with a reason. A worker may be mid-step,
   so the API can answer `409 order_leased` or `409 version_conflict`; the operator reads again and
   acts on what is there now, as the runbook says. The order goes to `REVERSING_PAYMENT`, which asks
   the provider whether any authorization half happened, then releases the stock and ends `FAILED`
   with `failure.code` `operator_resolved`, without the operator's reason. Inventory has its stock
   back, the provider holds nothing for the order, and the alert clears.
5. **Follow the trace.** The order's trace is the merchant's own (its `traceparent` was sent with
   the order). Its log lines hold the request, the retries naming the provider's 503, the
   operator's resolve with its reason, logged in the span the audit row records, the compensation's
   transitions, and the consumer's line for each of the five order events. Every outbox event,
   `ops.action_taken` included, is in the same trace, and no other order's work is.

Writing it found one disagreement: the listing defaulted `older_than` to a fixed 15 minutes while
the gauge used `payflow.ops.stuck-after`, so an operator who changed the setting got an alert whose
listing came back empty. The listing now defaults to the setting. The test takes about 30 s and is
part of `./gradlew check`.

## Limits

| Limit | Value | Where |
|---|---|---|
| Request body | 64 KiB, checked before buffering | `BodyLimitFilter.MAX_BODY_BYTES` |
| Provider response body | 1 MiB; larger counts as an unknown outcome | `HttpDependency.MAX_RESPONSE_BYTES` |
| Lines per order | 1-50 | `CreateOrderRequest` |
| Quantity per line | 1-1,000 | `CreateOrderRequest` |
| Unit amount and order total | 1-99,999,999 minor units | `Money.MAX_MINOR_UNITS` |
| Name, address lines / city / postal code / SKU | 200 / 100 / 20 / 64 characters | `CreateOrderRequest` |
| `merchant_reference` | 1-128 printable ASCII, no spaces; unique per merchant | `CreateOrderRequest`, `orders_merchant_reference_format` |
| `Idempotency-Key` | 1-255 printable ASCII, no spaces | `IdempotencyFilter` |
| Orders per listing page | 1-100, default 20 | `OrderListRequest` |
| Listing cursor secret | at least 32 characters each | `payflow.cursor-secrets`, `ListCursors` |
| Webhook endpoints per merchant | 16 | `WebhookEndpointService.MAX_ENDPOINTS` |
| Webhook endpoint URL / description / event types | 2,048 / 256 characters / 1-32 | `WebhookUrls`, `WebhookEndpointService`, `WebhookEvents` |
| Webhook attempt: whole / connect / head / body kept | 10 s / 3 s / 16 KiB / 1 KiB | `payflow.webhooks.*`, `SafeHttpSender` |
| Webhook retries | full jitter from 5 s, capped at 1 h, for 3 days after the event or its replay | `payflow.webhooks.retry-*` |
| Webhook deliveries per replay | 1,000 | `WebhookDeliveryLog.MAX_REPLAY` |
| Webhook secrets signing at once / previous secret kept | 2 / default 1 day, 0-7 days | `WebhookEndpointService` |
| Webhook endpoint disabled after failing for | 3 days (1 h to 30 d) | `payflow.webhooks.disable-after` |
| Webhook delivery log page | 1-100, default 20 | `WebhookDeliveryListRequest` |
| Webhook attempts in flight per instance: all / per endpoint | 64 / 8 | `payflow.webhooks.concurrency`, `per-endpoint` |
| Webhook lease / shutdown grace | 60 s / 3 s | `payflow.webhooks.lease`, `shutdown-grace` |
| Secret sealing keys | 32 bytes each, ids of 1-32 `a-z 0-9 _ -` | `payflow.secret-keys`, `SecretBox` |
| Idempotency lock timeout / retention | 60 s / 24 h | `payflow.idempotency.*` |
| API requests per merchant per instance | bursts of 50, refilling at 50 a second; 0.001-1,000,000 a second, bursts of 1-1,000,000 | `payflow.rate-limit.*`, `RateLimiter` |
| `X-Request-Id` accepted | 1-64 of `A-Z a-z 0-9 . _ -`, else replaced | `RequestIds` |
| API key length | 256 characters | `ApiKeys` |
| Merchant id | 1-64 of `a-z 0-9 _ -` | `ApiKeys`, `orders_merchant_format`, `api_keys_merchant_format` |
| API key label | 1-100 characters | `ApiKeyStore`, `api_keys_label_length` |
| API keys listed at once | 500 | `ApiKeyStore.MAX_LISTED` |
| Refunds of an order | add up to at most the capture, and at most each line's quantity | `refunds_within_order` trigger, `RefundService` |
| A refund's shares | at most one per tender, adding up to the refund; a tender's shares at most what it captured | `refund_allocations_within_refund` trigger, `AllocationPolicy` |
| Refund amount / lines per refund / quantity per line | 1-99,999,999 minor units / 1-50 / 1-1,000 | `CreateRefundRequest` |
| Refunds claimed per poll and in flight | 64 | `payflow.saga.batch-size` |
| Saga lease | 30 s | `payflow.saga.lease` |
| Timers claimed per poll / fired at once | 256 / 8 | `payflow.timers.batch-size`, `concurrency` |
| Timer lease / retry backoff / shutdown grace | 30 s / 200 ms to 30 s, full jitter / 5 s | `payflow.timers.*` |
| Timer kind | 1-63 of `a-z 0-9 _ .`, starting with a letter | `TimerHandlers.KIND`, `timers_kind_format` |
| Reservation window / payment window | 15 min / 1 h, each 1 s to 31 days | `payflow.holds.reservation-window`, `payment-window` |
| Authorization lifetime | 7 days, 1 s to 31 days | `payflow.holds.authorization-lifetime` |
| Re-authorization lead | 1 day before the authorization lapses, once per order; 0 is off, and it must be shorter than the lifetime | `payflow.holds.reauthorize-before` |
| Wait for in-flight steps at shutdown | 5 s | `payflow.saga.shutdown-grace` |
| Orders claimed per poll / in flight | 64 / 256 | `payflow.saga.batch-size`, `max-in-flight` |
| One merchant's orders in flight | a sixteenth of `max-in-flight` (16), 1 to `max-in-flight` | `payflow.saga.merchant-max-in-flight` |
| Backoff | 200 ms base, 30 s cap, full jitter | `payflow.saga.backoff-*` |
| Forward step limit | 8 attempts or 2 min | `payflow.saga.max-attempts`, `step-timeout` |
| Delay before resolving an unknown outcome | 2 s | `payflow.saga.unknown-outcome-delay` |
| Dependency connect / read timeout | 500 ms / 2 s | `payflow.dependencies.*` |
| Dependency calls in flight per instance / shortest busy delay | 128 each, 1-10,000 / 50 ms, 1 ms-10 s, growing to the average call | `payflow.dependencies.*.max-concurrent-calls`, `busy-retry-delay` |
| Longest pause a dependency's `Retry-After` can ask for | 60 s, 1 s-1 h | `payflow.dependencies.*.max-retry-after` |
| Routing rules / rule id | 100 / 1-64 of `a-z 0-9 _ -`, starting with a letter | `Router.MAX_RULES`, `payments_routing_rule_format` |
| Outbox batch / send timeout / retention | 100 orders / 10 s / 7 days | `payflow.outbox.*` |
| Outbox partitions ahead / lock wait | 3 days / 200 ms | `payflow.outbox.partitions-ahead`, `partition-lock-timeout` |
| Inbox retention | 14 days | `TimelineProjection.INBOX_RETENTION` |
| Events returned per timeline | 1,000 | `TimelineProjection.forOrder` |
| Refunds shown on an order | the 10 newest, with `has_more` | `RefundSummary.RECENT` |
| Consumer session timeout | 10 s | `spring.kafka.consumer.properties` |
| Database pool | 20 connections | `PAYFLOW_DB_POOL` |

## Security

[threat-model.md](threat-model.md) lists the assets, the boundaries, each threat with the control
below that answers it, and the tests that hold each control; `ThreatModelTest` keeps the table to
tests that exist.

### Authentication

Merchants authenticate with `Authorization: Bearer <key>`. Keys are 32 random
bytes (`pf_` plus base64url) and payflow holds only their SHA-256, so a leaked config or database
dump has no usable keys. SHA-256 instead of a password hash such as bcrypt: the keys have 256 bits
of entropy, so there is nothing to brute-force, and a slow hash on every request would cost CPU
for nothing.

#### Keys in the database

Merchant keys live in `api_keys` (V51): the merchant, the 32-byte hash (unique), for a key made
by payflow its first seven characters as a `prefix` to tell keys apart, an optional label, who
created it and when, who revoked it and when, and `last_used_at`. Rows are never deleted: a
trigger refuses `DELETE`, un-revoking, and every update but revoking a live key once and moving
`last_used_at`, so the table is also the record of every key a merchant ever had.

`PAYFLOW_API_KEYS` (`merchant:hash` pairs, as before) seeds the table. Every start inserts each
pair `ON CONFLICT (key_hash) DO NOTHING` in one transaction, so instances starting together
import a key once, and a key already there, revoked or not, stays as it is: revoking a key that
is still in the variable is not undone by the next restart. A hash the table holds for another
merchant fails the start, since one of the two must be a mistake. The import is what makes the
move safe during a rolling upgrade: old instances read the variable, new ones the table seeded
from the same variable, and both accept the same keys. A start with no live key fails unless
`PAYFLOW_OPERATOR_KEYS` is set, because otherwise nothing could ever authenticate.

Operators create and revoke keys through the operator API (`OpsApiKeyController`, on the
management port, behind an operator key). A new key is generated on the server and returned once,
with `Cache-Control: no-store`; only its hash is stored, and neither appears in any later read.
Operator keys themselves stay in `PAYFLOW_OPERATOR_KEYS`: they open the means to make merchant
keys, so they are not stored where the API they protect can change them.

#### Checking a key

`MerchantKeys` keeps every live key's id, merchant and hash in memory and reloads them every
`payflow.api-key-cache.ttl` (5 s) on a thread of its own (`MerchantKeysRefresher`), not on a
request. A presented key is hashed once and compared with every live hash using
`MessageDigest.isEqual`, without stopping at a match, so the timing reveals neither which
merchant matched nor how much of a hash did. An unknown key is answered from memory: random keys
can't be used to load the database, which is why a miss doesn't fall back to a query. The price
is that a key created or revoked on another instance counts here only after the next reload; the
instance that served the operator's request reloads before answering, so the operator's own next
request sees the change. If a reload fails, the keys loaded last stay in use, the failure is
counted (`payflow_apikeys_refresh_failures_total`) and logged once per outage: a database outage
already fails what needs the database, and authentication should not add to it.

A use is noted in memory, as a volatile write at most once a second per key. The reload writes
`last_used_at` for the keys used since their last write, at most once per
`payflow.api-key-cache.last-used-every` (a minute) each, in one `UPDATE ... FROM unnest(...)`
that only moves the time forward, so instances with skewed clocks can't move it back. A busy key
costs one row update a minute per instance rather than one per request. The last uses are written
once more on shutdown.

Rotation without failed requests: create the merchant's new key, let the merchant deploy it, then
revoke the old one. Both keys work in between, and requests made with the old key stop within the
TTL of the revocation.

`MerchantKeysTest` holds that under load: four threads check both keys on two instances, one
where the key is made and revoked (which reloads at once, as the operator API does) and one
refreshing on its own every 10 ms. No check with the new key fails once an instance has loaded
it, the old key never fails before it is revoked, it stops on the revoking instance as soon as the
revocation returns and on the other within one reload, and an instance that has refused it never
accepts it again. A negative control that keeps revoked keys across a reload fails it.

### Rate limits

`RateLimitFilter` runs right after authentication, so it knows the merchant, and before the body
is read or an idempotency key claimed, so a refused request costs a hash and a compare-and-set
and leaves nothing behind. The refusal's body is written from bytes prepared at startup, with its
length set, rather than through Jackson, and the per-merchant counter is cached: a merchant far
over its limit sends many refused requests for every admitted one. Measured, a refusal costs
payflow 160-190 µs of CPU against 2.6-4.4 ms for a created order; most of what is left is the HTTP
exchange itself ([week7-noisy-sized.md](../bench/results/week7-noisy-sized.md)). Each merchant has a token bucket (`RateLimiter`): `burst` tokens when
full, refilling at `rate` a second, one token per request. It is kept as the generic cell rate
algorithm, which is the same bucket written as one number: the instant the bucket would be empty
if nothing else arrived. A request moves that instant one interval (`1/rate`) later with a
compare-and-set, unless that would put it more than `burst` intervals ahead of now, in which case
the request is refused and the overshoot is its `Retry-After`. There is no refill thread and no
lock, the state is eight bytes per merchant, and the merchants are bounded by the configured keys,
so the metric's `merchant` tag is too. Time is `System.nanoTime`, so a wall clock step neither
fills nor drains a bucket.

Every request that passes authentication gets `RateLimit-Limit` (the bucket size),
`RateLimit-Remaining` and `RateLimit-Reset` (seconds until full), in the three-header form of the
IETF RateLimit header draft. A refusal is `429 rate_limited` with `Retry-After` in whole seconds,
rounded up, and counts in `payflow.api.rate_limited` by merchant.

A refused request never reaches the idempotency filter, so its key stays free and the same
request can be sent again once the wait is over. For the same reason, replaying an answer that was
already stored is a request like any other: it takes a token, and it is refused when none is left.
`RateLimitApiTest` checks all of this through the whole stack on a hand-moved nanosecond clock.

The buckets are per instance and in memory. n instances behind a balancer give a merchant up to
n times its limit, and a restart refills its buckets. That is the price of a check that costs no
round trip: the limit is there to keep one merchant from crowding out the others on an instance,
which is what an instance-local bucket does, not to meter a contract. The defaults (50 a second,
bursts of 50) are sized to the instance: a 4-vCPU instance completes about 190 orders a second, so
one merchant at its limit takes about a quarter and cannot crowd out the rest. They were 200 and
400 until the noisy-neighbour benchmark showed one merchant inside that limit saturating the
instance. An instance that serves a single merchant should raise them to what it can run; `payflow.rate-limit.merchants.<id>` sets a merchant's own, and naming a merchant that
has never had a key fails at startup (a revoked key still counts, so revoking doesn't break a
restart). Tests run with the default out of the way and a merchant `tight` at one
request per 1,000 s, so `OpenApiContractTest` sees a real 429 on any route, its headers against the
spec, and that it left no order and no idempotency key.

### Authorization

Every query on orders, idempotency keys, webhook endpoints and the timeline includes
the merchant id. Another merchant's order or endpoint is a 404, indistinguishable from a missing
one; `OrderApiTest` and `WebhookEndpointApiTest` check every endpoint.

### Input

Bean Validation on every field, and the same rules again in the database for the ones
that matter (state, amount, currency format, merchant format, merchant reference format). JSON is read strictly: unknown
fields, strings where numbers belong (`"2"`), numbers or booleans where strings belong (`"sku":
123`), decimals where integers belong and numbers that overflow are all 400s. Provider responses
are read by a separate tolerant mapper that ignores unknown fields and accepts a number as a
string. The total is computed on the server. Free text may contain markup, which
is stored and returned as data inside JSON and never rendered; control characters are refused.
Bodies are capped before they are buffered, including chunked ones.

Four jqwik fuzz properties hold the parsers a caller reaches to these rules.
`RequestFuzzProperties` sends mutated bodies, headers, query strings and path ids over real HTTP
and requires a documented answer every time: below 500, an `ApiError` code at its status with the
request id, and the same answer to the same POST sent again with its key. `TraceContextFuzzProperties`,
`ListCursorsFuzzProperties` and `IdempotencyKeyFuzzProperties` do the same for the `traceparent`
parser, the cursor codec, and the `Idempotency-Key` header with the body hash. They found a cursor
accepted in four spellings (#100), a `500` for a query parameter without a name (#101) and a `500`
for a null among a replay's states (#102). Requests that the HTTP connector refuses before the
application sees them, such as encoded control characters or slashes in a path, get Tomcat's own
400 page. These fuzz properties leave them out.

Listing cursors are signed with HMAC-SHA256 under `PAYFLOW_CURSOR_SECRETS` and checked in
constant time against every configured secret without stopping at a match. They carry only a
timestamp and an order id, so a leaked cursor reveals no more than the merchant could already
read; a cursor from another merchant or another listing is refused.

### Response headers

Every response the application writes, on the API port and on the operator API, carries
`Cache-Control: no-store`, `X-Content-Type-Options: nosniff` and
`Content-Security-Policy: default-src 'none'; frame-ancestors 'none'` (`ResponseHeaders`, which
runs before authentication, so a 401 has them). An order holds a name and an address and a created
key is shown once, so no shared cache or browser may keep an answer; and a response a browser is
handed is never sniffed into a page, run or framed. A response reset, which the idempotency filter
does before it writes a 503 in place of an answer it could not store, drops every header, so the
filter's response wrapper sets them again on `reset()`. `openapi.yaml` lists them in
`x-response-headers` and `OpenApiContractTest` checks them on every response it records. Requests
the connector refuses before the application sees them get Tomcat's own page, which names neither
the server nor its version (`ResponseHeadersTest`).

### Outbound credentials

Provider keys are only sent to the base URL from configuration, which
must be a plain `http(s)://host[:port][/path]` with no user info, query or fragment. Ids that come
back in provider responses (a payment id, a shipment id) are encoded as single path segments, so
a hostile id can't add path components or a query; the client doesn't follow redirects. Responses
are read tolerantly (unknown fields ignored), because a provider adding a field shouldn't cause an
outage.

### Secrets at rest

What payflow must read back in the clear, webhook signing secrets, the stored answers that
carry one, and order addresses, is sealed with AES-256-GCM (`SecretBox`, and `FieldCipher` for
single fields) under `PAYFLOW_SECRET_KEYS`, a list of `id:base64key` entries of 32 bytes each; see
[the signing secret](#the-signing-secret) and
[encrypting personal data at rest](#encrypting-personal-data-at-rest), which also covers
rotating the keys. Every
instance needs the same list. Unset, each process seals with a random key of its own and logs a
warning: fine for a single demo instance, but secrets sealed that way can't be opened after a
restart, so order addresses, which outlive any process, are then stored in the clear rather than
lost. Nothing else needs it: API keys and listing cursors are hashed and signed, not sealed.

### Secrets in logs

Keys are never logged; `SimulatorKey`, `ApiKeys`, `MerchantKeys`, `ApiKeyStore.Created`,
`ListCursors`, `SecretBox` and `FieldCipher` override `toString`. Creating or revoking a merchant
key logs the operator, the key's id, prefix and merchant, never the key.
`ObservabilityTest` runs a full order and checks no API key, provider key or `Bearer` string
appears in any log line.

### Operational surface

Actuator runs on a separate management port bound to 127.0.0.1 and
exposes only health and Prometheus, beside the operator API (see "Operator actions"), which needs
an operator key of its own; liveness and readiness are also served on the API port. In Kubernetes
the port listens on the pod network, so Prometheus can scrape it, and the manifests' NetworkPolicy
lets only pods labelled `payflow.io/management-access: "true"` connect to it; none of payflow's own
pods carry the label (`KubernetesManifestsTest`).
`/livez` carries one detail, the running version (its `build` component, which is always up), so
a rolling deploy shows which instances run what; the same version is the first line logged once
the service is ready. The
fake providers require their own bearer key and can be switched off
(`PAYFLOW_SIMULATOR_ENABLED=false`); a production deployment would. The container image is
distroless and runs as `nonroot`.

## Dependencies

Each one is pinned through the Gradle lockfile, at a release at least two weeks old.

| Dependency | Why |
|---|---|
| Spring Boot 4.1 (web MVC, JDBC, validation, actuator, Jackson 3) | HTTP, configuration, health and metrics are commodity; Boot is what Java teams run. JDBC through `JdbcClient` rather than JPA: every query here is specific (`SKIP LOCKED`, compare-and-set, `ON CONFLICT`) and reads better as SQL than as entity mappings. |
| Spring for Apache Kafka | Listener containers, retries and the dead-letter recoverer are a lot of careful code to own. |
| PostgreSQL driver, Flyway | The database and versioned migrations. |
| Micrometer Prometheus registry | Exposition format for the metrics. |
| Testcontainers, jqwik, Awaitility | Real Postgres and Redpanda in tests; property-based testing with shrinking; waiting on asynchronous outcomes without sleeps. |
| Error Prone, Spotless with google-java-format, JaCoCo | Lint as errors, one formatting, the coverage floor. |
| Docker Buildx actions (release only) | Multi-arch build, push and the GitHub Actions layer cache. The SBOM is a 180-line script over the lockfile instead of the CycloneDX Gradle plugin, which would add its own unlocked dependency tree to the build. |
| osv-scanner (CI only) | Known-vulnerability scan of `gradle.lockfile`. Chosen over OWASP dependency-check, which needs an NVD API key and a multi-gigabyte local database, and reads build output rather than the lockfile. |

Left out on purpose: Spring Security (one filter and a constant-time comparison cover API keys),
a resilience library (backoff with jitter is thirty lines, and the retry policy is tied to the
saga's persisted state, not to a call stack), an OpenAPI generator (the document is written by
hand and tested against the routes), and a JSON Schema library (the contract test validates the
subset the document uses in about a hundred lines).

Spring Boot 4.1.1 manages a few libraries with known vulnerabilities fixed in later patch
releases (Jackson, Tomcat, the Postgres driver, lz4-java); the build pins the patched versions,
each on the line Boot already uses. The osv-scanner ignore list is empty: the two Spring
Framework 6.2 advisories it used to carry are fixed in Framework 7.0.9, which Boot 4.1.1 brings.
JSON goes through Jackson 3, whose defaults are stricter than Jackson 2's; `application.yml`
still states every strict setting the API relies on (unknown fields, floats as integers, scalar
coercion, null primitives) rather than trusting the defaults of either version.

## Releases

A tag `vX.Y.Z` (or `vX.Y.Z-rc.N`, published as a prerelease) on a commit that is on main runs
`.github/workflows/release.yml`. The version comes only from the tag: Gradle receives it as
`-PreleaseVersion` and writes it into `META-INF/build-info.properties`, without a build time, so
the same commit and version give the same jar. The workflow runs `./gradlew check` again on the
tagged commit, then:

- **SBOM.** `scripts/sbom.py` writes CycloneDX 1.6 from `gradle.lockfile`: the coordinates are the
  ones locked for `productionRuntimeClasspath`, and the jar is read to keep only what is packaged
  (platform BOMs are locked but not shipped) and to record each library's SHA-256. A jar in
  `BOOT-INF/lib` that the lockfile does not explain fails the build; CI runs the same check on
  every push. A lockfile is flat, so the SBOM says the application contains each library without
  inventing which library pulled in which.
- **Image.** The Dockerfile builds the jar on the runner's own platform and only the runtime
  stage, which copies files and runs nothing, is per architecture, so amd64 and arm64 come from
  one build with no emulation. The amd64 image is started on the compose stack first and must
  report the tag's version on `/livez` and in its log before anything is pushed to
  `ghcr.io/laiwf94/payflow`. `latest` moves only for a final release.
- **Release.** The jar (`payflow-X.Y.Z.jar`), the SBOM and `SHA256SUMS` are attached to a GitHub
  release whose notes give the image digest.

CHANGELOG.md lists what changed, under "Unreleased" until a tag names the version, and the
release notes link to it. `PAYFLOW_IMAGE` points the compose stack at a published image, so
`examples/demo.sh` and `examples/rolling-restart.py` run unchanged against a release.

### Deploying to Kubernetes

`deploy/kubernetes` splits a deploy into two steps: a Job that migrates, then a Deployment that
serves. Migrating on start is fine for one instance, but in a rollout every new pod would race for
Flyway's lock, a slow migration would count against each pod's startup probe, and a migration that
fails would leave pods crash-looping instead of one failed Job with its log. So `payflow migrate`
(`schema.MigrateApplication`) starts a context with only `DataSourceAutoConfiguration` and
`FlywayAutoConfiguration`, from the same `application.yml`, runs `migrate()`, logs how many
migrations it applied and the version the schema is at, closes the pool and returns; a failure
ends `main` with an exception and status 1. It reads `PAYFLOW_DB_URL`, `PAYFLOW_DB_USER` and
`PAYFLOW_DB_PASSWORD` and nothing else, so the Job is given no other secret. On an empty database
it takes about 2 s for the 58 migrations.

The service gets `PAYFLOW_MIGRATE_ON_START=false` from the ConfigMap. `SchemaConfig` then replaces
Flyway's migration with `validateWithResult()`: a pending migration, a failed one or a changed
checksum stops the start with a message naming `payflow migrate`, and nothing is applied, so a pod
of a new version can't serve on a schema that isn't ready for it. Flyway's default
`ignoreMigrationPatterns` (`*:future`) lets a schema that a newer release has already migrated
pass, which is what an old pod sees during the rollout; the expand and contract rule in
"Migrations on a live table" is what makes that safe. Unset, the setting is `true` and the
service migrates on start as before, so `docker compose` and a plain `java -jar` are unchanged.

The Deployment runs two pods, rolls with `maxSurge: 1, maxUnavailable: 0` and has a
PodDisruptionBudget of one, so a rollout or a node drain never leaves fewer than two ready, or one
during a drain. Probes use the endpoints the service already has for this: the startup and
liveness probes `/livez`, which depends on nothing, and readiness `/readyz`, which is the
database only, so a Kafka outage doesn't empty the Service. On termination a 5 s `preStop` sleep
lets endpoints drop the pod before `SIGTERM`; Spring's graceful shutdown phase (30 s at most, the
saga worker's 5 s grace inside it, see "Stopping cleanly") then fits inside the 45 s
`terminationGracePeriodSeconds`. Pods run as uid 65532, the distroless image's `nonroot`, with
a read-only root filesystem and an `emptyDir` for Tomcat's `/tmp`, no service account token, no
privilege escalation, every capability dropped and the runtime's default seccomp profile. Service
links are off (`enableServiceLinks: false`): otherwise Kubernetes puts Docker-link variables for
every Service in the namespace into each pod, and the Service `payflow` on port 80 makes
`PAYFLOW_PORT=tcp://10.96.x.y:80`, which the service reads as its own port and refuses to start
on. The kind smoke test found that; `KubernetesManifestsTest` now works out each Service's link
variables and requires the setting on every pod while any of them is one the service reads. Memory
requests equal limits; the image's `MaxRAMPercentage=75` sizes the heap from the limit. Under
those constraints (Docker with `--read-only`, `--user 65532`, `--cap-drop ALL` and a 768 MiB
limit, the ConfigMap's variables, 29 Dec 2026) the Job's run took 2.3 s in 256 MiB, the service
was ready about 5 s after start, completed an order through the fake providers at 265 MiB
resident, and stopped on `SIGTERM` in 1.4 s.

The Service publishes port 8080 only; metrics and the operator API stay on each pod's 8081. The
image is set once, in the `image/` component, and `KubernetesManifestsTest` keeps its tag on the
build's version. The fake providers in `simulator/` are one pod, since their ledgers are in
memory.

CI's `kind` job deploys those manifests on every push, so a manifest that renders and validates
but doesn't run (a probe on the wrong path, a variable the pod can't resolve, a Secret key
nobody creates, a rollout that can't fit) fails there. It installs kind v0.33.0 and kubectl
1.37.0 by checksum and creates a one-node cluster on kind's node image for 1.37.0, pinned by
digest, loads the image built from the commit, and follows README's steps through overlays in
`deploy/kind` that change only the image. Postgres and Redpanda run in the cluster from
`deploy/kind/dependencies.yaml` under the names the ConfigMap already uses, so the ConfigMap is
deployed unchanged; the Secret gets keys made for the run. `smoke.sh` waits for the migrate Job
to complete (and checks it logged migrations applied), both replicas to be ready and the
PodDisruptionBudget to allow one disruption, then runs `checks.sh` through port-forwards: one
order through the Service, a retry under its key, completion with one authorization and one
capture on the fake provider's ledger, the five events once each in the timeline read back from
Kafka, the listing by `merchant_reference`, a full refund on the ledger and the timeline, the
metrics, and the operator API with no stuck order. A second run of the migrate Job must apply 0
migrations. On failure it prints the cluster's objects, recent events and every pod's log.
`KindSmokeTest` keeps `deploy/kind` honest: the overlays change nothing but the image, the
dependencies answer where the ConfigMap points, the Secret has exactly the keys the manifests
and the service read, and the node image matches the kind and kubectl versions CI installs.

CI's `rolling-upgrade` job does what a real upgrade does, under load, in the same kind cluster.
`deploy/kind/rolling-upgrade.sh` takes the previous release from `deploy/upgrade/previous-image.sh`
(the script `previous-release.sh` uses too, so both upgrade tests start from the same build: the
newest release tag's image, or the parent commit built from source until there is one) and has
`smoke.sh` deploy it with this commit's manifests and run its checks, on a kind cluster of its
own with two workers (`deploy/kind/upgrade-cluster.yaml`). On a 4-CPU runner the smoke job's one
node fits the two payflow pods (1 CPU requested each), the dependencies and kube-system, but not
the surge pod a rollout adds; it would stay Pending and, with `maxUnavailable: 0`, the rollout
would never finish. A NodePort Service with the
Deployment's selector then stands in for a load balancer: k6 on the runner reaches whichever pods
are ready through kube-proxy, where a port-forward would stick to one pod and die with it. The
fake providers add 100 ms to every authorization and capture, so saga steps are in flight when
each old pod gets `SIGTERM`. `rolling-upgrade.js` creates 20 orders a second for 240 s, each with
its own `Idempotency-Key` and `merchant_reference`; after 30 s the migrate Job runs with this
commit's image under the previous release, then the Deployment rolls to it one pod at a time. The
client behaves as the API asks: no answer, a 503 or `409 idempotency_key_in_use` is sent again
under the same key, up to ten attempts with a short back-off, and every such attempt is counted.
An order whose last attempt is not a 201 fails the run. The load must still be running when the
rollout finishes, and some orders must have been created during it. Afterwards, for every order
the run made: one order per key, all `COMPLETED`, no lease and no timer left, 3300 captured, the
timeline with exactly the five events of the completed path, and on the fake providers' books one
authorization and one capture of 3300, a reservation, no refund or restock, and a shipment; stock
of the run's two SKUs goes down by exactly what the orders hold. k6's summary, its log and a
`summary.json` with the rollout's length, the orders created during it, the retries and the
latency go up as the job's artifact. The first green run (commit 08ce11b, 2 Jan 2027, upgrading
from the parent commit) sent 4,801 orders in 240 s; the rollout took 27 s and 539 orders were
created during it. No order failed and no attempt needed a retry: the 5 s `preStop` sleep takes
each old pod out of the endpoints before Tomcat stops accepting, so the client never saw a reset
or a 503. POST latency was p50 5.7 ms, p99 144 ms and at most 653 ms, and every order was
`COMPLETED` by the time the load stopped. The cluster can't run inside a container that may not set
`oom_score_adj`, so the job is where this runs; the k6 script and the checks were tried against
the compose stack, where restarting the only instance under 20 orders a second cost 274 retried
attempts and no failed order, and all 377 orders were right on every check above.

## Measuring

A benchmark number is only useful next to the number it is compared with, so `bench/run.sh` is
built to make two runs comparable:

- **One process, warmed up.** One payflow process and one Postgres serve every run. A warm-up at
  a low rate (thrown away) brings the JIT, the connection pools and the buffer cache to steady
  state, and every run starts from empty tables.
- **Repetitions, interleaved.** Five runs per rate by default, played as five rounds of every
  rate rather than five of one rate then five of the next, so a neighbour's burst on a shared
  machine lands on all rates a little instead of on one rate entirely.
- **Median and spread.** Each metric is reported as the median of the runs and the spread,
  (max - min) / median. `bench/compare.py` diffs two results per rate and metric and calls a
  change better or worse only when the two ranges do not overlap; overlapping ranges are noise.
- **Commits per order** come from `pg_stat_database.xact_commit`, read before the load and again
  once the saga, the outbox relay and the timeline consumer have all gone quiet, so the consumer's
  inbox commits count against the orders that caused them. Pollers commit even with nothing to
  do; that rate is measured once after the warm-up and subtracted. Backends flush these counters
  on a timer (at most every second while busy, ten seconds once idle), so each reading waits
  `STATS_SETTLE` seconds first.
- **Environment.** CPU, cores, memory, kernel, virtualization, the Java, Postgres, Redpanda,
  Docker and k6 versions, the commit (and whether the build differs from it) and every setting
  go into the result, and `compare.py` lists whatever differs between two results before the
  table, since a comparison across machines measures the machines too.

The baseline, [bench/results/baseline.json](../bench/results/baseline.json), was taken on a 4-vCPU
cloud VM with Postgres, Redpanda, k6 and payflow on one host, at 50, 100, 200 and 400 orders/s.
The service keeps up to about 200 orders/s and then queues: at 400/s it still completes 201/s and
saga p99 grows to 30 s. Below the ceiling the runs agree within 0-12% on medians and p50s and
within about 40% on p99s; at 200/s, right at the ceiling, they spread by up to 132%, because
whether a run tips into queueing depends on the moment. That is why a single run, like the one
the README used to show, cannot say whether a change helped.

An order costs 13-16 commits net of idle polling: 15.8 at 50/s, 13.0 at 400/s. The count falls
with load because the relay and the consumer pick up more events per poll when more are waiting.
Week 6 set out to cut it by a third.

Week 6's changes (the merged claim and transition, tenders read with the claim, the batched inbox,
the daily outbox partitions) were measured against the commit before them, back to back on the
same VM at the same four rates ([week6-compare.md](../bench/results/week6-compare.md)). Commits
per order fell from 15.6 to 10.4 at 50/s, 14.7 to 8.6 at 100/s, 13.5 to 6.8 at 200/s and 13.2 to
6.2 at 400/s, with no overlap between the two builds' ranges at any rate. The saving grows with
load because the inbox is written once per polled batch. Throughput and saga p99 did not move
beyond the noise: the ceiling is still 200-250 orders/s. Sampled at saturation, that host had
under 5% CPU idle, with payflow on about 1.5 of its 4 cores and Docker's port proxy on almost
half a core, and Postgres backends mostly waited on their clients rather than on WAL. On a
4-vCPU host running everything, the shared CPU sets the ceiling, so the commit saving turns into
throughput only where Postgres is the constraint, such as on its own machine or slower storage.

The full benchmark on the finished build (aaba571), with the baseline's settings, confirms it
([week6-final.md](../bench/results/week6-final.md)). Commits per order are 10.4, 7.7, 6.0 and 5.9
at the four rates, 34-54% under both the committed baseline and the baseline's commit rerun
straight afterwards on the same VM, with no overlap between ranges. Against the committed
baseline `compare.py` called throughput and latency worse above 100/s (170 against 201 orders/s
at 400/s), but the rerun put the old build at 174/s on that VM, and against it every
throughput and latency difference is noise: the VM was slower, not the build. Two runs on
different machines are not a comparison of builds until one build is run on both.

At twice the ceiling the connection pool is the first thing to give: in the merged build's
first run at 400/s, 30 of 11,784 requests failed after waiting 5 s for a connection, with 40 busy
and up to 320 queued, and the other runs at that rate had none. Every accepted order completed.
Refusing such load early, per merchant, rather than queueing it until the pool times out is
week 7's work.

### The two relays

`RELAY_MODE=wal` runs the benchmark with the WAL relay, and `PG_WAL_LEVEL=logical` gives a
polling run the same log level, so that only the relay differs. Each run also reports outbox
updates per order (`n_tup_upd` of the outbox's partitions) and WAL per order (how far
`pg_current_wal_lsn()` moved), over the same window as commits.

The two were run back to back on a 4-vCPU VM at 50, 100 and 200 orders/s
([week10-relay.md](../bench/results/week10-relay.md)). An order writes five events. The polling
relay updates each one once; the WAL relay updates none. That makes 19.1-19.2 kB of WAL per order
instead of 22.9-23.3, 17% less. Commits per order barely move (-4% at 100/s, noise
elsewhere): polling marks a whole batch in the transaction that sends it, and the WAL relay's
markers and recorded snapshots cost about as much. At 100/s, saga p99 fell from 71 to 40 ms and
API p99 from 21 to 12 ms, with ranges that don't overlap. At 200/s the host is at its ceiling
again and the two relays can't be told apart. The runs were sequential, not interleaved, so the
latency gain holds for that host only; the cost figures don't depend on timing.

### A noisy neighbour

`bench/noisy.sh` asks whether the week 7 limits keep one merchant's load away from the others. It
runs payflow with its shipped limits and plays `bench/noisy.js` in three variants, interleaved,
five times each: two quiet merchants at 20 orders/s alone (`solo`); the same next to a merchant
offering 1,000/s, far over its API rate limit (`noisy`); and that again with the noisy
merchant's provider answering 2 s late while the load runs (`slow`). The noisy merchant is routed
to the secondary provider in every variant, so the quiet merchants always pay through the primary
and the variants differ only in what runs beside them. Each merchant's saga latency comes from
Postgres by `merchant_id`. `bench/noisy_summary.py` takes the medians and checks the bound
written down for this week: next to the noisy merchant, every quiet merchant's median saga p99 is
at most twice its solo p99 plus 100 ms, every order it created completes and no request fails.
The script exits 1 when that does not hold.

On the 4-vCPU VM, everything on one host, at 4e0e19e
([week7-noisy.md](../bench/results/week7-noisy.md)):

| Variant | Quiet saga p50 | Quiet saga p99 | Noisy merchant's saga p99 |
|---|---|---|---|
| solo | 23 ms | 34-35 ms | - |
| noisy | 1.0 s | 2.1-2.2 s | 14 s |
| slow | 0.25 s | 0.87-0.89 s | 49 s |

The admission side does what it says: the noisy merchant creates its burst of 400 plus 200 a
second, 6,400 orders a run, and about 23,600 requests are refused with `429`; no request fails
and every order, the noisy merchant's included, completes. The bound does not hold. The VM's
ceiling is about 190 orders/s (175-200 in week 6's runs), below the then-default limit of 200 a second,
so one merchant inside its limit saturates the instance. The fair claim hands the quiet merchants
their slots, but each of their steps then queues for the same CPU and the same 40 connections as
the noisy merchant's 192 orders in flight. Single diagnostic runs show where the gap is: a cap of
32 in flight per merchant brings the quiet p99 to about 1.2 s; the noisy merchant at 150/s, inside
its limit with no refusals, gives every merchant the same p99 of about 1.05 s, the instance's
ceiling shared evenly; and halving the rate limit still leaves 1.4-1.5 s, because the burst and
the refusals themselves cost the same CPU. With a slow provider the quiet merchants fare better
than with a fast one: the noisy merchant's orders wait in the bulkhead instead of spending CPU.

So the per-merchant shares were fair, but admission was not sized to what an instance can run.

**Sized admission.** The defaults are now a rate limit of 50 a second with bursts of 50, about a
quarter of what the instance completes, and a saga cap of 16 per merchant; refusals are written
from prepared bytes. Rerun the same way at 5c5dd8d
([week7-noisy-sized.md](../bench/results/week7-noisy-sized.md)):

| Variant | Quiet saga p50 | Quiet saga p99 | Limit | Noisy merchant's saga p99 |
|---|---|---|---|---|
| solo | 19 ms | 39 ms | - | - |
| noisy | 31 ms | 122-125 ms | 178-179 ms | 366 ms |
| slow | 25 ms | 57-63 ms | 178-179 ms | 34 s |

The bound holds on the medians. It is not a guarantee for every run: the quiet p99 in the five
`noisy` runs was 98, 103-110, 121-125, 180-185 and 285 ms, so two runs alone were over, on a VM
whose solo p99 itself moved between 24 and 43 ms. The noisy merchant creates exactly its burst
plus 50 a second (1,549 orders a run) and is refused about 28,450 times a run.

Single diagnostic runs show which part did the work. The rate limit alone is not enough: with the
cap left at 192 the quiet p99 was 439-454 ms. With the noisy merchant sending exactly its limit and
nothing refused, a cap of 32 already gave 73 ms. What remains is the refusal flood, about 950 a
second, and the load generator sending it shares the 4 vCPUs too: k6 spends 0.43 of a core per
1,000 requests a second, twice what payflow spends refusing them. A refusal costs payflow
160-190 µs against 2.6-4.4 ms for an order, already 15-25 times cheaper; the prepared body saved
only a few percent of that. The lever that mattered was admitting less: a cap of 16 keeps the
noisy merchant's admitted orders and bursts from adding to the contention.

The cap has a price, and the noisy merchant pays it. With its provider 2 s late, each of its
orders spends about 4 s in authorize and capture, so 16 in flight finish about 4 a second against
50 admitted and its p99 grows to 34 s while the backlog drains; the quiet merchants don't notice.
An instance serving one merchant, or a merchant whose provider is slow, wants
`payflow.saga.merchant-max-in-flight` raised, up to `max-in-flight`, and the rate limit raised to
what the instance runs.

## Growing past one database

The design already runs as several identical instances against one Postgres: workers and relays
coordinate only through `SKIP LOCKED`, leases and compare-and-set, and nothing is held in memory
between requests. What would change with more volume:

Commits come first. An order costs 6-10 of them net of idle polling (idempotency claim and
response, the claim and one commit per saga step, its share of the relay's and the inbox's
batches), down from 13-16 before week 6. On the benchmark's 4-vCPU host the shared CPU, not WAL,
is the ceiling; with Postgres on its own machine, commits are what it spends its time on. The
saga already runs every step of a claim on one lease with one commit per step (see [Running
steps](#running-steps)), and the timeline consumer applies each polled batch of events in one
statement (see [The consumer side](#the-consumer-side)); faster storage than a laptop's virtual
disk would cut the cost of each remaining commit.

`orders` is updated several times per order and `outbox` is insert-then-update, which makes them
the hot tables. `outbox` is partitioned by day (see [Daily partitions](#daily-partitions)), so
cleanup drops a day instead of deleting rows, and the relay reads only recent days.

One relay per instance with head-of-queue locking scales with the number of distinct orders in
flight. Logical decoding (reading the WAL with Debezium or a native subscriber) would remove the
polling and the update per event, at the cost of another moving part.

With many merchants, rate limits per merchant and per dependency would stop one merchant's burst
or one slow provider from occupying all 256 in-flight slots.

The saga assumes one Postgres primary. Running across regions means choosing a home region per
order and routing its steps there, rather than replicating leases.
