# payflow threat model

What payflow protects, where it meets callers and services it doesn't control, what could go
wrong at each of those boundaries, and which control and test stop it. Every threat has a test
that fails if the control goes away. `ThreatModelTest` checks that each test named here exists, so
the table can't keep a control that has been deleted.

Written for the week 11 review (#33), against the code at that point. Look at it again whenever a
new boundary appears (a new inbound route, an outbound integration, a new store of secrets).

## Assets

| Asset | Where it lives | Why it matters |
|---|---|---|
| Merchant API keys | Their SHA-256 in `api_keys`, the key itself only with the merchant | A key moves money for its merchant: orders, captures, refunds. |
| Operator keys | SHA-256 in `PAYFLOW_OPERATOR_KEYS` | They make merchant keys, retry and resolve orders, and replay events. |
| Orders and their personal data | `orders` (the address sealed with AES-256-GCM), the API's answers | Names and addresses are personal data. Amounts and states are the merchant's business records. |
| Money movement | Saga steps calling the payment providers | A double capture, a refund beyond the capture or a lost refund costs someone real money. |
| Webhook signing secrets | Sealed in `webhook_endpoints` | A leaked secret lets anyone forge events to the merchant. |
| Sealing and cursor secrets | `PAYFLOW_SECRET_KEYS`, `PAYFLOW_CURSOR_SECRETS` | They open every sealed value and sign every listing cursor. |
| Provider credentials | `PAYFLOW_DEPENDENCIES_*_API_KEY` | They charge cards in the merchant's name. |
| The event stream | Outbox, Kafka topics, the timeline | Downstream systems act on it. A forged or lost event misleads them. |

## Boundaries

| Id | Boundary | Who is on the other side |
|---|---|---|
| B1 | The merchant API port (8080) | Any client that can reach it: merchants, and anyone else on the network. |
| B2 | The management port (8081): metrics and the operator API | Prometheus and operators. Bound to 127.0.0.1 by default, opened to the pod network in Kubernetes. |
| B3 | Outbound calls to payment, inventory and shipping providers | Provider servers, and whatever sits on the network path to them. |
| B4 | Outbound webhook deliveries | URLs the merchant chose, including hostile ones. |
| B5 | The database and the broker | Postgres and Kafka. Trusted, but a dump or a stray producer is possible. |
| B6 | Logs, metrics and traces | Whoever reads the log store or the dashboards. |
| B7 | Build and release | Dependencies, base images, and whoever can push tags. |

## Threats, controls and tests

| Id | Asset | Boundary | Threat | Control | Test |
|---|---|---|---|---|---|
| T1 | Orders and their personal data | B1, B2 | A shared cache, proxy or browser keeps an answer holding an address or a created key. A response opened in a browser is sniffed as HTML and runs a merchant's text as script. | Every response carries `Cache-Control: no-store`, `X-Content-Type-Options: nosniff` and `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'`, even after a filter resets the response. **Finding F1, fixed here.** | `ResponseHeadersTest#everyKindOfAnswerOnTheApiPortCarriesThem`, `ResponseHeadersTest#aResetInsideTheChainDoesNotDropThem`, `ResponseHeadersTest#theOperatorApiCarriesThemOnAKeyAndOnARefusal`, `OpenApiContractTest#theSpecPromisesExactlyTheResponseHeadersTheApplicationSets` |
| T2 | Operator keys, money movement | B2 | Any pod in the cluster reaches the operator API on 8081 and tries keys or leans on it, since the ConfigMap opens 8081 to the pod network. | The manifests ship a NetworkPolicy. 8080 stays open to the cluster, and 8081 is open only to pods labelled `payflow.io/management-access: "true"`, which none of payflow's own pods carry. **Finding F2, fixed here.** | `KubernetesManifestsTest#onlyLabelledPodsReachTheManagementPort`, `ci:kubernetes` |
| T3 | Merchant API keys | B1 | A request without a valid key, or with a key in another scheme, gets through. | `ApiKeyFilter` requires `Bearer` and a live key on every `/v1/*` route. | `ApiKeyAuthTest#wrongOrMalformedKeysAreRejected`, `ApiKeyAuthTest#missingKeyIs401WithTheStandardErrorBody` |
| T4 | Merchant API keys | B5 | A database dump or a leaked config yields usable keys. | Only SHA-256 hashes of 256-bit keys are stored. A key is shown once, with `no-store`. | `MerchantKeysTest#createdKeysAreStoredAsTheirHashAndShownOnce`, `ApiKeysTest#generatedKeysAreLongAndDistinct` |
| T5 | Merchant API keys | B1 | Random keys are sent to load the database, or timing shows how much of a hash matched. | Keys are checked in memory against every live hash with `MessageDigest.isEqual`, without stopping at a match. A miss costs no query. | `MerchantKeysTest#anUnknownKeyCostsNoQuery` |
| T6 | Merchant API keys | B1 | A revoked key keeps working, or an import brings it back. | Revocation is final in the table (a trigger), and other instances drop the key within one reload. | `MerchantKeysTest#revokingAKeyMidLoadStopsItWithinOneRefreshAndNeverFailsTheNewOne`, `MerchantKeysTest#importAddsEachKeyOnceAndNeverRevivesARevokedOne`, `MerchantKeysTest#theTableRefusesDeletesAndEveryChangeButRevokingAndUse` |
| T7 | Operator keys | B1, B2 | A merchant key opens the operator API, or the operator API is served on the public port. | Operator keys are a separate list, and the operator API exists only in the management context. | `OpsApiKeyTest#onlyOperatorsManageKeysAndOnlyOnTheManagementPort`, `OpsApiTest#onlyTheManagementPortServesItAndOnlyToOperators`, `ObservabilityTest#healthIsPublicButEverythingElseIsOnTheLoopbackManagementPort` |
| T8 | Orders | B1 | One merchant reads, changes or lists another's orders or webhook endpoints. | Every query carries the merchant id, and another merchant's object is a 404. | `OrderApiTest#ordersAreInvisibleToOtherMerchants`, `OrderListTest#eachMerchantSeesOnlyItsOwnOrders`, `WebhookEndpointApiTest#oneMerchantCanNeitherSeeNorChangeAnothersEndpoints` |
| T9 | Orders | B1 | A listing cursor is forged, edited or carried to another merchant or listing. | Cursors are HMAC-SHA256 signed over the merchant, the listing and its filters, and only the server's own spelling is accepted. | `ListCursorsTest#changingAnyByteOfTheCursorIsRefused`, `ListCursorsTest#aCursorOnlyContinuesTheListingItCameFrom`, `ListCursorsTest#shortSecretsAreRefusedAtStartup` |
| T10 | Money movement | B1 | A retried or concurrent request charges twice, or a key is reused for another request. | Idempotency keys are scoped to the merchant and bound to the request's hash, and concurrent duplicates are serialized. | `IdempotencyTest#concurrentDuplicatesCreateOneOrder`, `IdempotencyTest#sameKeyDifferentRequestIs422`, `IdempotencyTest#keysArePerMerchant` |
| T11 | Money movement | B1, B5 | A request or a bug moves an order to a state it can't reach, captures more than was authorized, or refunds more than was captured. | The database enforces the transitions and the money invariants, not only the code. | `OrderSchemaTest#databaseAcceptsExactlyTheTransitionsTheCodeAllows`, `OrderSchemaTest#refundsCannotExceedCapturesAndCapturesCannotExceedTheAmount` |
| T12 | Every asset | B1 | Malformed bodies, headers, query strings or ids cause a 500, a crash or an undocumented answer. | Strict JSON, Bean Validation with the same rules in the database, capped bodies, and a documented answer for every input. | `RequestFuzzProperties#anyBodyGetsADocumentedAnswer`, `RequestFuzzProperties#anyHeadersGetADocumentedAnswer`, `OrderApiTest#validationMatrix`, `OrderApiTest#oversizedBodiesAreRefusedWithOrWithoutALength` |
| T13 | Every asset | B1 | One merchant floods an instance and crowds out the others. | A per-merchant token bucket, checked before the body is read or a key claimed. | `RateLimitApiTest#anotherMerchantIsNotSlowedByAnEmptyBucket`, `RateLimitApiTest#aRefusedRequestIsNotRememberedUnderItsIdempotencyKey` |
| T14 | Internal network | B4 | A merchant registers a webhook URL that points at the metadata service, loopback, a private network, or a name that rebinds after the check (SSRF). | Only public unicast addresses, checked on every address a name resolves to and again at send time. One lookup per send, no redirects followed. | `AddressPolicyTest#refusesEveryNonPublicIpv4Range`, `AddressPolicyTest#refusesEveryNonPublicIpv6Range`, `SafeHttpSenderTest#resolvesOnceSoARebindingNameCannotSwapTheAddressAfterTheCheck`, `SafeHttpSenderTest#redirectsAreAnswersNotFollowed`, `WebhookEndpointApiTest#registrationRefusesHostsThatAreNotPublic` |
| T15 | Availability | B4 | A merchant's server answers slowly, endlessly or with a smuggled response to tie up delivery threads. | Deadlines on the lookup, the head and the body, a cap on what is read, and framing that can't be trusted ends the body. | `SafeHttpSenderTest#aBodyThatStallsOrTricklesInChunksIsCutOffAtTheDeadline`, `SafeHttpSenderTest#anEndlessHeadIsCutAtTheCapHoweverItIsSent`, `SafeHttpSenderTest#callersCannotSetFramingHeadersOrSmuggleLines` |
| T16 | Webhook signing secrets | B4, B5 | Events to a merchant are forged, or the signing secret leaks from the database. | Each delivery is signed with HMAC-SHA256 over the timestamp and the raw body. The secret is shown once and stored sealed. | `WebhookSignatureTest#aReceiverAcceptsTheRealThingAndNothingElse`, `WebhookEndpointApiTest#registeringShowsTheSecretOnceAndStoresItOnlySealed` |
| T17 | Orders and their personal data | B5 | A database dump exposes addresses, or a sealed value is moved to another row. | AES-256-GCM with the row as associated data, key rotation, and unknown keys fail closed. | `FieldEncryptionTest#anAddressIsStoredEncryptedAndReadBackWholeLiveAndArchived`, `FieldEncryptionTest#aSealedAddressCopiedToAnotherOrderDoesNotOpen`, `SecretBoxTest#everyBitOfTheCiphertextAndNonceIsCovered`, `KeyRotationTest#unknownKeysAndTamperedValuesFailClosedAndTheRestStillMove` |
| T18 | Orders and their personal data | B5 | Personal data outlives an erasure request in a stored answer, an event or the archive. | Redaction clears every table, including stored idempotent answers. | `OrderRedactionTest#aRedactedOrderLeavesNoOriginalValueInAnyTable`, `OrderRedactionTest#aRedactionRacingARefundLeavesNoStoredAnswerWithTheAddress` |
| T19 | Provider credentials | B3 | A provider's response steers a call elsewhere (a hostile id adds path segments), or a huge answer exhausts memory. | Base URLs are validated, ids from responses are encoded as single path segments, redirects aren't followed, and answers are capped at 1 MiB. | `GatewayHttpTest#pathSegmentsFromResponsesAreEncoded`, `HttpDependencyTest#baseUrlValidation`, `HttpDependencyTest#anOversizedAnswerIsNotBufferedAndCountsAsUnknown` |
| T20 | The event stream | B5 | A malformed or stray record on the topic breaks the consumer or is applied. | Records are validated, malformed ones go to the dead-letter topic, and each event is applied once. | `TimelineConsumerTest#malformedRecordsGoToTheDeadLetterTopicAndTheConsumerMovesOn`, `TimelineConsumerTest#everyEventDeliveredTwiceIsAppliedOnce` |
| T21 | The event stream | B4 | Operator actions leak to merchants through webhooks. | Operator events are never delivered. | `OperatorFencingTest#merchantWebhooksNeverCarryOperatorEvents` |
| T22 | Every secret | B6 | Keys, secrets or personal data appear in logs. | Classes that hold secrets redact `toString`, and request ids from callers are accepted only when short and plain. | `ObservabilityTest#oneCorrelationIdFollowsTheOrderFromRequestToConsumer`, `ApiKeyAuthTest#unsafeRequestIdsAreReplaced`, `SecretBoxTest#keysNeverAppearInToString`, `OperatorAuthFilterTest#malformedOperatorKeysNameTheOperatorAndNeverEchoAKey` |
| T23 | Every asset | B1 | The connector's own error page, for requests refused before the application sees them, gives away the server and its version. | Tomcat's error page names neither. This was checked and needed no change. | `ResponseHeadersTest#theConnectorsOwnErrorPageNamesNoServer` |
| T24 | Every asset | B7 | A dependency with a known vulnerability, a destructive migration, or an image that runs as root ships. | osv-scanner on the lockfile, the migration lint, and a non-root distroless image. | `ci:audit`, `ci:check`, `ci:image` |
| T25 | The fake providers | B1 | The simulator, which moves no real money but answers like a provider, is left reachable. | It needs its own key and is switched off in the Kubernetes manifests. | `SimulatorHttpTest#requiresTheKey`, `KubernetesManifestsTest#theServiceDoesNotServeTheFakeProviders` |

## Accepted, with reasons

- **Webhooks to `http://` URLs.** Allowed so that a merchant can test against a local server. The
  body carries ids, states and amounts but no address or name, and the signature protects its
  integrity. Plain HTTP exposes order metadata on the path. A `require-https` switch is a small
  follow-up if merchants ask for it.
- **Rate limits per instance.** n instances give a merchant up to n times its limit (see
  [Rate limits](DESIGN.md#rate-limits)). The limit protects an instance from one merchant. It does
  not meter a contract.
- **TLS and HSTS.** payflow serves plain HTTP behind a TLS terminator, which owns certificates and
  `Strict-Transport-Security`. The connections to Postgres and Kafka are plaintext by default.
  Their TLS is set with the drivers' own settings.
- **The NetworkPolicy relies on the network plugin.** A cluster whose network plugin ignores
  NetworkPolicy gets no protection from it. The operator key still guards the operator API there.

## Findings from this review

| Id | Finding | Fix | Test |
|---|---|---|---|
| F1 | Answers holding addresses and created keys had no `Cache-Control`, so a shared cache could keep them. Nothing stopped a browser from sniffing them as HTML. | `ResponseHeaders` filter on both ports, surviving a response reset. Documented in `openapi.yaml` as `x-response-headers`. | T1 |
| F2 | The ConfigMap opens 8081 to the pod network and asks for a NetworkPolicy, but none was shipped. Any pod in the cluster could reach the operator API. | `deploy/kubernetes/app/networkpolicy.yaml`. | T2 |
