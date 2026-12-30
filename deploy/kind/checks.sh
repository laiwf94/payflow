#!/usr/bin/env bash
# The smoke test's checks, against a running payflow wherever it is: smoke.sh runs them through
# port-forwards into the kind cluster, and they run as well against the compose stack:
#
#   docker compose up -d --build && deploy/kind/checks.sh
#
# One order goes through the whole saga and is then refunded, checked against the fake providers'
# ledger and against the timeline payflow reads back from Kafka; a retry under the same
# Idempotency-Key gets the same order; the listing, the metrics and (with OPERATOR_KEY) the
# operator API answer. Needs curl and jq. Exits non-zero at the first check that fails.
set -euo pipefail

API=${API:-http://127.0.0.1:8080}
SIM=${SIM:-http://127.0.0.1:8090}
MGMT=${MGMT:-http://127.0.0.1:8081}
KEY=${PAYFLOW_KEY:-pf_demo_acme_0123456789abcdefghijklmnop}
SIM_KEY=${SIM_KEY:-sim_demo_key_0123456789abcdef}
OPERATOR_KEY=${OPERATOR_KEY:-}
# How long an order may take to settle, and the timeline to catch up, in seconds.
SETTLE=${SETTLE:-60}

ok() { printf 'ok   %s\n' "$*"; }
fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

api() { # method path [json] [idempotency key]
  curl -fsS -X "$1" "$API$2" -H "Authorization: Bearer $KEY" \
    ${3:+-H 'Content-Type: application/json' -d "$3"} ${4:+-H "Idempotency-Key: $4"}
}

ledger() { curl -fsS "$SIM/sim/control/ledger?reference=$1" -H "Authorization: Bearer $SIM_KEY"; }

# Polls until `jq -e FILTER` holds for what the command prints, or fails after SETTLE seconds
# with the last output.
until_jq() { # description filter command...
  local what=$1 filter=$2 out=''
  shift 2
  for _ in $(seq 1 $((SETTLE * 4))); do
    if out=$("$@" 2> /dev/null) && jq -e "$filter" <<< "$out" > /dev/null; then
      return 0
    fi
    sleep 0.25
  done
  fail "$what; last answer: ${out:-none}"
}

code=$(curl -s -o /dev/null -w '%{http_code}' "$API/readyz")
[[ $code == 200 ]] || fail "GET /readyz answered $code"
ok "ready"

ref="smoke-$(date +%s)-$RANDOM"
idem="smoke-$RANDOM-$RANDOM"
body=$(
  cat << EOF
{"items":[{"sku":"mug","quantity":2,"unit_amount":1250},{"sku":"tea","quantity":1,"unit_amount":800}],
 "currency":"EUR","payment_method":"pm_card_ok","merchant_reference":"$ref",
 "shipping_address":{"name":"Alice Example","line1":"1 Main Street","city":"Springfield",
                     "postal_code":"12345","country":"NL"}}
EOF
)
id=$(api POST /v1/orders "$body" "$idem" | jq -r .id)
[[ $id =~ ^[0-9a-f-]{36}$ ]] || fail "POST /v1/orders gave no order id: $id"
again=$(api POST /v1/orders "$body" "$idem" | jq -r .id)
[[ $again == "$id" ]] || fail "a retry under the same Idempotency-Key made order $again, not $id"
ok "order $id created, and a retry under its key returned it"

until_jq "order $id completes" '.state == "COMPLETED"' api GET "/v1/orders/$id"
until_jq "the provider authorized and captured 3300 once for $id" \
  '[.payment_operations[] | "\(.operation) \(.amount)"] == ["authorize 3300", "capture 3300"]
   and .reservation != null and .shipment.status == "LABEL_CREATED"' ledger "$id"
ok "order completed: authorized and captured 3300 once, stock reserved, shipment created"

until_jq "the timeline of $id, read back from Kafka, is the completed path" \
  '[.data[].event_type] == ["order.created", "order.inventory_reserved",
     "order.payment_authorized", "order.payment_captured", "order.completed"]' \
  api GET "/v1/orders/$id/events"
ok "its events went through the outbox and Kafka into the timeline, once each and in order"

until_jq "the listing finds $id by its merchant_reference" \
  "[.data[].id] == [\"$id\"]" api GET "/v1/orders?merchant_reference=$ref"
ok "the listing finds it by merchant_reference"

api POST "/v1/orders/$id/refund" '' "$idem-refund" > /dev/null
until_jq "order $id is refunded" '.state == "REFUNDED"' api GET "/v1/orders/$id"
until_jq "the provider refunded 3300 once for $id" \
  '[.refunds[].amount] == [3300] and .payments[0].refunded == 3300' ledger "$id"
until_jq "the timeline of $id ends in order.refunded" '.data[-1].event_type == "order.refunded"' \
  api GET "/v1/orders/$id/events"
ok "refunded once in full, and the timeline says so"

until_jq "the metrics count the order" \
  '. > 0' sh -c "curl -fsS '$MGMT/actuator/prometheus' | grep -c '^payflow_'"
ok "metrics are served on the management port"

if [[ -n $OPERATOR_KEY ]]; then
  until_jq "the operator API lists no stuck order" '.data == []' \
    curl -fsS "$MGMT/ops/orders/stuck?older_than=PT0S" -H "Authorization: Bearer $OPERATOR_KEY"
  ok "the operator API answers, and no order is stuck"
fi
