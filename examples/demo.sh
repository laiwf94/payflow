#!/usr/bin/env bash
# Walks through payflow's failure handling against the docker compose stack:
#
#   docker compose up -d --build && ./examples/demo.sh
#
# Needs curl and jq. Each scenario prints the order's final state and what the fake payment
# providers recorded for it, so you can check nobody was charged twice. Scenarios 8 to 10 pay one
# order with a gift card at the first provider and a card at the second (the compose stack routes
# card tenders in GBP there), and fail the run if either provider's ledger is not what is owed.
set -euo pipefail

API=${API:-http://127.0.0.1:${PAYFLOW_HOST_PORT:-8080}}
SIM=${SIM:-http://127.0.0.1:${PAYFLOW_HOST_SIMULATOR_PORT:-8090}}
KEY=${PAYFLOW_KEY:-pf_demo_acme_0123456789abcdefghijklmnop}
SIM_KEY=${SIM_KEY:-sim_demo_key_0123456789abcdef}
COMPOSE="docker compose -f $(cd "$(dirname "$0")/.." && pwd)/docker-compose.yml"

say() { printf '\n== %s\n' "$*"; }

sim() { # method path [json]
  curl -fsS -X "$1" "$SIM/sim/control$2" -H "Authorization: Bearer $SIM_KEY" \
    -H 'Content-Type: application/json' ${3:+-d "$3"} > /dev/null
}

order_body() { # payment_method postal_code
  cat <<EOF
{"items":[{"sku":"mug","quantity":2,"unit_amount":1250},{"sku":"tea","quantity":1,"unit_amount":800}],
 "currency":"EUR",
 "shipping_address":{"name":"Alice Example","line1":"1 Main Street","city":"Springfield",
                     "postal_code":"$2","country":"NL"},
 "payment_method":"$1"}
EOF
}

create() { # payment_method postal_code [idempotency_key]
  curl -fsS "$API/v1/orders" -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: ${3:-$(uuidgen)}" -d "$(order_body "$1" "$2")" | jq -r .id
}

state() { curl -fsS "$API/v1/orders/$1" -H "Authorization: Bearer $KEY" | jq -r .state; }

wait_for() { # id state...
  local id=$1; shift
  for _ in $(seq 1 120); do
    local s; s=$(state "$id")
    for want in "$@"; do [[ $s == "$want" ]] && return 0; done
    sleep 0.25
  done
  echo "order $id stuck in $(state "$id")" >&2
  return 1
}

show() { # id
  curl -fsS "$API/v1/orders/$1" -H "Authorization: Bearer $KEY" |
    jq -c '{state, amount, failure: .failure.code, captured: .payment.captured_amount, refunded: .payment.refunded_amount, tracking: .shipment.tracking_number}'
  curl -fsS "$SIM/sim/control/ledger?reference=$1" -H "Authorization: Bearer $SIM_KEY" |
    jq -c '{provider_operations: [.payment_operations[] | "\(.operation) \(.amount)"], shipment: .shipment.status}'
}

split_body() { # card_method: a gift card for 20.00 and a card for 13.00, in pounds
  cat <<EOF
{"items":[{"sku":"mug","quantity":2,"unit_amount":1250},{"sku":"tea","quantity":1,"unit_amount":800}],
 "currency":"GBP",
 "shipping_address":{"name":"Alice Example","line1":"1 Main Street","city":"Springfield",
                     "postal_code":"12345","country":"GB"},
 "tenders":[{"payment_method":"pm_giftcard_ok","amount":2000},{"payment_method":"$1","amount":1300}]}
EOF
}

create_split() { # card_method
  curl -fsS "$API/v1/orders" -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $(uuidgen)" -d "$(split_body "$1")" | jq -r .id
}

ledger() { # reference
  curl -fsS "$SIM/sim/control/ledger?reference=$1" -H "Authorization: Bearer $SIM_KEY"
}

# What each tender's provider recorded under that tender's reference (the order id for tender 1,
# <order id>-2 for tender 2), and that the other provider recorded nothing there.
split_ledgers() { # id
  jq -n -c --argjson one "$(ledger "$1")" --argjson two "$(ledger "$1-2")" '{
    first_provider: [$one.payment_operations[] | "\(.operation) \(.amount)"],
    first_refunds: [$one.refunds[].amount],
    second_provider: [$two.secondary_payment_operations[] | "\(.operation) \(.amount)"],
    second_refunds: [$two.secondary_refunds[].amount],
    elsewhere: ($one.secondary_payment_operations + $two.payment_operations | length),
    reservation: $one.reservation.status, shipment: $one.shipment.status}'
}

tenders() { # id
  curl -fsS "$API/v1/orders/$1" -H "Authorization: Bearer $KEY" |
    jq -c '{state, failure: .failure.code, captured: .payment.captured_amount,
            refunded: .payment.refunded_amount,
            tenders: [.tenders[] | "\(.payment_method) \(.amount) at \(.provider) (\(.routing_rule)): \(.state), captured \(.captured_amount), refunded \(.refunded_amount)"]}'
}

expect() { # description jq-filter json
  jq -e "$2" <<< "$3" > /dev/null || { echo "expected $1, got $3" >&2; exit 1; }
}

stock() { # sku
  curl -fsS "$SIM/sim/control/stock/$1" -H "Authorization: Bearer $SIM_KEY" | jq -r .available
}

echo "waiting for payflow at $API"
for _ in $(seq 1 120); do curl -fsS "$API/readyz" > /dev/null 2>&1 && break; sleep 1; done
curl -fsS "$API/readyz" > /dev/null
sim POST /reset

say "1. Happy path: reserve, authorize, capture, ship"
id=$(create pm_card_ok 12345)
wait_for "$id" COMPLETED
show "$id"

say "2. Card declined: the stock reservation is released"
id=$(create pm_card_insufficient_funds 12345)
wait_for "$id" FAILED
show "$id"

say "3. Carrier refuses the address after capture: the payment is refunded"
id=$(create pm_card_ok 00000)
wait_for "$id" FAILED
show "$id"

say "4. Capture applied but the answer is lost (timeout): resolved without charging twice"
sim PUT /settings '{"honor_idempotency_keys":false}'
sim PUT /faults/payment.capture '{"script":["unknown_after"]}'
id=$(create pm_card_ok 12345)
wait_for "$id" COMPLETED
show "$id"
sim PUT /settings '{"honor_idempotency_keys":true}'
sim DELETE /faults

say "5. Client retries with the same Idempotency-Key"
key=$(uuidgen)
first=$(create pm_card_ok 12345 "$key")
second=$(curl -fsS -D - -o /dev/null "$API/v1/orders" -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $key" -d "$(order_body pm_card_ok 12345)" |
  tr -d '\r' | awk -F': ' 'tolower($1)=="location"{print $2} tolower($1)=="idempotent-replayed"{print "replayed=" $2}')
echo "first: /v1/orders/$first"
echo "retry: $second" | tr '\n' ' '; echo
status=$(curl -sS -o /dev/null -w '%{http_code}' "$API/v1/orders" -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $key" -d "$(order_body pm_card_expired 12345)")
echo "same key, different body: HTTP $status"

say "6. The process is killed (SIGKILL) while the authorization is in flight"
sim PUT /faults/payment.authorize '{"latency_ms":1500}'
id=$(create pm_card_ok 12345)
wait_for "$id" INVENTORY_RESERVED
$COMPOSE kill -s SIGKILL app > /dev/null 2>&1
echo "killed in state INVENTORY_RESERVED; provider already has: $(curl -fsS "$SIM/sim/control/ledger?reference=$id" -H "Authorization: Bearer $SIM_KEY" | jq -c '[.payment_operations[].operation]')"
sim DELETE /faults
$COMPOSE start app > /dev/null 2>&1
for _ in $(seq 1 120); do curl -fsS "$API/readyz" > /dev/null 2>&1 && break; sleep 1; done
wait_for "$id" COMPLETED
show "$id"

say "7. Refund one mug of two; the refund's answer and the restock's answer are both lost"
id=$(create pm_card_ok 12345)
wait_for "$id" COMPLETED
shelf_before=$(stock mug)
# Keys off: only asking the provider before acting again stops a second refund.
sim PUT /settings '{"honor_idempotency_keys":false}'
sim PUT /faults/payment.refund '{"script":["unknown_after"]}'
sim PUT /faults/inventory.restock '{"script":["unknown_after"]}'
curl -fsS "$API/v1/orders/$id/refunds" -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"lines":[{"sku":"mug","quantity":1}]}' |
  jq -c '{refund: .id, state, amount, lines: [.lines[] | "\(.quantity) \(.sku)"]}'
wait_for "$id" PARTIALLY_REFUNDED
sim PUT /settings '{"honor_idempotency_keys":true}'
sim DELETE /faults
show "$id"
curl -fsS "$API/v1/orders/$id/refunds" -H "Authorization: Bearer $KEY" |
  jq -c '.data[] | {refund: .id, state, amount, lines: [.lines[] | "\(.quantity) \(.sku)"]}'
ledger=$(curl -fsS "$SIM/sim/control/ledger?reference=$id" -H "Authorization: Bearer $SIM_KEY")
jq -c '{provider_refunds: [.refunds[] | "\(.id) \(.amount) for \(.reference)"],
        restocks: [.restocks[] | "\(.id): " + ([.lines[] | "\(.quantity) \(.sku)"] | join(", "))]}' <<< "$ledger"
shelf_after=$(stock mug)
echo "mugs on the shelf: $shelf_before before the refund, $shelf_after after"
jq -e '[.refunds[].amount] == [1250] and [.restocks[].lines] == [[{"sku":"mug","quantity":1}]]' \
  <<< "$ledger" > /dev/null || { echo "expected one refund of 1250 and one mug restocked" >&2; exit 1; }
(( shelf_after == shelf_before + 1 )) || { echo "expected exactly one mug back on the shelf" >&2; exit 1; }

say "8. Split tender: a gift card at the first provider, a card at the second"
split=$(create_split pm_card_ok)
wait_for "$split" COMPLETED
t=$(tenders "$split"); echo "$t"
l=$(split_ledgers "$split"); echo "$l"
expect "both tenders captured, each at the provider its route names" '.captured == 3300 and .tenders == [
  "pm_giftcard_ok 2000 at primary (default): captured, captured 2000, refunded 0",
  "pm_card_ok 1300 at secondary (gbp-cards): captured, captured 1300, refunded 0"]' "$t"
expect "one authorization and one capture per tender, at its own provider only" \
  '.first_provider == ["authorize 2000", "capture 2000"] and .second_provider == ["authorize 1300", "capture 1300"]
   and .elsewhere == 0 and .shipment != null' "$l"

say "9. Split tender: the card at the second provider declines, the gift card's hold is voided"
id=$(create_split pm_card_declined)
wait_for "$id" FAILED
t=$(tenders "$id"); echo "$t"
l=$(split_ledgers "$id"); echo "$l"
expect "a declined order holding nothing on either tender" '.failure == "payment_declined" and .captured == 0
  and [.tenders[] | split(": ")[1] | split(",")[0]] == ["voided", "declined"]' "$t"
expect "the gift card voided at the first provider and the card declined at the second" \
  '.first_provider == ["authorize 2000", "void 2000"] and .second_provider == ["decline 1300"]
   and .elsewhere == 0 and .shipment == null' "$l"

say "10. Refund half of the split order from scenario 8, last tender first"
curl -fsS "$API/v1/orders/$split/refunds" -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" -d '{"amount":1650}' |
  jq -c '{refund: .id, state, amount, allocation_policy}'
wait_for "$split" PARTIALLY_REFUNDED
for _ in $(seq 1 120); do
  r=$(curl -fsS "$API/v1/orders/$split/refunds" -H "Authorization: Bearer $KEY" | jq -c '.data[0]')
  [[ $(jq -r .state <<< "$r") != PENDING ]] && break
  sleep 0.25
done
jq -c '{refund: .id, state, amount, refunded, allocation_policy,
        shares: [.tenders[] | "tender \(.tender) \(.payment_method) \(.amount): \(.state)"]}' <<< "$r"
t=$(tenders "$split"); echo "$t"
l=$(split_ledgers "$split"); echo "$l"
expect "the refund split 1300 to the card and 350 to the gift card" '.state == "SUCCEEDED" and .refunded == 1650
  and [.tenders[] | [.tender, .amount, .state]] == [[2, 1300, "SUCCEEDED"], [1, 350, "SUCCEEDED"]]' "$r"
expect "each tender refunded no more than it captured" '.refunded == 1650 and .tenders == [
  "pm_giftcard_ok 2000 at primary (default): partially_refunded, captured 2000, refunded 350",
  "pm_card_ok 1300 at secondary (gbp-cards): refunded, captured 1300, refunded 1300"]' "$t"
expect "one refund at each provider, for that tender's share" \
  '.first_refunds == [350] and .second_refunds == [1300] and .elsewhere == 0' "$l"

say "Event timeline for the split order (from Kafka, through the consumer)"
for _ in $(seq 1 120); do
  curl -fsS "$API/v1/orders/$split/events" -H "Authorization: Bearer $KEY" |
    jq -e '.data | map(.event_type) | index("order.partially_refunded")' > /dev/null && break
  sleep 0.5
done
curl -fsS "$API/v1/orders/$split/events" -H "Authorization: Bearer $KEY" | jq -r '.data[] | "\(.seq)\t\(.event_type)"'
