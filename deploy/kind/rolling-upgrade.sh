#!/usr/bin/env bash
# A rolling upgrade in the kind cluster under load: the previous release serves k6's orders, this
# commit's migrate Job expands the schema under it, and the Deployment rolls to this commit's
# image one pod at a time while the orders keep coming. No order may fail, and every order must
# end as the saga promises. CI's "rolling-upgrade" job runs it on every push:
#
#   docker build -t payflow:smoke . && deploy/kind/rolling-upgrade.sh
#
# The previous release is the one deploy/upgrade/previous-image.sh picks (the newest release tag,
# or the parent commit built from source until there is one). Steps:
#   1. smoke.sh deploys the previous release with this commit's manifests to a cluster of its own
#      (upgrade-cluster.yaml: two workers, so the surge pod fits) and runs its checks;
#   2. a NodePort Service in front of the same pods, so k6 on the host reaches whichever pods are
#      ready through kube-proxy, as a load balancer would (a port-forward sticks to one pod);
#   3. the fake providers take LATENCY_MS on every authorization and capture, so saga steps are
#      in flight when each old pod gets SIGTERM;
#   4. k6 (rolling-upgrade.js) creates RATE orders a second for DURATION seconds; after WARMUP
#      seconds the migrate Job runs with this commit's image, then the Deployment rolls to it;
#   5. the load must outlast the rollout, and k6 must report no failed order: a lost answer, a
#      503 or a key still in use is sent again under the same Idempotency-Key, as the API says;
#   6. then, for every order the run made: exactly one order per key, COMPLETED, no lease and no
#      timer left, captured what it authorized, and on the fake providers' books one
#      authorization and one capture of its amount, a reservation and a shipment; stock goes down
#      by exactly what was ordered; the timeline from Kafka has its five events once each.
# The numbers go to $OUT (build/rolling-upgrade): k6's summary and log, and summary.json.
#
# Needs docker, kind, kubectl, k6, curl, jq and openssl, and the history previous-image.sh needs.
# Leaves the cluster running unless KEEP_CLUSTER=0; kind delete cluster --name payflow-upgrade
# removes it.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=payflow-upgrade
CURRENT_IMAGE=${CURRENT_IMAGE:-payflow:smoke}
KEEP_CLUSTER=${KEEP_CLUSTER:-1}
RATE=${RATE:-20}
DURATION=${DURATION:-240}
WARMUP=${WARMUP:-30}
LATENCY_MS=${LATENCY_MS:-100}
# How long the orders may take to settle after the load, and the timeline to catch up, in seconds.
SETTLE=${SETTLE:-180}
SIM_PORT=${SIM_PORT:-18091}
OUT=${OUT:-$ROOT/build/rolling-upgrade}
STOCK=1000000000

say() { printf '\n== %s\n' "$*"; }
fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}
k() { kubectl --context "kind-$CLUSTER" "$@"; }
psql() { k exec deploy/postgres -- psql -U payflow -d payflow -v ON_ERROR_STOP=1 -Atc "$1"; }
sim() { # method path [json]
  curl -fsS -X "$1" "http://127.0.0.1:$SIM_PORT/sim/control$2" -H "Authorization: Bearer $sim_key" \
    ${3:+-H 'Content-Type: application/json' -d "$3"}
}
now() { date +%s; }

for tool in docker kind kubectl k6 curl jq openssl; do
  command -v "$tool" > /dev/null || fail "needs $tool"
done
[[ $RATE =~ ^[1-9][0-9]*$ && $DURATION =~ ^[1-9][0-9]*$ && $WARMUP =~ ^[1-9][0-9]*$ ]] \
  || fail "RATE, DURATION and WARMUP must be whole numbers"

pids=()
k6_pid=''
cleanup() {
  local status=$?
  if [[ -n $k6_pid ]]; then kill "$k6_pid" 2> /dev/null || true; fi
  for p in "${pids[@]}"; do kill "$p" 2> /dev/null || true; done
  # smoke.sh tagged the previous release as payflow:smoke; give the tag back.
  docker tag payflow:next "$CURRENT_IMAGE" 2> /dev/null || true
  if ((status != 0)); then
    say "failed: the cluster as it is"
    k get all,pdb -o wide || true
    k get events --sort-by=.lastTimestamp | tail -40 || true
    for pod in $(k get pods -l app.kubernetes.io/part-of=payflow -o name 2> /dev/null); do
      say "$pod"
      k logs "$pod" --all-containers --tail=150 || true
    done
    [[ -f $OUT/k6.log ]] && { say "k6"; tail -50 "$OUT/k6.log"; }
  fi
  if [[ $KEEP_CLUSTER == 0 ]]; then kind delete cluster --name "$CLUSTER" || true; fi
  exit "$status"
}
trap cleanup EXIT

rm -rf "$OUT"
mkdir -p "$OUT"
run=$(openssl rand -hex 4)
sku="upgrade-$run"
api_key="pf_upgrade_$(openssl rand -hex 16)"
sim_key="sim_upgrade_$(openssl rand -hex 16)"

say "images"
previous=$("$ROOT/deploy/upgrade/previous-image.sh")
docker tag "$CURRENT_IMAGE" payflow:next
from=$(docker image inspect "$previous" --format '{{.Id}}')
to=$(docker image inspect payflow:next --format '{{.Id}}')
echo "from $previous ($from)"
echo "to   $CURRENT_IMAGE ($to)"

say "the previous release, deployed and smoke-tested"
CLUSTER=$CLUSTER CLUSTER_CONFIG="$HERE/upgrade-cluster.yaml" \
  SMOKE_API_KEY=$api_key SMOKE_SIM_KEY=$sim_key PAYFLOW_IMAGE=$previous KEEP_CLUSTER=1 \
  "$HERE/smoke.sh"
kind load docker-image payflow:next --name "$CLUSTER"

say "a NodePort in front of the API pods, and the fake providers"
k apply -f - << 'EOF'
apiVersion: v1
kind: Service
metadata:
  name: payflow-upgrade
  labels:
    app.kubernetes.io/part-of: payflow-upgrade
spec:
  type: NodePort
  selector:
    app.kubernetes.io/name: payflow
    app.kubernetes.io/component: api
  ports:
    - port: 80
      targetPort: http
EOF
node_ip=$(docker inspect "$CLUSTER-worker" \
  --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
node_port=$(k get service payflow-upgrade -o jsonpath='{.spec.ports[0].nodePort}')
api="http://$node_ip:$node_port"
for _ in $(seq 1 100); do
  [[ $(curl -s -o /dev/null -w '%{http_code}' "$api/readyz" || true) == 200 ]] && break
  sleep 0.2
done
[[ $(curl -s -o /dev/null -w '%{http_code}' "$api/readyz" || true) == 200 ]] \
  || fail "the NodePort $api does not answer"
echo "API at $api"
k port-forward service/payflow-simulator "$SIM_PORT:8090" > /dev/null &
pids+=($!)
for _ in $(seq 1 50); do
  curl -s -o /dev/null "http://127.0.0.1:$SIM_PORT/" && break
  sleep 0.2
done
sim PUT "/stock/$sku-mug" "{\"available\":$STOCK}" > /dev/null
sim PUT "/stock/$sku-tea" "{\"available\":$STOCK}" > /dev/null
sim PUT /faults/payment.authorize "{\"latency_ms\":$LATENCY_MS}" > /dev/null
sim PUT /faults/payment.capture "{\"latency_ms\":$LATENCY_MS}" > /dev/null
echo "stock of $sku-mug and $sku-tea at $STOCK; ${LATENCY_MS} ms on every authorization and capture"

orders_sql="FROM orders WHERE merchant_reference LIKE 'upgrade-$run-%'"

say "k6: $RATE orders a second for ${DURATION}s"
k6 run -q --no-usage-report --summary-export "$OUT/k6-summary.json" \
  -e API="$api" -e KEY="$api_key" -e RUN="$run" -e SKU="$sku" \
  -e RATE="$RATE" -e DURATION="${DURATION}s" \
  "$HERE/rolling-upgrade.js" > "$OUT/k6.log" 2>&1 &
k6_pid=$!
load_start=$(now)
sleep "$WARMUP"
kill -0 "$k6_pid" 2> /dev/null || fail "k6 stopped during the warm-up"
warm=$(psql "SELECT count(*) $orders_sql")
((warm > 0)) || fail "no order arrived in ${WARMUP}s of load"
echo "$warm orders in the first ${WARMUP}s, on the previous release"

say "this commit's migrate Job, under the previous release"
k delete job payflow-migrate --ignore-not-found --wait
# The overlay with this commit's image in place of the previous release's: the Job's one image.
job=$(k kustomize "$HERE/migrate" | sed -E 's#^( +image:) payflow:smoke$#\1 payflow:next#')
[[ $(grep -c 'image: payflow:next$' <<< "$job") == 1 && $(grep -c 'image:' <<< "$job") == 1 ]] \
  || fail "the migrate overlay does not render exactly one image, payflow:smoke"
k apply -f - <<< "$job"
k wait --for=condition=Complete job/payflow-migrate --timeout=5m \
  || fail "the migrate Job did not complete"
k logs job/payflow-migrate | grep -o 'database migrated: [0-9]* migrations applied, schema at version [0-9.]*'
kill -0 "$k6_pid" 2> /dev/null || fail "k6 stopped before the rollout began"

say "the rollout to this commit"
rollout_start=$(now)
rollout_start_sql=$(date -u -d "@$rollout_start" '+%Y-%m-%d %H:%M:%S+00')
k set image deployment/payflow payflow=payflow:next
k rollout status deployment/payflow --timeout=10m
rollout_end=$(now)
rollout_end_sql=$(date -u -d "@$rollout_end" '+%Y-%m-%d %H:%M:%S+00')
kill -0 "$k6_pid" 2> /dev/null \
  || fail "the load ended before the rollout did; raise DURATION"
# The pods left once the old ones have gone (a terminating pod is still Running for a while).
images=$(k get pods -l app.kubernetes.io/name=payflow,app.kubernetes.io/component=api -o json \
  | jq -r '.items[] | select(.metadata.deletionTimestamp == null) | .spec.containers[0].image' \
  | sort | uniq -c)
echo "$images"
[[ $(awk '{print $2}' <<< "$images") == payflow:next ]] \
  || fail "the pods that stay do not all run payflow:next"
[[ $(k get deployment payflow -o jsonpath='{.status.readyReplicas}/{.status.updatedReplicas}') == 2/2 ]] \
  || fail "the Deployment does not have 2 ready, updated replicas"
echo "rolled in $((rollout_end - rollout_start))s with the load running"

say "the rest of the load, on this commit"
status=0
wait "$k6_pid" || status=$?
k6_pid=''
load_end=$(now)
cat "$OUT/k6.log"
created=$(jq '.metrics.orders_created.count // 0' "$OUT/k6-summary.json")
failed=$(jq '.metrics.failed_orders.count // 0' "$OUT/k6-summary.json")
retried=$(jq '.metrics.retried_attempts.count // 0' "$OUT/k6-summary.json")
((status == 0 && failed == 0)) \
  || fail "k6 exited with $status: $failed failed orders of $((created + failed))"
echo "$created orders created, none failed, $retried attempts retried"

say "every order the run made, in the database"
count=$(psql "SELECT count(*) $orders_sql")
((count == created)) || fail "$count orders in the database for $created created"
during=$(psql "SELECT count(*) $orders_sql AND created_at BETWEEN '$rollout_start_sql' AND '$rollout_end_sql'")
((during > 0)) || fail "no order was created during the rollout"
settle_start=$(now)
for _ in $(seq 1 "$SETTLE"); do
  open=$(psql "SELECT count(*) $orders_sql AND state <> 'COMPLETED'")
  ((open == 0)) && break
  sleep 1
done
((open == 0)) || fail "$open orders not COMPLETED ${SETTLE}s after the load: $(psql "SELECT state, count(*) $orders_sql GROUP BY 1")"
settled=$(($(now) - settle_start))
leases=$(psql "SELECT count(*) $orders_sql AND lease_token IS NOT NULL")
((leases == 0)) || fail "$leases orders still hold a lease"
uncaptured=$(psql "SELECT count(*) $orders_sql AND (captured_minor <> amount_minor OR amount_minor <> 3300)")
((uncaptured == 0)) || fail "$uncaptured orders did not capture their 3300"
timers=$(psql "SELECT count(*) FROM timers WHERE subject_id IN (SELECT id $orders_sql)")
((timers == 0)) || fail "$timers timers left for completed orders"
echo "$count orders, $during of them created during the rollout; all COMPLETED ${settled}s after the load, no lease or timer left, 3300 captured each"

say "the timeline, read back from Kafka"
for _ in $(seq 1 "$SETTLE"); do
  behind=$(psql "SELECT count(*) FROM (SELECT o.id FROM orders o LEFT JOIN order_timeline t ON t.order_id = o.id
                 WHERE o.merchant_reference LIKE 'upgrade-$run-%' GROUP BY o.id HAVING count(t.order_id) <> 5) b")
  ((behind == 0)) && break
  sleep 1
done
((behind == 0)) || fail "$behind orders do not have exactly five events in the timeline"
wrong=$(psql "SELECT count(*) FROM (SELECT o.id FROM orders o JOIN order_timeline t ON t.order_id = o.id
               WHERE o.merchant_reference LIKE 'upgrade-$run-%' GROUP BY o.id
               HAVING array_agg(t.event_type ORDER BY t.event_type) <> ARRAY['order.completed',
                 'order.created', 'order.inventory_reserved', 'order.payment_authorized',
                 'order.payment_captured']::text[]) w")
((wrong == 0)) || fail "$wrong orders have a timeline other than the completed path, once each"
echo "every order has the completed path in its timeline, each event once"

say "the fake providers' books"
psql "SELECT id $orders_sql ORDER BY id" > "$OUT/orders.txt"
sed "s|.*|url = \"http://127.0.0.1:$SIM_PORT/sim/control/ledger?reference=&\"|" "$OUT/orders.txt" \
  > "$OUT/ledger.curl"
curl -fsS -K "$OUT/ledger.curl" -H "Authorization: Bearer $sim_key" > "$OUT/ledgers.json"
bad=$(jq -s '[.[] | select(
        ([.payment_operations[] | "\(.operation) \(.amount)"] != ["authorize 3300", "capture 3300"])
        or .refunds != [] or .secondary_payment_operations != []
        or .reservation == null or .restocks != [] or .shipment.status != "LABEL_CREATED")] | length' \
  "$OUT/ledgers.json")
books=$(jq -s 'length' "$OUT/ledgers.json")
((books == count)) || fail "$books ledgers read for $count orders"
((bad == 0)) || fail "$bad orders are wrong on the providers' books"
mug=$(sim GET "/stock/$sku-mug" | jq .available)
tea=$(sim GET "/stock/$sku-tea" | jq .available)
((mug == STOCK - 2 * count && tea == STOCK - count)) \
  || fail "stock is $mug mugs and $tea teas; $count orders leave $((STOCK - 2 * count)) and $((STOCK - count))"
echo "each order authorized and captured 3300 once, reserved its stock and has a shipment; stock down by exactly what was ordered"
sim DELETE /faults > /dev/null

jq -n --arg from "$previous" --arg to "$CURRENT_IMAGE" \
  --argjson rate "$RATE" --argjson duration "$DURATION" --argjson latency "$LATENCY_MS" \
  --argjson orders "$count" --argjson during "$during" --argjson retried "$retried" \
  --argjson rollout "$((rollout_end - rollout_start))" --argjson settled "$settled" \
  --argjson load "$((load_end - load_start))" --slurpfile k6 "$OUT/k6-summary.json" '{
    from: $from, to: $to, rate: $rate, duration_s: $duration, provider_latency_ms: $latency,
    load_s: $load, rollout_s: $rollout, orders: $orders, created_during_rollout: $during,
    failed_orders: 0, retried_attempts: $retried, settled_after_load_s: $settled,
    http_p50_ms: $k6[0].metrics.http_req_duration["p(50)"],
    http_p99_ms: $k6[0].metrics.http_req_duration["p(99)"],
    http_max_ms: $k6[0].metrics.http_req_duration.max
  }' | tee "$OUT/summary.json"

say "rolling upgrade passed: $count orders, none failed, $during created during the rollout"
