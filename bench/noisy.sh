#!/usr/bin/env bash
# Fairness benchmark: quiet merchants' saga latency on their own, next to a noisy merchant, and next
# to a noisy merchant whose payment provider is slow. payflow runs natively with the in-process
# simulators and its shipped limits (the per-merchant API rate limit, the saga's per-merchant cap
# and the provider bulkheads); Postgres and Redpanda run in Docker; bench/noisy.js plays the load.
#
#   ./bench/noisy.sh                                   # 3 variants, 30 s each, 5 runs
#   RUNS=1 DURATION=10s ./bench/noisy.sh               # a quick look
#   SAVE=bench/results/fairness.json ./bench/noisy.sh  # also copy the result to a committed file
#
# Variants, played in turn RUNS times so drift on a shared machine spreads over all of them:
#   solo    the quiet merchants (QUIET, default globex and initech at 20 orders/s each) alone;
#   noisy   the same, plus the noisy merchant (NOISY, default acme at 1,000 orders/s, twenty times its
#           API rate limit);
#   slow    noisy, with the provider the noisy merchant pays through answering SLOW_MS (2,000) late
#           while the load runs (bench/noisy.js clears the fault when it ends).
# The noisy merchant is routed to the secondary provider in every variant, so the quiet merchants'
# orders always go to the primary and the variants differ only in the load beside them.
#
# Per run and merchant: orders created and refused by the rate limit (from k6), and from Postgres
# the orders completed, those that ended otherwise, and saga p50, p99 and max (updated_at of the
# COMPLETED row minus created_at). Each run starts from empty tables and waits for the saga to go
# quiet before it is measured. bench/noisy_summary.py takes the medians and checks the bound:
# every quiet merchant's median saga p99 next to the noisy one is within MAX_RATIO (2) times its
# solo p99 plus SLACK_MS (100), and the quiet merchants' orders all complete. The script exits 1
# when it does not.
#
# The limits are payflow's defaults unless RATE_LIMIT_RATE, RATE_LIMIT_BURST or
# MERCHANT_MAX_IN_FLIGHT say otherwise, to see how sizing them changes the picture.
#
# Everything lands in bench/results/runs/<stamp>-noisy-<label>/: env.json, runs.jsonl,
# result.json, the k6 summaries and the application log.
#
# Needs docker, k6, jq, python3 and a JDK 25.
set -euo pipefail
cd "$(dirname "$0")/.."

QUIET=${QUIET:-"globex:20,initech:20"}
NOISY=${NOISY:-"acme:1000"}
VARIANTS=${VARIANTS:-"solo noisy slow"}
DURATION=${DURATION:-30s}
RUNS=${RUNS:-5}
WARMUP=${WARMUP:-20s}
SLOW_MS=${SLOW_MS:-2000}
MAX_RATIO=${MAX_RATIO:-2}
SLACK_MS=${SLACK_MS:-100}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-400}
PG_PORT=${PG_PORT:-55432}
KAFKA_PORT=${KAFKA_PORT:-59092}
API_PORT=${API_PORT:-18085}
LABEL=${LABEL:-$(git rev-parse --short HEAD)}
SIM_KEY=sim_bench_key_0123456789abcdefghij

if ! [[ $RUNS =~ ^[1-9][0-9]*$ && $DRAIN_TIMEOUT =~ ^[1-9][0-9]*$ && $SLOW_MS =~ ^[1-9][0-9]*$ ]]; then
  echo "RUNS, DRAIN_TIMEOUT and SLOW_MS must be positive whole numbers" >&2
  exit 2
fi
for v in $VARIANTS; do
  [[ $v =~ ^(solo|noisy|slow)$ ]] || { echo "variant $v is not solo, noisy or slow" >&2; exit 2; }
done
spec='^[a-z0-9][a-z0-9_-]{0,63}:[1-9][0-9]*$'
[[ $NOISY =~ $spec ]] || { echo "NOISY must be one merchant:rate" >&2; exit 2; }
IFS=, read -ra quiet_list <<< "$QUIET"
for q in "${quiet_list[@]}"; do
  [[ $q =~ $spec ]] || { echo "QUIET entry $q is not merchant:rate" >&2; exit 2; }
done
for tool in docker k6 jq python3 java curl; do
  command -v "$tool" > /dev/null || { echo "$tool is needed" >&2; exit 2; }
done

OUT=bench/results/runs/$(date -u +%Y%m%dT%H%M%SZ)-noisy-$LABEL
mkdir -p "$OUT"

sha() {
  if command -v sha256sum > /dev/null; then printf %s "$1" | sha256sum | cut -d' ' -f1
  else printf %s "$1" | shasum -a 256 | cut -d' ' -f1; fi
}
key() { printf 'pf_bench_%s_0123456789abcdefghijklmnop' "$1"; }

noisy_name=${NOISY%%:*}
api_keys=""
k6_quiet=""
for q in "${quiet_list[@]}"; do
  m=${q%%:*}
  api_keys+="$m:$(sha "$(key "$m")"),"
  k6_quiet+="$m:$(key "$m"):${q##*:},"
done
api_keys+="$noisy_name:$(sha "$(key "$noisy_name")")"
k6_quiet=${k6_quiet%,}
k6_noisy="$noisy_name:$(key "$noisy_name"):${NOISY##*:}"

cleanup() {
  [[ -n ${APP_PID:-} ]] && kill "$APP_PID" 2> /dev/null || true
  [[ -n ${APP_PID:-} ]] && wait "$APP_PID" 2> /dev/null || true
  docker rm -f payflow-bench-pg payflow-bench-kafka > /dev/null 2>&1 || true
}
trap cleanup EXIT

docker run -d --rm --name payflow-bench-pg -p 127.0.0.1:$PG_PORT:5432 \
  -e POSTGRES_DB=payflow -e POSTGRES_USER=payflow -e POSTGRES_PASSWORD=bench \
  postgres:17.10-alpine -c max_connections=200 > /dev/null
docker run -d --rm --name payflow-bench-kafka -p 127.0.0.1:$KAFKA_PORT:$KAFKA_PORT \
  docker.redpanda.com/redpandadata/redpanda:v25.2.9 redpanda start --mode=dev-container --smp=2 \
  --kafka-addr=0.0.0.0:$KAFKA_PORT --advertise-kafka-addr=127.0.0.1:$KAFKA_PORT > /dev/null

./gradlew -q bootJar
until docker exec payflow-bench-pg pg_isready -U payflow > /dev/null 2>&1; do sleep 0.5; done
until docker exec payflow-bench-kafka rpk cluster health 2> /dev/null | grep -q 'Healthy:.*true'; do
  sleep 0.5
done

psql() { docker exec payflow-bench-pg psql -U payflow -d payflow -v ON_ERROR_STOP=1 -At -c "$1"; }
# Waits until no saga step is due or leased and no event is unpublished, for two seconds running.
# Prints how many orders were still in the saga when it gave up.
quiesce() {
  local deadline=$((SECONDS + DRAIN_TIMEOUT)) same=0 saga outbox
  while :; do
    read -r saga outbox <<< "$(psql "
      SELECT (SELECT count(*) FROM orders WHERE next_attempt_at IS NOT NULL),
             (SELECT count(*) FROM outbox WHERE published_at IS NULL)" | tr '|' ' ')"
    if [[ $saga == 0 && $outbox == 0 ]]; then
      same=$((same + 1))
      ((same >= 4)) && break
    else
      same=0
    fi
    ((SECONDS >= deadline)) && break
    sleep 0.5
  done
  echo "$saga"
}
reset() {
  psql "TRUNCATE orders, payments, refunds, refund_allocations, outbox, inbox, order_timeline,
        idempotency_keys, timers, webhook_deliveries, webhook_attempts" > /dev/null
}

DB_POOL=${DB_POOL:-40}
HEAP=${HEAP:-2g}
PAYFLOW_DB_URL=jdbc:postgresql://127.0.0.1:$PG_PORT/payflow PAYFLOW_DB_PASSWORD=bench \
PAYFLOW_DB_POOL=$DB_POOL PAYFLOW_KAFKA_BOOTSTRAP=127.0.0.1:$KAFKA_PORT PAYFLOW_API_KEYS="$api_keys" \
PAYFLOW_PORT=$API_PORT PAYFLOW_MANAGEMENT_PORT=$((API_PORT + 1)) PAYFLOW_SIMULATOR_KEY=$SIM_KEY \
PAYFLOW_ROUTING_RULES_0_ID=noisy PAYFLOW_ROUTING_RULES_0_PROVIDER=secondary \
PAYFLOW_ROUTING_RULES_0_MERCHANTS="$noisy_name" \
  env ${MERCHANT_MAX_IN_FLIGHT:+PAYFLOW_SAGA_MERCHANT_MAX_IN_FLIGHT=$MERCHANT_MAX_IN_FLIGHT} \
  ${RATE_LIMIT_RATE:+PAYFLOW_RATE_LIMIT_RATE=$RATE_LIMIT_RATE} ${RATE_LIMIT_BURST:+PAYFLOW_RATE_LIMIT_BURST=$RATE_LIMIT_BURST} \
  java -Xmx"$HEAP" -jar build/libs/payflow.jar --logging.level.io.github.laiwf94.payflow=WARN \
  > "$OUT/app.log" 2>&1 &
APP_PID=$!
until curl -fsS "http://127.0.0.1:$API_PORT/readyz" > /dev/null 2>&1; do
  kill -0 "$APP_PID" 2> /dev/null || { echo "payflow did not start, see $OUT/app.log" >&2; exit 1; }
  sleep 0.5
done

if [[ -r /proc/cpuinfo ]]; then
  cpu=$(grep -m1 '^model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ *//')
  mem_gib=$(awk '/^MemTotal/ {printf "%.1f", $2 / 1048576}' /proc/meminfo)
else
  cpu=$(sysctl -n machdep.cpu.brand_string 2> /dev/null || echo unknown)
  mem_gib=$(awk -v b="$(sysctl -n hw.memsize 2> /dev/null || echo 0)" 'BEGIN {printf "%.1f", b / 1073741824}')
fi
dirty=false
[[ -n $(git status --porcelain -- src build.gradle.kts settings.gradle.kts gradle.lockfile gradle) ]] && dirty=true
jq -n \
  --arg label "$LABEL" --arg started "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg commit "$(git rev-parse HEAD)" --argjson dirty "$dirty" \
  --arg cpu "$cpu" --argjson cores "$(getconf _NPROCESSORS_ONLN 2> /dev/null || echo 0)" \
  --argjson mem "$mem_gib" --arg virt "$(systemd-detect-virt 2> /dev/null || echo unknown)" \
  --arg os "$(uname -srm)" \
  --arg java "$(java -version 2>&1 | grep -v '^Picked up' | head -1)" \
  --arg postgres "$(psql 'SHOW server_version')" \
  --arg k6 "$(k6 version | head -1 | awk '{print $2}')" \
  --arg quiet "$QUIET" --arg noisy "$NOISY" --arg variants "$VARIANTS" --arg duration "$DURATION" \
  --argjson runs "$RUNS" --arg warmup "$WARMUP" --argjson slow_ms "$SLOW_MS" \
  --argjson max_ratio "$MAX_RATIO" --argjson slack_ms "$SLACK_MS" \
  --argjson pool "$DB_POOL" --arg heap "$HEAP" \
  'def rates: split(",") | map(split(":") | {(.[0]): (.[1] | tonumber)}) | add;
   {label: $label, started: $started,
    build: {commit: $commit, dirty: $dirty},
    machine: {cpu: $cpu, cores: $cores, memory_gib: $mem, virtualization: $virt, os: $os},
    versions: {java: $java, postgres: $postgres, k6: $k6},
    settings: {quiet: ($quiet | rates), noisy: ($noisy | rates),
               variants: ($variants | split(" ") | map(select(. != ""))), duration: $duration,
               runs: $runs, warmup: $warmup, slow_ms: $slow_ms, db_pool: $pool, heap: $heap},
    bound: {max_ratio: $max_ratio, slack_ms: $slack_ms}}' > "$OUT/env.json"

play() { # variant summary-file
  local merchants=$k6_quiet variant=steady
  [[ $1 != solo ]] && merchants+=",$k6_noisy"
  [[ $1 == slow ]] && variant=slow-provider
  # k6 exits non-zero when an order fails; that run is recorded and fails the summary, not the loop.
  K6_NO_USAGE_REPORT=true k6 run -q -e API="http://127.0.0.1:$API_PORT" -e SIM_KEY="$SIM_KEY" -e MERCHANTS="$merchants" \
    -e DURATION="$DURATION" -e VARIANT="$variant" -e SLOW_MS="$SLOW_MS" -e SLOW_PROVIDER=secondary \
    -e SUMMARY="$2" bench/noisy.js > /dev/null 2>> "$OUT/k6.log" || true
}

# Warm-up with every merchant, thrown away.
play noisy "$OUT/k6-warmup.json"
quiesce > /dev/null
reset

echo "results in $OUT" >&2
: > "$OUT/runs.jsonl"
for rep in $(seq 1 "$RUNS"); do
  for variant in $VARIANTS; do
    reset
    summary="$OUT/k6-$variant-$rep.json"
    rm -f "$summary"
    play "$variant" "$summary"
    left=$(quiesce)
    db=$(psql "
      SELECT coalesce(json_object_agg(merchant_id, json_build_object(
               'completed', completed, 'not_completed', other,
               'saga_p50_ms', p50, 'saga_p99_ms', p99, 'saga_max_ms', mx)), '{}')
      FROM (SELECT merchant_id,
                   count(*) FILTER (WHERE state = 'COMPLETED') AS completed,
                   count(*) FILTER (WHERE state <> 'COMPLETED') AS other,
                   round(1000 * extract(epoch FROM percentile_cont(0.5) WITHIN GROUP (ORDER BY updated_at - created_at) FILTER (WHERE state = 'COMPLETED'))::numeric, 1) AS p50,
                   round(1000 * extract(epoch FROM percentile_cont(0.99) WITHIN GROUP (ORDER BY updated_at - created_at) FILTER (WHERE state = 'COMPLETED'))::numeric, 1) AS p99,
                   round(1000 * extract(epoch FROM max(updated_at - created_at) FILTER (WHERE state = 'COMPLETED'))::numeric, 1) AS mx
            FROM orders GROUP BY merchant_id) m")
    states=$(psql "SELECT coalesce(json_object_agg(merchant_id || ':' || state, n), '{}')
                   FROM (SELECT merchant_id, state, count(*) AS n FROM orders GROUP BY 1, 2) s")
    if [[ -s $summary ]]; then k6json=$(cat "$summary"); else k6json='{"merchants": {}}'; fi
    jq -c -n --arg variant "$variant" --argjson rep "$rep" --argjson left "$left" \
      --argjson db "$db" --argjson states "$states" --argjson k6 "$k6json" \
      '{variant: $variant, repetition: $rep, unfinished: $left, states: $states,
        merchants: ([$db, $k6.merchants] | map(keys) | add | unique
                    | map({(.): (($k6.merchants[.] // {}) + ($db[.] // {}))}) | add // {})}' \
      >> "$OUT/runs.jsonl"
    tail -1 "$OUT/runs.jsonl" | jq -c '{variant, repetition, unfinished,
      p99: (.merchants | map_values(.saga_p99_ms))}' >&2
  done
done

# Exits 1 when the bound does not hold; the result is written and saved either way.
status=0
python3 bench/noisy_summary.py "$OUT/env.json" "$OUT/runs.jsonl" --output "$OUT/result.json" || status=$?
if [[ -n ${SAVE:-} && -s $OUT/result.json ]]; then
  cp "$OUT/result.json" "$SAVE"
  echo "saved $SAVE" >&2
fi
exit "$status"
