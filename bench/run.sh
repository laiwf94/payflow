#!/usr/bin/env bash
# End-to-end benchmark: payflow running natively with the in-process simulators (no added
# latency), Postgres and Redpanda in Docker, k6 creating orders at fixed rates.
#
#   ./bench/run.sh                                  # rates 250 500 1000 2000, 30 s each, 5 runs
#   RATES="500" DURATION=60s RUNS=3 ./bench/run.sh
#   SAVE=bench/results/baseline.json ./bench/run.sh # also copy the result to a committed file
#   RELAY_MODE=wal ./bench/run.sh                   # the outbox streamed from the WAL, not polled
#   ./bench/compare.py bench/results/baseline.json bench/results/runs/<stamp>/result.json
#
# One process and one database serve every run. After a warm-up (JIT, connection pools, the
# Postgres buffer cache) the script plays RUNS repetitions, each one every rate in turn, so drift
# on a shared machine spreads over all rates instead of landing on one. Every run starts from
# empty tables.
#
# Per run:
#   - API p50/p99 from k6, and API errors (any answer other than 201);
#   - saga p50/p99, measured in Postgres: updated_at of the COMPLETED row minus created_at;
#   - throughput: completed orders over first creation to last completion;
#   - commits per order: pg_stat_database.xact_commit for the payflow database from before the
#     load until the saga, the outbox relay and the timeline consumer have all gone quiet, less the
#     idle rate measured once after the warm-up (pollers and this script's own queries), over
#     completed orders. Backends flush their counters on a timer, so each reading is taken after
#     STATS_SETTLE seconds of quiet;
#   - outbox updates per order: n_tup_upd of the outbox's partitions over the same window, which
#     is what the polling relay's marking costs and the WAL relay does without;
#   - WAL per order: how far pg_current_wal_lsn() moved over the same window, in kB, over completed
#     orders.
#
# RELAY_MODE picks the outbox relay (payflow.outbox.relay.mode): polling, the default, or wal.
# Postgres runs at PG_WAL_LEVEL, replica by default and logical whenever RELAY_MODE=wal; set
# PG_WAL_LEVEL=logical for a polling run that is to be compared with a WAL one, so that the relay
# is the only difference.
#
# Everything lands in bench/results/runs/<stamp>-<label>/: env.json (machine, versions,
# settings), runs.jsonl (one line per run), result.json (both, plus the median and spread per
# rate) and the k6 summaries and application log. bench/summarize.py prints the table.
#
# The API's per-merchant rate limit is raised out of the way (RATE_LIMIT_RATE and
# RATE_LIMIT_BURST, both 1,000,000 here): this measures the saga, and every order comes from one
# merchant at up to 2,000 a second, ten times the default limit. For the same reason the saga's
# per-merchant cap is the whole worker (MERCHANT_MAX_IN_FLIGHT, 256), as it was before the cap.
#
# Needs docker, k6, jq, python3 and a JDK 25.
set -euo pipefail
cd "$(dirname "$0")/.."

RATES=${RATES:-"250 500 1000 2000"}
DURATION=${DURATION:-30s}
RUNS=${RUNS:-5}
WARMUP=${WARMUP:-30s}
WARMUP_RATE=${WARMUP_RATE:-200}
STATS_SETTLE=${STATS_SETTLE:-11}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-180}
PG_PORT=${PG_PORT:-55432}
KAFKA_PORT=${KAFKA_PORT:-59092}
API_PORT=${API_PORT:-18085}
LABEL=${LABEL:-$(git rev-parse --short HEAD)}
RELAY_MODE=${RELAY_MODE:-polling}
PG_WAL_LEVEL=${PG_WAL_LEVEL:-$([[ $RELAY_MODE == wal ]] && echo logical || echo replica)}

case $RELAY_MODE in polling | wal) ;; *) echo "RELAY_MODE must be polling or wal" >&2; exit 2 ;; esac
case $PG_WAL_LEVEL in replica | logical) ;; *) echo "PG_WAL_LEVEL must be replica or logical" >&2; exit 2 ;; esac
if [[ $RELAY_MODE == wal && $PG_WAL_LEVEL != logical ]]; then
  echo "RELAY_MODE=wal needs PG_WAL_LEVEL=logical" >&2
  exit 2
fi

if ! [[ $RUNS =~ ^[1-9][0-9]*$ && $STATS_SETTLE =~ ^[0-9]+$ && $DRAIN_TIMEOUT =~ ^[1-9][0-9]*$ ]]; then
  echo "RUNS and DRAIN_TIMEOUT must be positive whole numbers, STATS_SETTLE a whole number" >&2
  exit 2
fi
for rate in $RATES; do
  [[ $rate =~ ^[1-9][0-9]*$ ]] || { echo "rate $rate is not a positive whole number" >&2; exit 2; }
done
for tool in docker k6 jq python3 java curl; do
  command -v "$tool" > /dev/null || { echo "$tool is needed" >&2; exit 2; }
done

OUT=bench/results/runs/$(date -u +%Y%m%dT%H%M%SZ)-$LABEL
mkdir -p "$OUT"

KEY=pf_bench_acme_0123456789abcdefghijklmnop
if command -v sha256sum > /dev/null; then
  HASH=$(printf %s "$KEY" | sha256sum | cut -d' ' -f1)
else
  HASH=$(printf %s "$KEY" | shasum -a 256 | cut -d' ' -f1)
fi

cleanup() {
  [[ -n ${APP_PID:-} ]] && kill "$APP_PID" 2> /dev/null || true
  [[ -n ${APP_PID:-} ]] && wait "$APP_PID" 2> /dev/null || true
  docker rm -f payflow-bench-pg payflow-bench-kafka > /dev/null 2>&1 || true
}
trap cleanup EXIT

# PG_TMPFS=1 keeps Postgres data in memory, to see the service's own ceiling when the disk is not
# the limit.
PG_DATA=()
[[ ${PG_TMPFS:-0} == 1 ]] && PG_DATA=(--tmpfs /var/lib/postgresql/data)
docker run -d --rm --name payflow-bench-pg -p 127.0.0.1:$PG_PORT:5432 ${PG_DATA[@]+"${PG_DATA[@]}"} \
  -e POSTGRES_DB=payflow -e POSTGRES_USER=payflow -e POSTGRES_PASSWORD=bench \
  postgres:17.10-alpine -c max_connections=200 -c synchronous_commit=${PG_SYNC_COMMIT:-on} \
  -c wal_level="$PG_WAL_LEVEL" > /dev/null
docker run -d --rm --name payflow-bench-kafka -p 127.0.0.1:$KAFKA_PORT:$KAFKA_PORT \
  docker.redpanda.com/redpandadata/redpanda:v25.2.9 redpanda start --mode=dev-container --smp=2 \
  --kafka-addr=0.0.0.0:$KAFKA_PORT --advertise-kafka-addr=127.0.0.1:$KAFKA_PORT > /dev/null

./gradlew -q bootJar
until docker exec payflow-bench-pg pg_isready -U payflow > /dev/null 2>&1; do sleep 0.5; done
until docker exec payflow-bench-kafka rpk cluster health 2> /dev/null | grep -q 'Healthy:.*true'; do
  sleep 0.5
done

psql() { docker exec payflow-bench-pg psql -U payflow -d payflow -v ON_ERROR_STOP=1 -At -c "$1"; }
commits() { psql "SELECT xact_commit FROM pg_stat_database WHERE datname = 'payflow'"; }
# Rows updated in the outbox's partitions (the parent keeps no tuple counts of its own).
outbox_updates() {
  psql "SELECT coalesce(sum(n_tup_upd), 0) FROM pg_stat_user_tables
        WHERE relname = 'outbox_default' OR relname LIKE 'outbox\_p%'"
}
wal_lsn() { psql "SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint"; }
now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
# Waits until nothing is left to do: no saga step due, no event unsent, and the consumer's inbox
# unchanged for two seconds. Prints how many orders were still in the saga when it gave up. An event
# is sent once published_at is set (polling) or once the WAL relay's recorded snapshot shows its
# transaction committed (wal): the rule of OutboxSent.
quiesce() {
  local deadline=$((SECONDS + DRAIN_TIMEOUT)) last=-1 same=0 saga outbox inbox
  while :; do
    read -r saga outbox inbox <<< "$(psql "
      SELECT (SELECT count(*) FROM orders WHERE next_attempt_at IS NOT NULL),
             (SELECT count(*) FROM outbox o WHERE o.published_at IS NULL
                AND NOT coalesce(pg_visible_in_snapshot(o.xid, (SELECT sent_snapshot FROM outbox_wal_slots
                                                                 WHERE sent_snapshot IS NOT NULL LIMIT 1)), false)),
             (SELECT count(*) FROM inbox)" | tr '|' ' ')"
    if [[ $saga == 0 && $outbox == 0 && $inbox == "$last" ]]; then
      same=$((same + 1))
      ((same >= 4)) && break
    else
      same=0
    fi
    last=$inbox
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
PAYFLOW_DB_POOL=$DB_POOL PAYFLOW_KAFKA_BOOTSTRAP=127.0.0.1:$KAFKA_PORT PAYFLOW_API_KEYS="acme:$HASH" \
PAYFLOW_PORT=$API_PORT PAYFLOW_MANAGEMENT_PORT=$((API_PORT + 1)) \
PAYFLOW_RATE_LIMIT_RATE=${RATE_LIMIT_RATE:-1000000} PAYFLOW_RATE_LIMIT_BURST=${RATE_LIMIT_BURST:-1000000} \
PAYFLOW_SAGA_MERCHANT_MAX_IN_FLIGHT=${MERCHANT_MAX_IN_FLIGHT:-256} \
PAYFLOW_OUTBOX_RELAY_MODE=$RELAY_MODE \
  java -Xmx"$HEAP" -jar build/libs/payflow.jar \
  --logging.level.io.github.laiwf94.payflow=WARN \
  > "$OUT/app.log" 2>&1 &
APP_PID=$!
until curl -fsS "http://127.0.0.1:$API_PORT/readyz" > /dev/null 2>&1; do
  kill -0 "$APP_PID" 2> /dev/null || { echo "payflow did not start, see $OUT/app.log" >&2; exit 1; }
  sleep 0.5
done

# Where and on what this ran, so two results can be told apart before they are compared.
if [[ -r /proc/cpuinfo ]]; then
  cpu=$(grep -m1 '^model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ *//')
  mem_kb=$(grep -m1 '^MemTotal' /proc/meminfo | awk '{print $2}')
  mem_gib=$(awk -v kb="$mem_kb" 'BEGIN {printf "%.1f", kb / 1048576}')
else
  cpu=$(sysctl -n machdep.cpu.brand_string 2> /dev/null || echo unknown)
  mem_gib=$(awk -v b="$(sysctl -n hw.memsize 2> /dev/null || echo 0)" 'BEGIN {printf "%.1f", b / 1073741824}')
fi
cores=$(getconf _NPROCESSORS_ONLN 2> /dev/null || echo 0)
virt=$(systemd-detect-virt 2> /dev/null || true)
# Dirty means the build under test differs from the commit; edits to bench/ itself do not count.
dirty=false
[[ -n $(git status --porcelain -- src build.gradle.kts settings.gradle.kts gradle.lockfile gradle) ]] && dirty=true
jq -n \
  --arg label "$LABEL" --arg started "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg commit "$(git rev-parse HEAD)" --argjson dirty "$dirty" \
  --arg cpu "$cpu" --argjson cores "$cores" --argjson mem "$mem_gib" --arg virt "${virt:-unknown}" \
  --arg os "$(uname -srm)" \
  --arg java "$(java -version 2>&1 | grep -v '^Picked up' | head -1)" \
  --arg postgres "$(psql 'SHOW server_version')" \
  --arg redpanda "$(docker exec payflow-bench-kafka rpk version 2> /dev/null | grep -m1 -i 'version' | awk '{print $NF}')" \
  --arg docker "$(docker version --format '{{.Server.Version}}')" \
  --arg k6 "$(k6 version | head -1 | awk '{print $2}')" \
  --arg rates "$RATES" --arg duration "$DURATION" --argjson runs "$RUNS" \
  --arg warmup "$WARMUP" --argjson warmup_rate "$WARMUP_RATE" --argjson pool "$DB_POOL" --arg heap "$HEAP" \
  --argjson tmpfs "$([[ ${PG_TMPFS:-0} == 1 ]] && echo true || echo false)" \
  --arg sync "${PG_SYNC_COMMIT:-on}" --arg relay "$RELAY_MODE" --arg wal_level "$(psql 'SHOW wal_level')" \
  '{label: $label, started: $started,
    build: {commit: $commit, dirty: $dirty},
    machine: {cpu: $cpu, cores: $cores, memory_gib: $mem, virtualization: $virt, os: $os},
    versions: {java: $java, postgres: $postgres, redpanda: $redpanda, docker: $docker, k6: $k6},
    settings: {rates: ($rates | split(" ") | map(select(. != "") | tonumber)), duration: $duration,
               runs: $runs, warmup: $warmup, warmup_rate: $warmup_rate, db_pool: $pool, heap: $heap,
               pg_tmpfs: $tmpfs, synchronous_commit: $sync, wal_level: $wal_level,
               relay_mode: $relay}}' > "$OUT/env.json"

# Warm-up, thrown away.
k6 run -q -e API="http://127.0.0.1:$API_PORT" -e KEY="$KEY" -e RATE="$WARMUP_RATE" -e DURATION="$WARMUP" \
  bench/orders.js > /dev/null 2> "$OUT/k6-warmup.log"
quiesce > /dev/null
reset

# The idle commit rate: what the pollers and this script's own queries commit with no orders, with
# the same settling and polling as a run.
sleep "$STATS_SETTLE"
c0=$(commits)
t0=$(now)
quiesce > /dev/null
sleep "$STATS_SETTLE"
c1=$(commits)
t1=$(now)
idle=$(python3 -c "print(round(($c1 - $c0) / ($t1 - $t0), 2))")
jq --argjson idle "$idle" '.idle_commits_per_s = $idle' "$OUT/env.json" > "$OUT/env.json.tmp"
mv "$OUT/env.json.tmp" "$OUT/env.json"
echo "results in $OUT; idle commits ${idle}/s" >&2

: > "$OUT/runs.jsonl"
for rep in $(seq 1 "$RUNS"); do
  for rate in $RATES; do
    reset
    sleep "$STATS_SETTLE"
    c0=$(commits)
    u0=$(outbox_updates)
    w0=$(wal_lsn)
    t0=$(now)
    k6 run -q -e API="http://127.0.0.1:$API_PORT" -e KEY="$KEY" -e RATE="$rate" -e DURATION="$DURATION" \
      --summary-export "$OUT/k6-$rate-$rep.json" bench/orders.js > /dev/null 2> "$OUT/k6-$rate-$rep.log"
    # Let the saga, the relay and the consumer finish whatever is still in flight.
    left=$(quiesce)
    sleep "$STATS_SETTLE"
    c1=$(commits)
    u1=$(outbox_updates)
    w1=$(wal_lsn)
    t1=$(now)
    read -r done tput p50 p99 <<< "$(psql "
      SELECT count(*),
             coalesce(round(count(*) / nullif(extract(epoch FROM max(updated_at) - min(created_at)), 0), 1), 0),
             coalesce(round(1000 * extract(epoch FROM percentile_cont(0.5) WITHIN GROUP (ORDER BY updated_at - created_at))::numeric, 1), 0),
             coalesce(round(1000 * extract(epoch FROM percentile_cont(0.99) WITHIN GROUP (ORDER BY updated_at - created_at))::numeric, 1), 0)
      FROM orders WHERE state = 'COMPLETED'" | tr '|' ' ')"
    jq -c -n --slurpfile k6 "$OUT/k6-$rate-$rep.json" \
      --argjson rate "$rate" --argjson rep "$rep" --argjson done "$done" --argjson tput "$tput" \
      --argjson p50 "$p50" --argjson p99 "$p99" --argjson left "$left" \
      --argjson c0 "$c0" --argjson c1 "$c1" --argjson t0 "$t0" --argjson t1 "$t1" --argjson idle "$idle" \
      --argjson u0 "$u0" --argjson u1 "$u1" --argjson w0 "$w0" --argjson w1 "$w1" \
      '($k6[0].metrics) as $m
       | (($c1 - $c0) - $idle * ($t1 - $t0)) as $net
       | {rate: $rate, repetition: $rep, completed: $done, unfinished: $left,
          api_errors: $m.checks.fails,
          throughput: $tput,
          api_p50_ms: ($m.http_req_duration["p(50)"] * 10 | round / 10),
          api_p99_ms: ($m.http_req_duration["p(99)"] * 10 | round / 10),
          saga_p50_ms: $p50, saga_p99_ms: $p99,
          commits: ($c1 - $c0), window_s: (($t1 - $t0) * 10 | round / 10),
          commits_per_order: (if $done > 0 then ($net / $done * 100 | round / 100) else null end),
          outbox_updates_per_order: (if $done > 0 then (($u1 - $u0) / $done * 100 | round / 100) else null end),
          wal_kb_per_order: (if $done > 0 then (($w1 - $w0) / 1024 / $done * 10 | round / 10) else null end)}' \
      >> "$OUT/runs.jsonl"
    tail -1 "$OUT/runs.jsonl" >&2
  done
done

python3 bench/summarize.py "$OUT/env.json" "$OUT/runs.jsonl" --output "$OUT/result.json"
if [[ -n ${SAVE:-} ]]; then
  cp "$OUT/result.json" "$SAVE"
  echo "saved $SAVE" >&2
fi
