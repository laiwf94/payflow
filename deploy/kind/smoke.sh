#!/usr/bin/env bash
# Deploys deploy/kubernetes to a kind cluster the way README.md says to deploy it, and runs the
# smoke checks (checks.sh) against it. CI's "kind" job runs it on every push:
#
#   docker build -t payflow:smoke . && deploy/kind/smoke.sh
#
# Needs docker, kind, kubectl, curl, jq and openssl. Creates the cluster unless it exists, and
# leaves it running (KEEP_CLUSTER=0 deletes it at the end); kind delete cluster --name
# payflow-smoke removes it. Steps: load the image into the node; start the throwaway Postgres
# and Redpanda of dependencies.yaml; create the Secret with fresh keys; run the migrate Job to
# completion; start the fake providers and roll the Deployment; check that the
# PodDisruptionBudget allows exactly one disruption; run checks.sh through port-forwards to the
# Service and a pod's management port; and run the migrate Job again, which must apply nothing.
# On failure it prints the cluster's state and every payflow container's log.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
# rolling-upgrade.sh deploys to a cluster of its own, with two workers.
CLUSTER=${CLUSTER:-payflow-smoke}
CLUSTER_CONFIG=${CLUSTER_CONFIG:-$HERE/cluster.yaml}
# kind v0.33.0's own node image for Kubernetes 1.37.0, by digest. Bump the two together.
NODE_IMAGE=kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
# The image under test; the overlays in this directory run it as payflow:smoke.
PAYFLOW_IMAGE=${PAYFLOW_IMAGE:-payflow:smoke}
KEEP_CLUSTER=${KEEP_CLUSTER:-1}
API_PORT=${API_PORT:-18080}
SIM_PORT=${SIM_PORT:-18090}
MGMT_PORT=${MGMT_PORT:-18081}

say() { printf '\n== %s\n' "$*"; }
k() { kubectl --context "kind-$CLUSTER" "$@"; }

pids=()
cleanup() {
  local status=$?
  for p in "${pids[@]}"; do kill "$p" 2> /dev/null || true; done
  if ((status != 0)); then
    say "failed: the cluster as it is"
    k get all,pdb,secret,configmap -o wide || true
    k get events --sort-by=.lastTimestamp | tail -40 || true
    for pod in $(k get pods -o name 2> /dev/null); do
      say "$pod"
      k describe "$pod" | sed -n '/^Events:/,$p' || true
      k logs "$pod" --all-containers --tail=200 || true
      k logs "$pod" --all-containers --previous --tail=100 2> /dev/null || true
    done
  fi
  if [[ $KEEP_CLUSTER == 0 ]]; then kind delete cluster --name "$CLUSTER" || true; fi
  exit "$status"
}
trap cleanup EXIT

keyhash() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }
rand() { openssl rand -hex 16; }

say "cluster $CLUSTER on $NODE_IMAGE"
if ! grep -qx "$CLUSTER" <<< "$(kind get clusters)"; then
  kind create cluster --name "$CLUSTER" --config "$CLUSTER_CONFIG" --image "$NODE_IMAGE" \
    --wait 5m
fi
if [[ $PAYFLOW_IMAGE != payflow:smoke ]]; then docker tag "$PAYFLOW_IMAGE" payflow:smoke; fi
kind load docker-image payflow:smoke --name "$CLUSTER"

say "secret, with keys made for this run"
# A caller that goes on using the cluster (rolling-upgrade.sh) chooses the keys it signs in with.
api_key=${SMOKE_API_KEY:-pf_smoke_$(rand)}
sim_key=${SMOKE_SIM_KEY:-sim_smoke_$(rand)}
operator_key=${SMOKE_OPERATOR_KEY:-op_smoke_$(rand)}
k create secret generic payflow --dry-run=client -o yaml \
  --from-literal=PAYFLOW_DB_PASSWORD="$(rand)" \
  --from-literal=PAYFLOW_API_KEYS="smoke:$(keyhash "$api_key")" \
  --from-literal=PAYFLOW_OPERATOR_KEYS="smoke:$(keyhash "$operator_key")" \
  --from-literal=PAYFLOW_CURSOR_SECRETS="$(openssl rand -base64 32)" \
  --from-literal=PAYFLOW_SECRET_KEYS="k1:$(openssl rand -base64 32)" \
  --from-literal=PAYFLOW_SIMULATOR_KEY="$sim_key" \
  --from-literal=PAYFLOW_DEPENDENCIES_PAYMENT_API_KEY="$sim_key" \
  --from-literal=PAYFLOW_DEPENDENCIES_SECONDARY_API_KEY="$sim_key" \
  --from-literal=PAYFLOW_DEPENDENCIES_INVENTORY_API_KEY="$sim_key" \
  --from-literal=PAYFLOW_DEPENDENCIES_SHIPPING_API_KEY="$sim_key" | k apply -f -
# A rerun on a kept cluster starts from nothing too: new keys, an empty database.
k delete deployment,job --selector app.kubernetes.io/part-of --ignore-not-found --wait

say "postgres and redpanda"
k apply -f "$HERE/dependencies.yaml"
k rollout status deployment/postgres --timeout=5m
k rollout status deployment/kafka --timeout=5m

migrate() { # expected log pattern
  k delete job payflow-migrate --ignore-not-found --wait
  k apply -k "$HERE/migrate"
  # The Job retries a failed pod with growing back-off; a Job that never completes fails here.
  if ! k wait --for=condition=Complete job/payflow-migrate --timeout=5m; then
    k logs job/payflow-migrate --tail=100 || true
    echo "the migrate Job did not complete" >&2
    return 1
  fi
  local line
  line=$(k logs job/payflow-migrate | grep -o 'database migrated: [0-9]* migrations applied, schema at version [0-9.]*')
  echo "$line"
  grep -qE "$1" <<< "$line" || {
    echo "expected the migrate Job to log $1" >&2
    return 1
  }
}

say "migrate Job, on an empty database"
migrate '[1-9][0-9]* migrations applied'

say "fake providers and the service"
k apply -k "$HERE/simulator"
k apply -k "$HERE/app"
k rollout status deployment/payflow-simulator --timeout=5m
k rollout status deployment/payflow --timeout=10m
ready=$(k get deployment payflow -o jsonpath='{.status.readyReplicas}')
[[ $ready == 2 ]] || {
  echo "payflow has $ready ready replicas, not 2" >&2
  exit 1
}
for _ in $(seq 1 30); do
  allowed=$(k get pdb payflow -o jsonpath='{.status.disruptionsAllowed}')
  [[ $allowed == 1 ]] && break
  sleep 1
done
[[ $allowed == 1 ]] || {
  echo "the PodDisruptionBudget allows $allowed disruptions, not 1" >&2
  exit 1
}
echo "2 replicas ready; the PodDisruptionBudget allows 1 disruption"

say "checks, through port-forwards"
pod=$(k get pods -l app.kubernetes.io/name=payflow,app.kubernetes.io/component=api \
  --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')
k port-forward service/payflow "$API_PORT:80" > /dev/null &
pids+=($!)
k port-forward service/payflow-simulator "$SIM_PORT:8090" > /dev/null &
pids+=($!)
k port-forward "pod/$pod" "$MGMT_PORT:8081" > /dev/null &
pids+=($!)
for port in "$API_PORT" "$SIM_PORT" "$MGMT_PORT"; do
  for _ in $(seq 1 50); do
    curl -s -o /dev/null "http://127.0.0.1:$port/" && break
    sleep 0.2
  done
done
API="http://127.0.0.1:$API_PORT" SIM="http://127.0.0.1:$SIM_PORT" MGMT="http://127.0.0.1:$MGMT_PORT" \
  PAYFLOW_KEY="$api_key" SIM_KEY="$sim_key" OPERATOR_KEY="$operator_key" "$HERE/checks.sh"

say "migrate Job again, on the current schema: nothing to apply"
migrate ' 0 migrations applied'

say "smoke test passed"
