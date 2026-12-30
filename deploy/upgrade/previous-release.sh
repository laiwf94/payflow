#!/usr/bin/env bash
# Runs the previous release on this commit's migrations, the way a rolling deploy does: the
# migrations go first, and the instances still on the previous release keep serving on the new
# schema until they are replaced. CI's "previous-release" job runs it on every push:
#
#   docker build -t payflow:current . && deploy/upgrade/previous-release.sh
#
# The previous release is the newest vX.Y.Z tag before this commit, as its published image
# ($RELEASE_IMAGE:X.Y.Z). With no such tag yet it is the parent commit, built from source:
# what main ran before this commit. PREVIOUS_IMAGE names an image to use instead.
#
# Steps, on the compose stack under its own project name: start Postgres and Redpanda; apply
# every migration with this commit's `payflow migrate` and check that the schema is at the
# newest migration in src/main/resources/db/migration; start the previous release's fake
# providers and service on it (deploy/upgrade/compose.yaml); require that it applied nothing;
# and run deploy/kind/checks.sh against it: an order through the saga, the ledger, the
# timeline from Kafka, a refund, the listing and the metrics. On failure it prints the stack's
# logs. Needs docker with compose, git, curl and jq. KEEP_STACK=1 leaves the stack running.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CURRENT_IMAGE=${CURRENT_IMAGE:-payflow:current}
RELEASE_IMAGE=${RELEASE_IMAGE:-ghcr.io/laiwf94/payflow}
PREVIOUS_IMAGE=${PREVIOUS_IMAGE:-}
KEEP_STACK=${KEEP_STACK:-0}
# How long the previous release may take to become ready, in seconds.
READY=${READY:-120}
export COMPOSE_PROJECT_NAME=payflow-previous

say() { printf '\n== %s\n' "$*"; }
fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}
compose() { docker compose -f "$ROOT/docker-compose.yml" -f "$HERE/compose.yaml" "$@"; }
psql() { compose exec -T postgres psql -U payflow -d payflow -Atc "$1"; }
# version|count of the successful migrations, newest first.
schema() {
  psql "SELECT (SELECT version FROM flyway_schema_history WHERE success AND version IS NOT NULL
                ORDER BY installed_rank DESC LIMIT 1)
            || '|' || (SELECT count(*) FROM flyway_schema_history)"
}

worktree=''
cleanup() {
  local status=$?
  if ((status != 0)); then
    say "stack logs"
    compose logs --no-color --tail 200 || true
  fi
  if [[ $KEEP_STACK != 1 ]]; then
    compose --profile pair down -v --remove-orphans > /dev/null 2>&1 || true
  fi
  if [[ -n $worktree ]]; then
    git -C "$ROOT" worktree remove --force "$worktree" || true
  fi
  exit "$status"
}
trap cleanup EXIT

say "the previous release"
if [[ -n $PREVIOUS_IMAGE ]]; then
  previous=$PREVIOUS_IMAGE
  echo "given: $previous"
else
  parent=$(git -C "$ROOT" rev-parse --verify --quiet 'HEAD^') || fail "HEAD has no parent commit"
  tag=$(git -C "$ROOT" tag --merged "$parent" --list 'v*' --sort=-v:refname \
    | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -n 1 || true)
  if [[ -n $tag ]]; then
    previous="$RELEASE_IMAGE:${tag#v}"
    echo "release $tag: $previous"
    docker pull "$previous"
  else
    previous="payflow:previous-${parent:0:12}"
    echo "no release tag yet; the parent commit ${parent:0:12}, built from source as $previous"
    worktree=$(mktemp -d)
    git -C "$ROOT" worktree add --detach "$worktree" "$parent" > /dev/null
    docker build -q -t "$previous" "$worktree"
  fi
fi

say "this commit's migrations"
newest=$(find "$ROOT/src/main/resources/db/migration" -name 'V*__*.sql' -printf '%f\n' \
  | sed -E 's/^V([0-9]+)__.*/\1/' | sort -n | tail -n 1)
PAYFLOW_IMAGE=$CURRENT_IMAGE compose up -d --wait postgres redpanda
PAYFLOW_IMAGE=$CURRENT_IMAGE compose run --rm --no-deps app migrate
migrated=$(schema)
[[ ${migrated%|*} == "$newest" ]] || fail "schema at V${migrated%|*} after migrate, expected V$newest"
echo "schema at V$newest (${migrated#*|} history rows)"

say "the previous release on it"
PAYFLOW_IMAGE=$previous compose up -d --no-build --no-deps simulator app
for _ in $(seq 1 $((READY * 2))); do
  code=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/readyz || true)
  [[ $code == 200 ]] && break
  [[ -n $(compose ps -q --status exited app) ]] && fail "the previous release exited at start"
  sleep 0.5
done
[[ $code == 200 ]] || fail "the previous release was not ready within ${READY}s (last answer $code)"
[[ $(schema) == "$migrated" ]] || fail "the previous release changed the schema history: $(schema)"
echo "ready, and the schema history is as migrate left it"

say "checks"
"$ROOT/deploy/kind/checks.sh"
[[ $(schema) == "$migrated" ]] || fail "the schema history changed during the checks: $(schema)"

say "the previous release ($previous) works on this commit's schema (V$newest)"
