#!/usr/bin/env bash
# Prints the image of the release before this commit, getting it first: the newest vX.Y.Z tag
# before HEAD, as its published image ($RELEASE_IMAGE:X.Y.Z, pulled), or with no such tag yet the
# parent commit, built from source as payflow:previous-<sha>: what main ran before this commit.
# PREVIOUS_IMAGE names an image to use instead. previous-release.sh and
# deploy/kind/rolling-upgrade.sh both start from it, so they test the same upgrade.
#
# The image name is the only thing on stdout; what it did goes to stderr. Needs docker and git,
# and the history: a shallow clone has neither the parent commit nor the tags.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
RELEASE_IMAGE=${RELEASE_IMAGE:-ghcr.io/laiwf94/payflow}
PREVIOUS_IMAGE=${PREVIOUS_IMAGE:-}

log() { printf '%s\n' "$*" >&2; }

if [[ -n $PREVIOUS_IMAGE ]]; then
  log "given: $PREVIOUS_IMAGE"
  echo "$PREVIOUS_IMAGE"
  exit 0
fi

parent=$(git -C "$ROOT" rev-parse --verify --quiet 'HEAD^') || {
  log "HEAD has no parent commit"
  exit 1
}
tag=$(git -C "$ROOT" tag --merged "$parent" --list 'v*' --sort=-v:refname \
  | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -n 1 || true)
if [[ -n $tag ]]; then
  previous="$RELEASE_IMAGE:${tag#v}"
  log "release $tag: $previous"
  docker pull -q "$previous" >&2
else
  previous="payflow:previous-${parent:0:12}"
  log "no release tag yet; the parent commit ${parent:0:12}, built from source as $previous"
  worktree=$(mktemp -d)
  trap 'git -C "$ROOT" worktree remove --force "$worktree" > /dev/null 2>&1 || true' EXIT
  git -C "$ROOT" worktree add --detach "$worktree" "$parent" > /dev/null 2>&1
  docker build -q -t "$previous" "$worktree" >&2
fi
echo "$previous"
