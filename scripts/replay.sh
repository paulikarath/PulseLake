#!/usr/bin/env bash
# Replay one bronze hour into Kafka. The hour must already be ingested by the DAG.
# Usage: scripts/replay.sh 2025-01-15 14 [speed]   (speed 60 = one hour in one minute)
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# -ge 2 ]] || { echo "usage: $0 DATE HOUR [SPEED]" >&2; exit 2; }
docker compose run --rm app python -m pulselake.stream.producer \
  --date "$1" --hour "$2" --speed "${3:-60}"
