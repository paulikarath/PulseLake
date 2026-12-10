#!/usr/bin/env bash
# Create the lake bucket, Kafka topics and warehouse schema. Safe to re-run.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose run --rm app python -m pulselake.bootstrap
