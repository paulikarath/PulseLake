#!/usr/bin/env bash
# Reprocess a date range through the hourly DAG.
# Usage: scripts/backfill.sh 2025-01-01 2025-01-08
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -ne 2 ]]; then
  echo "usage: $0 FROM_DATE TO_DATE   (YYYY-MM-DD, TO is exclusive)" >&2
  exit 2
fi
from=$1; to=$2
for d in "$from" "$to"; do
  [[ $d =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "bad date: $d" >&2; exit 2; }
done
echo "Backfilling gharchive_hourly from $from to $to ..."
docker compose exec -T airflow-scheduler \
  airflow backfill create --dag-id gharchive_hourly --from-date "$from" --to-date "$to" \
  --max-active-runs 2
echo "Submitted. Watch progress at http://localhost:8080"
