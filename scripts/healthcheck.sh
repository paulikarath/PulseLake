#!/usr/bin/env bash
# Report whether each PulseLake service is up. Exit code 1 if any is down.
set -uo pipefail
cd "$(dirname "$0")/.."
source .env

fail=0
check() {  # name, command...
  local name=$1; shift
  if "$@" >/dev/null 2>&1; then
    printf '  %-12s OK\n' "$name"
  else
    printf '  %-12s DOWN\n' "$name"; fail=1
  fi
}

echo "PulseLake service health:"
check warehouse docker compose exec -T warehouse pg_isready -U "$WH_USER" -d "$WH_DB"
check mongo     docker compose exec -T mongo mongosh --quiet --eval "db.adminCommand('ping').ok"
check kafka     docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
check minio     curl -sf http://localhost:9000/minio/health/live
check airflow   curl -sf http://localhost:8080/api/v2/monitor/health
check dashboard curl -sf http://localhost:8501/_stcore/health
exit $fail
