#!/usr/bin/env bash
# Create monthly fact_events partitions for the next N months (default 3).
# Run it monthly (cron, or an Airflow task). Partitions must exist BEFORE data for
# that month arrives; otherwise rows land in fact_events_default and must be moved.
set -euo pipefail
cd "$(dirname "$0")/.."
source .env
months=${1:-3}
[[ $months =~ ^[0-9]+$ ]] || { echo "months must be a number" >&2; exit 2; }
docker compose exec -T warehouse psql -U "$WH_USER" -d "$WH_DB" -v ON_ERROR_STOP=1 <<SQL
DO \$\$
DECLARE
    m DATE;
BEGIN
    FOR m IN SELECT generate_series(date_trunc('month', now())::DATE,
                                    (date_trunc('month', now()) + make_interval(months => ${months}))::DATE,
                                    INTERVAL '1 month')::DATE LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS warehouse.fact_events_%s PARTITION OF warehouse.fact_events
             FOR VALUES FROM (%s) TO (%s)',
            TO_CHAR(m, 'YYYY_MM'), TO_CHAR(m, 'YYYYMMDD'),
            TO_CHAR(m + INTERVAL '1 month', 'YYYYMMDD'));
        RAISE NOTICE 'partition for % ready', TO_CHAR(m, 'YYYY-MM');
    END LOOP;
END \$\$;
SQL
