-- Fact table: one row per GitHub event, range-partitioned by month on date_key
CREATE TABLE IF NOT EXISTS warehouse.fact_events (
    event_id        BIGINT NOT NULL,
    date_key        INT NOT NULL REFERENCES warehouse.dim_date (date_key),
    actor_key       BIGINT NOT NULL REFERENCES warehouse.dim_actor (actor_key),
    repo_key        BIGINT NOT NULL REFERENCES warehouse.dim_repo (repo_key),
    event_type_key  SMALLINT NOT NULL REFERENCES warehouse.dim_event_type (event_type_key),
    created_at      TIMESTAMPTZ NOT NULL,
    event_hour      SMALLINT NOT NULL,          -- hour of the source file (0-23, UTC)
    commit_count    INT,                         -- PushEvent only
    action          TEXT,                        -- opened, closed, started, ...
    PRIMARY KEY (event_id, date_key)
) PARTITION BY RANGE (date_key);

-- Catch-all so a load never fails for lack of a partition; scripts/create_partitions.sh
-- adds proper monthly partitions ahead of time.
CREATE TABLE IF NOT EXISTS warehouse.fact_events_default
    PARTITION OF warehouse.fact_events DEFAULT;

-- Monthly partitions for 2024-2027
DO $$
DECLARE
    m DATE;
BEGIN
    FOR m IN SELECT generate_series('2024-01-01'::DATE, '2027-12-01'::DATE, INTERVAL '1 month')::DATE LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS warehouse.fact_events_%s PARTITION OF warehouse.fact_events
             FOR VALUES FROM (%s) TO (%s)',
            TO_CHAR(m, 'YYYY_MM'),
            TO_CHAR(m, 'YYYYMMDD'),
            TO_CHAR(m + INTERVAL '1 month', 'YYYYMMDD'));
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS ix_fact_events_repo_time  ON warehouse.fact_events (repo_key, created_at);
CREATE INDEX IF NOT EXISTS ix_fact_events_actor_time ON warehouse.fact_events (actor_key, created_at);
CREATE INDEX IF NOT EXISTS ix_fact_events_hour       ON warehouse.fact_events (date_key, event_hour);
