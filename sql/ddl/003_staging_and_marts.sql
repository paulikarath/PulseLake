-- Staging table: one hour of silver rows, truncated and reloaded on every run
CREATE TABLE IF NOT EXISTS staging.events_hour (
    event_id      BIGINT,
    event_type    TEXT,
    actor_id      BIGINT,
    actor_login   TEXT,
    repo_id       BIGINT,
    repo_name     TEXT,
    created_at    TIMESTAMPTZ,
    action        TEXT,
    commit_count  INT,
    is_bot        BOOLEAN,
    event_date    DATE,
    event_hour    SMALLINT
);

-- Run log: one row per pipeline run, written by the Airflow DAG
CREATE TABLE IF NOT EXISTS warehouse.mart_pipeline_runs (
    run_id          TEXT PRIMARY KEY,
    event_date      DATE NOT NULL,
    event_hour      SMALLINT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    finished_at     TIMESTAMPTZ NOT NULL,
    duration_s      NUMERIC(10, 2) GENERATED ALWAYS AS
                        (EXTRACT(EPOCH FROM finished_at - started_at)) STORED,
    bronze_bytes    BIGINT,
    rows_in         INT,
    rows_good       INT,
    rows_bad        INT,
    rows_duplicate  INT,
    facts_inserted  INT,
    quarantine_rate NUMERIC(8, 6),
    status          TEXT NOT NULL,          -- success, warning, failed
    notes           TEXT
);
CREATE INDEX IF NOT EXISTS ix_runs_hour ON warehouse.mart_pipeline_runs (event_date, event_hour);

-- Gold marts (rebuilt per day by sql/marts/*.sql)
CREATE TABLE IF NOT EXISTS warehouse.mart_repo_daily (
    date_key              INT NOT NULL,
    repo_key              BIGINT NOT NULL,
    repo_name             TEXT NOT NULL,
    stars                 INT NOT NULL,
    forks                 INT NOT NULL,
    pushes                INT NOT NULL,
    commits               INT NOT NULL,
    issues_opened         INT NOT NULL,
    prs_opened            INT NOT NULL,
    distinct_contributors INT NOT NULL,
    PRIMARY KEY (date_key, repo_key)
);

CREATE TABLE IF NOT EXISTS warehouse.mart_actor_daily (
    date_key       INT NOT NULL,
    actor_key      BIGINT NOT NULL,
    login          TEXT NOT NULL,
    is_bot         BOOLEAN NOT NULL,
    events         INT NOT NULL,
    repos_touched  INT NOT NULL,
    pushes         INT NOT NULL,
    stars_given    INT NOT NULL,
    comments       INT NOT NULL,
    PRIMARY KEY (date_key, actor_key)
);

CREATE TABLE IF NOT EXISTS warehouse.mart_trending_repos (
    date_key       INT NOT NULL,
    rank           INT NOT NULL,
    repo_key       BIGINT NOT NULL,
    repo_name      TEXT NOT NULL,
    stars_today    INT NOT NULL,
    avg_stars_7d   NUMERIC(10, 2) NOT NULL,
    growth_ratio   NUMERIC(10, 2),
    PRIMARY KEY (date_key, rank)
);
