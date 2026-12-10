-- PulseLake warehouse: schemas and dimension tables (Kimball star schema)
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS staging;

-- Date dimension, pre-filled for 2015-2030
CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key      INT PRIMARY KEY,            -- 20250115
    full_date     DATE NOT NULL UNIQUE,
    day_of_week   SMALLINT NOT NULL,          -- 1 = Monday ... 7 = Sunday (ISO)
    week_of_year  SMALLINT NOT NULL,
    month         SMALLINT NOT NULL,
    quarter       SMALLINT NOT NULL,
    year          SMALLINT NOT NULL,
    is_weekend    BOOLEAN NOT NULL
);

INSERT INTO warehouse.dim_date
SELECT TO_CHAR(d, 'YYYYMMDD')::INT,
       d::DATE,
       EXTRACT(ISODOW FROM d)::SMALLINT,
       EXTRACT(WEEK FROM d)::SMALLINT,
       EXTRACT(MONTH FROM d)::SMALLINT,
       EXTRACT(QUARTER FROM d)::SMALLINT,
       EXTRACT(YEAR FROM d)::SMALLINT,
       EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series('2015-01-01'::DATE, '2030-12-31'::DATE, INTERVAL '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;

-- Actor dimension: SCD Type 1 (login overwritten on rename, actor_id is the natural key)
CREATE TABLE IF NOT EXISTS warehouse.dim_actor (
    actor_key     BIGSERIAL PRIMARY KEY,
    actor_id      BIGINT UNIQUE NOT NULL,
    login         TEXT NOT NULL,
    is_bot        BOOLEAN NOT NULL DEFAULT FALSE,
    first_seen_at TIMESTAMPTZ NOT NULL,
    last_seen_at  TIMESTAMPTZ NOT NULL
);

-- Repo dimension; language and license come from the reference dataset
CREATE TABLE IF NOT EXISTS warehouse.dim_repo (
    repo_key      BIGSERIAL PRIMARY KEY,
    repo_id       BIGINT UNIQUE NOT NULL,
    repo_name     TEXT NOT NULL,
    owner_login   TEXT NOT NULL,
    language      TEXT,
    license       TEXT
);

CREATE TABLE IF NOT EXISTS warehouse.dim_event_type (
    event_type_key SMALLSERIAL PRIMARY KEY,
    event_type     TEXT UNIQUE NOT NULL,
    category       TEXT NOT NULL
);

INSERT INTO warehouse.dim_event_type (event_type, category) VALUES
    ('PushEvent', 'code'), ('CreateEvent', 'code'), ('DeleteEvent', 'code'),
    ('PullRequestEvent', 'code'), ('PullRequestReviewEvent', 'code'),
    ('PullRequestReviewCommentEvent', 'code'), ('CommitCommentEvent', 'code'),
    ('ReleaseEvent', 'code'),
    ('WatchEvent', 'social'), ('ForkEvent', 'social'), ('MemberEvent', 'social'),
    ('PublicEvent', 'social'), ('SponsorshipEvent', 'social'),
    ('IssuesEvent', 'issues'), ('IssueCommentEvent', 'issues'),
    ('GollumEvent', 'docs'), ('DiscussionEvent', 'issues')
ON CONFLICT (event_type) DO NOTHING;

-- Reference dataset loaded by pulselake.ingest.repo_metadata
CREATE TABLE IF NOT EXISTS warehouse.ref_repo_metadata (
    repo_id     BIGINT PRIMARY KEY,
    repo_name   TEXT NOT NULL,
    language    TEXT,
    license     TEXT,
    created_at  TIMESTAMPTZ,
    stargazers  INT,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
