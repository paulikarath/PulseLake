-- Upsert dimensions from the staged hour. Safe to run any number of times.

INSERT INTO warehouse.dim_event_type (event_type, category)
SELECT DISTINCT event_type, 'other'
FROM staging.events_hour
ON CONFLICT (event_type) DO NOTHING;

INSERT INTO warehouse.dim_actor (actor_id, login, is_bot, first_seen_at, last_seen_at)
SELECT actor_id,
       (ARRAY_AGG(actor_login ORDER BY created_at DESC))[1],   -- latest login wins
       BOOL_OR(is_bot),
       MIN(created_at),
       MAX(created_at)
FROM staging.events_hour
GROUP BY actor_id
ON CONFLICT (actor_id) DO UPDATE SET
    login         = CASE WHEN EXCLUDED.last_seen_at >= warehouse.dim_actor.last_seen_at
                         THEN EXCLUDED.login ELSE warehouse.dim_actor.login END,
    is_bot        = warehouse.dim_actor.is_bot OR EXCLUDED.is_bot,
    first_seen_at = LEAST(warehouse.dim_actor.first_seen_at, EXCLUDED.first_seen_at),
    last_seen_at  = GREATEST(warehouse.dim_actor.last_seen_at, EXCLUDED.last_seen_at);

INSERT INTO warehouse.dim_repo (repo_id, repo_name, owner_login, language, license)
SELECT s.repo_id, s.repo_name, SPLIT_PART(s.repo_name, '/', 1), m.language, m.license
FROM (
    SELECT repo_id, (ARRAY_AGG(repo_name ORDER BY created_at DESC))[1] AS repo_name
    FROM staging.events_hour
    GROUP BY repo_id
) s
LEFT JOIN warehouse.ref_repo_metadata m ON m.repo_id = s.repo_id
ON CONFLICT (repo_id) DO UPDATE SET
    repo_name   = EXCLUDED.repo_name,
    owner_login = EXCLUDED.owner_login,
    language    = COALESCE(EXCLUDED.language, warehouse.dim_repo.language),
    license     = COALESCE(EXCLUDED.license, warehouse.dim_repo.license);
